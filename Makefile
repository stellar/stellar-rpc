all: check build test

export RUSTFLAGS=-Dwarnings -Dclippy::all -Dclippy::pedantic

# grocksdb's clean_link tag drops its default -lsnappy -llz4 -lz; our
# librocksdb uses zstd only. CI sets the same via GOFLAGS in setup-go. The
# static link line lives in cmd/stellar-rpc/internal/rpcv2/rocksdb/link.go.
export GOFLAGS := -tags=grocksdb_clean_link

REPOSITORY_COMMIT_HASH := "$(shell git rev-parse HEAD)"
ifeq (${REPOSITORY_COMMIT_HASH},"")
    $(error failed to retrieve git head commit hash)
endif
# Want to treat empty assignment, `REPOSITORY_VERSION=` the same as absence or unset.
# By default make `?=` operator will treat empty assignment as a set value and will not use the default value.
# Both cases should fallback to default of getting the version from git tag.
ifeq ($(strip $(REPOSITORY_VERSION)),)
	override REPOSITORY_VERSION = "$(shell git describe --tags --always --abbrev=0 --match='v[0-9]*.[0-9]*.[0-9]*' 2> /dev/null | sed 's/^.//')"
endif
REPOSITORY_BRANCH := "$(shell git rev-parse --abbrev-ref HEAD)"
ifeq ($(shell command -v jq 2>/dev/null),)
    $(error if no jq then no version at compile time)
endif
# This function extracts the version of soroban-env-host-prev/curr from Cargo metadata.
# The version is found in the ".req" field; if specified (i.e. not "*"), leading semantic verisoning characters are stripped.
# Otherwise, we search for the commit hash in the ".source" field and return that if it exists. It will always follow "rev=".
# Otherwise (e.g. neither is found), we return "dev".
define RS_ENV_VERSION
$(shell cargo metadata --format-version 1 | \
	jq -r '.packages[].dependencies[] | select(.rename == "$(1)") | \
		(if .req != "*" then (.req | gsub("^[=><~^]+"; ""))
		else if (.source | test("rev=")) then (.source | match("rev=(.*)$$").captures[0].string)
			else "dev"
			end
		end)')
endef
RS_ENV_VERSION_PREV := "$(call RS_ENV_VERSION,soroban-env-host-prev)"
RS_ENV_VERSION_CURR := "$(call RS_ENV_VERSION,soroban-env-host-curr)"

BUILD_TIMESTAMP ?= $(shell date '+%Y-%m-%dT%H:%M:%S')
GOLDFLAGS :=	-X 'github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/version.Version=${REPOSITORY_VERSION}' \
				-X 'github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/version.CommitHash=${REPOSITORY_COMMIT_HASH}' \
				-X 'github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/version.BuildTimestamp=${BUILD_TIMESTAMP}' \
				-X 'github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/version.Branch=${REPOSITORY_BRANCH}' \
				-X 'github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/version.RSSorobanEnvVersionPrev=${RS_ENV_VERSION_PREV}' \
				-X 'github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/version.RSSorobanEnvVersionCurr=${RS_ENV_VERSION_CURR}'


# The following works around incompatibility between the rust and the go linkers -
# the rust would generate an object file with min-version of 13.0 where-as the go
# compiler would generate a binary compatible with 12.3 and up. To align these
# we instruct the go compiler to produce binaries compatible with version 13.0.
# this is a mac-only limitation.
ifeq ($(shell uname -s),Darwin)
	GOLDFLAGS += -extldflags '-mmacosx-version-min=13.0'
endif

# Always specify the build target so that libpreflight.a is always put into
# an architecture subdirectory (i.e. target/$(CARGO_BUILD_TARGET)/release-with-panic-unwind )
# Otherwise it will be much harder for Golang to find the library since
# it would need to distinguish when we are crosscompiling and when we are not
# (libpreflight.a is put at target/release-with-panic-unwind/ when not cross compiling)
CARGO_BUILD_TARGET ?= $(shell rustc -vV | sed -n 's|host: ||p')

# Since Go 1.26.11 and 1.27.4, cgo rejects any library under a -L directory
# that holds LLVM bitcode, and Rust's prebuilt standard library puts bitcode in
# every Rust static library. So build-libs copies the two libraries cgo links
# into their own directory without the bitcode, which only an LTO link uses.
RUST_LIBS_DIR = target/$(CARGO_BUILD_TARGET)/cgo-libs
LLVM_OBJCOPY ?= $(shell rustc --print sysroot)/lib/rustlib/$(shell rustc -vV | sed -n 's|host: ||p')/bin/llvm-objcopy
STRIP_BITCODE = $(LLVM_OBJCOPY) --remove-section=.llvmbc --remove-section=.llvmcmd \
	--remove-section=__LLVM,__bitcode --remove-section=__LLVM,__cmdline

# unchanged name: the Jenkins packager, apt packaging, and Dockerfile.release consume it
STELLAR_RPC_BINARY := stellar-rpc

# build-stellar-rpc builds every release binary, and rpcv2 is not released yet,
# so its binary refuses --storage-engine=rocksdb unless built with RPCV2=true.
RPCV2 ?= false

# The static zstd and RocksDB archives, in the same prefixes CI installs via
# .github/actions/setup-go. Prepended so they win over any CGO_* from the
# shell or the make command line. The include paths go in CGO_CPPFLAGS, not
# CGO_CFLAGS: setting CGO_CFLAGS replaces Go's default "-O2 -g", and
# go-sqlite3's bundled SQLite sets no -O of its own.
ZSTD_HOME ?= $(HOME)/.zstd
ROCKSDB_HOME ?= $(HOME)/.rocksdb
override CGO_CPPFLAGS := -I$(ZSTD_HOME)/include -I$(ROCKSDB_HOME)/include $(CGO_CPPFLAGS) -DSQLITE_MAX_LENGTH=2147483647
override CGO_LDFLAGS := -L$(ZSTD_HOME)/lib -L$(ROCKSDB_HOME)/lib $(CGO_LDFLAGS)
export CGO_CPPFLAGS CGO_LDFLAGS


# update the Cargo.lock every time the Cargo.toml changes.
Cargo.lock: Cargo.toml
	cargo update --workspace

install: build-libs build-native-libs
	go install -ldflags="${GOLDFLAGS}" ./cmd/stellar-rpc

build: build-libs build-native-libs
	go build -ldflags="${GOLDFLAGS}" ./...

build-libs: Cargo.lock
	cd cmd/stellar-rpc/lib/preflight && \
	cargo build --target $(CARGO_BUILD_TARGET) --profile release-with-panic-unwind && \
	cd ../xdr2json && \
	cargo build --target $(CARGO_BUILD_TARGET) --profile release-with-panic-unwind
	mkdir -p $(RUST_LIBS_DIR)
	$(STRIP_BITCODE) target/$(CARGO_BUILD_TARGET)/release-with-panic-unwind/libpreflight.a $(RUST_LIBS_DIR)/libpreflight.a
	$(STRIP_BITCODE) target/$(CARGO_BUILD_TARGET)/release-with-panic-unwind/libxdr2json.a $(RUST_LIBS_DIR)/libxdr2json.a

check: rust-check go-check

rust-check: Cargo.lock
	cargo fmt --all --check
	cargo clippy

watch:
	cargo watch --clear --watch-when-idle --shell '$(MAKE)'

fmt:
	go fmt ./...
	cargo fmt --all

rust-test:
	cargo test

go-test: build-libs build-native-libs
	go test ./...

test: go-test rust-test

bench:
	go test -run=None -bench=. ./...

clean:
	cargo clean
	go clean ./...

$(ZSTD_HOME)/lib/libzstd.a:
	PREFIX="$(ZSTD_HOME)" ./scripts/install-zstd.sh

$(ROCKSDB_HOME)/lib/librocksdb.a: $(ZSTD_HOME)/lib/libzstd.a
	PREFIX="$(ROCKSDB_HOME)" ZSTD_HOME="$(ZSTD_HOME)" ./scripts/install-rocksdb.sh

# Builds each archive only when its prefix lacks it, or when libzstd.a is newer
# than librocksdb.a.
build-native-libs: $(ZSTD_HOME)/lib/libzstd.a $(ROCKSDB_HOME)/lib/librocksdb.a

# Called by name from the package builder and stellar/quickstart, in images with
# only build-essential and jq, so it builds the archives and the Rust
# libraries itself. It ends with the link check and, because -X ignores a
# variable that does not exist, a check that the binary refuses rpcv2.
build-stellar-rpc: build-libs build-native-libs
	go build -ldflags="${GOLDFLAGS} -X 'main.rpcv2=${RPCV2}'" -o ${STELLAR_RPC_BINARY} -trimpath -v ./cmd/stellar-rpc
	./scripts/check-link.sh ${STELLAR_RPC_BINARY}
	[ "${RPCV2}" = true ] || ./${STELLAR_RPC_BINARY} --storage-engine=rocksdb version 2>&1 | grep -q 'not available in this build'

# Override for feature branches, e.g. `make go-check-branch BASE=origin/feature/full-history`.
BASE ?= origin/main

go-check-branch:
	golangci-lint run ./... --new-from-rev $$(git rev-parse $(BASE))

go-check:
	golangci-lint run ./...

# PHONY lists all the targets that aren't file names, so that make would skip the timestamp based check.
.PHONY: all clean fmt watch bench test rust-test go-test check rust-check go-check go-check-branch install build build-stellar-rpc build-native-libs build-libs
