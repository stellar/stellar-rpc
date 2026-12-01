package config

import (
	"bytes"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/pelletier/go-toml"

	"github.com/stellar/go-stellar-sdk/ingest/ledgerbackend"
	"github.com/stellar/go-stellar-sdk/network"
	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/support/datastore"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/backfill"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
)

// Config is the on-disk --config-path TOML schema for the full-history daemon (design
// "Configuration"). Optional scalars are pointers so an absent key is
// distinguishable from an explicit zero; defaults applied in WithDefaults.
// validateConfig turns it (plus the catalog's pins and a tip backend) into the
// resolved StartConfig.
//
// Sections are grouped by what a field GOVERNS, not by which phase touches it.
// earliest_ledger ([history]) is the one PINNED field — written immutably on
// first start (PinEarliestLedger) and validated against its pin (abort on
// mismatch) on every restart; its field doc flags the set-once contract.
// (The tx-hash index width is not configurable — it is the fixed
// geometry.ChunksPerTxhashIndex constant.)
//
// Every leaf key is also settable from the command line as a flag named by its
// dotted TOML path (--storage.data_path, --service.methods.getLedgers.queue_limit);
// see BindFlags/ApplyFlags in flags.go. Flags override the file; the file stays
// the single source of truth and --config-path stays required.
type Config struct {
	Service     ServiceConfig     `toml:"service"`
	History     HistoryConfig     `toml:"history"`
	Storage     StorageConfig     `toml:"storage"`
	Backfill    BackfillConfig    `toml:"backfill"`
	CaptiveCore CaptiveCoreConfig `toml:"captive_core"`
	Log         LogConfig         `toml:"log"`
}

// ServiceConfig is [service] — the JSON-RPC read-serving policy (issue #882).
// Everything here is live: the read server listens on endpoint, the admin
// server on admin_endpoint, the method table enforces the per-method limits,
// and ingestion feeds the fee windows sized in [service.methods.getFeeStats]
// (#881). The
// whole section is optional: absent keys get v1's defaults in WithDefaults.
//
// Key naming rule: camelCase table keys ONLY where the key is a wire identifier
// (the [service.methods.<methodName>] tables, named after the JSON-RPC method);
// snake_case for every other key. The decoder cannot ENFORCE the casing —
// go-toml matches keys case-insensitively, so a miscased method table is
// accepted — the rule exists so configs read like the wire protocol.
type ServiceConfig struct {
	// Endpoint is the address the JSON-RPC server listens on. Default "localhost:8000".
	Endpoint string `toml:"endpoint"`
	// AdminEndpoint serves pprof/metrics over plaintext HTTP. "" (the default)
	// disables the admin server; it should never be reachable from the internet.
	AdminEndpoint string `toml:"admin_endpoint"`

	// The four keys below are the HTTP-layer gate wrapped around the WHOLE mux,
	// exactly as in v1 (internal/jsonrpc): they always act, on every request, in
	// ADDITION to the per-method limits — request_backlog_global_queue_limit
	// (v1's name) bounds the SUM of in-flight requests across all methods,
	// which no per-method limit can.
	RequestBacklogGlobalQueueLimit   *uint          `toml:"request_backlog_global_queue_limit"`
	MaxRequestExecutionDuration      *time.Duration `toml:"max_request_execution_duration"`
	RequestExecutionWarningThreshold *time.Duration `toml:"request_execution_warning_threshold"`
	// MaxRequestBatchSize is the most calls a JSON-RPC batch may hold. A larger
	// batch is answered with one error, and none of its calls run.
	MaxRequestBatchSize *uint `toml:"max_request_batch_size"`
	// MaxJSONConversionBytes is the most JSON one XDR value may convert to in
	// an xdrFormat "json" response. A larger value fails the request.
	MaxJSONConversionBytes *ByteSize `toml:"max_json_conversion_bytes"`
	// MaxResponseBytes is the most XDR or JSON one response may carry.
	// getLedgerEntries fails a larger response; getLedgers, getTransactions,
	// getEvents and queryEvents end the page early. Zero, the default, means
	// no limit.
	MaxResponseBytes *ByteSize `toml:"max_response_bytes"`
	// MaxTotalResponseBytes is the most bytes all responses may hold together
	// before they are written. While they do, a larger response fails. Zero
	// means no limit.
	MaxTotalResponseBytes *ByteSize `toml:"max_total_response_bytes"`

	Methods MethodsConfig `toml:"methods"`
}

// SimulateTransactionMethodConfig extends MethodConfig for simulateTransaction
// with the pool of worker processes that runs its simulations, sized once at
// startup. The pool keys keep the ends of v1's preflight-* names
// (worker_count is v1's preflight-worker-count). Like the other
// method-specific keys, they have no methods-wide default tier.
type SimulateTransactionMethodConfig struct {
	QueueLimit           *uint          `toml:"queue_limit"`
	MaxExecutionDuration *time.Duration `toml:"max_execution_duration"`

	// WorkerCount is how many worker processes run preflights concurrently; >= 1.
	// Default GOMAXPROCS.
	WorkerCount *uint `toml:"worker_count"`
	// WorkerQueueSize is how many preflight requests may wait for a free worker
	// before the pool starts rejecting them; >= 1. Default the larger of
	// GOMAXPROCS and MaxRequestBatchSize, since the calls of one batch start at
	// once.
	WorkerQueueSize *uint `toml:"worker_queue_size"`
	// EnableDebug includes diagnostic events in simulateTransaction responses.
	// Default true.
	EnableDebug *bool `toml:"enable_debug"`
	// MemoryLimit is the most heap memory, in bytes, the simulation
	// library may hold in a worker process. 0 (the default) means 8 times the
	// network's per-transaction memory limit, and any other value must be at
	// least 16000000. Plan for about this limit + 128 MiB per worker.
	MemoryLimit *ByteSize `toml:"memory_limit"`
}

// FeeStatsMethodConfig extends MethodConfig for getFeeStats with the sizes, in
// ledgers, of its two in-memory fee windows (v1's
// classic-fee-stats-retention-window and soroban-fee-stats-retention-window).
// Live ingestion feeds them per committed ledger, and the restart replay
// refills them on boot (#881/#888), so they size ingestion-time memory, not
// request handling. Both must be positive and are capped at
// limits.MaxFeeStatsRetentionWindow. Like the other method-specific keys, they
// have no methods-wide default tier.
type FeeStatsMethodConfig struct {
	QueueLimit           *uint          `toml:"queue_limit"`
	MaxExecutionDuration *time.Duration `toml:"max_execution_duration"`

	ClassicRetentionWindow *uint32 `toml:"classic_retention_window"`
	SorobanRetentionWindow *uint32 `toml:"soroban_retention_window"`
}

// MethodsConfig is [service.methods]: one table per served JSON-RPC method,
// keyed by the method's wire name, plus an optional methods-wide DEFAULT tier —
// the two bare keys below — for the two fields every method has.
//
// Precedence per method and field: explicit per-method value → methods-wide
// default → compiled default (v1's values). Specificity beats source: a CLI
// --service.methods.queue_limit=30 raises the default tier but never overrides
// a per-method value set in the file. The cascade is resolved in WithDefaults;
// after it, every per-method field is non-nil.
//
// One struct field per method — never a map — so the strict decoder rejects an
// unknown method table instead of silently accepting it. (go-toml matches keys
// case-insensitively, so this catches misspellings but not wrong casing.)
type MethodsConfig struct {
	QueueLimit           *uint          `toml:"queue_limit"`
	MaxExecutionDuration *time.Duration `toml:"max_execution_duration"`

	GetHealth       HealthMethodConfig      `toml:"getHealth"`
	GetNetwork      NetworkMethodConfig     `toml:"getNetwork"`
	GetVersionInfo  MethodConfig            `toml:"getVersionInfo"`
	GetLatestLedger MethodConfig            `toml:"getLatestLedger"`
	GetTransaction  MethodConfig            `toml:"getTransaction"`
	GetTransactions PaginatedMethodConfig   `toml:"getTransactions"`
	GetLedgers      PaginatedMethodConfig   `toml:"getLedgers"`
	GetEvents       PaginatedMethodConfig   `toml:"getEvents"`
	QueryEvents     QueryEventsMethodConfig `toml:"queryEvents"`
	GetFeeStats     FeeStatsMethodConfig    `toml:"getFeeStats"`

	// The three methods that read current ledger state through captive core
	// rather than this daemon's stores (#884). Their serving knobs belong here;
	// the core ports they reach over live in [captive_core].
	SendTransaction     MethodConfig                    `toml:"sendTransaction"`
	SimulateTransaction SimulateTransactionMethodConfig `toml:"simulateTransaction"`
	GetLedgerEntries    MethodConfig                    `toml:"getLedgerEntries"`
}

// MethodConfig is one method's serving knobs: the per-method request backlog
// cap and the per-method execution budget (v1's request-backlog-*-queue-limit /
// max-*-execution-duration pairs).
type MethodConfig struct {
	QueueLimit           *uint          `toml:"queue_limit"`
	MaxExecutionDuration *time.Duration `toml:"max_execution_duration"`
}

// PaginatedMethodConfig extends MethodConfig for the cursor-paginated methods
// (getTransactions, getLedgers, getEvents): max_limit caps the client's
// pagination limit, default_limit applies when the request omits it (v1's
// max-*-limit and default-*-limit). These two have NO methods-wide default tier — they exist
// on only three methods, so a wide default would mostly be a trap.
type PaginatedMethodConfig struct {
	QueueLimit           *uint          `toml:"queue_limit"`
	MaxExecutionDuration *time.Duration `toml:"max_execution_duration"`

	MaxLimit     *uint `toml:"max_limit"`
	DefaultLimit *uint `toml:"default_limit"`
}

// NetworkMethodConfig extends MethodConfig for getNetwork with the friendbot
// URL the method echoes to clients. Empty (the default) omits the field from
// the getNetwork response — the sensible state for a history network with no
// friendbot.
type NetworkMethodConfig struct {
	QueueLimit           *uint          `toml:"queue_limit"`
	MaxExecutionDuration *time.Duration `toml:"max_execution_duration"`

	FriendbotURL string `toml:"friendbot_url"`
}

// QueryEventsMethodConfig adds term_budget, which only queryEvents has: v1's
// own filter caps bound a request's terms already, so a budget there could
// only reject requests v1 accepts. The decoder flattens the embedded
// fields, keeping the method's TOML table flat.
//
// Known trade-off of embedding: the decoder also accepts the shared
// keys through a table named after the embedded type, in any casing,
// and strict mode cannot reject it. Accepted over duplicating the
// fields: the config is trusted input, and nobody writes a Go type
// name into TOML by hand.
type QueryEventsMethodConfig struct {
	PaginatedMethodConfig

	// TermBudget caps the distinct index terms one request may look
	// up; over budget fails with the queryEvents invalid_params error. Must be
	// >= 1: a zero budget would reject every filtered request.
	TermBudget *uint `toml:"term_budget"`
}

// HealthMethodConfig extends MethodConfig for getHealth with the staleness
// threshold: the last committed ledger's close time must be within
// max_healthy_ledger_latency of now for the daemon to report healthy. It lives
// here because the staleness judgment is the getHealth handler's check policy
// (see rpcv2/health.go) — the daemon itself only exposes the raw signal.
type HealthMethodConfig struct {
	QueueLimit           *uint          `toml:"queue_limit"`
	MaxExecutionDuration *time.Duration `toml:"max_execution_duration"`

	MaxHealthyLedgerLatency *time.Duration `toml:"max_healthy_ledger_latency"`
}

// HistoryConfig is [history] — the two inputs to the retention floor:
// floor = max(sliding(retention_window), earliest_ledger).
//
// Storage works in 10,000-ledger chunks, so both values are rounded to chunk
// boundaries, in the direction that never keeps less than asked: the window
// up, the earliest ledger down.
type HistoryConfig struct {
	// Earliest ledger this daemon will ever have data for: "genesis", "now", or a
	// ledger number, quoted or not. A number is rounded down to the first ledger
	// of its chunk. PINNED — written on first start (PinEarliestLedger) and
	// validated-or-abort on every restart, so it can never change once data
	// exists. Default "genesis".
	EarliestLedger EarliestLedger `toml:"earliest_ledger"`

	// RetentionWindow is how many recent ledgers to keep (v1's
	// history-retention-window); 0 = full history. Default 0. It is rounded up
	// to whole chunks, and the node also keeps the chunk in progress.
	RetentionWindow *uint32 `toml:"retention_window"`
}

// MaxRetentionWindow is the largest retention_window whose rounded-up ledger
// count still fits a uint32, the unit getHealth and getVersionInfo report in.
const MaxRetentionWindow = math.MaxUint32 / chunk.LedgersPerChunk * chunk.LedgersPerChunk

// RetentionChunks is RetentionWindow rounded up to whole chunks: the number of
// complete chunks the node keeps. 0 means full history.
func (r HistoryConfig) RetentionChunks() uint32 {
	if r.RetentionWindow == nil {
		return 0
	}
	n := (uint64(*r.RetentionWindow) + uint64(chunk.LedgersPerChunk) - 1) / uint64(chunk.LedgersPerChunk)
	return uint32(n) //nolint:gosec // at most MaxUint32/LedgersPerChunk + 1
}

// EarliestLedger is [history].earliest_ledger: "genesis", "now", or a ledger
// number. The file may write the number as a TOML integer (10002) or a string
// ("10002"); both decode to the decimal string.
type EarliestLedger string

// UnmarshalTOML accepts a TOML string or integer.
func (e *EarliestLedger) UnmarshalTOML(v any) error {
	switch x := v.(type) {
	case string:
		*e = EarliestLedger(x)
	case int64:
		*e = EarliestLedger(strconv.FormatInt(x, 10))
	default:
		return fmt.Errorf("earliest_ledger must be \"genesis\", \"now\" or a ledger number; got %v", v)
	}
	return nil
}

// StorageConfig is [storage]: the data root plus one optional path per on-disk
// tree (consolidating what were the separate [catalog] / [immutable_storage.*] /
// [streaming.hot_storage] sections). An empty per-store value defaults under
// data_path.
type StorageConfig struct {
	// Base dir for the catalog and default storage paths. Required.
	// (Moved here from [service] in #882 — it governs storage placement.)
	DataPath string `toml:"data_path"`

	Catalog     string `toml:"catalog"`      // catalog RocksDB dir
	Ledgers     string `toml:"ledgers"`      // immutable ledger packs root
	Events      string `toml:"events"`       // immutable events packs root (the pack only; see events_index)
	EventsIndex string `toml:"events_index"` // immutable events index root
	Txhashes    string `toml:"txhashes"`     // transient txhash .bin root
	TxhashIndex string `toml:"txhash_index"` // frozen txhash .idx root
	Hot         string `toml:"hot"`          // per-chunk hot RocksDB root
}

// BackfillConfig is [backfill] plus the nested [backfill.datastore], which
// holds v1's [datastore_config] keys (the enclosing [backfill] table makes the
// _config suffix redundant). The buffered-storage download tuning is not
// configurable: the daemon uses backfill.DefaultBSBConfig.
type BackfillConfig struct {
	// Concurrent task-slot count for bulk backfill; >= 1. Default GOMAXPROCS.
	// Named like [service.methods.simulateTransaction].worker_count.
	WorkerCount *int `toml:"worker_count"`

	// Per-task retries before the daemon aborts; >= 0 (0 = run once). Default
	// DefaultRetryLimit. Named like v1's buffered_storage_backend_config.retry_limit.
	RetryLimit *int `toml:"retry_limit"`

	// DataStore is the bulk ledger source. An empty Type means no lake — backfill
	// then replays through captive core from the history archives; otherwise any
	// SDK datastore type is accepted.
	DataStore DataStoreConfig `toml:"datastore"`
}

// DataStoreConfig is [backfill.datastore] — the bulk ledger source. The key
// names match v1's [datastore_config] and the SDK's datastore.DataStoreConfig,
// but the struct is a mirror rather than the SDK type itself: the SDK struct
// carries extra untagged fields (NetworkPassphrase, Compression), and go-toml
// matches untagged exported fields by name, so embedding it would silently admit those as file keys. In
// particular the network passphrase must never come from this file — the
// captive-core config is its single source, and the daemon copies it into the
// SDK config at startup (see SDKConfig).
//
// There is no schema key: the lake's file layout always comes from its
// manifest (.config.json), and a lake without one fails startup.
type DataStoreConfig struct {
	// Type is the SDK datastore type: "GCS", "S3", "Filesystem", ... Empty
	// means no lake.
	Type string `toml:"type"`
	// Params are the datastore-type-specific parameters (e.g. GCS's
	// destination_bucket_path).
	Params map[string]string `toml:"params"`
}

// SDKConfig converts the [backfill.datastore] section into the SDK's config
// type. networkPassphrase is the one read back from the captive-core file
// (empty = unknown, e.g. an injected test core): when non-empty, the SDK compares it
// against the lake's manifest and refuses a lake exported from a different
// network.
func (d DataStoreConfig) SDKConfig(networkPassphrase string) datastore.DataStoreConfig {
	return datastore.DataStoreConfig{
		Type:              d.Type,
		Params:            d.Params,
		NetworkPassphrase: networkPassphrase,
	}
}

// CaptiveCoreConfig is [captive_core]: every setting for the captive
// stellar-core process the daemon runs, for live ingestion and for no-lake
// backfill. v1 spreads these across captive-core-*, stellar-core-* and
// stellar-captive-core-* flags; here they share one table, and each key keeps
// the end of its v1 name (--captive_core.config_path is v1's
// --captive-core-config-path).
//
// The captive-core config FILE is the single source of truth for what it can
// hold (notably NETWORK_PASSPHRASE, read back at startup); the keys here are
// the things that don't live in that file.
type CaptiveCoreConfig struct {
	// Network is a shorthand for a well-known network: "mainnet" (or v1's
	// "pubnet"), "testnet", "futurenet" or "standalone" (v1's network option). For the first three it
	// supplies the network passphrase, a built-in captive-core config (the
	// default for ConfigPath) and the history archives (the default for
	// HistoryArchiveURLs). "standalone" supplies only the passphrase. As in
	// v1, explicit HistoryArchiveURLs that differ from the preset's fail
	// startup, and so does a ConfigPath file whose NETWORK_PASSPHRASE names
	// another network. A ConfigPath file on the same network is fine: it is
	// how an operator brings their own quorum set. Empty (the default) takes the network from the ConfigPath file.
	Network string `toml:"network"`
	// ConfigPath is the path to the CaptiveStellarCore (stellar-core) config
	// file. Required for live ingestion unless Network supplies a built-in
	// config. Must define NETWORK_PASSPHRASE unless Network is set.
	ConfigPath string `toml:"config_path"`
	// HistoryArchiveURLs are the plain history-archive URLs the SDK reads
	// checkpoints from, and the backfill source when there is no lake.
	// Required for live ingestion unless Network supplies them. They are not
	// derivable from the captive-core file's [HISTORY.*] get-commands.
	HistoryArchiveURLs []string `toml:"history_archive_urls"`
	// BinaryPath is the path to the stellar-core binary. Optional —
	// defaults to the "stellar-core" found on PATH.
	BinaryPath string `toml:"binary_path"`
	// StoragePath is captive core's BUCKET_DIR_PATH base; optional,
	// defaults to {data_path}/captive-core.
	StoragePath string `toml:"storage_path"`

	// The six keys below configure the two HTTP servers of the same captive-core
	// process the keys above describe, which is why they live here even though
	// their consumers are serving endpoints (#884): the admin server takes
	// transaction submissions, and the query server answers ledger-entry lookups
	// for getLedgerEntries and preflight.
	//
	// They are set on the LIVE core's toml only — the backfill cores of a no-lake
	// deployment run in parallel, so fixed ports there would collide.

	// HTTPPort is core's admin HTTP port (v1's stellar-captive-core-http-port).
	// Default 11626. Also the base for the default URL.
	HTTPPort *uint `toml:"http_port"`
	// URL is where transactions are submitted (v1's stellar-core-url). Default
	// "http://localhost:{http_port}"; set it only when core's admin server is
	// not on localhost.
	URL string `toml:"url"`
	// Timeout is the HTTP timeout for every request to either core
	// server (v1's stellar-core-timeout). Default "2s"; >= 1ms.
	Timeout *time.Duration `toml:"timeout"`
	// HTTPQueryPort is core's query port, serving /getledgerentry (v1's
	// stellar-captive-core-http-query-port). Default 11628, and must differ from
	// HTTPPort.
	HTTPQueryPort *uint `toml:"http_query_port"`
	// HTTPQueryThreadPoolSize is how many threads core's query server uses.
	// Default GOMAXPROCS.
	HTTPQueryThreadPoolSize *uint `toml:"http_query_thread_pool_size"`
	// HTTPQuerySnapshotLedgers is how many recent ledgers core's query server
	// keeps snapshots for. Default 4; leave it alone unless you know what core
	// does with it.
	HTTPQuerySnapshotLedgers *uint `toml:"http_query_snapshot_ledgers"`
}

// LogConfig is [log]: --log.level and --log.format are v1's --log-level and
// --log-format.
type LogConfig struct {
	// debug/info/warn/error; default "info".
	Level string `toml:"level"`
	// text/json; default "text".
	Format string `toml:"format"`
}

// Documented defaults (design "Configuration").
const (
	DefaultRetryLimit int = 3

	DefaultLogLevel  = "info"
	DefaultLogFormat = "text"
	// LogFormatJSON is the only non-default log.format value; anything else is
	// rejected by validateConfig.
	LogFormatJSON = "json"

	// EarliestGenesis and EarliestNow are the two symbolic earliest_ledger forms.
	EarliestGenesis = "genesis"
	EarliestNow     = "now"

	// DefaultEarliestLedger is applied when earliest_ledger is unset.
	DefaultEarliestLedger = EarliestGenesis
)

// [service] defaults — v1's values, kept identical so the two daemons serve
// under the same policy until an operator tunes them.
const (
	DefaultEndpoint = "localhost:8000"

	DefaultRequestBacklogGlobalQueueLimit   uint          = 5000
	DefaultMaxRequestExecutionDuration      time.Duration = 25 * time.Second
	DefaultRequestExecutionWarningThreshold time.Duration = 5 * time.Second
	DefaultMaxRequestBatchSize              uint          = 10
	// DefaultMaxJSONConversionBytes is twice v1's 128 MiB, as the archive
	// node's minimum RAM is twice v1's.
	DefaultMaxJSONConversionBytes ByteSize = 256 * 1024 * 1024
	// DefaultMaxResponseBytes is no limit, as on v1.
	DefaultMaxResponseBytes ByteSize = 0
	// DefaultMaxTotalResponseBytes is two DefaultMaxJSONConversionBytes per CPU
	// slot on the node's minimum hardware: 8 vCPUs and 32 GiB, 8 GiB of it core's.
	DefaultMaxTotalResponseBytes ByteSize = 4 * 1024 * 1024 * 1024

	// DefaultMethodQueueLimit and the three below it are the compiled
	// per-method defaults — the last tier of the methods cascade.
	DefaultMethodQueueLimit           uint          = 1000
	DefaultGetFeeStatsQueueLimit      uint          = 100
	DefaultMethodMaxExecutionDuration time.Duration = 5 * time.Second
	// DefaultScanMethodMaxExecutionDuration is the doubled budget v1 gives
	// getEvents and getLedgers, which scan wider ranges.
	DefaultScanMethodMaxExecutionDuration time.Duration = 10 * time.Second

	// DefaultSendTransactionQueueLimit and DefaultSimulateTransactionQueueLimit are
	// v1's values; getLedgerEntries keeps the ordinary DefaultMethodQueueLimit.
	DefaultSendTransactionQueueLimit     uint = 500
	DefaultSimulateTransactionQueueLimit uint = 100
	// DefaultCoreMethodMaxExecutionDuration is v1's wider budget for the two
	// methods that wait on work outside this process: core's own submission, and
	// the Rust preflight call.
	DefaultCoreMethodMaxExecutionDuration time.Duration = 15 * time.Second

	DefaultMaxHealthyLedgerLatency time.Duration = 30 * time.Second

	// DefaultQueryEventsMaxLimit is the page cap the finalized
	// getEvents v2 API fixes as a spec constant
	// (github.com/orgs/stellar/discussions/1872). The v1 method keeps v1's
	// own cap; see DefaultGetEventsV1MaxLimit.
	DefaultQueryEventsMaxLimit   uint = 1000
	DefaultGetEventsDefaultLimit uint = 100

	DefaultQueryEventsTermBudget uint = protocol.QueryEventsDefaultTermBudget

	// DefaultGetEventsV1MaxLimit is v1's own page cap, matching
	// the existing service's max-events-limit. The 1,000 above is the v2
	// spec's constant; applying it to v1 would reject pages v1 serves.
	DefaultGetEventsV1MaxLimit uint = 10_000

	DefaultGetTransactionsMaxLimit     uint = 200
	DefaultGetTransactionsDefaultLimit uint = 50

	// DefaultGetLedgersMaxLimit and the default below it are 20
	// and 5, where v1 serves 200 and 50 (TODO: revisit under the v2
	// benchmarking epic). A getLedgers item is a whole LedgerCloseMeta,
	// megabytes each on a busy pubnet ledger, so a 200-item page could
	// exceed a hundred megabytes of XDR in one response.
	DefaultGetLedgersMaxLimit     uint = 20
	DefaultGetLedgersDefaultLimit uint = 5

	DefaultClassicRetentionWindow uint32 = 10
	DefaultSorobanRetentionWindow uint32 = 50

	DefaultSimulationEnableDebug = true
)

// [captive_core] captive-core HTTP defaults — v1's values.
const (
	DefaultCoreHTTPPort                 uint          = 11626
	DefaultCoreHTTPQueryPort            uint          = 11628
	DefaultCoreHTTPQuerySnapshotLedgers uint          = 4
	DefaultCoreRequestTimeout           time.Duration = 2 * time.Second

	// MaxPort is the highest legal TCP port. The captive-core toml carries these
	// settings as uint16, so validateConfig rejects anything above it before the
	// daemon narrows the configured uint.
	MaxPort uint = 65535
)

// The [captive_core].network values.
const (
	NetworkMainnet    = "mainnet"
	NetworkPubnet     = "pubnet" // v1's name for mainnet, accepted as an alias
	NetworkTestnet    = "testnet"
	NetworkFuturenet  = "futurenet"
	NetworkStandalone = "standalone"

	// StandaloneNetworkPassphrase is the passphrase of a local standalone
	// network, as quickstart and stellar-core's own tests use.
	StandaloneNetworkPassphrase = "Standalone Network ; February 2017"
)

// NetworkPreset is what a [captive_core].network value supplies. CoreConfig
// and HistoryArchiveURLs are empty for standalone, which has no public
// archives or validators to build them from.
type NetworkPreset struct {
	Passphrase         string
	CoreConfig         []byte
	HistoryArchiveURLs []string
}

// LookupNetwork returns the preset for a [captive_core].network value, and
// false for an unknown one. The mainnet, testnet and futurenet presets are the
// SDK's, the same ones v1's network option uses.
func LookupNetwork(name string) (NetworkPreset, bool) {
	switch name {
	case NetworkMainnet, NetworkPubnet:
		return NetworkPreset{
			network.PublicNetworkPassphrase, ledgerbackend.PubnetDefaultConfig, network.PublicNetworkhistoryArchiveURLs,
		}, true
	case NetworkTestnet:
		return NetworkPreset{
			network.TestNetworkPassphrase, ledgerbackend.TestnetDefaultConfig, network.TestNetworkhistoryArchiveURLs,
		}, true
	case NetworkFuturenet:
		return NetworkPreset{
			network.FutureNetworkPassphrase, ledgerbackend.FuturenetDefaultConfig, network.FutureNetworkhistoryArchiveURLs,
		}, true
	case NetworkStandalone:
		return NetworkPreset{Passphrase: StandaloneNetworkPassphrase}, true
	}
	return NetworkPreset{}, false
}

// SameArchiveURLs reports whether a and b list the same history archives in
// the same order, ignoring a trailing "/" on any URL. Most of the SDK's preset
// URLs end in "/" and most hand-written configs leave it off.
func SameArchiveURLs(a, b []string) bool {
	return slices.EqualFunc(a, b, func(x, y string) bool {
		return strings.TrimSuffix(x, "/") == strings.TrimSuffix(y, "/")
	})
}

// UsableCPUs is the default for the three keys v1 sizes by CPU count: the
// preflight worker count and queue size, and core's query-server thread pool.
// It is GOMAXPROCS, the number of CPUs the process may use, which follows a
// container's CPU limit.
func UsableCPUs() uint {
	//nolint:gosec // runtime.GOMAXPROCS(0) is always positive and realistically well below uint limits
	return uint(runtime.GOMAXPROCS(0))
}

// LoadConfigWithFlags reads and parses the TOML config at path, with CLI
// overrides: decode the file (strict), overlay every flag the user actually set
// (nil fs = none), THEN resolve defaults — so a flag participates in the
// methods cascade at its own specificity tier before any default is filled. It
// does NOT validate semantics or touch any pin — that is validateConfig's job.
// See flags.go for the flag-name/TOML-path correspondence.
func LoadConfigWithFlags(path string, fs FlagOverrides) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config %q: %w", path, err)
	}
	return LoadConfigBytesWithFlags(data, fs)
}

// LoadConfigBytesWithFlags is LoadConfigWithFlags for a config already in
// memory, such as one converted from an rpcv1 config at startup.
func LoadConfigBytesWithFlags(data []byte, fs FlagOverrides) (Config, error) {
	cfg, err := DecodeConfig(data)
	if err != nil {
		return Config{}, err
	}
	if fs != nil {
		if err := ApplyFlags(&cfg, fs); err != nil {
			return Config{}, err
		}
	}
	return cfg.WithDefaults(), nil
}

// ParseConfig parses TOML bytes into a Config with defaults applied. Split from
// LoadConfig so tests parse in-memory documents without a temp file.
func ParseConfig(data []byte) (Config, error) {
	cfg, err := DecodeConfig(data)
	if err != nil {
		return Config{}, err
	}
	return cfg.WithDefaults(), nil
}

// DecodeConfig strictly decodes TOML bytes into a Config WITHOUT applying
// defaults — the seam LoadConfigWithFlags uses to overlay CLI flags between
// decode and defaulting.
//
// Decoding is STRICT (Decoder.Strict(true)): any unknown key is an error, not
// silently ignored (go-toml v1's plain Unmarshal ignores them). A typo in the
// immutable, pinned earliest_ledger key must fail loudly, not pin the wrong
// value on first start; and the removed chunks_per_txhash_index key (and its
// whole [layout] section) is rejected, not silently ignored.
func DecodeConfig(data []byte) (Config, error) {
	// Invalid TOML skips this check: the decoder below reports it.
	if tree, err := toml.LoadBytes(data); err == nil {
		if err := rejectRetentionChunks(tree); err != nil {
			return Config{}, fmt.Errorf("parse config: %w", err)
		}
	}
	var cfg Config
	if err := toml.NewDecoder(bytes.NewReader(data)).Strict(true).Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("parse config: %w", err)
	}
	return cfg, nil
}

// rejectRetentionChunks explains the one removed key whose replacement takes a
// different unit: copying retention_chunks = 13 to retention_window = 13 would
// silently keep 13 ledgers instead of 130,000.
func rejectRetentionChunks(tree *toml.Tree) error {
	// Older configs have the key under [history] or, before that, [retention].
	for _, table := range []string{"history", "retention"} {
		if v := tree.GetPath([]string{table, "retention_chunks"}); v != nil {
			return fmt.Errorf("[%s].retention_chunks is now [history].retention_window, counted in ledgers: "+
				"retention_chunks = %v is retention_window = %v0000", table, v, v)
		}
	}
	return nil
}

// WithDefaults returns a copy of cfg with every documented default filled for
// an unset (nil pointer / empty string) field. Explicit zeros are preserved
// (and later rejected by validateConfig where a zero is illegal).
//
// For the per-method serving fields it also resolves the methods cascade:
// explicit per-method value → [service.methods] wide default → compiled
// default. After WithDefaults every per-method field is non-nil.
//
//nolint:funlen // one linear fill per config field; splitting it hides fields
func (cfg Config) WithDefaults() Config {
	if cfg.Backfill.WorkerCount == nil {
		v := backfill.DefaultWorkers()
		cfg.Backfill.WorkerCount = &v
	}
	if cfg.Backfill.RetryLimit == nil {
		v := DefaultRetryLimit
		cfg.Backfill.RetryLimit = &v
	}
	if cfg.History.RetentionWindow == nil {
		v := uint32(0)
		cfg.History.RetentionWindow = &v
	}
	if cfg.History.EarliestLedger == "" {
		cfg.History.EarliestLedger = DefaultEarliestLedger
	}
	if cfg.Log.Level == "" {
		cfg.Log.Level = DefaultLogLevel
	}
	if cfg.Log.Format == "" {
		cfg.Log.Format = DefaultLogFormat
	}

	svc := &cfg.Service
	if svc.Endpoint == "" {
		svc.Endpoint = DefaultEndpoint
	}
	fillUint(&svc.RequestBacklogGlobalQueueLimit, DefaultRequestBacklogGlobalQueueLimit)
	fillDuration(&svc.MaxRequestExecutionDuration, DefaultMaxRequestExecutionDuration)
	fillDuration(&svc.RequestExecutionWarningThreshold, DefaultRequestExecutionWarningThreshold)
	fillUint(&svc.MaxRequestBatchSize, DefaultMaxRequestBatchSize)
	fillByteSize(&svc.MaxJSONConversionBytes, DefaultMaxJSONConversionBytes)
	fillByteSize(&svc.MaxResponseBytes, DefaultMaxResponseBytes)
	fillByteSize(&svc.MaxTotalResponseBytes, DefaultMaxTotalResponseBytes)
	fillUint32(&svc.Methods.GetFeeStats.ClassicRetentionWindow, DefaultClassicRetentionWindow)
	fillUint32(&svc.Methods.GetFeeStats.SorobanRetentionWindow, DefaultSorobanRetentionWindow)
	sim := &svc.Methods.SimulateTransaction
	fillUint(&sim.WorkerCount, UsableCPUs())
	fillUint(&sim.WorkerQueueSize, max(UsableCPUs(), *svc.MaxRequestBatchSize))
	fillBool(&sim.EnableDebug, DefaultSimulationEnableDebug)
	fillByteSize(&sim.MemoryLimit, 0)

	// The port fills FIRST, so setting only http_port moves url with it.
	ing := &cfg.CaptiveCore
	fillUint(&ing.HTTPPort, DefaultCoreHTTPPort)
	if ing.URL == "" {
		ing.URL = fmt.Sprintf("http://localhost:%d", *ing.HTTPPort)
	}
	fillDuration(&ing.Timeout, DefaultCoreRequestTimeout)
	fillUint(&ing.HTTPQueryPort, DefaultCoreHTTPQueryPort)
	fillUint(&ing.HTTPQueryThreadPoolSize, UsableCPUs())
	fillUint(&ing.HTTPQuerySnapshotLedgers, DefaultCoreHTTPQuerySnapshotLedgers)

	// The methods cascade. queue/dur fill one per-method field: an explicit
	// per-method value stays; else the [service.methods] wide default applies;
	// else the compiled default. The wide-tier fields themselves are left as
	// decoded — they are only ever read here.
	m := &svc.Methods
	queue := func(p **uint, compiled uint) {
		if *p != nil {
			return
		}
		if m.QueueLimit != nil {
			compiled = *m.QueueLimit
		}
		v := compiled
		*p = &v
	}
	dur := func(p **time.Duration, compiled time.Duration) {
		if *p != nil {
			return
		}
		if m.MaxExecutionDuration != nil {
			compiled = *m.MaxExecutionDuration
		}
		v := compiled
		*p = &v
	}

	queue(&m.GetHealth.QueueLimit, DefaultMethodQueueLimit)
	dur(&m.GetHealth.MaxExecutionDuration, DefaultMethodMaxExecutionDuration)
	fillDuration(&m.GetHealth.MaxHealthyLedgerLatency, DefaultMaxHealthyLedgerLatency)

	queue(&m.GetNetwork.QueueLimit, DefaultMethodQueueLimit)
	dur(&m.GetNetwork.MaxExecutionDuration, DefaultMethodMaxExecutionDuration)

	queue(&m.GetVersionInfo.QueueLimit, DefaultMethodQueueLimit)
	dur(&m.GetVersionInfo.MaxExecutionDuration, DefaultMethodMaxExecutionDuration)

	queue(&m.GetLatestLedger.QueueLimit, DefaultMethodQueueLimit)
	dur(&m.GetLatestLedger.MaxExecutionDuration, DefaultMethodMaxExecutionDuration)

	queue(&m.GetTransaction.QueueLimit, DefaultMethodQueueLimit)
	dur(&m.GetTransaction.MaxExecutionDuration, DefaultMethodMaxExecutionDuration)

	queue(&m.GetTransactions.QueueLimit, DefaultMethodQueueLimit)
	dur(&m.GetTransactions.MaxExecutionDuration, DefaultMethodMaxExecutionDuration)
	fillUint(&m.GetTransactions.MaxLimit, DefaultGetTransactionsMaxLimit)
	fillUint(&m.GetTransactions.DefaultLimit, DefaultGetTransactionsDefaultLimit)

	queue(&m.GetLedgers.QueueLimit, DefaultMethodQueueLimit)
	dur(&m.GetLedgers.MaxExecutionDuration, DefaultScanMethodMaxExecutionDuration)
	fillUint(&m.GetLedgers.MaxLimit, DefaultGetLedgersMaxLimit)
	fillUint(&m.GetLedgers.DefaultLimit, DefaultGetLedgersDefaultLimit)

	queue(&m.GetEvents.QueueLimit, DefaultMethodQueueLimit)
	dur(&m.GetEvents.MaxExecutionDuration, DefaultScanMethodMaxExecutionDuration)
	fillUint(&m.GetEvents.MaxLimit, DefaultGetEventsV1MaxLimit)
	fillUint(&m.GetEvents.DefaultLimit, DefaultGetEventsDefaultLimit)

	queue(&m.QueryEvents.QueueLimit, DefaultMethodQueueLimit)
	dur(&m.QueryEvents.MaxExecutionDuration, DefaultScanMethodMaxExecutionDuration)
	fillUint(&m.QueryEvents.MaxLimit, DefaultQueryEventsMaxLimit)
	fillUint(&m.QueryEvents.DefaultLimit, DefaultGetEventsDefaultLimit)
	fillUint(&m.QueryEvents.TermBudget, DefaultQueryEventsTermBudget)

	queue(&m.GetFeeStats.QueueLimit, DefaultGetFeeStatsQueueLimit)
	dur(&m.GetFeeStats.MaxExecutionDuration, DefaultMethodMaxExecutionDuration)

	queue(&m.SendTransaction.QueueLimit, DefaultSendTransactionQueueLimit)
	dur(&m.SendTransaction.MaxExecutionDuration, DefaultCoreMethodMaxExecutionDuration)

	queue(&m.SimulateTransaction.QueueLimit, DefaultSimulateTransactionQueueLimit)
	dur(&m.SimulateTransaction.MaxExecutionDuration, DefaultCoreMethodMaxExecutionDuration)

	queue(&m.GetLedgerEntries.QueueLimit, DefaultMethodQueueLimit)
	dur(&m.GetLedgerEntries.MaxExecutionDuration, DefaultMethodMaxExecutionDuration)

	return cfg
}

func fillUint(p **uint, v uint) {
	if *p == nil {
		*p = &v
	}
}

func fillBool(p **bool, v bool) {
	if *p == nil {
		*p = &v
	}
}

func fillByteSize(p **ByteSize, v ByteSize) {
	if *p == nil {
		*p = &v
	}
}

func fillUint32(p **uint32, v uint32) {
	if *p == nil {
		*p = &v
	}
}

func fillDuration(p **time.Duration, v time.Duration) {
	if *p == nil {
		*p = &v
	}
}

// Paths is the resolved set of on-disk paths the daemon uses — the single place
// the {data_path}/... layout lives, so locking and store-opening agree
// on every root.
type Paths struct {
	DataDir     string // the data root
	Catalog     string // catalog RocksDB dir
	Ledgers     string // immutable ledger packs root
	Events      string // immutable events packs root
	EventsIndex string // immutable events index root
	TxhashRaw   string // transient txhash .bin root
	TxhashIndex string // frozen txhash .idx root
	HotStorage  string // per-chunk hot RocksDB root
}

// ResolvePaths fills every storage path, defaulting under data_path.
// Relative overrides are kept relative (resolved against the caller's working
// dir); only the defaults are joined to the data dir. The default tree is spelled
// ONCE, by geometry.NewLayout — production flows through here and every package's
// test helpers through NewLayout, so a rename to the tree can't leave the two
// disagreeing.
func (cfg Config) ResolvePaths() Paths {
	dataDir := cfg.Storage.DataPath
	def := geometry.NewLayout(dataDir)
	pick := func(override, defPath string) string {
		if override != "" {
			return override
		}
		return defPath
	}
	return Paths{
		DataDir:     dataDir,
		Catalog:     pick(cfg.Storage.Catalog, def.CatalogPath()),
		Ledgers:     pick(cfg.Storage.Ledgers, def.LedgersRoot()),
		Events:      pick(cfg.Storage.Events, def.EventsRoot()),
		EventsIndex: pick(cfg.Storage.EventsIndex, def.EventsIndexRoot()),
		TxhashRaw:   pick(cfg.Storage.Txhashes, def.TxHashRawRoot()),
		TxhashIndex: pick(cfg.Storage.TxhashIndex, def.TxHashIndexRoot()),
		HotStorage:  pick(cfg.Storage.Hot, def.HotRoot()),
	}
}

// Roots returns the distinct storage roots: the catalog, every immutable
// storage tree, and the hot-storage tree. The data dir itself is NOT a root —
// only the leaf trees a second daemon could independently point at. Feed the
// result to ValidateRoots + PrepareRoots (config_roots.go).
func (p Paths) Roots() []string {
	return []string{
		p.Catalog,
		p.Ledgers,
		p.Events,
		p.EventsIndex,
		p.TxhashRaw,
		p.TxhashIndex,
		p.HotStorage,
	}
}

// ValidateRoots rejects two storage roots resolving to the same path — the
// stores would write into each other's trees. Nesting is deliberately
// allowed: no operation ever removes a whole root (prune and discard delete
// per-chunk paths only), so a root inside another root loses nothing.
func (p Paths) ValidateRoots() error {
	seen := make(map[string]struct{}, len(p.Roots()))
	for _, r := range p.Roots() {
		a, err := filepath.Abs(r)
		if err != nil {
			return fmt.Errorf("resolve storage root %q: %w", r, err)
		}
		if _, dup := seen[a]; dup {
			return fmt.Errorf("storage root %q is configured for more than one store; every root must be a distinct tree", a)
		}
		seen[a] = struct{}{}
	}
	return nil
}

// NewLayoutFromPaths adapts a resolved Paths into a geometry.Layout, so the
// prepared roots (Roots) and the Layout's data roots can never disagree. It
// is the config package's bridge over geometry.NewLayoutFromRoots, which takes
// plain strings to keep geometry free of any config dependency.
func NewLayoutFromPaths(p Paths) geometry.Layout {
	return geometry.NewLayoutFromRoots(
		p.Catalog, p.HotStorage, p.Ledgers, p.Events, p.EventsIndex, p.TxhashRaw, p.TxhashIndex)
}
