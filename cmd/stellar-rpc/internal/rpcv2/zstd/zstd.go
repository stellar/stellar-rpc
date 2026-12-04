// Package zstd provides compression and decompression using system libzstd
// via a thin CGO wrapper (~60 lines of C calls).
//
// We wrote this instead of using existing Go zstd bindings because:
//
//   - klauspost/compress (pure Go): ~92 MB/s compress on our 28KB blocks at
//     level 3. System C libzstd: ~365 MB/s. 4x slower.
//
//   - DataDog/zstd: by default compiles vendored C zstd without -O2, giving
//     only ~49 MB/s. With -tags external_libzstd it links system libzstd
//     (~236 MB/s) but the build tag is easy to forget. Worse, the vendored C
//     symbols cause ELF symbol interposition on Linux: when linked in the same
//     binary as RocksDB (which also uses libzstd), RocksDB's calls to
//     ZSTD_compress2 resolve to the unoptimized vendored copy, making RocksDB
//     5x slower. macOS is immune (Mach-O two-level namespace).
//
// This wrapper links the libzstd.a that scripts/install-zstd.sh builds; the
// Makefile and CI put its prefix in CGO_CPPFLAGS and CGO_LDFLAGS. No build tags,
// no vendored code, no interposition risk. Requires libzstd >= 1.5.7
// (enforced at runtime via checkVersion()).
// Compressor is not safe for concurrent use — each goroutine should own
// its own instance. Decompressor is safe for concurrent use (it pools
// DCtxs internally) — instantiate once and share.
package zstd

/*
#cgo LDFLAGS: -lzstd
#include <zstd.h>
*/
import "C"

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sync"
	"unsafe"
)

//nolint:gochecknoglobals // one-time runtime version check
var checkVersion = sync.OnceFunc(func() {
	const minVersion = 10507 // 1.5.7

	v := uint(C.ZSTD_versionNumber())
	if v < minVersion {
		panic(fmt.Sprintf("zstd: runtime library version %d.%d.%d < required 1.5.7",
			v/10000, (v/100)%100, v%100))
	}
})

const zstdLevel = 3

// Compressor holds a reusable zstd compression context.
// Not safe for concurrent use — each goroutine should own one.
type Compressor struct {
	ctx *C.ZSTD_CCtx
}

// CompressorOption configures a Compressor.
type CompressorOption func(*compressorConfig)

type compressorConfig struct {
	checksum bool
	workers  int
}

// WithoutChecksum disables the zstd content checksum.
// Use when the caller provides its own integrity check (e.g., CRC32C).
func WithoutChecksum() CompressorOption {
	return func(cfg *compressorConfig) { cfg.checksum = false }
}

// WithWorkers compresses on n libzstd threads. The output is one standard
// frame, though not the bytes a single-threaded encode of the same input
// gives. NewCompressor panics when libzstd was built without multithreading.
func WithWorkers(n int) CompressorOption {
	return func(cfg *compressorConfig) { cfg.workers = n }
}

// NewCompressor creates a new Compressor. By default content checksums are enabled.
func NewCompressor(opts ...CompressorOption) *Compressor {
	checkVersion()
	cfg := compressorConfig{checksum: true}
	for _, o := range opts {
		o(&cfg)
	}
	ctx := C.ZSTD_createCCtx()
	if ctx == nil {
		panic("zstd: ZSTD_createCCtx returned NULL (out of memory)")
	}
	if rc := C.ZSTD_CCtx_setParameter(ctx, C.ZSTD_c_compressionLevel, zstdLevel); C.ZSTD_isError(rc) != 0 {
		C.ZSTD_freeCCtx(ctx)
		panic("zstd: set compression level: " + C.GoString(C.ZSTD_getErrorName(rc)))
	}
	var flag C.int
	if cfg.checksum {
		flag = 1
	}
	if rc := C.ZSTD_CCtx_setParameter(ctx, C.ZSTD_c_checksumFlag, flag); C.ZSTD_isError(rc) != 0 {
		C.ZSTD_freeCCtx(ctx)
		panic("zstd: set checksum flag: " + C.GoString(C.ZSTD_getErrorName(rc)))
	}
	if cfg.workers > 0 {
		if rc := C.ZSTD_CCtx_setParameter(ctx, C.ZSTD_c_nbWorkers, C.int(cfg.workers)); C.ZSTD_isError(rc) != 0 {
			C.ZSTD_freeCCtx(ctx)
			panic("zstd: set workers: " + C.GoString(C.ZSTD_getErrorName(rc)))
		}
	}
	c := &Compressor{ctx: ctx}
	// Safety net for C memory: when sync.Pool evicts items, there's no cleanup
	// callback, so the finalizer ensures the C context is eventually freed.
	runtime.SetFinalizer(c, (*Compressor).Close)

	return c
}

// Encode compresses src and writes the result into dst (growing dst if its
// capacity is insufficient). The returned slice is rooted in dst (or a fresh
// allocation) and is owned by the caller.
func (c *Compressor) Encode(dst, src []byte) ([]byte, error) {
	if len(src) == 0 {
		return dst[:0], nil
	}
	if c.ctx == nil {
		return nil, errors.New("zstd: Encode called on closed Compressor")
	}
	boundSize := C.ZSTD_compressBound(C.size_t(len(src)))
	if boundSize > C.size_t(math.MaxInt) {
		return nil, fmt.Errorf("zstd: input too large (compressBound=%d exceeds max int)", uint64(boundSize))
	}

	bound := int(boundSize)
	if cap(dst) < bound {
		dst = make([]byte, bound)
	} else {
		dst = dst[:bound]
	}

	n := C.ZSTD_compress2(c.ctx,
		unsafe.Pointer(&dst[0]), C.size_t(bound),
		unsafe.Pointer(&src[0]), C.size_t(len(src)))
	if C.ZSTD_isError(n) != 0 {
		return nil, fmt.Errorf("zstd: compress: %s", C.GoString(C.ZSTD_getErrorName(n)))
	}
	return dst[:int(n)], nil
}

// Close frees the compression context.
func (c *Compressor) Close() error {
	if c.ctx != nil {
		C.ZSTD_freeCCtx(c.ctx)
		c.ctx = nil
	}
	return nil
}

// Encode compresses data with zstd level 3 and content checksum.
// Allocates per call. Use Compressor for hot paths.
func Encode(data []byte) ([]byte, error) {
	if len(data) == 0 {
		return nil, nil
	}
	c := NewCompressor()
	defer c.Close()
	return c.Encode(nil, data)
}

// Decompressor is a concurrent-safe pool of zstd decompression contexts.
// Decode may be called from any number of goroutines simultaneously; each
// call borrows a DCtx from an internal sync.Pool for the duration of the
// decompression. Idle DCtxs are reclaimed during GC; each carries a
// finalizer that frees its underlying C state.
//
// A single *Decompressor per process is the typical usage — instantiate
// once at app startup, share across all consumers.
type Decompressor struct {
	pool sync.Pool // holds *dctx
}

// dctx wraps a single ZSTD_DCtx so we can install a finalizer on it. The
// finalizer is the cleanup path when the pool drains an idle DCtx during
// GC; explicit Close on Decompressor is intentionally not provided — see
// the package doc.
type dctx struct {
	c *C.ZSTD_DCtx
}

func newDCtx() *dctx {
	c := C.ZSTD_createDCtx()
	if c == nil {
		panic("zstd: ZSTD_createDCtx returned NULL (out of memory)")
	}
	d := &dctx{c: c}
	runtime.SetFinalizer(d, (*dctx).free)
	return d
}

func (d *dctx) free() {
	if d.c != nil {
		C.ZSTD_freeDCtx(d.c)
		d.c = nil
	}
}

// NewDecompressor creates a new Decompressor. The returned value is
// concurrent-safe; multiple goroutines may share a single instance.
func NewDecompressor() *Decompressor {
	checkVersion()
	d := &Decompressor{}
	d.pool.New = func() any { return newDCtx() }
	return d
}

// Decode decompresses src into dst, returning the result.
// dst is reused if large enough. Frames must include the decompressed size
// in the header (standard for ZSTD_compress2). Streaming frames without a
// content size use a fixed 4x estimate and will fail if the actual ratio exceeds that.
//
// Safe to call from multiple goroutines concurrently.
func (d *Decompressor) Decode(dst, src []byte) ([]byte, error) {
	if len(src) == 0 {
		return dst[:0], nil
	}

	// Get decompressed size from frame header.
	// ZSTD_getFrameContentSize returns an unsigned 64-bit int with two sentinel values:
	//   ZSTD_CONTENTSIZE_UNKNOWN (0xFFFFFFFFFFFFFFFF) — size not in header
	//   ZSTD_CONTENTSIZE_ERROR   (0xFFFFFFFFFFFFFFFE) — corrupt/invalid frame
	fcs := C.ZSTD_getFrameContentSize(
		unsafe.Pointer(&src[0]), C.size_t(len(src)))
	var size int
	switch fcs {
	case C.ZSTD_CONTENTSIZE_ERROR:
		return nil, errors.New("zstd: zstd frame header invalid")
	case C.ZSTD_CONTENTSIZE_UNKNOWN:
		// Our Compressor always writes content size (ZSTD_compress2 default).
		// This path only triggers for externally-produced streaming frames.
		size = len(src) * 4 // fallback estimate
	default:
		if fcs > math.MaxInt {
			return nil, fmt.Errorf("zstd: frame claims decompressed size %d (exceeds addressable memory)", uint64(fcs))
		}
		size = int(fcs)
		if size == 0 {
			return dst[:0], nil
		}
	}
	if cap(dst) < size {
		dst = make([]byte, size)
	} else {
		dst = dst[:size]
	}

	ctx, _ := d.pool.Get().(*dctx)
	defer d.pool.Put(ctx)

	n := C.ZSTD_decompressDCtx(ctx.c,
		unsafe.Pointer(&dst[0]), C.size_t(len(dst)),
		unsafe.Pointer(&src[0]), C.size_t(len(src)))
	if C.ZSTD_isError(n) != 0 {
		return nil, fmt.Errorf("zstd: zstd decompress: %s",
			C.GoString(C.ZSTD_getErrorName(n)))
	}
	return dst[:int(n)], nil
}

// Decode decompresses src into dst, returning the result.
// Allocates a context per call. Use Decompressor for hot paths.
func Decode(dst, src []byte) ([]byte, error) {
	return NewDecompressor().Decode(dst, src)
}

// FrameHeaderValid checks, without decompressing, that src starts a frame
// Decompressor reads back and that carries its own integrity check: no
// dictionary, a content checksum, and a recorded content size of at most
// MaxUint32. A copy of compressed bytes into another store checks this, so a
// frame whose header the reader would reject fails the copy rather than a
// later read.
func FrameHeaderValid(src []byte) error {
	const dictIDMask, checksumFlag = 0x03, 0x04 // Frame_Header_Descriptor bits (RFC 8878)
	if len(src) < 5 || binary.LittleEndian.Uint32(src) != C.ZSTD_MAGICNUMBER {
		return errors.New("zstd: not a zstd frame")
	}
	if src[4]&dictIDMask != 0 {
		return errors.New("zstd: frame needs a dictionary")
	}
	if src[4]&checksumFlag == 0 {
		return errors.New("zstd: frame has no content checksum")
	}
	n := C.ZSTD_getFrameContentSize(unsafe.Pointer(&src[0]), C.size_t(len(src)))
	if n == C.ZSTD_CONTENTSIZE_ERROR || n == C.ZSTD_CONTENTSIZE_UNKNOWN {
		return errors.New("zstd: frame has no content size")
	}
	if uint64(n) > math.MaxUint32 {
		return fmt.Errorf("zstd: frame content size %d exceeds MaxUint32", uint64(n))
	}
	return nil
}
