package stores

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stellar/streamhash"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/packfile"
)

// writeCheckedPack writes a record-checksummed pack and returns its path.
func writeCheckedPack(t *testing.T, items int) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "checked.pack")
	w, err := packfile.Create(path, packfile.WriterOptions{
		ItemsPerRecord: 8,
		RecordChecksum: packfile.ChecksumCRC32C,
	})
	if err != nil {
		t.Fatal(err)
	}
	item := make([]byte, 64)
	for i := range items {
		item[0] = byte(i)
		if aerr := w.AppendItem(item); aerr != nil {
			t.Fatal(aerr)
		}
	}
	if ferr := w.Finish(nil); ferr != nil {
		t.Fatal(ferr)
	}
	return path
}

// TestPackReader_ReadRangeTranslates covers the one method that translates per
// yielded element rather than once per call. Every other method reports through
// its return value, so a test that only drives those leaves this path unproven
// while still looking like coverage.
func TestPackReader_ReadRangeTranslates(t *testing.T) {
	const items = 64
	path := writeCheckedPack(t, items)

	// Flip a byte inside the first record's payload. The widened record CRC32C
	// covers it, so the read must fail rather than return different bytes.
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b[0] ^= 0x01
	if werr := os.WriteFile(path, b, 0o600); werr != nil {
		t.Fatal(werr)
	}

	p := OpenPack(path, packfile.ReaderOptions{})
	t.Cleanup(func() { _ = p.Close() })

	before := CorruptFileReads()
	var got error
	for _, rerr := range p.ReadRange(0, items) {
		if rerr != nil {
			got = rerr
			break
		}
	}
	if got == nil {
		t.Fatal("corrupt record read back clean")
	}
	if !errors.Is(got, ErrCorrupt) {
		t.Fatalf("ReadRange error = %v, want it to wrap ErrCorrupt", got)
	}
	// The specific cause stays reachable underneath the sentinel.
	if !errors.Is(got, packfile.ErrChecksum) {
		t.Errorf("ReadRange error = %v, want the packfile cause preserved", got)
	}
	if n := CorruptFileReads() - before; n != 1 {
		t.Errorf("corrupt read counted %d times, want 1", n)
	}
}

// A clean read counts nothing, and a corrupt open counts on the read that
// reports it but not again on Close, which repeats the same open error.
func TestCorruptFileReads_CountsFailedReadsNotClose(t *testing.T) {
	clean := OpenPack(writeCheckedPack(t, 16), packfile.ReaderOptions{})
	before := CorruptFileReads()
	if _, err := clean.Trailer(); err != nil {
		t.Fatal(err)
	}
	if err := clean.ReadItem(0, func([]byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := clean.Close(); err != nil {
		t.Fatal(err)
	}
	if n := CorruptFileReads() - before; n != 0 {
		t.Fatalf("clean reads counted %d times, want 0", n)
	}

	path := writeCheckedPack(t, 16)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)-8] ^= 0xFF // the trailer's CRC-covered region: the open fails
	if werr := os.WriteFile(path, b, 0o600); werr != nil {
		t.Fatal(werr)
	}
	p := OpenPack(path, packfile.ReaderOptions{})
	if _, terr := p.Trailer(); !errors.Is(terr, ErrCorrupt) {
		t.Fatalf("Trailer error = %v, want it to wrap ErrCorrupt", terr)
	}
	if cerr := p.Close(); !errors.Is(cerr, ErrCorrupt) {
		t.Fatalf("Close error = %v, want it to wrap ErrCorrupt", cerr)
	}
	if n := CorruptFileReads() - before; n != 1 {
		t.Fatalf("corrupt open counted %d times, want 1", n)
	}
}

// TestPackReader_CloseTranslates pins the close-only path: Close carries the
// deferred open error, so on a handle that is never read it is the only place
// corruption can surface.
func TestPackReader_CloseTranslates(t *testing.T) {
	path := writeCheckedPack(t, 16)

	// Corrupt the trailer's CRC-covered region so the open itself fails.
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)-8] ^= 0xFF
	if werr := os.WriteFile(path, b, 0o600); werr != nil {
		t.Fatal(werr)
	}

	p := OpenPack(path, packfile.ReaderOptions{})
	if cerr := p.Close(); !errors.Is(cerr, ErrCorrupt) {
		t.Fatalf("Close error = %v, want it to wrap ErrCorrupt", cerr)
	}
}

// Corruptf is the count for corruption a store finds itself: it wraps
// ErrCorrupt, keeps a wrapped cause reachable, and counts once.
func TestCorruptf_WrapsAndCounts(t *testing.T) {
	cause := errors.New("cause")
	before := CorruptFileReads()
	err := Corruptf("entry %d: %w", 7, cause)
	if !errors.Is(err, ErrCorrupt) || !errors.Is(err, cause) {
		t.Fatalf("Corruptf error = %v, want it to wrap ErrCorrupt and the cause", err)
	}
	if want := "stores: data corrupt: entry 7: cause"; err.Error() != want {
		t.Errorf("Corruptf message = %q, want %q", err.Error(), want)
	}
	if n := CorruptFileReads() - before; n != 1 {
		t.Errorf("Corruptf counted %d times, want 1", n)
	}
}

// A store's check runs inside a read callback, so its Corruptf error returns
// through the pack reader. The pack reader must not count it a second time.
func TestCorruptf_ThroughReadCallbackCountsOnce(t *testing.T) {
	p := OpenPack(writeCheckedPack(t, 16), packfile.ReaderOptions{})
	t.Cleanup(func() { _ = p.Close() })

	before := CorruptFileReads()
	err := p.ReadItem(0, func([]byte) error { return Corruptf("bad entry") })
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("ReadItem error = %v, want it to wrap ErrCorrupt", err)
	}
	if n := CorruptFileReads() - before; n != 1 {
		t.Errorf("callback corruption counted %d times, want 1", n)
	}
}

// The four streamhash damage errors classify as a damaged index. An
// unsupported version and a miss do not.
func TestIsDamagedIndex(t *testing.T) {
	for _, err := range []error{
		streamhash.ErrInvalidMagic, streamhash.ErrChecksumFailed,
		streamhash.ErrTruncatedFile, streamhash.ErrCorruptedIndex,
	} {
		if !IsDamagedIndex(fmt.Errorf("open: %w", err)) {
			t.Errorf("IsDamagedIndex(%v) = false, want true", err)
		}
	}
	for _, err := range []error{nil, streamhash.ErrInvalidVersion, streamhash.ErrNotFound, os.ErrNotExist} {
		if IsDamagedIndex(err) {
			t.Errorf("IsDamagedIndex(%v) = true, want false", err)
		}
	}
}
