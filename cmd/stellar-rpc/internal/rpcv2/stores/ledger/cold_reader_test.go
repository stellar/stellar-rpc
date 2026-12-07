package ledger

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/packfile"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores"
)

func newTestColdReader(t *testing.T, path string) *ColdReader {
	t.Helper()
	c, err := OpenColdReader(path, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestOpenColdReader_ValidatesInputs(t *testing.T) {
	_, err := OpenColdReader("", nil)
	require.ErrorIs(t, err, stores.ErrInvalidConfig)
}

func TestColdReader_RoundTripVariousSizes(t *testing.T) {
	for _, n := range []int{1, 3, 7, 10} {
		t.Run(fmt.Sprintf("n=%d", n), func(t *testing.T) {
			const firstSeq uint32 = 1_000_000
			path, raws := writeFixturePack(t, firstSeq, n)
			c := newTestColdReader(t, path)

			last, err := c.LastSeq()
			require.NoError(t, err)
			assert.Equal(t, firstSeq+uint32(n)-1, last)

			for i := range n {
				seq := firstSeq + uint32(i)
				got, err := readLedgerRaw(c, seq)
				require.NoError(t, err)
				assert.Equal(t, raws[i], got, "ledger %d byte-equality", seq)

				var decoded xdr.LedgerCloseMeta
				require.NoError(t, decoded.UnmarshalBinary(got))
				require.NotNil(t, decoded.V1)
				assert.Equal(t, xdr.Uint32(seq), decoded.V1.LedgerHeader.Header.LedgerSeq)
			}

			var seen [][]byte
			for e, err := range c.IterateLedgers(firstSeq, firstSeq+uint32(n)-1) {
				require.NoError(t, err)
				// Entry.Bytes is borrowed and reused across iterations; copy to retain.
				seen = append(seen, append([]byte(nil), e.Bytes...))
			}
			assert.Equal(t, raws, seen)
		})
	}
}

func TestColdReader_WithLedgerOutOfRangeErrors(t *testing.T) {
	const firstSeq uint32 = 1_000
	path, _ := writeFixturePack(t, firstSeq, 10)
	c := newTestColdReader(t, path)

	_, err := readLedgerRaw(c, firstSeq-1)
	require.ErrorIs(t, err, stores.ErrOutOfRange)

	last, err := c.LastSeq()
	require.NoError(t, err)
	_, err = readLedgerRaw(c, last+1)
	assert.ErrorIs(t, err, stores.ErrOutOfRange)
}

func TestColdReader_IterateLedgersStartGreaterThanEndErrors(t *testing.T) {
	path, _ := writeFixturePack(t, 100, 10)
	c := newTestColdReader(t, path)

	var sawErr error
	count := 0
	for _, err := range c.IterateLedgers(50, 10) {
		if err != nil {
			sawErr = err
			continue
		}
		count++
	}
	require.ErrorIs(t, sawErr, stores.ErrOutOfRange)
	assert.Zero(t, count)
}

func TestColdReader_IterateLedgersOutOfRangeErrors(t *testing.T) {
	const firstSeq uint32 = 100
	path, raws := writeFixturePack(t, firstSeq, 10)
	c := newTestColdReader(t, path)

	// In-bounds happy path still works.
	var seenSeqs []uint32
	var seenBytes [][]byte
	for e, err := range c.IterateLedgers(firstSeq, firstSeq+9) {
		require.NoError(t, err)
		seenSeqs = append(seenSeqs, e.Seq)
		// Entry.Bytes is borrowed and reused across iterations; copy to retain.
		seenBytes = append(seenBytes, append([]byte(nil), e.Bytes...))
	}
	assert.Equal(t,
		[]uint32{100, 101, 102, 103, 104, 105, 106, 107, 108, 109},
		seenSeqs)
	assert.Equal(t, raws, seenBytes)

	// Any out-of-range portion errors and yields no entries.
	cases := []struct {
		name       string
		start, end uint32
	}{
		{"start below firstSeq, end in bounds", 50, 105},
		{"start in bounds, end above lastSeq", 105, 200},
		{"both straddling", 50, 200},
		{"fully below", 0, 99},
		{"fully above", 200, 300},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var sawErr error
			var seen []uint32
			for e, err := range c.IterateLedgers(tc.start, tc.end) {
				if err != nil {
					sawErr = err
					continue
				}
				seen = append(seen, e.Seq)
			}
			require.ErrorIs(t, sawErr, stores.ErrOutOfRange)
			assert.Empty(t, seen)
		})
	}
}

func TestColdReader_IterateLedgersBreakMidWalk(t *testing.T) {
	const firstSeq uint32 = 1
	path, _ := writeFixturePack(t, firstSeq, 10)
	c := newTestColdReader(t, path)

	var seen []uint32
	for e, err := range c.IterateLedgers(firstSeq, firstSeq+9) {
		require.NoError(t, err)
		seen = append(seen, e.Seq)
		if len(seen) == 3 {
			break
		}
	}
	assert.Equal(t, []uint32{1, 2, 3}, seen)
}

// TestColdReader_LazyOpen — OpenColdReader on a bogus path
// succeeds (no I/O); the failure surfaces only on the first
// method call.
func TestColdReader_LazyOpen(t *testing.T) {
	c, err := OpenColdReader(filepath.Join(t.TempDir(), "does-not-exist.pack"), nil)
	require.NoError(t, err, "OpenColdReader must not do I/O")
	t.Cleanup(func() { _ = c.Close() })

	_, err = c.LastSeq()
	require.Error(t, err)
}

func TestColdReader_RejectsWrongAppDataSize(t *testing.T) {
	// Every blob carries a valid version byte, so the size check (which runs
	// after the version check) is what fires. appDataSize is 5: too long and
	// too short both refuse, and the 1-byte case pins that the firstSeq read
	// never runs on a blob that only holds the version byte.
	for _, tc := range []struct {
		name string
		ad   []byte
	}{
		{"too long", []byte{coldAppDataVersion, 's', 'e', 'v', 'e', 'n', 'b'}},
		{"version byte only", []byte{coldAppDataVersion}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "bad-appdata.pack")
			pw, err := packfile.Create(path, packfile.WriterOptions{
				ItemsPerRecord: 1,
				Format:         formatLedgerCold,
			})
			require.NoError(t, err)
			require.NoError(t, pw.AppendItem([]byte("v")))
			require.NoError(t, pw.Finish(tc.ad))

			c, err := OpenColdReader(path, nil)
			require.NoError(t, err)
			t.Cleanup(func() { _ = c.Close() })
			before := stores.CorruptFileReads()
			_, err = c.LastSeq()
			require.ErrorIs(t, err, stores.ErrCorrupt)
			assert.Contains(t, err.Error(), "AppData")
			// The pack itself is valid: the count comes from the header check.
			assert.Greater(t, stores.CorruptFileReads(), before)
		})
	}
}

// A pack with no AppData has no version byte, so it is a bad file and not an
// upgrade problem: it counts.
func TestColdReader_EmptyAppDataIsCorrupt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "no-appdata.pack")
	pw, err := packfile.Create(path, packfile.WriterOptions{
		ItemsPerRecord: 1,
		Format:         formatLedgerCold,
	})
	require.NoError(t, err)
	require.NoError(t, pw.AppendItem([]byte("v")))
	require.NoError(t, pw.Finish(nil))

	c, err := OpenColdReader(path, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	before := stores.CorruptFileReads()
	_, err = c.LastSeq()
	require.ErrorIs(t, err, stores.ErrCorrupt)
	assert.Greater(t, stores.CorruptFileReads(), before)
}

func TestColdReader_RejectsNewerAppDataVersion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "newer-appdata.pack")
	pw, err := packfile.Create(path, packfile.WriterOptions{
		ItemsPerRecord: 1,
		Format:         formatLedgerCold,
	})
	require.NoError(t, err)
	require.NoError(t, pw.AppendItem([]byte("v")))
	// A longer blob under an unknown version byte must report as a version
	// problem, not a size mismatch.
	require.NoError(t, pw.Finish([]byte{coldAppDataVersion + 1, 0, 0, 0, 2, 9}))

	c, err := OpenColdReader(path, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	_, err = c.LastSeq()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "written by a newer stellar-rpc")
	require.NotErrorIs(t, err, stores.ErrCorrupt, "an unknown version is an upgrade problem, not damage")
}

func TestColdReader_RejectsWrongFormat(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wrong-format.pack")
	pw, err := packfile.Create(path, packfile.WriterOptions{
		ItemsPerRecord: 1,
		Format:         formatLedgerCold + 1,
	})
	require.NoError(t, err)
	require.NoError(t, pw.AppendItem([]byte("v")))
	require.NoError(t, pw.Finish(make([]byte, 4)))

	c, err := OpenColdReader(path, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	_, err = c.LastSeq()
	require.ErrorIs(t, err, stores.ErrCorrupt)
	assert.Contains(t, err.Error(), "format")
}

func TestColdReader_CloseIsIdempotent(t *testing.T) {
	path, _ := writeFixturePack(t, 1, 1)
	c, err := OpenColdReader(path, nil)
	require.NoError(t, err)
	require.NoError(t, c.Close())
	require.NoError(t, c.Close())
}

// TestColdReader_LastSeqOverflowRejected constructs a pack where
// firstSeq + TotalItems would overflow uint32 and asserts the
// reader rejects on first method call. Bypasses ColdWriter (whose
// own nextSeq counter would also overflow) by writing the pack at
// the packfile layer directly.
func TestColdReader_LastSeqOverflowRejected(t *testing.T) {
	path := filepath.Join(t.TempDir(), "overflow.pack")
	pw, err := packfile.Create(path, packfile.WriterOptions{
		ItemsPerRecord: 1,
		Format:         formatLedgerCold,
	})
	require.NoError(t, err)
	for i := range 3 {
		require.NoError(t, pw.AppendItem([]byte{byte(i)}))
	}
	var ad [appDataSize]byte
	ad[0] = coldAppDataVersion
	binary.BigEndian.PutUint32(ad[1:], math.MaxUint32-1) // firstSeq = MaxUint32-1, items=3 → overflow
	require.NoError(t, pw.Finish(ad[:]))

	c, err := OpenColdReader(path, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	_, err = c.LastSeq()
	require.ErrorIs(t, err, stores.ErrCorrupt)
	assert.Contains(t, err.Error(), "overflows")
}

func TestColdReader_ConcurrentReadsRaceFree(t *testing.T) {
	const firstSeq uint32 = 0
	const n = 50
	path, _ := writeFixturePack(t, firstSeq, n)
	c, err := OpenColdReader(path, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	var wg sync.WaitGroup
	var stop atomic.Bool
	const workers = 4
	for range workers {
		wg.Go(func() {
			for i := uint32(0); !stop.Load(); i++ {
				_, _ = readLedgerRaw(c, i%n)
			}
		})
		wg.Go(func() {
			for !stop.Load() {
				for _, err := range c.IterateLedgers(firstSeq, firstSeq+n-1) {
					if err != nil {
						break
					}
				}
			}
		})
	}

	time.Sleep(50 * time.Millisecond)
	stop.Store(true)
	wg.Wait()
}

func TestColdReader_SharedDecompressorAcrossPacks(t *testing.T) {
	// Two readers built from different packs implicitly share the
	// package-level coldPackDecoder. This test guards against a
	// regression where a future change gives each reader its own
	// decoder and breaks the lookup-bytes-match contract.
	pathA, rawA := writeFixturePack(t, 1_000, 5)
	pathB, rawB := writeFixturePack(t, 9_000, 5)

	cA, err := OpenColdReader(pathA, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cA.Close() })

	cB, err := OpenColdReader(pathB, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cB.Close() })

	for i := range 5 {
		gotA, err := readLedgerRaw(cA, 1_000+uint32(i))
		require.NoError(t, err)
		assert.Equal(t, rawA[i], gotA)

		gotB, err := readLedgerRaw(cB, 9_000+uint32(i))
		require.NoError(t, err)
		assert.Equal(t, rawB[i], gotB)
	}

	require.NoError(t, cA.Close())
	got, err := readLedgerRaw(cB, 9_002)
	require.NoError(t, err)
	assert.Equal(t, rawB[2], got)
}

func TestMissingPackOpens_CountsAbsentFile(t *testing.T) {
	c, err := OpenColdReader(filepath.Join(t.TempDir(), "gone.pack"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	before := MissingPackOpens()
	_, err = c.LastSeq()
	require.Error(t, err)
	assert.Equal(t, before+1, MissingPackOpens(),
		"routing only opens packs the snapshot holds, so a missing file must count")

	// The header load is cached; a second read must not double-count.
	_, err = readLedgerRaw(c, 2)
	require.Error(t, err)
	assert.Equal(t, before+1, MissingPackOpens())
}

// TestColdReader_WithLedgerPassesCallbackErrorThrough pins the fnErr-capture
// discipline: a caller's error must come back exactly as given, not
// reclassified as a store failure by the pack handle's translation.
func TestColdReader_WithLedgerPassesCallbackErrorThrough(t *testing.T) {
	const firstSeq uint32 = 1_000
	path, _ := writeFixturePack(t, firstSeq, 4)
	c := newTestColdReader(t, path)

	sentinel := errors.New("caller said no")
	calls := 0
	err := c.WithLedger(firstSeq+1, func(raw []byte) error {
		calls++
		assert.NotEmpty(t, raw, "the read itself succeeded")
		return sentinel
	})
	require.ErrorIs(t, err, sentinel)
	assert.Equal(t, sentinel, err, "the callback's error is not translated")
	assert.Equal(t, 1, calls)
}

// TestColdReader_CorruptAppDataIsCorrupt covers the metadata-open path, which
// reaches the packfile through Trailer/AppData rather than a record read. Its
// errors have to carry the same sentinel: a caller distinguishing corruption
// from a missing file cannot be asked to know which of a reader's internals
// happened to fail.
func TestColdReader_CorruptAppDataIsCorrupt(t *testing.T) {
	path, _ := writeFixturePack(t, 100, 8)

	// App data sits immediately before the 44-byte trailer; the reader now
	// covers it with a CRC32C, so one flipped bit must fail the open.
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	const trailerSize = 44
	b[len(b)-trailerSize-1] ^= 0x01
	require.NoError(t, os.WriteFile(path, b, 0o600))

	for _, tc := range []struct {
		name string
		call func(c *ColdReader) error
	}{
		{"LastSeq", func(c *ColdReader) error { _, err := c.LastSeq(); return err }},
		{"WithLedger", func(c *ColdReader) error {
			return c.WithLedger(100, func([]byte) error { return nil })
		}},
		// Close waits for the background open, so on a reader that is
		// closed without being read it is the FIRST place corruption
		// surfaces — and the only one, since nothing else ran.
		{"Close", func(c *ColdReader) error { return c.Close() }},
		{"IterateLedgers", func(c *ColdReader) error {
			for _, err := range c.IterateLedgers(100, 101) {
				if err != nil {
					return err
				}
			}
			return nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestColdReader(t, path)
			require.ErrorIs(t, tc.call(c), stores.ErrCorrupt)
		})
	}
}
