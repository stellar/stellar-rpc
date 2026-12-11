package query

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/catalog"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/rpcv2test"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/hotchunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/ledger"
)

// seedHotLedgers commits the given seqs (contiguous from c's first ledger) as
// zero-tx ledgers, marks the chunk ready, and publishes the handle on r.
func seedHotLedgers(t *testing.T, cat *catalog.Catalog, r *Registry, c chunk.ID, seqs ...uint32) {
	t.Helper()
	lcms := make([][]byte, 0, len(seqs))
	for _, seq := range seqs {
		lcms = append(lcms, rpcv2test.ZeroTxLCMBytes(t, seq))
	}
	rpcv2test.SeedHotChunkLCMs(t, cat, c, func(db *hotchunk.DB) { r.PublishHandle(c, db) }, lcms...)
}

// borderFixture seeds two adjacent hot chunks, each with its first two ledgers
// committed (the events CF requires ingestion to start at the chunk's first
// ledger). latest is pinned to c1's FIRST ledger — one below c1's last committed
// one — so clamping at latest is distinguishable from data simply running out.
func borderFixture(t *testing.T) (*Registry, chunk.ID, chunk.ID) {
	t.Helper()
	cat := openTestCatalog(t, silentLogger())
	r := NewRegistry(cat, geometry.NewRetention(0, 0))
	const c0, c1 = chunk.ID(5), chunk.ID(6)
	seedHotLedgers(t, cat, r, c0, c0.FirstLedger(), c0.FirstLedger()+1)
	seedHotLedgers(t, cat, r, c1, c1.FirstLedger(), c1.FirstLedger()+1)
	r.SetLatestLedger(c1.FirstLedger(), CloseTimeAt(0))
	return r, c0, c1
}

func collectSeqs(t *testing.T, r *Registry, lo, hi uint32) []uint32 {
	t.Helper()
	a, err := r.NewReadView()
	require.NoError(t, err)
	defer a.Release()
	scan, err := a.ScanLedgers(lo, hi)
	require.NoError(t, err)
	var seqs []uint32
	for e, err := range scan {
		require.NoError(t, err)
		seqs = append(seqs, e.Seq)
	}
	return seqs
}

// TestScanLedgers_CrossesChunkBorder pins the flat iterator across a chunk
// border: one ascending sequence, no seam visible to the caller.
func TestScanLedgers_CrossesChunkBorder(t *testing.T) {
	r, c0, c1 := borderFixture(t)
	got := collectSeqs(t, r, c0.FirstLedger(), c1.FirstLedger())
	assert.Equal(t, []uint32{
		c0.FirstLedger(), c0.FirstLedger() + 1, c1.FirstLedger(),
	}, got, "the border chunk's entries follow the first chunk's, flat")
}

// TestScanLedgers_ClampsAtLatest pins that the internal clamp truncates the
// trailing edge: c1's FirstLedger()+1 is committed and would be yielded, but
// latest sits one below it, so a caller cannot iterate past the view's latestLedger.
func TestScanLedgers_ClampsAtLatest(t *testing.T) {
	r, c0, c1 := borderFixture(t)
	got := collectSeqs(t, r, c0.FirstLedger()+1, c1.FirstLedger()+500)
	assert.Equal(t, []uint32{
		c0.FirstLedger() + 1, c1.FirstLedger(),
	}, got, "entries stop at latest, not at the requested hi or the committed data")
}

// TestScanLedgers_BeyondLatestIsEmpty pins the valid-empty case: a range
// entirely above latest scans nothing and errors nothing.
func TestScanLedgers_BeyondLatestIsEmpty(t *testing.T) {
	r, _, c1 := borderFixture(t)
	got := collectSeqs(t, r, c1.FirstLedger()+100, c1.FirstLedger()+200)
	assert.Empty(t, got)
}

// TestScanLedgers_UnroutableChunkFailsUpFront pins that a chunk with no serving
// store fails at ScanLedgers, not mid-stream: the first two chunks resolve at call time.
func TestScanLedgers_UnroutableChunkFailsUpFront(t *testing.T) {
	cat := openTestCatalog(t, silentLogger())
	r := NewRegistry(cat, geometry.NewRetention(0, 0))
	const c1 = chunk.ID(6)
	seedHotLedgers(t, cat, r, c1, c1.FirstLedger())
	r.SetLatestLedger(c1.FirstLedger(), CloseTimeAt(0))

	a, err := r.NewReadView()
	require.NoError(t, err)
	defer a.Release()

	// The range starts in chunk 5, which has no store at all.
	_, err = a.ScanLedgers(chunk.ID(5).LastLedger(), c1.FirstLedger())
	require.ErrorIs(t, err, ErrUnavailable)
}

// TestScanLedgers_InvertedInputRejected pins that the internal clamp surfaces
// malformed input as ErrInvertedRange, same as calling ClampRange directly.
func TestScanLedgers_InvertedInputRejected(t *testing.T) {
	r, c0, _ := borderFixture(t)
	a, err := r.NewReadView()
	require.NoError(t, err)
	defer a.Release()
	_, err = a.ScanLedgers(c0.FirstLedger()+1, c0.FirstLedger())
	require.ErrorIs(t, err, ErrInvertedRange)
}

// TestScanLedgers_ColdHotBorder pins the cold-to-hot border at the scan level,
// by payload bytes: chunk c0 is BOTH frozen-cold and ready-hot (an empty hot DB
// is published for it), so the marker bytes written only to the cold pack prove
// cold-wins tier selection; c1's bytes round-trip the hot store. A border read
// served from the wrong tier cannot pass.
func TestScanLedgers_ColdHotBorder(t *testing.T) {
	cat := openTestCatalog(t, silentLogger())
	r := NewRegistry(cat, geometry.NewRetention(0, 0))
	const c0, c1 = chunk.ID(5), chunk.ID(6)

	// c0's cold pack: two marker payloads at the chunk's last two ledgers. The
	// pack covers only what the scan requests; AppendLedger stores raw bytes.
	packPath := cat.Layout().LedgerPackPath(c0)
	require.NoError(t, os.MkdirAll(filepath.Dir(packPath), 0o755))
	cw, err := ledger.NewColdWriter(packPath, c0.LastLedger()-1, ledger.ColdWriterOptions{})
	require.NoError(t, err)
	coldA, coldB := []byte("cold-payload-a"), []byte("cold-payload-b")
	require.NoError(t, cw.AppendLedger(c0.LastLedger()-1, coldA))
	require.NoError(t, cw.AppendLedger(c0.LastLedger(), coldB))
	require.NoError(t, cw.Commit())
	require.NoError(t, cat.FlipChunkFrozen(c0, geometry.KindLedgers))

	// c0 is ALSO ready-hot with a published (empty) handle: cold must win.
	emptyHot, err := hotchunk.Open(cat.Layout().HotChunkDirs(c0), c0, cat, silentLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = emptyHot.Close() })
	require.NoError(t, cat.FlipHotReady(c0))
	r.PublishHandle(c0, emptyHot)

	// c1 is hot with real committed ledgers.
	seedHotLedgers(t, cat, r, c1, c1.FirstLedger(), c1.FirstLedger()+1)
	r.SetLatestLedger(c1.FirstLedger()+1, CloseTimeAt(0))

	a, err := r.NewReadView()
	require.NoError(t, err)
	defer a.Release()

	scan, err := a.ScanLedgers(c0.LastLedger()-1, c1.FirstLedger()+1)
	require.NoError(t, err)
	var seqs []uint32
	var payloads [][]byte
	for e, ierr := range scan {
		require.NoError(t, ierr)
		seqs = append(seqs, e.Seq)
		payloads = append(payloads, append([]byte(nil), e.Bytes...)) // Bytes is borrowed
	}

	require.Equal(t, []uint32{
		c0.LastLedger() - 1, c0.LastLedger(), c1.FirstLedger(), c1.FirstLedger() + 1,
	}, seqs, "the flat walk crosses the cold-to-hot border")
	assert.Equal(t, coldA, payloads[0], "c0 served from the cold pack (cold-wins), not the empty hot DB")
	assert.Equal(t, coldB, payloads[1])
	assert.Equal(t, rpcv2test.ZeroTxLCMBytes(t, c1.FirstLedger()), payloads[2], "c1 round-trips the hot store")
	assert.Equal(t, rpcv2test.ZeroTxLCMBytes(t, c1.FirstLedger()+1), payloads[3])
}

// TestScanLedgers_ReportsOnlyChunksItReads pins that a scan reports a read
// for a chunk that it starts to read, when it leaves the chunk, and not for
// the chunk that it opens ahead: a scan that stops in its first chunk reports
// one read.
func TestScanLedgers_ReportsOnlyChunksItReads(t *testing.T) {
	cat := openTestCatalog(t, silentLogger())
	r := NewRegistry(cat, geometry.NewRetention(0, 0))
	const c0, c1 = chunk.ID(5), chunk.ID(6)

	// c0 is in an immutable file, c1 is in RocksDB.
	packPath := cat.Layout().LedgerPackPath(c0)
	require.NoError(t, os.MkdirAll(filepath.Dir(packPath), 0o755))
	cw, err := ledger.NewColdWriter(packPath, c0.LastLedger()-1, ledger.ColdWriterOptions{})
	require.NoError(t, err)
	require.NoError(t, cw.AppendLedger(c0.LastLedger()-1, []byte("a")))
	require.NoError(t, cw.AppendLedger(c0.LastLedger(), []byte("b")))
	require.NoError(t, cw.Commit())
	require.NoError(t, cat.FlipChunkFrozen(c0, geometry.KindLedgers))
	seedHotLedgers(t, cat, r, c1, c1.FirstLedger(), c1.FirstLedger()+1)
	r.SetLatestLedger(c1.FirstLedger()+1, CloseTimeAt(0))
	reads := recordReads(r)
	files := observedRead{StoreImmutableFiles, geometry.KindLedgers}
	rocksDB := observedRead{StoreRocksDB, geometry.KindLedgers}

	scan := func(stopAfter int) {
		t.Helper()
		*reads = nil
		a, err := r.NewReadView()
		require.NoError(t, err)
		defer a.Release()
		entries, err := a.ScanLedgers(c0.LastLedger()-1, c1.FirstLedger()+1)
		require.NoError(t, err)
		n := 0
		for e, ierr := range entries {
			require.NoError(t, ierr)
			if e.Seq == c1.FirstLedger() {
				require.Equal(t, []observedRead{files}, *reads, "the scan reports c0 when it leaves it")
			}
			if n++; n == stopAfter {
				break
			}
		}
		require.Equal(t, stopAfter, n)
	}

	scan(1) // stops in c0, with c1 open ahead
	require.Equal(t, []observedRead{files}, *reads, "the chunk that the scan opened ahead has no read")

	scan(4) // reads both chunks
	require.Equal(t, []observedRead{files, rocksDB}, *reads, "each chunk that the scan reads has one read")
}

// coldMarkerPack writes a one-entry cold pack for chunk c at its first ledger
// and freezes the ledgers kind, so the chunk routes cold.
func coldMarkerPack(t *testing.T, cat *catalog.Catalog, c chunk.ID) {
	t.Helper()
	rpcv2test.WriteFrozenLedgerPack(t, cat, c, []byte("cold"))
}

// TestScanLedgers_LateChunkFailureSurfacesAtPosition pins the walker's lazy
// branch: a scan spanning three chunks whose THIRD has no serving store yields
// the first two chunks' entries and then the failure at its own position — the
// one-ahead prefetch drops the error and the walk retries and surfaces it when
// it reaches the chunk.
func TestScanLedgers_LateChunkFailureSurfacesAtPosition(t *testing.T) {
	cat := openTestCatalog(t, silentLogger())
	r := NewRegistry(cat, geometry.NewRetention(0, 0))
	const c0, c1, c2 = chunk.ID(5), chunk.ID(6), chunk.ID(7)
	seedHotLedgers(t, cat, r, c0, c0.FirstLedger(), c0.FirstLedger()+1)
	seedHotLedgers(t, cat, r, c1, c1.FirstLedger(), c1.FirstLedger()+1)
	// c2: nothing at all — unroutable, but only discovered mid-stream.
	r.SetLatestLedger(c2.FirstLedger(), CloseTimeAt(0))

	a, err := r.NewReadView()
	require.NoError(t, err)
	defer a.Release()

	scan, err := a.ScanLedgers(c0.FirstLedger(), c2.FirstLedger())
	require.NoError(t, err, "the first two chunks resolve at call time; the third does not fail the call")

	var seqs []uint32
	var scanErr error
	for e, ierr := range scan {
		if ierr != nil {
			scanErr = ierr
			break
		}
		seqs = append(seqs, e.Seq)
	}
	assert.Equal(t, []uint32{
		c0.FirstLedger(), c0.FirstLedger() + 1, c1.FirstLedger(), c1.FirstLedger() + 1,
	}, seqs, "everything before the broken chunk streams out first")
	require.ErrorIs(t, scanErr, ErrUnavailable, "the failure surfaces at the chunk's own position")
}

// TestScanLedgers_CountsUnavailableOnce pins that a chunk with no store counts
// one time, at its own position, and not also when the walk opens it ahead:
// a scan that stops before the chunk counts nothing for it.
func TestScanLedgers_CountsUnavailableOnce(t *testing.T) {
	cat := openTestCatalog(t, silentLogger())
	r := NewRegistry(cat, geometry.NewRetention(0, 0))
	const c0, c1, c2 = chunk.ID(5), chunk.ID(6), chunk.ID(7)
	seedHotLedgers(t, cat, r, c0, c0.FirstLedger(), c0.FirstLedger()+1)
	seedHotLedgers(t, cat, r, c1, c1.FirstLedger(), c1.FirstLedger()+1)
	// c2 has no store. The walk opens it ahead while it reads c1.
	r.SetLatestLedger(c2.FirstLedger(), CloseTimeAt(0))

	// scan reads up to stopAfter ledgers and returns the error of the scan.
	scan := func(stopAfter int) error {
		t.Helper()
		a, err := r.NewReadView()
		require.NoError(t, err)
		defer a.Release()
		entries, err := a.ScanLedgers(c0.FirstLedger(), c2.FirstLedger())
		require.NoError(t, err)
		n := 0
		for _, ierr := range entries {
			if ierr != nil {
				return ierr
			}
			if n++; n == stopAfter {
				break
			}
		}
		return nil
	}

	before := UnavailableResolves()
	require.NoError(t, scan(3), "the scan stops in c1, after it opened c2 ahead")
	assert.Equal(t, before, UnavailableResolves(), "no read got to the chunk with no store")

	require.ErrorIs(t, scan(100), ErrUnavailable)
	assert.Equal(t, before+1, UnavailableResolves(), "one chunk with no store counts one time")
}

// TestLedgerWalk_WindowAndBackstop pins the walker's reader window directly: at
// most two chunks are open at any step, passing a chunk closes its cold reader,
// and closeAll (the Release backstop) drains whatever is still held — proven
// with a sentinel closer — and is idempotent.
func TestLedgerWalk_WindowAndBackstop(t *testing.T) {
	a, _ := viewFor(t, func(cat *catalog.Catalog, _ *Registry) {
		for _, c := range []chunk.ID{5, 6, 7} {
			coldMarkerPack(t, cat, c)
		}
	})

	w := &ledgerWalk{view: a, chunks: []chunk.ID{5, 6, 7}}
	require.NoError(t, w.openAt(0))
	require.NoError(t, w.openAt(1))
	require.Len(t, w.open, 2, "the window holds two readers")
	for i, c := range w.open {
		assert.NotNil(t, c.close, "chunk index %d is cold and owed a close", i)
	}

	// Advance past chunk index 0: its reader closes, the window slides.
	w.closeChunk(0)
	require.NoError(t, w.openAt(2))
	assert.Len(t, w.open, 2, "the window never exceeds two readers")

	// The backstop drains everything still held; the sentinel proves the
	// closers actually run, and a second closeAll is a no-op.
	closed := false
	w.open[9] = openChunk{close: func() error { closed = true; return nil }}
	require.NoError(t, w.closeAll())
	assert.True(t, closed, "closeAll runs the held closers")
	assert.Empty(t, w.open, "the walk owes nothing after closeAll")
	require.NoError(t, w.closeAll())
}

// TestScanLedgers_EarlyBreakThenRelease pins the backstop through the public
// surface: breaking out of a scan mid-chunk leaves cold readers held, and
// Release drains them (the registered backstop) without error.
func TestScanLedgers_EarlyBreakThenRelease(t *testing.T) {
	cat := openTestCatalog(t, silentLogger())
	r := NewRegistry(cat, geometry.NewRetention(0, 0))
	require.NoError(t, cat.FlipHotReady(999)) // acquisition needs a ready live chunk
	for _, c := range []chunk.ID{5, 6} {
		coldMarkerPack(t, cat, c)
	}
	r.SetLatestLedger(chunk.ID(6).LastLedger(), CloseTimeAt(0))

	a, err := r.NewReadView()
	require.NoError(t, err)

	scan, err := a.ScanLedgers(chunk.ID(5).FirstLedger(), chunk.ID(6).FirstLedger())
	require.NoError(t, err)
	for range scan {
		break // abandon the scan with both cold readers open
	}
	require.Len(t, a.closers, 1, "the walk's backstop is registered with the view")
	a.Release() // must close the held readers; a double release stays a no-op
	assert.Nil(t, a.closers)
	a.Release()
}
