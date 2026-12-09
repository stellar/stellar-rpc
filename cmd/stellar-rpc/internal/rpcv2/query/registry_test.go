package query

import (
	"bytes"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	supportlog "github.com/stellar/go-stellar-sdk/support/log"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/catalog"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/rpcv2test"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/hotchunk"
)

func newTestLogger(buf *bytes.Buffer) *supportlog.Entry {
	log := supportlog.New()
	log.SetLevel(logrus.DebugLevel)
	log.SetOutput(buf)
	return log
}

func silentLogger() *supportlog.Entry {
	return rpcv2test.SilentLogger()
}

func openTestCatalog(t *testing.T, logger *supportlog.Entry) *catalog.Catalog {
	t.Helper()
	cat, _ := rpcv2test.OpenTestCatalogWith(t, geometry.ChunksPerTxhashIndex, logger)
	return cat
}

func newTestRegistry(t *testing.T, size uint32, earliest chunk.ID) (*Registry, *catalog.Catalog) {
	t.Helper()
	cat := openTestCatalog(t, silentLogger())
	return NewRegistry(cat, geometry.NewRetention(size, earliest)), cat
}

// makeReadyHotChunk creates a real hot DB dir for chunk c and marks its key ready,
// leaving no open handle — the on-disk state OpenRegistry reopens.
func makeReadyHotChunk(t *testing.T, cat *catalog.Catalog, c chunk.ID) {
	t.Helper()
	db, err := hotchunk.Open(cat.Layout().HotChunkDirs(c), c, cat, silentLogger())
	require.NoError(t, err)
	require.NoError(t, db.Close())
	require.NoError(t, cat.FlipHotReady(c))
}

// TestOpenRegistry pins that the constructor returns a serving-ready registry:
// every completed ready chunk's handle reopened and published, the caller's live
// handle published under its own chunk (not a second open), and the latest
// ledger seeded — no half-initialized state is observable.
func TestOpenRegistry(t *testing.T) {
	cat := openTestCatalog(t, silentLogger())
	for _, c := range []chunk.ID{5, 6, 7} {
		makeReadyHotChunk(t, cat, c)
	}
	live, err := hotchunk.OpenExisting(cat.Layout().HotChunkDirs(7), 7, cat, silentLogger())
	require.NoError(t, err)

	r, err := OpenRegistry(cat, geometry.NewRetention(0, 0), live, 70_500)
	require.NoError(t, err)
	defer r.Close()

	_, ok5 := r.Handle(5)
	_, ok6 := r.Handle(6)
	got7, ok7 := r.Handle(7)
	assert.True(t, ok5, "completed ready chunk published")
	assert.True(t, ok6, "completed ready chunk published")
	require.True(t, ok7, "live chunk published")
	assert.Same(t, live, got7, "the live handle is the caller's, not a second open")
	assert.Equal(t, uint32(70_500), r.LatestLedger(), "latest ledger seeded")
}

func TestSetLatestLedger(t *testing.T) {
	r, _ := newTestRegistry(t, 0, 0)
	assert.Equal(t, uint32(0), r.LatestLedger())
	r.SetLatestLedger(42, CloseTimeAt(4242))
	assert.Equal(t, uint32(42), r.LatestLedger())
}

func TestHasCommittedSinceBoot(t *testing.T) {
	r, _ := newTestRegistry(t, 0, 0)
	r.SeedLatestAtBoot(42)
	assert.False(t, r.HasCommittedSinceBoot())

	r.SetLatestLedger(42, CloseTimeAt(4242))
	assert.False(t, r.HasCommittedSinceBoot(),
		"re-stamping the boot ledger's close time is not a commit")

	r.SetLatestLedger(43, CloseTimeAt(4343))
	assert.True(t, r.HasCommittedSinceBoot())
}

func TestReadView_LatestCloseTime(t *testing.T) {
	r, cat := newTestRegistry(t, 0, 0)
	require.NoError(t, cat.FlipHotReady(5))

	r.SetLatestLedger(42, UnknownCloseTime()) // the boot seeding: no close time yet
	a, err := r.NewReadView()
	require.NoError(t, err)
	_, ok := a.LatestCloseTime()
	assert.False(t, ok, "no close time stamped yet")
	a.Release()

	// A ledger closed at the epoch is a timestamp, not an absence: unknown is
	// carried by the stamp itself, so zero survives the round trip as known.
	r.SetLatestLedger(42, CloseTimeAt(0))
	a, err = r.NewReadView()
	require.NoError(t, err)
	epoch, ok := a.LatestCloseTime()
	assert.True(t, ok, "midnight 1970 is a close time")
	assert.Equal(t, int64(0), epoch)
	a.Release()

	r.SetLatestLedger(43, CloseTimeAt(4343))
	a, err = r.NewReadView()
	require.NoError(t, err)
	defer a.Release()
	assert.Equal(t, uint32(43), a.LatestLedger())
	ct, ok := a.LatestCloseTime()
	assert.True(t, ok)
	assert.Equal(t, int64(4343), ct, "seq and close time publish as one pair")
}

func TestReadView_OldestCloseTime(t *testing.T) {
	r, cat := newTestRegistry(t, 0, 3) // full history, floor pinned at chunk 3
	require.NoError(t, cat.FlipHotReady(5))

	a, err := r.NewReadView()
	require.NoError(t, err)
	_, ok := a.OldestCloseTime()
	assert.False(t, ok, "nothing recorded yet")
	a.RecordOldestCloseTime(333)
	a.Release()

	a, err = r.NewReadView()
	require.NoError(t, err)
	ct, ok := a.OldestCloseTime()
	assert.True(t, ok)
	assert.Equal(t, int64(333), ct, "a view's record reaches later views")
	a.Release()

	// A recorded seq that no longer matches the view's floor (a stale entry
	// from before the floor moved) must read as a miss, never as the wrong
	// ledger's close time. The view API cannot write a stale seq (it stamps its
	// own floor), so simulate the moved floor by writing the cache directly.
	r.oldest.Store(&ledgerStamp{seq: chunk.ID(2).FirstLedger(), closeTime: CloseTimeAt(222)})
	a, err = r.NewReadView()
	require.NoError(t, err)
	defer a.Release()
	_, ok = a.OldestCloseTime()
	assert.False(t, ok, "stale seq is a miss")
}

// TestNewReadView_FloorDerivation pins that the view floor is Retention.FloorAt
// anchored on the highest ready hot chunk minus one.
func TestNewReadView_FloorDerivation(t *testing.T) {
	tests := []struct {
		name     string
		size     uint32
		earliest chunk.ID
		ready    []chunk.ID
		want     chunk.ID
	}{
		{"full history ignores the frontier", 0, 3, []chunk.ID{5, 6}, 3},
		{"sliding window from the frontier", 3, 0, []chunk.ID{5, 6, 7}, 4},       // frontier 6, 6-3+1
		{"sliding clamped to earliest", 10, 2, []chunk.ID{5, 6, 7}, 2},           // 6-10+1 < 2
		{"young store: chunk 0 ready, nothing complete", 3, 2, []chunk.ID{0}, 2}, // anchor -1
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r, cat := newTestRegistry(t, tc.size, tc.earliest)
			for _, c := range tc.ready {
				require.NoError(t, cat.FlipHotReady(c))
			}
			a, err := r.NewReadView()
			require.NoError(t, err)
			defer a.Release()
			assert.Equal(t, tc.want, a.FloorChunk())
		})
	}
}

func TestReadViewRelease_Idempotent(t *testing.T) {
	r, cat := newTestRegistry(t, 0, 0)
	require.NoError(t, cat.FlipHotReady(5))

	a, err := r.NewReadView()
	require.NoError(t, err)
	a.Release()
	a.Release() // must be a no-op: releasing the snapshot twice is a double-free
}

// TestNewReadView_FloorPinnedToSnapshot pins that the floor is fixed at the acquisition
// instant: a chunk opened after acquisition raises a later view's floor but
// never the earlier one's.
func TestNewReadView_FloorPinnedToSnapshot(t *testing.T) {
	r, cat := newTestRegistry(t, 2, 0) // sliding window of 2 chunks
	require.NoError(t, cat.FlipHotReady(5))
	require.NoError(t, cat.FlipHotReady(6)) // live chunk 6, frontier 5

	a1, err := r.NewReadView()
	require.NoError(t, err)
	defer a1.Release()
	assert.Equal(t, chunk.ID(4), a1.FloorChunk()) // 5-2+1

	require.NoError(t, cat.FlipHotReady(7)) // live chunk advances to 7, frontier 6

	a2, err := r.NewReadView()
	require.NoError(t, err)
	defer a2.Release()
	assert.Equal(t, chunk.ID(5), a2.FloorChunk(), "a fresh view sees the advanced frontier")
	assert.Equal(t, chunk.ID(4), a1.FloorChunk(), "the earlier view's floor is unchanged")
}

// TestNewReadView_CapturesStateAtAcquisitionInstant pins that all three loads are frozen
// at acquisition: latest ledger and handle set reflect the instant NewReadView ran, not later
// mutations.
func TestNewReadView_CapturesStateAtAcquisitionInstant(t *testing.T) {
	r, cat := newTestRegistry(t, 0, 0)
	require.NoError(t, cat.FlipHotReady(5))
	require.NoError(t, cat.FlipHotReady(6))
	r.SetLatestLedger(65_000, CloseTimeAt(650))
	r.PublishHandle(5, &hotchunk.DB{})

	a, err := r.NewReadView()
	require.NoError(t, err)
	defer a.Release()

	// Mutate every piece of serving state after acquisition.
	r.SetLatestLedger(70_000, CloseTimeAt(700))
	require.NoError(t, cat.FlipHotReady(7))
	r.PublishHandle(7, &hotchunk.DB{})
	r.DiscardHandle(5)

	assert.Equal(t, uint32(65_000), a.LatestLedger(), "latest ledger frozen at acquisition")

	_, has5 := a.handles.byChunk[5]
	_, has7 := a.handles.byChunk[7]
	assert.True(t, has5, "handle present at acquisition is retained")
	assert.False(t, has7, "handle published after acquisition is not visible")
}

// TestHotHandles_CopyOnWrite pins that publish/discard replace the map wholesale
// and never mutate a map already loaded by a query.
func TestHotHandles_CopyOnWrite(t *testing.T) {
	r, _ := newTestRegistry(t, 0, 0)
	r.PublishHandle(5, &hotchunk.DB{})

	loaded := r.handles.Load()

	r.PublishHandle(6, &hotchunk.DB{})
	_, has6 := loaded.byChunk[6]
	assert.False(t, has6, "publish must not mutate a previously loaded map")

	r.DiscardHandle(5)
	_, has5 := loaded.byChunk[5]
	assert.True(t, has5, "discard must not mutate a previously loaded map")

	// The live map reflects both mutations.
	live := r.handles.Load()
	_, live5 := live.byChunk[5]
	_, live6 := live.byChunk[6]
	assert.False(t, live5)
	assert.True(t, live6)
}

// publishReadyHandle makes a ready on-disk chunk and publishes an open handle to it.
func publishReadyHandle(t *testing.T, r *Registry, cat *catalog.Catalog, c chunk.ID) {
	t.Helper()
	makeReadyHotChunk(t, cat, c)
	db, err := hotchunk.OpenExisting(cat.Layout().HotChunkDirs(c), c, cat, silentLogger())
	require.NoError(t, err)
	r.PublishHandle(c, db)
}

// TestDiscardThenTryCloseHandle pins the retire path: DiscardHandle unpublishes the
// handle into the closing set, TryCloseHandle closes the idle handle, and a repeat
// TryCloseHandle is a no-op (nothing left pending). This is the close-retry seam
// the deferred-deletion fix relies on — the handle survives in closing across the
// discard and the (later) close.
func TestDiscardThenTryCloseHandle(t *testing.T) {
	cat := openTestCatalog(t, silentLogger())
	r := NewRegistry(cat, geometry.NewRetention(0, 0))
	publishReadyHandle(t, r, cat, 5)

	r.DiscardHandle(5)
	_, ok := r.Handle(5)
	assert.False(t, ok, "discarded handle is unpublished")

	assert.True(t, r.TryCloseHandle(5), "idle discarded handle closes")
	assert.True(t, r.TryCloseHandle(5), "second call: nothing pending")

	// DiscardHandle for a chunk not published is a harmless no-op (the retry case).
	r.DiscardHandle(5)
	assert.True(t, r.TryCloseHandle(5), "no-op discard leaves nothing to close")
}

// TestTryCloseHandle_BusyRetainsThenRetryDrains pins the retry behavior the fix
// promises: while a reader is in flight, TryCloseHandle reports false and keeps the
// handle in the closing set; once the reader drains, a later call closes it and
// removes it. A parked ledger scan holds the store's lock to force the busy path.
func TestTryCloseHandle_BusyRetainsThenRetryDrains(t *testing.T) {
	cat := openTestCatalog(t, silentLogger())
	r := NewRegistry(cat, geometry.NewRetention(0, 0))
	const c chunk.ID = 5

	db, err := hotchunk.Open(cat.Layout().HotChunkDirs(c), c, cat, silentLogger())
	require.NoError(t, err)
	rpcv2test.IngestLedger(t, db, c.FirstLedger(), rpcv2test.ZeroTxLCMBytes(t, c.FirstLedger()))
	r.PublishHandle(c, db)

	// Park a reader inside a ledger scan so the store's read-lock stays held,
	// which makes CloseIfIdle (under TryCloseHandle) report busy.
	parked, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		first := true
		for _, ierr := range db.Ledgers().IterateLedgers(c.FirstLedger(), c.FirstLedger()) {
			if ierr != nil {
				return
			}
			if first {
				close(parked)
				<-release
				first = false
			}
		}
	}()
	<-parked

	r.DiscardHandle(c)
	require.False(t, r.TryCloseHandle(c), "reader in flight → close deferred")
	_, retained := r.closing[c]
	assert.True(t, retained, "the handle is retained in closing for a later retry")

	close(release)
	<-done

	require.True(t, r.TryCloseHandle(c), "after the reader drains, the retained handle closes")
	_, stillThere := r.closing[c]
	assert.False(t, stillThere, "closing is drained once the handle closes")
}

// TestClose_ClosesAndClearsHandles pins that shutdown closes every hot handle —
// both published and awaiting-close — and empties both sets. A second Close is a
// no-op (idempotent handle Close, e.g. the live chunk the ingestion loop closes).
func TestClose_ClosesAndClearsHandles(t *testing.T) {
	cat := openTestCatalog(t, silentLogger())
	r := NewRegistry(cat, geometry.NewRetention(0, 0))
	publishReadyHandle(t, r, cat, 5)
	publishReadyHandle(t, r, cat, 6)

	// Discard 6 so it sits in the closing set (unpublished, not yet closed).
	r.DiscardHandle(6)

	r.Close()

	_, ok5 := r.Handle(5)
	assert.False(t, ok5, "published handle cleared on close")
	// The discarded-but-unclosed handle is drained too: a later TryCloseHandle finds
	// nothing pending.
	assert.True(t, r.TryCloseHandle(6), "closing set drained on close")

	r.Close() // idempotent
}

// TestNewReadView_ReleaseFreesSnapshot pins that Release returns the snapshot, so a
// clean acquire/release cycle leaves no leak at catalog close.
func TestNewReadView_ReleaseFreesSnapshot(t *testing.T) {
	var buf bytes.Buffer
	cat := openTestCatalog(t, newTestLogger(&buf))
	r := NewRegistry(cat, geometry.NewRetention(0, 0))
	require.NoError(t, cat.FlipHotReady(0)) // a working daemon always has a ready live chunk

	a, err := r.NewReadView()
	require.NoError(t, err)
	a.Release()

	require.NoError(t, cat.Close())
	assert.NotContains(t, buf.String(), "unreleased snapshot")
}

// TestNewReadView_LeakedSnapshotWarnsAtClose pins the other direction: a read view
// never released is reported as a leak when the catalog closes.
func TestNewReadView_LeakedSnapshotWarnsAtClose(t *testing.T) {
	var buf bytes.Buffer
	cat := openTestCatalog(t, newTestLogger(&buf))
	r := NewRegistry(cat, geometry.NewRetention(0, 0))
	require.NoError(t, cat.FlipHotReady(0))

	_, err := r.NewReadView()
	require.NoError(t, err) // deliberately not released

	require.NoError(t, cat.Close())
	assert.Contains(t, buf.String(), "unreleased snapshot")
}

// TestNewReadView_NoReadyChunkErrors pins that an EMPTY ready scan fails the
// acquisition: it cannot happen in a working daemon (the live chunk's key exists
// before serving starts and is never demoted), so it marks a broken catalog, and
// erroring beats deriving the widest possible floor from broken state.
func TestNewReadView_NoReadyChunkErrors(t *testing.T) {
	r, _ := newTestRegistry(t, 3, 2) // no ready keys at all
	_, err := r.NewReadView()
	require.ErrorIs(t, err, catalog.ErrNoReadyHotChunk)
}

// TestNewReadView_LoadOrderPinned pins the three-load order the design's skew
// argument depends on: the latest ledger and the handle set are loaded BEFORE
// the catalog snapshot. The hook mutates both from inside the snapshot call —
// with the correct order the view holds the pre-hook values; with the loads
// swapped it would observe the mutations and this test fails.
func TestNewReadView_LoadOrderPinned(t *testing.T) {
	r, cat := newTestRegistry(t, 0, 0)
	require.NoError(t, cat.FlipHotReady(5))
	r.SetLatestLedger(100, CloseTimeAt(0))

	inner := r.newSnapshot
	r.newSnapshot = func() (*catalog.Snapshot, error) {
		r.SetLatestLedger(200, CloseTimeAt(0)) // lands after the latest-ledger load
		r.PublishHandle(6, &hotchunk.DB{})     // lands after the handle-set load
		return inner()
	}

	a, err := r.NewReadView()
	require.NoError(t, err)
	defer a.Release()

	assert.Equal(t, uint32(100), a.LatestLedger(), "latest ledger loaded before the snapshot")
	_, has6 := a.handles.byChunk[6]
	assert.False(t, has6, "handle set loaded before the snapshot")
}

// TestNewReadView_LatestBeforeHandles pins the half of the load order the
// snapshot seam cannot see: the latest ledger is loaded BEFORE the handle set.
// Swapped, a boundary between the loads leaves the view's latestLedger pointing
// into a chunk its handle set predates — resolveTier would return ErrUnavailable
// for an in-range tip ledger. The hook advances the latest ledger from inside the
// handle-set load; with the correct order the view holds the pre-hook value.
func TestNewReadView_LatestBeforeHandles(t *testing.T) {
	r, cat := newTestRegistry(t, 0, 0)
	require.NoError(t, cat.FlipHotReady(5))
	r.SetLatestLedger(100, CloseTimeAt(0))

	inner := r.loadHandles
	r.loadHandles = func() *handleSet {
		r.SetLatestLedger(200, CloseTimeAt(0)) // lands after the latest-ledger load
		return inner()
	}

	a, err := r.NewReadView()
	require.NoError(t, err)
	defer a.Release()

	assert.Equal(t, uint32(100), a.LatestLedger(), "latest ledger loaded before the handle set")
}

// TestOpenRegistry_ErrorClosesOpenedHandles pins the constructor's error path: a
// ready chunk that will not open fails the call with the bootstrap wrap, every
// handle opened before the failure is closed (a fresh read-write open would
// otherwise be blocked by the leaked LOCK), and the caller's live handle — never
// published before the failure — stays the caller's and stays usable.
func TestOpenRegistry_ErrorClosesOpenedHandles(t *testing.T) {
	cat := openTestCatalog(t, silentLogger())
	makeReadyHotChunk(t, cat, 5)            // opens fine
	require.NoError(t, cat.FlipHotReady(6)) // ready key with NO dir: the open fails
	live, err := hotchunk.Open(cat.Layout().HotChunkDirs(9), 9, cat, silentLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = live.Close() })

	_, err = OpenRegistry(cat, geometry.NewRetention(0, 0), live, 100)
	require.Error(t, err)
	require.ErrorContains(t, err, "bootstrap: open hot chunk")

	db5, err := hotchunk.OpenExisting(cat.Layout().HotChunkDirs(5), 5, cat, silentLogger())
	require.NoError(t, err, "chunk 5's LOCK is free: the error path closed the handle it opened")
	_ = db5.Close()

	_, _, err = live.MaxCommittedSeq()
	require.NoError(t, err, "the live handle was not closed by the failed constructor")
}

// publishHandleWithData publishes a ready hot DB for c that has a data file,
// and returns the size of the ledger data in it.
func publishHandleWithData(t *testing.T, r *Registry, cat *catalog.Catalog, c chunk.ID) uint64 {
	t.Helper()
	makeReadyHotChunk(t, cat, c)
	dirs := cat.Layout().HotChunkDirs(c)
	db, err := hotchunk.OpenExisting(dirs, c, cat, silentLogger())
	require.NoError(t, err)
	rpcv2test.IngestLedger(t, db, c.FirstLedger(), rpcv2test.ZeroTxLCMBytes(t, c.FirstLedger()))
	require.NoError(t, db.Close()) // a clean close flushes

	db, err = hotchunk.OpenExisting(dirs, c, cat, silentLogger())
	require.NoError(t, err)
	r.PublishHandle(c, db)
	stats, ok := db.Stats()
	require.True(t, ok)
	require.Positive(t, stats.LedgersSSTBytes)
	return stats.LedgersSSTBytes
}

// TestRocksDBStats pins which databases a reading covers: the published ones
// and the ones that wait for their close, and none once they are closed.
func TestRocksDBStats(t *testing.T) {
	cat := openTestCatalog(t, silentLogger())
	r := NewRegistry(cat, geometry.NewRetention(0, 0))
	t.Cleanup(r.Close)

	_, ok := r.RocksDBStats()
	assert.False(t, ok, "no database, no reading")

	size5 := publishHandleWithData(t, r, cat, 5)
	size6 := publishHandleWithData(t, r, cat, 6)

	stats, ok := r.RocksDBStats()
	require.True(t, ok)
	assert.Equal(t, size5+size6, stats.LedgersSSTBytes, "the sum over the published databases")

	r.DiscardHandle(5)
	stats, ok = r.RocksDBStats()
	require.True(t, ok)
	assert.Equal(t, size5+size6, stats.LedgersSSTBytes, "a database that waits for its close is still on disk")

	require.True(t, r.TryCloseHandle(5))
	stats, ok = r.RocksDBStats()
	require.True(t, ok)
	assert.Equal(t, size6, stats.LedgersSSTBytes, "a closed database is not read")

	r.Close()
	_, ok = r.RocksDBStats()
	assert.False(t, ok, "no reading after Close")
}

// TestRocksDBStats_NoPartialSum pins that a database with no reading gives no
// reading at all. The ingestion loop closes the live database at shutdown
// while it is still published, and a sum of the others would read as a real,
// lower value.
func TestRocksDBStats_NoPartialSum(t *testing.T) {
	cat := openTestCatalog(t, silentLogger())
	r := NewRegistry(cat, geometry.NewRetention(0, 0))
	t.Cleanup(r.Close)
	publishHandleWithData(t, r, cat, 5)
	publishHandleWithData(t, r, cat, 6)

	live, _ := r.Handle(6)
	require.NoError(t, live.Close())

	_, ok := r.RocksDBStats()
	assert.False(t, ok)
}

// TestRocksDBStats_DoesNotWaitForRegistry pins that a reading returns at once
// with no reading while the registry lock is busy. Close holds that lock at
// shutdown for as long as the databases take to close, and a reading that
// waited would hold up the whole metrics scrape.
func TestRocksDBStats_DoesNotWaitForRegistry(t *testing.T) {
	cat := openTestCatalog(t, silentLogger())
	r := NewRegistry(cat, geometry.NewRetention(0, 0))
	t.Cleanup(r.Close)
	publishReadyHandle(t, r, cat, 5)

	r.mu.Lock()
	result := make(chan bool, 1)
	go func() {
		_, ok := r.RocksDBStats()
		result <- ok
	}()
	select {
	case ok := <-result:
		assert.False(t, ok)
	case <-time.After(5 * time.Second):
		t.Error("RocksDBStats waits for the registry lock")
	}
	r.mu.Unlock()

	_, ok := r.RocksDBStats()
	assert.True(t, ok, "the lock is free again")
}

// TestRocksDBStats_DoesNotBlockDeletion pins that a reading never makes the
// close of a discarded database fail. TryCloseHandle gives up when the
// database's lock is held, and a reading holds it. Readings run here without a
// stop, so a reading outside the registry lock would hold that lock for most
// of the time and fail one of the closes.
func TestRocksDBStats_DoesNotBlockDeletion(t *testing.T) {
	cat := openTestCatalog(t, silentLogger())
	r := NewRegistry(cat, geometry.NewRetention(0, 0))
	t.Cleanup(r.Close)

	const chunks = 20
	for c := range chunk.ID(chunks) {
		publishReadyHandle(t, r, cat, c)
	}

	stop := make(chan struct{})
	var readers sync.WaitGroup
	for range 8 {
		readers.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					r.RocksDBStats()
				}
			}
		})
	}

	for c := range chunk.ID(chunks) {
		r.DiscardHandle(c)
		assert.True(t, r.TryCloseHandle(c), "chunk %s: no query is in flight", c)
	}
	close(stop)
	readers.Wait()
}
