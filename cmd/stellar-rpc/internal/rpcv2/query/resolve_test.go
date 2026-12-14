package query

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/catalog"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/rpcv2test"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/hotchunk"
)

// viewFor sets up a registry over a fresh catalog, runs setup against the catalog
// and registry, then acquires a read view — returned for resolveTier assertions.
func viewFor(t *testing.T, setup func(cat *catalog.Catalog, r *Registry)) (*ReadView, *catalog.Catalog) {
	t.Helper()
	cat := openTestCatalog(t, silentLogger())
	r := NewRegistry(cat, geometry.NewRetention(0, 0))
	// A working daemon always has a ready live chunk; seed one well above the
	// chunks the tests route, so acquisition succeeds without affecting them.
	require.NoError(t, cat.FlipHotReady(999))
	setup(cat, r)
	a, err := r.NewReadView()
	require.NoError(t, err)
	t.Cleanup(a.Release)
	return a, cat
}

// TestResolveTier_Matrix pins the single routing-decision site for both per-chunk
// kinds: frozen wins (even alongside hot), a ready hot chunk with a published
// handle serves hot, and everything else (freezing/pruning/transient, ready
// without a handle, or absent) is unroutable.
func TestResolveTier_Matrix(t *testing.T) {
	const c chunk.ID = 42
	for _, kind := range []geometry.Kind{geometry.KindLedgers, geometry.KindEvents} {
		t.Run(string(kind), func(t *testing.T) {
			t.Run("frozen artifact wins", func(t *testing.T) {
				a, _ := viewFor(t, func(cat *catalog.Catalog, _ *Registry) {
					require.NoError(t, cat.FlipChunkFrozen(c, kind))
				})
				got, db, err := a.resolveTier(c, kind)
				require.NoError(t, err)
				assert.Equal(t, tierCold, got)
				assert.Nil(t, db)
			})

			t.Run("ready hot with handle serves hot", func(t *testing.T) {
				a, _ := viewFor(t, func(cat *catalog.Catalog, r *Registry) {
					require.NoError(t, cat.FlipHotReady(c))
					r.PublishHandle(c, &hotchunk.DB{})
				})
				got, db, err := a.resolveTier(c, kind)
				require.NoError(t, err)
				assert.Equal(t, tierHot, got)
				assert.NotNil(t, db)
			})

			t.Run("frozen wins over hot (freeze-to-discard overlap)", func(t *testing.T) {
				a, _ := viewFor(t, func(cat *catalog.Catalog, r *Registry) {
					require.NoError(t, cat.FlipChunkFrozen(c, kind))
					require.NoError(t, cat.FlipHotReady(c))
					r.PublishHandle(c, &hotchunk.DB{})
				})
				got, _, err := a.resolveTier(c, kind)
				require.NoError(t, err)
				assert.Equal(t, tierCold, got, "cold wins while both tiers exist")
			})

			t.Run("freezing artifact is not served (R1)", func(t *testing.T) {
				a, _ := viewFor(t, func(cat *catalog.Catalog, _ *Registry) {
					require.NoError(t, cat.MarkChunkFreezing(c, kind))
				})
				got, _, err := a.resolveTier(c, kind)
				require.NoError(t, err)
				assert.Equal(t, tierNone, got)
			})

			t.Run("ready hot without a published handle is unreachable", func(t *testing.T) {
				a, _ := viewFor(t, func(cat *catalog.Catalog, _ *Registry) {
					require.NoError(t, cat.FlipHotReady(c)) // ready key, but no handle published
				})
				got, _, err := a.resolveTier(c, kind)
				require.NoError(t, err)
				assert.Equal(t, tierNone, got)
			})

			t.Run("absent chunk is unroutable", func(t *testing.T) {
				a, _ := viewFor(t, func(*catalog.Catalog, *Registry) {})
				got, _, err := a.resolveTier(c, kind)
				require.NoError(t, err)
				assert.Equal(t, tierNone, got)
			})
		})
	}
}

// TestLedgerReader_Hot resolves a ready hot chunk with a real committed ledger and
// reads it back through the hot facade; the closer is a no-op (registry-owned).
func TestLedgerReader_Hot(t *testing.T) {
	const c chunk.ID = 5
	cat := openTestCatalog(t, silentLogger())
	r := NewRegistry(cat, geometry.NewRetention(0, 0))
	db, err := hotchunk.Open(cat.Layout().HotChunkDirs(c), c, cat, silentLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	rpcv2test.IngestLedger(t, db, c.FirstLedger(), rpcv2test.ZeroTxLCMBytes(t, c.FirstLedger()))
	require.NoError(t, cat.FlipHotReady(c))
	r.PublishHandle(c, db)

	a, err := r.NewReadView()
	require.NoError(t, err)
	defer a.Release()

	lr, err := a.Ledgers(c)
	require.NoError(t, err)
	require.NoError(t, lr.WithLedger(c.FirstLedger(), func(raw []byte) error {
		assert.NotEmpty(t, raw, "the hot facade returns the committed ledger")
		return nil
	}))
}

// TestEventReader_Hot resolves the same ready hot chunk as the common
// event.Reader; a zero-tx ledger carries no events.
func TestEventReader_Hot(t *testing.T) {
	const c chunk.ID = 5
	cat := openTestCatalog(t, silentLogger())
	r := NewRegistry(cat, geometry.NewRetention(0, 0))
	db, err := hotchunk.Open(cat.Layout().HotChunkDirs(c), c, cat, silentLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	rpcv2test.IngestLedger(t, db, c.FirstLedger(), rpcv2test.ZeroTxLCMBytes(t, c.FirstLedger()))
	require.NoError(t, cat.FlipHotReady(c))
	r.PublishHandle(c, db)

	a, err := r.NewReadView()
	require.NoError(t, err)
	defer a.Release()

	er, err := a.Events(c)
	require.NoError(t, err)
	n, err := er.EventCount()
	require.NoError(t, err)
	assert.Equal(t, uint32(0), n)
}

// TestLedgerReader_ColdRoutesToColdOpen pins that a frozen chunk routes to the
// cold tier and the wrapper opens the chunk's cold pack — not the hot facade, not
// unavailable. With no pack on disk the eager cold open fails at the expected pack
// path, which is exactly what proves the branch and target. Read-back over a real
// pack is covered by the ledger store tests and the daemon e2e.
func TestLedgerReader_ColdRoutesToColdOpen(t *testing.T) {
	const c chunk.ID = 9
	a, cat := viewFor(t, func(cat *catalog.Catalog, _ *Registry) {
		require.NoError(t, cat.FlipChunkFrozen(c, geometry.KindLedgers))
	})
	lr, err := a.Ledgers(c)
	require.NoError(t, err, "frozen routes to the cold tier; the cold reader opens lazily")
	require.NotNil(t, lr)

	// The lazy cold reader validates on first use; with no pack on disk the read
	// fails at the chunk's pack path — proving the cold branch (not hot /
	// unavailable) and the right target. Read-back over a real pack is covered by
	// the ledger store tests and the daemon e2e.
	err = lr.WithLedger(c.FirstLedger(), func([]byte) error { return nil })
	require.Error(t, err)
	require.ErrorContains(t, err, cat.Layout().LedgerPackPath(c), "cold reads target the chunk's pack path")
}

// TestReaders_Unavailable pins that an unroutable chunk surfaces ErrUnavailable
// on both read paths.
func TestReaders_Unavailable(t *testing.T) {
	const c chunk.ID = 3
	a, _ := viewFor(t, func(*catalog.Catalog, *Registry) {})

	_, err := a.Ledgers(c)
	require.ErrorIs(t, err, ErrUnavailable)
	_, err = a.Events(c)
	require.ErrorIs(t, err, ErrUnavailable)
}

// TestRelease_ClosesViewOwnedReaders pins the ownership contract: a cold reader
// opened through the view is registered for closing and Release drains the list;
// a hot facade never registers (it is registry-owned).
func TestRelease_ClosesViewOwnedReaders(t *testing.T) {
	const cold, hot chunk.ID = 9, 10
	a, _ := viewFor(t, func(cat *catalog.Catalog, r *Registry) {
		require.NoError(t, cat.FlipChunkFrozen(cold, geometry.KindLedgers))
		require.NoError(t, cat.FlipHotReady(hot))
		r.PublishHandle(hot, &hotchunk.DB{})
	})

	_, err := a.Ledgers(cold) // lazy cold open: no pack needed until first use
	require.NoError(t, err)
	require.Len(t, a.closers, 1, "the cold reader is view-owned")

	_, err = a.Ledgers(hot)
	require.NoError(t, err)
	require.Len(t, a.closers, 1, "the hot facade is registry-owned, not view-owned")

	// A sentinel closer proves Release invokes what was registered; the double
	// Release from viewFor's cleanup is a no-op (closers drained, snapshot inert).
	closed := false
	a.closers = append(a.closers, func() error { closed = true; return nil })
	a.Release()
	assert.True(t, closed, "Release runs the view-owned closers")
	assert.Nil(t, a.closers, "the closer list is drained")
}

// TestEventReader_ColdRoutesToColdOpen pins that a frozen events chunk routes to
// the cold tier: the reader targets the chunk's bucket dir (proven by the lazy
// first-use failure naming it) and is view-owned (its closer is registered for
// Release). A wrong dir or a dropped closer fails here.
func TestEventReader_ColdRoutesToColdOpen(t *testing.T) {
	const c chunk.ID = 9
	a, cat := viewFor(t, func(cat *catalog.Catalog, _ *Registry) {
		require.NoError(t, cat.FlipChunkFrozen(c, geometry.KindEvents))
	})

	before := len(a.closers)
	er, err := a.Events(c)
	require.NoError(t, err, "frozen routes to the cold tier; the cold reader opens lazily")
	require.NotNil(t, er)
	require.Len(t, a.closers, before+1, "the cold events reader is view-owned")

	// The lazy reader validates on first use; with no bucket on disk the read
	// fails inside the chunk's bucket dir — proving the cold branch and target.
	_, err = er.EventCount()
	require.Error(t, err)
	require.ErrorContains(t, err, cat.Layout().EventsBucketDir(c), "cold reads target the chunk's bucket dir")
}

func TestUnavailableResolves_CountsNoServingStore(t *testing.T) {
	a, _ := viewFor(t, func(cat *catalog.Catalog, _ *Registry) {
		// Hot-ready in the catalog but no published handle: no serving store.
		require.NoError(t, cat.FlipHotReady(0))
	})

	before := UnavailableResolves()
	_, err := a.Ledgers(0)
	require.ErrorIs(t, err, ErrUnavailable)
	assert.Equal(t, before+1, UnavailableResolves(),
		"a no-serving-store read is a violated invariant and must count")

	_, err = a.Events(0)
	require.ErrorIs(t, err, ErrUnavailable)
	assert.Equal(t, before+2, UnavailableResolves())
}

// observedRead is one call of a ReadObserver.
type observedRead struct {
	endpoint string
	store    Store
	spent    time.Duration
}

// recordReads makes r report its reads to the returned list.
func recordReads(r *Registry) *[]observedRead {
	var reads []observedRead
	r.SetReadObserver(func(endpoint string, store Store, spent time.Duration) {
		reads = append(reads, observedRead{endpoint, store, spent})
	})
	return &reads
}

// readTimeFixture is a registry with a chunk in the immutable files, a chunk
// in RocksDB and a chunk with no store, and views on a clock that moves one
// tick at each look: the time of a call into the store is then one tick, from
// one look before the call and one after it.
type readTimeFixture struct {
	t     *testing.T
	r     *Registry
	reads *[]observedRead
}

const (
	readTimeCold, readTimeHot, readTimeNone chunk.ID = 9, 10, 11
	readTimeTick                                     = time.Second
)

func newReadTimeFixture(t *testing.T) readTimeFixture {
	t.Helper()
	cat := openTestCatalog(t, silentLogger())
	r := NewRegistry(cat, geometry.NewRetention(0, 0))
	require.NoError(t, cat.FlipHotReady(999)) // acquisition needs a ready live chunk
	require.NoError(t, cat.FlipChunkFrozen(readTimeCold, geometry.KindLedgers))
	require.NoError(t, cat.FlipChunkFrozen(readTimeCold, geometry.KindEvents))
	db, err := hotchunk.Open(cat.Layout().HotChunkDirs(readTimeHot), readTimeHot, cat, silentLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	require.NoError(t, cat.FlipHotReady(readTimeHot))
	r.PublishHandle(readTimeHot, db)
	return readTimeFixture{t: t, r: r, reads: recordReads(r)}
}

func (f readTimeFixture) newView() *ReadView {
	f.t.Helper()
	a, err := f.r.NewReadView()
	require.NoError(f.t, err)
	f.t.Cleanup(a.Release)
	var looks time.Duration
	a.now = func() time.Time { looks += readTimeTick; return time.Time{}.Add(looks) }
	return a
}

// countEvents makes one call into the events store of chunk c.
func (f readTimeFixture) countEvents(a *ReadView, c chunk.ID) error {
	f.t.Helper()
	events, err := a.Events(c)
	require.NoError(f.t, err)
	_, err = events.EventCount()
	return err
}

// TestReadView_ReportReads pins that a view reports, at ReportReads and not
// before, one time for each store that it called: the sum of its calls into
// that store, for ledgers and events together. A reader with no call and a
// chunk with no store add nothing.
func TestReadView_ReportReads(t *testing.T) {
	f := newReadTimeFixture(t)
	a := f.newView()
	noop := func([]byte) error { return nil }

	// The files of the cold chunk are not on disk, so its reads fail. A read
	// that fails is still in the time.
	require.Error(t, a.WithLedger(readTimeCold.FirstLedger(), noop))
	require.Error(t, f.countEvents(a, readTimeCold))
	require.Error(t, a.WithLedger(readTimeHot.FirstLedger(), noop), "the database has no ledger")
	require.NoError(t, f.countEvents(a, readTimeHot))
	require.NoError(t, f.countEvents(a, readTimeHot))
	// A reader that nobody reads and a chunk with no store add nothing.
	_, err := a.Ledgers(readTimeCold)
	require.NoError(t, err)
	_, err = a.Events(readTimeHot)
	require.NoError(t, err)
	_, err = a.Ledgers(readTimeNone)
	require.ErrorIs(t, err, ErrUnavailable)
	_, err = a.Events(readTimeNone)
	require.ErrorIs(t, err, ErrUnavailable)

	require.Empty(t, *f.reads, "a view reports only at ReportReads")
	a.ReportReads("getLedgers")
	require.Equal(t, []observedRead{
		{"getLedgers", StoreRocksDB, 3 * readTimeTick},
		{"getLedgers", StoreImmutableFiles, 2 * readTimeTick},
	}, *f.reads)
	a.Release()
	require.Len(t, *f.reads, 2, "Release reports nothing")
}

// TestReadView_ReportsOnlyStoresItCalled pins that a view reports nothing for
// a store that it did not call, and nothing at all with no call.
func TestReadView_ReportsOnlyStoresItCalled(t *testing.T) {
	f := newReadTimeFixture(t)

	a := f.newView()
	require.NoError(t, f.countEvents(a, readTimeHot))
	a.ReportReads("getEvents")
	require.Equal(t, []observedRead{{"getEvents", StoreRocksDB, readTimeTick}}, *f.reads)

	*f.reads = nil
	a = f.newView()
	require.Error(t, f.countEvents(a, readTimeCold))
	a.ReportReads("getEvents")
	require.Equal(t, []observedRead{{"getEvents", StoreImmutableFiles, readTimeTick}}, *f.reads)

	*f.reads = nil
	a = f.newView()
	_, err := a.Ledgers(readTimeHot)
	require.NoError(t, err)
	a.ReportReads("getHealth")
	require.Empty(t, *f.reads, "a view with no call into a store")
}

// TestReadView_NoObserverNoWrapper pins that a view with no observer gives
// the store's own reader and reports nothing: the time costs nothing when
// nobody reads it.
func TestReadView_NoObserverNoWrapper(t *testing.T) {
	const hot chunk.ID = 10
	a, _ := viewFor(t, func(cat *catalog.Catalog, r *Registry) {
		db, err := hotchunk.Open(cat.Layout().HotChunkDirs(hot), hot, cat, silentLogger())
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		require.NoError(t, cat.FlipHotReady(hot))
		r.PublishHandle(hot, db)
	})
	ledgers, err := a.Ledgers(hot)
	require.NoError(t, err)
	_, timed := ledgers.(timedLedgers)
	assert.False(t, timed)
	events, err := a.Events(hot)
	require.NoError(t, err)
	_, timed = events.(timedEvents)
	assert.False(t, timed)
	for _, idx := range a.HotTxHashIndexes() {
		gated, ok := idx.(*windowGatedIndex)
		require.True(t, ok)
		assert.Nil(t, gated.time)
	}
	a.ReportReads("getLedgers")
}

// TestReadViewWithLedger_SubGenesisIsNotFound pins the guard that keeps corrupt
// input from crashing the process: chunk.IDFromLedger panics below the genesis
// ledger, so a sequence naming one must be rejected before routing sees it, with
// fn never invoked.
func TestReadViewWithLedger_SubGenesisIsNotFound(t *testing.T) {
	const c chunk.ID = 5
	a, _ := viewFor(t, func(cat *catalog.Catalog, r *Registry) {
		db, err := hotchunk.Open(cat.Layout().HotChunkDirs(c), c, cat, silentLogger())
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		require.NoError(t, cat.FlipHotReady(c))
		r.PublishHandle(c, db)
	})
	defer a.Release()

	for _, seq := range []uint32{0, chunk.FirstLedgerSeq - 1} {
		called := false
		err := a.WithLedger(seq, func([]byte) error { called = true; return nil })
		assert.ErrorIsf(t, err, stores.ErrNotFound, "seq %d", seq)
		assert.Falsef(t, called, "seq %d must not reach the ledger read", seq)
	}
}
