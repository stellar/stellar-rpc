package query

import (
	"context"
	"errors"
	"iter"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/stretchr/testify/require"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/catalog"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/event"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/hotchunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/ledger"
)

// The fake stores of these tests take storeTime for each step and stopTime to
// stop an iterator, and the caller takes callerTime. No two sums of these are
// equal, so a measured time shows exactly what it contains.
const (
	storeTime  = 3 * time.Millisecond
	stopTime   = 20 * time.Millisecond
	callerTime = 500 * time.Millisecond
)

// fakeClock is a clock that only its users move.
type fakeClock struct{ at time.Time }

func (c *fakeClock) now() time.Time              { return c.at }
func (c *fakeClock) spend(d time.Duration)       { c.at = c.at.Add(d) }
func (c *fakeClock) newTimer() *readTimer        { return &readTimer{observe: noRead, now: c.now} }
func noRead(Store, geometry.Kind, time.Duration) {}

// fakeLedgers is a LedgerReader that takes storeTime for each ledger. Its
// WithLedger calls fn calls times.
type fakeLedgers struct {
	clock *fakeClock
	err   error
	calls int
}

func (s fakeLedgers) WithLedger(_ uint32, fn func([]byte) error) error {
	s.clock.spend(storeTime)
	if s.err != nil {
		return s.err
	}
	for range s.calls {
		if err := fn(nil); err != nil {
			return err
		}
	}
	return nil
}

func (s fakeLedgers) IterateLedgers(start, end uint32) iter.Seq2[ledger.Entry, error] {
	return fakeSeq(s.clock, int(end-start)+1, ledger.Entry{})
}

// fakeSeq yields n values. It takes storeTime before each one, and stopTime
// when the loop ends or stops.
func fakeSeq[V any](clock *fakeClock, n int, v V) iter.Seq2[V, error] {
	return func(yield func(V, error) bool) {
		defer clock.spend(stopTime)
		for range n {
			clock.spend(storeTime)
			if !yield(v, nil) {
				return
			}
		}
	}
}

// TestTimedLedgers_PointReadExcludesTheCaller pins that the time of a point
// read has the store's time and not the time of the caller's function, for
// each call of the function.
func TestTimedLedgers_PointReadExcludesTheCaller(t *testing.T) {
	for _, calls := range []int{1, 2} {
		clock := &fakeClock{}
		timer := clock.newTimer()
		err := timeLedgers(fakeLedgers{clock: clock, calls: calls}, timer).WithLedger(1, func([]byte) error {
			clock.spend(callerTime)
			return nil
		})
		require.NoError(t, err)
		require.Equal(t, storeTime, timer.spent, "%d calls of the function", calls)
	}
}

// TestTimedLedgers_PointReadKeepsTheError pins that the wrapper returns the
// errors of the store and of the caller's function as they are, and times a
// read that fails.
func TestTimedLedgers_PointReadKeepsTheError(t *testing.T) {
	storeErr, fnErr := errors.New("store"), errors.New("fn")
	clock := &fakeClock{}

	timer := clock.newTimer()
	err := timeLedgers(fakeLedgers{clock: clock, err: storeErr}, timer).WithLedger(1, func([]byte) error { return nil })
	require.ErrorIs(t, err, storeErr)
	require.Equal(t, storeTime, timer.spent)
	require.True(t, timer.started)

	err = timeLedgers(fakeLedgers{clock: clock, calls: 1}, clock.newTimer()).
		WithLedger(1, func([]byte) error { return fnErr })
	require.ErrorIs(t, err, fnErr)
}

// TestTimedLedgers_ScanExcludesTheCaller pins that the time of a scan has the
// store's time of each step, with the time to stop, and not the time of the
// loop body, also when the loop stops early.
func TestTimedLedgers_ScanExcludesTheCaller(t *testing.T) {
	clock := &fakeClock{}
	timer := clock.newTimer()
	n := 0
	for range timeLedgers(fakeLedgers{clock: clock}, timer).IterateLedgers(1, 3) {
		clock.spend(callerTime)
		n++
	}
	require.Equal(t, 3, n)
	require.Equal(t, 3*storeTime+stopTime, timer.spent)

	timer = clock.newTimer()
	for range timeLedgers(fakeLedgers{clock: clock}, timer).IterateLedgers(1, 3) {
		clock.spend(callerTime)
		break
	}
	require.Equal(t, storeTime+stopTime, timer.spent, "a loop that stops early")
}

// fakeEvents is an event.Reader that takes storeTime for each call and for
// each step of an iterator.
type fakeEvents struct{ clock *fakeClock }

func (fakeEvents) ChunkID() chunk.ID { return 7 }

func (e fakeEvents) EventCount() (uint32, error) { e.clock.spend(storeTime); return 3, nil }

func (e fakeEvents) Offsets() (*event.LedgerOffsets, error) {
	e.clock.spend(storeTime)
	return new(event.LedgerOffsets), nil
}

func (e fakeEvents) LookupTerms(
	context.Context, []event.Term, event.IDRange,
) ([]*roaring.Bitmap, event.Coverage, error) {
	e.clock.spend(storeTime)
	return nil, event.Coverage{}, nil
}

func (e fakeEvents) FetchEvents(context.Context, []uint32) ([]event.Payload, error) {
	e.clock.spend(storeTime)
	return make([]event.Payload, 2), nil
}

func (e fakeEvents) FetchRange(_ context.Context, _, count uint32) iter.Seq2[event.Payload, error] {
	return fakeSeq(e.clock, int(count), event.Payload{})
}

func (e fakeEvents) All(context.Context) iter.Seq2[event.Payload, error] {
	return fakeSeq(e.clock, 1, event.Payload{})
}

// TestTimedEvents_TimesEachCall pins that each call of an event reader that
// reads the store adds its time to the read, that the wrapper gives the
// results of the reader, and that the time of a loop body is not added.
func TestTimedEvents_TimesEachCall(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{}
	timer := clock.newTimer()
	r := timeEvents(fakeEvents{clock: clock}, timer)
	require.Equal(t, chunk.ID(7), r.ChunkID())
	require.False(t, timer.started, "ChunkID reads nothing")

	added := func(what string, want time.Duration, call func()) {
		t.Helper()
		before := timer.spent
		call()
		require.Equal(t, want, timer.spent-before, what)
	}
	added("EventCount", storeTime, func() {
		n, err := r.EventCount()
		require.NoError(t, err)
		require.Equal(t, uint32(3), n)
	})
	added("Offsets", storeTime, func() {
		_, err := r.Offsets()
		require.NoError(t, err)
	})
	added("LookupTerms", storeTime, func() {
		_, _, err := r.LookupTerms(ctx, nil, event.IDRange{})
		require.NoError(t, err)
	})
	added("FetchEvents", storeTime, func() {
		got, err := r.FetchEvents(ctx, nil)
		require.NoError(t, err)
		require.Len(t, got, 2)
	})
	added("FetchRange", 2*storeTime+stopTime, func() {
		n := 0
		for range r.FetchRange(ctx, 0, 2) {
			clock.spend(callerTime)
			n++
		}
		require.Equal(t, 2, n)
	})
	added("All", storeTime+stopTime, func() {
		for range r.All(ctx) {
			clock.spend(callerTime)
		}
	})
}

// TestReadTimer_ReportsOneTime pins the rules of the report: nothing for a
// read with no call into the store, one report for a read with one or more,
// and the reported time is the sum of the added times with the open time.
func TestReadTimer_ReportsOneTime(t *testing.T) {
	var got []time.Duration
	clock := &fakeClock{}
	newTimer := func() *readTimer {
		return &readTimer{now: clock.now, observe: func(_ Store, _ geometry.Kind, d time.Duration) {
			got = append(got, d)
		}}
	}

	timer := newTimer()
	begin := timer.mark()
	clock.spend(time.Second)
	timer.opened(begin)
	timer.finish()
	require.Empty(t, got, "an open with no call into the store reports nothing")

	timer = newTimer()
	begin = timer.mark()
	clock.spend(time.Second)
	timer.opened(begin)
	timer.add(time.Minute)
	timer.add(time.Minute)
	timer.finish()
	timer.finish()
	require.Equal(t, []time.Duration{2*time.Minute + time.Second}, got)

	var none *readTimer // a view with no observer
	none.opened(none.mark())
	none.finish()
}

// TestReadView_TimesTheFileOpen pins that the time of a read from an immutable
// file has the time of the file open.
func TestReadView_TimesTheFileOpen(t *testing.T) {
	const cold, hot chunk.ID = 9, 10
	var got []time.Duration
	a, _ := viewFor(t, func(cat *catalog.Catalog, r *Registry) {
		require.NoError(t, cat.FlipChunkFrozen(cold, geometry.KindLedgers))
		require.NoError(t, cat.FlipChunkFrozen(cold, geometry.KindEvents))
		db, err := hotchunk.Open(cat.Layout().HotChunkDirs(hot), hot, cat, silentLogger())
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		require.NoError(t, cat.FlipHotReady(hot))
		r.PublishHandle(hot, db)
		r.SetReadObserver(func(_ Store, _ geometry.Kind, d time.Duration) { got = append(got, d) })
	})
	// Each look at this clock moves it one tick, so a time is the number of
	// looks between its two ends: 1 for a file open, and 1 for a call into
	// the store that fails before the caller's function.
	const tick = time.Second
	var looks time.Duration
	a.now = func() time.Time { looks += tick; return time.Time{}.Add(looks) }
	noop := func([]byte) error { return nil }

	require.Error(t, a.WithLedger(hot.FirstLedger(), noop), "the database has no ledger")
	require.Error(t, a.WithLedger(cold.FirstLedger(), noop), "the file is not on disk")
	events, err := a.Events(hot)
	require.NoError(t, err)
	_, err = events.EventCount()
	require.NoError(t, err)
	events, err = a.Events(cold)
	require.NoError(t, err)
	_, err = events.EventCount()
	require.Error(t, err, "the files are not on disk")
	a.Release()
	require.Equal(t, []time.Duration{tick, 2 * tick, tick, 2 * tick}, got,
		"RocksDB ledgers, file ledgers, RocksDB events, file events")
}
