package query

import (
	"context"
	"errors"
	"iter"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/stretchr/testify/require"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/event"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/ledger"
)

// The fake stores of these tests take stepTime for each step and stopTime to
// stop an iterator, and the caller takes callerTime. No two sums of these are
// equal, so a measured time shows exactly what it contains.
const (
	stepTime   = 3 * time.Millisecond
	stopTime   = 20 * time.Millisecond
	callerTime = 500 * time.Millisecond
)

// fakeClock is a clock that only its users move.
type fakeClock struct{ at time.Time }

func (c *fakeClock) now() time.Time        { return c.at }
func (c *fakeClock) spend(d time.Duration) { c.at = c.at.Add(d) }
func (c *fakeClock) newTimer() *storeTime  { return &storeTime{now: c.now} }

// fakeLedgers is a LedgerReader that takes stepTime for each ledger. Its
// WithLedger calls fn calls times.
type fakeLedgers struct {
	clock *fakeClock
	err   error
	calls int
}

func (s fakeLedgers) WithLedger(_ uint32, fn func([]byte) error) error {
	s.clock.spend(stepTime)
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

// fakeSeq yields n values. It takes stepTime before each one, and stopTime
// when the loop ends or stops.
func fakeSeq[V any](clock *fakeClock, n int, v V) iter.Seq2[V, error] {
	return func(yield func(V, error) bool) {
		defer clock.spend(stopTime)
		for range n {
			clock.spend(stepTime)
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
		require.Equal(t, stepTime, timer.spent, "%d calls of the function", calls)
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
	require.Equal(t, stepTime, timer.spent)
	require.True(t, timer.read)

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
	require.Equal(t, 3*stepTime+stopTime, timer.spent)

	timer = clock.newTimer()
	for range timeLedgers(fakeLedgers{clock: clock}, timer).IterateLedgers(1, 3) {
		clock.spend(callerTime)
		break
	}
	require.Equal(t, stepTime+stopTime, timer.spent, "a loop that stops early")

	timer = clock.newTimer()
	require.Panics(t, func() {
		for range timeLedgers(fakeLedgers{clock: clock}, timer).IterateLedgers(1, 3) {
			clock.spend(callerTime)
			panic("the loop body")
		}
	})
	require.Equal(t, stepTime, timer.spent, "a loop body that panics adds no time")
}

// fakeEvents is an event.Reader that takes stepTime for each call and for
// each step of an iterator.
type fakeEvents struct{ clock *fakeClock }

func (fakeEvents) ChunkID() chunk.ID { return 7 }

func (e fakeEvents) EventCount() (uint32, error) { e.clock.spend(stepTime); return 3, nil }

func (e fakeEvents) Offsets() (*event.LedgerOffsets, error) {
	e.clock.spend(stepTime)
	return new(event.LedgerOffsets), nil
}

func (e fakeEvents) LookupTerms(
	context.Context, []event.Term, event.IDRange,
) ([]*roaring.Bitmap, event.Coverage, error) {
	e.clock.spend(stepTime)
	return nil, event.Coverage{}, nil
}

func (e fakeEvents) FetchEvents(context.Context, []uint32) ([]event.Payload, error) {
	e.clock.spend(stepTime)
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
	require.False(t, timer.read, "ChunkID reads nothing")

	added := func(what string, want time.Duration, call func()) {
		t.Helper()
		before := timer.spent
		call()
		require.Equal(t, want, timer.spent-before, what)
	}
	added("EventCount", stepTime, func() {
		n, err := r.EventCount()
		require.NoError(t, err)
		require.Equal(t, uint32(3), n)
	})
	added("Offsets", stepTime, func() {
		_, err := r.Offsets()
		require.NoError(t, err)
	})
	added("LookupTerms", stepTime, func() {
		_, _, err := r.LookupTerms(ctx, nil, event.IDRange{})
		require.NoError(t, err)
	})
	added("FetchEvents", stepTime, func() {
		got, err := r.FetchEvents(ctx, nil)
		require.NoError(t, err)
		require.Len(t, got, 2)
	})
	added("FetchRange", 2*stepTime+stopTime, func() {
		n := 0
		for range r.FetchRange(ctx, 0, 2) {
			clock.spend(callerTime)
			n++
		}
		require.Equal(t, 2, n)
	})
	added("All", stepTime+stopTime, func() {
		for range r.All(ctx) {
			clock.spend(callerTime)
		}
	})
}

// timedIndex is a transaction hash index that takes stepTime for a lookup.
type timedIndex struct {
	clock *fakeClock
	seq   uint32
}

func (i timedIndex) Get([32]byte) (uint32, error) { i.clock.spend(stepTime); return i.seq, nil }

// TestWindowGatedIndex_TimesTheLookup pins that a transaction hash lookup adds
// its time to the time of its store, also for a match that the window gate
// drops, and that an index with no time works.
func TestWindowGatedIndex_TimesTheLookup(t *testing.T) {
	view := &ReadView{floor: 5, latest: ledgerStamp{seq: chunk.ID(6).FirstLedger()}}
	clock := &fakeClock{}

	lookup := func(seq uint32, timer *storeTime) (uint32, error) {
		return (&windowGatedIndex{inner: timedIndex{clock, seq}, view: view, time: timer}).Get([32]byte{})
	}

	timer := clock.newTimer()
	seq, err := lookup(view.LatestLedger(), timer)
	require.NoError(t, err)
	require.Equal(t, view.LatestLedger(), seq)
	require.Equal(t, stepTime, timer.spent)

	_, err = lookup(view.LatestLedger()+1, timer)
	require.ErrorIs(t, err, stores.ErrNotFound)
	require.Equal(t, 2*stepTime, timer.spent, "a match out of the window")

	seq, err = lookup(view.LatestLedger(), nil)
	require.NoError(t, err)
	require.Equal(t, view.LatestLedger(), seq)
}
