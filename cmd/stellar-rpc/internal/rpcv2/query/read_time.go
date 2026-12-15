package query

import (
	"context"
	"iter"
	"time"

	"github.com/RoaringBitmap/roaring/v2"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/event"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/ledger"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/txhash"
)

// StoreTime is the time that one request spent in one store: the sum of its
// calls into that store for ledgers, events and transaction hash lookups. The
// work of the handler between two calls is not in it, with one exception: a
// scan of all events in a range has the handler's work on each event in it
// (see timeScan). A call that the store answers from memory is in it, and so
// is a call that fails.
type StoreTime struct {
	Spent time.Duration
	// Read is true when the request called the store. Spent can be zero for
	// a store that the request called.
	Read bool
}

// StoreTimes is the time that one request spent in each store.
type StoreTimes struct {
	RocksDB, ImmutableFiles StoreTime
}

// StoreTimes returns the time that the view spent in each store up to now.
func (a *ReadView) StoreTimes() StoreTimes {
	return StoreTimes{RocksDB: a.rocksDBTime.StoreTime, ImmutableFiles: a.filesTime.StoreTime}
}

// storeTime adds up the time that one view spends in one store. A view serves
// one request on one goroutine, so it needs no locking.
type storeTime struct {
	StoreTime

	now func() time.Time
}

// since adds the time of a call into the store that began at begin.
func (t *storeTime) since(begin time.Time) { t.add(t.now().Sub(begin)) }

// add adds the time of one call into the store.
func (t *storeTime) add(d time.Duration) {
	t.Read = true
	t.Spent += d
}

// storeTime returns the view's time for the store of tier t: RocksDB for
// tierHot, the immutable files for tierCold.
func (a *ReadView) storeTime(t tier) *storeTime {
	st := &a.filesTime
	if t == tierHot {
		st = &a.rocksDBTime
	}
	if st.now == nil {
		st.now = a.now
		if st.now == nil {
			st.now = time.Now
		}
	}
	return st
}

// timeLedgers returns r with its calls timed by t.
func timeLedgers(r LedgerReader, t *storeTime) LedgerReader {
	return timedLedgers{r: r, t: t}
}

type timedLedgers struct {
	r LedgerReader
	t *storeTime
}

// WithLedger times the read without fn: fn is the caller's work.
func (l timedLedgers) WithLedger(seq uint32, fn func(raw []byte) error) error {
	begin := l.t.now()
	var inFn time.Duration
	err := l.r.WithLedger(seq, func(raw []byte) error {
		fnBegin := l.t.now()
		fnErr := fn(raw)
		inFn += l.t.now().Sub(fnBegin)
		return fnErr
	})
	l.t.add(l.t.now().Sub(begin) - inFn)
	return err
}

func (l timedLedgers) IterateLedgers(start, end uint32) iter.Seq2[ledger.Entry, error] {
	return timeSeq(l.t, l.r.IterateLedgers(start, end))
}

// timeSeq times each step of seq without the loop body: the body is the
// caller's work. The last step is the end of seq, also when the body stops
// the loop: the store can have work to do to stop. A body that panics adds
// nothing more: the step before it is already in the time.
func timeSeq[V any](t *storeTime, seq iter.Seq2[V, error]) iter.Seq2[V, error] {
	return func(yield func(V, error) bool) {
		mark := t.now()
		inBody := false
		defer func() {
			if !inBody {
				t.since(mark)
			}
		}()
		for v, err := range seq {
			t.since(mark)
			inBody = true
			more := yield(v, err)
			inBody = false
			mark = t.now()
			if !more {
				return
			}
		}
	}
}

// timeEvents returns r with its calls timed by t.
func timeEvents(r event.Reader, t *storeTime) event.Reader {
	return timedEvents{r: r, t: t}
}

type timedEvents struct {
	r event.Reader
	t *storeTime
}

func (e timedEvents) ChunkID() chunk.ID { return e.r.ChunkID() }

func (e timedEvents) EventCount() (uint32, error) {
	defer e.t.since(e.t.now())
	return e.r.EventCount()
}

func (e timedEvents) Offsets() (*event.LedgerOffsets, error) {
	defer e.t.since(e.t.now())
	return e.r.Offsets()
}

func (e timedEvents) LookupTerms(
	ctx context.Context, terms []event.Term, window event.IDRange,
) ([]*roaring.Bitmap, event.Coverage, error) {
	defer e.t.since(e.t.now())
	return e.r.LookupTerms(ctx, terms, window)
}

func (e timedEvents) FetchEvents(ctx context.Context, eventIDs []uint32) ([]event.Payload, error) {
	defer e.t.since(e.t.now())
	return e.r.FetchEvents(ctx, eventIDs)
}

func (e timedEvents) FetchRange(ctx context.Context, start, count uint32) iter.Seq2[event.Payload, error] {
	return timeScan(e.t, e.r.FetchRange(ctx, start, count))
}

func (e timedEvents) All(ctx context.Context) iter.Seq2[event.Payload, error] {
	return timeScan(e.t, e.r.All(ctx))
}

// timeScan times seq from its start to its end, with the loop body. An event
// scan gives one event in tens of nanoseconds, so a timer for each event (see
// timeSeq) costs more than the scan: about 75 ns for each event, measured on
// a scan from RocksDB. The price is that the time includes the caller's work
// on each event.
func timeScan[V any](t *storeTime, seq iter.Seq2[V, error]) iter.Seq2[V, error] {
	return func(yield func(V, error) bool) {
		defer t.since(t.now())
		seq(yield)
	}
}

// timeHashIndex returns i with its lookups timed by t. For an immutable file,
// the first lookup includes the file open.
func timeHashIndex(i txhash.HashIndex, t *storeTime) txhash.HashIndex {
	return timedHashIndex{i: i, t: t}
}

type timedHashIndex struct {
	i txhash.HashIndex
	t *storeTime
}

func (h timedHashIndex) Get(hash [32]byte) (uint32, error) {
	defer h.t.since(h.t.now())
	return h.i.Get(hash)
}
