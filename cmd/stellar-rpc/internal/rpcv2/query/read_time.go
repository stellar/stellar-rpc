package query

import (
	"context"
	"iter"
	"time"

	"github.com/RoaringBitmap/roaring/v2"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/event"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/ledger"
)

// Store is the storage that serves a read.
type Store string

const (
	StoreRocksDB        Store = "rocksdb"
	StoreImmutableFiles Store = "immutable_files"
)

// ReadObserver gets the time that one request spent in one store: the sum of
// its calls into that store for ledgers, events and transaction hash lookups.
// The work of the handler between two calls is not in it. A call that the
// store answers from memory is in it, and so is a call that fails. A request
// reports one time for each store that it called, and nothing for a store
// that it did not call.
type ReadObserver func(endpoint string, store Store, spent time.Duration)

// storeTime adds up the time that one view spends in one store. A view serves
// one request on one goroutine, so it needs no locking.
type storeTime struct {
	now   func() time.Time
	spent time.Duration
	read  bool // the view called the store
}

// since adds the time of a call into the store that began at begin.
func (t *storeTime) since(begin time.Time) { t.add(t.now().Sub(begin)) }

// add adds the time of one call into the store.
func (t *storeTime) add(d time.Duration) {
	t.read = true
	t.spent += d
}

// storeTime returns the time of the store of tier t, or nil when the view has
// no observer or t is no store. A nil time means that the reader is not
// wrapped.
func (a *ReadView) storeTime(t tier) *storeTime {
	if a.observeRead == nil {
		return nil
	}
	switch t {
	case tierCold:
		return a.timeOf(&a.filesTime)
	case tierHot:
		return a.timeOf(&a.rocksDBTime)
	case tierNone:
	}
	return nil
}

func (a *ReadView) timeOf(t *storeTime) *storeTime {
	if t.now == nil {
		t.now = a.now
		if t.now == nil {
			t.now = time.Now
		}
	}
	return t
}

// ReportReads reports the time that the view spent in each store that it
// called, for the request of the JSON-RPC method endpoint. Call it one time,
// when the request ends.
func (a *ReadView) ReportReads(endpoint string) {
	if a.observeRead == nil {
		return
	}
	if a.rocksDBTime.read {
		a.observeRead(endpoint, StoreRocksDB, a.rocksDBTime.spent)
	}
	if a.filesTime.read {
		a.observeRead(endpoint, StoreImmutableFiles, a.filesTime.spent)
	}
}

// timeLedgers returns r with its calls timed by t, or r itself for a nil t.
func timeLedgers(r LedgerReader, t *storeTime) LedgerReader {
	if t == nil {
		return r
	}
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

// timeEvents returns r with its calls timed by t, or r itself for a nil t.
func timeEvents(r event.Reader, t *storeTime) event.Reader {
	if t == nil {
		return r
	}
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
	return timeSeq(e.t, e.r.FetchRange(ctx, start, count))
}

func (e timedEvents) All(ctx context.Context) iter.Seq2[event.Payload, error] {
	return timeSeq(e.t, e.r.All(ctx))
}
