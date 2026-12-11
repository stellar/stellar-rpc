package query

import (
	"context"
	"iter"
	"time"

	"github.com/RoaringBitmap/roaring/v2"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/event"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/ledger"
)

// Store is the storage that serves a read.
type Store string

const (
	StoreRocksDB        Store = "rocksdb"
	StoreImmutableFiles Store = "immutable_files"
)

// ReadObserver gets the time that one read spent in its store. One read is
// one time that a view starts to read a chunk, for any number of ledgers or
// events in it. The time is the store's only: the open of an immutable file
// and each call into the store, also a call that the store answers from
// memory. The caller's work between two steps of the read is not in it. A
// read that fails after its start is reported too, but a file open that fails
// is not. Only ledgers and events are reported: a transaction hash lookup
// does not go through routing.
type ReadObserver func(store Store, kind geometry.Kind, spent time.Duration)

// readTimer adds up the time of one read and reports it one time. The read
// starts at its first call into the store: a reader that nobody reads reports
// nothing, which is the case of the chunk that ScanLedgers resolves ahead when
// the walk stops before it. A nil timer does nothing, which is the case of a
// view with no observer. A view serves one request on one goroutine, so the
// timer needs no locking.
type readTimer struct {
	observe ReadObserver
	now     func() time.Time
	store   Store
	kind    geometry.Kind
	spent   time.Duration
	started bool
	done    bool
}

// newReadTimer returns the timer of a read from the store of tier t, or nil
// when the view has no observer or t is no store.
func (a *ReadView) newReadTimer(t tier, k geometry.Kind) *readTimer {
	if a.observeRead == nil {
		return nil
	}
	timer := &readTimer{observe: a.observeRead, now: a.now, kind: k}
	if timer.now == nil {
		timer.now = time.Now
	}
	switch t {
	case tierCold:
		timer.store = StoreImmutableFiles
	case tierHot:
		timer.store = StoreRocksDB
	case tierNone:
		return nil
	}
	return timer
}

// mark returns the time now, to give to opened or since.
func (t *readTimer) mark() time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.now()
}

// opened adds the time of a file open that began at begin. It does not start
// the read: the reader of a chunk that ScanLedgers resolves ahead is open,
// but the walk can stop before it.
func (t *readTimer) opened(begin time.Time) {
	if t != nil {
		t.spent += t.now().Sub(begin)
	}
}

// since adds the time of a call into the store that began at begin.
func (t *readTimer) since(begin time.Time) { t.add(t.now().Sub(begin)) }

// add adds the time of one call into the store, and starts the read.
func (t *readTimer) add(d time.Duration) {
	t.started = true
	t.spent += d
}

// finish reports the read. Only the first call of a started timer reports.
func (t *readTimer) finish() {
	if t == nil || !t.started || t.done {
		return
	}
	t.done = true
	t.observe(t.store, t.kind, t.spent)
}

// timeLedgers returns r with its calls timed by t, or r itself for a nil t.
func timeLedgers(r LedgerReader, t *readTimer) LedgerReader {
	if t == nil {
		return r
	}
	return timedLedgers{r: r, t: t}
}

type timedLedgers struct {
	r LedgerReader
	t *readTimer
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
// the loop: the store can have work to do to stop.
func timeSeq[V any](t *readTimer, seq iter.Seq2[V, error]) iter.Seq2[V, error] {
	return func(yield func(V, error) bool) {
		mark := t.now()
		defer func() { t.since(mark) }()
		for v, err := range seq {
			t.since(mark)
			more := yield(v, err)
			mark = t.now()
			if !more {
				return
			}
		}
	}
}

// timeEvents returns r with its calls timed by t, or r itself for a nil t.
func timeEvents(r event.Reader, t *readTimer) event.Reader {
	if t == nil {
		return r
	}
	return timedEvents{r: r, t: t}
}

type timedEvents struct {
	r event.Reader
	t *readTimer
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
