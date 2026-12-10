package query

import (
	"errors"
	"iter"
	"sync/atomic"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/event"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/hotchunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/ledger"
)

// ErrUnavailable means a chunk has no serving store for the requested kind in the
// read view's snapshot: neither a frozen cold artifact nor a ready hot database. It
// is R1 in effect — a freezing, pruning, or transient resource is invisible to
// routing regardless of what is on disk.
//
// Within the serving model this is unreachable for an in-window read: coverage
// is published before the old store is discarded, routing prefers cold, and
// the window gates keep below-floor and above-latest reads out. Every
// occurrence that a caller gets is therefore counted and logged (see
// unavailable) so a violated invariant is visible to operators instead of silent.
var ErrUnavailable = errors.New("query: chunk has no serving store")

// unavailableResolves counts reads that found no serving store for a chunk.
// Process-wide by design — the metrics exporter reads it via
// UnavailableResolves.
//
//nolint:gochecknoglobals // one tally across all views; read-only outside this file
var unavailableResolves atomic.Uint64

// UnavailableResolves returns the process-wide count of reads that found no
// serving store. See ErrUnavailable.
func UnavailableResolves() uint64 { return unavailableResolves.Load() }

// unavailable counts and logs one no-serving-store read, then returns
// ErrUnavailable. The chunk id goes in the log, not a metric label.
func (a *ReadView) unavailable(c chunk.ID, k geometry.Kind) error {
	unavailableResolves.Add(1)
	a.catalog.Logger().WithField("chunk", c).WithField("kind", k).
		Warn("query: chunk has no serving store (unreachable within the serving model)")
	return ErrUnavailable
}

// ledgersUnavailable is unavailable for an error of resolveLedgers: it counts
// and logs when err is ErrUnavailable, and returns err in each case.
func (a *ReadView) ledgersUnavailable(c chunk.ID, err error) error {
	if errors.Is(err, ErrUnavailable) {
		return a.unavailable(c, geometry.KindLedgers)
	}
	return err
}

// storeReads counts, for one kind, the reads that each store serves.
type storeReads struct{ rocksDB, immutableFiles atomic.Uint64 }

// The counts of the two kinds that routing resolves. Process-wide by design —
// the metrics exporter reads them via StoreReads.
//
//nolint:gochecknoglobals // one tally across all views; read-only outside this file
var ledgerStoreReads, eventStoreReads storeReads

// StoreReads returns the process-wide count of reads of kind k that RocksDB
// served and that the immutable files served, in that order. One read is one
// time that a view starts to read a chunk. Only ledgers and events have a
// count: a transaction hash lookup does not go through routing.
func StoreReads(k geometry.Kind) (uint64, uint64) {
	reads := storeReadsOf(k)
	if reads == nil {
		return 0, 0
	}
	return reads.rocksDB.Load(), reads.immutableFiles.Load()
}

func storeReadsOf(k geometry.Kind) *storeReads {
	switch k {
	case geometry.KindLedgers:
		return &ledgerStoreReads
	case geometry.KindEvents:
		return &eventStoreReads
	default:
		return nil
	}
}

// countStoreRead counts one read of kind k from the store of tier t. The
// caller counts when the read starts and not when routing resolves the chunk:
// ScanLedgers resolves one chunk ahead, and the walk can stop before it.
func countStoreRead(t tier, k geometry.Kind) {
	reads := storeReadsOf(k)
	if reads == nil {
		return
	}
	switch t {
	case tierCold:
		reads.immutableFiles.Add(1)
	case tierHot:
		reads.rocksDB.Add(1)
	case tierNone:
	}
}

// LedgerReader is the per-chunk ledger read surface the range queries consume,
// satisfied by both the hot store and the cold pack reader. It deliberately omits
// LastSeq (the two tiers' signatures differ) since routing reads within an
// already-known chunk range.
type LedgerReader interface {
	// WithLedger calls fn with one ledger's bytes. THE LOAN RULE, for every
	// tier: the bytes are the store's and are valid inside fn only — it reuses
	// them for the next ledger — so anything kept must be copied out there.
	WithLedger(seq uint32, fn func(raw []byte) error) error
	IterateLedgers(start, end uint32) iter.Seq2[ledger.Entry, error]
}

// tier is which storage serves a chunk for a kind under the read view's snapshot.
type tier int

const (
	tierNone tier = iota // no serving home (R1: not finished, or no handle)
	tierCold             // a frozen cold artifact
	tierHot              // a ready hot database with a published handle
)

// resolveTier is the single routing-decision site: for chunk c and kind k, read
// the artifact and hot states through the read view's snapshot and apply the
// serving rules once. A frozen artifact wins (cold), even when the chunk is also
// hot (cold-wins during the freeze-to-discard overlap); otherwise a ready hot
// database whose handle the read view loaded serves it (hot); otherwise none.
// States other than "frozen"/"ready" are never served (R1). The hot DB is
// returned only for tierHot.
func (a *ReadView) resolveTier(c chunk.ID, k geometry.Kind) (tier, *hotchunk.DB, error) {
	st, err := a.snap.State(c, k)
	if err != nil {
		return tierNone, nil, err
	}
	if st == geometry.StateFrozen {
		return tierCold, nil, nil
	}
	hst, err := a.snap.HotState(c)
	if err != nil {
		return tierNone, nil, err
	}
	if hst == geometry.HotReady {
		if db, ok := a.handles.byChunk[c]; ok {
			return tierHot, db, nil
		}
	}
	return tierNone, nil, nil
}

// Ledgers resolves chunk c's ledger store for this request. A cold reader is
// view-owned — Release closes it; the hot facade is registry-owned. Returns
// ErrUnavailable when c has no serving home.
func (a *ReadView) Ledgers(c chunk.ID) (LedgerReader, error) {
	r, closeFn, t, err := a.resolveLedgers(c)
	if err != nil {
		return nil, a.ledgersUnavailable(c, err)
	}
	countStoreRead(t, geometry.KindLedgers)
	if closeFn != nil {
		a.closers = append(a.closers, closeFn)
	}
	return r, nil
}

// WithLedger is the routed point read: it resolves the chunk serving seq and
// lends that tier's bytes, so callers holding only a sequence need not resolve.
func (a *ReadView) WithLedger(seq uint32, fn func(raw []byte) error) error {
	// chunk.IDFromLedger panics below ledger 2; corrupt data must fail, not crash.
	if seq < chunk.FirstLedgerSeq {
		return stores.ErrNotFound
	}
	reader, err := a.Ledgers(chunk.IDFromLedger(seq))
	if err != nil {
		return err
	}
	return reader.WithLedger(seq, fn)
}

// resolveLedgers is Ledgers without the view registration: the returned close is
// the CALLER's to run (nil for the registry-owned hot facade). ScanLedgers uses
// it to close each cold reader as the walk passes its chunk instead of holding
// every reader until Release. It also returns the tier and counts nothing:
// the caller counts one read (countStoreRead) when it starts to read the
// chunk, and counts a chunk with no store (ledgersUnavailable) when it gives
// the error to its own caller. ScanLedgers resolves one chunk ahead and drops
// that error, so a count here would be for a chunk that no read got to.
func (a *ReadView) resolveLedgers(c chunk.ID) (LedgerReader, func() error, tier, error) {
	t, db, err := a.resolveTier(c, geometry.KindLedgers)
	if err != nil {
		return nil, nil, tierNone, err
	}
	switch t {
	case tierCold:
		cr, err := ledger.OpenColdReader(a.catalog.Layout().LedgerPackPath(c), a.catalog.Logger())
		if err != nil {
			return nil, nil, tierNone, err
		}
		return cr, cr.Close, t, nil
	case tierHot:
		return db.Ledgers(), nil, t, nil
	default:
		return nil, nil, tierNone, ErrUnavailable
	}
}

// coldEventReadConcurrency is how many reads one cold events lookup or fetch
// keeps in flight.
const coldEventReadConcurrency = 8

// Events resolves chunk c's event store as the common event.Reader the
// query engine consumes, uniform across tiers. A cold reader is view-owned —
// Release closes it; the hot facade is registry-owned. Returns ErrUnavailable
// when c has no serving home. The hot facade is safe here because the registry
// holds read-write handles, whose events store is warmed (a read-only open
// would have none).
func (a *ReadView) Events(c chunk.ID) (event.Reader, error) {
	t, db, err := a.resolveTier(c, geometry.KindEvents)
	if err != nil {
		return nil, err
	}
	switch t {
	case tierCold:
		cr, err := event.OpenColdReader(c, a.catalog.Layout().EventsColdDirs(c),
			event.ColdReaderOptions{Concurrency: coldEventReadConcurrency, Logger: a.catalog.Logger()})
		if err != nil {
			return nil, err
		}
		a.closers = append(a.closers, cr.Close)
		countStoreRead(t, geometry.KindEvents)
		return cr, nil
	case tierHot:
		countStoreRead(t, geometry.KindEvents)
		return db.Events(), nil
	default:
		return nil, a.unavailable(c, geometry.KindEvents)
	}
}
