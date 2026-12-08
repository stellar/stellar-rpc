package rpcv2

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"iter"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/go-stellar-sdk/ingest/ledgerbackend"
	supportlog "github.com/stellar/go-stellar-sdk/support/log"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/catalog"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/feewindow"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/ingest"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/query"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/rpcv2test"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/hotchunk"
)

// ---------------------------------------------------------------------------
// fakeCoreStream — an injectable ledgerbackend.LedgerStream the ingestion loop
// consumes (the design's raw captive-core stream). RawLedgers yields programmed
// frames contiguously from the range's From(); once it runs past the last
// programmed seq it either blocks until ctx is canceled (a live tip stream that
// only ends on shutdown) or yields endErr (a crashed backend). It records the
// FIRST seq it was asked for (the loop's resume point) and a per-seq consideration
// count so a test can wait for the loop to reach the blocking pull.
// ---------------------------------------------------------------------------

type fakeCoreStream struct {
	frames     map[uint32][]byte // seq -> raw LCM bytes
	blockOnCtx bool              // past the last frame, block until ctx.Done
	endClean   bool              // past the last frame, return with NO error (a graceful stream end)
	endErr     error             // past the last frame, yield this (when not blocking)
	yieldErrAt uint32            // if non-zero, yield errAt at this seq instead of bytes
	errAt      error

	calls     atomic.Int32 // seqs yielded by the stream
	firstSeen atomic.Uint32
	sawFirst  atomic.Bool
}

var _ ledgerbackend.LedgerStream = (*fakeCoreStream)(nil)

func (s *fakeCoreStream) RawLedgers(
	ctx context.Context, r ledgerbackend.Range, _ ...ledgerbackend.StreamOption,
) iter.Seq2[[]byte, error] {
	return func(yield func([]byte, error) bool) {
		if s.sawFirst.CompareAndSwap(false, true) {
			s.firstSeen.Store(r.From())
		}
		for seq := r.From(); ; seq++ {
			s.calls.Add(1)
			if ctx.Err() != nil {
				yield(nil, ctx.Err())
				return
			}
			if s.yieldErrAt != 0 && seq == s.yieldErrAt {
				yield(nil, s.errAt)
				return
			}
			if raw, ok := s.frames[seq]; ok {
				if !yield(raw, nil) {
					return
				}
				continue
			}
			// Past the programmed frames.
			if s.blockOnCtx {
				<-ctx.Done()
				yield(nil, ctx.Err())
				return
			}
			if s.endClean {
				return // graceful stream end: exhaust with no error and no ctx cancel
			}
			if s.endErr != nil {
				yield(nil, s.endErr)
				return
			}
			yield(nil, errors.New("fakeCoreStream: no frame for seq"))
			return
		}
	}
}

// streamForSeqs builds a fakeCoreStream with zero-tx LCM frames for [from,to].
func streamForSeqs(t *testing.T, from, to uint32) *fakeCoreStream {
	t.Helper()
	s := &fakeCoreStream{frames: map[uint32][]byte{}}
	for seq := from; seq <= to; seq++ {
		s.frames[seq] = rpcv2test.ZeroTxLCMBytes(t, seq)
	}
	return s
}

// recordingBoundary is a test boundaryPublisher counting the boundary wakes the
// loop fires, so a test can assert the handoff without wiring a real lifecycle
// Loop (the wake carries no value; the tick derives the chunk from the catalog).
type recordingBoundary struct {
	mu    sync.Mutex
	wakes int
}

func (r *recordingBoundary) Publish() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.wakes++
}

func (r *recordingBoundary) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.wakes
}

// loopConfig builds an ingestionLoopConfig for a test: the stream + resume point +
// a recording boundary, and opens the resume chunk's hot DB the way run() does now
// (the loop takes ownership and closes it). The test must hold no other handle on
// that dir while the loop runs (a second read-write open would contend the LOCK).
func loopConfig(
	t *testing.T, stream ledgerbackend.LedgerStream, cat *catalog.Catalog, resume uint32,
) (ingestionLoopConfig, *recordingBoundary) {
	t.Helper()
	rec := &recordingBoundary{}
	db, err := openHotDBForChunk(cat, chunk.IDFromLedger(resume), silentLogger())
	require.NoError(t, err)
	return ingestionLoopConfig{
		Stream:   stream,
		Resume:   resume,
		HotDB:    db,
		Catalog:  cat,
		Boundary: rec,
		Logger:   silentLogger(),
		Registry: &closingSink{},
	}, rec
}

// impliedResume is the resume point a hot DB's durable last committed ledger implies — one past
// its last committed ledger, or the chunk's first ledger when empty. Production no
// longer derives this in the loop (it trusts the resume run() passes it), but tests
// still assert that a restart's durable last committed ledger matches what startup would derive.
func impliedResume(t *testing.T, db *hotchunk.DB) uint32 {
	t.Helper()
	maxSeq, ok, err := db.MaxCommittedSeq()
	require.NoError(t, err)
	if !ok {
		return db.ChunkID().FirstLedger()
	}
	return maxSeq + 1
}

// openLiveHotDB opens (and brackets ready) the live hot DB for a chunk via the
// production opener, returning the handle and the catalog it lives under.
func openLiveHotDB(t *testing.T, cat *catalog.Catalog, c chunk.ID) *hotchunk.DB {
	t.Helper()
	db, err := openHotDBForChunk(cat, c, silentLogger())
	require.NoError(t, err)
	return db
}

// seedLastCommitted commits real zero-tx LCMs for [FirstLedger, seq] into chunk c's
// hot DB through the production IngestLedger path (the events CF requires strict
// ledger contiguity from the chunk's first ledger), then CLOSES the handle —
// leaving the chunk "ready" on disk with NO open handle, so the loop can open it
// itself. Returns the resume point (seq+1) a boundary test drives the loop from.
// Seeding a near-full chunk costs one synced commit per ledger, so its callers run
// t.Parallel().
func seedLastCommitted(t *testing.T, cat *catalog.Catalog, seq uint32) uint32 {
	t.Helper()
	c := chunk.IDFromLedger(seq)
	db := openLiveHotDB(t, cat, c)
	for s := c.FirstLedger(); s <= seq; s++ {
		rpcv2test.IngestLedger(t, db, s, rpcv2test.ZeroTxLCMBytes(t, s))
	}
	require.NoError(t, db.Close())
	return seq + 1
}

// ---------------------------------------------------------------------------
// openHotDBForChunk — the bracket's open end.
// ---------------------------------------------------------------------------

// TestOpenHotTier_CreatesBracketAndDir: a fresh open writes the dir and flips
// the key "ready"; the returned DB is empty (resume at FirstLedger).
func TestOpenHotTier_CreatesBracketAndDir(t *testing.T) {
	cat, _ := testCatalog(t)
	c := chunk.ID(3)

	db, err := openHotDBForChunk(cat, c, silentLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	state, err := cat.HotState(c)
	require.NoError(t, err)
	assert.Equal(t, geometry.HotReady, state, "open flips the key ready")

	for _, dir := range cat.Layout().HotChunkDirs(c).All() {
		require.DirExists(t, dir)
	}

	assert.Equal(t, c.FirstLedger(), impliedResume(t, db), "an empty resume DB resumes at the chunk's first ledger")
}

// TestOpenHotTier_ReadyButDirMissingFailsOpen: a "ready" key whose DB is gone
// FAILS the must-exist open (never auto-healed into a fresh empty DB). The error
// is ordinary/restartable — no sentinel.
func TestOpenHotTier_ReadyButDirMissingFailsOpen(t *testing.T) {
	cat, _ := testCatalog(t)
	c := chunk.ID(5)
	require.NoError(t, cat.PutHotTransient(c))
	require.NoError(t, cat.FlipHotReady(c)) // key says ready, but no dir created

	_, err := openHotDBForChunk(cat, c, silentLogger())
	require.Error(t, err)
}

// TestOpenHotTier_TransientRecreatesFresh: a "transient" key (crashed
// create/discard) is recovered by wiping any leftover and recreating.
func TestOpenHotTier_TransientRecreatesFresh(t *testing.T) {
	cat, _ := testCatalog(t)
	c := chunk.ID(2)
	require.NoError(t, cat.PutHotTransient(c)) // a crash left a transient key

	db, err := openHotDBForChunk(cat, c, silentLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	state, err := cat.HotState(c)
	require.NoError(t, err)
	assert.Equal(t, geometry.HotReady, state)
}

// ---------------------------------------------------------------------------
// runIngestionLoop — atomic landing.
// ---------------------------------------------------------------------------

// TestRunIngestionLoop_LedgerLandsAcrossAllCFs: polling a short contiguous
// prefix lands each ledger atomically — the single committed frontier advances to the
// last committed seq, and every CF
// is readable. The getter then errs (backend crash), which the loop returns.
func TestRunIngestionLoop_LedgerLandsAcrossAllCFs(t *testing.T) {
	cat, _ := testCatalog(t)
	c := chunk.ID(0)
	first := c.FirstLedger()

	// A short contiguous prefix from the chunk's first ledger (events require
	// strict contiguity from FirstLedger), then the stream runs dry and errs. The
	// loop opens the empty chunk 0 itself and resumes at its first ledger.
	stream := streamForSeqs(t, first, first+2)
	stream.endErr = errors.New("backend crashed")
	cfg, _ := loopConfig(t, stream, cat, first)

	err := runIngestionLoop(context.Background(), cfg)
	require.Error(t, err, "stream ran past the prefix and errored")

	// Reopen the (loop-closed) DB and assert every CF advanced together.
	reopened, err := hotchunk.Open(cat.Layout().HotChunkDirs(c), c, cat, silentLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })

	maxSeq, ok, err := reopened.MaxCommittedSeq()
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, first+2, maxSeq, "the single committed frontier is the last committed seq")

	raw, err := readLedgerRaw(reopened.Ledgers(), first+2)
	require.NoError(t, err)
	assert.NotEmpty(t, raw)
	assert.Equal(t, uint32(0), eventCount(t, reopened.Events()), "zero-tx ledgers carry no events")
}

// TestRunIngestionLoop_LastCommittedGaugeAdvancesPerLedger: the ingestion loop owns
// the last-committed gauge and sets it once per COMMITTED ledger (mid-chunk included),
// not a single chunk-aligned value. Asserted by the exact ordered sequence of gauge
// values a short prefix produces.
func TestRunIngestionLoop_LastCommittedGaugeAdvancesPerLedger(t *testing.T) {
	cat, _ := testCatalog(t)
	c := chunk.ID(0)
	first := c.FirstLedger()

	stream := streamForSeqs(t, first, first+2)
	stream.endErr = errors.New("end")
	cfg, _ := loopConfig(t, stream, cat, first)
	rec := newRecordingMetrics()
	cfg.Metrics = rec

	require.Error(t, runIngestionLoop(context.Background(), cfg))

	assert.Equal(t, []uint32{first, first + 1, first + 2}, rec.lastCommittedSeq(),
		"the loop sets the last-committed gauge per committed ledger, not chunk-aligned")
}

// TestRunIngestionLoop_LedgerLinesThrottleUnderReplay: a replay that commits
// several ledgers within a second logs fewer "ledger ingested" lines than
// ledgers, and the first names the ledger and its place in the chunk.
func TestRunIngestionLoop_LedgerLinesThrottleUnderReplay(t *testing.T) {
	cat, _ := testCatalog(t)
	c := chunk.ID(0)
	first := c.FirstLedger()

	stream := streamForSeqs(t, first, first+3)
	stream.endErr = errors.New("end")
	cfg, _ := loopConfig(t, stream, cat, first)
	logger := supportlog.New()
	logger.SetLevel(logrus.InfoLevel)
	entries := logger.StartTest(logrus.InfoLevel)
	cfg.Logger = logger

	require.Error(t, runIngestionLoop(context.Background(), cfg))

	var lines []logrus.Entry
	for _, e := range entries() {
		if e.Message == "ledger ingested" {
			lines = append(lines, e)
		}
	}
	require.NotEmpty(t, lines, "the first ledger always logs")
	assert.Less(t, len(lines), 4, "four ledgers within a second are not four lines")
	assert.EqualValues(t, first, lines[0].Data["ledger"])
	assert.EqualValues(t, 1, lines[0].Data["ledger_in_chunk"])
	// The item counts of the logged ledger, under the data_type label values.
	// The test ledgers have no transactions, so both counts are 0.
	require.Contains(t, lines[0].Data, "txhash")
	require.Contains(t, lines[0].Data, "events")
	assert.EqualValues(t, 0, lines[0].Data["txhash"])
	assert.EqualValues(t, 0, lines[0].Data["events"])
}

// TestRunIngestionLoop_AdvancesLatestLedger: when a registry is wired, the loop
// advances its latest ledger per committed ledger, ending at the last one.
func TestRunIngestionLoop_AdvancesLatestLedger(t *testing.T) {
	cat, _ := testCatalog(t)
	c := chunk.ID(0)
	first := c.FirstLedger()

	stream := &fakeCoreStream{frames: map[uint32][]byte{}}
	for seq := first; seq <= first+2; seq++ {
		stream.frames[seq] = rpcv2test.ZeroTxLCMBytesAt(t, seq, int64(seq)*7)
	}
	stream.endErr = errors.New("end")
	cfg, _ := loopConfig(t, stream, cat, first)
	registry := query.NewRegistry(cat, geometry.NewRetention(0, 0))
	cfg.Registry = registry
	rec := newRecordingMetrics()
	cfg.Metrics = rec

	require.Error(t, runIngestionLoop(context.Background(), cfg))

	assert.Equal(t, []int64{int64(first) * 7, int64(first+1) * 7, int64(first+2) * 7}, rec.closeTimeSeq(),
		"the loop sets the close-time gauge per committed ledger")
	assert.Equal(t, first+2, registry.LatestLedger(), "the latest ledger advanced to the last committed one")
	view, err := registry.NewReadView()
	require.NoError(t, err)
	defer view.Release()
	ct, ok := view.LatestCloseTime()
	assert.True(t, ok)
	assert.Equal(t, int64(first+2)*7, ct, "the stamp carries the committed ledger's close time")
}

// ---------------------------------------------------------------------------
// runIngestionLoop — a boundary wakes the lifecycle; the derivable frontier at
// wake time names the completed chunk.
// ---------------------------------------------------------------------------

// TestRunIngestionLoop_BoundaryNotifiesCompletedChunk: crossing the chunk 0 -> 1
// boundary wakes the lifecycle exactly once, and at that instant the catalog
// derivation (highest ready - 1) resolves the completed chunk 0. The last
// committed seq is seeded just below the boundary so the stream crosses it in
// one step.
func TestRunIngestionLoop_BoundaryNotifiesCompletedChunk(t *testing.T) {
	t.Parallel() // seeds a near-full chunk (one synced commit per ledger)
	cat, _ := testCatalog(t)
	c := chunk.ID(0)
	c1 := c + 1
	resume := seedLastCommitted(t, cat, c.LastLedger()-1) // == c.LastLedger()

	stream := &fakeCoreStream{frames: map[uint32][]byte{
		c.LastLedger():   rpcv2test.ZeroTxLCMBytes(t, c.LastLedger()),   // boundary 0->1
		c1.FirstLedger(): rpcv2test.ZeroTxLCMBytes(t, c1.FirstLedger()), // a ledger in chunk 1
	}, endErr: errors.New("end")}
	cfg, rec := loopConfig(t, stream, cat, resume)
	metrics := newRecordingMetrics()
	cfg.Metrics = metrics

	done := make(chan error, 1)
	go func() {
		done <- runIngestionLoop(context.Background(), cfg)
	}()

	select {
	case err := <-done:
		require.Error(t, err, "stream ran dry")
	case <-time.After(10 * time.Second):
		t.Fatal("ingestion loop deadlocked")
	}

	assert.Equal(t, 1, rec.count(), "one boundary wake was published")
	// No lifecycle runs here, so the boundary is the only writer: the completed
	// chunk's DB and the next chunk's DB are both on disk.
	assert.Equal(t, []int{2}, metrics.liveHotChunksSeq(), "the boundary counts the hot chunks")
	lastComplete, err := cat.LastCompleteChunk()
	require.NoError(t, err)
	assert.Equal(t, int64(c), lastComplete, "the derivable frontier names the completed chunk")
}

// TestRunIngestionLoop_FeeWindowsSurviveChunkBoundary pins issue #881's
// daemon-owned-windows invariant: the loop rebuilds its HotService at every
// chunk boundary, and that rebuild must NOT wipe the fee windows — getFeeStats
// would otherwise serve empty distributions for up to a window after every
// boundary. Three fee-bearing ledgers straddle the 0→1 boundary; all three
// must be in the windows afterwards, the pre-boundary one included.
func TestRunIngestionLoop_FeeWindowsSurviveChunkBoundary(t *testing.T) {
	t.Parallel() // seeds a near-full chunk (one synced commit per ledger)
	cat, _ := testCatalog(t)
	c := chunk.ID(0)
	c1 := c + 1
	resume := seedLastCommitted(t, cat, c.LastLedger()-1) // == c.LastLedger()

	stream := &fakeCoreStream{frames: map[uint32][]byte{
		c.LastLedger():       rpcv2test.FeeTxLCMBytes(t, c.LastLedger(), 100), // pre-boundary
		c1.FirstLedger():     rpcv2test.FeeTxLCMBytes(t, c1.FirstLedger(), 200),
		c1.FirstLedger() + 1: rpcv2test.FeeTxLCMBytes(t, c1.FirstLedger()+1, 300),
	}, endErr: errors.New("end")}
	cfg, _ := loopConfig(t, stream, cat, resume)
	windows := feewindow.NewFeeWindows(10, 10)
	cfg.FeeWindows = windows

	require.Error(t, runIngestionLoop(context.Background(), cfg), "stream ran dry")

	classic := windows.ClassicFeeDistribution()
	assert.Equal(t, uint32(3), classic.LedgerCount,
		"all three ledgers counted — the boundary HotService rebuild must not reset the windows")
	assert.Equal(t, uint32(3), classic.FeeCount)
	assert.Equal(t, uint64(100), classic.Min, "the pre-boundary ledger's fee survived the boundary")
	assert.Equal(t, uint64(300), classic.Max)
}

// ---------------------------------------------------------------------------
// runIngestionLoop — handoff fence: close-before-next-key, publish-after-open.
// ---------------------------------------------------------------------------

// fencePublisher verifies the bounded loop's HANDOFF FENCE from inside the
// boundary wake. At each boundary it checks, for the just-closed chunk c: (1) c's
// write handle was released BEFORE the wake — the closingSink closes it when the
// next chunk's handle is published, and a read-WRITE OpenExisting on c's path
// takes the RocksDB LOCK, which would fail if a writer still held it; and (2) the
// NEXT chunk's hot key is already "ready" (its DB was opened before the wake).
// Outcomes are recorded per boundary for the test to assert after the loop.
type fencePublisher struct {
	cat *catalog.Catalog

	mu             sync.Mutex
	published      []chunk.ID
	closedReleased []bool // per boundary: the closed chunk's write LOCK was free
	nextReady      []bool // per boundary: the next chunk's hot key was already ready
}

func (p *fencePublisher) Publish() {
	// The wake carries no value: derive the just-closed chunk the way the woken
	// tick would (highest ready - 1). The next chunk's key must already exist for
	// the derivation to name c, which is itself part of the fence being checked.
	lastComplete, err := p.cat.LastCompleteChunk()
	if err != nil || lastComplete < 0 {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.published = append(p.published, chunk.ID(0))
		p.closedReleased = append(p.closedReleased, false)
		p.nextReady = append(p.nextReady, false)
		return
	}
	c := chunk.ID(lastComplete)
	// (1) The closed chunk's write handle must be released: OpenExisting is read-write
	// and takes the LOCK, so it succeeds only if the loop already closed the handle.
	db, err := hotchunk.OpenExisting(p.cat.Layout().HotChunkDirs(c), c, p.cat, silentLogger())
	released := err == nil
	if db != nil {
		_ = db.Close()
	}
	// (2) The next chunk must already be open+ready before this publish fires.
	st, herr := p.cat.HotState(c + 1)
	ready := herr == nil && st == geometry.HotReady

	p.mu.Lock()
	defer p.mu.Unlock()
	p.published = append(p.published, c)
	p.closedReleased = append(p.closedReleased, released)
	p.nextReady = append(p.nextReady, ready)
}

// TestRunIngestionLoop_HandoffFenceClosesBeforeNextKey pins the bounded loop's
// boundary handoff order: the closingSink has released the just-closed chunk's
// write handle before the boundary wake fires, and the next chunk's hot key is
// already "ready" at wake time.
func TestRunIngestionLoop_HandoffFenceClosesBeforeNextKey(t *testing.T) {
	t.Parallel() // seeds a near-full chunk (one synced commit per ledger)
	cat, _ := testCatalog(t)
	c := chunk.ID(0)
	c1 := c + 1
	resume := seedLastCommitted(t, cat, c.LastLedger()-1) // == c.LastLedger()

	stream := &fakeCoreStream{frames: map[uint32][]byte{
		c.LastLedger():   rpcv2test.ZeroTxLCMBytes(t, c.LastLedger()),   // boundary 0->1
		c1.FirstLedger(): rpcv2test.ZeroTxLCMBytes(t, c1.FirstLedger()), // a ledger in chunk 1
	}, endErr: errors.New("end")}

	// Build the loop config manually so the boundary publisher is our fence checker.
	db, err := openHotDBForChunk(cat, chunk.IDFromLedger(resume), silentLogger())
	require.NoError(t, err)
	fence := &fencePublisher{cat: cat}
	cfg := ingestionLoopConfig{
		Stream: stream, Resume: resume, HotDB: db, Catalog: cat, Boundary: fence, Logger: silentLogger(),
		Registry: &closingSink{},
	}

	require.Error(t, runIngestionLoop(context.Background(), cfg), "stream ran dry")

	require.Equal(t, []chunk.ID{c}, fence.published, "the completed chunk was published at the boundary")
	require.Equal(t, []bool{true}, fence.closedReleased, "the closed chunk's write LOCK was released before publish")
	require.Equal(t, []bool{true}, fence.nextReady, "the next chunk's hot key was ready before publish")
}

// TestRunIngestionLoop_BoundaryTransfersOwnershipToRegistry: with a registry set, the
// boundary does NOT close the completed chunk's DB — the registry keeps it open (for
// queries and the freeze) and the next chunk's handle is published too.
func TestRunIngestionLoop_BoundaryTransfersOwnershipToRegistry(t *testing.T) {
	t.Parallel() // seeds a near-full chunk (one synced commit per ledger)
	cat, _ := testCatalog(t)
	c := chunk.ID(0)
	c1 := c + 1
	resume := seedLastCommitted(t, cat, c.LastLedger()-1) // == c.LastLedger()

	stream := &fakeCoreStream{frames: map[uint32][]byte{
		c.LastLedger():   rpcv2test.ZeroTxLCMBytes(t, c.LastLedger()),   // boundary 0->1
		c1.FirstLedger(): rpcv2test.ZeroTxLCMBytes(t, c1.FirstLedger()), // a ledger in chunk 1
	}, endErr: errors.New("end")}

	db, err := openHotDBForChunk(cat, chunk.IDFromLedger(resume), silentLogger())
	require.NoError(t, err)
	registry := query.NewRegistry(cat, geometry.NewRetention(0, 0))
	cfg := ingestionLoopConfig{
		Stream: stream, Resume: resume, HotDB: db, Catalog: cat,
		Boundary: &recordingBoundary{}, Logger: silentLogger(), Registry: registry,
	}

	require.Error(t, runIngestionLoop(context.Background(), cfg), "stream ran dry")

	// The completed chunk stays in the registry, still open (the loop closed only the
	// live chunk on exit), and the next chunk's handle was published.
	completed, ok := registry.Handle(c)
	require.True(t, ok, "completed chunk's handle retained in the registry")
	_, ok = registry.Handle(c1)
	require.True(t, ok, "next chunk's handle published")

	maxSeq, present, err := completed.MaxCommittedSeq()
	require.NoError(t, err)
	require.True(t, present)
	assert.Equal(t, c.LastLedger(), maxSeq, "the retained handle still answers reads")

	_ = completed.Close() // registry-owned; not closed by the loop
}

// ---------------------------------------------------------------------------
// runIngestionLoop — clean shutdown vs crash (classified at the daemon top
// level: ctx-canceled return is clean, any other error is restartable).
// ---------------------------------------------------------------------------

// TestRunIngestionLoop_CtxCancelReturnsCtxErr: a ctx cancellation while the stream
// is blocking on the tip makes RawLedgers yield ctx.Err(); the loop returns that
// (the daemon top level classifies a ctx-canceled return as a clean shutdown).
func TestRunIngestionLoop_CtxCancelReturnsCtxErr(t *testing.T) {
	cat, _ := testCatalog(t)
	c := chunk.ID(0)
	first := c.FirstLedger()

	stream := streamForSeqs(t, first, first+1)
	stream.blockOnCtx = true // after the frames, behave like a live tip stream
	cfg, _ := loopConfig(t, stream, cat, first)
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)
	go func() {
		done <- runIngestionLoop(ctx, cfg)
	}()

	require.Eventually(t, func() bool {
		return stream.calls.Load() >= 3 // ingested 2 frames, blocked on the 3rd
	}, 5*time.Second, 5*time.Millisecond)
	cancel()

	select {
	case err := <-done:
		require.Error(t, err)
		require.ErrorIs(t, err, context.Canceled, "the loop surfaces the ctx-canceled stream error")
	case <-time.After(10 * time.Second):
		t.Fatal("ingestion loop did not stop on ctx cancellation")
	}
}

// TestRunIngestionLoop_CleanStreamEndIsError: an ingestion stream that EXHAUSTS with no
// error and no ctx cancellation (a graceful end the daemon never expects from captive
// core) surfaces as a non-nil restartable error — never a nil return, which g.Wait would
// read as a clean shutdown and silently stop ingesting.
func TestRunIngestionLoop_CleanStreamEndIsError(t *testing.T) {
	cat, _ := testCatalog(t)
	c := chunk.ID(0)
	first := c.FirstLedger()

	stream := streamForSeqs(t, first, first+2)
	stream.endClean = true // exhaust cleanly past the prefix (no error, no ctx cancel)
	cfg, _ := loopConfig(t, stream, cat, first)

	err := runIngestionLoop(context.Background(), cfg)
	require.Error(t, err, "a graceful stream end must surface as an error, not nil")
	require.Contains(t, err.Error(), "ended unexpectedly")
	require.NotErrorIs(t, err, context.Canceled, "a clean stream end is restartable, not a clean shutdown")
}

// TestRunIngestionLoop_StreamErrorReturnsError: a stream error (not a shutdown)
// propagates as a restartable failure.
func TestRunIngestionLoop_StreamErrorReturnsError(t *testing.T) {
	cat, _ := testCatalog(t)
	c := chunk.ID(0)
	first := c.FirstLedger()

	boom := errors.New("backend exploded")
	stream := streamForSeqs(t, first, first)
	stream.yieldErrAt = first + 1
	stream.errAt = boom
	cfg, _ := loopConfig(t, stream, cat, first)

	err := runIngestionLoop(context.Background(), cfg)
	require.Error(t, err)
	require.ErrorIs(t, err, boom)
}

// gateHeld reports whether g is held: Wait on a done context errs only then.
func gateHeld(ctx context.Context, g *ingest.Gate) bool {
	done, cancel := context.WithCancel(ctx)
	cancel()
	return g.Wait(done) != nil
}

// gateProbe is the loop's stream and registry. It records whether the gate is
// held at each ledger's publish and each time the loop comes back for the
// next ledger.
type gateProbe struct {
	closingSink

	inner ledgerbackend.LedgerStream
	gate  *ingest.Gate
	held  []bool
}

func (p *gateProbe) RawLedgers(
	ctx context.Context, r ledgerbackend.Range, opts ...ledgerbackend.StreamOption,
) iter.Seq2[[]byte, error] {
	return func(yield func([]byte, error) bool) {
		for raw, err := range p.inner.RawLedgers(ctx, r, opts...) {
			if !yield(raw, err) {
				return
			}
			p.held = append(p.held, gateHeld(ctx, p.gate))
		}
	}
}

func (p *gateProbe) SetLatestLedger(uint32, query.CloseTime) {
	p.held = append(p.held, gateHeld(context.Background(), p.gate))
}

// TestRunIngestionLoop_HoldsTheGatePerLedger: the gate is held through each
// ledger's publish, released while the loop waits for the next ledger, and
// released when the loop fails inside a ledger.
func TestRunIngestionLoop_HoldsTheGatePerLedger(t *testing.T) {
	cat, _ := testCatalog(t)
	first := chunk.ID(0).FirstLedger()

	inner := streamForSeqs(t, first, first+1)
	inner.frames[first+2] = bytes.Repeat([]byte{0xff}, 16)
	probe := &gateProbe{inner: inner, gate: new(ingest.Gate)}
	cfg, _ := loopConfig(t, probe, cat, first)
	cfg.Registry = probe
	cfg.Gate = probe.gate

	err := runIngestionLoop(context.Background(), cfg)
	require.ErrorContains(t, err, fmt.Sprintf("ingest ledger %d", first+2))
	assert.Equal(t, []bool{true, false, true, false}, probe.held)
	assert.False(t, gateHeld(context.Background(), probe.gate), "the loop's exit releases the gate")
}

// ---------------------------------------------------------------------------
// runIngestionLoop — restart resumes idempotently from the derived last-committed.
// ---------------------------------------------------------------------------

// TestRunIngestionLoop_RestartResumesFromLastCommitted: after a first run commits a
// prefix and exits, a second run over a FRESH open of the SAME hot dir resumes at
// last-committed+1 (asserted via the FIRST seq the stream is asked for) — the stream
// range starts at the derived resume, and the final last-committed is exactly the last
// delivered seq.
func TestRunIngestionLoop_RestartResumesFromLastCommitted(t *testing.T) {
	cat, _ := testCatalog(t)
	c := chunk.ID(0)
	first := c.FirstLedger()

	// First run: loopConfig opens empty chunk 0 (resumes at first), the loop commits
	// [first, first+2], then the stream errs.
	stream1 := streamForSeqs(t, first, first+2)
	stream1.endErr = errors.New("end")
	cfg1, _ := loopConfig(t, stream1, cat, first)
	err := runIngestionLoop(context.Background(), cfg1)
	require.Error(t, err)
	assert.Equal(t, first, stream1.firstSeen.Load(), "first run resumed at the chunk's first ledger")

	// The durable last-committed ledger now implies resume first+3 — exactly what
	// startup would derive on restart. Close the handle before the loop reopens the dir.
	db2, err := openHotDBForChunk(cat, c, silentLogger())
	require.NoError(t, err)
	resume := impliedResume(t, db2)
	assert.Equal(t, first+3, resume, "restart resumes one past the durable last-committed ledger")
	require.NoError(t, db2.Close())

	// Second run resumes at the derived last-committed ledger and commits two more ledgers.
	stream2 := streamForSeqs(t, first+3, first+5)
	stream2.endErr = errors.New("end")
	cfg2, _ := loopConfig(t, stream2, cat, resume)
	err = runIngestionLoop(context.Background(), cfg2)
	require.Error(t, err)
	assert.Equal(t, first+3, stream2.firstSeen.Load(), "second run resumed at last-committed+1")

	reopened, err := hotchunk.Open(cat.Layout().HotChunkDirs(c), c, cat, silentLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	maxSeq, ok, err := reopened.MaxCommittedSeq()
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, first+5, maxSeq)
}

// eventCount reads the hot events store's committed event count, failing the
// test on the (close-only) error the Reader contract allows.
func eventCount(t *testing.T, r interface{ EventCount() (uint32, error) }) uint32 {
	t.Helper()
	n, err := r.EventCount()
	require.NoError(t, err)
	return n
}

// TestClosingSink pins the bounded loop's sink contract directly: publishing the
// next chunk's handle closes the previous one, a same-handle republish is a
// no-op (the loop republishes nothing today, but the guard keeps the sink safe
// against one), and the latest-ledger advance is discarded. The final handle
// stays open — the loop's own deferred close owns it.
func TestClosingSink(t *testing.T) {
	cat, _ := testCatalog(t)
	a, err := openHotDBForChunk(cat, 0, silentLogger())
	require.NoError(t, err)
	b, err := openHotDBForChunk(cat, 1, silentLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = b.Close() })

	s := &closingSink{}
	s.PublishHandle(0, a)
	s.PublishHandle(0, a) // same-handle republish: must not close a
	_, _, err = a.MaxCommittedSeq()
	require.NoError(t, err, "a survives its own republish")

	s.PublishHandle(1, b) // the next chunk's publish closes the previous handle
	_, _, err = a.MaxCommittedSeq()
	require.Error(t, err, "a is closed once b is published")
	_, _, err = b.MaxCommittedSeq()
	require.NoError(t, err, "the newest handle stays open for the loop's deferred close")

	s.SetLatestLedger(42, query.CloseTimeAt(0)) // discarded; must not panic
}

// readLedgerRaw is the owning read the stores no longer expose: WithLedger plus
// the copy. Nothing served keeps a whole ledger, so the copy belongs to the
// tests that assert on one rather than to an API sitting next to the pooled read.
func readLedgerRaw(r interface {
	WithLedger(seq uint32, fn func(raw []byte) error) error
}, seq uint32,
) ([]byte, error) {
	var out []byte
	err := r.WithLedger(seq, func(raw []byte) error {
		out = bytes.Clone(raw)
		return nil
	})
	return out, err
}
