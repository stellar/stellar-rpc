package bench

import (
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/observability"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/hotchunk"
)

// TestCSVSinkExactOutput replays a fixed signal sequence from two goroutines
// and asserts the exact CSV bytes: aggregation is order-independent (sorted
// percentiles, summed totals), so the concurrent interleaving must not change
// the report. Covers both sink interfaces (ingest.MetricSink and the
// observability.Metrics signals RunBackfill emits), the zero-duration
// exclusion rule, row suppression, file suppression (no per-type txhash or
// events stage signals → no txhash.csv / events.csv), and the fixed row
// orders.
func TestCSVSinkExactOutput(t *testing.T) {
	sink := newCSVSink()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		sink.ColdExtract(10, 1)
		sink.ColdExtract(20, 2)
		sink.ColdExtract(0, 5) // zero duration: excluded, items dropped
		sink.IngestStage("ledgers", "write", 5, 1)
		sink.IngestStage("ledgers", "finalize", 7, 0)
		sink.ColdIngest("ledgers", 100, 10000)
		sink.HotPhase(hotchunk.PhaseExtract, 10, 0)
		sink.Freeze(300)
	}()
	go func() {
		defer wg.Done()
		sink.ColdExtract(30, 3)
		sink.ColdExtract(40, 4)
		sink.IngestStage("ledgers", "write", 5, 1)
		sink.ColdIngest("events", 50, 20)
		sink.ColdChunkTotal(200)
		sink.Rebuild(40)
		sink.HotPhase(hotchunk.PhaseCommit, 50, 0)
		sink.HotPhase(hotchunk.PhaseCommit, 60, 3)
	}()
	wg.Wait()

	outDir := t.TempDir()
	written, err := sink.writeCSVs(outDir)
	require.NoError(t, err)
	require.Len(t, written, 3)

	want := map[string]string{
		"ledgers.csv": csvHeader + "\n" +
			"write,2,2,10,5,5,5,5\n" +
			"finalize,1,0,7,7,7,7,7\n",
		"hot.csv": csvHeader + "\n" +
			"extract,1,0,10,10,10,10,10\n" +
			"commit,2,3,110,50,60,60,60\n",
		"driver.csv": csvHeader + "\n" +
			"backfill_wall,1,0,300,300,300,300,300\n" +
			"index_rebuild,1,0,40,40,40,40,40\n" +
			"chunk_total,1,0,200,200,200,200,200\n" +
			"ledgers_total,1,10000,100,100,100,100,100\n" +
			"events_total,1,20,50,50,50,50,50\n" +
			"cold_extract,4,10,100,20,40,40,40\n",
	}
	for name, content := range want {
		got, rerr := os.ReadFile(filepath.Join(outDir, name))
		require.NoError(t, rerr, name)
		assert.Equal(t, content, string(got), name)
	}
	assert.NoFileExists(t, filepath.Join(outDir, "txhash.csv"))
	assert.NoFileExists(t, filepath.Join(outDir, "events.csv"))
}

// TestCSVSinkHotIngestTotal: each HotLedger call is one ingest_total sample
// (items=1) with the duration the caller reports. A failed ledger sends its
// phases but no HotLedger, so it contributes nothing.
func TestCSVSinkHotIngestTotal(t *testing.T) {
	sink := newCSVSink()

	// ledger plays one complete ledger: the six phases, then the whole-ledger
	// total, which is more than the phase sum (base*6+21ns): it also has the
	// time between the phases.
	ledger := func(base, total time.Duration) {
		sink.HotPhase(hotchunk.PhaseExtract, base+1, 0)
		sink.HotPhase(hotchunk.PhaseLedgers, base+2, 1)
		sink.HotPhase(hotchunk.PhaseTxhash, base+3, 4)
		sink.HotPhase(hotchunk.PhaseEvents, base+4, 2)
		sink.HotPhase(hotchunk.PhaseCommit, base+5, 0)
		sink.HotPhase(hotchunk.PhaseApply, base+6, 0)
		sink.HotLedger(total)
	}
	ledger(100, 700)
	ledger(200, 1300)

	// A failed ledger: extract ran, then PhaseCommit failed — no HotLedger, so
	// no ingest_total sample.
	sink.HotPhase(hotchunk.PhaseExtract, 10, 0)
	sink.HotPhase(hotchunk.PhaseCommit, 20, 0)

	outDir := t.TempDir()
	_, err := sink.writeCSVs(outDir)
	require.NoError(t, err)

	// hot.csv has one row for each phase label.
	hot := readCSV(t, filepath.Join(outDir, "hot.csv"))
	for _, row := range []string{"extract", coldTypeLedgers, coldTypeTxhash, coldTypeEvents, "commit", "apply"} {
		assert.Contains(t, hot, row)
	}
	assert.Len(t, hot, 6)

	driver := readCSV(t, filepath.Join(outDir, "driver.csv"))
	require.Contains(t, driver, "ingest_total")
	assert.EqualValues(t, 2, driver["ingest_total"]["n"])
	assert.EqualValues(t, 2, driver["ingest_total"]["n_items"])
	assert.EqualValues(t, 700+1300, driver["ingest_total"]["total_ns"])
}

// TestCSVSinkEmpty asserts a sink with no signals writes no files.
func TestCSVSinkEmpty(t *testing.T) {
	outDir := t.TempDir()
	written, err := newCSVSink().writeCSVs(outDir)
	require.NoError(t, err)
	assert.Empty(t, written)
	entries, err := os.ReadDir(outDir)
	require.NoError(t, err)
	assert.Empty(t, entries)
}

// TestCSVSinkLastCommitted pins the gauge semantics the hot driver's
// completion check relies on: latest value wins, and dropped observability
// signals stay dropped.
func TestCSVSinkLastCommitted(t *testing.T) {
	sink := newCSVSink()
	assert.Zero(t, sink.lastCommittedSeq())
	sink.LastCommitted(41)
	sink.LastCommitted(42)
	assert.EqualValues(t, 42, sink.lastCommittedSeq())

	// No schedule attached, so LastCommitted records no pace_lag row.
	sink.LiveHotChunks(3)
	sink.ChunksRemaining(2)
	sink.TxHashIndexesRemaining(1)
	sink.FailedDeletions(observability.DeletionFailures{RocksDBError: 1})
	written, err := sink.writeCSVs(t.TempDir())
	require.NoError(t, err)
	assert.Empty(t, written)
}

// TestCSVSinkPaceLag drives LastCommitted against an anchored schedule and an
// injected clock: each committed ledger's lag is now − its due time. Ledger 2
// (due at the anchor) commits 30ms in; ledger 3 stays on pace at 30ms; ledger 4
// falls 200ms behind. Assert the recorded per-ledger lag samples and that the
// aggregated pace_lag row carries one item per ledger.
func TestCSVSinkPaceLag(t *testing.T) {
	clock := &fakeClock{t: time.Unix(0, 0)}
	sched := &paceSchedule{interval: 100 * time.Millisecond, firstSeq: 2, clock: clock.now}
	sched.dueForPos(0) // anchor the schedule as the pacer would, at the first yield
	sink := newCSVSink()
	sink.schedule = sched

	clock.advance(30 * time.Millisecond) // ledger 2 (due t0) commits at t0+30
	sink.LastCommitted(2)
	clock.advance(100 * time.Millisecond) // ledger 3 (due t0+100) commits at t0+130
	sink.LastCommitted(3)
	clock.advance(270 * time.Millisecond) // ledger 4 (due t0+200) commits at t0+400
	sink.LastCommitted(4)

	assert.Equal(t, []time.Duration{30 * time.Millisecond, 30 * time.Millisecond, 200 * time.Millisecond},
		paceLagSamples(sink))

	driver := readCSV(t, filepath.Join(mustWriteCSVs(t, sink), "driver.csv"))
	require.Contains(t, driver, "pace_lag")
	assert.EqualValues(t, 3, driver["pace_lag"]["n"])
	assert.EqualValues(t, 3, driver["pace_lag"]["n_items"])
}

// TestCSVSinkPaceLagClampedToZero: a ledger committing before its due time (its
// lag would be negative) records a zero-lag sample. Zero-lag samples are part
// of the lag distribution (an on-time ledger), so a paced run whose only
// sample is on-time still writes a pace_lag row, with all percentiles 0.
func TestCSVSinkPaceLagClampedToZero(t *testing.T) {
	clock := &fakeClock{t: time.Unix(0, 0)}
	sched := &paceSchedule{interval: 100 * time.Millisecond, firstSeq: 2, clock: clock.now}
	sched.dueForPos(0)
	sink := newCSVSink()
	sink.schedule = sched

	sink.LastCommitted(5) // pos 3, due t0+300, clock still t0 → lag −300ms → clamped 0

	assert.Equal(t, []time.Duration{0}, paceLagSamples(sink)) // the raw (zero) sample is recorded
	driver := readCSV(t, filepath.Join(mustWriteCSVs(t, sink), "driver.csv"))
	require.Contains(t, driver, "pace_lag")
	assert.EqualValues(t, 1, driver["pace_lag"]["n"])
	assert.EqualValues(t, 1, driver["pace_lag"]["n_items"])
	assert.EqualValues(t, 0, driver["pace_lag"]["p50_ns"])
	assert.EqualValues(t, 0, driver["pace_lag"]["p99_ns"])
}

// TestCSVSinkPaceLagMixed: on-time (zero-lag) and late ledgers aggregate into
// one pace_lag row that counts every committed ledger, so the percentiles
// reflect how often the run kept pace, not just how late the late ledgers were.
func TestCSVSinkPaceLagMixed(t *testing.T) {
	clock := &fakeClock{t: time.Unix(0, 0)}
	sched := &paceSchedule{interval: 100 * time.Millisecond, firstSeq: 2, clock: clock.now}
	sched.dueForPos(0)
	sink := newCSVSink()
	sink.schedule = sched

	sink.LastCommitted(2) // due t0, commits at t0 → lag 0
	clock.advance(100 * time.Millisecond)
	sink.LastCommitted(3) // due t0+100, commits at t0+100 → lag 0
	clock.advance(200 * time.Millisecond)
	sink.LastCommitted(4) // due t0+200, commits at t0+300 → lag 100ms

	assert.Equal(t, []time.Duration{0, 0, 100 * time.Millisecond}, paceLagSamples(sink))

	driver := readCSV(t, filepath.Join(mustWriteCSVs(t, sink), "driver.csv"))
	require.Contains(t, driver, "pace_lag")
	assert.EqualValues(t, 3, driver["pace_lag"]["n"])
	assert.EqualValues(t, 3, driver["pace_lag"]["n_items"])
	assert.EqualValues(t, 0, driver["pace_lag"]["p50_ns"]) // 2 of 3 ledgers on time
	assert.Equal(t, (100 * time.Millisecond).Nanoseconds(), driver["pace_lag"]["max_ns"])
}

// TestCSVSinkPaceLagUnanchored: a commit arriving before the schedule anchors
// has no due time to score against, so it records nothing — guarding the
// pace_lag row against a garbage lag measured from the zero time.
func TestCSVSinkPaceLagUnanchored(t *testing.T) {
	clock := &fakeClock{t: time.Unix(0, 0)}
	sink := newCSVSink()
	sink.schedule = &paceSchedule{interval: 100 * time.Millisecond, firstSeq: 2, clock: clock.now}

	sink.LastCommitted(2)

	assert.Empty(t, paceLagSamples(sink))
	written, err := sink.writeCSVs(t.TempDir())
	require.NoError(t, err)
	assert.Empty(t, written)
}

// TestCSVSinkPaceLagBelowFirstSeq: a commit for a ledger below the schedule's
// firstSeq is off the schedule entirely, so it records nothing — guarding the
// pace_lag row against the wrapped uint32 offset a below-range seq would
// otherwise score against.
func TestCSVSinkPaceLagBelowFirstSeq(t *testing.T) {
	clock := &fakeClock{t: time.Unix(0, 0)}
	sched := &paceSchedule{interval: 100 * time.Millisecond, firstSeq: 2, clock: clock.now}
	sched.dueForPos(0)
	sink := newCSVSink()
	sink.schedule = sched

	sink.LastCommitted(1)

	assert.Empty(t, paceLagSamples(sink))
}

// mustWriteCSVs writes the sink's report to a temp dir and returns it.
func mustWriteCSVs(t *testing.T, sink *csvSink) string {
	t.Helper()
	outDir := t.TempDir()
	_, err := sink.writeCSVs(outDir)
	require.NoError(t, err)
	return outDir
}

// paceLagSamples returns the recorded pace_lag sample durations in record order.
func paceLagSamples(sink *csvSink) []time.Duration {
	sink.mu.Lock()
	defer sink.mu.Unlock()
	sr := sink.rows[rowKey{file: fileDriver, row: driverPaceLag}]
	if sr == nil {
		return nil
	}
	ds := make([]time.Duration, len(sr.samples))
	for i, sm := range sr.samples {
		ds[i] = sm.d
	}
	return ds
}

// TestAggregatePercentiles: each percentile is the nearest-rank sample,
// s[ceil(p × n) − 1], also when p × n is an integer.
func TestAggregatePercentiles(t *testing.T) {
	for _, tc := range []struct {
		n             int
		p50, p90, p99 time.Duration
	}{
		{1, 1, 1, 1},
		{2, 1, 2, 2},
		{10, 5, 9, 10},
		{99, 50, 90, 99},
		{100, 50, 90, 99},
		{101, 51, 91, 100},
	} {
		t.Run(strconv.Itoa(tc.n), func(t *testing.T) {
			// Samples 1..n, so a sample's value is its rank.
			var s series
			for i := tc.n; i >= 1; i-- {
				s.observe(time.Duration(i), 0)
			}
			r, ok := aggregate("row", &s, false)
			require.True(t, ok)
			assert.Equal(t, tc.p50, r.p50, "p50")
			assert.Equal(t, tc.p90, r.p90, "p90")
			assert.Equal(t, tc.p99, r.p99, "p99")
			assert.Equal(t, time.Duration(tc.n), r.maxv, "max")
		})
	}
}
