package observability

import (
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	supportlog "github.com/stellar/go-stellar-sdk/support/log"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/query"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/rocksdb"
)

// ---------------------------------------------------------------------------
// NopMetrics / MetricsOrNop
// ---------------------------------------------------------------------------

// A nil Metrics resolves to a no-op that never panics on any signal.
func TestMetricsOrNop_NilNeverPanics(t *testing.T) {
	m := MetricsOrNop(nil)
	require.NotNil(t, m)
	m.LastCommitted(5)
	m.LastCommittedCloseTime(1700000000)
	m.LiveHotChunks(3)
	m.ChunksRemaining(1)
	m.TxHashIndexesRemaining(1)
	m.Rebuild(time.Second)
	m.FailedDeletions(DeletionFailures{RocksDBInUse: 1})
	m.TxIndexInconsistency()
	m.Freeze(time.Second)
}

// ---------------------------------------------------------------------------
// PrometheusMetrics — registration + signal recording into the registry.
// ---------------------------------------------------------------------------

// gather returns every exported series as "name" or "name{label value}" → value.
func gather(t *testing.T, reg *prometheus.Registry) map[string]float64 {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	values := map[string]float64{}
	for _, mf := range families {
		for _, metric := range mf.GetMetric() {
			name := mf.GetName()
			// Labels come sorted by name, so a failed-deletions series is
			// name{reason,store}.
			labelValues := make([]string, 0, len(metric.GetLabel()))
			for _, label := range metric.GetLabel() {
				require.Contains(t, []string{labelReason, "operation", "data_type", labelStore}, label.GetName(),
					"%s: only the reason, task, data_type and store labels are expected", name)
				labelValues = append(labelValues, label.GetValue())
			}
			if len(labelValues) > 0 {
				name += "{" + strings.Join(labelValues, ",") + "}"
			}
			switch {
			case metric.GetGauge() != nil:
				values[name] = metric.GetGauge().GetValue()
			case metric.GetCounter() != nil:
				values[name] = metric.GetCounter().GetValue()
			default:
				t.Fatalf("unexpected metric type for %s", name)
			}
		}
	}
	return values
}

// NewPrometheusMetrics registers without panicking and every signal updates the
// underlying collectors (asserted by gathering the registry). A collector built
// but left out of MustRegister is a silent no-op: it takes every signal and
// exports nothing. Gathering each one is what makes that visible.
func TestPrometheusMetrics_RegistersAndRecords(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewPrometheusMetrics(reg, "test_ns")

	m.LastCommitted(58)
	m.LastCommittedCloseTime(1700000000)
	m.LiveHotChunks(4)
	m.ChunksRemaining(200)
	m.TxHashIndexesRemaining(3)
	m.Rebuild(1500 * time.Millisecond)
	m.TaskRetry(TaskChunk)
	m.TaskRetry(TaskChunk)
	m.FailedDeletions(DeletionFailures{RocksDBInUse: 2, RocksDBError: 3, ImmutableFilesError: 4})
	m.Freeze(100 * time.Millisecond) // not exported

	values := gather(t, reg)
	// Five integrity reasons read process-wide tallies, which other tests in
	// this binary may move: pin that they are exported, not their values.
	const integrity = "test_ns_storage_integrity_errors_total"
	for _, reason := range []string{
		reasonChunkUnavailable, reasonLedgerFileMissing, reasonEventsFileMissing,
		reasonTxHashIndexFileMissing, reasonFileCorrupt,
	} {
		series := integrity + "{" + reason + "}"
		require.Contains(t, values, series, "every reason is exported, zero included")
		delete(values, series)
	}
	// Operations after a close are a process-wide tally too.
	require.Contains(t, values, opsAfterClose)
	delete(values, opsAfterClose)
	mismatch := integrity + "{" + reasonHotTxIndexMismatch + "}"
	assert.Equal(t, map[string]float64{
		"test_ns_ingest_local_latest_ledger":                                  58,
		"test_ns_ingest_local_latest_ledger_close_timestamp_seconds":          1700000000,
		"test_ns_ingest_immutable_ledgers_remaining":                          2_000_000,
		"test_ns_ingest_txhash_indexes_remaining":                             3,
		"test_ns_ingest_txhash_index_last_build_duration_seconds":             1.5,
		"test_ns_ingest_storage_build_retries_total{" + TaskChunk + "}":       2,
		"test_ns_ingest_storage_build_retries_total{" + TaskTxHashIndex + "}": 0,
		"test_ns_storage_rocksdb_ledger_ranges":                               4,
		"test_ns_storage_failed_deletions{in_use,rocksdb}":                    2,
		"test_ns_storage_failed_deletions{error,rocksdb}":                     3,
		"test_ns_storage_failed_deletions{error,immutable_files}":             4,
		mismatch: 0,
	}, values, "exactly these series, with these values")

	m.TxIndexInconsistency()
	assert.InDelta(t, 1, gather(t, reg)[mismatch], 0)
}

const opsAfterClose = "test_ns_storage_rocksdb_ops_after_close_total"

// An operation after a deferred close has its own counter. It is not a reason of
// the integrity family: the stored data is correct.
func TestPrometheusMetrics_OpsAfterClose(t *testing.T) {
	reg := prometheus.NewRegistry()
	NewPrometheusMetrics(reg, "test_ns")
	before := gather(t, reg)

	store, err := rocksdb.New(rocksdb.Config{Path: t.TempDir(), Logger: supportlog.New()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	closed, err := store.CloseIfIdle()
	require.NoError(t, err)
	require.True(t, closed)
	_, _, err = store.LastKey("")
	require.ErrorIs(t, err, rocksdb.ErrStoreClosed)

	after := gather(t, reg)
	assert.InDelta(t, before[opsAfterClose]+1, after[opsAfterClose], 0)
	delete(before, opsAfterClose)
	delete(after, opsAfterClose)
	assert.Equal(t, before, after, "no other series moves, the integrity family included")
}

// These gauges have no series until their first Set: a zero would read as a
// real close time, a real build duration, a finished backfill, or a run with
// no failed deletion.
func TestPrometheusMetrics_UnsetGaugesExportNothing(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewPrometheusMetrics(reg, "test_ns")

	values := gather(t, reg)
	assert.NotContains(t, values, "test_ns_ingest_local_latest_ledger_close_timestamp_seconds")
	assert.NotContains(t, values, "test_ns_ingest_txhash_index_last_build_duration_seconds")
	assert.NotContains(t, values, "test_ns_ingest_immutable_ledgers_remaining")
	assert.NotContains(t, values, "test_ns_ingest_txhash_indexes_remaining")
	assert.NotContains(t, values, "test_ns_storage_failed_deletions{in_use,rocksdb}")
	assert.NotContains(t, values, "test_ns_storage_failed_deletions{error,rocksdb}")
	assert.NotContains(t, values, "test_ns_storage_failed_deletions{error,immutable_files}")
	assert.NotContains(t, values, "test_ns_storage_rocksdb_ledger_ranges")
	assert.NotContains(t, values, "test_ns_ingest_local_latest_ledger")

	m.LastCommitted(0)
	m.LastCommittedCloseTime(0)
	m.ChunksRemaining(0)
	m.FailedDeletions(DeletionFailures{})
	m.LiveHotChunks(0)
	values = gather(t, reg)
	for _, name := range []string{
		"test_ns_ingest_local_latest_ledger",
		"test_ns_ingest_local_latest_ledger_close_timestamp_seconds",
		"test_ns_ingest_immutable_ledgers_remaining",
		"test_ns_storage_failed_deletions{in_use,rocksdb}",
		"test_ns_storage_failed_deletions{error,rocksdb}",
		"test_ns_storage_failed_deletions{error,immutable_files}",
		"test_ns_storage_rocksdb_ledger_ranges",
	} {
		assert.Contains(t, values, name, "a Set exports the series, zero included")
	}
}

// Double-registration on the same registry panics (one sink per registry).
func TestPrometheusMetrics_DoubleRegisterPanics(t *testing.T) {
	reg := prometheus.NewRegistry()
	NewPrometheusMetrics(reg, "test_ns")
	assert.Panics(t, func() { NewPrometheusMetrics(reg, "test_ns") },
		"re-registering the same collectors must panic (one sink per registry)")
}

// TestStoreReadTime pins that the time of a request in a store goes to the
// series of its method and store, in seconds, and that a series starts at the
// first observation.
func TestStoreReadTime(t *testing.T) {
	reg := prometheus.NewRegistry()
	readTime := NewStoreReadTime(reg, "test_ns")
	spent := func(d time.Duration) query.StoreTime { return query.StoreTime{Spent: d, Read: true} }
	readTime.Observe("getLedgers", query.StoreTimes{
		RocksDB: spent(1 * time.Second), ImmutableFiles: spent(2 * time.Second),
	})
	readTime.Observe("getLedgers", query.StoreTimes{ImmutableFiles: spent(2 * time.Second)})
	readTime.Observe("getEvents", query.StoreTimes{RocksDB: spent(3 * time.Second)})
	// A store that the request did not read gets no observation, also with a
	// time. A store that it read in no time gets one.
	readTime.Observe("getHealth", query.StoreTimes{RocksDB: query.StoreTime{Spent: time.Second}})
	readTime.Observe("getFeeStats", query.StoreTimes{ImmutableFiles: query.StoreTime{Read: true}})
	(*StoreReadTime)(nil).Observe("getLedgers", query.StoreTimes{RocksDB: spent(time.Second)})

	type series struct {
		count uint64
		sum   float64
	}
	got := map[string]series{}
	families, err := reg.Gather()
	require.NoError(t, err)
	require.Len(t, families, 1)
	require.Equal(t, "test_ns_storage_read_duration_seconds", families[0].GetName())
	for _, metric := range families[0].GetMetric() {
		labels := metric.GetLabel() // sorted by name: endpoint, store
		require.Len(t, labels, 2)
		require.Equal(t, "endpoint", labels[0].GetName())
		require.Equal(t, "store", labels[1].GetName())
		h := metric.GetHistogram()
		got[labels[0].GetValue()+","+labels[1].GetValue()] = series{h.GetSampleCount(), h.GetSampleSum()}
	}
	assert.Equal(t, map[string]series{
		"getLedgers,rocksdb":          {1, 1},
		"getLedgers,immutable_files":  {2, 4},
		"getEvents,rocksdb":           {1, 3},
		"getFeeStats,immutable_files": {1, 0},
	}, got)
}
