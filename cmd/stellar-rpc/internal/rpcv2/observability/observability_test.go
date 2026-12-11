package observability

import (
	"slices"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/query"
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
	m.FailedDeletions(1)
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
			if labels := metric.GetLabel(); len(labels) == 1 && slices.Contains(
				[]string{"reason", "task", "data_type"}, labels[0].GetName()) {
				name += "{" + labels[0].GetValue() + "}"
			} else if len(labels) == 2 && labels[0].GetName() == "data_type" && labels[1].GetName() == "store" {
				name += "{" + labels[1].GetValue() + "," + labels[0].GetValue() + "}" // sorted by name
			} else {
				require.Empty(t, labels,
					"%s: only one of the reason, task and data_type labels, or the store and data_type labels, are expected", name)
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
	m.FailedDeletions(2)
	m.Freeze(100 * time.Millisecond) // not exported

	values := gather(t, reg)
	// Six integrity reasons read process-wide tallies, which other tests in
	// this binary may move: pin that they are exported, not their values.
	const integrity = "test_ns_storage_integrity_errors_total"
	for _, reason := range []string{
		reasonChunkUnavailable, reasonLedgerFileMissing, reasonEventsFileMissing,
		reasonTxHashIndexFileMissing, reasonFileCorrupt, reasonHotStoreClosed,
	} {
		series := integrity + "{" + reason + "}"
		require.Contains(t, values, series, "every reason is exported, zero included")
		delete(values, series)
	}
	mismatch := integrity + "{" + reasonHotTxIndexMismatch + "}"
	assert.Equal(t, map[string]float64{
		"test_ns_ingest_local_latest_ledger":                         58,
		"test_ns_ingest_local_latest_ledger_close_timestamp_seconds": 1700000000,
		"test_ns_ingest_ledgers_remaining":                           2_000_000,
		"test_ns_ingest_txhash_indexes_remaining":                    3,
		"test_ns_ingest_txhash_index_last_build_duration_seconds":    1.5,
		"test_ns_ingest_task_retries_total{" + TaskChunk + "}":       2,
		"test_ns_ingest_task_retries_total{" + TaskTxHashIndex + "}": 0,
		"test_ns_storage_rocksdb_chunks":                             4,
		"test_ns_storage_failed_deletions":                           2,
		mismatch:                                                     0,
	}, values, "exactly these series, with these values")

	m.TxIndexInconsistency()
	assert.InDelta(t, 1, gather(t, reg)[mismatch], 0)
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
	assert.NotContains(t, values, "test_ns_ingest_ledgers_remaining")
	assert.NotContains(t, values, "test_ns_ingest_txhash_indexes_remaining")
	assert.NotContains(t, values, "test_ns_storage_failed_deletions")
	assert.NotContains(t, values, "test_ns_storage_rocksdb_chunks")
	assert.NotContains(t, values, "test_ns_ingest_local_latest_ledger")

	m.LastCommitted(0)
	m.LastCommittedCloseTime(0)
	m.ChunksRemaining(0)
	m.FailedDeletions(0)
	m.LiveHotChunks(0)
	values = gather(t, reg)
	for _, name := range []string{
		"test_ns_ingest_local_latest_ledger",
		"test_ns_ingest_local_latest_ledger_close_timestamp_seconds",
		"test_ns_ingest_ledgers_remaining",
		"test_ns_storage_failed_deletions",
		"test_ns_storage_rocksdb_chunks",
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

// TestStoreReadTime pins that each store and data type has a series from the
// start, and that a read goes to the series of its store and data type with
// its time in seconds.
func TestStoreReadTime(t *testing.T) {
	reg := prometheus.NewRegistry()
	readTime := NewStoreReadTime(reg, "test_ns")
	readTime.Observe(query.StoreRocksDB, geometry.KindLedgers, 1*time.Second)
	readTime.Observe(query.StoreImmutableFiles, geometry.KindLedgers, 2*time.Second)
	readTime.Observe(query.StoreImmutableFiles, geometry.KindLedgers, 2*time.Second)
	readTime.Observe(query.StoreRocksDB, geometry.KindEvents, 3*time.Second)
	readTime.Observe(query.StoreRocksDB, geometry.KindTxHash, time.Second) // no series: dropped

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
		labels := metric.GetLabel() // sorted by name: data_type, store
		require.Len(t, labels, 2)
		h := metric.GetHistogram()
		got[labels[1].GetValue()+","+labels[0].GetValue()] = series{h.GetSampleCount(), h.GetSampleSum()}
	}
	assert.Equal(t, map[string]series{
		"rocksdb,ledgers":         {1, 1},
		"immutable_files,ledgers": {2, 4},
		"rocksdb,events":          {1, 3},
		"immutable_files,events":  {0, 0},
	}, got)
}
