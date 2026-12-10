package observability

import (
	"slices"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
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
	// The read counts are process-wide tallies too.
	for _, series := range []string{
		"{rocksdb,ledgers}", "{immutable_files,ledgers}", "{rocksdb,events}", "{immutable_files,events}",
	} {
		series = "test_ns_storage_reads_total" + series
		require.Contains(t, values, series, "each store and data type is exported, zero included")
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

// TestStoreReadCollectors pins which tally each storage_reads_total series
// exports: the store and the data type of the series are the ones of the tally.
func TestStoreReadCollectors(t *testing.T) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(storeReadCollectors("test_ns", func(kind geometry.Kind) (uint64, uint64) {
		if kind == geometry.KindLedgers {
			return 1, 2
		}
		return 3, 4
	})...)
	assert.Equal(t, map[string]float64{
		"test_ns_storage_reads_total{rocksdb,ledgers}":         1,
		"test_ns_storage_reads_total{immutable_files,ledgers}": 2,
		"test_ns_storage_reads_total{rocksdb,events}":          3,
		"test_ns_storage_reads_total{immutable_files,events}":  4,
	}, gather(t, reg))
}
