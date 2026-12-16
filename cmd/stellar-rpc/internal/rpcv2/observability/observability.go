package observability

import (
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/query"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/rocksdb"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/event"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/ledger"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/txhash"
)

// Metrics is the daemon's control-plane sink: node progress, the work left to
// build immutable files, and the state of the hot tier. It is distinct from the
// per-data-type ingest.MetricSink. All methods must be safe for concurrent use.
type Metrics interface {
	// LastCommitted sets the newest committed ledger. Owned by the two call sites
	// that know the TRUE value: startup/backfill (as history advances) and the
	// ingestion loop (once per committed ledger). The lifecycle run must NOT set
	// it — its chunk-aligned value would regress a mid-chunk ledger.
	LastCommitted(lastCommitted uint32)

	// LastCommittedCloseTime sets the close time (unix seconds) of the newest
	// committed ledger. Set once from the stored tip when serving opens, then by
	// the ingestion loop per ledger; never during startup backfill.
	LastCommittedCloseTime(unixSeconds int64)

	// LiveHotChunks sets the count of hot-chunk DBs on disk (the hot:chunk key
	// count). Set once when serving opens, at every chunk boundary, and by every
	// lifecycle run after its destroys; never during startup backfill.
	LiveHotChunks(count int)

	// ChunksRemaining and TxHashIndexesRemaining set the tasks the current plan
	// has not finished: chunk builds and index builds. Every plan publishes
	// both, an empty one as zero — startup backfill and the lifecycle's
	// per-boundary run alike. The end of startup backfill also sets both to
	// zero, because a start with nothing to build makes no plan. The chunk
	// count is exported in ledgers.
	ChunksRemaining(chunks int)
	TxHashIndexesRemaining(indexes int)

	// TaskRetry counts one failed attempt of a chunk write or an index build,
	// at the time its retry is scheduled; task is TaskChunk or TaskTxHashIndex.
	// The last failed attempt gets no count — no retry is scheduled. A shutdown
	// during the wait cancels a retry that is already counted.
	TaskRetry(task string)

	// Rebuild records one index build's wall-clock, from its start to its
	// commit. A failed build, a skipped build (the index is there already), the
	// cleanup after the commit, and backoff sleeps are not in the value.
	Rebuild(d time.Duration)

	// FailedDeletions sets how many deferred destroys failed in the lifecycle
	// run that just ended. It counts destroy steps, not files: a batch of chunk
	// artifacts is one step.
	FailedDeletions(failures DeletionFailures)

	// TxIndexInconsistency counts one lookup where an exact (hot) transaction
	// index disagreed with the ledger store — the index named a ledger that
	// lacks the transaction or cannot be served.
	TxIndexInconsistency()

	// Freeze reports one plan-and-execute wall-clock. Not a Prometheus metric
	// (the lifecycle logs it); the benchmark report reads it.
	Freeze(d time.Duration)
}

// NopMetrics discards every signal — the default when a config carries no Metrics.
type NopMetrics struct{}

func (NopMetrics) LastCommitted(uint32)             {}
func (NopMetrics) LastCommittedCloseTime(int64)     {}
func (NopMetrics) LiveHotChunks(int)                {}
func (NopMetrics) ChunksRemaining(int)              {}
func (NopMetrics) TxHashIndexesRemaining(int)       {}
func (NopMetrics) TaskRetry(string)                 {}
func (NopMetrics) Rebuild(time.Duration)            {}
func (NopMetrics) FailedDeletions(DeletionFailures) {}
func (NopMetrics) TxIndexInconsistency()            {}
func (NopMetrics) Freeze(time.Duration)             {}

// MetricsOrNop returns m, or NopMetrics{} when nil, so call sites never nil-check.
func MetricsOrNop(m Metrics) Metrics {
	if m == nil {
		return NopMetrics{}
	}
	return m
}

// The control-plane metrics sit in two groups. "ingest" is shared with the
// per-data-type sink (ingest.NewPrometheusSink): node progress and the work
// left to build immutable files. "storage" is what is on disk and whether reads
// found it sound.
const (
	subsystemIngest  = "ingest"
	subsystemStorage = "storage"
)

// Values of the reason label on storage_integrity_errors_total.
const (
	reasonChunkUnavailable       = "chunk_unavailable"
	reasonLedgerFileMissing      = "ledgers_file_missing"
	reasonEventsFileMissing      = "events_file_missing"
	reasonTxHashIndexFileMissing = "txhash_index_file_missing"
	reasonFileCorrupt            = "file_corrupt"
	reasonHotTxIndexMismatch     = "db_txhash_mismatch"
)

// Values of the task label on ingest_task_retries_total.
const (
	TaskChunk       = "chunk"
	TaskTxHashIndex = "txhash_index"
)

// DeletionFailures is the failed deferred destroys of one lifecycle run, by
// store and cause. Immutable files have no in-use case: no handle guards them.
type DeletionFailures struct {
	// RocksDBInUse counts hot chunks that a reader still held, so the run did
	// not try to remove them. The read was still running more than 30 s past
	// the longest request time limit, for example on a slow disk.
	RocksDBInUse int
	// RocksDBError counts hot chunks whose removal failed.
	RocksDBError int
	// ImmutableFilesError counts indexes and batches of chunk artifacts whose
	// removal failed.
	ImmutableFilesError int
}

// Label names.
const (
	labelStore  = "store"
	labelReason = "reason"
)

// Values of the store label on storage_failed_deletions and
// storage_read_duration_seconds.
const (
	storeRocksDB        = "rocksdb"
	storeImmutableFiles = "immutable_files"
)

// Values of the reason label on storage_failed_deletions.
const (
	deletionInUse = "in_use"
	deletionError = "error"
)

// unsetGauge is a gauge with no series until its first Set. A plain gauge
// exports 0 from registration, which reads as a real value: zero ledgers
// remaining before the first plan reads as a finished backfill.
type unsetGauge struct {
	gauge prometheus.Gauge
	set   atomic.Bool
}

func (u *unsetGauge) Set(v float64) {
	u.gauge.Set(v)
	u.set.Store(true)
}

func (u *unsetGauge) Describe(ch chan<- *prometheus.Desc) { u.gauge.Describe(ch) }

func (u *unsetGauge) Collect(ch chan<- prometheus.Metric) {
	if u.set.Load() {
		u.gauge.Collect(ch)
	}
}

// PrometheusMetrics is the production Metrics sink (constructed via NewPrometheusMetrics).
type PrometheusMetrics struct {
	latestLedger           *unsetGauge
	latestLedgerCloseTime  *unsetGauge
	ledgersRemaining       *unsetGauge
	txHashIndexesRemaining *unsetGauge
	txHashIndexLastBuild   *unsetGauge
	taskRetries            *prometheus.CounterVec
	hotChunks              *unsetGauge
	// One gauge for each pair of store and reason that can occur.
	rocksDBInUseDeletions *unsetGauge
	rocksDBErrorDeletions *unsetGauge
	fileErrorDeletions    *unsetGauge
	hotTxIndexMismatches  prometheus.Counter
}

// NewPrometheusMetrics builds a PrometheusMetrics and MustRegisters its collectors.
func NewPrometheusMetrics(registry *prometheus.Registry, namespace string) *PrometheusMetrics {
	gauge := func(subsystem, name, help string) prometheus.Gauge {
		return prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Subsystem: subsystem, Name: name, Help: help,
		})
	}
	// One family, one series per reason. Each reason should stay at zero, so one
	// alert rule covers the family: increase > 0.
	integrityErrors := func(reason string) prometheus.CounterOpts {
		return prometheus.CounterOpts{
			Namespace: namespace, Subsystem: subsystemStorage, Name: "integrity_errors_total",
			Help: "reads that found storage in a state the design rules out, by reason: " +
				"chunk_unavailable (no store serves a chunk inside the served range), " +
				"ledgers_file_missing, events_file_missing, txhash_index_file_missing " +
				"(an immutable file the catalog holds is not on disk), " +
				"file_corrupt (an immutable file is damaged, truncated, or does not match its chunk or its index; " +
				"counts each read that finds the damage, so one file can count more than once), " +
				"db_txhash_mismatch (a hot transaction index names a ledger without the transaction); " +
				"the three file_missing reasons count each failed open, when a reader opens the file: " +
				"one missing file can count more than once, and a missing file that no reader opens has no count",
			ConstLabels: prometheus.Labels{labelReason: reason},
		}
	}
	// One family, one series per store and reason.
	failedDeletions := func(store, reason string) *unsetGauge {
		return &unsetGauge{gauge: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Subsystem: subsystemStorage, Name: "failed_deletions",
			Help: "deletion steps that failed in the latest lifecycle run and wait for the next run, " +
				"by store and reason; " +
				"reason in_use: a read was still running more than 30 s past the longest request time limit, " +
				"for example on a slow disk, so the run did not try the deletion (rocksdb only); " +
				"reason error: the deletion failed; " +
				"for rocksdb, one step is one chunk (a chunk is 10,000 consecutive ledgers); " +
				"for immutable_files, one step is one transaction hash index or one batch of files, " +
				"and a batch counts as 1 for any number of files " +
				"(no value until the first run of this process that tried its deletions)",
			ConstLabels: prometheus.Labels{labelStore: store, labelReason: reason},
		})}
	}
	// Five reasons are tallied as package-level atomics in the store and
	// routing packages, below any metrics plumbing. CounterFuncs export them.
	integrityErrorsFunc := func(reason string, read func() uint64) prometheus.CounterFunc {
		return prometheus.NewCounterFunc(integrityErrors(reason), func() float64 { return float64(read()) })
	}

	m := &PrometheusMetrics{
		latestLedger: &unsetGauge{gauge: gauge(subsystemIngest, "local_latest_ledger",
			"sequence number of the latest ledger this node has stored "+
				"(no value until startup reads it from disk; during the first startup backfill "+
				"it shows the ledger before the earliest ledger of the node)")},
		latestLedgerCloseTime: &unsetGauge{gauge: gauge(subsystemIngest, "local_latest_ledger_close_timestamp_seconds",
			"close time, in unix seconds, of the latest ledger this node has stored "+
				"(no value until startup backfill ends and the node starts to serve)")},
		ledgersRemaining: &unsetGauge{gauge: gauge(subsystemIngest, "ledgers_remaining",
			"ledgers the node has still to write to immutable files, in steps of 10,000: "+
				"high during startup backfill, and 10,000 for some minutes each time 10,000 "+
				"new ledgers are complete (the node already serves those ledgers, so it is not a lag); "+
				"during startup backfill a 0 is not final, because a new plan can follow it; "+
				"no value until the first plan of this process, "+
				"or until startup backfill ends with nothing to build")},
		txHashIndexesRemaining: &unsetGauge{gauge: gauge(subsystemIngest, "txhash_indexes_remaining",
			"transaction hash index builds the current plan has still to finish "+
				"(one index is a file that finds the ledger of a transaction hash, for a range of chunks); "+
				"1 for some minutes at each chunk boundary is normal, because each new chunk rebuilds the current index; "+
				"no value until the first plan of this process, "+
				"or until startup backfill ends with nothing to build")},
		txHashIndexLastBuild: &unsetGauge{gauge: gauge(subsystemIngest, "txhash_index_last_build_duration_seconds",
			"wall-clock of the latest successful transaction hash index build "+
				"(no value until the first one in this process)")},
		taskRetries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: subsystemIngest, Name: "task_retries_total",
			Help: "failed attempts of a chunk write or a transaction hash index build " +
				"for which a retry was scheduled, by task " +
				"(the last failed attempt is not counted: the node stops)",
		}, []string{"task"}),
		hotChunks: &unsetGauge{gauge: gauge(subsystemStorage, "rocksdb_chunks",
			"chunks (a chunk is 10,000 consecutive ledgers) that have a RocksDB database on disk, "+
				"including any that wait for deletion "+
				"(no value until startup backfill ends and the node starts to serve)")},
		rocksDBInUseDeletions: failedDeletions(storeRocksDB, deletionInUse),
		rocksDBErrorDeletions: failedDeletions(storeRocksDB, deletionError),
		fileErrorDeletions:    failedDeletions(storeImmutableFiles, deletionError),
		hotTxIndexMismatches:  prometheus.NewCounter(integrityErrors(reasonHotTxIndexMismatch)),
	}

	// Both series export zero from the start, so "no retry" is a value.
	m.taskRetries.WithLabelValues(TaskChunk)
	m.taskRetries.WithLabelValues(TaskTxHashIndex)

	registry.MustRegister(
		m.latestLedger, m.latestLedgerCloseTime,
		m.ledgersRemaining, m.txHashIndexesRemaining, m.txHashIndexLastBuild, m.taskRetries,
		m.hotChunks, m.rocksDBInUseDeletions, m.rocksDBErrorDeletions, m.fileErrorDeletions,
		m.hotTxIndexMismatches,
		integrityErrorsFunc(reasonChunkUnavailable, query.UnavailableResolves),
		integrityErrorsFunc(reasonLedgerFileMissing, ledger.MissingPackOpens),
		integrityErrorsFunc(reasonEventsFileMissing, event.MissingFileOpens),
		integrityErrorsFunc(reasonTxHashIndexFileMissing, txhash.MissingIndexOpens),
		integrityErrorsFunc(reasonFileCorrupt, stores.CorruptFileReads),
		// Not an integrity error: the stored data is correct. The caller ran
		// longer than the deletion grace period.
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: subsystemStorage, Name: "rocksdb_ops_after_close_total",
			Help: "operations on RocksDB data after the node closed it for deletion, " +
				"because the same ledgers are in the immutable files; " +
				"a count means that a request was still running more than 30 s past the longest request time limit, " +
				"for example because a read was stuck on a slow disk",
		}, func() float64 { return float64(rocksdb.DeferredCloseOps()) }),
	)
	return m
}

// StoreReadTime exports the time that requests spend in storage: one
// observation for each request and each store that the request read. See
// query.StoreTime. A nil StoreReadTime records nothing.
type StoreReadTime struct {
	vec *prometheus.HistogramVec
}

// storeReadBuckets go from 50 µs to 10 s: a request with one point read from
// RocksDB is at the low end, a request that scans many ledgers from the
// immutable files at the high end.
//
//nolint:gochecknoglobals // a constant list
var storeReadBuckets = []float64{
	0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10,
}

// NewStoreReadTime registers storage_read_duration_seconds. A series starts
// at the first request of a method that reads the store.
func NewStoreReadTime(registry *prometheus.Registry, namespace string) *StoreReadTime {
	vec := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: namespace, Subsystem: subsystemStorage, Name: "read_duration_seconds",
		Help: "time that one request spent in a store " +
			"(rocksdb holds the newest ledgers, immutable_files the older ones), by JSON-RPC method and store; " +
			"one observation for each request and each store that the request read, " +
			"so the count of this histogram is the number of requests that read the store; " +
			"the time is the sum of the reads of ledgers, events and transaction hash indexes, " +
			"without the work of the request between the reads, " +
			"but a scan of events with no filter includes the work of the request on each event; " +
			"it includes reads that the store answers from memory, " +
			"and the wait for the open of an immutable file",
		Buckets: storeReadBuckets,
	}, []string{"endpoint", labelStore})
	registry.MustRegister(vec)
	return &StoreReadTime{vec: vec}
}

// Observe records the time of one request of the JSON-RPC method endpoint in
// each store that the request read.
func (s *StoreReadTime) Observe(endpoint string, times query.StoreTimes) {
	if s == nil {
		return
	}
	if times.RocksDB.Read {
		s.vec.WithLabelValues(endpoint, storeRocksDB).Observe(times.RocksDB.Spent.Seconds())
	}
	if times.ImmutableFiles.Read {
		s.vec.WithLabelValues(endpoint, storeImmutableFiles).Observe(times.ImmutableFiles.Spent.Seconds())
	}
}

func (m *PrometheusMetrics) LastCommitted(lastCommitted uint32) {
	m.latestLedger.Set(float64(lastCommitted))
}

func (m *PrometheusMetrics) LastCommittedCloseTime(unixSeconds int64) {
	m.latestLedgerCloseTime.Set(float64(unixSeconds))
}

func (m *PrometheusMetrics) LiveHotChunks(count int) { m.hotChunks.Set(float64(count)) }

// ChunksRemaining exports the count in ledgers.
func (m *PrometheusMetrics) ChunksRemaining(chunks int) {
	m.ledgersRemaining.Set(float64(chunks) * float64(chunk.LedgersPerChunk))
}

func (m *PrometheusMetrics) TxHashIndexesRemaining(indexes int) {
	m.txHashIndexesRemaining.Set(float64(indexes))
}

func (m *PrometheusMetrics) TaskRetry(task string) { m.taskRetries.WithLabelValues(task).Inc() }

func (m *PrometheusMetrics) Rebuild(d time.Duration) { m.txHashIndexLastBuild.Set(d.Seconds()) }

func (m *PrometheusMetrics) FailedDeletions(failures DeletionFailures) {
	m.rocksDBInUseDeletions.Set(float64(failures.RocksDBInUse))
	m.rocksDBErrorDeletions.Set(float64(failures.RocksDBError))
	m.fileErrorDeletions.Set(float64(failures.ImmutableFilesError))
}

func (m *PrometheusMetrics) TxIndexInconsistency() { m.hotTxIndexMismatches.Inc() }

// Freeze is not exported: the lifecycle logs it.
func (*PrometheusMetrics) Freeze(time.Duration) {}

// compile-time interface check.
var _ Metrics = (*PrometheusMetrics)(nil)
