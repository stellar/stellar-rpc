package ingest

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/hotchunk"
)

// The data_type label values. They match the per-type subdirectory names on
// disk. The hot tier reports by hotchunk.Phase; PrometheusSink maps its three
// write phases to these labels for the item counter.
const (
	dataTypeLedgers = "ledgers"
	dataTypeTxhash  = "txhash"
	dataTypeEvents  = "events"
)

// DataTypes returns the data_type label values, for a package that exports its
// own metric with this label to test that its values are the same.
func DataTypes() []string { return []string{dataTypeLedgers, dataTypeTxhash, dataTypeEvents} }

// Cold stage labels reported via MetricSink.IngestStage. These sit at the seams
// the rpc-hack bench collectors measured (per-stage term-index / store-write
// samples plus a per-chunk finish), so a CSV sink can reproduce those reports
// from production writers without re-instrumenting. The shared per-ledger
// ExtractLedgerTxParts walk is NOT a stage: it belongs to no single data type,
// so it is its own ledger-scoped signal (MetricSink.ColdExtract), mirroring the
// hot path's type-less extract phase.
const (
	stageTermIndex = "term_index" // per-event term derivation + index add (events cold)
	stageWrite     = "write"      // store write / pack append
	stageFinalize  = "finalize"   // per-chunk commit (pack trailer, index build, .bin write)
)

// MetricSink receives ingest timing and volume signals. Ingesters report their
// own per-call latency / item counts (they know the item count); the
// per-tier services report aggregate per-ledger (hot) and per-chunk (cold)
// wall-clock. A sink lets the same ingesters/services feed Prometheus in prod,
// a CSV recorder in benchmarks, or a test recorder — interchangeably.
//
// Implementations must be safe for concurrent use across ALL methods: the live
// hot ingestion loop reports HotPhase from its own goroutine while the lifecycle
// may freeze several chunks concurrently (each its own WriteColdChunk), so the
// cold methods (ColdIngest, ColdChunkTotal, IngestStage) can likewise be called
// from several goroutines at once.
type MetricSink interface {
	// HotPhase reports ONE phase of one hot ledger ingest: its wall-clock and
	// its item count (the write volume for the three write phases, 0 for
	// extract/commit/apply). The caller emits phases [0, Failed] on error and
	// all phases on success. The fee append is in no phase: see HotLedger.
	HotPhase(phase hotchunk.Phase, d time.Duration, items int)
	// HotLedger reports the whole wall-clock of one hot ledger that Ingest
	// completed: the phases plus the fee append. A ledger that committed but
	// failed its fee append gets none.
	HotLedger(d time.Duration)
	// ColdIngest reports one cold ingester's per-chunk total: the summed Ingest
	// wall-clock plus its Finalize, items the total items written for the chunk.
	// It comes once for each enabled writer, and only for a successful chunk
	// attempt.
	ColdIngest(dataType string, d time.Duration, items int)
	// ColdChunkTotal reports the per-chunk aggregate wall-clock: the whole
	// WriteColdChunk attempt, from just after config validation through open,
	// the drain of the source stream, every ingest and finalize, to the
	// deferred close. Only a successful attempt reports.
	ColdChunkTotal(d time.Duration)
	// ColdExtract reports the ONE shared per-ledger ExtractLedgerTxParts walk the
	// cold chunk runs and both txhash and events read (issue #836) — ledger-scoped,
	// not per data type, mirroring the hot path's type-less extract phase. items
	// is the walk's transaction count (0 on failure). A failed walk aborts the
	// ledger before any writer runs and reports too — the duration then covers
	// the partial walk, mirroring hot's PhaseExtract on a failure. Since the
	// walk left the per-type writers, their ColdIngest totals are
	// post-extraction figures and the per-type stages a partial breakdown of
	// them. Unlike ColdIngest, ColdExtract and IngestStage also come for an
	// attempt that fails later.
	ColdExtract(d time.Duration, items int)
	// IngestStage reports one COLD writer's per-stage wall-clock inside an
	// ingest/finalize call: stage is one of the stage* constants (term_index,
	// write, finalize), items the stage's natural item count (0 where none
	// applies). The whole-call ColdIngest signal cannot be decomposed by a
	// sink after the fact, so the per-stage granularity the bench reports need is
	// exposed as its own signal — a sink that doesn't want it can no-op it.
	IngestStage(dataType, stage string, d time.Duration, items int)
}

// NopSink is a MetricSink that discards everything. It is the default when a
// caller passes a nil sink to a service or ingester.
type NopSink struct{}

func (NopSink) HotPhase(hotchunk.Phase, time.Duration, int)    {}
func (NopSink) HotLedger(time.Duration)                        {}
func (NopSink) ColdIngest(string, time.Duration, int)          {}
func (NopSink) ColdChunkTotal(time.Duration)                   {}
func (NopSink) ColdExtract(time.Duration, int)                 {}
func (NopSink) IngestStage(string, string, time.Duration, int) {}

// orNop returns sink, or NopSink{} when sink is nil, so call sites never
// nil-check before reporting.
func orNop(sink MetricSink) MetricSink {
	if sink == nil {
		return NopSink{}
	}
	return sink
}

// coldMetrics holds one cold writer's totals for one chunk attempt: the time of
// its writes and finalize (accum) and its item count (items). WriteColdChunk
// reports them only when the whole attempt succeeds (see coldChunk.report), so
// a retry does not count a failed attempt's items a second time. A chunk that
// is written again after the caller's fsync barrier or catalog flip fails is
// reported again.
type coldMetrics struct {
	sink     MetricSink
	dataType string
	accum    time.Duration
	items    int
}

func newColdMetrics(sink MetricSink, dataType string) coldMetrics {
	return coldMetrics{sink: orNop(sink), dataType: dataType}
}

// observe adds the time and the item count of one write or finalize call.
func (m *coldMetrics) observe(d time.Duration, items int) {
	m.accum += d
	m.items += items
}

// report sends the writer's totals to the sink as its one ColdIngest signal.
func (m *coldMetrics) report() {
	m.sink.ColdIngest(m.dataType, m.accum, m.items)
}

// metricsSubsystem is the Prometheus subsystem for all ingest metrics, under
// host.StellarPrometheusNamespace. The live (hot) metrics are per ledger and
// have no prefix; the cold chunk write metrics start with chunk_.
const metricsSubsystem = "ingest"

const labelDataType = "data_type"

// Histogram buckets per tier. Hot observations are per-ledger: a ledger takes
// about 10ms on pubnet and most phases 1–5ms, so the Prometheus defaults
// (5ms…10s) get four more buckets where the samples are. Cold
// observations are whole-chunk wall-clocks — download + decompress + three
// stores + Finalize for a 10,000-ledger chunk — realistically tens of seconds
// to tens of minutes, so they get their own range; sharing the default
// buckets would pin every cold sample in the +Inf bucket and peg
// histogram_quantile at the top finite bucket.
//
//nolint:gochecknoglobals // fixed bucket layouts, read-only
var (
	// 1ms … 10s: the defaults plus 1ms, 2.5ms, 7.5ms and 15ms.
	hotBuckets = []float64{.001, .0025, .005, .0075, .01, .015, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}
	// 1s … ~34min, doubling.
	coldBuckets = prometheus.ExponentialBuckets(1, 2, 12)
)

// PrometheusSink is a MetricSink that records into Prometheus collectors. It is
// constructed via NewPrometheusSink. The daemon's buildSinks constructs it on the
// shared registry and wires it into both the cold and hot ingest paths.
type PrometheusSink struct {
	// Hot per-ledger phase durations, one child per hotchunk.Phase, indexed by the
	// phase value into a fixed-size ARRAY (not a map), so an out-of-table phase is a
	// bounds panic at the index rather than a silent nil-map emit.
	hotPhaseDur [hotchunk.NumPhases]prometheus.Observer
	// Hot item counters by data type, indexed by the write phase that carries the
	// volume. The entries for extract, commit and apply are nil: those phases
	// write no items.
	hotItems [hotchunk.NumPhases]prometheus.Counter
	// Whole per-ledger wall-clock (the phases plus the fee append).
	hotLedger prometheus.Observer
	// Pre-resolved per-cold-ingester durations, keyed by data type. Producers draw
	// their data_type from the same constant set the map is built from, so a lookup
	// can never miss — indexed directly, no on-the-fly vector fallback.
	cold map[string]prometheus.Observer
	// Item counters of the cold writers, keyed by data type like cold.
	coldItems map[string]prometheus.Counter
	// Aggregate per-chunk cold wall-clock (one successful WriteColdChunk attempt).
	coldChunkTotal prometheus.Observer
}

// NewPrometheusSink builds a PrometheusSink and MustRegisters its collectors on
// registry under namespace + the ingest subsystem. namespace is
// host.StellarPrometheusNamespace.
func NewPrometheusSink(registry *prometheus.Registry, namespace string) *PrometheusSink {
	hotLedger := prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: namespace, Subsystem: metricsSubsystem,
		Name:    "ledger_duration_seconds",
		Help:    "Duration of fully ingesting one ledger during live ingestion, including the fee update.",
		Buckets: hotBuckets,
	})

	// Phase values are extract, ledgers, txhash, events, commit and apply. When
	// a ledger fails, the phases up to and including the failed one are still
	// recorded.
	hotPhaseDurVec := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: namespace, Subsystem: metricsSubsystem,
		Name:    "phase_duration_seconds",
		Help:    "Duration of a live ingestion phase per ledger, by phase.",
		Buckets: hotBuckets,
	}, []string{"phase"})

	// Counts items committed to the hot chunk. The txhash data type counts hash
	// entries, not transactions: a fee-bump transaction adds two hash entries.
	hotItemsVec := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace, Subsystem: metricsSubsystem,
		Name: "items_written_total",
		Help: "Items successfully stored during live ingestion, by data type.",
	}, []string{labelDataType})

	// Backfill: the ledger writes of the writer and its finalization, without
	// the ledger read and the shared extract step. Freeze: the whole copy or
	// merge of the writer from RocksDB. Failed attempts are not recorded.
	coldDuration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: namespace, Subsystem: metricsSubsystem,
		Name: "immutable_writer_duration_seconds",
		Help: "Time spent writing and finalizing immutable files for 10,000 ledgers, by data type. " +
			"Only successful writes are recorded.",
		Buckets: coldBuckets,
	}, []string{labelDataType})

	// A failed write is not counted. A chunk written again after a failed fsync
	// or catalog update counts again.
	coldItemsVec := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace, Subsystem: metricsSubsystem,
		Name: "immutable_items_written_total",
		Help: "Items written to immutable files, by data type, counted for each successful write, " +
			"including repeated writes of the same data.",
	}, []string{labelDataType})

	// One successful attempt. Backfill (WriteColdChunk): writer open, ledger
	// stream reads, XDR decoding, shared extraction, all writers, finalization
	// and the deferred close. Freeze (FreezeColdChunk): all writers copying or
	// merging from RocksDB; only the ledgers after the last txhash and event
	// seals are decompressed and extracted again. Both exclude the fsync and
	// the catalog update that follow. Failed attempts are not recorded.
	coldChunkTotal := prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: namespace, Subsystem: metricsSubsystem,
		Name: "ledger_range_duration_seconds",
		Help: "Duration of successfully writing a range of 10,000 ledgers to immutable files, " +
			"during backfill or freeze. Backfill reads, decodes and extracts the ledgers; " +
			"freeze copies the data from RocksDB.",
		Buckets: coldBuckets,
	})

	registry.MustRegister(hotLedger, hotPhaseDurVec, hotItemsVec,
		coldDuration, coldItemsVec, coldChunkTotal)

	sink := &PrometheusSink{
		cold:           make(map[string]prometheus.Observer, 3),
		coldItems:      make(map[string]prometheus.Counter, 3),
		coldChunkTotal: coldChunkTotal,
		hotLedger:      hotLedger,
	}
	// Hot phases: one child per phase, indexed by the phase value.
	for p := range hotchunk.NumPhases {
		sink.hotPhaseDur[p] = hotPhaseDurVec.WithLabelValues(p.String())
	}
	sink.hotItems[hotchunk.PhaseLedgers] = hotItemsVec.WithLabelValues(dataTypeLedgers)
	sink.hotItems[hotchunk.PhaseTxhash] = hotItemsVec.WithLabelValues(dataTypeTxhash)
	sink.hotItems[hotchunk.PhaseEvents] = hotItemsVec.WithLabelValues(dataTypeEvents)
	for _, dataType := range []string{dataTypeLedgers, dataTypeTxhash, dataTypeEvents} {
		sink.cold[dataType] = coldDuration.WithLabelValues(dataType)
		sink.coldItems[dataType] = coldItemsVec.WithLabelValues(dataType)
	}
	return sink
}

// HotPhase records the phase duration and the write phases' item volume. It
// counts no errors: a failed hot ledger stops the daemon, so the error is in
// the exit log and no scrape would see a counter.
func (p *PrometheusSink) HotPhase(phase hotchunk.Phase, d time.Duration, items int) {
	p.hotPhaseDur[phase].Observe(d.Seconds())
	if c := p.hotItems[phase]; c != nil && items > 0 {
		c.Add(float64(items))
	}
}

func (p *PrometheusSink) HotLedger(d time.Duration) { p.hotLedger.Observe(d.Seconds()) }

// ColdIngest records the writer's duration and the items it wrote, for a
// successful chunk attempt only (see coldMetrics).
func (p *PrometheusSink) ColdIngest(dataType string, d time.Duration, items int) {
	p.cold[dataType].Observe(d.Seconds())
	if items > 0 {
		p.coldItems[dataType].Add(float64(items))
	}
}

// ColdChunkTotal records one successful chunk attempt.
func (p *PrometheusSink) ColdChunkTotal(d time.Duration) {
	p.coldChunkTotal.Observe(d.Seconds())
}

// ColdExtract and IngestStage export nothing. Each gives one sample per ledger
// in a burst at a chunk write and then none for hours, so a rate or a percentile
// from them is not reliable. The signals stay on the interface for the CSV bench
// sink and tests.
func (p *PrometheusSink) ColdExtract(time.Duration, int) {}

func (p *PrometheusSink) IngestStage(string, string, time.Duration, int) {}
