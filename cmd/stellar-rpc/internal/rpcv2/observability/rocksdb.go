package observability

import (
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/hotchunk"
)

// Values of the data_type label, the same as on the ingest metrics:
// TestRocksDBStats_DataTypes compares them.
const (
	dataTypeLedgers = "ledgers"
	dataTypeTxhash  = "txhash"
	dataTypeEvents  = "events"
)

// RocksDBStats exports the state of the node's RocksDB databases. It reads the
// state at each scrape: RocksDB writes and loads data files in the background,
// so no step of the ingestion loop sees each change.
type RocksDBStats struct {
	source atomic.Pointer[func() (hotchunk.Stats, bool)]

	sstBytes *prometheus.Desc
}

// NewRocksDBStats builds a RocksDBStats and MustRegisters it. It exports
// nothing until SetSource gives it a source.
func NewRocksDBStats(registry *prometheus.Registry, namespace string) *RocksDBStats {
	desc := func(name, help string, labels ...string) *prometheus.Desc {
		return prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystemStorage, name), help, labels, nil)
	}
	r := &RocksDBStats{
		sstBytes: desc("rocksdb_sst_bytes",
			"size on disk of the RocksDB data files, by data type, "+
				"summed over the RocksDB databases the node has open for ledger data; "+
				"a database that is closed and waits for its deletion is not included, "+
				"and the catalog database is not; "+
				"a value counts written files only: the newest ledgers and their event counts are in memory "+
				"until RocksDB writes a file, and transaction hashes and event contents "+
				"go to their files in groups of ledgers "+
				"(no value until startup backfill ends and the node starts to serve, "+
				"and none after ingestion stops, at shutdown or on an ingestion error)",
			"data_type"),
	}
	registry.MustRegister(r)
	return r
}

// SetSource sets the function that reads the state, which is
// query.Registry.RocksDBStats in the daemon. The source returns false when it
// has no reading.
func (r *RocksDBStats) SetSource(source func() (hotchunk.Stats, bool)) {
	r.source.Store(&source)
}

func (r *RocksDBStats) Describe(ch chan<- *prometheus.Desc) {
	ch <- r.sstBytes
}

func (r *RocksDBStats) Collect(ch chan<- prometheus.Metric) {
	source := r.source.Load()
	if source == nil {
		return
	}
	stats, ok := (*source)()
	if !ok {
		return
	}
	gauge := func(desc *prometheus.Desc, value uint64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, float64(value), labels...)
	}
	gauge(r.sstBytes, stats.LedgersSSTBytes, dataTypeLedgers)
	gauge(r.sstBytes, stats.TxhashSSTBytes, dataTypeTxhash)
	gauge(r.sstBytes, stats.EventsSSTBytes, dataTypeEvents)
}
