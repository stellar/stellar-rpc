package observability

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/ingest"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/hotchunk"
)

// TestRocksDBStats pins the exported series and that each value comes from its
// own field of the reading. It also pins the two cases with no series: no
// source, and a source with no reading. A 0 there would read as a real value.
func TestRocksDBStats(t *testing.T) {
	reg := prometheus.NewRegistry()
	r := NewRocksDBStats(reg, "test_ns")
	assert.Empty(t, gather(t, reg), "no source, no series")

	stats, ok := hotchunk.Stats{
		LedgersSSTBytes: 1, TxhashSSTBytes: 2, EventsSSTBytes: 3,
	}, false
	r.SetSource(func() (hotchunk.Stats, bool) { return stats, ok })
	assert.Empty(t, gather(t, reg), "no reading, no series")

	ok = true
	assert.Equal(t, map[string]float64{
		"test_ns_storage_rocksdb_sst_bytes{ledgers}": 1,
		"test_ns_storage_rocksdb_sst_bytes{txhash}":  2,
		"test_ns_storage_rocksdb_sst_bytes{events}":  3,
	}, gather(t, reg), "exactly these series, with these values")
}

// TestRocksDBStats_DataTypes pins that the data_type values are the ones on the
// ingest metrics, so a dashboard can join the two on that label.
func TestRocksDBStats_DataTypes(t *testing.T) {
	assert.ElementsMatch(t, ingest.DataTypes(), []string{dataTypeLedgers, dataTypeTxhash, dataTypeEvents})
}
