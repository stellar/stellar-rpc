package lifecycle

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/backfill"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/observability"
)

// failedDeletionsGauge records every value the failed-deletions gauges were set to.
type failedDeletionsGauge struct {
	observability.NopMetrics

	set []observability.DeletionFailures
}

func (g *failedDeletionsGauge) FailedDeletions(f observability.DeletionFailures) {
	g.set = append(g.set, f)
}

func TestDestroyAll_PublishesFailedDeletions(t *testing.T) {
	metrics := &failedDeletionsGauge{}
	cfg := Config{ExecConfig: backfill.ExecConfig{Logger: silentLogger(), Metrics: metrics}}

	p := &pendingDeletions{}
	p.addHot("stuck handle", func() error { return errReaderInFlight })
	p.addHot("fine", func() error { return nil })
	for range 2 {
		p.addHot("stuck dir", func() error { return errors.New("remove failed") })
	}
	for range 3 {
		p.addCold("stuck files", func() error { return errors.New("unlink failed") })
	}
	p.addCold("fine files", func() error { return nil })
	p.destroyAll(context.Background(), cfg)

	// A later run with nothing to delete must clear the gauges, or one bad run
	// would read as failing forever.
	(&pendingDeletions{}).destroyAll(context.Background(), cfg)

	assert.Equal(t, []observability.DeletionFailures{
		{RocksDBInUse: 1, RocksDBError: 2, ImmutableFilesError: 3},
		{},
	}, metrics.set)
}

// Each demote queues its destroy for the store that holds the data: a hot
// chunk is RocksDB data, chunk artifacts and an index are immutable files.
func TestPendingDeletions_StoreOfEachDemote(t *testing.T) {
	cat, _ := testCatalog(t)

	p := &pendingDeletions{}
	require.NoError(t, p.demoteHotChunk(nil, cat, chunk.ID(0)))
	require.NoError(t, p.demoteChunkArtifacts(cat, nil))
	require.NoError(t, p.demoteTxHashIndex(cat, geometry.TxHashIndexCoverage{}))

	hot := make([]bool, len(p.items))
	for i, it := range p.items {
		hot[i] = it.hot
	}
	assert.Equal(t, []bool{true, false, false}, hot)
}

// A shutdown during the grace wait runs no destroy, so it must not publish a
// count: zero would read as "every deletion succeeded".
func TestDestroyAll_ShutdownMidGraceLeavesGauge(t *testing.T) {
	metrics := &failedDeletionsGauge{}
	cfg := Config{
		ExecConfig: backfill.ExecConfig{Logger: silentLogger(), Metrics: metrics},
		Grace:      time.Hour,
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	ran := false
	p := &pendingDeletions{}
	p.addHot("never runs", func() error { ran = true; return nil })
	p.destroyAll(ctx, cfg)

	assert.False(t, ran, "a canceled grace wait skips the destroys")
	assert.Empty(t, metrics.set)
}
