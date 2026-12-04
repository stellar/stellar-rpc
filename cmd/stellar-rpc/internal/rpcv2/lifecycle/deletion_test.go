package lifecycle

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/backfill"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/observability"
)

// failedDeletionsGauge records every value the failed-deletions gauge was set to.
type failedDeletionsGauge struct {
	observability.NopMetrics

	set []int
}

func (g *failedDeletionsGauge) FailedDeletions(n int) { g.set = append(g.set, n) }

func TestDestroyAll_PublishesFailedDeletions(t *testing.T) {
	metrics := &failedDeletionsGauge{}
	cfg := Config{ExecConfig: backfill.ExecConfig{Logger: silentLogger(), Metrics: metrics}}

	p := &pendingDeletions{}
	p.add("stuck handle", func() error { return errReaderInFlight })
	p.add("fine", func() error { return nil })
	p.add("also stuck", func() error { return errors.New("unlink failed") })
	p.destroyAll(context.Background(), cfg)

	// A later run with nothing to delete must clear the gauge, or one bad run
	// would read as failing forever.
	(&pendingDeletions{}).destroyAll(context.Background(), cfg)

	assert.Equal(t, []int{2, 0}, metrics.set)
}

// A run whose scan or demote failed may lack the deletion that failed last
// run, so with no failure of its own it must not clear the gauge. A failure it
// did see is still published.
func TestDestroyAll_IncompleteRunDoesNotClearGauge(t *testing.T) {
	metrics := &failedDeletionsGauge{}
	cfg := Config{ExecConfig: backfill.ExecConfig{Logger: silentLogger(), Metrics: metrics}}

	(&pendingDeletions{incomplete: true}).destroyAll(context.Background(), cfg)
	assert.Empty(t, metrics.set, "nothing queued and nothing proved")

	p := &pendingDeletions{incomplete: true}
	p.add("stuck handle", func() error { return errReaderInFlight })
	p.destroyAll(context.Background(), cfg)
	assert.Equal(t, []int{1}, metrics.set)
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
	p.add("never runs", func() error { ran = true; return nil })
	p.destroyAll(ctx, cfg)

	assert.False(t, ran, "a canceled grace wait skips the destroys")
	assert.Empty(t, metrics.set)
}
