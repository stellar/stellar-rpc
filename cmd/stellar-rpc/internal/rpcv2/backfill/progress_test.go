package backfill

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	supportlog "github.com/stellar/go-stellar-sdk/support/log"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/catalog"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/observability"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/rpcv2test"
)

// gaugeMetrics records the remaining-work gauges in the order they were set, so
// a test can see a value go the wrong way.
type gaugeMetrics struct {
	observability.NopMetrics

	mu      sync.Mutex
	chunks  []int
	indexes []int
	retries map[string]int
}

func (g *gaugeMetrics) ChunksRemaining(n int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.chunks = append(g.chunks, n)
}

func (g *gaugeMetrics) TxHashIndexesRemaining(n int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.indexes = append(g.indexes, n)
}

func (g *gaugeMetrics) TaskRetry(task string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.retries == nil {
		g.retries = map[string]int{}
	}
	g.retries[task]++
}

func (g *gaugeMetrics) retryCounts() map[string]int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return maps.Clone(g.retries)
}

// snapshot copies the records, so an assertion never reads a slice a worker
// may still be appending to.
func (g *gaugeMetrics) snapshot() ([]int, []int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.chunks), slices.Clone(g.indexes)
}

func newTestProgress(t *testing.T, m observability.Metrics, chunks, indexes int) *progress {
	t.Helper()
	plan := Plan{ChunkBuilds: make([]ChunkBuild, chunks), IndexBuilds: make([]IndexBuild, indexes)}
	cat, _ := testCatalog(t)
	cfg := ExecConfig{Logger: rpcv2test.SilentLogger(), Metrics: m, Catalog: cat}
	return newProgress(cfg, plan, time.Now())
}

// chunkEnded must pair with chunkStarted whether the build succeeded or not,
// or in_flight stays inflated for the rest of the pass.
func TestProgress_InFlightPairsOnEveryExit(t *testing.T) {
	p := newTestProgress(t, &gaugeMetrics{}, 2, 0)
	p.chunkStarted()
	p.chunkStarted()
	require.Equal(t, 2, p.inFlight)
	p.chunkEnded() // the failed build
	p.chunkEnded() // the successful one
	assert.Zero(t, p.inFlight)
}

// Every plan publishes its work, an empty one as zero: a plan that failed part
// way must not leave its count behind once a later plan has nothing to do.
func TestProgress_EveryPlanPublishesItsWork(t *testing.T) {
	m := &gaugeMetrics{}
	newTestProgress(t, m, 3, 2)
	newTestProgress(t, m, 0, 0)
	chunks, indexes := m.snapshot()
	assert.Equal(t, []int{3, 0}, chunks)
	assert.Equal(t, []int{2, 0}, indexes)
}

// The gauge is Set under the lock that produced the count, so concurrent
// finishes cannot leave the plan one short.
func TestProgress_ChunksRemainingOnlyGoesDown(t *testing.T) {
	const n = 200
	m := &gaugeMetrics{}
	p := newTestProgress(t, m, n, 0)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { p.chunkFrozen(ChunkBuild{Chunk: chunk.ID(i)}) })
	}
	wg.Wait()
	chunks, _ := m.snapshot()
	// The construction publishes n; the n freezes then publish n-1..0 in order.
	require.Len(t, chunks, n+1)
	for i, got := range chunks {
		require.Equal(t, n-i, got, "the gauge must be set in the order the count was taken")
	}
}

// Only a build that produced an index is work done: a failed or canceled one
// leaves the gauge where it was.
func TestProgress_TxHashIndexesRemainingCountsSuccessOnly(t *testing.T) {
	m := &gaugeMetrics{}
	p := newTestProgress(t, m, 0, 2)
	p.indexBuilt(IndexBuild{}, time.Second, errors.New("build failed"))
	p.indexBuilt(IndexBuild{}, time.Second, context.Canceled)
	p.indexBuilt(IndexBuild{}, time.Second, nil)
	p.indexBuilt(IndexBuild{}, time.Second, nil)
	_, indexes := m.snapshot()
	assert.Equal(t, []int{2, 1, 0}, indexes)
}

// The retry notification is what makes a quietly-retried task visible.
func TestNotifyRetry_WarnsPerRetriedAttempt(t *testing.T) {
	logger := supportlog.New()
	entries := logger.StartTest(logrus.WarnLevel)
	cfg := ExecConfig{Logger: logger, MaxRetries: 2, retryBackoff: time.Nanosecond}
	err := withRetries(context.Background(), cfg, cfg.notifyRetry(observability.TaskChunk, "00000007"), func() error {
		return errors.New("always fails")
	})
	require.Error(t, err)
	// backoff notifies before each wait, so one fewer than the attempts.
	warned := 0
	for _, e := range entries() {
		if e.Message == "backfill task attempt failed; retrying" {
			warned++
		}
	}
	assert.Equal(t, 2, warned, "every retried attempt is warned about")
}

// The retry notification is what makes a quietly-retried task visible, under
// the label of the task that failed.
func TestNotifyRetry_CountsByTask(t *testing.T) {
	m := &gaugeMetrics{}
	cfg := ExecConfig{Logger: rpcv2test.SilentLogger(), Metrics: m, MaxRetries: 2, retryBackoff: time.Nanosecond}
	notify := cfg.notifyRetry(observability.TaskTxHashIndex, "00000007")
	err := withRetries(context.Background(), cfg, notify, func() error {
		return errors.New("always fails")
	})
	require.Error(t, err)
	// backoff notifies before each wait, so one fewer than the attempts: the
	// last failed attempt is not counted.
	assert.Equal(t, map[string]int{observability.TaskTxHashIndex: 2}, m.retryCounts())
}

// Each retry site reports under its own operation label.
func TestExecutePlan_RetryLabelsFollowTheTask(t *testing.T) {
	cat, _ := smallTxHashIndexCatalog(t, 4)
	m := &gaugeMetrics{}
	failOnce := func(calls *atomic.Int32) error {
		if calls.Add(1) == 1 {
			return errors.New("first attempt fails")
		}
		return nil
	}
	var chunkCalls, indexCalls atomic.Int32
	cfg := ExecConfig{
		Catalog: cat, Logger: rpcv2test.SilentLogger(), Workers: 2, Metrics: m,
		MaxRetries: 1, retryBackoff: time.Nanosecond,
		runChunk: func(context.Context, ChunkBuild) error { return failOnce(&chunkCalls) },
		runIndex: func(context.Context, IndexBuild) error { return failOnce(&indexCalls) },
	}
	plan := Plan{
		ChunkBuilds: []ChunkBuild{{Chunk: 0, Artifacts: catalog.AllArtifacts()}},
		IndexBuilds: []IndexBuild{{Index: 0, Lo: 0, Hi: 0}},
	}
	require.NoError(t, executePlan(context.Background(), plan, cfg))

	assert.Equal(t, map[string]int{
		observability.TaskChunk: 1, observability.TaskTxHashIndex: 1,
	}, m.retryCounts())
}
