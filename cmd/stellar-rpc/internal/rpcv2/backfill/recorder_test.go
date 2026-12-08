package backfill

import (
	"sync"
	"time"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/observability"
)

// recordingMetrics is a concurrency-safe Metrics sink for executor tests: records
// one entry per Rebuild and per Freeze; the embedded NopMetrics drops the rest.
type recordingMetrics struct {
	observability.NopMetrics

	mu      sync.Mutex
	rebuild []time.Duration
	freeze  []time.Duration
}

func newRecordingMetrics() *recordingMetrics { return &recordingMetrics{} }

func (r *recordingMetrics) Rebuild(d time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rebuild = append(r.rebuild, d)
}

func (r *recordingMetrics) Freeze(d time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.freeze = append(r.freeze, d)
}
