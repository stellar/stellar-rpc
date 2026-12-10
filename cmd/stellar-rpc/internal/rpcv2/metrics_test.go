package rpcv2

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
)

func TestRunDaemon_ExposesProcessMetrics(t *testing.T) {
	l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	adminEndpoint := l.Addr().String()
	require.NoError(t, l.Close())

	configPath, _ := writeTempConfig(t, fmt.Sprintf("[service]\nadmin_endpoint = %q\n", adminEndpoint))

	logger, _ := capturingLogger()
	var served atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- runDaemonWith(ctx, configPath, daemonOptions{
			Backend:    &fakeBackend{tip: chunk.FirstLedgerSeq + 10},
			Core:       &fakeCore{},
			ServeReads: countingServeReads(&served),
			Logger:     logger,
		})
	}()
	require.Eventually(t, func() bool { return served.Load() == 1 }, 10*time.Second, 5*time.Millisecond)

	logger.WithError(errors.New("test-error")).Error("test error 1")
	logger.WithError(errors.New("test-error")).Error("test error 2")

	body := scrapeMetrics(t, "http://"+adminEndpoint+"/metrics")
	assert.Contains(t, body, "stellar_rpc_build_info{")
	assert.Contains(t, body, "stellar_rpc_log_error_total 2")
	// rpcv2 serves no metric under the old namespace.
	assert.NotContains(t, body, "soroban_rpc_")
	assert.Contains(t, body, "go_goroutines ")
	assert.Contains(t, body, "process_start_time_seconds ")
	// The ingest sink registers under the stellar_rpc namespace.
	assert.Contains(t, body, "stellar_rpc_ingest_ledger_duration_seconds_count ")
	assert.Contains(t, body, "stellar_rpc_ingest_chunk_duration_seconds_count 0")
	// So does the control-plane sink, in the ingest and storage groups.
	assert.Contains(t, body, "stellar_rpc_ingest_local_latest_ledger ")
	assert.Contains(t, body, "stellar_rpc_storage_rocksdb_chunks 1")
	// The first measurement of the immutable files runs beside the startup.
	// The wait is on the test goroutine, because scrapeMetrics can fail the test.
	const immutableFiles = `stellar_rpc_storage_immutable_files_bytes{data_type="events",kind="index"} 0`
	for deadline := time.Now().Add(10 * time.Second); !strings.Contains(body, immutableFiles); {
		require.True(t, time.Now().Before(deadline), "no series for the immutable files")
		time.Sleep(5 * time.Millisecond)
		body = scrapeMetrics(t, "http://"+adminEndpoint+"/metrics")
	}
	assert.Contains(t, body, "stellar_rpc_storage_immutable_files_measured_timestamp_seconds ")
	// This node has no chunk to backfill, so no plan sets the remaining work.
	assert.Contains(t, body, "stellar_rpc_ingest_ledgers_remaining 0")
	assert.Contains(t, body, "stellar_rpc_ingest_txhash_indexes_remaining 0")
	assert.Contains(t, body, `stellar_rpc_storage_integrity_errors_total{reason="chunk_unavailable"} `)
	assert.NotContains(t, body, "fullhistory_streaming")

	cancel()
	select {
	case err := <-errCh:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("runDaemonWith did not return after ctx cancel")
	}
}

func scrapeMetrics(t *testing.T, url string) string {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return string(raw)
}

// TestRunDaemon_StopsMeasuringOnStartupError pins that the task which measures
// the immutable files stops when the daemon returns an error after the task
// started, also when nothing cancels the daemon's context.
func TestRunDaemon_StopsMeasuringOnStartupError(t *testing.T) {
	before := goleak.IgnoreCurrent()
	// The admin server cannot listen on a port that is in use, and it starts
	// after the task.
	l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	configPath, _ := writeTempConfig(t, fmt.Sprintf("[service]\nadmin_endpoint = %q\n", l.Addr().String()))

	err = runDaemonWith(context.Background(), configPath, daemonOptions{
		Backend: &fakeBackend{tip: chunk.FirstLedgerSeq + 10},
		Core:    &fakeCore{},
		Logger:  silentLogger(),
	})
	require.ErrorContains(t, err, "admin server listen")
	// The daemon does not wait for the task, so the test gives it time to see
	// the cancel.
	for deadline := time.Now().Add(10 * time.Second); goleak.Find(before) != nil; {
		require.True(t, time.Now().Before(deadline), "%v", goleak.Find(before))
		time.Sleep(5 * time.Millisecond)
	}
}
