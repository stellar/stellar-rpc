package rpcv2

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/query"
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
			Backend: &fakeBackend{tip: chunk.FirstLedgerSeq + 10},
			Core:    &fakeCore{},
			ServeReads: func(ctx context.Context, reg *query.Registry, l net.Listener) error {
				// One ledger read, so the scrape shows that the read time
				// histogram gets the reads of the registry that serves.
				view, err := reg.NewReadView()
				if err != nil {
					return err
				}
				_ = view.WithLedger(chunk.FirstLedgerSeq, func([]byte) error { return nil })
				view.Release()
				return countingServeReads(&served)(ctx, reg, l)
			},
			Logger: logger,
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
	// The RocksDB gauges read the databases of the node that serves.
	assert.Contains(t, body, `stellar_rpc_storage_rocksdb_sst_bytes{data_type="ledgers"} `)
	// The read time has a series for each store and data type from the start.
	for _, labels := range []string{
		`data_type="ledgers",store="rocksdb"`, `data_type="ledgers",store="immutable_files"`,
		`data_type="events",store="rocksdb"`, `data_type="events",store="immutable_files"`,
	} {
		assert.Contains(t, body, "stellar_rpc_storage_read_duration_seconds_count{"+labels+"} ")
	}
	assert.Contains(t, body,
		`stellar_rpc_storage_read_duration_seconds_count{data_type="ledgers",store="rocksdb"} 1`)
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
