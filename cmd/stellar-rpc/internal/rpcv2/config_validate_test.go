package rpcv2

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/go-stellar-sdk/network"
	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/limits"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/catalog"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/config"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
)

// wantNanosecondHint is the fragment every sub-millisecond-duration rejection
// carries, telling the operator to write the string form instead.
const wantNanosecondHint = "nanoseconds"

// validCfg builds a valid Config; callers mutate one field to drive a rejection.
// Defaults are applied, matching production (validateConfig's contract is a
// post-WithDefaults config — every [service] pointer non-nil).
func validCfg(workers, maxRetries int, earliest string) config.Config {
	return config.Config{
		Storage:     config.StorageConfig{DataPath: "/data"},
		History:     config.HistoryConfig{EarliestLedger: config.EarliestLedger(earliest)},
		Backfill:    config.BackfillConfig{WorkerCount: &workers, RetryLimit: &maxRetries},
		CaptiveCore: config.CaptiveCoreConfig{ConfigPath: "/cc"},
	}.WithDefaults()
}

// readyTip returns a tip backend that always reports the given ledger.
func readyTip(ledger uint32) *fakeTipBackend {
	return &fakeTipBackend{tips: []uint32{ledger}}
}

// downTip returns a tip backend that never becomes usable. Sub-genesis reads as
// a permanent "not ready", so validateConfig (which applies the production retry
// policy) fails fast instead of sleeping through the backoff.
func downTip() *fakeTipBackend {
	return &fakeTipBackend{tips: []uint32{0}}
}

// callValidate runs validateConfig, returning the earliest_ledger it pinned.
func callValidate(t *testing.T, cfg config.Config, cat *catalog.Catalog, tip *fakeTipBackend) (uint32, error) {
	t.Helper()
	return validateConfig(context.Background(), cfg, cat, tip.Tip)
}

// requireEarliestPin asserts the earliest_ledger pin reads back as wantEarliest;
// also the anchor for restart-mutates-nothing assertions.
func requireEarliestPin(t *testing.T, cat *catalog.Catalog, wantEarliest uint32) {
	t.Helper()
	el, ok, err := cat.EarliestLedger()
	require.NoError(t, err, "readback of earliest_ledger pin")
	require.True(t, ok, "earliest_ledger pin must be present after validateConfig")
	require.Equal(t, wantEarliest, el, "earliest_ledger pin readback")
}

// ---------------------------------------------------------------------------
// Accept the documented-valid forms.
// ---------------------------------------------------------------------------

func TestValidateConfig_AcceptsGenesisFirstStart(t *testing.T) {
	cat, _ := testCatalog(t)
	// Genesis needs no tip: a down backend is fine.
	earliest, err := callValidate(t, validCfg(4, 3, "genesis"), cat, downTip())
	require.NoError(t, err)
	assert.Equal(t, uint32(chunk.FirstLedgerSeq), earliest)

	// Pin committed.
	el, ok, err := cat.EarliestLedger()
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, uint32(chunk.FirstLedgerSeq), el)
}

func TestValidateConfig_AcceptsNowFirstStart(t *testing.T) {
	cat, _ := testCatalog(t)
	// chunk 5 first ledger is 50002; a tip mid-chunk-5 resolves "now" to 50002.
	tipLedger := chunk.ID(5).FirstLedger() + 1234
	earliest, err := callValidate(t, validCfg(4, 3, "now"), cat, readyTip(tipLedger))
	require.NoError(t, err)
	assert.Equal(t, chunk.ID(5).FirstLedger(), earliest)

	el, _, _ := cat.EarliestLedger()
	assert.Equal(t, chunk.ID(5).FirstLedger(), el)
}

func TestValidateConfig_AcceptsNumericFirstStart(t *testing.T) {
	cat, _ := testCatalog(t)
	floor := chunk.ID(3).FirstLedger() // 30002, chunk-aligned
	tipLedger := chunk.ID(10).FirstLedger()
	earliest, err := callValidate(t, validCfg(4, 3, itoa(floor)), cat, readyTip(tipLedger))
	require.NoError(t, err)
	assert.Equal(t, floor, earliest)
}

func TestValidateConfig_AcceptsMinWorkersAndZeroRetries(t *testing.T) {
	cat, _ := testCatalog(t)
	cfg := validCfg(1, 0, "genesis")
	cfg.Backfill.TxhashIndexWorkerCount = new(1)
	_, err := callValidate(t, cfg, cat, downTip())
	require.NoError(t, err)
}

func TestValidateConfig_AcceptsTheMinimumSimulationMemoryLimit(t *testing.T) {
	cat, _ := testCatalog(t)
	cfg := validCfg(4, 3, "genesis")
	minimum := config.ByteSize(limits.MinSimulationMemoryLimit)
	cfg.Service.Methods.SimulateTransaction.MemoryLimit = &minimum
	_, err := callValidate(t, cfg, cat, downTip())
	require.NoError(t, err)
}

// ---------------------------------------------------------------------------
// Reject the malformed forms (stateless).
// ---------------------------------------------------------------------------

func TestValidateConfig_RejectsMalformed(t *testing.T) {
	indexWorkers := func(n int) config.Config {
		cfg := validCfg(4, 3, "genesis")
		cfg.Backfill.TxhashIndexWorkerCount = &n
		return cfg
	}
	tests := []struct {
		name string
		cfg  config.Config
		want string
	}{
		{"zero workers", validCfg(0, 3, "genesis"), "worker_count"},
		{"negative workers", validCfg(-1, 3, "genesis"), "worker_count"},
		{"zero txhash_index_worker_count", indexWorkers(0), "txhash_index_worker_count"},
		{"negative txhash_index_worker_count", indexWorkers(-1), "txhash_index_worker_count"},
		{"negative retry_limit", validCfg(4, -1, "genesis"), "retry_limit"},
		{"bogus earliest string", validCfg(4, 3, "yesterday"), "earliest_ledger"},
		{"sub-genesis numeric floor", validCfg(4, 3, "1"), "earliest_ledger"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cat, _ := testCatalog(t)
			_, err := callValidate(t, tc.cfg, cat, readyTip(chunk.ID(10).FirstLedger()))
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)

			// A rejected config pins nothing.
			_, ok, _ := cat.EarliestLedger()
			assert.False(t, ok, "no earliest pin on a rejected config")
		})
	}
}

//nolint:funlen // one declarative case table; length is its inventory
func TestValidateConfig_RejectsMalformedService(t *testing.T) {
	uintPtr := func(v uint) *uint { return &v }
	uint32Ptr := func(v uint32) *uint32 { return &v }
	durPtr := func(v time.Duration) *time.Duration { return &v }

	tests := []struct {
		name   string
		mutate func(*config.Config)
		want   string
	}{
		{
			"zero request_backlog_global_queue_limit",
			func(c *config.Config) { c.Service.RequestBacklogGlobalQueueLimit = uintPtr(0) },
			"request_backlog_global_queue_limit",
		},
		{
			"zero max_request_batch_size",
			func(c *config.Config) { c.Service.MaxRequestBatchSize = uintPtr(0) },
			"max_request_batch_size",
		},
		{
			"zero max_json_conversion_bytes",
			func(c *config.Config) { c.Service.MaxJSONConversionBytes = new(config.ByteSize(0)) },
			"max_json_conversion_bytes",
		},
		{
			"max_total_response_bytes under max_json_conversion_bytes",
			func(c *config.Config) {
				c.Service.MaxTotalResponseBytes = new(*c.Service.MaxJSONConversionBytes - 1)
			},
			"max_total_response_bytes",
		},
		{
			"zero per-method queue_limit",
			func(c *config.Config) { c.Service.Methods.GetLedgers.QueueLimit = uintPtr(0) },
			"[service.methods.getLedgers].queue_limit",
		},
		{
			"zero wide-tier queue_limit",
			func(c *config.Config) { c.Service.Methods.QueueLimit = uintPtr(0) },
			"queue_limit",
		},
		{
			// The nanosecond trap: a bare TOML integer 10 decodes as 10ns.
			"sub-millisecond duration",
			func(c *config.Config) { c.Service.Methods.GetEvents.MaxExecutionDuration = durPtr(10) },
			wantNanosecondHint,
		},
		{
			"zero global execution duration",
			func(c *config.Config) { c.Service.MaxRequestExecutionDuration = durPtr(0) },
			"max_request_execution_duration",
		},
		{
			"default items above max",
			func(c *config.Config) {
				c.Service.Methods.GetLedgers.MaxLimit = uintPtr(10)
				c.Service.Methods.GetLedgers.DefaultLimit = uintPtr(11)
			},
			"default_limit",
		},
		{
			"zero default items",
			func(c *config.Config) { c.Service.Methods.GetEvents.DefaultLimit = uintPtr(0) },
			"default_limit",
		},
		{
			"zero term_budget",
			func(c *config.Config) { c.Service.Methods.QueryEvents.TermBudget = uintPtr(0) },
			"[service.methods.queryEvents].term_budget",
		},
		{
			"fee window above the cap",
			func(c *config.Config) { c.Service.Methods.GetFeeStats.ClassicRetentionWindow = uint32Ptr(1001) },
			"classic_retention_window",
		},
		{
			"zero fee window",
			func(c *config.Config) { c.Service.Methods.GetFeeStats.SorobanRetentionWindow = uint32Ptr(0) },
			"soroban_retention_window",
		},
		{
			"zero sendTransaction queue_limit",
			func(c *config.Config) { c.Service.Methods.SendTransaction.QueueLimit = uintPtr(0) },
			"[service.methods.sendTransaction].queue_limit",
		},
		{
			"sub-millisecond simulateTransaction duration",
			func(c *config.Config) { c.Service.Methods.SimulateTransaction.MaxExecutionDuration = durPtr(15) },
			wantNanosecondHint,
		},
		{
			"zero getLedgerEntries queue_limit",
			func(c *config.Config) { c.Service.Methods.GetLedgerEntries.QueueLimit = uintPtr(0) },
			"[service.methods.getLedgerEntries].queue_limit",
		},
		{
			"zero queryEvents queue_limit",
			func(c *config.Config) { c.Service.Methods.QueryEvents.QueueLimit = uintPtr(0) },
			"[service.methods.queryEvents].queue_limit",
		},
		{
			"zero queryEvents max_limit",
			func(c *config.Config) { c.Service.Methods.QueryEvents.MaxLimit = uintPtr(0) },
			"[service.methods.queryEvents].max_limit",
		},
		{
			// The spec fixes the largest limit a client may ask for, so an
			// operator can only lower this cap.
			"queryEvents max_limit above the spec's cap",
			func(c *config.Config) {
				c.Service.Methods.QueryEvents.MaxLimit = uintPtr(protocol.QueryEventsMaxLimit + 1)
			},
			"cannot exceed 1000",
		},
		{
			"zero preflight worker_count",
			func(c *config.Config) { c.Service.Methods.SimulateTransaction.WorkerCount = uintPtr(0) },
			"[service.methods.simulateTransaction].worker_count",
		},
		{
			"zero preflight worker_queue_size",
			func(c *config.Config) { c.Service.Methods.SimulateTransaction.WorkerQueueSize = uintPtr(0) },
			"[service.methods.simulateTransaction].worker_queue_size",
		},
		{
			"memory_limit below the minimum",
			func(c *config.Config) {
				c.Service.Methods.SimulateTransaction.MemoryLimit = new(config.ByteSize(limits.MinSimulationMemoryLimit - 1))
			},
			"[service.methods.simulateTransaction].memory_limit must be 0 or at least 16000000 bytes",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cat, _ := testCatalog(t)
			cfg := validCfg(4, 3, "genesis")
			tc.mutate(&cfg)
			_, err := callValidate(t, cfg, cat, downTip())
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

func TestValidateConfig_RejectsMalformedCoreHTTP(t *testing.T) {
	uintPtr := func(v uint) *uint { return &v }
	durPtr := func(v time.Duration) *time.Duration { return &v }

	tests := []struct {
		name   string
		mutate func(*config.Config)
		want   string
	}{
		{
			// v1 read 0 as "don't run core's HTTP server".
			"zero http_port",
			func(c *config.Config) { c.CaptiveCore.HTTPPort = uintPtr(0) },
			"[captive_core]." + keyCoreHTTPPort,
		},
		{
			// The captive-core toml carries these as uint16.
			"http_query_port above 65535",
			func(c *config.Config) { c.CaptiveCore.HTTPQueryPort = uintPtr(70000) },
			"[captive_core]." + keyCoreHTTPQueryPort,
		},
		{
			"thread pool above 65535",
			func(c *config.Config) { c.CaptiveCore.HTTPQueryThreadPoolSize = uintPtr(65536) },
			keyCoreQueryThreadPoolSize,
		},
		{
			"zero snapshot ledgers",
			func(c *config.Config) { c.CaptiveCore.HTTPQuerySnapshotLedgers = uintPtr(0) },
			keyCoreQuerySnapshotLedgers,
		},
		{
			"both servers on one port",
			func(c *config.Config) {
				c.CaptiveCore.HTTPPort = uintPtr(11626)
				c.CaptiveCore.HTTPQueryPort = uintPtr(11626)
			},
			"cannot bind one port twice",
		},
		{
			// The nanosecond trap once more: [captive_core].timeout = 2 is 2ns.
			"sub-millisecond [captive_core].timeout",
			func(c *config.Config) { c.CaptiveCore.Timeout = durPtr(2) },
			wantNanosecondHint,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cat, _ := testCatalog(t)
			cfg := validCfg(4, 3, "genesis")
			tc.mutate(&cfg)
			_, err := callValidate(t, cfg, cat, downTip())
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

// A bad [captive_core].url otherwise fails per request, not at startup.
func TestValidateConfig_RejectsMisroutableCoreURLs(t *testing.T) {
	tests := []struct {
		name string
		url  string
		want string
	}{
		{
			"without a scheme",
			"core.internal:11626",
			"must start with http:// or https://",
		},
		{
			"no host",
			"http://",
			"names no host",
		},
		{
			"not a URL at all",
			"http://[::1",
			"[captive_core].url",
		},
		{
			"this host but not http_port",
			"http://localhost:21626",
			"points at this host but not at " + keyCoreHTTPPort,
		},
		{
			"a loopback address but not http_port",
			"http://127.0.0.1:8080",
			"points at this host but not at " + keyCoreHTTPPort,
		},
		{
			"this host with no port",
			"http://localhost",
			"points at this host but not at " + keyCoreHTTPPort,
		},
		{
			"this host in uppercase but not http_port",
			"http://LOCALHOST:21626",
			"points at this host but not at " + keyCoreHTTPPort,
		},
		{
			"this host with a trailing dot but not http_port",
			"http://localhost.:21626",
			"points at this host but not at " + keyCoreHTTPPort,
		},
		{
			// The local captive core serves plain HTTP, so https can never work.
			"https to this host",
			"https://localhost:11626",
			"TLS handshake",
		},
		{
			"a port past 65535",
			"http://core.internal:70000",
			"ports run 1 to",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cat, _ := testCatalog(t)
			cfg := validCfg(4, 3, "genesis")
			cfg.CaptiveCore.URL = tc.url
			_, err := callValidate(t, cfg, cat, downTip())
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

func TestValidateConfig_AcceptsCoreURLsThatCannotMisroute(t *testing.T) {
	corePort := strconv.FormatUint(uint64(config.DefaultCoreHTTPPort), 10)
	urls := []string{
		"http://core.internal:8080",
		"https://core.internal",
		"http://localhost:" + corePort,
		"http://LOCALHOST:" + corePort,
		"http://localhost.:" + corePort,
		"http://127.0.0.1:" + corePort,
		"http://[::1]:" + corePort,
	}
	for _, u := range urls {
		t.Run(u, func(t *testing.T) {
			cat, _ := testCatalog(t)
			cfg := validCfg(4, 3, "genesis")
			cfg.CaptiveCore.URL = u
			_, err := callValidate(t, cfg, cat, downTip())
			require.NoError(t, err)
		})
	}
}

// ---------------------------------------------------------------------------
// First start pins earliest_ledger.
// ---------------------------------------------------------------------------

func TestValidateConfig_FirstStartPinsEarliest(t *testing.T) {
	cat, _ := testCatalog(t)
	// Before: not pinned.
	_, ok, _ := cat.EarliestLedger()
	require.False(t, ok)

	_, err := callValidate(t, validCfg(4, 3, "genesis"), cat, downTip())
	require.NoError(t, err)

	// After: present.
	el, ok, _ := cat.EarliestLedger()
	require.True(t, ok)
	assert.Equal(t, uint32(chunk.FirstLedgerSeq), el)
}

// A first start beside an earlier start's data is what an unmounted catalog
// volume looks like, so it refuses. Files that aren't RPC's don't count.
func TestValidateConfig_FirstStartRefusesEarlierData(t *testing.T) {
	for name, path := range map[string]func(geometry.Layout) string{
		"ledger pack":  func(layout geometry.Layout) string { return layout.LedgerPackPath(5) },
		"hot DB":       func(layout geometry.Layout) string { return layout.HotChunkDirs(5).DB },
		"hot DB's WAL": func(layout geometry.Layout) string { return layout.HotChunkDirs(5).WAL },
	} {
		t.Run(name, func(t *testing.T) {
			cat, _ := testCatalog(t)
			existing := path(cat.Layout())
			require.NoError(t, os.MkdirAll(filepath.Dir(existing), 0o755))
			require.NoError(t, os.WriteFile(existing, nil, 0o600))
			_, err := callValidate(t, validCfg(4, 3, "genesis"), cat, downTip())
			require.ErrorContains(t, err, "mount the catalog's volume")
			_, pinned, err := cat.EarliestLedger()
			require.NoError(t, err)
			require.False(t, pinned)
		})
	}
	t.Run("other files", func(t *testing.T) {
		cat, _ := testCatalog(t)
		roots := cat.Layout().Roots()
		for _, root := range []string{roots.Ledgers, roots.Hot, roots.HotWAL} {
			require.NoError(t, os.MkdirAll(filepath.Join(root, "lost+found"), 0o755))
		}
		_, err := callValidate(t, validCfg(4, 3, "genesis"), cat, downTip())
		require.NoError(t, err)
	})
}

// ---------------------------------------------------------------------------
// First start with "now" / numeric requires a reachable, ready tip.
// ---------------------------------------------------------------------------

func TestValidateConfig_NowFirstStartNeedsTip(t *testing.T) {
	cat, _ := testCatalog(t)
	_, err := callValidate(t, validCfg(4, 3, "now"), cat, downTip())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "now")
	_, ok, _ := cat.EarliestLedger()
	assert.False(t, ok, "nothing pinned when the tip is unavailable")
}

func TestValidateConfig_NumericFirstStartNeedsTip(t *testing.T) {
	cat, _ := testCatalog(t)
	floor := chunk.ID(3).FirstLedger()
	_, err := callValidate(t, validCfg(4, 3, itoa(floor)), cat, downTip())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "network tip")
}

func TestValidateConfig_NumericFloorPastTipRejected(t *testing.T) {
	cat, _ := testCatalog(t)
	floor := chunk.ID(100).FirstLedger()       // way ahead
	tipLedger := chunk.ID(5).FirstLedger() + 1 // tip far below the floor
	_, err := callValidate(t, validCfg(4, 3, itoa(floor)), cat, readyTip(tipLedger))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "past the current network tip")
	_, ok, _ := cat.EarliestLedger()
	assert.False(t, ok, "a future floor is never pinned")
}

func TestValidateConfig_SubGenesisTipRejectedAsNotReady(t *testing.T) {
	cat, _ := testCatalog(t)
	_, err := callValidate(t, validCfg(4, 3, "now"), cat, readyTip(chunk.FirstLedgerSeq-1))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "now")
}

// ---------------------------------------------------------------------------
// Restart immutability (earliest_ledger).
// ---------------------------------------------------------------------------

func TestValidateConfig_RestartAcceptsUnchanged(t *testing.T) {
	cat, _ := testCatalog(t)
	// First start pins earliest=genesis.
	_, err := callValidate(t, validCfg(4, 3, "genesis"), cat, downTip())
	require.NoError(t, err)
	requireEarliestPin(t, cat, uint32(chunk.FirstLedgerSeq))

	// Restart with the identical earliest: no error.
	earliest, err := callValidate(t, validCfg(8, 1, "genesis"), cat, downTip())
	require.NoError(t, err)
	assert.Equal(t, uint32(chunk.FirstLedgerSeq), earliest)

	// A successful restart mutates nothing.
	requireEarliestPin(t, cat, uint32(chunk.FirstLedgerSeq))
}

func TestValidateConfig_RestartAbortsOnChangedEarliest(t *testing.T) {
	cat, _ := testCatalog(t)
	// First start pins a numeric floor.
	floor := chunk.ID(3).FirstLedger()
	_, err := callValidate(t, validCfg(4, 3, itoa(floor)), cat, readyTip(chunk.ID(50).FirstLedger()))
	require.NoError(t, err)
	requireEarliestPin(t, cat, floor)

	// Restart with a different numeric floor aborts.
	other := chunk.ID(7).FirstLedger()
	_, err = callValidate(t, validCfg(4, 3, itoa(other)), cat, readyTip(chunk.ID(50).FirstLedger()))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "earliest_ledger changed")

	// The aborted restart left the original pin untouched.
	requireEarliestPin(t, cat, floor)
}

func TestValidateConfig_RestartGenesisVsNumericAborts(t *testing.T) {
	cat, _ := testCatalog(t)
	// First start: genesis (earliest pinned = 2).
	_, err := callValidate(t, validCfg(4, 3, "genesis"), cat, downTip())
	require.NoError(t, err)
	requireEarliestPin(t, cat, uint32(chunk.FirstLedgerSeq))

	// Restart edited to a numeric floor != genesis: abort.
	_, err = callValidate(t, validCfg(4, 3, itoa(chunk.ID(3).FirstLedger())), cat,
		readyTip(chunk.ID(50).FirstLedger()))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "earliest_ledger changed")

	// The aborted restart left the genesis pin untouched.
	requireEarliestPin(t, cat, uint32(chunk.FirstLedgerSeq))
}

// "now" on restart is a deliberate no-op: it keeps the pinned floor and never
// aborts, even when a backend would resolve it differently.
func TestValidateConfig_RestartNowIsNoOp(t *testing.T) {
	cat, _ := testCatalog(t)
	// First start: "now" resolves against a tip in chunk 5 -> pin 50002.
	_, err := callValidate(t, validCfg(4, 3, "now"), cat, readyTip(chunk.ID(5).FirstLedger()+10))
	require.NoError(t, err)
	requireEarliestPin(t, cat, chunk.ID(5).FirstLedger())

	// Restart with "now" and a down backend: original pin kept, no re-resolve.
	earliest, err := callValidate(t, validCfg(4, 3, "now"), cat, downTip())
	require.NoError(t, err)
	assert.Equal(t, chunk.ID(5).FirstLedger(), earliest, "restart with now keeps the original pin")

	// A "now" restart mutates nothing.
	requireEarliestPin(t, cat, chunk.ID(5).FirstLedger())
}

// itoa is the test-local uint32 -> decimal-string helper.
func itoa(n uint32) string { return strconv.FormatUint(uint64(n), 10) }

// v1 getEvents has no spec-fixed limit, so raising its cap is
// the operator's business. Only the v2 cap is bounded.
func TestValidateConfig_AllowsGetEventsV1CapAboveTheV2Ceiling(t *testing.T) {
	cat, _ := testCatalog(t)
	cfg := validCfg(4, 3, "genesis")
	above := uint(protocol.QueryEventsMaxLimit + 1)
	cfg.Service.Methods.GetEvents.MaxLimit = &above

	_, err := callValidate(t, cfg, cat, readyTip(chunk.ID(10).FirstLedger()))
	require.NoError(t, err)
}

func TestValidateConfig_UnalignedEarliestRoundsDownAndSurvivesRestart(t *testing.T) {
	cat, _ := testCatalog(t)
	asked := chunk.ID(3).FirstLedger() + 4321 // inside chunk 3
	tip := readyTip(chunk.ID(50).FirstLedger())

	earliest, err := callValidate(t, validCfg(4, 3, itoa(asked)), cat, tip)
	require.NoError(t, err)
	assert.Equal(t, chunk.ID(3).FirstLedger(), earliest, "rounded down to its chunk start")
	requireEarliestPin(t, cat, chunk.ID(3).FirstLedger())

	// Restarting with the same unaligned number is not a change.
	_, err = callValidate(t, validCfg(4, 3, itoa(asked)), cat, tip)
	require.NoError(t, err)

	// A number in another chunk is.
	_, err = callValidate(t, validCfg(4, 3, itoa(chunk.ID(4).FirstLedger()+1)), cat, tip)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "earliest_ledger changed")
}

func TestValidateConfig_RejectsOversizedRetentionWindow(t *testing.T) {
	cat, _ := testCatalog(t)
	cfg := validCfg(4, 3, "genesis")
	w := config.MaxRetentionWindow + 1
	cfg.History.RetentionWindow = &w
	_, err := callValidate(t, cfg, cat, downTip())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "retention_window")

	w = config.MaxRetentionWindow
	_, err = callValidate(t, cfg, cat, downTip())
	require.NoError(t, err, "the maximum itself is fine")
}

func TestValidateConfig_RejectsUnknownNetwork(t *testing.T) {
	cat, _ := testCatalog(t)
	cfg := validCfg(4, 3, "genesis")
	cfg.CaptiveCore.Network = "devnet"
	_, err := callValidate(t, cfg, cat, downTip())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "[captive_core].network must be")
}

func TestValidateConfig_NetworkConflictsWithOtherArchives(t *testing.T) {
	cat, _ := testCatalog(t)
	cfg := validCfg(4, 3, "genesis")
	cfg.CaptiveCore.Network = config.NetworkTestnet
	cfg.CaptiveCore.HistoryArchiveURLs = []string{"https://archive.example"}
	_, err := callValidate(t, cfg, cat, downTip())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "sets the history archives")

	cfg.CaptiveCore.HistoryArchiveURLs = network.TestNetworkhistoryArchiveURLs
	_, err = callValidate(t, cfg, cat, downTip())
	require.NoError(t, err, "the preset's own URLs are not a conflict")

	cfg.CaptiveCore.HistoryArchiveURLs = nil
	for _, u := range network.TestNetworkhistoryArchiveURLs {
		cfg.CaptiveCore.HistoryArchiveURLs = append(cfg.CaptiveCore.HistoryArchiveURLs, strings.TrimSuffix(u, "/")+"/")
	}
	_, err = callValidate(t, cfg, cat, downTip())
	require.NoError(t, err, "a trailing slash on every URL is not a conflict")
	for i, u := range cfg.CaptiveCore.HistoryArchiveURLs {
		cfg.CaptiveCore.HistoryArchiveURLs[i] = strings.TrimSuffix(u, "/")
	}
	_, err = callValidate(t, cfg, cat, downTip())
	require.NoError(t, err, "no trailing slash on any URL is not a conflict")

	cfg.CaptiveCore.Network = config.NetworkStandalone
	cfg.CaptiveCore.HistoryArchiveURLs = []string{"https://archive.example"}
	_, err = callValidate(t, cfg, cat, downTip())
	require.NoError(t, err, "standalone has no preset archives to conflict with")
}
