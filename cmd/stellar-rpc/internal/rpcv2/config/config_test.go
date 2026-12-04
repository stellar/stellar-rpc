package config

import (
	"path/filepath"
	"reflect"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
)

// A fully-populated, documented-valid config. Every section present with
// non-default values so the parse-and-resolve round-trip is exercised end to
// end.
const fullValidConfig = `
[service]
endpoint = "0.0.0.0:9000"
admin_endpoint = "localhost:9001"
request_backlog_global_queue_limit = 7000
max_request_execution_duration = "30s"
request_execution_warning_threshold = "3s"
max_request_batch_size = 4

[service.methods]
queue_limit = 200
max_execution_duration = "8s"

[service.methods.getLedgers]
queue_limit = 500
max_limit = 400
default_limit = 40

[service.methods.getFeeStats]
max_execution_duration = "2s"
classic_retention_window = 20
soroban_retention_window = 60

[history]
earliest_ledger = "now"
retention_window = 995000

[storage]
data_path = "/var/lib/fullhistory"
catalog = "/mnt/catalog"
ledgers = "/mnt/ledgers"
events = "/mnt/events"
txhashes = "/mnt/txhash/raw"
txhash_index = "/mnt/txhash/index"
hot = "/mnt/hot"

[backfill]
worker_count = 8
txhash_index_worker_count = 6
retry_limit = 5

[backfill.datastore]
type = "GCS"

[backfill.datastore.params]
destination_bucket_path = "my-bucket/ledgers"

[captive_core]
config_path = "/etc/captive-core.toml"

[log]
level = "debug"
format = "json"
`

// A minimal config: only the required keys, everything else defaulted.
const minimalValidConfig = `
[storage]
data_path = "/data"

[backfill.datastore]
type = "GCS"

[backfill.datastore.params]
destination_bucket_path = "bucket/path"

[captive_core]
config_path = "/etc/cc.toml"
`

func TestParseConfig_FullDocument(t *testing.T) {
	cfg, err := ParseConfig([]byte(fullValidConfig))
	require.NoError(t, err)

	assert.Equal(t, "0.0.0.0:9000", cfg.Service.Endpoint)
	assert.Equal(t, "localhost:9001", cfg.Service.AdminEndpoint)
	assert.Equal(t, uint(7000), *cfg.Service.RequestBacklogGlobalQueueLimit)
	assert.Equal(t, 30*time.Second, *cfg.Service.MaxRequestExecutionDuration)
	assert.Equal(t, 3*time.Second, *cfg.Service.RequestExecutionWarningThreshold)
	assert.Equal(t, uint(4), *cfg.Service.MaxRequestBatchSize)
	assert.Equal(t, uint32(20), *cfg.Service.Methods.GetFeeStats.ClassicRetentionWindow)
	assert.Equal(t, uint32(60), *cfg.Service.Methods.GetFeeStats.SorobanRetentionWindow)

	assert.Equal(t, EarliestLedger("now"), cfg.History.EarliestLedger)
	assert.Equal(t, uint32(995000), *cfg.History.RetentionWindow)
	assert.Equal(t, uint32(100), cfg.History.RetentionChunks(), "995,000 ledgers round up to 100 chunks")
	assert.Equal(t, "/var/lib/fullhistory", cfg.Storage.DataPath)
	assert.Equal(t, "/mnt/catalog", cfg.Storage.Catalog)
	assert.Equal(t, "/mnt/ledgers", cfg.Storage.Ledgers)
	assert.Equal(t, "/mnt/events", cfg.Storage.Events)
	assert.Equal(t, "/mnt/txhash/raw", cfg.Storage.Txhashes)
	assert.Equal(t, "/mnt/txhash/index", cfg.Storage.TxhashIndex)
	assert.Equal(t, "/mnt/hot", cfg.Storage.Hot)
	assert.Equal(t, 8, *cfg.Backfill.WorkerCount)
	assert.Equal(t, 6, *cfg.Backfill.TxhashIndexWorkerCount)
	assert.Equal(t, 5, *cfg.Backfill.RetryLimit)
	assert.Equal(t, "GCS", cfg.Backfill.DataStore.Type)
	assert.Equal(t, "my-bucket/ledgers", cfg.Backfill.DataStore.Params["destination_bucket_path"])
	assert.Equal(t, "/etc/captive-core.toml", cfg.CaptiveCore.ConfigPath)
	assert.Equal(t, "debug", cfg.Log.Level)
	assert.Equal(t, "json", cfg.Log.Format)
}

func TestParseConfig_MinimalAppliesDefaults(t *testing.T) {
	cfg, err := ParseConfig([]byte(minimalValidConfig))
	require.NoError(t, err)

	// Required keys preserved.
	assert.Equal(t, "/data", cfg.Storage.DataPath)
	assert.Equal(t, "bucket/path", cfg.Backfill.DataStore.Params["destination_bucket_path"])
	assert.Equal(t, "/etc/cc.toml", cfg.CaptiveCore.ConfigPath)

	// Documented defaults filled.
	assert.Equal(t, runtime.GOMAXPROCS(0), *cfg.Backfill.WorkerCount)
	assert.Equal(t, max(runtime.GOMAXPROCS(0)/2, 1), *cfg.Backfill.TxhashIndexWorkerCount)
	assert.Equal(t, DefaultRetryLimit, *cfg.Backfill.RetryLimit)
	assert.Equal(t, uint32(0), *cfg.History.RetentionWindow)
	assert.Equal(t, EarliestLedger(DefaultEarliestLedger), cfg.History.EarliestLedger)
	assert.Equal(t, DefaultLogLevel, cfg.Log.Level)
	assert.Equal(t, DefaultLogFormat, cfg.Log.Format)
}

func TestWithDefaults_FillsEveryPointerLeaf(t *testing.T) {
	// The wide-tier keys stay nil when unset — that's how WithDefaults tells
	// "operator set a wide default" from "use the compiled default".
	optional := map[string]bool{
		"service.methods.queue_limit":            true,
		"service.methods.max_execution_duration": true,
	}

	cfg, err := ParseConfig([]byte(minimalValidConfig))
	require.NoError(t, err)

	walkLeaves(reflect.ValueOf(&cfg).Elem(), "", func(path string, f reflect.Value) {
		if f.Kind() != reflect.Pointer || optional[path] {
			return
		}
		assert.False(t, f.IsNil(), "pointer leaf %s is nil after WithDefaults — "+
			"a new optional field needs its fill in WithDefaults", path)
	})
}

func TestDecodeConfig_RejectsPassphraseUnderDatastore(t *testing.T) {
	_, err := DecodeConfig([]byte(`
[backfill.datastore]
type = "GCS"
NetworkPassphrase = "oops"
`))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "NetworkPassphrase")
}

func TestDataStoreConfig_SDKConfigCarriesPassphrase(t *testing.T) {
	d := DataStoreConfig{
		Type:   "GCS",
		Params: map[string]string{"destination_bucket_path": "b/p"},
	}
	sdk := d.SDKConfig("Public Global Stellar Network ; September 2015")

	assert.Equal(t, "GCS", sdk.Type)
	assert.Equal(t, "b/p", sdk.Params["destination_bucket_path"])
	assert.Zero(t, sdk.Schema, "the schema always comes from the lake's manifest")
	assert.Equal(t, "Public Global Stellar Network ; September 2015", sdk.NetworkPassphrase)
}

func TestParseConfig_ServiceDefaults(t *testing.T) {
	// An entirely absent [service] section is valid and fully defaulted.
	cfg, err := ParseConfig([]byte(minimalValidConfig))
	require.NoError(t, err)

	assert.Equal(t, DefaultEndpoint, cfg.Service.Endpoint)
	assert.Empty(t, cfg.Service.AdminEndpoint, "admin server disabled by default")
	assert.Equal(t, DefaultRequestBacklogGlobalQueueLimit, *cfg.Service.RequestBacklogGlobalQueueLimit)
	assert.Equal(t, DefaultMaxRequestExecutionDuration, *cfg.Service.MaxRequestExecutionDuration)
	assert.Equal(t, DefaultRequestExecutionWarningThreshold, *cfg.Service.RequestExecutionWarningThreshold)
	assert.Equal(t, DefaultMaxRequestBatchSize, *cfg.Service.MaxRequestBatchSize)
	assert.Equal(t, DefaultMaxJSONConversionBytes, *cfg.Service.MaxJSONConversionBytes)
	assert.Equal(t, DefaultMaxResponseBytes, *cfg.Service.MaxResponseBytes)
	assert.Equal(t, DefaultMaxTotalResponseBytes, *cfg.Service.MaxTotalResponseBytes)
	assert.Equal(t, DefaultClassicRetentionWindow, *cfg.Service.Methods.GetFeeStats.ClassicRetentionWindow)
	assert.Equal(t, DefaultSorobanRetentionWindow, *cfg.Service.Methods.GetFeeStats.SorobanRetentionWindow)

	m := cfg.Service.Methods
	assert.Nil(t, m.QueueLimit, "the wide-default tier stays unset")
	assert.Nil(t, m.MaxExecutionDuration, "the wide-default tier stays unset")

	assert.Equal(t, DefaultMethodQueueLimit, *m.GetHealth.QueueLimit)
	assert.Equal(t, DefaultMethodMaxExecutionDuration, *m.GetHealth.MaxExecutionDuration)
	assert.Equal(t, DefaultMaxHealthyLedgerLatency, *m.GetHealth.MaxHealthyLedgerLatency)

	assert.Equal(t, DefaultGetFeeStatsQueueLimit, *m.GetFeeStats.QueueLimit)
	assert.Equal(t, DefaultScanMethodMaxExecutionDuration, *m.GetLedgers.MaxExecutionDuration)
	assert.Equal(t, DefaultScanMethodMaxExecutionDuration, *m.GetEvents.MaxExecutionDuration)
	assert.Equal(t, DefaultMethodMaxExecutionDuration, *m.GetTransactions.MaxExecutionDuration)

	assert.Equal(t, DefaultGetEventsV1MaxLimit, *m.GetEvents.MaxLimit)
	assert.Equal(t, DefaultGetEventsDefaultLimit, *m.GetEvents.DefaultLimit)
	assert.Equal(t, DefaultGetTransactionsMaxLimit, *m.GetTransactions.MaxLimit)
	assert.Equal(t, DefaultGetLedgersMaxLimit, *m.GetLedgers.MaxLimit)

	assert.Equal(t, DefaultSendTransactionQueueLimit, *m.SendTransaction.QueueLimit)
	assert.Equal(t, DefaultCoreMethodMaxExecutionDuration, *m.SendTransaction.MaxExecutionDuration)
	assert.Equal(t, DefaultSimulateTransactionQueueLimit, *m.SimulateTransaction.QueueLimit)
	assert.Equal(t, DefaultCoreMethodMaxExecutionDuration, *m.SimulateTransaction.MaxExecutionDuration)
	assert.Equal(t, DefaultMethodQueueLimit, *m.GetLedgerEntries.QueueLimit)
	assert.Equal(t, DefaultMethodMaxExecutionDuration, *m.GetLedgerEntries.MaxExecutionDuration)
}

func TestParseConfig_PreflightDefaults(t *testing.T) {
	cfg, err := ParseConfig([]byte(minimalValidConfig))
	require.NoError(t, err)

	p := cfg.Service.Methods.SimulateTransaction
	assert.Equal(t, UsableCPUs(), *p.WorkerCount)
	assert.Equal(t, max(UsableCPUs(), DefaultMaxRequestBatchSize), *p.WorkerQueueSize)
	assert.True(t, *p.EnableDebug)
}

// The preflight queue holds a whole batch of simulations by default.
func TestParseConfig_PreflightQueueHoldsABatch(t *testing.T) {
	cfg, err := ParseConfig([]byte(minimalValidConfig + `
[service]
max_request_batch_size = 500
`))
	require.NoError(t, err)
	assert.Equal(t, uint(500), *cfg.Service.Methods.SimulateTransaction.WorkerQueueSize)
}

// The concurrency defaults follow GOMAXPROCS, the CPUs the process may use,
// which can be fewer than the machine has.
func TestParseConfig_ConcurrencyDefaultsFollowGOMAXPROCS(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(3))
	cfg, err := ParseConfig([]byte(minimalValidConfig + `
[service]
max_request_batch_size = 1
`))
	require.NoError(t, err)

	assert.Equal(t, uint(3), *cfg.Service.Methods.SimulateTransaction.WorkerCount)
	assert.Equal(t, uint(3), *cfg.Service.Methods.SimulateTransaction.WorkerQueueSize)
	assert.Equal(t, uint(3), *cfg.CaptiveCore.HTTPQueryThreadPoolSize)
}

func TestParseConfig_PreflightExplicitValues(t *testing.T) {
	cfg, err := ParseConfig([]byte(minimalValidConfig + `
[service.methods.simulateTransaction]
worker_count = 3
worker_queue_size = 7
enable_debug = false
`))
	require.NoError(t, err)

	p := cfg.Service.Methods.SimulateTransaction
	assert.Equal(t, uint(3), *p.WorkerCount)
	assert.Equal(t, uint(7), *p.WorkerQueueSize)
	assert.False(t, *p.EnableDebug, "an explicit false must survive the true default")
}

func TestParseConfig_CoreHTTPDefaults(t *testing.T) {
	cfg, err := ParseConfig([]byte(minimalValidConfig))
	require.NoError(t, err)

	ing := cfg.CaptiveCore
	assert.Equal(t, DefaultCoreHTTPPort, *ing.HTTPPort)
	assert.Equal(t, "http://localhost:11626", ing.URL)
	assert.Equal(t, DefaultCoreRequestTimeout, *ing.Timeout)
	assert.Equal(t, DefaultCoreHTTPQueryPort, *ing.HTTPQueryPort)
	assert.Equal(t, UsableCPUs(), *ing.HTTPQueryThreadPoolSize)
	assert.Equal(t, DefaultCoreHTTPQuerySnapshotLedgers, *ing.HTTPQuerySnapshotLedgers)
}

func TestParseConfig_CoreURLFollowsCoreHTTPPort(t *testing.T) {
	cfg, err := ParseConfig([]byte(minimalValidConfig + "\nhttp_port = 21626\n"))
	require.NoError(t, err)

	assert.Equal(t, "http://localhost:21626", cfg.CaptiveCore.URL,
		"moving the admin port alone must move the submission URL with it")
}

func TestParseConfig_ExplicitCoreURLWins(t *testing.T) {
	cfg, err := ParseConfig([]byte(minimalValidConfig + `
http_port = 21626
url = "http://core.internal:8080"
`))
	require.NoError(t, err)

	assert.Equal(t, "http://core.internal:8080", cfg.CaptiveCore.URL)
	assert.Equal(t, uint(21626), *cfg.CaptiveCore.HTTPPort)
}

func TestParseConfig_MethodsCascade(t *testing.T) {
	t.Run("wide default applies to unspecified methods, per-method value survives", func(t *testing.T) {
		cfg, err := ParseConfig([]byte(fullValidConfig))
		require.NoError(t, err)
		m := cfg.Service.Methods

		// getLedgers set queue_limit = 500 explicitly; the wide tier is 200.
		assert.Equal(t, uint(500), *m.GetLedgers.QueueLimit)
		// getFeeStats set only its duration; queue falls to the wide tier — NOT
		// its compiled default of 100.
		assert.Equal(t, uint(200), *m.GetFeeStats.QueueLimit)
		assert.Equal(t, 2*time.Second, *m.GetFeeStats.MaxExecutionDuration)
		// Untouched methods take both wide-tier values.
		assert.Equal(t, uint(200), *m.GetHealth.QueueLimit)
		assert.Equal(t, 8*time.Second, *m.GetHealth.MaxExecutionDuration)
		// getLedgers' duration was not set per-method, so the wide tier wins over
		// its compiled 10s default.
		assert.Equal(t, 8*time.Second, *m.GetLedgers.MaxExecutionDuration)
		// Same for the captive-core-backed methods: the wide tier beats their
		// compiled 500/15s and 100/15s.
		assert.Equal(t, uint(200), *m.SendTransaction.QueueLimit)
		assert.Equal(t, 8*time.Second, *m.SimulateTransaction.MaxExecutionDuration)
		assert.Equal(t, uint(200), *m.GetLedgerEntries.QueueLimit)
	})

	t.Run("no wide tier: compiled per-method defaults", func(t *testing.T) {
		cfg, err := ParseConfig([]byte(minimalValidConfig))
		require.NoError(t, err)
		m := cfg.Service.Methods

		assert.Equal(t, DefaultMethodQueueLimit, *m.GetLedgers.QueueLimit)
		assert.Equal(t, DefaultGetFeeStatsQueueLimit, *m.GetFeeStats.QueueLimit)
	})

	t.Run("pagination caps have no wide tier", func(t *testing.T) {
		cfg, err := ParseConfig([]byte(fullValidConfig))
		require.NoError(t, err)
		m := cfg.Service.Methods

		// getLedgers overrode its caps; getEvents keeps its own compiled defaults
		// (10000/100), untouched by getLedgers' 400/40 or any wide value.
		assert.Equal(t, uint(400), *m.GetLedgers.MaxLimit)
		assert.Equal(t, uint(40), *m.GetLedgers.DefaultLimit)
		assert.Equal(t, DefaultGetEventsV1MaxLimit, *m.GetEvents.MaxLimit)
		assert.Equal(t, DefaultGetEventsDefaultLimit, *m.GetEvents.DefaultLimit)
	})
}

func TestParseConfig_ExplicitZeroPreserved(t *testing.T) {
	// An explicit zero must NOT be overwritten by the default — validateConfig
	// is what rejects an illegal zero (e.g. workers = 0), so the defaulting layer
	// must preserve it for that rejection to fire.
	const cfgText = `
[storage]
data_path = "/d"
[backfill]
worker_count = 0
txhash_index_worker_count = 0
retry_limit = 0
[service.methods.getLedgers]
queue_limit = 0
[captive_core]
config_path = "/cc"
`
	cfg, err := ParseConfig([]byte(cfgText))
	require.NoError(t, err)
	assert.Equal(t, 0, *cfg.Backfill.WorkerCount)
	assert.Equal(t, 0, *cfg.Backfill.TxhashIndexWorkerCount)
	assert.Equal(t, 0, *cfg.Backfill.RetryLimit)
	assert.Equal(t, uint(0), *cfg.Service.Methods.GetLedgers.QueueLimit)
}

func TestParseConfig_Malformed(t *testing.T) {
	_, err := ParseConfig([]byte(`this is = = not valid toml [[[`))
	require.Error(t, err)
}

// A typo'd key must be REJECTED, not silently dropped to a default. The pinned
// earliest_ledger key is committed immutably on first start, so a silent
// fallback would permanently pin the wrong value. Strict decoding catches the
// typo before any pin is written. The removed chunks_per_txhash_index key (and
// its whole [layout] section) is likewise rejected, not silently ignored.
func TestParseConfig_RejectsUnknownKeys(t *testing.T) {
	tests := []struct {
		name string
		text string
	}{
		{
			// chunks_per_txhash_index is no longer a config key — even spelled
			// correctly it (and the [layout] section) must now be rejected.
			name: "removed chunks_per_txhash_index key",
			text: `
[storage]
data_path = "/d"
[layout]
chunks_per_txhash_index = 1000
[captive_core]
config_path = "/cc"
`,
		},
		{
			name: "typo'd earliest_ledger",
			text: `
[storage]
data_path = "/d"
[history]
earliest_ledgr = "now"
[captive_core]
config_path = "/cc"
`,
		},
		{
			name: "unknown top-level key",
			text: `
data_pathr = "/d"
[storage]
data_path = "/d"
[captive_core]
config_path = "/cc"
`,
		},
		{
			name: "unknown section",
			text: `
[storage]
data_path = "/d"
[bogus_section]
foo = "bar"
[captive_core]
config_path = "/cc"
`,
		},
		{
			name: "unknown nested key under known section",
			text: `
[storage]
data_path = "/d"
[backfill.datastore]
bucket_path = "b/p"
[captive_core]
config_path = "/cc"
`,
		},
		{
			// data_path moved to [storage] in #882 — its old home must fail
			// loudly, not be silently accepted.
			name: "data_path under its pre-#882 [service] home",
			text: `
[service]
data_path = "/d"
[captive_core]
config_path = "/cc"
`,
		},
		{
			name: "typo'd method table",
			text: `
[storage]
data_path = "/d"
[service.methods.getLegders]
queue_limit = 5
[captive_core]
config_path = "/cc"
`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseConfig([]byte(tc.text))
			require.Error(t, err, "an unknown/typo'd key must be rejected, not silently defaulted")
			assert.Contains(t, err.Error(), "parse config")
		})
	}
}

func TestResolvePaths_DefaultsUnderDataDir(t *testing.T) {
	cfg, err := ParseConfig([]byte(minimalValidConfig))
	require.NoError(t, err)
	p := cfg.ResolvePaths()

	assert.Equal(t, filepath.Join("/data", "catalog", "rocksdb"), p.Catalog)
	assert.Equal(t, filepath.Join("/data", "ledgers"), p.Ledgers)
	assert.Equal(t, filepath.Join("/data", "events", "data"), p.Events)
	assert.Equal(t, filepath.Join("/data", "events", "index"), p.EventsIndex)
	assert.Equal(t, filepath.Join("/data", "txhash", "raw"), p.TxHashRaw)
	assert.Equal(t, filepath.Join("/data", "txhash", "index"), p.TxHashIndex)
	assert.Equal(t, filepath.Join("/data", "hot"), p.Hot)
	assert.Equal(t, filepath.Join("/data", "hot-wal"), p.HotWAL)
	assert.Equal(t, filepath.Join("/data", "scratch"), p.Scratch)
}

func TestResolvePaths_OverridesWin(t *testing.T) {
	cfg, err := ParseConfig([]byte(fullValidConfig))
	require.NoError(t, err)
	p := cfg.ResolvePaths()

	assert.Equal(t, "/mnt/catalog", p.Catalog)
	assert.Equal(t, "/mnt/ledgers", p.Ledgers)
	assert.Equal(t, "/mnt/events", p.Events)
	assert.Equal(t, "/mnt/txhash/raw", p.TxHashRaw)
	assert.Equal(t, "/mnt/txhash/index", p.TxHashIndex)
	assert.Equal(t, "/mnt/hot", p.Hot)
}

func TestRoots_AllDistinct(t *testing.T) {
	cfg, err := ParseConfig([]byte(minimalValidConfig))
	require.NoError(t, err)
	roots := cfg.ResolvePaths().All()
	// Meta store + five immutable trees + two hot trees + scratch = nine roots.
	// The events pack and its index are separate trees so a deployment can put
	// the randomly-probed index on faster storage than the bulk pack.
	require.Len(t, roots, 9)
	assert.NotContains(t, roots, "/data", "the data dir parent is not itself a root")
}

func TestValidateRoots(t *testing.T) {
	base := Paths{Roots: geometry.Roots{
		Catalog:     "/data/catalog/rocksdb",
		Ledgers:     "/data/ledgers",
		Events:      "/data/events",
		EventsIndex: "/data/events-index",
		TxHashRaw:   "/data/txhash/raw",
		TxHashIndex: "/data/txhash/index",
		Hot:         "/data/hot",
		HotWAL:      "/data/hot-wal",
		Scratch:     "/data/scratch",
	}}

	t.Run("default sibling layout is valid", func(t *testing.T) {
		require.NoError(t, base.ValidateRoots())
	})

	t.Run("duplicate roots rejected", func(t *testing.T) {
		p := base
		p.Hot = p.Catalog
		err := p.ValidateRoots()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "more than one store")
	})

	t.Run("duplicate via unclean spelling rejected", func(t *testing.T) {
		p := base
		p.Hot = "/data/../data/catalog/rocksdb/" // same tree, different spelling
		err := p.ValidateRoots()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "more than one store")
	})

	t.Run("nested roots are allowed", func(t *testing.T) {
		// Deliberate: prune and discard delete per-chunk paths only, never a
		// whole root, so a root inside another root loses nothing.
		p := base
		p.Events = "/data/ledgers/events"
		require.NoError(t, p.ValidateRoots())
	})
}

// TestQueryEventsMethodConfig_TypeNameAlias documents a known, accepted
// quirk of embedding PaginatedMethodConfig (see the struct doc): the
// decoder also accepts the shared keys through a table named after
// the embedded type, and strict mode cannot reject it. If this test
// ever fails, the alias got closed: delete it and the doc note.
func TestQueryEventsMethodConfig_TypeNameAlias(t *testing.T) {
	cfg, err := DecodeConfig([]byte(
		"[service.methods.queryEvents.PaginatedMethodConfig]\nqueue_limit = 3\n"))
	require.NoError(t, err)
	require.NotNil(t, cfg.Service.Methods.QueryEvents.QueueLimit)
	assert.Equal(t, uint(3), *cfg.Service.Methods.QueryEvents.QueueLimit)
}

func TestHistoryConfig_WindowRoundsUpToWholeChunks(t *testing.T) {
	for window, want := range map[uint32]uint32{
		0:                  0,
		1:                  1,
		9_999:              1,
		10_000:             1,
		10_001:             2,
		120_960:            13, // v1's seven-day default
		MaxRetentionWindow: MaxRetentionWindow / 10_000,
	} {
		w := window
		assert.Equal(t, want, HistoryConfig{RetentionWindow: &w}.RetentionChunks(), window)
	}
}

func TestParseConfig_EarliestLedgerTakesAnIntegerOrAString(t *testing.T) {
	for text, want := range map[string]EarliestLedger{
		"earliest_ledger = 10002":     "10002",
		`earliest_ledger = "10002"`:   "10002",
		`earliest_ledger = "genesis"`: "genesis",
	} {
		cfg, err := ParseConfig([]byte(minimalValidConfig + "\n[history]\n" + text + "\n"))
		require.NoError(t, err, text)
		assert.Equal(t, want, cfg.History.EarliestLedger, text)
	}
}

func TestDecodeConfig_RetentionChunksExplainsTheNewUnit(t *testing.T) {
	for _, table := range []string{"history", "retention"} {
		_, err := DecodeConfig([]byte(minimalValidConfig + "\n[" + table + "]\nretention_chunks = 13\n"))
		require.Error(t, err, table)
		assert.Contains(t, err.Error(), "retention_window = 130000", table)
	}
}
