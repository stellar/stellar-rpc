package config

import (
	"reflect"
	"testing"
	"time"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newBoundFlagSet(t *testing.T) *pflag.FlagSet {
	t.Helper()
	fs := pflag.NewFlagSet("test", pflag.ContinueOnError)
	BindFlags(fs)
	return fs
}

func TestBindFlags_LockstepWithTOMLSchema(t *testing.T) {
	fs := newBoundFlagSet(t)

	// Every TOML leaf has a flag — walked from the same struct BindFlags walks,
	// so this can only fail if BindFlags skipped a visit (or panicked on an
	// unsupported type, which is its own guard).
	count := 0
	walkLeaves(reflect.ValueOf(&Config{}).Elem(), "", func(path string, _ reflect.Value) {
		count++
		assert.NotNil(t, fs.Lookup(path), "TOML leaf %s has no flag", path)
	})
	assert.Greater(t, count, 40, "the schema has dozens of leaves; a tiny count means the walk broke")

	// Spot-check names across every section and nesting depth.
	for _, name := range []string{
		"storage.data_path",
		"storage.hot",
		"retention.earliest_ledger",
		"retention.retention_chunks",
		"backfill.worker_count",
		"backfill.datastore.type",
		"backfill.datastore.params",
		"backfill.datastore.schema.ledgers_per_file",
		"backfill.buffered_storage_backend.retry_wait",
		"captive_core.config_path",
		"captive_core.history_archive_urls",
		"log.level",
		"service.endpoint",
		"service.request_backlog_global_queue_limit",
		"service.methods.getFeeStats.classic_retention_window",
		"service.methods.queue_limit",
		"service.methods.getLedgers.queue_limit",
		"service.methods.getLedgers.max_limit",
		"service.methods.getHealth.max_healthy_ledger_latency",
		"service.methods.getFeeStats.max_execution_duration",
		"service.methods.sendTransaction.queue_limit",
		"service.methods.simulateTransaction.max_execution_duration",
		"service.methods.getLedgerEntries.queue_limit",
		"service.methods.simulateTransaction.worker_count",
		"service.methods.simulateTransaction.enable_debug",
		"captive_core.http_port",
		"captive_core.url",
		"captive_core.timeout",
		"captive_core.http_query_port",
	} {
		assert.NotNil(t, fs.Lookup(name), "expected flag --%s", name)
	}
}

func TestWalkLeaves_PanicsOnUntaggedExportedField(t *testing.T) {
	type bad struct {
		Tagged   string `toml:"tagged"`
		Untagged string
	}
	assert.Panics(t, func() {
		walkLeaves(reflect.ValueOf(&bad{}).Elem(), "", func(string, reflect.Value) {})
	})
}

func TestWalkLeaves_SkipsUnexportedAndOptedOutFields(t *testing.T) {
	type ok struct {
		Tagged   string `toml:"tagged"`
		Excluded string `toml:"-"`
		hidden   string //nolint:unused // exists to prove unexported fields are skipped
	}
	var paths []string
	walkLeaves(reflect.ValueOf(&ok{}).Elem(), "", func(path string, _ reflect.Value) {
		paths = append(paths, path)
	})
	assert.Equal(t, []string{"tagged"}, paths)
}

func TestApplyFlags_NoFlagsSetIsANoOp(t *testing.T) {
	fs := newBoundFlagSet(t)
	cfg, err := DecodeConfig([]byte(minimalValidConfig))
	require.NoError(t, err)
	before := cfg

	require.NoError(t, ApplyFlags(&cfg, fs))
	assert.Equal(t, before, cfg)
}

func TestApplyFlags_OverridesFileValues(t *testing.T) {
	fs := newBoundFlagSet(t)
	require.NoError(t, fs.Parse([]string{
		"--storage.data_path=/flag/data",
		"--service.endpoint=0.0.0.0:7777",
		"--service.methods.getFeeStats.classic_retention_window=33",
		"--backfill.worker_count=3",
		"--captive_core.history_archive_urls=https://a.example,https://b.example",
		"--backfill.buffered_storage_backend.retry_wait=7s",
		"--backfill.buffered_storage_backend.buffer_bytes=1024",
	}))

	cfg, err := DecodeConfig([]byte(minimalValidConfig))
	require.NoError(t, err)
	require.NoError(t, ApplyFlags(&cfg, fs))
	cfg = cfg.WithDefaults()

	assert.Equal(t, "/flag/data", cfg.Storage.DataPath)
	assert.Equal(t, "0.0.0.0:7777", cfg.Service.Endpoint)
	assert.Equal(t, uint32(33), *cfg.Service.Methods.GetFeeStats.ClassicRetentionWindow)
	assert.Equal(t, 3, *cfg.Backfill.WorkerCount)
	assert.Equal(t, []string{"https://a.example", "https://b.example"}, cfg.CaptiveCore.HistoryArchiveURLs)
	assert.Equal(t, 7*time.Second, *cfg.Backfill.BufferedStorageBackend.RetryWait)
	assert.EqualValues(t, 1024, *cfg.Backfill.BufferedStorageBackend.BufferBytes,
		"an explicit budget must survive WithDefaults, not be replaced by the default")
}

func TestApplyFlags_BoolOverride(t *testing.T) {
	// enable_debug defaults to true, so the only override worth testing is the
	// one that turns it off — and it has to be spelled --flag=false, since a bare
	// --flag sets a bool to true.
	fs := newBoundFlagSet(t)
	require.NoError(t, fs.Parse([]string{"--service.methods.simulateTransaction.enable_debug=false"}))

	cfg, err := DecodeConfig([]byte(minimalValidConfig))
	require.NoError(t, err)
	require.Nil(t, cfg.Service.Methods.SimulateTransaction.EnableDebug)
	require.NoError(t, ApplyFlags(&cfg, fs))
	cfg = cfg.WithDefaults()

	assert.False(t, *cfg.Service.Methods.SimulateTransaction.EnableDebug)
}

func TestApplyFlags_BoolLeftAloneKeepsTheDefault(t *testing.T) {
	fs := newBoundFlagSet(t)
	require.NoError(t, fs.Parse(nil))

	cfg, err := DecodeConfig([]byte(minimalValidConfig))
	require.NoError(t, err)
	require.NoError(t, ApplyFlags(&cfg, fs))
	cfg = cfg.WithDefaults()

	assert.True(t, *cfg.Service.Methods.SimulateTransaction.EnableDebug,
		"the flag's own false default must not leak in when the user never set it")
}

func TestApplyFlags_CoreHTTPPortMovesTheDerivedURL(t *testing.T) {
	fs := newBoundFlagSet(t)
	require.NoError(t, fs.Parse([]string{"--captive_core.http_port=31626"}))

	cfg, err := DecodeConfig([]byte(minimalValidConfig))
	require.NoError(t, err)
	require.NoError(t, ApplyFlags(&cfg, fs))
	cfg = cfg.WithDefaults()

	assert.Equal(t, uint(31626), *cfg.CaptiveCore.HTTPPort)
	assert.Equal(t, "http://localhost:31626", cfg.CaptiveCore.URL,
		"the URL is derived after flags are overlaid, so a port flag moves it")
}

func TestApplyFlags_MapFlagMergesPerKey(t *testing.T) {
	fs := newBoundFlagSet(t)
	require.NoError(t, fs.Parse([]string{"--backfill.datastore.params=region=us-west-1"}))

	cfg, err := DecodeConfig([]byte(minimalValidConfig))
	require.NoError(t, err)
	require.NoError(t, ApplyFlags(&cfg, fs))

	assert.Equal(t, "us-west-1", cfg.Backfill.DataStore.Params["region"])
	assert.Equal(t, "bucket/path", cfg.Backfill.DataStore.Params["destination_bucket_path"],
		"a one-key map flag must not clobber the file's other entries")
}

func TestApplyFlags_MapFlagOverwritesExistingKey(t *testing.T) {
	fs := newBoundFlagSet(t)
	require.NoError(t, fs.Parse([]string{"--backfill.datastore.params=destination_bucket_path=other/bucket"}))

	cfg, err := DecodeConfig([]byte(minimalValidConfig))
	require.NoError(t, err)
	require.NoError(t, ApplyFlags(&cfg, fs))

	assert.Equal(t, "other/bucket", cfg.Backfill.DataStore.Params["destination_bucket_path"])
	assert.Len(t, cfg.Backfill.DataStore.Params, 1)
}

func TestApplyFlags_MapFlagAllocatesAbsentMap(t *testing.T) {
	fs := newBoundFlagSet(t)
	require.NoError(t, fs.Parse([]string{"--backfill.datastore.params=region=eu-west-1"}))

	cfg, err := DecodeConfig([]byte(`
[storage]
data_path = "/d"

[captive_core]
config_path = "/cc"
`))
	require.NoError(t, err)
	require.Nil(t, cfg.Backfill.DataStore.Params)
	require.NoError(t, ApplyFlags(&cfg, fs))

	assert.Equal(t, map[string]string{"region": "eu-west-1"}, cfg.Backfill.DataStore.Params)
}

func TestApplyFlags_SliceFlagReplacesWholesale(t *testing.T) {
	fs := newBoundFlagSet(t)
	require.NoError(t, fs.Parse([]string{"--captive_core.history_archive_urls=https://c.example"}))

	cfg, err := DecodeConfig([]byte(`
[storage]
data_path = "/d"

[captive_core]
config_path = "/cc"
history_archive_urls = ["https://a.example", "https://b.example"]
`))
	require.NoError(t, err)
	require.NoError(t, ApplyFlags(&cfg, fs))

	assert.Equal(t, []string{"https://c.example"}, cfg.CaptiveCore.HistoryArchiveURLs,
		"a slice flag replaces the file's list; it does not append")
}

func TestApplyFlags_Precedence(t *testing.T) {
	const fileWithTiers = `
[storage]
data_path = "/d"
[service.methods]
queue_limit = 10
[service.methods.getLedgers]
queue_limit = 5
[captive_core]
config_path = "/cc"
`

	load := func(t *testing.T, text string, args ...string) Config {
		t.Helper()
		fs := newBoundFlagSet(t)
		require.NoError(t, fs.Parse(args))
		cfg, err := DecodeConfig([]byte(text))
		require.NoError(t, err)
		require.NoError(t, ApplyFlags(&cfg, fs))
		return cfg.WithDefaults()
	}

	t.Run("example A: CLI raises the default tier; explicit per-method file value survives", func(t *testing.T) {
		cfg := load(t, fileWithTiers, "--service.methods.queue_limit=30")
		m := cfg.Service.Methods

		assert.Equal(t, uint(5), *m.GetLedgers.QueueLimit, "tier 1 (file) beats a tier-2 CLI value")
		assert.Equal(t, uint(30), *m.GetHealth.QueueLimit, "tier 2: CLI beats file's 10")
		assert.Equal(t, uint(30), *m.GetFeeStats.QueueLimit, "tier 2 also beats getFeeStats' compiled 100")
	})

	t.Run("example B: CLI overrides one method only", func(t *testing.T) {
		cfg := load(t, `
[storage]
data_path = "/d"
[service.methods.getLedgers]
queue_limit = 5
[captive_core]
config_path = "/cc"
`, "--service.methods.getLedgers.queue_limit=50")
		m := cfg.Service.Methods

		assert.Equal(t, uint(50), *m.GetLedgers.QueueLimit, "tier 1: CLI beats file within the tier")
		assert.Equal(t, DefaultMethodQueueLimit, *m.GetHealth.QueueLimit, "tier 3: compiled default")
		assert.Equal(t, DefaultGetFeeStatsQueueLimit, *m.GetFeeStats.QueueLimit, "tier 3: compiled default")
	})

	t.Run("term_budget is flag-settable and file-settable", func(t *testing.T) {
		cfg := load(t, `
[storage]
data_path = "/d"
[service.methods.queryEvents]
term_budget = 20
[captive_core]
config_path = "/cc"
`, "--service.methods.queryEvents.term_budget=30")
		assert.Equal(t, uint(30), *cfg.Service.Methods.QueryEvents.TermBudget, "CLI beats file")
	})

	t.Run("example D: durations cascade the same way", func(t *testing.T) {
		cfg := load(t, `
[storage]
data_path = "/d"
[service.methods]
max_execution_duration = "8s"
[captive_core]
config_path = "/cc"
`, "--service.methods.getEvents.max_execution_duration=20s")
		m := cfg.Service.Methods

		assert.Equal(t, 20*time.Second, *m.GetEvents.MaxExecutionDuration, "tier 1 (CLI)")
		assert.Equal(t, 8*time.Second, *m.GetLedgers.MaxExecutionDuration, "tier 2 (file) beats compiled 10s")
		assert.Equal(t, 8*time.Second, *m.GetHealth.MaxExecutionDuration, "tier 2 (file)")
	})
}
