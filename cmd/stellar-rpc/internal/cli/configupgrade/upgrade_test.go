package configupgrade

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/go-stellar-sdk/network"

	v1config "github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv1/config"
	v2config "github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/config"
)

var testDay = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

func noEnv(string) (string, bool) { return "", false }

func envOf(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func writeV1(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
	return path
}

// testnetV1 is an rpcv1 config on testnet with the preset archives.
func testnetV1(extra string) string {
	return `NETWORK_PASSPHRASE = "` + network.TestNetworkPassphrase + `"
CAPTIVE_CORE_CONFIG_PATH = "/etc/stellar/captive-core.toml"
HISTORY_ARCHIVE_URLS = ["` + strings.Join(network.TestNetworkhistoryArchiveURLs, `", "`) + `"]
DB_PATH = "/var/lib/stellar/soroban_rpc.sqlite"
` + extra
}

func convert(t *testing.T, body string, env map[string]string) Result {
	t.Helper()
	res, err := Convert(writeV1(t, body), "v1.toml", envOf(env), testDay)
	require.NoError(t, err)
	return res
}

func TestConvert_KnownPassphraseBecomesNetwork(t *testing.T) {
	res := convert(t, testnetV1(""), nil)
	cc := res.Config.CaptiveCore
	assert.Equal(t, v2config.NetworkTestnet, cc.Network)
	assert.Equal(t, "/etc/stellar/captive-core.toml", cc.ConfigPath)
	assert.Empty(t, cc.HistoryArchiveURLs, "the preset's own archives are dropped")
	assert.Equal(t, "/var/lib/stellar/data", res.Config.Storage.DataPath)
	assert.Equal(t, uint32(120960), *res.Config.History.RetentionWindow, "v1's seven-day default is written")
	assert.Contains(t, string(res.TOML), "# rpcv2 config, converted from the rpcv1 config")
}

func TestConvert_V1NetworkBecomesNetwork(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp) // rpcv1 writes NETWORK's built-in config here
	res := convert(t, `NETWORK = "pubnet"`+"\n", nil)
	cc := res.Config.CaptiveCore
	assert.Equal(t, v2config.NetworkMainnet, cc.Network, `v1's "pubnet" is "mainnet"`)
	assert.Empty(t, cc.ConfigPath, "rpcv1's temp copy of the built-in config does not carry over")
	assert.Empty(t, cc.HistoryArchiveURLs)
	left, err := os.ReadDir(tmp)
	require.NoError(t, err)
	assert.Empty(t, left, "the temp files rpcv1 wrote are removed")
	assert.Equal(t, "data", res.Config.Storage.DataPath, `v1's relative default DB_PATH gives "data"`)
}

func TestConvert_CustomArchivesKeepTheFileForm(t *testing.T) {
	body := strings.Replace(testnetV1(""), network.TestNetworkhistoryArchiveURLs[0], "https://mirror.example", 1)
	res := convert(t, body, nil)
	cc := res.Config.CaptiveCore
	assert.Empty(t, cc.Network, "rpcv2 rejects a network preset next to other archives")
	assert.Equal(t, "/etc/stellar/captive-core.toml", cc.ConfigPath)
	assert.Contains(t, cc.HistoryArchiveURLs, "https://mirror.example")
	assert.Contains(t, strings.Join(res.Warnings, "\n"), "HISTORY_ARCHIVE_URLS differ")
}

func TestConvert_TrailingSlashesStillMatchThePreset(t *testing.T) {
	trimmed := make([]string, len(network.TestNetworkhistoryArchiveURLs))
	for i, u := range network.TestNetworkhistoryArchiveURLs {
		trimmed[i] = strings.TrimSuffix(u, "/")
	}
	body := strings.Replace(testnetV1(""), strings.Join(network.TestNetworkhistoryArchiveURLs, `", "`),
		strings.Join(trimmed, `", "`), 1)
	require.NotEqual(t, testnetV1(""), body, "the preset has URLs with a trailing slash to trim")
	cc := convert(t, body, nil).Config.CaptiveCore
	assert.Equal(t, v2config.NetworkTestnet, cc.Network)
	assert.Empty(t, cc.HistoryArchiveURLs, "the preset's archives, written without slashes, are still dropped")
}

func TestConvert_Standalone(t *testing.T) {
	res := convert(t, `NETWORK_PASSPHRASE = "Standalone Network ; February 2017"
CAPTIVE_CORE_CONFIG_PATH = "/cc.toml"
HISTORY_ARCHIVE_URLS = ["http://localhost:1570"]
`, nil)
	cc := res.Config.CaptiveCore
	assert.Equal(t, v2config.NetworkStandalone, cc.Network)
	assert.Equal(t, "/cc.toml", cc.ConfigPath)
	assert.Equal(t, []string{"http://localhost:1570"}, cc.HistoryArchiveURLs)
}

func TestConvert_UnknownPassphraseFails(t *testing.T) {
	_, err := Convert(writeV1(t, `NETWORK_PASSPHRASE = "My Private Network"`+"\n"), "v1.toml", noEnv, testDay)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cannot express it")
}

func TestConvert_EnvValuesCarryOverAndAreNamed(t *testing.T) {
	res := convert(t, testnetV1(""), map[string]string{"ENDPOINT": "0.0.0.0:8000", "LOG_LEVEL": "warn"})
	assert.Equal(t, "0.0.0.0:8000", res.Config.Service.Endpoint)
	assert.Equal(t, "warn", res.Config.Log.Level, `logrus's "warning" is written as "warn"`)
	assert.Contains(t, strings.Join(res.Warnings, "\n"), "ENDPOINT came from the environment")
}

func TestConvert_OnlySetKeysAreWritten(t *testing.T) {
	res := convert(t, testnetV1(""), nil)
	text := string(res.TOML)
	// Machine-dependent rpcv1 defaults must not leak, so the same file converts
	// the same way on every machine.
	assert.NotContains(t, text, "worker_count")
	assert.NotContains(t, text, "worker_queue_size")
	assert.NotContains(t, text, "endpoint")
	assert.NotContains(t, text, "[service")
	assert.Contains(t, text, "getLedgers max_limit is 20 (v1: 200)", "unset defaults that differ are noted")
}

func TestConvert_Values(t *testing.T) {
	res := convert(t, testnetV1(`ENDPOINT = "0.0.0.0:8000"
MAX_GET_LEDGERS_EXECUTION_DURATION = "20s"
REQUEST_BACKLOG_GET_FEE_STATS_QUEUE_LIMIT = 50
MAX_LEDGERS_LIMIT = 100
CLASSIC_FEE_STATS_RETENTION_WINDOW = 20
MAX_TOTAL_RESPONSE_BYTES = 1073741824
PREFLIGHT_SIMULATION_MEMORY_LIMIT = 33554432
PREFLIGHT_ENABLE_DEBUG = false
STELLAR_CORE_TIMEOUT = "3s"
HISTORY_RETENTION_WINDOW = 17280
LOG_LEVEL = "debug"
LOG_FORMAT = "json"

[datastore_config]
type = "GCS"

[datastore_config.params]
destination_bucket_path = "bucket/ledgers"
`), nil)
	c := res.Config
	m := c.Service.Methods
	assert.Equal(t, "0.0.0.0:8000", c.Service.Endpoint)
	assert.Equal(t, 20*time.Second, *m.GetLedgers.MaxExecutionDuration)
	assert.Equal(t, uint(50), *m.GetFeeStats.QueueLimit)
	assert.Equal(t, uint(100), *m.GetLedgers.MaxLimit)
	assert.Equal(t, uint32(20), *m.GetFeeStats.ClassicRetentionWindow)
	assert.Equal(t, v2config.ByteSize(1<<30), *c.Service.MaxTotalResponseBytes)
	assert.Contains(t, string(res.TOML), `max_total_response_bytes = "1GiB"`)
	assert.Equal(t, v2config.ByteSize(32<<20), *m.SimulateTransaction.MemoryLimit)
	assert.False(t, *m.SimulateTransaction.EnableDebug)
	assert.Equal(t, 3*time.Second, *c.CaptiveCore.Timeout)
	assert.Equal(t, uint32(17280), *c.History.RetentionWindow)
	assert.Equal(t, "debug", c.Log.Level)
	assert.Equal(t, "json", c.Log.Format)
	assert.Equal(t, "GCS", c.Backfill.DataStore.Type)
	assert.Equal(t, "bucket/ledgers", c.Backfill.DataStore.Params["destination_bucket_path"])
}

func TestConvert_WarnsOnlyAboutSetDroppedKeys(t *testing.T) {
	res := convert(t, testnetV1(""), nil)
	assert.Empty(t, res.Warnings, "rpcv1 fills defaults for dropped keys; unset ones do not warn")

	res = convert(t, testnetV1("INGESTION_TIMEOUT = \"10m\"\n\n"+
		"[buffered_storage_backend_config]\nbuffer_size = 10\n"), nil)
	w := strings.Join(res.Warnings, "\n")
	assert.Contains(t, w, "INGESTION_TIMEOUT is not in rpcv2")
	assert.Contains(t, w, "[buffered_storage_backend_config] is not in rpcv2")
}

// TestConvert_FullV1Config converts a config holding every rpcv1 key, as
// rpcv1's own gen-config-file writes it, and checks rpcv2 accepts the result.
func TestConvert_FullV1Config(t *testing.T) {
	var full v1config.Config
	require.NoError(t, full.SetValues(envOf(map[string]string{
		"NETWORK_PASSPHRASE":       network.TestNetworkPassphrase,
		"CAPTIVE_CORE_CONFIG_PATH": "/cc.toml",
	})))
	text, err := full.MarshalTOML()
	require.NoError(t, err)

	res := convert(t, string(text), nil)
	assert.Equal(t, v2config.NetworkTestnet, res.Config.CaptiveCore.Network)
	// Written explicitly by gen-config-file, so carried over verbatim.
	assert.Equal(t, uint(200), *res.Config.Service.Methods.GetLedgers.MaxLimit)
}

func TestConvert_IsDeterministic(t *testing.T) {
	path := writeV1(t, testnetV1("MAX_LEDGERS_LIMIT = 100\n"))
	a, err := Convert(path, path, noEnv, testDay)
	require.NoError(t, err)
	b, err := Convert(path, path, noEnv, testDay)
	require.NoError(t, err)
	assert.Equal(t, string(a.TOML), string(b.TOML))
}

// ---- regressions from review ----

func TestConvert_NetworkIgnoresTheFilesConfigPathLikeV1(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	res := convert(t, "NETWORK = \"testnet\"\nCAPTIVE_CORE_CONFIG_PATH = \"/cc.toml\"\n", nil)
	assert.Empty(t, res.Config.CaptiveCore.ConfigPath, "rpcv1 ran NETWORK's built-in config, not /cc.toml")
	assert.Contains(t, strings.Join(res.Warnings, "\n"), "CAPTIVE_CORE_CONFIG_PATH was set, but rpcv1 ran NETWORK's")
}

func TestConvert_NetworkKeepsAnEnvConfigPathAndLeaksNoTempFiles(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	res := convert(t, "NETWORK = \"testnet\"\n", map[string]string{"CAPTIVE_CORE_CONFIG_PATH": "/env/cc.toml"})
	assert.Equal(t, "/env/cc.toml", res.Config.CaptiveCore.ConfigPath, "rpcv1 ran the env path")
	left, err := os.ReadDir(tmp)
	require.NoError(t, err)
	assert.Empty(t, left)
}

func TestConvert_LinkedKeysTravelTogether(t *testing.T) {
	res := convert(t, testnetV1("DEFAULT_LEDGERS_LIMIT = 50\n"), nil)
	m := res.Config.Service.Methods.GetLedgers
	assert.Equal(t, uint(50), *m.DefaultLimit)
	assert.Equal(t, uint(200), *m.MaxLimit, "v1's max comes along, so 50 is not checked against v2's 20")

	res = convert(t, testnetV1("MAX_TOTAL_RESPONSE_BYTES = 209715200\n"), nil)
	assert.Equal(t, v2config.ByteSize(128<<20), *res.Config.Service.MaxJSONConversionBytes)
}

func TestConvert_EnvEqualToV1DefaultStillCounts(t *testing.T) {
	res := convert(t, testnetV1(""), map[string]string{"MAX_LEDGERS_LIMIT": "200"})
	assert.Equal(t, uint(200), *res.Config.Service.Methods.GetLedgers.MaxLimit)
}

func TestConvert_DoesNotPinMachineValues(t *testing.T) {
	res := convert(t, testnetV1("PREFLIGHT_WORKER_QUEUE_SIZE = 0\nCAPTIVE_CORE_STORAGE_PATH = \".\"\n"), nil)
	assert.NotContains(t, string(res.TOML), "worker_queue_size", "0 means rpcv1's machine-sized queue")
	assert.Equal(t, ".", res.Config.CaptiveCore.StoragePath, "the path as written, not this machine's absolute one")
}

func TestConvert_QuotesDatastoreParamKeys(t *testing.T) {
	res := convert(t, testnetV1("[datastore_config]\ntype = \"Filesystem\"\n"+
		"[datastore_config.params]\n\"odd key\" = \"x\"\n"), nil)
	assert.Equal(t, "x", res.Config.Backfill.DataStore.Params["odd key"])
}

func TestConvert_MissingPassphraseSaysFlagsAreNotRead(t *testing.T) {
	_, err := Convert(writeV1(t, "ENDPOINT = \"0.0.0.0:8000\"\n"), "v1.toml", noEnv, testDay)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "flags are not read")
}

func TestConvert_DroppedEnvKeyWarnsOnce(t *testing.T) {
	res := convert(t, testnetV1(""), map[string]string{"SOROBAN_RPC_CONFIG_STRICT": "true"})
	w := strings.Join(res.Warnings, "\n")
	assert.Contains(t, w, "STRICT is not in rpcv2")
	assert.NotContains(t, w, "came from the environment; it is now in the converted file")
}

func TestConvert_EnvWinsOverTheFileLikeV1(t *testing.T) {
	res := convert(t, testnetV1("CAPTIVE_CORE_STORAGE_PATH = \"/file/cc\"\nPREFLIGHT_WORKER_QUEUE_SIZE = 0\n"),
		map[string]string{"CAPTIVE_CORE_STORAGE_PATH": "/env/cc", "PREFLIGHT_WORKER_QUEUE_SIZE": "7"})
	assert.Equal(t, "/env/cc", res.Config.CaptiveCore.StoragePath)
	require.NotNil(t, res.Config.Service.Methods.SimulateTransaction.WorkerQueueSize)
	assert.Equal(t, uint(7), *res.Config.Service.Methods.SimulateTransaction.WorkerQueueSize)
	warnings := strings.Join(res.Warnings, "\n")
	assert.Contains(t, warnings, "CAPTIVE_CORE_STORAGE_PATH came from the environment")
	assert.Contains(t, warnings, "PREFLIGHT_WORKER_QUEUE_SIZE came from the environment")

	res = convert(t, testnetV1("PREFLIGHT_WORKER_QUEUE_SIZE = 5\n"), map[string]string{"PREFLIGHT_WORKER_QUEUE_SIZE": "0"})
	assert.NotContains(t, string(res.TOML), "worker_queue_size", "the environment's 0 means rpcv1's machine-sized queue")
}

func TestConvert_NetworkAloneGivesNoConfigPathWarning(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	res := convert(t, "NETWORK = \"testnet\"\n", nil)
	assert.NotContains(t, strings.Join(res.Warnings, "\n"), "CAPTIVE_CORE_CONFIG_PATH")
}

func TestConvert_MainnetGetsThePublicLake(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	for name, body := range map[string]string{
		"NETWORK": "NETWORK = \"pubnet\"\n",
		"NETWORK_PASSPHRASE": "NETWORK_PASSPHRASE = \"" + network.PublicNetworkPassphrase + "\"\n" +
			"CAPTIVE_CORE_CONFIG_PATH = \"/cc.toml\"\n",
	} {
		t.Run(name, func(t *testing.T) {
			res := convert(t, body, nil)
			ds := res.Config.Backfill.DataStore
			assert.Equal(t, "S3", ds.Type)
			assert.Equal(t, "aws-public-blockchain/v1.1/stellar/ledgers/pubnet", ds.Params["destination_bucket_path"])
			assert.Equal(t, "us-east-2", ds.Params["region"])
			assert.Contains(t, strings.Join(res.Warnings, "\n"), "public AWS data lake")
		})
	}
}

func TestConvert_PublicLakeNeverReplacesTheConfigsOwn(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	res := convert(t, "NETWORK = \"pubnet\"\n[datastore_config]\ntype = \"GCS\"\n"+
		"[datastore_config.params]\ndestination_bucket_path = \"my/lake\"\n", nil)
	assert.Equal(t, "GCS", res.Config.Backfill.DataStore.Type)
	assert.Equal(t, "my/lake", res.Config.Backfill.DataStore.Params["destination_bucket_path"])
	assert.NotContains(t, strings.Join(res.Warnings, "\n"), "public AWS data lake")
}

func TestConvert_NoPublicLakeOffMainnet(t *testing.T) {
	// Testnet's public lake moves to a new dated folder on every reset, so a
	// path written now would silently go stale.
	res := convert(t, testnetV1(""), nil)
	assert.Empty(t, res.Config.Backfill.DataStore.Type)
}
