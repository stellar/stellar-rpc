package cli

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	v2config "github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/config"
)

// v1TestnetConfig is a minimal rpcv1 config the converter accepts.
const v1TestnetConfig = `NETWORK_PASSPHRASE = "Test SDF Network ; September 2015"
CAPTIVE_CORE_CONFIG_PATH = "/etc/stellar/captive-core.toml"
DB_PATH = "/var/lib/stellar/soroban_rpc.sqlite"
`

func TestRPCv2_V1FileNeedsUpgradeConfig(t *testing.T) {
	path := writeFile(t, "config.toml", v1TestnetConfig)
	var f fakeEntry
	code := f.run([]string{"--enable-rpcv2", "--config-path", path}, nil)
	assert.Equal(t, 1, code)
	assert.Contains(t, f.stderr.String(), "is an rpcv1 config")
	assert.Contains(t, f.stderr.String(), "--upgrade-config")
	assert.Contains(t, f.stderr.String(), "stellar-rpc upgrade")
	assert.Zero(t, f.v2calls)
}

func TestRPCv2_UpgradeConfigConvertsInMemory(t *testing.T) {
	for name, tc := range map[string]struct {
		args []string
		env  map[string]string
	}{
		"flag": {args: []string{"--upgrade-config"}},
		"env":  {env: map[string]string{UpgradeConfigEnv: "true"}},
	} {
		t.Run(name, func(t *testing.T) {
			path := writeFile(t, "config.toml", v1TestnetConfig)
			var f fakeEntry
			args := append([]string{"--enable-rpcv2", "--config-path", path}, tc.args...)
			require.Equal(t, 0, f.run(args, tc.env), f.stderr.String())
			require.Equal(t, 1, f.v2calls)
			require.NotNil(t, f.v2data, "the daemon runs on the converted config")
			cfg, err := v2config.ParseConfig(f.v2data)
			require.NoError(t, err)
			assert.Equal(t, v2config.NetworkTestnet, cfg.CaptiveCore.Network)
			assert.Contains(t, f.stderr.String(), "converted rpcv2 config")

			after, err := os.ReadFile(path)
			require.NoError(t, err)
			assert.Equal(t, v1TestnetConfig, string(after), "the file is not changed")
		})
	}
}

func TestRPCv2_UpgradeConfigLeavesAV2FileAlone(t *testing.T) {
	path := writeFile(t, "config.toml", "[storage]\ndata_path = \"/d\"\n")
	var f fakeEntry
	require.Equal(t, 0, f.run([]string{"--enable-rpcv2", "--upgrade-config", "--config-path", path}, nil))
	assert.Nil(t, f.v2data, "an rpcv2 file runs as is, so the flag can stay set across restarts")
}

func TestUpgrade_RewritesTheFileAndKeepsTheOriginal(t *testing.T) {
	for name, enableV2 := range map[string]bool{"from rpcv1 mode": false, "from rpcv2 mode": true} {
		t.Run(name, func(t *testing.T) {
			path := writeFile(t, "config.toml", v1TestnetConfig)
			args := []string{"upgrade", path}
			if enableV2 {
				args = append([]string{"--enable-rpcv2"}, args...)
			}
			var f fakeEntry
			require.Equal(t, 0, f.run(args, nil), f.stderr.String())

			old, err := os.ReadFile(path + ".old")
			require.NoError(t, err)
			assert.Equal(t, v1TestnetConfig, string(old))
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			cfg, err := v2config.ParseConfig(data)
			require.NoError(t, err, "the rewritten file is an rpcv2 config")
			assert.Equal(t, "/var/lib/stellar/data", cfg.Storage.DataPath)
			info, err := os.Stat(path)
			require.NoError(t, err)
			assert.Equal(t, os.FileMode(0o600), info.Mode().Perm(), "the file keeps its permissions")
			assert.Contains(t, f.stdout.String(), "Rewrote")

			// A second run finds an rpcv2 file and does nothing.
			var again fakeEntry
			require.Equal(t, 0, again.run(args, nil))
			assert.Contains(t, again.stdout.String(), "nothing to do")
		})
	}
}

func TestUpgrade_RefusesToOverwriteABackupWithoutForce(t *testing.T) {
	path := writeFile(t, "config.toml", v1TestnetConfig)
	require.NoError(t, os.WriteFile(path+".old", []byte("earlier backup"), 0o600))

	var f fakeEntry
	assert.Equal(t, 1, f.run([]string{"upgrade", path}, nil))
	assert.Contains(t, f.stderr.String(), "--force")
	same, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, v1TestnetConfig, string(same), "nothing is written")

	var forced fakeEntry
	require.Equal(t, 0, forced.run([]string{"upgrade", "--force", path}, nil), forced.stderr.String())
	old, err := os.ReadFile(path + ".old")
	require.NoError(t, err)
	assert.Equal(t, v1TestnetConfig, string(old))
}

func TestUpgrade_RefusesASymlink(t *testing.T) {
	target := writeFile(t, "real.toml", v1TestnetConfig)
	link := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.Symlink(target, link))

	var f fakeEntry
	assert.Equal(t, 1, f.run([]string{"upgrade", link}, nil))
	assert.Contains(t, f.stderr.String(), "symlink")
	assert.Contains(t, f.stderr.String(), "--upgrade-config")
}

func TestUpgrade_PathFromEnv(t *testing.T) {
	path := writeFile(t, "config.toml", v1TestnetConfig)
	var f fakeEntry
	require.Equal(t, 0, f.run([]string{"upgrade"}, map[string]string{ConfigPathEnv: path}), f.stderr.String())
	_, err := os.Stat(path + ".old")
	require.NoError(t, err)
}

// ---- regressions from review ----

func TestRPCv2_MiscasedV2FileIsNotCalledV1(t *testing.T) {
	path := writeFile(t, "config.toml", "[Storage]\ndata_path = \"/d\"\n")
	var f fakeEntry
	f.run([]string{"--enable-rpcv2", "--config-path", path}, nil)
	assert.NotContains(t, f.stderr.String(), "is an rpcv1 config")
}

func TestRPCv2_BadUpgradeConfigEnvIsAnError(t *testing.T) {
	path := writeFile(t, "config.toml", v1TestnetConfig)
	var f fakeEntry
	args := []string{"--enable-rpcv2", "--config-path", path}
	assert.Equal(t, 1, f.run(args, map[string]string{UpgradeConfigEnv: "yes"}))
	assert.Contains(t, f.stderr.String(), "want true or false")
}

func TestUpgrade_RejectsV1FlagsAndHonoursConfigPath(t *testing.T) {
	path := writeFile(t, "config.toml", v1TestnetConfig)
	var f fakeEntry
	assert.Equal(t, 1, f.run([]string{"upgrade", "--endpoint", "0.0.0.0:9000", path}, nil))
	assert.Contains(t, f.stderr.String(), "--endpoint")

	var g fakeEntry
	require.Equal(t, 0, g.run([]string{"upgrade", "--config-path", path}, nil), g.stderr.String())
	_, err := os.Stat(path + ".old")
	require.NoError(t, err)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Contains(t, string(data), path+".old", "the header names where the rpcv1 config went")
}

func TestUpgrade_ConfigPathFlagInRPCv2Mode(t *testing.T) {
	for _, args := range [][]string{
		{"--enable-rpcv2", "--config-path", "PATH", "upgrade"},
		{"--enable-rpcv2", "upgrade", "--config-path", "PATH"},
	} {
		path := writeFile(t, "config.toml", v1TestnetConfig)
		for i, a := range args {
			if a == "PATH" {
				args[i] = path
			}
		}
		var f fakeEntry
		require.Equal(t, 0, f.run(args, nil), "%v: %s", args, f.stderr.String())
		_, err := os.Stat(path + ".old")
		require.NoError(t, err, "%v", args)
	}
}
