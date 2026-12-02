package rocksdb

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func walDirConfig(dbDir, walDir string) Config {
	return Config{Path: dbDir, WalDir: walDir, ColumnFamilies: []string{"written", "loaded"}, Logger: silentLogger()}
}

func filesMatching(t *testing.T, dir, pattern string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, pattern))
	require.NoError(t, err)
	return files
}

func TestNew_WalDirHoldsTheWAL(t *testing.T) {
	root := t.TempDir()
	dbDir, walDir := filepath.Join(root, "db"), filepath.Join(root, "wal")
	cfg := walDirConfig(dbDir, walDir)

	s, err := New(cfg)
	require.NoError(t, err)
	require.NoError(t, s.Put("written", []byte("k"), []byte("v")))
	require.NoError(t, s.Flush())
	require.NoError(t, s.LoadSorted("loaded", pairs("a", "b")))
	require.NotEmpty(t, filesMatching(t, walDir, "*.log"), "the WAL")
	require.Empty(t, filesMatching(t, dbDir, "*.log"))
	require.NoError(t, s.Close())

	require.Len(t, filesMatching(t, dbDir, "*.sst"), 2, "the flushed and the loaded file")
	require.FileExists(t, filepath.Join(dbDir, "CURRENT"))
	require.NotEmpty(t, filesMatching(t, dbDir, "MANIFEST-*"))
	require.Empty(t, filesMatching(t, filepath.Join(dbDir, loadDirName), "*"))

	for _, reopen := range []Config{{MustExist: true}, {ReadOnly: true}} {
		reopenCfg := cfg
		reopenCfg.MustExist, reopenCfg.ReadOnly = reopen.MustExist, reopen.ReadOnly
		reopened, err := New(reopenCfg)
		require.NoError(t, err)
		requireValue(t, reopened, "written", "k", "v")
		requireValue(t, reopened, "loaded", "a", "b")
		require.NoError(t, reopened.Close())
	}
}

// RocksDB recreates a missing WAL directory and opens without the writes the
// WAL held, say on an unmounted volume's mount point. The open must fail
// instead.
func TestNew_MissingWalDirFailsTheOpen(t *testing.T) {
	root := t.TempDir()
	dbDir, walDir := filepath.Join(root, "db"), filepath.Join(root, "wal")
	cfg := walDirConfig(dbDir, walDir)

	s, err := New(cfg)
	require.NoError(t, err)
	require.NoError(t, s.Close())
	require.NoError(t, os.RemoveAll(walDir))

	for _, reopen := range []Config{{MustExist: true}, {ReadOnly: true}} {
		reopenCfg := cfg
		reopenCfg.MustExist, reopenCfg.ReadOnly = reopen.MustExist, reopen.ReadOnly
		_, err := New(reopenCfg)
		require.ErrorIs(t, err, os.ErrNotExist)
		require.NoDirExists(t, walDir)
	}
}
