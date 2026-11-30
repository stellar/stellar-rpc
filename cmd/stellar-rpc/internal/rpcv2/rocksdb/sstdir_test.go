package rocksdb

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func sstDirConfig(dbDir, sstDir string) Config {
	return Config{Path: dbDir, SSTDir: sstDir, ColumnFamilies: []string{"written", "loaded"}, Logger: silentLogger()}
}

func filesMatching(t *testing.T, dir, pattern string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, pattern))
	require.NoError(t, err)
	return files
}

func TestNew_SSTDirHoldsTheDataFiles(t *testing.T) {
	root := t.TempDir()
	dbDir, sstDir := filepath.Join(root, "db"), filepath.Join(root, "sst")
	cfg := sstDirConfig(dbDir, sstDir)

	s, err := New(cfg)
	require.NoError(t, err)
	require.NoError(t, s.Put("written", []byte("k"), []byte("v")))
	require.NoError(t, s.Flush())
	require.NoError(t, s.LoadSorted("loaded", pairs("a", "b")))
	require.NotEmpty(t, filesMatching(t, dbDir, "*.log"), "the WAL")
	require.NoError(t, s.Close())

	require.Len(t, filesMatching(t, sstDir, "*.sst"), 2, "the flushed and the loaded file")
	require.Empty(t, filesMatching(t, dbDir, "*.sst"))
	require.FileExists(t, filepath.Join(dbDir, "CURRENT"))
	require.NotEmpty(t, filesMatching(t, dbDir, "MANIFEST-*"))
	require.Empty(t, filesMatching(t, filepath.Join(sstDir, loadDirName), "*"))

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

// A DB that lists no data file, like a new one or one whose data is still
// only in its WAL, would open without its data directory and recreate that
// directory, say on an unmounted volume's mount point. The open must fail
// instead.
func TestNew_MissingSSTDirFailsTheOpen(t *testing.T) {
	root := t.TempDir()
	dbDir, sstDir := filepath.Join(root, "db"), filepath.Join(root, "sst")
	cfg := sstDirConfig(dbDir, sstDir)

	s, err := New(cfg)
	require.NoError(t, err)
	require.NoError(t, s.Close())
	require.NoError(t, os.RemoveAll(sstDir))

	for _, reopen := range []Config{{MustExist: true}, {ReadOnly: true}} {
		reopenCfg := cfg
		reopenCfg.MustExist, reopenCfg.ReadOnly = reopen.MustExist, reopen.ReadOnly
		_, err := New(reopenCfg)
		require.ErrorIs(t, err, os.ErrNotExist)
		require.NoDirExists(t, sstDir)
	}
}
