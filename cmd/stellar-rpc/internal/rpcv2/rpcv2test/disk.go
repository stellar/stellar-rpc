package rpcv2test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/catalog"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
)

// RequireDiskMatchesCatalog checks INV-3: every path under the layout's roots is one a key of cat names.
func RequireDiskMatchesCatalog(t testing.TB, cat *catalog.Catalog) {
	t.Helper()
	layout := cat.Layout()
	files, dirs := namedPaths(t, cat)
	structural, keyedDirParents := dirRoles(layout)
	var unnamed, missing []string
	for _, root := range layout.Roots().All() {
		require.NoError(t, filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			_, owned := dirs[path]
			switch {
			case path == root && errors.Is(err, fs.ErrNotExist):
				return nil
			case err != nil:
				return err
			case !d.IsDir():
				if _, ok := files[path]; !ok {
					unnamed = append(unnamed, path)
				}
			case owned || path == layout.CatalogPath():
				return fs.SkipDir
			case keyedDirParents[filepath.Dir(path)] && !structural[path]:
				unnamed = append(unnamed, path)
				return fs.SkipDir
			}
			return nil
		}))
	}
	for _, named := range []map[string]bool{files, dirs} {
		for p, mustExist := range named {
			if _, err := os.Stat(p); mustExist && err != nil {
				missing = append(missing, p)
			}
		}
	}
	require.Empty(t, unnamed, "INV-3: on disk, but no catalog key names it")
	require.Empty(t, missing, "INV-3: a frozen or ready key's path is missing")
}

// dirRoles returns the roots and the directories that lead to them, which are no child of a root they sit in
// because roots may nest, and the roots whose every child directory must belong to a key.
func dirRoles(layout geometry.Layout) (map[string]bool, map[string]bool) {
	structural, keyedParents := map[string]bool{}, map[string]bool{}
	for _, root := range layout.Roots().All() {
		for dir := filepath.Clean(root); !structural[dir]; dir = filepath.Dir(dir) {
			structural[dir] = true
		}
	}
	for _, root := range []string{layout.ScratchRoot(), layout.HotRoot(), layout.HotWALRoot()} {
		keyedParents[filepath.Clean(root)] = true
	}
	return structural, keyedParents
}

// namedPaths are the files cat's keys name and the dirs whose insides they own, each true if its key says it exists.
func namedPaths(t testing.TB, cat *catalog.Catalog) (map[string]bool, map[string]bool) {
	t.Helper()
	layout := cat.Layout()
	files, dirs := map[string]bool{}, map[string]bool{}
	refs, err := cat.ChunkArtifactKeys()
	require.NoError(t, err)
	for _, ref := range refs {
		artifacts, scratch := layout.ChunkPaths(ref.Chunk, ref.Kind)
		for _, p := range artifacts {
			files[p] = ref.State == geometry.StateFrozen
		}
		if ref.State == geometry.StateFreezing {
			for _, p := range scratch {
				dirs[p] = false
			}
		}
	}
	covs, err := cat.AllTxHashIndexKeys()
	require.NoError(t, err)
	for _, cov := range covs {
		files[layout.TxHashIndexFilePath(cov)] = cov.State == geometry.StateFrozen
	}
	hot, err := cat.HotChunkKeys()
	require.NoError(t, err)
	for _, c := range hot {
		state, err := cat.HotState(c)
		require.NoError(t, err)
		for _, dir := range layout.HotChunkDirs(c).All() {
			dirs[dir] = state == geometry.HotReady
		}
	}
	return files, dirs
}
