package rpcv2test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/catalog"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
)

// A root inside another root, and a directory that only leads to one, are not
// unnamed children of the root they sit in.
func TestRequireDiskMatchesCatalog_NestedRoots(t *testing.T) {
	roots := geometry.NewLayout(t.TempDir()).Roots()
	roots.Scratch = filepath.Join(roots.Hot, "scratch")
	roots.TxHashIndex = filepath.Join(roots.HotWAL, "cold", "txhash-index")
	for _, root := range roots.All() {
		require.NoError(t, os.MkdirAll(root, 0o755))
	}
	cat, err := catalog.Open(roots.Catalog, geometry.NewLayoutFromRoots(roots), SilentLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = cat.Close() })
	RequireDiskMatchesCatalog(t, cat)
}
