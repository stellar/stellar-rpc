package bench

import (
	"fmt"
	"os"

	supportlog "github.com/stellar/go-stellar-sdk/support/log"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/catalog"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/config"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
)

// dirPerm is the mode of the directories the bench creates: owner rwx,
// group and others rx.
const dirPerm os.FileMode = 0o755

// Dataset tiers: a cold dataset holds frozen chunks, a hot dataset holds hot
// chunk databases.
const (
	tierCold = "cold"
	tierHot  = "hot"
)

// storageConfigFlag names the alternative to a command's dataset root flag: a
// daemon config file whose [storage] table places each store.
const storageConfigFlag = "storage-config"

// datasetDirs locates a command's dataset: under root, the value of --rootFlag,
// or wherever the [storage] table of the storageConfig file puts each store.
type datasetDirs struct {
	rootFlag      string
	root          string
	storageConfig string
}

// String names the dataset in errors: its flag and the flag's value.
func (d datasetDirs) String() string {
	if d.storageConfig != "" {
		return "--" + storageConfigFlag + " " + d.storageConfig
	}
	return "--" + d.rootFlag + " " + d.root
}

// layout resolves the dataset's layout.
func (d datasetDirs) layout() (geometry.Layout, error) {
	switch {
	case d.root != "" && d.storageConfig != "":
		return geometry.Layout{}, fmt.Errorf("--%s and --%s are mutually exclusive", d.rootFlag, storageConfigFlag)
	case d.storageConfig != "":
		return loadStorageLayout(d.storageConfig)
	case d.root != "":
		return geometry.NewLayout(d.root), nil
	}
	return geometry.Layout{}, fmt.Errorf("--%s or --%s is required", d.rootFlag, storageConfigFlag)
}

// freshLayout resolves the layout of a dataset an ingest is about to write. It
// fails unless every dir of the dataset is missing or empty and out, when set,
// is outside all of them, so a run never writes over an earlier run's files.
// The dirs are the root, or each store's root.
func (d datasetDirs) freshLayout(out string) (geometry.Layout, error) {
	layout, err := d.layout()
	if err != nil {
		return geometry.Layout{}, err
	}
	label, dirs := d.rootFlag, []string{d.root}
	if d.storageConfig != "" {
		label, dirs = storageConfigFlag+" "+d.storageConfig+" store root", layout.Roots().All()
	}
	for _, dir := range dirs {
		if err := requireEmptyDir(label, dir); err != nil {
			return geometry.Layout{}, err
		}
		if out != "" {
			if err := requireOutOutside(label, dir, out); err != nil {
				return geometry.Layout{}, err
			}
		}
	}
	return layout, nil
}

// loadStorageLayout reads the daemon config file at path, which may hold only
// its [storage] table, and resolves that table as the daemon does: data_path
// is required, a store left unset goes under it, and no two stores may share a
// root.
func loadStorageLayout(path string) (geometry.Layout, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return geometry.Layout{}, fmt.Errorf("read --%s %s: %w", storageConfigFlag, path, err)
	}
	cfg, err := config.DecodeConfig(data)
	if err != nil {
		return geometry.Layout{}, fmt.Errorf("--%s %s: %w", storageConfigFlag, path, err)
	}
	if cfg.Storage.DataPath == "" {
		return geometry.Layout{}, fmt.Errorf("--%s %s sets no [storage] data_path", storageConfigFlag, path)
	}
	paths := cfg.ResolvePaths()
	if err := paths.ValidateRoots(); err != nil {
		return geometry.Layout{}, fmt.Errorf("--%s %s: %w", storageConfigFlag, path, err)
	}
	return config.NewLayoutFromPaths(paths), nil
}

// openDatasetCatalog opens the catalog of the dataset under layout, creating it
// when absent. The caller must close it.
func openDatasetCatalog(layout geometry.Layout, logger *supportlog.Entry) (*catalog.Catalog, error) {
	cat, err := catalog.Open(layout.CatalogPath(), layout, logger)
	if err != nil {
		return nil, fmt.Errorf("open dataset catalog %s: %w", layout.CatalogPath(), err)
	}
	return cat, nil
}

// unfinishedHint ends the errors for a dataset an earlier ingest left
// unfinished.
const unfinishedHint = "an earlier ingest into it did not finish; delete the dataset directory and ingest again"

// finishIngest completes a successful ingest into a new dataset whose first
// chunk is first. It pins first's first ledger as the earliest ledger, as the
// daemon does on first start, and makes sure the live chunk's hot DB exists,
// as daemon startup does, so a later bench query changes no catalog key.
func finishIngest(cat *catalog.Catalog, first chunk.ID, logger *supportlog.Entry) error {
	if err := cat.PinEarliestLedger(first.FirstLedger()); err != nil {
		return fmt.Errorf("pin the dataset's earliest ledger: %w", err)
	}
	last, err := rpcv2.LastCommittedLedger(cat)
	if err != nil {
		return fmt.Errorf("derive the dataset's last committed ledger: %w", err)
	}
	if err := rpcv2.CreateLiveChunk(cat, last, logger); err != nil {
		return fmt.Errorf("create the dataset's live chunk: %w", err)
	}
	return nil
}
