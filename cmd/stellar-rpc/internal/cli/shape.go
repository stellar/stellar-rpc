package cli

import (
	"fmt"
	"slices"
	"strings"

	"github.com/pelletier/go-toml"
)

// rpcv2Tables are the top-level tables of a rpcv2 config file, in the order
// of the fields of the rpcv2 Config struct. A reflection test pins them.
//
// The match is case-sensitive on purpose. rpcv1 has the key BACKFILL and
// rpcv2 has the table [backfill]. Casing alone cannot decide the shape
// either, because rpcv1 also has lowercase tables such as [datastore_config].
func rpcv2Tables() []string {
	return []string{"service", "history", "storage", "backfill", "captive_core", "log"}
}

// refuseRPCv2File returns an error when the TOML file at path has a rpcv2
// table. An empty path means no file and is fine.
func refuseRPCv2File(path string) error {
	if path == "" {
		return nil
	}
	tree, err := toml.LoadFile(path)
	if err != nil {
		return err
	}
	if rpcv2TableIn(tree) != "" {
		return fmt.Errorf("the config file (%s) appears to be for --%s=%s", path, StorageEngineFlag, EngineTiered)
	}
	return nil
}

// rpcv2TableIn returns the first rpcv2 table found among the top-level keys
// of a loaded TOML tree, or "" when it has none. rpcv1 ignores unknown keys
// unless strict parsing is on, so without this check a rpcv2 file starts
// rpcv1 with every value at its default.
func rpcv2TableIn(tree *toml.Tree) string {
	for _, table := range rpcv2Tables() {
		if tree.HasPath([]string{table}) {
			return table
		}
	}
	return ""
}

// refuseRPCv1File returns an error when the TOML file at path is an rpcv1
// config. Without this check, tiered storage fails on the file with a list of
// undecoded keys. A file that cannot be read or parsed is left to the rpcv2
// loader, which reports the error itself.
func refuseRPCv1File(path string) error {
	if v1, err := isRPCv1File(path); err != nil || !v1 {
		return nil //nolint:nilerr // the rpcv2 loader reports read and parse errors
	}
	return fmt.Errorf("the config file (%s) appears to be for --%s=%s; tiered storage needs a new config file",
		path, StorageEngineFlag, EngineLegacy)
}

// isRPCv1File reports whether the TOML file at path is an rpcv1 config: it has
// an rpcv1-style key (upper case, or one of rpcv1's few tables) and no rpcv2
// table in any letter case, as rpcv2's decoder matches keys. A key that is not
// a table, like rpcv1's BACKFILL = true, never counts as an rpcv2 table. A
// miscased or misspelled rpcv2 file is therefore not mistaken for rpcv1.
func isRPCv1File(path string) (bool, error) {
	tree, err := toml.LoadFile(path)
	if err != nil {
		return false, err
	}
	v1Key := false
	for _, k := range tree.Keys() {
		// Only a table counts: rpcv1's top-level BACKFILL = true shares a
		// name with rpcv2's [backfill].
		_, isTable := tree.Get(k).(*toml.Tree)
		for _, t := range rpcv2Tables() {
			if isTable && strings.EqualFold(k, t) {
				return false, nil
			}
		}
		if k == strings.ToUpper(k) || slices.Contains(rpcv1Tables(), k) {
			v1Key = true
		}
	}
	return v1Key, nil
}

// rpcv1Tables are rpcv1's lower-case tables.
func rpcv1Tables() []string {
	return []string{"datastore_config", "buffered_storage_backend_config", "ingest_load_test_config"}
}
