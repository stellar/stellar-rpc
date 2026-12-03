package cli

import (
	"fmt"
	"strings"
)

// Mode is the daemon the stellar-rpc binary runs.
type Mode int

const (
	// ModeRPCv1 is the SQLite daemon under internal/rpcv1. It is the default.
	ModeRPCv1 Mode = iota + 1
	// ModeRPCv2 is the full-history RocksDB daemon under internal/rpcv2.
	ModeRPCv2
)

func (m Mode) String() string {
	switch m {
	case ModeRPCv1:
		return "rpcv1"
	case ModeRPCv2:
		return "rpcv2"
	default:
		return fmt.Sprintf("Mode(%d)", int(m))
	}
}

// engine is the --storage-engine value that selects m.
func (m Mode) engine() string {
	if m == ModeRPCv2 {
		return EngineRocksDB
	}
	return EngineSQLite
}

// howToSwitch tells an operator how to select the other mode.
func (m Mode) howToSwitch() string {
	if m == ModeRPCv2 {
		return "pass --" + StorageEngineFlag + "=" + EngineSQLite + " to run rpcv1"
	}
	return "pass --" + StorageEngineFlag + "=" + EngineRocksDB + " to run rpcv2"
}

const (
	// StorageEngineFlag selects the daemon: sqlite runs rpcv1, rocksdb runs
	// rpcv2. It is a flag and an environment variable, never a TOML key,
	// because the mode decides which parser reads the file.
	StorageEngineFlag = "storage-engine"
	StorageEngineEnv  = "STELLAR_RPC_STORAGE_ENGINE"
	EngineSQLite      = "sqlite"
	EngineRocksDB     = "rocksdb"

	// removedEnableFlag and removedEnableEnv selected rpcv2 before
	// --storage-engine. They now fail with the replacement instead of being
	// ignored: an ignored STELLAR_RPC_ENABLE_RPCV2=true would start rpcv1
	// against an rpcv2 config.
	removedEnableFlag = "enable-rpcv2"
	removedEnableEnv  = "STELLAR_RPC_ENABLE_RPCV2"

	// ConfigPathFlag names the config file in both modes.
	ConfigPathFlag = "config-path"
	ConfigPathEnv  = "STELLAR_RPC_CONFIG_PATH"
	// legacyConfigPathEnv is the rpcv1 name for ConfigPathEnv. It still works
	// in rpcv1 mode so no existing rpcv1 deployment breaks.
	legacyConfigPathEnv = "SOROBAN_RPC_CONFIG_PATH"
)

// SelectMode reads the mode from the raw arguments and the environment before
// any command is built. A flag wins over the environment variable, and the
// last flag wins. Arguments after "--" are not flags.
func SelectMode(args []string, lookupEnv func(string) (string, bool)) (Mode, error) {
	if value, ok := lookupEnv(removedEnableEnv); ok && value != "" {
		return 0, fmt.Errorf("%s was removed: set %s=%s for rpcv2 (or %s for rpcv1)",
			removedEnableEnv, StorageEngineEnv, EngineRocksDB, EngineSQLite)
	}
	mode := ModeRPCv1
	if value, ok := lookupEnv(StorageEngineEnv); ok && value != "" {
		m, err := modeFor(value)
		if err != nil {
			return 0, fmt.Errorf("%s=%q: %w", StorageEngineEnv, value, err)
		}
		mode = m
	}
	needValue := false // the previous argument was a bare --storage-engine
	for _, arg := range args {
		if !needValue && arg == "--" {
			break
		}
		if !needValue && (arg == "--"+removedEnableFlag || strings.HasPrefix(arg, "--"+removedEnableFlag+"=")) {
			return 0, fmt.Errorf("--%s was removed: pass --%s=%s for rpcv2 (or %s for rpcv1)",
				removedEnableFlag, StorageEngineFlag, EngineRocksDB, EngineSQLite)
		}
		value := arg
		if !needValue {
			var ok bool
			if value, ok = strings.CutPrefix(arg, "--"+StorageEngineFlag+"="); !ok {
				needValue = arg == "--"+StorageEngineFlag
				continue
			}
		}
		needValue = false
		m, err := modeFor(value)
		if err != nil {
			return 0, fmt.Errorf("--%s=%q: %w", StorageEngineFlag, value, err)
		}
		mode = m
	}
	if needValue {
		return 0, fmt.Errorf("--%s needs a value: %s or %s", StorageEngineFlag, EngineSQLite, EngineRocksDB)
	}
	return mode, nil
}

func modeFor(engine string) (Mode, error) {
	switch engine {
	case EngineSQLite:
		return ModeRPCv1, nil
	case EngineRocksDB:
		return ModeRPCv2, nil
	default:
		return 0, fmt.Errorf("want %s or %s", EngineSQLite, EngineRocksDB)
	}
}
