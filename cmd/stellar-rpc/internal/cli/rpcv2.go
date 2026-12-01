package cli

import (
	"context"
	"errors"
	"fmt"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/pelletier/go-toml"
	"github.com/spf13/cobra"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/cli/configupgrade"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/bench"
	v2config "github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/config"
)

func (e *Entry) rpcv2Command(runErr *error) *cobra.Command {
	var configPath string
	var printRuntimeConfig, upgradeConfig bool

	envUpgrade, _ := e.LookupEnv(UpgradeConfigEnv)
	upgradeDefault, envUpgradeErr := strconv.ParseBool(envUpgrade)
	if envUpgrade == "" {
		envUpgradeErr = nil
	}

	root := &cobra.Command{
		Use:   "stellar-rpc",
		Short: "Run the Stellar RPC service (tiered storage, any history window)",
		Run: func(cmd *cobra.Command, _ []string) {
			if envUpgradeErr != nil && !cmd.Flags().Changed(UpgradeConfigFlag) {
				*runErr = fmt.Errorf("%s=%q: want true or false", UpgradeConfigEnv, envUpgrade)
				return
			}
			*runErr = e.runRPCv2(cmd, configPath, printRuntimeConfig, upgradeConfig)
		},
	}
	// The environment variable is the flag's default, so the flag wins when
	// both are set and --help shows the value in effect.
	envPath, _ := e.LookupEnv(ConfigPathEnv)
	root.Flags().StringVar(&configPath, ConfigPathFlag, envPath,
		"path to the full-history streaming daemon TOML config ("+ConfigPathEnv+")")
	root.Flags().BoolVar(&upgradeConfig, UpgradeConfigFlag, upgradeDefault,
		"when the config file is an rpcv1 config, convert it to rpcv2 in memory and run with that; "+
			"the file is not changed ("+UpgradeConfigEnv+")")
	root.Flags().BoolVar(&printRuntimeConfig, "print-runtime-config", false,
		"resolve the config (file, then any override flags, then compiled defaults) "+
			"and print it as TOML instead of running the daemon")
	// Every TOML key is also a flag named by its dotted path
	// (--storage.data_path, --service.methods.getLedgers.queue_limit);
	// set flags override the file.
	v2config.BindFlags(root.Flags())

	genConfigFileCmd := &cobra.Command{
		Use:   genConfigFileUse,
		Short: "Generate a config file with default settings",
		Run: func(cmd *cobra.Command, _ []string) {
			*runErr = printTOML(cmd, v2config.Config{}.WithDefaults())
		},
	}
	root.AddCommand(genConfigFileCmd)
	root.AddCommand(bench.NewCommand())
	return root
}

func (e *Entry) runRPCv2(cmd *cobra.Command, configPath string, printRuntimeConfig, upgradeConfig bool) error {
	if configPath == "" {
		return errors.New("tiered storage needs a new config file: pass --" + ConfigPathFlag + " or set " + ConfigPathEnv)
	}
	data, err := e.upgradeAtStartup(configPath, upgradeConfig)
	if err != nil {
		return err
	}
	if printRuntimeConfig {
		var cfg v2config.Config
		if data != nil {
			cfg, err = v2config.LoadConfigBytesWithFlags(data, cmd.Flags())
		} else {
			cfg, err = v2config.LoadConfigWithFlags(configPath, cmd.Flags())
		}
		if err != nil {
			return err
		}
		return printTOML(cmd, cfg)
	}
	return e.startRPCv2(configPath, data, cmd.Flags())
}

// upgradeAtStartup returns the rpcv2 config converted from an rpcv1 config
// file, or nil when the file is not an rpcv1 config. Without --upgrade-config
// an rpcv1 file is an error that names both ways forward.
func (e *Entry) upgradeAtStartup(configPath string, upgradeConfig bool) ([]byte, error) {
	v1, err := isRPCv1File(configPath)
	if err != nil || !v1 {
		return nil, nil //nolint:nilerr // not an rpcv1 file; the rpcv2 loader reports any read or parse error
	}
	if !upgradeConfig {
		return nil, fmt.Errorf("the config file (%s) appears to be for --%s=%s. Either pass --%s (or set %s=true) "+
			"to convert it in memory at each start, or run `stellar-rpc upgrade %s` to rewrite the file",
			configPath, StorageEngineFlag, EngineLegacy, UpgradeConfigFlag, UpgradeConfigEnv, configPath)
	}
	res, err := configupgrade.Convert(configPath, configPath, e.LookupEnv, time.Now())
	if err != nil {
		return nil, fmt.Errorf("convert rpcv1 config %s: %w", configPath, err)
	}
	fmt.Fprintf(e.Stderr, "warning: %s is an rpcv1 config; running with this rpcv2 conversion of it "+
		"(--%s). The file is not changed: commit the config below, or run `stellar-rpc upgrade %s`.\n",
		configPath, UpgradeConfigFlag, configPath)
	for _, w := range res.Warnings {
		fmt.Fprintln(e.Stderr, "warning: "+w)
	}
	fmt.Fprintln(e.Stderr, dataWarning("drop --"+StorageEngineFlag+"="+EngineTiered+" and --"+UpgradeConfigFlag))
	fmt.Fprintf(e.Stderr, "----- converted rpcv2 config -----\n%s----- end -----\n", res.TOML)
	return res.TOML, nil
}

func printTOML(cmd *cobra.Command, cfg v2config.Config) error {
	out, err := toml.Marshal(cfg)
	if err != nil {
		return err
	}
	fmt.Fprintln(cmd.OutOrStdout(), string(out))
	return nil
}

func startRPCv2Daemon(configPath string, configData []byte, flags v2config.FlagOverrides) error {
	// Cancel the daemon on SIGINT/SIGTERM for a clean shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return rpcv2.RunDaemonWithOptions(ctx, configPath, rpcv2.Options{Flags: flags, ConfigData: configData})
}
