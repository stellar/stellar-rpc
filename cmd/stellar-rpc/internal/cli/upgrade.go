package cli

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/cli/configupgrade"
)

// upgradeUse is the subcommand that rewrites an rpcv1 config file as rpcv2.
const upgradeUse = "upgrade"

// upgradeCommand is `stellar-rpc upgrade [config]`. It is in both modes' trees,
// since an operator still on legacy storage runs it without --storage-engine=tiered.
func (e *Entry) upgradeCommand(runErr *error) *cobra.Command {
	var force bool
	var configPath string
	cmd := &cobra.Command{
		Use:   upgradeUse + " [config]",
		Short: "Rewrite an rpcv1 config file as an rpcv2 config, keeping the original as [config].old",
		Long: "Converts the rpcv1 config (the file plus rpcv1's environment variables; rpcv1 " +
			"command-line flags are not read) to rpcv2, copies the original to [config].old, and " +
			"writes the rpcv2 config in its place. The config defaults to " + ConfigPathEnv + ".",
		Args: cobra.MaximumNArgs(1),
		Run: func(cmd *cobra.Command, args []string) {
			if len(args) == 0 && configPath != "" {
				args = []string{configPath}
			}
			*runErr = e.runUpgrade(cmd, args, force)
		},
	}
	cmd.Flags().BoolVar(&force, "force", false, "overwrite an existing [config].old")
	// Its own flag, not the root's: rpcv1's --config-path is inherited, but
	// rpcv2's is local to the root command and would not reach upgrade.
	cmd.Flags().StringVar(&configPath, ConfigPathFlag, "", "the rpcv1 config to upgrade, if not given as [config]")
	return cmd
}

func (e *Entry) runUpgrade(cmd *cobra.Command, args []string, force bool) error {
	path, err := e.upgradeTarget(cmd, args)
	if err != nil {
		return err
	}
	info, v1, err := upgradable(path)
	if err != nil {
		return err
	}
	out := cmd.OutOrStdout()
	if !v1 {
		fmt.Fprintf(out, "%s is not an rpcv1 config; nothing to do.\n", path)
		return nil
	}

	backup := path + ".old"
	if _, err := os.Lstat(backup); err == nil && !force {
		return fmt.Errorf("%s already exists; move it aside, or pass --force to overwrite it", backup)
	}
	res, err := configupgrade.Convert(path, backup, e.LookupEnv, time.Now())
	if err != nil {
		return err
	}
	if err := rewriteWithBackup(path, backup, res.TOML, info); err != nil {
		return err
	}

	fmt.Fprintf(out, "Rewrote %s as an rpcv2 config. The rpcv1 config is in %s.\n", path, backup)
	fmt.Fprintln(out, "note: rpcv1 environment variables were read from this shell. If the service sets "+
		"others (systemd EnvironmentFile, a pod spec), check the converted file against them.")
	for _, w := range res.Warnings {
		fmt.Fprintln(out, "warning: "+w)
	}
	fmt.Fprintln(out, dataWarning("restore "+backup+" and drop --"+StorageEngineFlag+"="+EngineTiered))
	fmt.Fprintf(out, "Next: start with --%s=%s --%s %s\n", StorageEngineFlag, EngineTiered, ConfigPathFlag, path)
	return nil
}

// upgradeTarget is the config to upgrade: the argument (or upgrade's own
// --config-path), else the config path environment variables. In rpcv1 mode the root's rpcv1
// flags reach this command too; upgrade reads only the file and the
// environment, so any other set rpcv1 flag is an error rather than dropped.
func (e *Entry) upgradeTarget(cmd *cobra.Command, args []string) (string, error) {
	var ignored []string
	cmd.InheritedFlags().VisitAll(func(f *pflag.Flag) {
		if !f.Changed {
			return
		}
		if f.Name != StorageEngineFlag {
			ignored = append(ignored, "--"+f.Name)
		}
	})
	if len(ignored) > 0 {
		return "", fmt.Errorf("upgrade reads the rpcv1 config file and environment, not rpcv1 flags; "+
			"move %v into the file first", ignored)
	}
	path := e.upgradePath(args)
	if path == "" {
		return "", errors.New("name the rpcv1 config to upgrade: `stellar-rpc upgrade config.toml`, or set " +
			ConfigPathEnv)
	}
	return path, nil
}

// upgradable checks the file can be rewritten in place and reports whether
// it is an rpcv1 config.
func upgradable(path string) (fs.FileInfo, bool, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, false, err
	}
	if info.Mode()&fs.ModeSymlink != 0 {
		return nil, false, fmt.Errorf("%s is a symlink (as a mounted Kubernetes ConfigMap is), so it cannot be "+
			"replaced in place. Start rpcv2 with --%s to convert it in memory, and commit the config it prints",
			path, UpgradeConfigFlag)
	}
	v1, err := isRPCv1File(path)
	return info, v1, err
}

// rewriteWithBackup copies path to backup, then replaces path with data. The
// backup is written first, so a failed rewrite leaves the original in place;
// the backup is then removed, so a retry does not need --force.
func rewriteWithBackup(path, backup string, data []byte, info fs.FileInfo) error {
	original, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := writeAtomic(backup, original, info); err != nil {
		return fmt.Errorf("write %s: %w", backup, err)
	}
	if err := writeAtomic(path, data, info); err != nil {
		_ = os.Remove(backup)
		return fmt.Errorf("write %s (the original is unchanged): %w", path, err)
	}
	return nil
}

// upgradePath is the config named on the command line, else the config path
// environment variables in the order rpcv1 reads them.
func (e *Entry) upgradePath(args []string) string {
	if len(args) == 1 {
		return args[0]
	}
	for _, key := range []string{ConfigPathEnv, legacyConfigPathEnv} {
		if v, ok := e.LookupEnv(key); ok && v != "" {
			return v
		}
	}
	return ""
}

// writeAtomic replaces path with data through a temp file in the same
// directory, so a crash leaves either the old file or the new one. The new
// file takes like's permissions and owner, so running as root does not leave
// a config the service user cannot read.
func writeAtomic(path string, data []byte, like fs.FileInfo) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name()) // a no-op once renamed
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmp.Name(), like.Mode().Perm()); err != nil {
		return err
	}
	if err := chownLike(tmp.Name(), like); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// dataWarning tells the operator what the first rpcv2 start does to data, and
// how to go back to rpcv1.
func dataWarning(rollback string) string {
	return "warning: rpcv2 keeps its own data: the first start builds a new store under [storage].data_path " +
		"and backfills it, so it is not ready right away. rpcv1's data is left untouched. To go back to rpcv1, " +
		rollback + "."
}
