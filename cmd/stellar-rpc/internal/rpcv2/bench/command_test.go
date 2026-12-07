package bench

import (
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// TestNewCommand builds the full command tree — executing every markRequired
// call, whose panic on a bad flag name this test exists to catch (main.go
// calls NewCommand unconditionally at startup) — and pins each subcommand's
// required flags.
func TestNewCommand(t *testing.T) {
	root := NewCommand()
	require.Equal(t, "bench", root.Use)
	cmd, _, err := root.Find([]string{"ingest"})
	require.NoError(t, err)
	require.Equal(t, "ingest", cmd.Use)

	requiredBySubcommand := map[string][]string{
		"cold":    {"start-chunk"},
		"hot":     {"start-chunk"},
		"freeze":  {"hot-dir", "chunk", "cold-out-dir"},
		"txindex": {"bin-dir", "index-out"},
	}
	subs := make(map[string]*cobra.Command, len(cmd.Commands()))
	for _, sub := range cmd.Commands() {
		subs[sub.Use] = sub
	}
	for name, flags := range requiredBySubcommand {
		sub := subs[name]
		require.NotNil(t, sub, "subcommand %q missing", name)
		for _, fn := range flags {
			f := sub.Flags().Lookup(fn)
			require.NotNil(t, f, "%s: flag --%s missing", name, fn)
			require.Contains(t, f.Annotations, cobra.BashCompOneRequiredFlag,
				"%s: flag --%s not marked required", name, fn)
		}
	}

	query, _, err := root.Find([]string{"query"})
	require.NoError(t, err)
	require.Equal(t, "query", query.Use)
	require.NotNil(t, query.Flags().Lookup("data-dir"), "query: flag --data-dir missing")
	require.NotNil(t, query.Flags().Lookup(storageConfigFlag), "query: flag --storage-config missing")
}
