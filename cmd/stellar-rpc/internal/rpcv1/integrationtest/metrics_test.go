package integrationtest

import (
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/integrationtest/infrastructure"
)

// TestMetricsOldNamespace checks that rpcv1 serves each soroban_rpc metric
// under the stellar_rpc namespace too, with the same labels and value.
func TestMetricsOldNamespace(t *testing.T) {
	test := infrastructure.NewTest(t, &infrastructure.TestConfig{ApplyLimits: infrastructure.SkipLimitsUpgrade()})
	infrastructure.RPCv1Daemon(t, test) // only rpcv1 serves the old names
	metricsURL, err := url.JoinPath(test.GetAdminURL(), "/metrics")
	require.NoError(t, err)

	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, metricsURL, nil)
	require.NoError(t, err)
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	defer response.Body.Close()
	require.Equal(t, http.StatusOK, response.StatusCode)
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)

	const oldPrefix, newPrefix = "soroban_rpc_", "stellar_rpc_"
	lines := map[string]struct{}{}
	for line := range strings.SplitSeq(string(body), "\n") {
		lines[line] = struct{}{}
	}
	// The scrape is one Gather call, so the two names of a series have the
	// same value on it.
	old := 0
	for line := range lines {
		rest, ok := strings.CutPrefix(line, oldPrefix)
		if !ok {
			continue
		}
		old++
		assert.Contains(t, lines, newPrefix+rest)
	}
	assert.Positive(t, old, "rpcv1 must still serve the soroban_rpc names")
	assert.Contains(t, string(body), "# TYPE soroban_rpc_build_info gauge\n")
	assert.Contains(t, string(body), "# TYPE stellar_rpc_build_info gauge\n")
}
