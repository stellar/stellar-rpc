package integrationtest

import (
	"io"
	"net/http"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/integrationtest/infrastructure"
)

// TestMetricsNoOldNamespace checks that rpcv2, with its real handlers, serves
// its metrics under stellar_rpc only.
func TestMetricsNoOldNamespace(t *testing.T) {
	test := infrastructure.NewTest(t, &infrastructure.TestConfig{ApplyLimits: infrastructure.SkipLimitsUpgrade()})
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

	// The harness called the daemon to wait for it, so the request metrics
	// are on the page.
	assert.Contains(t, string(body), "stellar_rpc_json_rpc_request_duration_seconds_count{")
	assert.Contains(t, string(body), "stellar_rpc_network_")
	assert.NotContains(t, string(body), "soroban_rpc_")
}
