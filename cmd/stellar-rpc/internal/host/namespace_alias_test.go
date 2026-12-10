package host

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	oldRequestsName = "soroban_rpc_json_rpc_requests_total"
	newRequestsName = "stellar_rpc_json_rpc_requests_total"
)

func scrape(t *testing.T, g prometheus.Gatherer) string {
	t.Helper()
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil)
	promhttp.HandlerFor(g, promhttp.HandlerOpts{}).ServeHTTP(recorder, request)
	require.Equal(t, http.StatusOK, recorder.Code)
	return recorder.Body.String()
}

func familyNames(t *testing.T, g prometheus.Gatherer) []string {
	t.Helper()
	families, err := g.Gather()
	require.NoError(t, err)
	names := make([]string, 0, len(families))
	for _, family := range families {
		names = append(names, family.GetName())
	}
	return names
}

func TestAliasStellarNamespace(t *testing.T) {
	registry := prometheus.NewRegistry()
	requests := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: PrometheusNamespace, Subsystem: "json_rpc", Name: "requests_total", Help: "requests",
	}, []string{"endpoint"})
	other := prometheus.NewGauge(prometheus.GaugeOpts{Name: "go_fake_goroutines", Help: "other"})
	// The old namespace without the separator is a different name.
	lookalike := prometheus.NewGauge(prometheus.GaugeOpts{Name: PrometheusNamespace + "x_gauge", Help: "lookalike"})
	registry.MustRegister(requests, other, lookalike)
	requests.WithLabelValues("getHealth").Add(3)

	aliased := AliasStellarNamespace(registry)
	assert.Equal(t, []string{
		"go_fake_goroutines",
		oldRequestsName,
		"soroban_rpcx_gauge",
		newRequestsName,
	}, familyNames(t, aliased))

	// The exposition has both names with the same help, type and value.
	body := scrape(t, aliased)
	for _, name := range []string{oldRequestsName, newRequestsName} {
		assert.Contains(t, body, "# HELP "+name+" requests\n")
		assert.Contains(t, body, "# TYPE "+name+" counter\n")
		assert.Contains(t, body, name+`{endpoint="getHealth"} 3`+"\n")
	}

	// A later scrape reads the collector again.
	requests.WithLabelValues("getHealth").Inc()
	body = scrape(t, aliased)
	assert.Contains(t, body, oldRequestsName+`{endpoint="getHealth"} 4`+"\n")
	assert.Contains(t, body, newRequestsName+`{endpoint="getHealth"} 4`+"\n")
}

// A family that already has the alias name is served as it is, and /metrics
// stays up.
func TestAliasStellarNamespace_NameTaken(t *testing.T) {
	registry := prometheus.NewRegistry()
	oldGauge := prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: PrometheusNamespace, Name: "latest_ledger", Help: "old",
	})
	newGauge := prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: StellarPrometheusNamespace, Name: "latest_ledger", Help: "new",
	})
	registry.MustRegister(oldGauge, newGauge)
	oldGauge.Set(1)
	newGauge.Set(2)

	aliased := AliasStellarNamespace(registry)
	assert.Equal(t, []string{"soroban_rpc_latest_ledger", "stellar_rpc_latest_ledger"}, familyNames(t, aliased))

	body := scrape(t, aliased)
	assert.Contains(t, body, "soroban_rpc_latest_ledger 1\n")
	assert.Contains(t, body, "stellar_rpc_latest_ledger 2\n")
}

// A family named after a series of an aliased histogram or summary blocks the
// alias, in the two directions.
func TestAliasStellarNamespace_SeriesNameTaken(t *testing.T) {
	registry := prometheus.NewRegistry()
	registry.MustRegister(
		prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: PrometheusNamespace, Name: "duration_seconds", Help: "old histogram",
		}),
		prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: StellarPrometheusNamespace, Name: "duration_seconds_count", Help: "new gauge",
		}),
		prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: PrometheusNamespace, Name: "size_bytes_sum", Help: "old gauge",
		}),
		prometheus.NewSummary(prometheus.SummaryOpts{
			Namespace: StellarPrometheusNamespace, Name: "size_bytes", Help: "new summary",
		}),
	)

	aliased := AliasStellarNamespace(registry)
	assert.Equal(t, []string{
		"soroban_rpc_duration_seconds",
		"soroban_rpc_size_bytes_sum",
		"stellar_rpc_duration_seconds_count",
		"stellar_rpc_size_bytes",
	}, familyNames(t, aliased))
	scrape(t, aliased)
}
