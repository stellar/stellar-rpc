package host

import (
	"slices"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// AliasStellarNamespace returns a gatherer that serves every metric family of
// inner, and serves each family under PrometheusNamespace a second time under
// StellarPrometheusNamespace. Both names read the same collector, so their
// values are always equal.
//
// The exception is a family that inner already registers under the second
// name. That family is served as it is, the old family gets no second name,
// and the two names then read different collectors (see Gather).
//
// rpcv1 uses it while operators move their dashboards to the stellar_rpc
// names. After that, PrometheusNamespace takes the stellar_rpc value and this
// gatherer goes away.
func AliasStellarNamespace(inner prometheus.Gatherer) prometheus.Gatherer {
	return namespaceAlias{inner: inner}
}

type namespaceAlias struct {
	inner prometheus.Gatherer
}

// Gather skips an alias when inner already serves a series with one of the
// alias's series names. The family of inner is the one served: two series
// with one name are not a valid exposition.
func (a namespaceAlias) Gather() ([]*dto.MetricFamily, error) {
	families, err := a.inner.Gather()

	taken := make(map[string]struct{}, len(families))
	for _, family := range families {
		for _, name := range seriesNames(family.GetName(), family.GetType()) {
			taken[name] = struct{}{}
		}
	}

	out := make([]*dto.MetricFamily, 0, 2*len(families))
	for _, family := range families {
		out = append(out, family)
		rest, ok := strings.CutPrefix(family.GetName(), PrometheusNamespace+"_")
		if !ok {
			continue
		}
		alias := StellarPrometheusNamespace + "_" + rest
		if slices.ContainsFunc(seriesNames(alias, family.GetType()), func(name string) bool {
			_, ok := taken[name]
			return ok
		}) {
			continue
		}
		out = append(out, &dto.MetricFamily{
			Name:   &alias,
			Help:   family.Help,
			Type:   family.Type,
			Metric: family.GetMetric(),
			Unit:   family.Unit,
		})
	}
	slices.SortFunc(out, func(x, y *dto.MetricFamily) int {
		return strings.Compare(x.GetName(), y.GetName())
	})
	return out, err
}

// seriesNames returns the series names a family has in the text exposition:
// its own name, and the suffixed names of a histogram or summary.
func seriesNames(family string, kind dto.MetricType) []string {
	switch kind {
	case dto.MetricType_SUMMARY:
		return []string{family, family + "_sum", family + "_count"}
	case dto.MetricType_HISTOGRAM, dto.MetricType_GAUGE_HISTOGRAM:
		return []string{family, family + "_sum", family + "_count", family + "_bucket"}
	case dto.MetricType_COUNTER, dto.MetricType_GAUGE, dto.MetricType_UNTYPED:
		return []string{family}
	default:
		return []string{family}
	}
}
