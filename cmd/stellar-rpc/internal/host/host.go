package host

import (
	"context"

	"github.com/prometheus/client_golang/prometheus"

	proto "github.com/stellar/go-stellar-sdk/protocols/stellarcore"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// PrometheusNamespace is the old metrics namespace, which the rpcv1 metrics
// use. rpcv1 serves each of these metrics under StellarPrometheusNamespace
// too (see AliasStellarNamespace). A later release removes the soroban_rpc
// names.
const PrometheusNamespace = "soroban_rpc"

// StellarPrometheusNamespace is the namespace of all rpcv2 metrics, of new
// rpcv1 metrics, and of the second name of each old rpcv1 metric.
const StellarPrometheusNamespace = "stellar_rpc"

// Daemon defines the interface that the Daemon would be implementing.
// this would be useful for decoupling purposes, allowing to test components without
// the actual daemon.
type Daemon interface {
	MetricsRegistry() *prometheus.Registry
	MetricsNamespace() string
	CoreClient() CoreClient
	FastCoreClient() FastCoreClient

	// CoreVersion is the version of the stellar-core binary this daemon runs —
	// the first line of `stellar-core version`. It describes the binary, not a
	// running process, so an implementation can answer from the configured path
	// alone. Returns "" if the version is unknown. getVersionInfo is its only
	// consumer.
	CoreVersion() string
}

type CoreClient interface {
	Info(ctx context.Context) (*proto.InfoResponse, error)
	SubmitTransaction(ctx context.Context, txBase64 string) (*proto.TXResponse, error)
}

type FastCoreClient interface {
	GetLedgerEntries(
		ctx context.Context, ledgerSeq uint32, keys ...xdr.LedgerKeyView,
	) (proto.GetLedgerEntryResponse, error)
}
