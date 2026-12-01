package rpcv2

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/limits"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/catalog"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/config"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
)

// validateConfig is the config gate run before the daemon's run loop: (1) form-validate,
// (2) on restart confirm earliest_ledger unchanged, (3) on first start resolve and
// pin it. On success it returns the pinned, chunk-aligned earliest_ledger so the
// caller binds the retention floor from the validated path instead of re-reading it.
func validateConfig(
	ctx context.Context,
	cfg config.Config,
	cat *catalog.Catalog,
	tip tipSource,
) (uint32, error) {
	if cat == nil {
		return 0, errors.New("validateConfig requires a non-nil Catalog")
	}

	// --- 1. Form validation (runDaemonWith already ran this right after config
	// load; re-run so validateConfig stays a complete gate on its own). ---
	if err := validateForm(cfg); err != nil {
		return 0, err
	}

	earliestStored, earliestPinned, err := cat.EarliestLedger()
	if err != nil {
		return 0, fmt.Errorf("read earliest_ledger pin: %w", err)
	}

	if earliestPinned {
		// --- 2. Restart: confirm earliest_ledger unchanged. ---
		if err := confirmEarliestUnchanged(string(cfg.History.EarliestLedger), earliestStored); err != nil {
			return 0, err
		}
		return earliestStored, nil
	}

	// --- 3. First start: resolve, then pin earliest_ledger. ---
	if err := refuseDataWithoutCatalog(cat.Layout()); err != nil {
		return 0, err
	}
	earliest, err := resolveEarliestFirstStart(ctx, string(cfg.History.EarliestLedger), tip)
	if err != nil {
		return 0, err
	}
	if err := cat.PinEarliestLedger(earliest); err != nil {
		return 0, fmt.Errorf("pin earliest ledger (earliest=%d): %w", earliest, err)
	}
	return earliest, nil
}

// refuseDataWithoutCatalog fails a first start whose ledgers root holds a ledger
// pack or whose hot roots hold a hot DB, which is what an unmounted catalog
// volume looks like. Only RPC's own file names count.
func refuseDataWithoutCatalog(layout geometry.Layout) error {
	roots := layout.Roots()
	for root, pattern := range map[string]string{roots.Ledgers: "*/*.pack", roots.Hot: "[0-9]*", roots.HotWAL: "[0-9]*"} {
		if found, _ := fs.Glob(os.DirFS(root), pattern); len(found) > 0 {
			return fmt.Errorf("the catalog at %s is new, but %s is from an earlier start: "+
				"mount the catalog's volume, or empty the data roots to start over",
				layout.CatalogPath(), filepath.Join(root, found[0]))
		}
	}
	return nil
}

// validateForm runs every check that needs only the parsed config — no catalog,
// no backend, no filesystem. It runs AFTER WithDefaults (pointers non-nil) and
// BEFORE the daemon opens anything, so a malformed config is rejected without
// side effects.
// ValidateForm runs the stateless config checks validateConfig starts with:
// no catalog, no backend, no filesystem. The rpcv1 config converter uses it to
// check its output before anything runs on it.
func ValidateForm(cfg config.Config) error { return validateForm(cfg) }

func validateForm(cfg config.Config) error {
	if workers := deref(cfg.Backfill.WorkerCount); workers < 1 {
		return fmt.Errorf("[backfill].worker_count must be >= 1 (got %d) — a zero pool deadlocks executePlan", workers)
	}
	if indexWorkers := deref(cfg.Backfill.TxhashIndexWorkerCount); indexWorkers < 1 {
		return fmt.Errorf("[backfill].txhash_index_worker_count must be >= 1 (got %d)", indexWorkers)
	}
	if retries := deref(cfg.Backfill.RetryLimit); retries < 0 {
		return fmt.Errorf("[backfill].retry_limit must be >= 0 (got %d) — 0 means run once, no retry", retries)
	}
	// log.format silently means text unless it is exactly "json", so reject any
	// other value rather than let a typo drop the operator to text logging. Empty is
	// the unset sentinel WithDefaults resolves to text, so it is not a typo.
	if f := cfg.Log.Format; f != "" && f != config.DefaultLogFormat && f != config.LogFormatJSON {
		return fmt.Errorf("log.format must be %q or %q; got %q",
			config.DefaultLogFormat, config.LogFormatJSON, f)
	}
	// Form-validate here so validateConfig's numeric path can't hit
	// chunk.IDFromLedger's sub-genesis panic.
	if err := validateEarliestForm(string(cfg.History.EarliestLedger)); err != nil {
		return err
	}
	if w := deref(cfg.History.RetentionWindow); w > config.MaxRetentionWindow {
		return fmt.Errorf("[history].retention_window is %d; the most it can be is %d", w, config.MaxRetentionWindow)
	}
	if err := validateCaptiveCore(cfg.CaptiveCore); err != nil {
		return err
	}
	if err := validateSimulation(cfg.Service.Methods.SimulateTransaction); err != nil {
		return err
	}
	return validateService(cfg.Service)
}

// The [captive_core] core-HTTP key names, spelled once: validateCaptiveCore and
// newCaptiveCoreOpeners both name them in errors. They mirror the toml tags on
// config.CaptiveCoreConfig.
const (
	keyCoreHTTPPort             = "http_port"
	keyCoreHTTPQueryPort        = "http_query_port"
	keyCoreQueryThreadPoolSize  = "http_query_thread_pool_size"
	keyCoreQuerySnapshotLedgers = "http_query_snapshot_ledgers"
)

// validateCaptiveCore form-validates the [captive_core] captive-core HTTP settings.
// It runs after WithDefaults, so every pointer is non-nil.
//
// The four counts are uint here but 16-bit fields in core's toml, so each is
// range-checked to fail as a config error rather than inside core.
func validateCaptiveCore(ing config.CaptiveCoreConfig) error {
	preset, ok := config.LookupNetwork(ing.Network)
	if ing.Network != "" && !ok {
		return fmt.Errorf("[captive_core].network must be %q (or %q), %q, %q or %q; got %q",
			config.NetworkMainnet, config.NetworkPubnet, config.NetworkTestnet, config.NetworkFuturenet,
			config.NetworkStandalone, ing.Network)
	}
	// v1's rule: a network preset and different archive URLs contradict each
	// other, so neither silently wins.
	if len(preset.HistoryArchiveURLs) > 0 && len(ing.HistoryArchiveURLs) > 0 &&
		!config.SameArchiveURLs(preset.HistoryArchiveURLs, ing.HistoryArchiveURLs) {
		return fmt.Errorf("[captive_core].network = %q sets the history archives; "+
			"remove [captive_core].history_archive_urls, or remove network and set config_path", ing.Network)
	}
	// Both ports must be usable. v1 read port 0 as "don't run core's HTTP
	// server"; v2 always serves sendTransaction off the admin port and
	// getLedgerEntries off the query port, so 0 is a broken deployment, not a mode.
	ports := []struct {
		name string
		v    uint
	}{
		{keyCoreHTTPPort, *ing.HTTPPort},
		{keyCoreHTTPQueryPort, *ing.HTTPQueryPort},
		{keyCoreQueryThreadPoolSize, *ing.HTTPQueryThreadPoolSize},
		{keyCoreQuerySnapshotLedgers, *ing.HTTPQuerySnapshotLedgers},
	}
	for _, p := range ports {
		if p.v < 1 || p.v > config.MaxPort {
			return fmt.Errorf("[captive_core].%s must be between 1 and %d (got %d)", p.name, config.MaxPort, p.v)
		}
	}
	if *ing.HTTPPort == *ing.HTTPQueryPort {
		return fmt.Errorf("[captive_core].http_port and http_query_port are both %d — "+
			"core runs two servers and cannot bind one port twice", *ing.HTTPPort)
	}
	if *ing.Timeout < minConfiguredDuration {
		return fmt.Errorf("[captive_core].timeout is %v — durations below 1ms are rejected; "+
			"a bare TOML integer parses as nanoseconds, write a string like \"2s\"", *ing.Timeout)
	}
	return validateCoreURL(ing.URL, *ing.HTTPPort)
}

// validateCoreURL form-validates [captive_core].url against the admin port the
// captive core will bind. A bad [captive_core].url otherwise fails per request, while the
// daemon reports healthy. The easy mistake is omitting the scheme
// ("core.internal:11626").
func validateCoreURL(coreURL string, adminPort uint) error {
	u, err := url.Parse(coreURL)
	switch {
	case err != nil:
		return fmt.Errorf("[captive_core].url %q is not a URL: %w", coreURL, err)
	case u.Scheme != "http" && u.Scheme != "https":
		return fmt.Errorf("[captive_core].url %q must start with http:// or https://", coreURL)
	case u.Host == "":
		return fmt.Errorf("[captive_core].url %q names no host", coreURL)
	}
	// url.Parse only checks that an explicit port is numeric, so a port past
	// 65535 parses fine here and fails at dial time on every submission.
	if p := u.Port(); p != "" {
		if n, err := strconv.Atoi(p); err != nil || n < 1 || n > int(config.MaxPort) {
			return fmt.Errorf("[captive_core].url %q has port %s — ports run 1 to %d",
				coreURL, p, config.MaxPort)
		}
	}
	// This daemon starts the core it submits to, and that core binds
	// http_port, so a local [captive_core].url on any other port reaches something
	// else — often a second daemon's captive core, which would accept the
	// transaction — with neither startup nor getHealth reporting a problem. A
	// non-local [captive_core].url is left alone: that is the reason to set it at all.
	if isLoopbackHost(u.Hostname()) {
		if u.Scheme == "https" {
			return fmt.Errorf("[captive_core].url %q is https to this host, but the captive core "+
				"this daemon starts serves plain HTTP — every submission would fail its TLS handshake. "+
				"Use http://, or a non-local address if core's admin server really is elsewhere",
				coreURL)
		}
		if u.Port() != strconv.FormatUint(uint64(adminPort), 10) {
			return fmt.Errorf("[captive_core].url %q points at this host but not at %s (%d) — "+
				"the captive core this daemon starts listens on that port. Leave [captive_core].url unset to "+
				"derive it, or give it a non-local address if core's admin server really is elsewhere",
				coreURL, keyCoreHTTPPort, adminPort)
		}
	}
	return nil
}

// isLoopbackHost reports whether host refers to this machine. url.URL.Hostname
// has already stripped an IPv6 literal's brackets, so "[::1]" arrives as "::1".
// DNS names are case-insensitive and may carry a trailing root dot, so
// "LOCALHOST" and "localhost." count too.
func isLoopbackHost(host string) bool {
	if strings.EqualFold(strings.TrimSuffix(host, "."), "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// minConfiguredDuration guards go-toml v1's nanosecond trap: a bare integer
// duration decodes as NANOSECONDS (max_execution_duration = 10 → 10ns), so any
// configured duration under 1ms is a near-certain typo for the string form
// ("10s"). Zero is rejected by the same check — a zero execution budget or
// warning threshold is never intended.
const minConfiguredDuration = time.Millisecond

// validateByteLimits checks the [service] byte caps: the conversion cap is
// set, and the total, when set, is at least each of the other two.
func validateByteLimits(svc config.ServiceConfig) error {
	if *svc.MaxJSONConversionBytes < 1 {
		return errors.New("[service].max_json_conversion_bytes must be >= 1")
	}
	total := *svc.MaxTotalResponseBytes
	if total > 0 && total < max(*svc.MaxResponseBytes, *svc.MaxJSONConversionBytes) {
		return errors.New("[service].max_total_response_bytes must be >= max_response_bytes and max_json_conversion_bytes")
	}
	return nil
}

// validateService form-validates the [service] section. It runs AFTER
// WithDefaults, so every pointer is non-nil and the checks cover all three
// tiers of the methods cascade (an explicit zero at any tier lands here).
func validateService(svc config.ServiceConfig) error {
	if *svc.RequestBacklogGlobalQueueLimit < 1 {
		return errors.New("[service].request_backlog_global_queue_limit must be >= 1")
	}
	if *svc.MaxRequestBatchSize < 1 {
		return errors.New("[service].max_request_batch_size must be >= 1")
	}
	if err := validateByteLimits(svc); err != nil {
		return err
	}
	durations := []struct {
		name string
		d    time.Duration
	}{
		{"[service].max_request_execution_duration", *svc.MaxRequestExecutionDuration},
		{"[service].request_execution_warning_threshold", *svc.RequestExecutionWarningThreshold},
		{"[service.methods.getHealth].max_healthy_ledger_latency", *svc.Methods.GetHealth.MaxHealthyLedgerLatency},
	}
	m := svc.Methods
	if m.QueueLimit != nil && *m.QueueLimit < 1 {
		return errors.New("[service.methods].queue_limit must be >= 1")
	}
	if m.MaxExecutionDuration != nil {
		durations = append(durations, struct {
			name string
			d    time.Duration
		}{"[service.methods].max_execution_duration", *m.MaxExecutionDuration})
	}

	methods := []struct {
		name  string
		queue uint
		dur   time.Duration
	}{
		{"getHealth", *m.GetHealth.QueueLimit, *m.GetHealth.MaxExecutionDuration},
		{"getNetwork", *m.GetNetwork.QueueLimit, *m.GetNetwork.MaxExecutionDuration},
		{"getVersionInfo", *m.GetVersionInfo.QueueLimit, *m.GetVersionInfo.MaxExecutionDuration},
		{"getLatestLedger", *m.GetLatestLedger.QueueLimit, *m.GetLatestLedger.MaxExecutionDuration},
		{"getTransaction", *m.GetTransaction.QueueLimit, *m.GetTransaction.MaxExecutionDuration},
		{"getTransactions", *m.GetTransactions.QueueLimit, *m.GetTransactions.MaxExecutionDuration},
		{"getLedgers", *m.GetLedgers.QueueLimit, *m.GetLedgers.MaxExecutionDuration},
		{"getEvents", *m.GetEvents.QueueLimit, *m.GetEvents.MaxExecutionDuration},
		{"queryEvents", *m.QueryEvents.QueueLimit, *m.QueryEvents.MaxExecutionDuration},
		{"getFeeStats", *m.GetFeeStats.QueueLimit, *m.GetFeeStats.MaxExecutionDuration},
		{"sendTransaction", *m.SendTransaction.QueueLimit, *m.SendTransaction.MaxExecutionDuration},
		{"simulateTransaction", *m.SimulateTransaction.QueueLimit, *m.SimulateTransaction.MaxExecutionDuration},
		{"getLedgerEntries", *m.GetLedgerEntries.QueueLimit, *m.GetLedgerEntries.MaxExecutionDuration},
	}
	for _, mm := range methods {
		if mm.queue < 1 {
			return fmt.Errorf("[service.methods.%s].queue_limit must be >= 1", mm.name)
		}
		durations = append(durations, struct {
			name string
			d    time.Duration
		}{"[service.methods." + mm.name + "].max_execution_duration", mm.dur})
	}
	for _, dd := range durations {
		if dd.d < minConfiguredDuration {
			return fmt.Errorf("%s is %v — durations below 1ms are rejected; "+
				"a bare TOML integer parses as nanoseconds, write a string like \"10s\"", dd.name, dd.d)
		}
	}

	if err := validatePaginatedMethods(m); err != nil {
		return err
	}
	if err := validateQueryEvents(m.QueryEvents); err != nil {
		return err
	}
	return validateFeeWindows(svc.Methods.GetFeeStats)
}

// validateSimulation form-validates simulateTransaction's worker pool. Zero
// workers means nothing picks requests up; a zero queue means the pool is full
// from the start.
// Either rejects every simulateTransaction.
func validateSimulation(p config.SimulateTransactionMethodConfig) error {
	if *p.WorkerCount < 1 {
		return errors.New("[service.methods.simulateTransaction].worker_count must be >= 1")
	}
	if *p.WorkerQueueSize < 1 {
		return errors.New("[service.methods.simulateTransaction].worker_queue_size must be >= 1")
	}
	return limits.ValidateSimulationMemoryLimit(
		"[service.methods.simulateTransaction].memory_limit", uint64(*p.MemoryLimit))
}

func validatePaginatedMethods(m config.MethodsConfig) error {
	paginated := []struct {
		name string
		p    config.PaginatedMethodConfig
	}{
		{"getTransactions", m.GetTransactions},
		{"getLedgers", m.GetLedgers},
		{"getEvents", m.GetEvents},
		{"queryEvents", m.QueryEvents.PaginatedMethodConfig},
	}
	for _, pp := range paginated {
		if *pp.p.MaxLimit < 1 {
			return fmt.Errorf("[service.methods.%s].max_limit must be >= 1", pp.name)
		}
		if *pp.p.DefaultLimit < 1 {
			return fmt.Errorf("[service.methods.%s].default_limit must be >= 1", pp.name)
		}
		if *pp.p.DefaultLimit > *pp.p.MaxLimit {
			return fmt.Errorf("[service.methods.%s].default_limit (%d) cannot exceed max_limit (%d)",
				pp.name, *pp.p.DefaultLimit, *pp.p.MaxLimit)
		}
	}
	return nil
}

// validateQueryEvents form-validates the queryEvents knobs. The spec fixes
// the largest limit a client may ask for, so an operator can lower it but
// not raise it. That bound also holds default_limit down,
// which validation otherwise only requires to be <= max.
func validateQueryEvents(e config.QueryEventsMethodConfig) error {
	if *e.TermBudget < 1 {
		return errors.New("[service.methods.queryEvents].term_budget must be >= 1")
	}
	if *e.MaxLimit > protocol.QueryEventsMaxLimit {
		return fmt.Errorf("[service.methods.queryEvents].max_limit (%d) cannot exceed %d",
			*e.MaxLimit, protocol.QueryEventsMaxLimit)
	}
	return nil
}

func validateFeeWindows(fs config.FeeStatsMethodConfig) error {
	feeWindows := []struct {
		name string
		v    uint32
	}{
		{"[service.methods.getFeeStats].classic_retention_window", *fs.ClassicRetentionWindow},
		{"[service.methods.getFeeStats].soroban_retention_window", *fs.SorobanRetentionWindow},
	}
	for _, fw := range feeWindows {
		if fw.v < 1 {
			return fmt.Errorf("%s must be >= 1", fw.name)
		}
		if err := limits.ValidateFeeStatsRetentionWindow(fw.name, fw.v); err != nil {
			return err
		}
	}
	return nil
}

// confirmEarliestUnchanged enforces earliest_ledger's restart immutability: genesis or
// a numeric value must equal the stored pin, while "now" is a no-op that keeps the
// pinned floor. The tip is not re-sampled — backfill's max(tip,lastCommitted) handles lag.
func confirmEarliestUnchanged(configured string, stored uint32) error {
	if configured == config.EarliestNow {
		return nil
	}
	want := uint32(chunk.FirstLedgerSeq)
	if configured != config.EarliestGenesis {
		// The pin holds the rounded value, so compare rounded: restarting with
		// the same unaligned number must not look like a change.
		want = chunkStart(mustParseUint32(configured))
	}
	if want != stored {
		return fmt.Errorf("earliest_ledger changed: stored=%d, config=%q. "+
			"Wipe the data directory to change earliest_ledger (or use the future "+
			"set-earliest-ledger admin command)", stored, configured)
	}
	return nil
}

// validateEarliestForm checks the static form of earliest_ledger ("genesis",
// "now", or a decimal ledger >= genesis, rounded down later); it does not resolve "now"
// or check a numeric floor against the tip (first-start-only work).
func validateEarliestForm(earliest string) error {
	if earliest == config.EarliestGenesis || earliest == config.EarliestNow {
		return nil
	}
	n, err := strconv.ParseUint(earliest, 10, 32)
	if err != nil || uint32(n) < chunk.FirstLedgerSeq {
		return fmt.Errorf("[history].earliest_ledger must be %q, %q, or a ledger number >= %d; got %q",
			config.EarliestGenesis, config.EarliestNow, chunk.FirstLedgerSeq, earliest)
	}
	return nil
}

// resolveEarliestFirstStart turns the form-validated earliest_ledger into the
// chunk-aligned ledger to pin on first start. Genesis needs no tip; "now" and a
// numeric floor each require a reachable backend so neither pins a future floor.
// tip is the backend's raw frontier query; the retry policy is applied here.
func resolveEarliestFirstStart(
	ctx context.Context, earliest string, tip tipSource,
) (uint32, error) {
	switch earliest {
	case config.EarliestGenesis:
		return chunk.FirstLedgerSeq, nil

	case config.EarliestNow:
		// Resolving "now" requires a tip.
		t, err := sampleTipWithRetry(ctx, tip, defaultTipBackoff, defaultTipMaxAttempts)
		if err != nil {
			return 0, fmt.Errorf("earliest_ledger=%q needs a reachable, ready backend: %w",
				config.EarliestNow, err)
		}
		// chunkFirstLedger(chunkID(tip)) <= tip, so never past the tip.
		return chunk.IDFromLedger(t).FirstLedger(), nil

	default:
		// Numeric: pinned immutably, so it must be checked against a real tip — a
		// floor ahead of the network would become permanent and resume from a future ledger.
		asked := mustParseUint32(earliest)
		t, err := sampleTipWithRetry(ctx, tip, defaultTipBackoff, defaultTipMaxAttempts)
		if err != nil {
			return 0, fmt.Errorf("first start with a numeric earliest_ledger needs a "+
				"reachable, ready backend to validate the floor against the network tip: %w", err)
		}
		if asked > t {
			return 0, fmt.Errorf("earliest_ledger (%d) is past the current network tip (%d); reject",
				asked, t)
		}
		return chunkStart(asked), nil
	}
}

// mustParseUint32 parses a caller-form-validated decimal uint32; a parse failure
// is a programming error, so it panics.
func mustParseUint32(s string) uint32 {
	n, err := strconv.ParseUint(s, 10, 32)
	if err != nil {
		panic(fmt.Sprintf("mustParseUint32(%q): %v (caller must form-validate first)", s, err))
	}
	return uint32(n)
}

// deref returns *p, or the zero value of T when p is nil.
func deref[T any](p *T) T {
	if p == nil {
		var zero T
		return zero
	}
	return *p
}

// chunkStart rounds a ledger down to the first ledger of its chunk, the
// granularity storage works in. ledger must be >= chunk.FirstLedgerSeq.
func chunkStart(ledger uint32) uint32 {
	return chunk.IDFromLedger(ledger).FirstLedger()
}
