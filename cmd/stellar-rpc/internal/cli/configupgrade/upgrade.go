// Package configupgrade converts an rpcv1 config into the equivalent rpcv2
// config. It backs `stellar-rpc upgrade` and the --upgrade-config startup
// flag.
//
// It is a migration aid for the move from rpcv1 to rpcv2 and is temporary:
// revisit it after rpcv2 reaches GA.
//
// The input is the effective rpcv1 config: the file plus rpcv1's environment
// variables, resolved by rpcv1's own parser so precedence and defaults match
// what an rpcv1 daemon would have run with. rpcv1 command-line flags are not
// read: under --storage-engine=tiered they are not registered at all, so they must move
// into the file or into rpcv2's --section.key flags.
//
// The output sets only what the rpcv1 config set, plus the two values every
// converted config needs: [storage].data_path and [history].retention_window.
// The retention is always written because rpcv1 defaults to seven days and
// rpcv2 to full history; a converted node must not silently start keeping
// everything.
package configupgrade

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/pelletier/go-toml"

	"github.com/stellar/go-stellar-sdk/network"

	v1config "github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv1/config"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2"
	v2config "github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/config"
)

// Result is one conversion.
type Result struct {
	// TOML is the rpcv2 config: a header comment, then only the keys the
	// conversion set.
	TOML []byte
	// Config is TOML decoded, with rpcv2's defaults applied.
	Config v2config.Config
	// Warnings are for the operator: rpcv1 keys rpcv2 has no home for, values
	// that came from the environment, and defaults that differ from rpcv1's.
	Warnings []string
}

// v1ConfigPathEnv is the environment variable rpcv1 reads its config path
// from. The converter sets it itself, so the path given wins.
const v1ConfigPathEnv = "SOROBAN_RPC_CONFIG_PATH"

// Convert converts the rpcv1 config at path. source names the rpcv1 config in
// the output's header (`upgrade` moves it to path.old). lookupEnv is the
// environment rpcv1 would have run with; now dates the header.
func Convert(path, source string, lookupEnv func(string) (string, bool), now time.Time) (Result, error) {
	tree, err := toml.LoadFile(path)
	if err != nil {
		return Result{}, fmt.Errorf("read rpcv1 config %q: %w", path, err)
	}
	// Load twice: once as rpcv1 would run, and once without the environment.
	// A field that differs between the two was set by an environment variable.
	eff, err := loadV1(path, lookupEnv)
	if err != nil {
		return Result{}, err
	}
	noEnv, err := loadV1(path, func(string) (string, bool) { return "", false })
	if err != nil {
		return Result{}, err
	}

	c := converter{tree: tree, eff: eff, noEnv: noEnv, lookupEnv: lookupEnv, out: newDoc()}
	if err := c.convert(); err != nil {
		return Result{}, err
	}

	text := c.out.render(header(source, now, c.defaultNotes))
	cfg, err := v2config.ParseConfig(text)
	if err != nil {
		return Result{}, fmt.Errorf("the converted config does not parse; this is a bug in the converter: %w", err)
	}
	if err := rpcv2.ValidateForm(cfg); err != nil {
		return Result{}, fmt.Errorf("the converted config is not valid in rpcv2: %w. "+
			"A value rpcv1 accepted may be out of range in rpcv2: change it in the rpcv1 config, "+
			"or convert by hand", err)
	}
	return Result{TOML: text, Config: cfg, Warnings: c.warnings}, nil
}

// loadV1 resolves the rpcv1 config at path with rpcv1's own parser.
func loadV1(path string, lookupEnv func(string) (string, bool)) (*v1config.Config, error) {
	// NETWORK makes rpcv1 write its built-in captive-core config to a temp
	// file, once per time it reads NETWORK. The conversion never uses those
	// files, so remove every one this load creates.
	before := tempCoreFiles()
	cfg := &v1config.Config{}
	err := cfg.SetValues(func(key string) (string, bool) {
		if key == v1ConfigPathEnv {
			return path, true
		}
		return lookupEnv(key)
	})
	for f := range tempCoreFiles() {
		if !before[f] {
			_ = os.Remove(f)
		}
	}
	if err != nil {
		if strings.Contains(err.Error(), "unable to create captive core file") {
			return nil, fmt.Errorf("rpcv1 config %q: NETWORK needs a writable temp directory "+
				"(set TMPDIR to one, or replace NETWORK with NETWORK_PASSPHRASE): %w", path, err)
		}
		return nil, fmt.Errorf("rpcv1 config %q: %w", path, err)
	}
	return cfg, nil
}

// tempCoreFiles lists rpcv1's captive-core temp files.
func tempCoreFiles() map[string]bool {
	matches, _ := filepath.Glob(filepath.Join(os.TempDir(), "captiveCoreTemp-*.cfg"))
	out := make(map[string]bool, len(matches))
	for _, m := range matches {
		out[m] = true
	}
	return out
}

func isTempCoreFile(path string) bool {
	return strings.HasPrefix(filepath.Base(path), "captiveCoreTemp-")
}

type converter struct {
	network      string // the rpcv2 network name the config resolved to
	hasLake      bool   // [backfill.datastore] was written
	tree         *toml.Tree
	lookupEnv    func(string) (string, bool)
	eff, noEnv   *v1config.Config
	out          *doc
	warnings     []string
	defaultNotes []string
}

// field is one rpcv1 setting: its TOML key and how to read it.
type field struct {
	key string
	get func(*v1config.Config) string // the value as a TOML literal
}

// set reports whether the rpcv1 config set f, in the file or the environment,
// and notes an environment-set value. rpcv1 matches TOML keys case-sensitively.
func (c *converter) set(f field) bool {
	// The environment first: rpcv1 applies it over the file.
	if c.fromEnv(f) {
		c.warnings = append(c.warnings, envName(f.key)+" came from the environment; it is now in the converted file")
		return true
	}
	return c.tree.Has(f.key)
}

// fromEnv reports whether an environment variable set f. A variable equal to
// rpcv1's default still counts: the operator chose it.
func (c *converter) fromEnv(f field) bool {
	if name := envName(f.key); name != "" {
		if _, ok := c.lookupEnv(name); ok {
			return true
		}
	}
	return f.get(c.eff) != f.get(c.noEnv)
}

// envName is the environment variable rpcv1 reads for the TOML key, or "" for
// the keys rpcv1 reads only from the file.
func envName(key string) string {
	switch {
	case key == "STRICT":
		return "SOROBAN_RPC_CONFIG_STRICT"
	case strings.HasPrefix(key, "REQUEST_BACKLOG_"), strings.HasSuffix(key, "_EXECUTION_DURATION"),
		key == "MAX_REQUEST_BATCH_SIZE", key == "REQUEST_EXECUTION_WARNING_THRESHOLD":
		return ""
	}
	return key
}

// raw is key's value as the operator wrote it, in the environment or the
// file (the environment wins, as in rpcv1), else fallback.
func (c *converter) raw(key, fallback string) string {
	if v, ok := c.envValue(key); ok {
		return v
	}
	if v, ok := c.tree.Get(key).(string); ok {
		return v
	}
	return fallback
}

// envValue is the environment variable rpcv1 reads for key, if it is set.
func (c *converter) envValue(key string) (string, bool) {
	if name := envName(key); name != "" {
		return c.lookupEnv(name)
	}
	return "", false
}

// queueIsAuto reports whether the rpcv1 config set key to 0, rpcv1's "size it
// from this machine".
func (c *converter) queueIsAuto(key string) bool {
	if v, ok := c.envValue(key); ok {
		return v == "0"
	}
	switch v := c.tree.Get(key).(type) {
	case int64:
		return v == 0
	case string:
		return v == "0"
	}
	return false
}

// envSet reports whether the environment variable rpcv1 reads for key is set.
func (c *converter) envSet(key string) bool {
	_, ok := c.envValue(key)
	return ok
}

// setQuietly is set without the environment note, for keys that are dropped.
func (c *converter) setQuietly(f field) bool { return c.tree.Has(f.key) || c.fromEnv(f) }

// copy writes f to table.key when the rpcv1 config set it.
func (c *converter) copy(f field, table, key string) {
	if c.set(f) {
		c.out.put(table, key, f.get(c.eff))
	}
}

func (c *converter) convert() error {
	// [storage] and [history]: always written (see the package doc).
	c.set(field{"DB_PATH", func(v *v1config.Config) string { return v.SQLiteDBPath }})
	c.set(field{"HISTORY_RETENTION_WINDOW", func(v *v1config.Config) string {
		return uintLit(uint64(v.HistoryRetentionWindow))
	}})
	c.out.put("storage", "data_path", tomlString(filepath.Join(filepath.Dir(c.eff.SQLiteDBPath), "data")))
	c.out.put("history", "retention_window", strconv.FormatUint(uint64(c.eff.HistoryRetentionWindow), 10))

	c.convertService()
	c.convertMethods()
	c.convertDatastore()
	if err := c.convertCaptiveCore(); err != nil {
		return err
	}
	c.addPublicLake()
	c.copy(field{"LOG_LEVEL", func(v *v1config.Config) string {
		// logrus spells it "warning"; rpcv2 documents "warn".
		return tomlString(strings.Replace(v.LogLevel.String(), "warning", "warn", 1))
	}}, "log", "level")
	c.copy(field{"LOG_FORMAT", func(v *v1config.Config) string {
		b, _ := v.LogFormat.MarshalText()
		return tomlString(string(b))
	}}, "log", "format")
	c.warnDropped()
	c.noteDefaults()
	return nil
}

func (c *converter) convertService() {
	const svc = "service"
	c.copy(field{"ENDPOINT", func(v *v1config.Config) string { return tomlString(v.Endpoint) }}, svc, "endpoint")
	c.copy(field{"ADMIN_ENDPOINT", func(v *v1config.Config) string { return tomlString(v.AdminEndpoint) }},
		svc, "admin_endpoint")
	c.copy(field{"REQUEST_BACKLOG_GLOBAL_QUEUE_LIMIT", func(v *v1config.Config) string {
		return uintLit(uint64(v.RequestBacklogGlobalQueueLimit))
	}}, svc, "request_backlog_global_queue_limit")
	c.copy(field{"MAX_REQUEST_EXECUTION_DURATION", func(v *v1config.Config) string {
		return durLit(v.MaxRequestExecutionDuration)
	}}, svc, "max_request_execution_duration")
	c.copy(field{"REQUEST_EXECUTION_WARNING_THRESHOLD", func(v *v1config.Config) string {
		return durLit(v.RequestExecutionWarningThreshold)
	}}, svc, "request_execution_warning_threshold")
	c.copy(field{"MAX_REQUEST_BATCH_SIZE", func(v *v1config.Config) string {
		return uintLit(uint64(v.MaxRequestBatchSize))
	}}, svc, "max_request_batch_size")
	// rpcv2 checks the total cap against the other two, so setting one of
	// them carries rpcv1's values for all three.
	c.copyGroup(
		target{field{"MAX_JSON_CONVERSION_BYTES", func(v *v1config.Config) string {
			return bytesLit(uint64(v.MaxJSONConversionBytes))
		}}, svc, "max_json_conversion_bytes"},
		target{field{"MAX_RESPONSE_BYTES", func(v *v1config.Config) string {
			return bytesLit(uint64(v.MaxResponseBytes))
		}}, svc, "max_response_bytes"},
		target{field{"MAX_TOTAL_RESPONSE_BYTES", func(v *v1config.Config) string {
			return bytesLit(v.MaxTotalResponseBytes)
		}}, svc, "max_total_response_bytes"},
	)
}

// target is a field and where it goes in the rpcv2 config.
type target struct {
	f          field
	table, key string
}

// copyGroup writes every field of a group that rpcv2 checks against each
// other once the rpcv1 config set any of them, so a set value is never
// checked against an rpcv2 default it was not chosen for.
func (c *converter) copyGroup(ts ...target) {
	anySet := false
	for _, t := range ts {
		if c.set(t.f) {
			anySet = true
		}
	}
	if !anySet {
		return
	}
	for _, t := range ts {
		c.out.put(t.table, t.key, t.f.get(c.eff))
	}
}

// method maps one rpcv1 per-method key pair to its rpcv2 method table.
type method struct {
	name  string // the rpcv2 table, service.methods.<name>
	queue field
	dur   field
}

func methods() []method {
	m := func(name, v1 string, queue func(*v1config.Config) uint, dur func(*v1config.Config) time.Duration) method {
		return method{
			name: name,
			queue: field{"REQUEST_BACKLOG_" + v1 + "_QUEUE_LIMIT", func(v *v1config.Config) string {
				return uintLit(uint64(queue(v)))
			}},
			dur: field{"MAX_" + v1 + "_EXECUTION_DURATION", func(v *v1config.Config) string {
				return durLit(dur(v))
			}},
		}
	}
	type c = v1config.Config
	return []method{
		m("getFeeStats", "GET_FEE_STATS",
			func(v *c) uint { return v.RequestBacklogGetFeeStatsTransactionQueueLimit },
			func(v *c) time.Duration { return v.MaxGetFeeStatsExecutionDuration }),
		m("getHealth", "GET_HEALTH",
			func(v *c) uint { return v.RequestBacklogGetHealthQueueLimit },
			func(v *c) time.Duration { return v.MaxGetHealthExecutionDuration }),
		m("getNetwork", "GET_NETWORK",
			func(v *c) uint { return v.RequestBacklogGetNetworkQueueLimit },
			func(v *c) time.Duration { return v.MaxGetNetworkExecutionDuration }),
		m("getVersionInfo", "GET_VERSION_INFO",
			func(v *c) uint { return v.RequestBacklogGetVersionInfoQueueLimit },
			func(v *c) time.Duration { return v.MaxGetVersionInfoExecutionDuration }),
		m("getLatestLedger", "GET_LATEST_LEDGER",
			func(v *c) uint { return v.RequestBacklogGetLatestLedgerQueueLimit },
			func(v *c) time.Duration { return v.MaxGetLatestLedgerExecutionDuration }),
		m("getTransaction", "GET_TRANSACTION",
			func(v *c) uint { return v.RequestBacklogGetTransactionQueueLimit },
			func(v *c) time.Duration { return v.MaxGetTransactionExecutionDuration }),
		m("getTransactions", "GET_TRANSACTIONS",
			func(v *c) uint { return v.RequestBacklogGetTransactionsQueueLimit },
			func(v *c) time.Duration { return v.MaxGetTransactionsExecutionDuration }),
		m("getLedgers", "GET_LEDGERS",
			func(v *c) uint { return v.RequestBacklogGetLedgersQueueLimit },
			func(v *c) time.Duration { return v.MaxGetLedgersExecutionDuration }),
		m("getEvents", "GET_EVENTS",
			func(v *c) uint { return v.RequestBacklogGetEventsQueueLimit },
			func(v *c) time.Duration { return v.MaxGetEventsExecutionDuration }),
		m("sendTransaction", "SEND_TRANSACTION",
			func(v *c) uint { return v.RequestBacklogSendTransactionQueueLimit },
			func(v *c) time.Duration { return v.MaxSendTransactionExecutionDuration }),
		m("simulateTransaction", "SIMULATE_TRANSACTION",
			func(v *c) uint { return v.RequestBacklogSimulateTransactionQueueLimit },
			func(v *c) time.Duration { return v.MaxSimulateTransactionExecutionDuration }),
		m("getLedgerEntries", "GET_LEDGER_ENTRIES",
			func(v *c) uint { return v.RequestBacklogGetLedgerEntriesQueueLimit },
			func(v *c) time.Duration { return v.MaxGetLedgerEntriesExecutionDuration }),
	}
}

func (c *converter) convertMethods() {
	for _, m := range methods() {
		t := "service.methods." + m.name
		c.copy(m.queue, t, "queue_limit")
		c.copy(m.dur, t, "max_execution_duration")
	}
	type v = v1config.Config
	const fee = "service.methods.getFeeStats"
	c.copy(field{"CLASSIC_FEE_STATS_RETENTION_WINDOW", func(x *v) string {
		return uintLit(uint64(x.ClassicFeeStatsLedgerRetentionWindow))
	}}, fee, "classic_retention_window")
	c.copy(field{"SOROBAN_FEE_STATS_RETENTION_WINDOW", func(x *v) string {
		return uintLit(uint64(x.SorobanFeeStatsLedgerRetentionWindow))
	}}, fee, "soroban_retention_window")
	c.copy(field{"MAX_HEALTHY_LEDGER_LATENCY", func(x *v) string { return durLit(x.MaxHealthyLedgerLatency) }},
		"service.methods.getHealth", "max_healthy_ledger_latency")
	c.copy(field{"FRIENDBOT_URL", func(x *v) string { return tomlString(x.FriendbotURL) }},
		"service.methods.getNetwork", "friendbot_url")

	for _, p := range []struct {
		v1, method string
		max, def   func(*v) uint
	}{
		{
			"TRANSACTIONS", "getTransactions",
			func(x *v) uint { return x.MaxTransactionsLimit }, func(x *v) uint { return x.DefaultTransactionsLimit },
		},
		{
			"LEDGERS", "getLedgers",
			func(x *v) uint { return x.MaxLedgersLimit }, func(x *v) uint { return x.DefaultLedgersLimit },
		},
		{
			"EVENTS", "getEvents",
			func(x *v) uint { return x.MaxEventsLimit }, func(x *v) uint { return x.DefaultEventsLimit },
		},
	} {
		t := "service.methods." + p.method
		c.copyGroup( // rpcv2 checks default_limit <= max_limit
			target{field{"MAX_" + p.v1 + "_LIMIT", func(x *v) string { return uintLit(uint64(p.max(x))) }}, t, "max_limit"},
			target{
				field{"DEFAULT_" + p.v1 + "_LIMIT", func(x *v) string { return uintLit(uint64(p.def(x))) }},
				t, "default_limit",
			},
		)
	}

	const sim = "service.methods.simulateTransaction"
	c.copy(field{"PREFLIGHT_WORKER_COUNT", func(x *v) string { return uintLit(uint64(x.PreflightWorkerCount)) }},
		sim, "worker_count")
	// rpcv1 reads a queue size of 0 as "size it from this machine", which is
	// also rpcv2's default; writing the computed size would pin this host's.
	queue := field{"PREFLIGHT_WORKER_QUEUE_SIZE", func(x *v) string {
		return uintLit(uint64(x.PreflightWorkerQueueSize))
	}}
	if c.set(queue) && !c.queueIsAuto(queue.key) {
		c.out.put(sim, "worker_queue_size", queue.get(c.eff))
	}
	c.copy(field{"PREFLIGHT_ENABLE_DEBUG", func(x *v) string { return strconv.FormatBool(x.PreflightEnableDebug) }},
		sim, "enable_debug")
	c.copy(field{"PREFLIGHT_SIMULATION_MEMORY_LIMIT", func(x *v) string {
		return bytesLit(x.PreflightSimulationMemoryLimit)
	}}, sim, "memory_limit")
}

// convertDatastore carries an rpcv1 [datastore_config] over to
// [backfill.datastore]. rpcv1 used the lake to serve old ledgers; rpcv2 uses
// it to backfill.
func (c *converter) convertDatastore() {
	if !c.tree.Has("datastore_config") || c.eff.DataStoreConfig.Type == "" {
		return
	}
	ds := c.eff.DataStoreConfig
	c.hasLake = true
	c.out.put("backfill.datastore", "type", tomlString(ds.Type))
	keys := make([]string, 0, len(ds.Params))
	for k := range ds.Params {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		c.out.put("backfill.datastore.params", tomlKey(k), tomlString(ds.Params[k]))
	}
}

// Mainnet's public data lake on AWS (the AWS Open Data registry's
// aws-public-blockchain bucket). Its path is stable, unlike testnet's, which
// moves to a new dated folder on every testnet reset.
const (
	publicLakeBucketPath = "aws-public-blockchain/v1.1/stellar/ledgers/pubnet"
	publicLakeRegion     = "us-east-2"
)

// addPublicLake gives a mainnet config with no lake of its own the public AWS
// lake as [backfill.datastore]. Without a lake, rpcv2 backfills by replaying
// history through captive core, which is far slower; rpcv1 never needed one.
func (c *converter) addPublicLake() {
	if c.hasLake || c.network != v2config.NetworkMainnet {
		return
	}
	c.hasLake = true
	c.out.put("backfill.datastore", "type", tomlString("S3"))
	c.out.put("backfill.datastore.params", "destination_bucket_path", tomlString(publicLakeBucketPath))
	c.out.put("backfill.datastore.params", "region", tomlString(publicLakeRegion))
	c.warnings = append(c.warnings, "added mainnet's public AWS data lake ("+publicLakeBucketPath+
		") as [backfill.datastore], so backfill downloads history instead of replaying it through captive "+
		"core; remove that table to replay instead. On EC2 or EKS without AWS credentials, set "+
		"AWS_EC2_METADATA_DISABLED=true so the SDK reads the public bucket anonymously")
}

// v1Network maps an rpcv1 NETWORK name to rpcv2's.
func v1Network(name string) (string, bool) {
	switch name {
	case "pubnet":
		return v2config.NetworkMainnet, true
	case "testnet":
		return v2config.NetworkTestnet, true
	case "futurenet":
		return v2config.NetworkFuturenet, true
	}
	return "", false
}

// networkByPassphrase maps a well-known passphrase to its rpcv2 network name.
func networkByPassphrase(passphrase string) (string, bool) {
	switch passphrase {
	case network.PublicNetworkPassphrase:
		return v2config.NetworkMainnet, true
	case network.TestNetworkPassphrase:
		return v2config.NetworkTestnet, true
	case network.FutureNetworkPassphrase:
		return v2config.NetworkFuturenet, true
	case v2config.StandaloneNetworkPassphrase:
		return v2config.NetworkStandalone, true
	}
	return "", false
}

// convertCaptiveCore converts the network and the captive-core settings:
//   - rpcv1 NETWORK becomes [captive_core].network ("pubnet" is "mainnet");
//   - else a well-known NETWORK_PASSPHRASE becomes network, and archive URLs
//     equal to that network's are dropped; with other archive URLs the
//     network is left out and config_path plus history_archive_urls carry it;
//   - else the passphrase cannot be expressed, and conversion fails.
func (c *converter) convertCaptiveCore() error {
	const cc = "captive_core"
	type v = v1config.Config
	cfgPath := field{"CAPTIVE_CORE_CONFIG_PATH", func(x *v) string { return tomlString(x.CaptiveCoreConfigPath) }}
	archives := field{"HISTORY_ARCHIVE_URLS", func(x *v) string { return stringsLit(x.HistoryArchiveURLs) }}

	switch {
	case c.eff.Network != "":
		name, ok := v1Network(c.eff.Network)
		if !ok {
			return fmt.Errorf("rpcv1 NETWORK = %q has no rpcv2 equivalent", c.eff.Network)
		}
		c.network = name
		c.set(field{"NETWORK", func(x *v) string { return x.Network }}) // notes an env-set NETWORK
		c.out.put(cc, "network", tomlString(name))
		// With NETWORK, rpcv1 ran whichever captive-core config won its
		// precedence: its temp copy of the built-in config, or a path an
		// environment variable set afterwards. Carry over only a real path.
		switch {
		case c.eff.CaptiveCoreConfigPath != "" && !isTempCoreFile(c.eff.CaptiveCoreConfigPath):
			c.set(cfgPath)
			c.out.put(cc, "config_path", tomlString(c.eff.CaptiveCoreConfigPath))
		case c.tree.Has(cfgPath.key) || c.envSet(cfgPath.key):
			// Not setQuietly: each rpcv1 load writes its own temp file, so
			// the two loads' paths always differ.
			c.warnings = append(c.warnings, "CAPTIVE_CORE_CONFIG_PATH was set, but rpcv1 ran NETWORK's built-in "+
				"config instead; it was left out")
		}
	default:
		if c.eff.NetworkPassphrase == "" {
			return errors.New("the rpcv1 config sets neither NETWORK nor NETWORK_PASSPHRASE in its file or " +
				"environment. rpcv1 command-line flags are not read: move --network or --network-passphrase " +
				"into the file")
		}
		name, ok := networkByPassphrase(c.eff.NetworkPassphrase)
		c.network = name
		if !ok {
			return fmt.Errorf("rpcv1 NETWORK_PASSPHRASE = %q is not mainnet, testnet, futurenet or standalone, "+
				"so rpcv2's [captive_core].network cannot express it; set NETWORK, or convert by hand",
				c.eff.NetworkPassphrase)
		}
		c.set(field{"NETWORK_PASSPHRASE", func(x *v) string { return x.NetworkPassphrase }})
		preset, _ := v2config.LookupNetwork(name)
		custom := len(c.eff.HistoryArchiveURLs) > 0 &&
			!v2config.SameArchiveURLs(c.eff.HistoryArchiveURLs, preset.HistoryArchiveURLs)
		if custom && len(preset.HistoryArchiveURLs) > 0 {
			// rpcv2 rejects a network preset next to other archives, so the
			// config file and the archives carry the network instead.
			c.warnings = append(c.warnings, fmt.Sprintf("HISTORY_ARCHIVE_URLS differ from %s's, so the converted "+
				"config names no network. rpcv2 then reads the passphrase from the captive-core config, so check that "+
				"config_path's file sets NETWORK_PASSPHRASE (rpcv1 did not need it there)", name))
		} else {
			c.out.put(cc, "network", tomlString(name))
		}
		c.copy(cfgPath, cc, "config_path")
		if custom {
			c.copy(archives, cc, "history_archive_urls")
		}
	}

	c.copy(field{"STELLAR_CORE_BINARY_PATH", func(x *v) string { return tomlString(x.StellarCoreBinaryPath) }},
		cc, "binary_path")
	// The path as the operator wrote it: rpcv1 makes it absolute against the
	// working directory, which would pin the converting machine's.
	storage := field{"CAPTIVE_CORE_STORAGE_PATH", func(x *v) string { return tomlString(x.CaptiveCoreStoragePath) }}
	if c.set(storage) {
		c.out.put(cc, "storage_path", tomlString(c.raw(storage.key, c.eff.CaptiveCoreStoragePath)))
	}
	c.copy(field{"STELLAR_CAPTIVE_CORE_HTTP_PORT", func(x *v) string { return uintLit(uint64(x.CaptiveCoreHTTPPort)) }},
		cc, "http_port")
	c.copy(field{"STELLAR_CAPTIVE_CORE_HTTP_QUERY_PORT", func(x *v) string {
		return uintLit(uint64(x.CaptiveCoreHTTPQueryPort))
	}}, cc, "http_query_port")
	c.copy(field{"STELLAR_CAPTIVE_CORE_HTTP_QUERY_THREAD_POOL_SIZE", func(x *v) string {
		return uintLit(uint64(x.CaptiveCoreHTTPQueryThreadPoolSize))
	}}, cc, "http_query_thread_pool_size")
	c.copy(field{"STELLAR_CAPTIVE_CORE_HTTP_QUERY_SNAPSHOT_LEDGERS", func(x *v) string {
		return uintLit(uint64(x.CaptiveCoreHTTPQuerySnapshotLedgers))
	}}, cc, "http_query_snapshot_ledgers")
	c.copy(field{"STELLAR_CORE_URL", func(x *v) string { return tomlString(x.StellarCoreURL) }}, cc, "url")
	c.copy(field{"STELLAR_CORE_TIMEOUT", func(x *v) string { return durLit(x.CoreRequestTimeout) }}, cc, "timeout")
	return nil
}

// warnDropped warns about each rpcv1 setting the config set that rpcv2 has no
// home for. rpcv1 fills defaults for all of them, so only set ones warn.
func (c *converter) warnDropped() {
	type v = v1config.Config
	for _, d := range []struct {
		f      field
		reason string
	}{
		{
			field{"BACKFILL", func(x *v) string { return strconv.FormatBool(x.Backfill) }},
			"rpcv2 always backfills, from [history]",
		},
		{
			field{"CHECKPOINT_FREQUENCY", func(x *v) string { return uintLit(uint64(x.CheckpointFrequency)) }},
			"not configurable in rpcv2",
		},
		{
			field{"INGESTION_TIMEOUT", func(x *v) string { return durLit(x.IngestionTimeout) }},
			"not configurable in rpcv2",
		},
		{
			field{"SERVE_LEDGERS_FROM_DATASTORE", func(x *v) string { return strconv.FormatBool(x.ServeLedgersFromDatastore) }},
			"rpcv2 serves every ledger from its own store",
		},
		{
			field{"STRICT", func(x *v) string { return strconv.FormatBool(x.Strict) }},
			"rpcv2 always rejects unknown keys",
		},
	} {
		if c.setQuietly(d.f) {
			c.warnings = append(c.warnings, fmt.Sprintf("%s is not in rpcv2 (%s); it was left out", d.f.key, d.reason))
		}
	}
	for _, t := range []struct{ path, reason string }{
		{"buffered_storage_backend_config", "rpcv2 tunes the download itself"},
		{"datastore_config.schema", "rpcv2 reads the layout from the lake's manifest"},
		{"ingest_load_test_config", "test-only"},
	} {
		if c.tree.Has(t.path) {
			c.warnings = append(c.warnings, fmt.Sprintf("[%s] is not in rpcv2 (%s); it was left out", t.path, t.reason))
		}
	}
}

// noteDefaults lists the rpcv1 defaults rpcv2 changes, for settings the rpcv1
// config left at their default: rpcv2's value applies to those.
func (c *converter) noteDefaults() {
	type v = v1config.Config
	for _, d := range []struct {
		f    field
		note string
	}{
		{
			field{"MAX_LEDGERS_LIMIT", func(x *v) string { return uintLit(uint64(x.MaxLedgersLimit)) }},
			"getLedgers max_limit is 20 (v1: 200), since each item is a whole ledger",
		},
		{
			field{"DEFAULT_LEDGERS_LIMIT", func(x *v) string { return uintLit(uint64(x.DefaultLedgersLimit)) }},
			"getLedgers default_limit is 5 (v1: 50)",
		},
		{
			field{"MAX_JSON_CONVERSION_BYTES", func(x *v) string { return bytesLit(uint64(x.MaxJSONConversionBytes)) }},
			"max_json_conversion_bytes is 256MiB (v1: 128MiB)",
		},
		{
			field{"MAX_TOTAL_RESPONSE_BYTES", func(x *v) string { return bytesLit(x.MaxTotalResponseBytes) }},
			"max_total_response_bytes is 4GiB (v1: 2GiB)",
		},
	} {
		if !c.tree.Has(d.f.key) && d.f.get(c.eff) == d.f.get(c.noEnv) {
			c.defaultNotes = append(c.defaultNotes, d.note)
		}
	}
}

func header(path string, now time.Time, notes []string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# rpcv2 config, converted from the rpcv1 config %s on %s.\n", path, now.UTC().Format("2006-01-02"))
	b.WriteString("# It sets only what the rpcv1 config set, plus [storage].data_path and\n")
	b.WriteString("# [history].retention_window. Everything else takes rpcv2's default.\n")
	if len(notes) > 0 {
		b.WriteString("#\n# rpcv2 defaults that differ from rpcv1's:\n")
		for _, n := range notes {
			b.WriteString("#   - " + n + "\n")
		}
	}
	return b.String()
}

// ---- the output document: tables in rpcv2's sample-config order ----

// tableOrder is the order tables are written in.
func tableOrder() []string {
	return []string{
		"storage", "history", "service",
		"service.methods.getFeeStats", "service.methods.getHealth", "service.methods.getNetwork",
		"service.methods.getVersionInfo", "service.methods.getLatestLedger", "service.methods.getTransaction",
		"service.methods.getTransactions", "service.methods.getLedgers", "service.methods.getEvents",
		"service.methods.sendTransaction", "service.methods.simulateTransaction", "service.methods.getLedgerEntries",
		"backfill.datastore", "backfill.datastore.params", "captive_core", "log",
	}
}

type doc struct{ tables map[string][][2]string }

func newDoc() *doc { return &doc{tables: map[string][][2]string{}} }

func (d *doc) put(table, key, literal string) {
	if !slices.Contains(tableOrder(), table) {
		panic("configupgrade: table " + table + " is missing from tableOrder")
	}
	d.tables[table] = append(d.tables[table], [2]string{key, literal})
}

func (d *doc) render(head string) []byte {
	var b strings.Builder
	b.WriteString(head)
	for _, t := range tableOrder() {
		kvs := d.tables[t]
		if len(kvs) == 0 {
			continue
		}
		fmt.Fprintf(&b, "\n[%s]\n", t)
		for _, kv := range kvs {
			fmt.Fprintf(&b, "%s = %s\n", kv[0], kv[1])
		}
	}
	return []byte(b.String())
}

// ---- TOML literals ----

func uintLit(n uint64) string { return strconv.FormatUint(n, 10) }

func durLit(d time.Duration) string { return tomlString(d.String()) }

func bytesLit(n uint64) string {
	if n == 0 {
		return "0"
	}
	return tomlString(v2config.ByteSize(n).String())
}

func stringsLit(ss []string) string {
	parts := make([]string, len(ss))
	for i, s := range ss {
		parts[i] = tomlString(s)
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

// tomlKey writes k bare when TOML allows it, else quoted.
func tomlKey(k string) string {
	if k == "" {
		return tomlString(k)
	}
	for _, r := range k {
		if (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '_' && r != '-' {
			return tomlString(k)
		}
	}
	return k
}

// tomlString quotes s as a TOML basic string.
func tomlString(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range s {
		switch {
		case r == '"' || r == '\\':
			b.WriteByte('\\')
			b.WriteRune(r)
		case r < 0x20 || r == 0x7f:
			fmt.Fprintf(&b, "\\u%04X", r)
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
	return b.String()
}
