package main

import (
	"bytes"
	"cmp"
	"context"
	_ "embed"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/caarlos0/env/v11"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv1/integrationtest/infrastructure/perf-eval/harness"
)

// blasterProfile is the leg's traffic profile. blast() writes it out for --config-path
//
//go:embed blaster-test-profile.toml
var blasterProfile []byte

// blasterEnv is the leg's env-derived config.
type blasterEnv struct {
	RampUp   string `env:"BLASTER_RAMP_UP"  envDefault:"1m"`
	Duration string `env:"BLASTER_DURATION" envDefault:"3m"`
	// max % of acceptable response failure rate before terminating the blast
	ErrorThreshold string `env:"BLASTER_ERROR_THRESHOLD" envDefault:"75"`
	// recovery gap between serial endpoints, so one endpoint's failures
	// don't cascade into the next
	Cooloff   string `env:"BLASTER_COOLOFF" envDefault:"30s"`
	SeedCount string `env:"SEED_COUNT"      envDefault:"1000"`
	// left buffer outruns retention trimming during the blast; right buffer
	// keeps clear of the (still advancing) tip
	BufferLow  int64 `env:"SEED_BUFFER_LOW"  envDefault:"1000"`
	BufferHigh int64 `env:"SEED_BUFFER_HIGH" envDefault:"128"`
	// serving box's address, passed by the coordinator once the backfill leg passes
	TargetRPC      string        `env:"TARGET_RPC"`
	CatchupTimeout time.Duration `env:"CATCHUP_TIMEOUT" envDefault:"60m"`
	BudgetMinutes  int           `env:"BUDGET_MINUTES"`
	BlasterImage   string        `env:"BLASTER_IMAGE"` // default: defaultBlasterImage
}

// defaultBlasterImage is published by stellar-rpc-blaster's push-blaster-image workflow.
const defaultBlasterImage = "746476062914.dkr.ecr.us-east-1.amazonaws.com/dev/stellar-rpc-blaster:latest"

// instantiate is the instance's blast task: it receives the chained peer's serving
// RPC, generates seed data, runs the endpoint blast, and publishes the stats.
func instantiate(ctx context.Context) error {
	leg, err := harness.LegSetup(ctx, "Endpoint load test")
	if err != nil {
		return err
	}
	cfg, err := env.ParseAs[blasterEnv]()
	if err != nil {
		return leg.Bail("parsing env: %v", err)
	}

	if deadline, ok := harness.BootDeadline(cfg.BudgetMinutes, 25*time.Minute); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
		logger.Infof("leg deadline in %s (budget-derived)", time.Until(deadline).Round(time.Minute))
	}

	if cfg.TargetRPC == "" {
		return leg.Bail("TARGET_RPC unset; nothing to blast")
	}

	// fetch overlaps the target box's catchup
	blasterDir := filepath.Join(leg.WorkDir, "stellar-rpc-blaster")
	blasterBin, blasterSHA, err := fetchBlaster(ctx, blasterDir, cmp.Or(cfg.BlasterImage, defaultBlasterImage), leg.Region)
	if err != nil {
		return leg.Bail("%v", err)
	}

	wctx, wcancel := context.WithTimeout(ctx, cfg.CatchupTimeout)
	waitStart := time.Now()
	health, err := harness.AwaitHealthy(wctx, cfg.TargetRPC, 15*time.Second) // await catchup
	wcancel()
	if err != nil {
		return leg.Bail("target RPC %s: %v", cfg.TargetRPC, err)
	}
	handoffSecs := int(time.Since(waitStart).Seconds())
	logger.Infof("target RPC %s serving ledgers [%d, %d] (handoff wait %ds)",
		cfg.TargetRPC, health.OldestLedger, health.LatestLedger, handoffSecs)

	lo, hi := int64(health.OldestLedger)+cfg.BufferLow, int64(health.LatestLedger)-cfg.BufferHigh
	if hi <= lo {
		return leg.Bail("ledger window [%d, %d] leaves no room after buffers +%d/-%d",
			health.OldestLedger, health.LatestLedger, cfg.BufferLow, cfg.BufferHigh)
	}

	// launch blast
	call := blastCall{
		bin: blasterBin, url: cfg.TargetRPC,
		configPath: filepath.Join(leg.WorkDir, "blaster-test-profile.toml"),
		// the profile config pins input_data_path to ./output/seed.json, resolved
		// against the blaster cwd; passing it on the CLI too is a config error
		seedPath:    filepath.Join(blasterDir, "output", "seed.json"),
		resultsPath: filepath.Join(leg.WorkDir, "blaster-results.json"),
		rampUp:      cfg.RampUp, duration: cfg.Duration, cooloff: cfg.Cooloff,
		errorThreshold: cfg.ErrorThreshold,
	}
	if err := generateSeed(ctx, call, lo, hi, cfg.SeedCount); err != nil {
		return leg.Bail("%v", err)
	}
	if err := blast(ctx, call); err != nil {
		return leg.Bail("%v", err)
	}
	data, err := os.ReadFile(call.resultsPath)
	if err != nil {
		return leg.Bail("reading blaster results: %v", err)
	}
	rows, archRows, aborted, err := summarize(data)
	if err != nil {
		return leg.Bail("summarizing blaster results: %v", err)
	}
	if aborted {
		logger.Warnf("blaster aborted the run: an endpoint crossed the %s%% error kill switch", cfg.ErrorThreshold)
	}

	md := renderMarkdown(leg.TargetSHA, blasterSHA, cfg.RampUp, cfg.Duration, cfg.ErrorThreshold,
		health.OldestLedger, health.LatestLedger, handoffSecs, aborted, rows, archRows)
	if err := os.WriteFile(leg.ResultsFile, []byte(md), 0o644); err != nil {
		return leg.Bail("writing results: %v", err)
	}
	if err := leg.Publish(ctx, call.resultsPath); err != nil {
		return leg.Bail("publishing result: %v", err)
	}
	return nil
}

// blasterImageBin is the binary's path inside the blaster image.
const blasterImageBin = "/usr/local/bin/stellar-rpc-blaster"

// fetchBlaster pulls the blaster image from ECR and copies its binary into dir,
// returning the binary's path and the commit the image was built from.
func fetchBlaster(ctx context.Context, dir, image, region string) (string, string, error) {
	logger.Infof("fetching stellar-rpc-blaster (%s)", image)
	if err := os.RemoveAll(dir); err != nil {
		return "", "", err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", "", err
	}

	token, err := output(ctx, nil, "aws", "ecr", "get-login-password", "--region", region)
	if err != nil {
		return "", "", fmt.Errorf("fetching ECR login token: %w", err)
	}
	registry, _, _ := strings.Cut(image, "/")
	if _, err := output(ctx, strings.NewReader(token), "docker", "login",
		"--username", "AWS", "--password-stdin", registry); err != nil {
		return "", "", fmt.Errorf("logging in to %s: %w", registry, err)
	}
	if err := harness.RunStreaming(ctx, "", nil, 20, "docker", "pull", "-q", image); err != nil {
		return "", "", fmt.Errorf("pulling blaster image: %w", err)
	}

	sha, err := output(ctx, nil, "docker", "inspect", "--format",
		`{{ index .Config.Labels "org.opencontainers.image.revision" }}`, image)
	if err != nil {
		return "", "", fmt.Errorf("reading blaster image revision: %w", err)
	}
	if sha == "" || sha == "unknown" {
		return "", "", fmt.Errorf("blaster image %s has no revision label", image)
	}

	container, err := output(ctx, nil, "docker", "create", image)
	if err != nil {
		return "", "", fmt.Errorf("creating blaster container: %w", err)
	}
	defer func() { _, _ = output(context.WithoutCancel(ctx), nil, "docker", "rm", container) }()
	bin := filepath.Join(dir, "stellar-rpc-blaster")
	if _, err := output(ctx, nil, "docker", "cp", container+":"+blasterImageBin, bin); err != nil {
		return "", "", fmt.Errorf("copying blaster binary out of the image: %w", err)
	}
	logger.Infof("stellar-rpc-blaster at %s", sha)
	return bin, sha, nil
}

// output runs name with stdin and returns its trimmed stdout; a failure's error
// carries its stderr.
func output(ctx context.Context, stdin io.Reader, name string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdin = stdin
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("%s %s: %w: %s", name, args[0], err, strings.TrimSpace(stderr.String()))
	}
	return strings.TrimSpace(string(out)), nil
}

// blastCall parameterizes one serial blaster sweep.
type blastCall struct {
	bin, url                string
	configPath              string
	seedPath, resultsPath   string
	rampUp, duration        string
	errorThreshold, cooloff string
}

// generateSeed samples the request corpus from the target RPC's ledger window.
func generateSeed(ctx context.Context, c blastCall, lo, hi int64, count string) error {
	logger.Infof("generating seed data: %s ledgers sampled from [%d, %d]", count, lo, hi)
	if err := os.MkdirAll(filepath.Dir(c.seedPath), 0o755); err != nil {
		return err
	}
	if err := harness.RunStreaming(ctx, filepath.Dir(c.bin), nil, 40, c.bin, "generate",
		"--rpc-url", c.url,
		"--output", c.seedPath,
		"--ledger-window", fmt.Sprintf("%d,%d", lo, hi),
		"--count", count); err != nil {
		return fmt.Errorf("blaster generate failed: %w", err)
	}
	return nil
}

// blast writes the embedded profile to c.configPath, then runs the serial
// endpoint sweep, writing results to c.resultsPath.
func blast(ctx context.Context, c blastCall) error {
	if err := os.WriteFile(c.configPath, blasterProfile, 0o644); err != nil {
		return fmt.Errorf("writing blaster profile: %w", err)
	}
	logger.Infof("running blaster (--serial enabled, ramp-up %s, duration %s, cooloff %s per endpoint, "+
		"error killswitch %s%%)", c.rampUp, c.duration, c.cooloff, c.errorThreshold)
	if err := harness.RunStreaming(ctx, filepath.Dir(c.bin), nil, 80, c.bin, "run",
		"--rpc-url", c.url,
		"--config-path", c.configPath,
		"--serial",
		"--ramp-up", c.rampUp, "--duration", c.duration,
		"--error-percent", c.errorThreshold,
		"--cooloff", c.cooloff,
		"--test-output-path", c.resultsPath); err != nil {
		return fmt.Errorf("blaster run failed: %w", err)
	}
	return nil
}
