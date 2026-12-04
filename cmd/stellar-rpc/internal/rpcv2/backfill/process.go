// Package backfill holds the per-chunk "build" primitives the daemon drives:
// materialize a chunk's cold artifacts and rebuild the rolling tx-hash index,
// each through the catalog's one-write protocol.
package backfill

import (
	"context"
	"errors"
	"fmt"
	"os"

	"golang.org/x/time/rate"

	"github.com/stellar/go-stellar-sdk/ingest/ledgerbackend"
	supportlog "github.com/stellar/go-stellar-sdk/support/log"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/catalog"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/durable"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/ingest"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/event"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/hotchunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/ledger"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/txhash"
)

// ErrBackendCoverageTimeout is returned when the bulk backend's tip never reaches the chunk in time.
var ErrBackendCoverageTimeout = errors.New("backend never covered chunk within deadline")

// ProcessConfig is what processChunk/backfillSource need for a freeze pass.
type ProcessConfig struct {
	Catalog *catalog.Catalog
	Logger  *supportlog.Entry
	Sink    ingest.MetricSink

	// Backend is the bulk source for a chunk with no local copy (the bulk lake or
	// a captive-core replay — see the Backend interface). It carries its own
	// frontier Tip, so the coverage wait needs no separate waiter. May be nil when
	// no bulk source is configured; backfillSource errors if a chunk then needs it.
	Backend Backend

	// HotHandle returns the registry's shared handle for a chunk, if one is published.
	// The freeze reads a completed chunk through it rather than reopening the DB:
	// the writer is still open and compacting, so a separate reader could race a
	// compaction and read a just-deleted file. Nil during the startup catch-up
	// (before ingestion starts, so no writer is open), where a read-only reopen is safe.
	HotHandle func(chunk.ID) (*hotchunk.DB, bool)

	// FreezeCopyLimit, if set, limits the freezes' ledger copies (see
	// ledger.NewFreezeCopyLimit). Nil during the startup catch-up, which runs
	// before serving starts, so its freezes copy at full speed.
	FreezeCopyLimit *rate.Limiter
}

func (cfg ProcessConfig) validate() error {
	if cfg.Catalog == nil {
		return errors.New("ProcessConfig.Catalog is nil")
	}
	if cfg.Logger == nil {
		return errors.New("ProcessConfig.Logger is nil")
	}
	return nil
}

// ingestConfigFor maps an artifact set to ingest.Config. It lives here, not on
// catalog.ArtifactSet, so catalog needn't import ingest (the #824 split invariant).
// For a txhash or events request it resolves the chunk's per-index secret from the
// catalog (the same one the index build derives), so ingest keys stay consistent.
// For txhash it also resolves the payload base, the first ledger of the chunk's
// index window.
func ingestConfigFor(s catalog.ArtifactSet, chunkID chunk.ID, cfg ProcessConfig) ingest.Config {
	c := ingest.Config{
		Ledgers: s.Has(geometry.KindLedgers),
		Txhash:  s.Has(geometry.KindTxHash),
		Events:  s.Has(geometry.KindEvents),
	}
	if c.Txhash || c.Events {
		catalogSecret := cfg.Catalog.Secret()
		if c.Txhash {
			txLayout := cfg.Catalog.TxHashIndexLayout()
			indexID := txLayout.TxHashIndexID(chunkID)
			sec := txhash.ColdIndexSecret(catalogSecret[:], uint32(indexID))
			c.TxhashSecret = sec[:]
			c.TxhashPayloadBase = txLayout.FirstChunk(indexID).FirstLedger()
		}
		if c.Events {
			sec := event.ColdIndexSecret(catalogSecret[:], chunkID)
			c.EventsSecret = sec[:]
		}
	}
	return c
}

// processChunk materializes the requested cold artifacts for ONE chunk via the
// one-write protocol (rule 1): a "frozen" kind self-skips; the rest are marked
// "freezing", written, fsynced, then flipped "frozen". It resolves the chunk's
// source, then freezes a complete hot DB with ingest.FreezeColdChunk, or drives
// the source-blind ingest.WriteColdChunk over any other source's raw ledgers. A
// hot DB the freeze fails on gives way to the next source.
func processChunk(ctx context.Context, chunkID chunk.ID, artifacts catalog.ArtifactSet, cfg ProcessConfig) error {
	if err := cfg.validate(); err != nil {
		return err
	}
	cat := cfg.Catalog
	layout := cat.Layout()

	for _, kind := range artifacts.Kinds() {
		state, err := cat.State(chunkID, kind)
		if err != nil {
			return fmt.Errorf("read state chunk %s kind %s: %w", chunkID, kind, err)
		}
		if state == geometry.StateFrozen {
			artifacts = artifacts.Remove(kind)
		}
	}
	if artifacts.Empty() {
		return nil
	}
	kinds := artifacts.Kinds()

	// Choose the source before marking "freezing": a source error (a missing pack
	// or a coverage timeout) must not leave "freezing" debris for a chunk we then
	// refuse to produce. closeSource releases any opened hot DB after the pass.
	src, hot, closeSource, err := backfillSource(ctx, chunkID, artifacts, cfg)
	if err != nil {
		return err
	}
	defer func() { _ = closeSource() }()

	// The one-write protocol, straight-line (see catalog_protocol.go header). The
	// // one-write: labels keep the four steps greppable without a wrapper.

	// one-write:mark — every requested kind to "freezing" before any I/O.
	if merr := cat.MarkChunkFreezing(chunkID, kinds...); merr != nil {
		return fmt.Errorf("mark freezing chunk %s %s: %w", chunkID, artifacts, merr)
	}

	// one-write:create — materialize this chunk's cold artifacts: from a complete
	// hot DB's column families (FreezeColdChunk), or else from the resolved
	// source's raw ledger iterator (WriteColdChunk, which is source-blind).
	dirs := ingest.ColdDirs{
		LedgerPack: layout.LedgerPackPath(chunkID),
		TxhashBin:  layout.TxHashBinPath(chunkID),
		TxhashRuns: layout.TxHashRunsDir(chunkID),
		Events:     layout.EventsColdDirs(chunkID),
	}
	ic := ingestConfigFor(artifacts, chunkID, cfg)
	if hot != nil {
		err = ingest.FreezeColdChunk(ctx, cfg.Logger, chunkID, hot, dirs, cfg.Sink, ic, cfg.FreezeCopyLimit)
		if err != nil && ctx.Err() == nil {
			_ = closeSource()
			// The next source's build overwrites whatever the failed freeze left.
			cfg.Logger.WithError(err).WithField("chunk", chunkID.String()).
				Error("freezing the chunk from its hot DB failed, building it from the next source")
			src, err = streamSource(ctx, chunkID, artifacts, cfg)
		}
		if err != nil {
			return fmt.Errorf("freeze chunk %s %s: %w", chunkID, artifacts, err)
		}
	}
	if src != nil {
		raw := src.RawLedgers(ctx, ledgerbackend.BoundedRange(chunkID.FirstLedger(), chunkID.LastLedger()))
		if rerr := ingest.WriteColdChunk(ctx, cfg.Logger, chunkID, raw, dirs, cfg.Sink, ic); rerr != nil {
			return fmt.Errorf("cold ingest chunk %s %s: %w", chunkID, artifacts, rerr)
		}
	}

	// one-write:barrier — fsync each file and its dirents, and the removal of the
	// build's scratch, before the keys flip. BarrierNewFile always fsyncs the
	// grandparent, so a bucket dir this freeze created is made durable too.
	for _, kind := range kinds {
		files, scratch := layout.ChunkPaths(chunkID, kind)
		for _, path := range files {
			if berr := durable.BarrierNewFile(path); berr != nil {
				return fmt.Errorf("fsync barrier %s: %w", path, berr)
			}
		}
		if berr := durable.FsyncParentDirs(scratch); berr != nil {
			return fmt.Errorf("fsync barrier %s scratch: %w", kind, berr)
		}
	}

	// one-write:flip — every requested kind to "frozen" (the only state readers trust).
	if ferr := cat.FlipChunkFrozen(chunkID, kinds...); ferr != nil {
		return fmt.Errorf("flip frozen chunk %s %s: %w", chunkID, artifacts, ferr)
	}
	return nil
}

// backfillSource picks a chunk's source (+ a closer for an opened hot DB; no-op
// otherwise): a complete hot DB, which the chunk freezes from directly, or else
// a ledger stream. In preference order:
//  1. a ready, COMPLETE hot tier (decision (a): maxCommittedSeq >= last ledger);
//     incomplete-but-present is staleness that falls through (re-derivation
//     recovers it); a "ready" DB that won't open is an ordinary run-failing error
//     (read-only open, never auto-healed);
//  2. the frozen local .pack, unless ledgers is itself requested (circular);
//  3. the bulk backend, gated by a bounded waitForCoverage on its Tip.
func backfillSource(
	ctx context.Context, chunkID chunk.ID, artifacts catalog.ArtifactSet, cfg ProcessConfig,
) (ledgerbackend.LedgerStream, *hotchunk.DB, func() error, error) {
	noClose := func() error { return nil }
	logger := cfg.Logger.WithField("chunk", chunkID.String())

	// (1) Hot branch: only when the hot key is "ready". A "transient" key (mid-op
	// or recovery-demoted) is not a read source; an absent key falls through.
	hot, closer, used, herr := resolveHotSource(chunkID, cfg)
	if herr != nil {
		return nil, nil, noClose, herr // hot-DB open failure — fails the run, never auto-healed
	}
	if used {
		logger.WithField("source", "hot tier").Info("chunk build started")
		return nil, hot, closer, nil
	}
	src, err := streamSource(ctx, chunkID, artifacts, cfg)
	return src, nil, noClose, err
}

// streamSource is backfillSource's choice after the hot tier: steps 2 and 3.
func streamSource(
	ctx context.Context, chunkID chunk.ID, artifacts catalog.ArtifactSet, cfg ProcessConfig,
) (ledgerbackend.LedgerStream, error) {
	cat := cfg.Catalog
	layout := cat.Layout()
	logger := cfg.Logger.WithField("chunk", chunkID.String())

	// (2) Frozen local .pack, only when ledgers is not requested (producing ledgers
	// from the pack we'd write would be circular).
	ledgersState, err := cat.State(chunkID, geometry.KindLedgers)
	if err != nil {
		return nil, fmt.Errorf("read ledgers state chunk %s: %w", chunkID, err)
	}
	if ledgersState == geometry.StateFrozen && !artifacts.Has(geometry.KindLedgers) {
		packPath := layout.LedgerPackPath(chunkID)
		if _, serr := os.Stat(packPath); serr == nil {
			logger.WithField("source", "frozen pack").Info("chunk build started")
			return ledger.NewPackStream(packPath, logger), nil
		}
		// frozen ⇒ file exists; a missing pack is a bug, not a re-download trigger.
		return nil, fmt.Errorf(
			"chunk %s ledgers is %q but pack file is missing at %s",
			chunkID, geometry.StateFrozen, packPath)
	}

	// (3) Bulk backend — the only source for a chunk with no local copy.
	if cfg.Backend == nil {
		return nil, fmt.Errorf("chunk %s has no usable local copy and no bulk backend is configured", chunkID)
	}
	// The coverage wait is mandatory before reading the bulk backend: the freeze
	// must block until the backend's tip covers the chunk (design: backfillSource
	// always waits for coverage). cfg.Backend's own Tip drives it.
	if werr := waitForCoverage(
		ctx, cfg.Logger, cfg.Backend, chunkID.LastLedger(), defaultCoveragePollInterval, defaultCoverageTimeout,
	); werr != nil {
		return nil, werr
	}
	logger.WithField("source", "bulk backend").Info("chunk build started")
	return cfg.Backend, nil
}

// resolveHotSource applies the hot branch end to end: it reads the hot key and,
// only when "ready", tries the hot tier. used=true → the DB/closer are the hot
// source; used=false → no "ready" key or present-but-incomplete (caller falls
// through); err → a "ready" DB that won't open (fails the run). Keeps backfillSource's
// hot branch flat.
func resolveHotSource(
	chunkID chunk.ID, cfg ProcessConfig,
) (*hotchunk.DB, func() error, bool, error) {
	// Prefer the registry's shared handle when it holds this chunk; read through it
	// and never close it — the registry owns the handle.
	if cfg.HotHandle != nil {
		if db, ok := cfg.HotHandle(chunkID); ok {
			return db, func() error { return nil }, true, nil
		}
	}
	hotState, err := cfg.Catalog.HotState(chunkID)
	if err != nil {
		return nil, nil, false, fmt.Errorf("read hot state chunk %s: %w", chunkID, err)
	}
	if hotState != geometry.HotReady {
		return nil, nil, false, nil // "transient"/absent: not a read source
	}
	return tryHotSource(hotState, chunkID, cfg)
}

// tryHotSource handles the hot branch under a "ready" key: it opens the chunk's
// shared hot DB read-only (never auto-healed) straight from its Layout dirs.
// used=true when present AND complete; used=false when present-but-incomplete
// (staleness, caller falls through); err when a "ready" DB is absent or unopenable
// — an ordinary run-failing error, detected lazily on the open.
func tryHotSource(
	state geometry.HotState, chunkID chunk.ID, cfg ProcessConfig,
) (*hotchunk.DB, func() error, bool, error) {
	dirs := cfg.Catalog.Layout().HotChunkDirs(chunkID)
	// Open the chunk's shared multi-CF DB READ-ONLY via the single ready-open
	// enforcement site: the freeze reads its column families to build the cold
	// artifacts and must never mutate it (the read-only open replays any un-synced WAL into
	// memtables but persists nothing). An absent or gutted "ready" DB fails the open
	// — fails the run, never auto-created.
	hot, err := hotchunk.OpenReadyView(state, dirs, chunkID, cfg.Catalog, cfg.Logger)
	if err != nil {
		return nil, nil, false, err
	}
	maxSeq, present, merr := hot.MaxCommittedSeq()
	if merr != nil {
		_ = hot.Close()
		// A read error against an opened DB: the DB opened but cannot answer its
		// own progress. Surface it (fails the run), don't treat as staleness.
		return nil, nil, false, fmt.Errorf("chunk %s: read hot max committed seq: %w", chunkID, merr)
	}
	// decision (a): complete iff the single DB's maxCommittedSeq reaches the chunk's
	// last ledger. An empty DB (present==false) cannot be complete.
	if present && maxSeq >= chunkID.LastLedger() {
		return hot, hot.Close, true, nil
	}
	// Present but incomplete: legitimate staleness — caller falls through.
	cfg.Logger.Debugf("backfillSource: chunk %s hot tier present but incomplete; falling through", chunkID)
	_ = hot.Close()
	return nil, nil, false, nil
}
