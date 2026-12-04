package ingest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"golang.org/x/time/rate"

	supportlog "github.com/stellar/go-stellar-sdk/support/log"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/event"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/hotchunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/ledger"
)

// FreezeColdChunk is WriteColdChunk for a chunk whose source is its own
// complete hot DB. It takes no ledger stream: the hot DB's column families
// hold each artifact's content in its final form, so every artifact is a
// copy or a merge of them, and only the ledgers after the last tx-hash and
// event data seals are decompressed and extracted again. The artifacts are
// WriteColdChunk's bytes, and so are the failure semantics: the first error
// stops the freeze, and a retry overwrites what it left. It reports and logs
// a successful freeze as WriteColdChunk does, with each part's whole run as
// its finalize stage.
// The ledger copy's reads wait on copyLimit if it is set.
func FreezeColdChunk(
	ctx context.Context,
	logger *supportlog.Entry,
	chunkID chunk.ID,
	db *hotchunk.DB,
	dirs ColdDirs,
	sink MetricSink,
	cfg Config,
	copyLimit *rate.Limiter,
) error {
	if err := cfg.validate(dirs); err != nil {
		return err
	}
	sink = orNop(sink)
	start := time.Now()

	if err := ctx.Err(); err != nil {
		return err
	}
	logger.Debugf("freeze chunk %d [%d, %d] from its hot DB", uint32(chunkID), chunkID.FirstLedger(), chunkID.LastLedger())
	var arms []frozenArm
	if cfg.Ledgers {
		arm, err := freezeArm(sink, dataTypeLedgers, func() (int, error) {
			return db.FreezeLedgersCold(ctx, dirs.LedgerPack, ledger.ColdWriterOptions{
				Concurrency:  coldEncoderConcurrency,
				BytesPerSync: coldBytesPerSync,
			}, copyLimit)
		})
		if err != nil {
			return err
		}
		arms = append(arms, arm)
	}
	if cfg.Txhash {
		arm, err := freezeArm(sink, dataTypeTxhash, func() (int, error) {
			n, err := db.FreezeTxhashCold(ctx, dirs.TxhashBin, [stores.SecretLen]byte(cfg.TxhashSecret),
				cfg.TxhashPayloadBase, coldBytesPerSync)
			// A walk build of the chunk that crashed may have left runs.
			err = errors.Join(err, os.RemoveAll(dirs.TxhashRuns))
			return int(n), err //nolint:gosec // a chunk's entry count
		})
		if err != nil {
			return err
		}
		arms = append(arms, arm)
	}
	if cfg.Events {
		arm, err := freezeArm(sink, dataTypeEvents, func() (int, error) {
			n, err := db.FreezeEventsCold(ctx, dirs.Events, [stores.SecretLen]byte(cfg.EventsSecret),
				event.ColdWriterOptions{Concurrency: coldEncoderConcurrency, BytesPerSync: coldBytesPerSync})
			return int(n), err
		})
		if err != nil {
			return err
		}
		arms = append(arms, arm)
	}

	items := supportlog.F{}
	for _, arm := range arms {
		sink.ColdIngest(arm.dataType, arm.duration, arm.items)
		items[arm.dataType] = arm.items
	}
	sink.ColdChunkTotal(time.Since(start))
	logger.WithFields(items).WithFields(supportlog.F{
		"chunk":    chunkID.String(),
		"duration": time.Since(start).Round(time.Millisecond).String(),
	}).Info("cold chunk written")
	return nil
}

// frozenArm is one artifact's finished freeze.
type frozenArm struct {
	dataType string
	duration time.Duration
	items    int
}

// freezeArm runs one artifact's freeze and reports its finalize stage on
// success.
func freezeArm(sink MetricSink, dataType string, build func() (int, error)) (frozenArm, error) {
	start := time.Now()
	n, err := build()
	d := time.Since(start)
	if err != nil {
		return frozenArm{}, fmt.Errorf("freeze %s from the hot DB: %w", dataType, err)
	}
	sink.IngestStage(dataType, stageFinalize, d, n)
	return frozenArm{dataType: dataType, duration: d, items: n}, nil
}
