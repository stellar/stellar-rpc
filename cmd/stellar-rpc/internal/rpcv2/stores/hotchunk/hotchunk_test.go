package hotchunk

import (
	"bytes"
	"context"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/linxGnu/grocksdb"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	sdkingest "github.com/stellar/go-stellar-sdk/ingest"
	"github.com/stellar/go-stellar-sdk/keypair"
	"github.com/stellar/go-stellar-sdk/network"
	supportlog "github.com/stellar/go-stellar-sdk/support/log"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/rocksdb"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/event"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/ledger"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/txhash"
)

// termWindow asks a lookup for every id: the assertions are on whole terms.
var termWindow = event.IDRange{End: math.MaxUint32}

const testPassphrase = "Public Global Stellar Network ; September 2015"

// testSecrets is the secret source test hot DBs open with.
type testSecrets struct{}

func (testSecrets) Secret() [32]byte { return [32]byte(bytes.Repeat([]byte{0xA5}, 32)) }

func (testSecrets) TxHashIndexLayout() geometry.TxHashIndexLayout {
	return geometry.NewLayout("").TxHashIndex()
}

func silentLogger() *supportlog.Entry {
	log := supportlog.New()
	log.SetLevel(logrus.ErrorLevel)
	return log
}

// ingestRaw runs the caller's half of the production write path — the shared
// ExtractLedgerTxParts walk — and hands its output to IngestLedger, so these
// tests keep driving the storage write from raw LCM bytes.
func ingestRaw(t *testing.T, db *DB, seq uint32, raw []byte) (LedgerReport, error) {
	t.Helper()
	txParts, err := sdkingest.ExtractLedgerTxParts(xdr.LedgerCloseMetaView(raw))
	require.NoError(t, err)
	view := xdr.LedgerCloseMetaView(raw)
	return db.IngestLedger(seq, view, txParts, db.StartCompress(seq, view))
}

// openTestDB opens a fresh hot DB bound to chunk 0 (every test uses chunk 0).
func openTestDB(t *testing.T) *DB {
	t.Helper()
	db, err := Open(tempDirs(t), chunk.ID(0), testSecrets{}, silentLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// assertWriteItems checks the per-type write volume the report carries on the
// write phases (the item counts that used to be LedgerCounts). Every fixture
// commits exactly one ledger with one event, so only the txhash count (one per
// applied tx) varies across callers.
func assertWriteItems(t *testing.T, rep LedgerReport, txhash int) {
	t.Helper()
	assert.Equal(t, 1, rep.Phases[PhaseLedgers].Items, "ledgers items")
	assert.Equal(t, txhash, rep.Phases[PhaseTxhash].Items, "txhash items")
	assert.Equal(t, 1, rep.Phases[PhaseEvents].Items, "events items")
}

// TestConfig_PerCFOptionRouting asserts the txhash calibration reaches ONLY the
// txhash CF: the ledger CF gets no bloom (it is never probed for missing keys)
// and the events CFs keep their own compression/block-size overrides. Asserted
// at the config-construction seam because grocksdb options can't be read back
// off a live DB.
func TestConfig_PerCFOptionRouting(t *testing.T) {
	perCF := config(tempDirs(t), silentLogger(), false, false).PerCFOptions

	txhashCF := txhash.CFNames()[0]
	assert.Equal(t, 12, perCF[txhashCF].BloomFilterBitsPerKey, "txhash CF keeps its bloom")
	assert.True(t, perCF[txhashCF].CacheIndexAndFilterBlocks,
		"txhash CF keeps its files' index blocks in the block cache")
	assert.True(t, perCF[txhashCF].DisableAutoCompactions, "txhash CF keeps compaction off")
	assert.True(t, perCF[txhashCF].RibbonFilter, "txhash CF builds Ribbon filters")

	ledgerCF := ledger.CFNames()[0]
	assert.Zero(t, perCF[ledgerCF].BloomFilterBitsPerKey, "ledger CF gets no bloom")
	assert.Zero(t, perCF[ledgerCF].WriteBufferMB, "ledger CF rides on RocksDB defaults")
	assert.False(t, perCF[ledgerCF].DisableAutoCompactions, "ledger CF keeps auto-compaction")
	assert.True(t, perCF[ledgerCF].NoBlockCache, "ledger CF bypasses the block cache")

	assert.Equal(t, grocksdb.ZSTDCompression, perCF[event.DataCF].Compression,
		"events data CF keeps its ZSTD override")
	assert.NotZero(t, perCF[event.DataCF].BlockSize, "events data CF keeps its block-size override")
	assert.Zero(t, perCF[event.DataCF].BloomFilterBitsPerKey, "events data CF gets no bloom")

	assert.True(t, perCF[event.IndexCF].CacheIndexAndFilterBlocks,
		"events index CF keeps its files' index blocks in the block cache")
	assert.True(t, perCF[event.IndexCF].DisableAutoCompactions, "events index CF keeps compaction off")
	assert.Equal(t, 10, perCF[event.IndexCF].BloomFilterBitsPerKey, "events index CF keeps its bloom")
	assert.True(t, perCF[event.IndexCF].RibbonFilter, "events index CF builds Ribbon filters")
}

func TestConfig_DBWideTuningStaysShared(t *testing.T) {
	tuning := config(tempDirs(t), silentLogger(), false, false).Tuning
	assert.Equal(t, 512, tuning.BlockCacheMB)
	assert.Equal(t, 1024, tuning.MaxTotalWalSizeMB)
	assert.Equal(t, 8, tuning.MaxBackgroundJobs)
	assert.Equal(t, 10_000, tuning.MaxOpenFiles)
	assert.Equal(t, 1, tuning.BytesPerSyncMB)
	assert.Equal(t, 1, tuning.WALBytesPerSyncMB)
}

func TestOpen_SetsBottommostFileCompactionDelayOnEveryCF(t *testing.T) {
	dirs := tempDirs(t)
	db, err := Open(dirs, chunk.ID(0), testSecrets{}, silentLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	// RocksDB writes an OPTIONS file after each change; the newest holds them all.
	files, err := filepath.Glob(filepath.Join(dirs.DB, "OPTIONS-*"))
	require.NoError(t, err)
	require.NotEmpty(t, files)
	options, err := os.ReadFile(slices.Max(files))
	require.NoError(t, err)
	cfs := strings.Count(string(options), "[CFOptions ")
	require.GreaterOrEqual(t, cfs, len(ColumnFamilies()))
	assert.Equal(t, cfs, strings.Count(string(options), "bottommost_file_compaction_delay=4294967295"))
}

func TestOpen_ValidatesInputs(t *testing.T) {
	_, err := Open(geometry.HotDirs{}, chunk.ID(0), testSecrets{}, silentLogger())
	require.ErrorIs(t, err, stores.ErrInvalidConfig)

	_, err = Open(geometry.HotDirs{DB: t.TempDir()}, chunk.ID(0), testSecrets{}, silentLogger())
	require.ErrorIs(t, err, stores.ErrInvalidConfig)

	_, err = Open(tempDirs(t), chunk.ID(0), testSecrets{}, nil)
	require.ErrorIs(t, err, stores.ErrInvalidConfig)
}

func TestColumnFamilies_UnionIsNonColliding(t *testing.T) {
	cfs := ColumnFamilies()
	// 1 ledger CF + 3 events CFs + 1 txhash CF = 5.
	require.Len(t, cfs, len(ledger.CFNames())+len(event.CFNames())+len(txhash.CFNames()))
	seen := map[string]bool{}
	for _, cf := range cfs {
		require.False(t, seen[cf], "CF name %q collides across facades", cf)
		seen[cf] = true
	}
	require.Contains(t, seen, ledger.LedgersCF)
	for _, cf := range event.CFNames() {
		require.Contains(t, seen, cf)
	}
	for _, cf := range txhash.CFNames() {
		require.Contains(t, seen, cf)
	}
}

// TestIngestLedger_AllCFsAdvanceTogether is the core decision-(a) happy path:
// one IngestLedger call writes the ledger, its tx hash, and its event into the
// ONE shared DB, and the single committed frontier reaches exactly the committed seq —
// every CF readable, every CF in lockstep.
func TestIngestLedger_AllCFsAdvanceTogether(t *testing.T) {
	chunkID := chunk.ID(0)
	first := chunkID.FirstLedger()
	db := openTestDB(t)

	// Empty DB: no last committed seq.
	_, ok, err := db.MaxCommittedSeq()
	require.NoError(t, err)
	require.False(t, ok)

	rawA, hashA, termA := lcmWithEvent(t, first)
	rawB, hashB, _ := lcmWithEvent(t, first+1)

	repA, err := ingestRaw(t, db, first, rawA)
	require.NoError(t, err)
	assertWriteItems(t, repA, 1)

	repB, err := ingestRaw(t, db, first+1, rawB)
	require.NoError(t, err)
	assertWriteItems(t, repB, 1)

	// ledgers CF.
	gotA, err := readLedgerRaw(db.Ledgers(), first)
	require.NoError(t, err)
	assert.Equal(t, rawA, gotA)
	// txhash.
	seqA, err := db.Txhash().Get(hashA)
	require.NoError(t, err)
	assert.Equal(t, first, seqA)
	seqB, err := db.Txhash().Get(hashB)
	require.NoError(t, err)
	assert.Equal(t, first+1, seqB)
	// events CFs.
	bms, _, err := db.Events().LookupTerms(context.Background(), []event.Term{termA}, termWindow)
	require.NoError(t, err)
	require.NotNil(t, bms[0])
	assert.Equal(t, uint64(2), bms[0].GetCardinality(), "both ledgers share the event term")
	assert.Equal(t, uint32(2), eventCount(t, db.Events()))

	// The single authoritative committed frontier equals the last committed seq.
	maxSeq, ok, err := db.MaxCommittedSeq()
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, first+1, maxSeq)
}

// TestIngestLedger_RejectedLedgerPersistsNothingAcrossAnyCF is the atomicity
// guarantee for decision (a): a ledger the events facade rejects (here an
// out-of-range seq) must leave EVERY CF untouched, the ledgers CF and the txhash
// index included, because the whole ledger is one batch and the events facade's
// validation aborts that batch before commit. The single committed frontier must not
// advance.
func TestIngestLedger_RejectedLedgerPersistsNothingAcrossAnyCF(t *testing.T) {
	chunkID := chunk.ID(0)
	db := openTestDB(t)

	// A ledger seq ABOVE the chunk's range: the events facade rejects it
	// (ErrLedgerOutOfRange) from inside the batch callback, aborting the write.
	badSeq := chunkID.LastLedger() + 1
	raw, hash, term := lcmWithEvent(t, badSeq)

	_, err := ingestRaw(t, db, badSeq, raw)
	require.Error(t, err)
	require.ErrorIs(t, err, event.ErrLedgerOutOfRange)

	// NOTHING persisted, across every CF:
	// ledgers CF — no row at badSeq.
	_, gerr := readLedgerRaw(db.Ledgers(), badSeq)
	require.ErrorIs(t, gerr, stores.ErrNotFound)
	// txhash: the hash is absent.
	_, gerr = db.Txhash().Get(hash)
	require.ErrorIs(t, gerr, stores.ErrNotFound)
	// events CFs — no term indexed, no event committed (clean miss = empty bitmap).
	bms, _, lerr := db.Events().LookupTerms(context.Background(), []event.Term{term}, termWindow)
	require.NoError(t, lerr)
	require.True(t, bms[0].IsEmpty())
	assert.Equal(t, uint32(0), eventCount(t, db.Events()))

	// The single committed frontier is still empty — nothing committed.
	_, ok, err := db.MaxCommittedSeq()
	require.NoError(t, err)
	require.False(t, ok, "a rejected ledger must not advance the last committed seq")
}

// TestIngestLedger_MidBatchCommitFailurePersistsNothing simulates a mid-batch
// COMMIT failure (the store closed under the writer) and asserts the partial
// batch persisted nothing across any CF after reopen — the single synced
// WriteBatch is all-or-nothing.
func TestIngestLedger_MidBatchCommitFailurePersistsNothing(t *testing.T) {
	chunkID := chunk.ID(0)
	first := chunkID.FirstLedger()
	dirs := tempDirs(t)

	db, err := Open(dirs, chunkID, testSecrets{}, silentLogger())
	require.NoError(t, err)

	// Commit one good ledger so there is a known last committed seq, then close the DB.
	rawGood, hashGood, _ := lcmWithEvent(t, first)
	_, err = ingestRaw(t, db, first, rawGood)
	require.NoError(t, err)
	require.NoError(t, db.Close())

	// Reopen and confirm the last committed seq survived (sync=true durability).
	db2, err := Open(dirs, chunkID, testSecrets{}, silentLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db2.Close() })

	maxSeq, ok, err := db2.MaxCommittedSeq()
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, first, maxSeq, "the committed ledger is durable across reopen")

	// Now close the DB and attempt to ingest the NEXT ledger into the closed
	// store: the commit fails, and nothing for that ledger persists anywhere.
	require.NoError(t, db2.Close())
	rawNext, hashNext, _ := lcmWithEvent(t, first+1)
	_, err = ingestRaw(t, db2, first+1, rawNext)
	require.Error(t, err)

	// Reopen a third time: the failed ledger left NO trace in any CF, and the
	// last committed seq is still the last good seq.
	db3, err := Open(dirs, chunkID, testSecrets{}, silentLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db3.Close() })

	maxSeq, ok, err = db3.MaxCommittedSeq()
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, first, maxSeq, "the failed ledger did not advance the last committed seq")

	// The events CF advanced for exactly the one good ledger — the failed
	// ledger's event was not committed (warmup reconstructed the offsets from
	// disk, which hold only the good ledger).
	assert.Equal(t, uint32(1), eventCount(t, db3.Events()),
		"the failed ledger's event must not be committed to the events CFs")

	// The good ledger's data is intact; the failed ledger's is wholly absent
	// from the ledgers CF and the txhash index.
	_, gerr := readLedgerRaw(db3.Ledgers(), first+1)
	require.ErrorIs(t, gerr, stores.ErrNotFound)
	_, gerr = db3.Txhash().Get(hashNext)
	require.ErrorIs(t, gerr, stores.ErrNotFound)

	gotGood, err := readLedgerRaw(db3.Ledgers(), first)
	require.NoError(t, err)
	assert.Equal(t, rawGood, gotGood)
	_, err = db3.Txhash().Get(hashGood)
	require.NoError(t, err)
}

// TestSharedBatch_DirectRocksAbortAcrossCFs is the lower-level atomicity proof:
// queue Puts into DIFFERENT CFs of the shared store, then return an error from
// the batch callback — RocksDB applies NONE of them. Pins the property the
// IngestLedger path relies on (intra-store cross-CF atomicity of one
// WriteBatch).
func TestSharedBatch_DirectRocksAbortAcrossCFs(t *testing.T) {
	db := openTestDB(t)

	txhashCF := txhash.CFNames()[0]
	sentinelErr := assert.AnError

	err := storeOf(db).Batch(func(b *rocksdb.BatchWriter) error {
		b.Put(ledger.LedgersCF, rocksdb.EncodeUint32(2), []byte("ledger-row"))
		b.Put(txhashCF, rocksdb.EncodeUint32(2), []byte("txhash-row"))
		b.Put(event.DataCF, []byte{0, 0, 0, 0}, []byte("event-row"))
		return sentinelErr // abort: nothing should commit
	})
	require.ErrorIs(t, err, sentinelErr)

	// None of the three CFs received the aborted writes.
	_, gerr := readLedgerRaw(db.Ledgers(), 2)
	require.ErrorIs(t, gerr, stores.ErrNotFound)
	_, found, gerr := storeOf(db).Get(txhashCF, rocksdb.EncodeUint32(2))
	require.NoError(t, gerr)
	require.False(t, found)
	_, ok, derr := db.MaxCommittedSeq()
	require.NoError(t, derr)
	require.False(t, ok)
}

// storeOf exposes the shared store for the direct-batch atomicity test (same
// package, so no production accessor is needed).
func storeOf(db *DB) *rocksdb.Store { return db.store }

// TestIngestLedger_WritesEveryHotType confirms the hot tier always writes all
// three hot data types; per-type disabling is not a supported hot DB mode.
func TestIngestLedger_WritesEveryHotType(t *testing.T) {
	chunkID := chunk.ID(0)
	first := chunkID.FirstLedger()
	db := openTestDB(t)

	raw, hash, term := lcmWithEvent(t, first)
	rep, err := ingestRaw(t, db, first, raw)
	require.NoError(t, err)
	assertWriteItems(t, rep, 1)

	got, err := readLedgerRaw(db.Ledgers(), first)
	require.NoError(t, err)
	assert.Equal(t, raw, got)

	seq, err := db.Txhash().Get(hash)
	require.NoError(t, err)
	assert.Equal(t, first, seq)
	bms, _, err := db.Events().LookupTerms(context.Background(), []event.Term{term}, termWindow)
	require.NoError(t, err)
	require.NotNil(t, bms[0])
	assert.Equal(t, uint64(1), bms[0].GetCardinality())
}

// TestIngestLedger_EventlessTxStillIndexesHash pins the post-merge txhash
// completeness invariant: after #18 folded the txhash and events walks into one
// ExtractLedgerTxParts pass, txhash coverage rests entirely on that walk yielding
// an element per APPLIED tx — hash included — even for an event-less transaction
// (the common classic-only case). Every other hotchunk test uses one-tx-one-event
// ledgers, so nothing else pins it: an SDK change that dropped event-less txs from
// the walk would silently gut the txhash index for every classic-only transaction.
func TestIngestLedger_EventlessTxStillIndexesHash(t *testing.T) {
	chunkID := chunk.ID(0)
	first := chunkID.FirstLedger()
	db := openTestDB(t)

	// Two applied txs in one ledger: one carries a contract event, one carries none.
	eventful := xdr.TransactionMeta{V: 4, V4: &xdr.TransactionMetaV4{
		Operations: []xdr.OperationMetaV2{{Events: []xdr.ContractEvent{buildContractEvent("eventful")}}},
	}}
	eventless := xdr.TransactionMeta{V: 4, V4: &xdr.TransactionMetaV4{
		Operations: []xdr.OperationMetaV2{{}}, // one op, no events
	}}
	lcm, hashes := buildLCM(t, first, []xdr.TransactionMeta{eventful, eventless})
	require.Len(t, hashes, 2)
	raw, err := lcm.MarshalBinary()
	require.NoError(t, err)

	rep, err := ingestRaw(t, db, first, raw)
	require.NoError(t, err)
	assertWriteItems(t, rep, 2) // both hashes indexed (event-less included); one event

	// Both hashes resolve in the txhash CF to this ledger.
	for _, h := range hashes {
		seq, gerr := db.Txhash().Get(h)
		require.NoError(t, gerr, "event-less tx hash must still be indexed")
		assert.Equal(t, first, seq)
	}
	// The events CF holds exactly the one eventful tx's event.
	assert.Equal(t, uint32(1), eventCount(t, db.Events()))
}

// TestReopen_RecoversEventsState confirms the events facade's warmup runs over
// the shared store on reopen (the index/offsets are reconstructed from the
// events CFs), so a reopened DB assigns event IDs continuing from disk.
func TestReopen_RecoversEventsState(t *testing.T) {
	chunkID := chunk.ID(0)
	first := chunkID.FirstLedger()
	dirs := tempDirs(t)

	db, err := Open(dirs, chunkID, testSecrets{}, silentLogger())
	require.NoError(t, err)
	raw, _, _ := lcmWithEvent(t, first)
	_, err = ingestRaw(t, db, first, raw)
	require.NoError(t, err)
	require.NoError(t, db.Close())

	db2, err := Open(dirs, chunkID, testSecrets{}, silentLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db2.Close() })
	assert.Equal(t, uint32(1), eventCount(t, db2.Events()), "warmup recovered the events offsets")
}

// lcmWithEvents returns the bytes of a ledger whose one transaction carries n
// contract events.
func lcmWithEvents(t *testing.T, seq uint32, n int) []byte {
	t.Helper()
	events := make([]xdr.ContractEvent, n)
	for i := range events {
		events[i] = buildContractEvent("x")
	}
	meta := xdr.TransactionMeta{
		V:  4,
		V4: &xdr.TransactionMetaV4{Operations: []xdr.OperationMetaV2{{Events: events}}},
	}
	lcm, _ := buildLCMWithTx(t, seq, meta)
	raw, err := lcm.MarshalBinary()
	require.NoError(t, err)
	return raw
}

// A ledger whose apply fails is committed, and the report says which phase
// failed and what landed.
func TestIngestLedger_FailedApplyIsCommitted(t *testing.T) {
	chunkID := chunk.ID(0)
	first := chunkID.FirstLedger()
	dirs := tempDirs(t)
	db, err := Open(dirs, chunkID, testSecrets{}, silentLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	// A file where the events index wants its load directory makes every
	// seal fail.
	require.NoError(t, os.WriteFile(filepath.Join(dirs.DB, "loading"), nil, 0o600))

	// The first ledger fills index slab 0, whose seal fails; the second
	// reaches the next slab boundary and learns of it.
	_, err = ingestRaw(t, db, first, lcmWithEvents(t, first, 1<<16+1))
	require.NoError(t, err)
	rep, err := ingestRaw(t, db, first+1, lcmWithEvents(t, first+1, 1<<16))
	require.ErrorContains(t, err, "seal index slab 0")
	assert.Equal(t, PhaseApply, rep.Failed)
	assert.Equal(t, 1, rep.Phases[PhaseLedgers].Items)
	assert.Equal(t, 1, rep.Phases[PhaseTxhash].Items)
	assert.Equal(t, 1<<16, rep.Phases[PhaseEvents].Items)

	seq, ok, err := db.MaxCommittedSeq()
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, first+1, seq, "the ledger is committed")
}

// TestOpenReadOnly_ReadsCommittedAndRejectsWrites pins the freeze source's
// read-only handle: it sees data a writer committed and cleanly closed (so the
// completeness gate is exact), and any write through it fails — a freeze can
// never mutate the hot DB it reads.
func TestOpenReadOnly_ReadsCommittedAndRejectsWrites(t *testing.T) {
	chunkID := chunk.ID(0)
	first := chunkID.FirstLedger()
	dirs := tempDirs(t)

	// Writer: ingest two ledgers, then close (flushes the WAL into SST).
	db, err := Open(dirs, chunkID, testSecrets{}, silentLogger())
	require.NoError(t, err)
	for _, seq := range []uint32{first, first + 1} {
		_, ierr := ingestRaw(t, db, seq, zeroTxLCM(t, seq))
		require.NoError(t, ierr)
	}
	require.NoError(t, db.Close())

	// Reader: a read-only open sees the committed frontier; Close must not flush.
	ro, err := OpenReadOnly(dirs, chunkID, testSecrets{}, silentLogger())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, ro.Close()) })

	seq, ok, err := ro.MaxCommittedSeq()
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, first+1, seq, "read-only handle sees the committed data")

	// A write through the read-only handle must fail — the freeze never mutates.
	_, err = ingestRaw(t, ro, first+2, zeroTxLCM(t, first+2))
	require.Error(t, err, "read-only DB must reject writes")
}

// TestOpenReadOnly_SkipsEventsWarmup pins #834: a read-only (freeze/probe) open is
// a ledgers-only view that never runs the event store's warmup, while a
// read-WRITE open still warms. The proof is a poisoned events-index row that
// warmup's key-length check rejects: the write open fails on it (warmup ran), the
// read-only open ignores it (warmup skipped) and still serves the ledgers-only
// surface that freeze/probe use: MaxCommittedSeq and the ledgers, byte-for-byte.
func TestOpenReadOnly_SkipsEventsWarmup(t *testing.T) {
	chunkID := chunk.ID(0)
	first := chunkID.FirstLedger()
	dirs := tempDirs(t)

	// Writer: ingest two ledgers, capture the exact wire bytes, then close.
	db, err := Open(dirs, chunkID, testSecrets{}, silentLogger())
	require.NoError(t, err)
	want := map[uint32][]byte{}
	for _, seq := range []uint32{first, first + 1} {
		raw := zeroTxLCM(t, seq)
		want[seq] = raw
		_, ierr := ingestRaw(t, db, seq, raw)
		require.NoError(t, ierr)
	}
	require.NoError(t, db.Close())

	// Poison the events index with a malformed row (wrong key length). warmup's
	// read of the index's last key rejects it; a read-only open never looks.
	// Written through a bare read-write open of the same multi-CF DB, closed
	// to free the LOCK.
	raw, err := rocksdb.New(config(dirs, silentLogger(), false, true))
	require.NoError(t, err)
	require.NoError(t, raw.Put(event.IndexCF, []byte("bad"), nil))
	require.NoError(t, raw.Close())

	// Read-WRITE open warms → the poisoned index row fails the scan.
	_, werr := OpenExisting(dirs, chunkID, testSecrets{}, silentLogger())
	require.ErrorContains(t, werr, "events_index key length",
		"a read-write open must run the events warmup scan and reject the poison")

	// Read-only open skips the warmup → opens clean despite the poison.
	ro, err := OpenReadOnly(dirs, chunkID, testSecrets{}, silentLogger())
	require.NoError(t, err, "read-only open must skip the events warmup and ignore the poison")
	t.Cleanup(func() { require.NoError(t, ro.Close()) })

	// Probe surface: MaxCommittedSeq resolves through the skipped open.
	seq, ok, err := ro.MaxCommittedSeq()
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, first+1, seq)

	// Freeze surface: the ledger facade yields the committed ledgers byte-for-byte.
	got := map[uint32][]byte{}
	for e, err := range ro.Ledgers().IterateLedgers(first, seq) {
		require.NoError(t, err)
		got[e.Seq] = append([]byte(nil), e.Bytes...) // e.Bytes is borrowed; clone before the next step
	}
	assert.Equal(t, want, got, "freeze reads are byte-identical through the warmup-skipped open")

	// Structural safety: the ledgers-only view has no index facade to hand out.
	assert.Panics(t, func() { ro.Events() }, "Events() on a ledgers-only view must fail loudly")
	assert.Panics(t, func() { ro.Txhash() }, "Txhash() on a ledgers-only view must fail loudly")
}

// TestIngestLedger_ClosedDBFails confirms a closed shared DB rejects ingest. The
// closed-store guard is Store.Batch's authoritative lifecycle RLock + checkOpen
// (the per-facade pre-checks were dropped in #30), so the surfaced sentinel is
// rocksdb.ErrStoreClosed.
func TestIngestLedger_ClosedDBFails(t *testing.T) {
	chunkID := chunk.ID(0)
	db, err := Open(tempDirs(t), chunkID, testSecrets{}, silentLogger())
	require.NoError(t, err)
	require.NoError(t, db.Close())

	raw := zeroTxLCM(t, chunkID.FirstLedger())
	_, err = ingestRaw(t, db, chunkID.FirstLedger(), raw)
	require.ErrorIs(t, err, rocksdb.ErrStoreClosed)
}

// ──────────────────────────── LCM fixtures ────────────────────────────

// lcmWithEvent builds a V2 LCM with one transaction carrying one contract event
// (topic="hotchunk_test"). Returns the wire bytes, the tx hash, and the event's
// first term.
func lcmWithEvent(t *testing.T, seq uint32) ([]byte, [32]byte, event.Term) {
	t.Helper()
	ev := buildContractEvent("hotchunk_test")
	meta := xdr.TransactionMeta{
		V:  4,
		V4: &xdr.TransactionMetaV4{Operations: []xdr.OperationMetaV2{{Events: []xdr.ContractEvent{ev}}}},
	}
	lcm, hash := buildLCMWithTx(t, seq, meta)
	raw, err := lcm.MarshalBinary()
	require.NoError(t, err)

	evBytes, err := ev.MarshalBinary()
	require.NoError(t, err)
	terms, err := event.TermsForBytes(evBytes)
	require.NoError(t, err)
	require.NotEmpty(t, terms)
	return raw, hash, terms[0]
}

func zeroTxLCM(t *testing.T, seq uint32) []byte {
	t.Helper()
	lcm, _ := buildLCM(t, seq, nil)
	raw, err := lcm.MarshalBinary()
	require.NoError(t, err)
	return raw
}

func buildContractEvent(topic string) xdr.ContractEvent {
	var contractID xdr.ContractId
	contractID[0] = 0xab
	contractID[1] = 0xcd
	sym := xdr.ScSymbol(topic)
	return xdr.ContractEvent{
		ContractId: &contractID,
		Type:       xdr.ContractEventTypeContract,
		Body: xdr.ContractEventBody{
			V: 0,
			V0: &xdr.ContractEventV0{
				Topics: []xdr.ScVal{{Type: xdr.ScValTypeScvSymbol, Sym: &sym}},
				Data:   xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &sym},
			},
		},
	}
}

func successResult() xdr.TransactionResult {
	opResults := []xdr.OperationResult{}
	return xdr.TransactionResult{
		FeeCharged: 100,
		Result: xdr.TransactionResultResult{
			Code:    xdr.TransactionResultCodeTxSuccess,
			Results: &opResults,
		},
	}
}

func buildLCMWithTx(t *testing.T, seq uint32, meta xdr.TransactionMeta) (xdr.LedgerCloseMeta, [32]byte) {
	t.Helper()
	lcm, hashes := buildLCM(t, seq, []xdr.TransactionMeta{meta})
	require.Len(t, hashes, 1)
	return lcm, hashes[0]
}

func buildLCM(t *testing.T, seq uint32, txMetas []xdr.TransactionMeta) (xdr.LedgerCloseMeta, [][32]byte) {
	t.Helper()
	phases := make([]xdr.TransactionPhase, 0, len(txMetas))
	txProcessing := make([]xdr.TransactionResultMetaV1, 0, len(txMetas))
	hashes := make([][32]byte, 0, len(txMetas))

	for _, meta := range txMetas {
		envelope := xdr.TransactionEnvelope{
			Type: xdr.EnvelopeTypeEnvelopeTypeTx,
			V1: &xdr.TransactionV1Envelope{
				Tx: xdr.Transaction{
					SourceAccount: xdr.MustMuxedAddress(keypair.MustRandom().Address()),
					Ext: xdr.TransactionExt{
						V:           1,
						SorobanData: &xdr.SorobanTransactionData{},
					},
				},
			},
		}
		hash, err := network.HashTransactionInEnvelope(envelope, testPassphrase)
		require.NoError(t, err)
		hashes = append(hashes, hash)

		txProcessing = append(txProcessing, xdr.TransactionResultMetaV1{
			TxApplyProcessing: meta,
			Result: xdr.TransactionResultPair{
				TransactionHash: hash,
				Result:          successResult(),
			},
		})
		comp := []xdr.TxSetComponent{{
			Type: xdr.TxSetComponentTypeTxsetCompTxsMaybeDiscountedFee,
			TxsMaybeDiscountedFee: &xdr.TxSetComponentTxsMaybeDiscountedFee{
				Txs: []xdr.TransactionEnvelope{envelope},
			},
		}}
		phases = append(phases, xdr.TransactionPhase{V: 0, V0Components: &comp})
	}

	lcm := xdr.LedgerCloseMeta{
		V: 2,
		V2: &xdr.LedgerCloseMetaV2{
			LedgerHeader: xdr.LedgerHeaderHistoryEntry{
				Header: xdr.LedgerHeader{
					ScpValue:  xdr.StellarValue{CloseTime: xdr.TimePoint(0)},
					LedgerSeq: xdr.Uint32(seq),
				},
			},
			TxSet: xdr.GeneralizedTransactionSet{
				V:       1,
				V1TxSet: &xdr.TransactionSetV1{Phases: phases},
			},
			TxProcessing: txProcessing,
		},
	}
	return lcm, hashes
}

// eventCount reads the hot events store's committed event count, failing the
// test on the (close-only) error the Reader contract allows.
func eventCount(t *testing.T, r interface{ EventCount() (uint32, error) }) uint32 {
	t.Helper()
	n, err := r.EventCount()
	require.NoError(t, err)
	return n
}

// readLedgerRaw is the owning read the stores no longer expose: WithLedger plus
// the copy. Nothing served keeps a whole ledger, so the copy belongs to the
// tests that assert on one rather than to an API sitting next to the pooled read.
func readLedgerRaw(r interface {
	WithLedger(seq uint32, fn func(raw []byte) error) error
}, seq uint32,
) ([]byte, error) {
	var out []byte
	err := r.WithLedger(seq, func(raw []byte) error {
		out = bytes.Clone(raw)
		return nil
	})
	return out, err
}

// The phase names are metric label values: a rename breaks dashboards and
// alerts, so the names are pinned here in run order.
func TestPhaseString_MetricLabels(t *testing.T) {
	want := [NumPhases]string{"extract", "ledgers", "txhash", "events", "commit", "apply"}
	for p := range NumPhases {
		assert.Equal(t, want[p], p.String(), "phase %d", p)
	}
	assert.Equal(t, "unknown", NumPhases.String())
}

func TestReopen_RebuildsTheTxhashWindowFromTheLedgers(t *testing.T) {
	chunkID := chunk.ID(0)
	first := chunkID.FirstLedger()
	dirs := tempDirs(t)

	db, err := Open(dirs, chunkID, testSecrets{}, silentLogger())
	require.NoError(t, err)
	const ledgers = 300 // one sealed window and 44 ledgers after it
	hashes := make([][32]byte, ledgers)
	for i := range uint32(ledgers) {
		var raw []byte
		raw, hashes[i], _ = lcmWithEvent(t, first+i)
		_, err = ingestRaw(t, db, first+i, raw)
		require.NoError(t, err)
	}
	require.NoError(t, db.Close())

	db2, err := Open(dirs, chunkID, testSecrets{}, silentLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db2.Close() })
	for i, hash := range hashes {
		seq, err := db2.Txhash().Get(hash)
		require.NoError(t, err)
		require.Equal(t, first+uint32(i), seq)
	}
}

// The freeze refuses a .bin secret other than the one the hot keys are
// blinded with.
func TestFreezeTxhashCold_RefusesAnotherSecret(t *testing.T) {
	db := openTestDB(t)
	_, err := db.FreezeTxhashCold(context.Background(), filepath.Join(t.TempDir(), "x.bin"), [16]byte{1},
		chunk.ID(0).FirstLedger(), 0)
	require.ErrorContains(t, err, "secret")
}

// TestOpen_RebuildsUnsealedEventsFromLedgers reopens a chunk whose newest
// events were never sealed and reads every event back as it was ingested.
func TestOpen_RebuildsUnsealedEventsFromLedgers(t *testing.T) {
	chunkID := chunk.ID(0)
	dirs := tempDirs(t)
	db, err := Open(dirs, chunkID, testSecrets{}, silentLogger())
	require.NoError(t, err)
	const ledgers = 300 // past one data window of 256 ledgers
	for i := range uint32(ledgers) {
		_, err := ingestRaw(t, db, chunkID.FirstLedger()+i, lcmWithEvents(t, chunkID.FirstLedger()+i, 2))
		require.NoError(t, err)
	}
	all := func(db *DB) []event.Payload {
		var out []event.Payload
		for p, err := range db.Events().All(context.Background()) {
			require.NoError(t, err)
			p.ContractEventBytes = bytes.Clone(p.ContractEventBytes)
			out = append(out, p)
		}
		return out
	}
	want := all(db)
	require.Len(t, want, 2*ledgers)
	require.NoError(t, db.Close())

	db, err = Open(dirs, chunkID, testSecrets{}, silentLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	last, sealed, err := storeOf(db).LastKey(event.DataCF)
	require.NoError(t, err)
	require.True(t, sealed, "one data window is sealed")
	require.Less(t, int(rocksdb.DecodeUint32(last)), len(want)-1, "the newest events are not")
	require.Equal(t, want, all(db))
}

// tempDirs are a fresh hot DB's two directories.
func tempDirs(t *testing.T) geometry.HotDirs {
	t.Helper()
	return geometry.NewLayout(t.TempDir()).HotChunkDirs(0)
}

// TestStats pins what a reading holds for each data type. The per-ledger
// commit writes the ledger and its event count. Transaction hashes and event
// payloads reach their column families only at a seal, as loaded files, so one
// flushed ledger gives the transaction hashes no data file.
func TestStats(t *testing.T) {
	first := chunk.ID(0).FirstLedger()
	db := openTestDB(t)

	stats, ok := db.Stats()
	require.True(t, ok)
	assert.Equal(t, Stats{}, stats, "a fresh DB has no data file")

	raw, _, _ := lcmWithEvent(t, first)
	_, err := ingestRaw(t, db, first, raw)
	require.NoError(t, err)
	stats, ok = db.Stats()
	require.True(t, ok)
	assert.Equal(t, Stats{}, stats, "not flushed yet")

	require.NoError(t, db.store.Flush())
	stats, ok = db.Stats()
	require.True(t, ok)
	assert.Positive(t, stats.LedgersSSTBytes)
	assert.Positive(t, stats.EventsSSTBytes, "the event count of the ledger")
	assert.Zero(t, stats.TxhashSSTBytes, "nothing sealed")

	require.NoError(t, db.Close())
	_, ok = db.Stats()
	assert.False(t, ok, "a closed DB gives no reading")
}

func TestStats_Add(t *testing.T) {
	sum := Stats{LedgersSSTBytes: 1, TxhashSSTBytes: 2, EventsSSTBytes: 3}
	sum.Add(Stats{LedgersSSTBytes: 10, TxhashSSTBytes: 20, EventsSSTBytes: 30})
	assert.Equal(t, Stats{LedgersSSTBytes: 11, TxhashSSTBytes: 22, EventsSSTBytes: 33}, sum)
}

// TestStats_CoversAllColumnFamilies pins that each column family of the DB is
// in one data type of a reading. A column family in none of them would use
// disk that no series shows. The default column family is not in a reading:
// it holds one small key, the txhash secret.
func TestStats_CoversAllColumnFamilies(t *testing.T) {
	db := openTestDB(t)
	for _, cf := range ColumnFamilies() {
		require.NoError(t, db.store.Put(cf, []byte("k"), []byte("v")))
	}
	require.NoError(t, db.store.Flush())

	raw, ok := db.store.Stats()
	require.True(t, ok)
	var onDisk uint64
	for cf, size := range raw.SSTBytes {
		if cf == "default" {
			continue
		}
		require.Positive(t, size, "column family %s", cf)
		onDisk += size
	}

	stats, ok := db.Stats()
	require.True(t, ok)
	assert.Equal(t, onDisk, stats.LedgersSSTBytes+stats.TxhashSSTBytes+stats.EventsSSTBytes)
}
