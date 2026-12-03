package ingest

import (
	"bytes"
	"context"
	"errors"
	"iter"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	sdkingest "github.com/stellar/go-stellar-sdk/ingest"
	"github.com/stellar/go-stellar-sdk/ingest/ledgerbackend"
	"github.com/stellar/go-stellar-sdk/keypair"
	"github.com/stellar/go-stellar-sdk/network"
	supportlog "github.com/stellar/go-stellar-sdk/support/log"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/feewindow"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/geometry"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/rpcv2test"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/event"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/hotchunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/ledger"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/txhash"
)

// termWindow asks a lookup for every id: the assertions are on whole terms.
var termWindow = event.IDRange{End: math.MaxUint32}

// testPassphrase is a network passphrase literal used only by the test fixtures
// (transaction-hash derivation); the package itself never hardcodes one.
const testPassphrase = "Public Global Stellar Network ; September 2015"

// testTxhashKey is the fixed routing master key the txhash fixtures use;
// index 0 matches the tests' fixed chunk 0.
var testTxhashKey = bytes.Repeat([]byte{0xA7}, 32)

// testTxhashSecret is the routing secret the ingested .bin keys are keyed with.
func testTxhashSecret() [stores.SecretLen]byte { return txhash.ColdIndexSecret(testTxhashKey, 0) }

// testTxhashSecretBytes is testTxhashSecret as a slice, for ingest.Config.TxhashSecret.
func testTxhashSecretBytes() []byte { s := testTxhashSecret(); return s[:] }

// testTxhashBase is the payload base of the tests' fixed chunk 0: the first
// ledger of its window, index 0.
var testTxhashBase = chunk.ID(0).FirstLedger()

// testTxhashBin is what the tests' chunk 0 .bin records in its header.
func testTxhashBin() txhash.ColdBin {
	return txhash.ColdBin{Secret: testTxhashSecret(), Base: testTxhashBase, Chunk: 0}
}

// testColdConfig enables every data type for the tests' chunk 0.
func testColdConfig() Config {
	return Config{
		Ledgers: true, Txhash: true, Events: true,
		TxhashSecret: testTxhashSecretBytes(), TxhashPayloadBase: testTxhashBase,
		EventsSecret: testEventsSecretBytes(),
	}
}

// testEventsSecret is the routing secret the events cold index builds use;
// chunk 0 matches the tests' fixed chunk 0.
func testEventsSecret() [stores.SecretLen]byte { return event.ColdIndexSecret(testTxhashKey, 0) }

// testEventsSecretBytes is testEventsSecret as a slice, for ingest.Config.EventsSecret.
func testEventsSecretBytes() []byte { s := testEventsSecret(); return s[:] }

// testHotSecrets is the secret source hot DBs open with: testTxhashKey is
// the catalog secret.
type testHotSecrets struct{}

func (testHotSecrets) Secret() [32]byte { return [32]byte(testTxhashKey) }

func (testHotSecrets) TxHashIndexLayout() geometry.TxHashIndexLayout {
	return geometry.NewLayout("").TxHashIndex()
}

// ───────────────────────── test metric sink ─────────────────────────

type hotPhaseCall struct {
	phase hotchunk.Phase
	dur   time.Duration
	items int
}

type coldCall struct {
	dataType string
	items    int
}

type stageCall struct {
	dataType string
	stage    string
	items    int
}

type coldExtractCall struct {
	items int
}

// testSink records every MetricSink call for assertions. Safe for concurrent
// use (the hot methods fire from the per-ledger ingestion goroutine).
type testSink struct {
	mu              sync.Mutex
	hotPhases       []hotPhaseCall
	hotLedgers      int
	coldIngests     []coldCall
	stages          []stageCall
	coldExtracts    []coldExtractCall // one entry per shared-walk ColdExtract call
	coldChunkTotals int
}

func (s *testSink) HotPhase(phase hotchunk.Phase, dur time.Duration, items int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hotPhases = append(s.hotPhases, hotPhaseCall{phase, dur, items})
}

func (s *testSink) HotLedger(time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hotLedgers++
}

func (s *testSink) ColdIngest(dataType string, _ time.Duration, items int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.coldIngests = append(s.coldIngests, coldCall{dataType, items})
}

func (s *testSink) ColdChunkTotal(time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.coldChunkTotals++
}

func (s *testSink) ColdExtract(_ time.Duration, items int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.coldExtracts = append(s.coldExtracts, coldExtractCall{items})
}

func (s *testSink) IngestStage(dataType, stage string, _ time.Duration, items int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stages = append(s.stages, stageCall{dataType, stage, items})
}

// stageCounts counts cold IngestStage calls keyed "dataType/stage".
func (s *testSink) stageCounts() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := map[string]int{}
	for _, c := range s.stages {
		m[c.dataType+"/"+c.stage]++
	}
	return m
}

// hotPhaseItems returns the items reported per hot phase, keyed by phase.
func (s *testSink) hotPhaseItems() map[hotchunk.Phase]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := map[hotchunk.Phase]int{}
	for _, c := range s.hotPhases {
		m[c.phase] += c.items
	}
	return m
}

// hotPhaseDurs returns the wall-clock reported per hot phase, keyed by phase.
func (s *testSink) hotPhaseDurs() map[hotchunk.Phase]time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := map[hotchunk.Phase]time.Duration{}
	for _, c := range s.hotPhases {
		m[c.phase] = c.dur
	}
	return m
}

// lastHotPhase returns the last phase reported: on a failed ledger, the phase
// that failed.
func (s *testSink) lastHotPhase() hotchunk.Phase {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hotPhases[len(s.hotPhases)-1].phase
}

func (s *testSink) coldDataTypes() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := map[string]int{}
	for _, c := range s.coldIngests {
		m[c.dataType]++
	}
	return m
}

// ───────────────────────── fake streams ─────────────────────────

// fakeStream is an in-memory ledgerbackend.LedgerStream. It yields LCM bytes for
// count ledgers from r.From() via gen. When count covers the whole requested
// range the driver's chunk-completeness check passes; a smaller count models a
// backend that ends early (used by the short-stream negative test).
type fakeStream struct {
	t     *testing.T
	count uint32
	gen   func(t *testing.T, seq uint32) []byte
}

var _ ledgerbackend.LedgerStream = (*fakeStream)(nil)

func (f *fakeStream) RawLedgers(
	_ context.Context, r ledgerbackend.Range, _ ...ledgerbackend.StreamOption,
) iter.Seq2[[]byte, error] {
	gen := f.gen
	if gen == nil {
		gen = marshalLCM
	}
	return func(yield func([]byte, error) bool) {
		for i := range f.count {
			seq := r.From() + i
			if !yield(gen(f.t, seq), nil) {
				return
			}
		}
	}
}

// fullStream yields exactly the requested chunk's full [First,Last] range using
// the given per-seq LCM generator (nil → cheap zero-tx LCMs).
//
//nolint:unparam // chunk-general helper; every current caller uses chunk 0
func fullStream(t *testing.T, chunkID chunk.ID, gen func(*testing.T, uint32) []byte) *fakeStream {
	t.Helper()
	return &fakeStream{
		t:     t,
		count: chunkID.LastLedger() - chunkID.FirstLedger() + 1,
		gen:   gen,
	}
}

// packPath returns a chunk's cold pack path under a per-type ledgers root. The
// production packPath moved into the ledger store package alongside NewPackStream,
// so tests keep their own copy for readback assertions.
func packPath(ledgersRoot string, c chunk.ID) string {
	return filepath.Join(ledgersRoot, c.BucketID(), ledger.PackName(c))
}

// sameDirs points both events roots at one directory — the shape a test that
// only cares about the files wants, and one the store supports even though a
// deployment must keep the two roots apart.
func sameDirs(dir string) event.ColdDirs { return event.ColdDirs{Data: dir, Index: dir, Scratch: dir} }

// coldDirsAt resolves chunk c's cold-artifact paths under one dir's per-type
// roots — mirroring what geometry.Layout derives in production, so the readback
// helpers (packPath/txhashBinPath) find what the ingesters wrote.
//
//nolint:unparam // chunk-general helper; every current caller uses chunk 0
func coldDirsAt(dir string, c chunk.ID) ColdDirs {
	return ColdDirs{
		LedgerPack: packPath(filepath.Join(dir, dataTypeLedgers), c),
		TxhashBin:  txhashBinPath(filepath.Join(dir, dataTypeTxhash)),
		TxhashRuns: filepath.Join(dir, "scratch", txhash.RunsDirName(c)),
		Events:     sameDirs(filepath.Join(dir, dataTypeEvents, c.BucketID())),
	}
}

// rawChunk opens s over chunkID's full [First,Last] range, returning the raw
// ledger iterator the source-blind WriteColdChunk and drain consume. Tests pass a
// fake LedgerStream (fakeStream/fullStream) and get its iterator here.
//
//nolint:unparam // chunk-general helper; every current caller uses chunk 0
func rawChunk(s ledgerbackend.LedgerStream, chunkID chunk.ID) iter.Seq2[[]byte, error] {
	return s.RawLedgers(context.Background(), ledgerbackend.BoundedRange(chunkID.FirstLedger(), chunkID.LastLedger()))
}

// ───────────────────────── LCM fixtures ─────────────────────────

// marshalLCM builds a minimal valid zero-transaction LedgerCloseMeta (V2) for
// the given ledger seq and returns its wire bytes.
func marshalLCM(t *testing.T, seq uint32) []byte {
	t.Helper()
	raw, err := buildLCM(t, seq, nil).MarshalBinary()
	require.NoError(t, err)
	return raw
}

// eventTopic is the symbol topic embedded by event-bearing fixtures; the same
// term key derives from it, so tests can look the event up in the index.
const eventTopic = "ingest_test"

// marshalLCMWithEvent builds a V2 LCM carrying one transaction with one
// operation-level contract event (topic=eventTopic). It returns the wire bytes,
// the transaction hash (for txhash lookups), and the event's first term (for
// event index lookups).
func marshalLCMWithEvent(t *testing.T, seq uint32) ([]byte, [32]byte, event.Term) {
	t.Helper()
	ev := buildContractEvent(eventTopic)
	meta := xdr.TransactionMeta{
		V:  4,
		V4: &xdr.TransactionMetaV4{Operations: []xdr.OperationMetaV2{{Events: []xdr.ContractEvent{ev}}}},
	}
	lcm, hash := buildLCMWithTx(t, seq, meta)
	rawBytes, err := lcm.MarshalBinary()
	require.NoError(t, err)

	evBytes, err := ev.MarshalBinary()
	require.NoError(t, err)
	terms, err := event.TermsForBytes(evBytes)
	require.NoError(t, err)
	require.NotEmpty(t, terms)
	return rawBytes, hash, terms[0]
}

// buildContractEvent returns a contract ContractEvent with a single symbol
// topic, mirroring the events-package test fixture.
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

// buildLCM builds a V2 LedgerCloseMeta from the given per-tx metas. With no metas
// it is a zero-transaction ledger.
func buildLCM(t *testing.T, seq uint32, txMetas []xdr.TransactionMeta) xdr.LedgerCloseMeta {
	t.Helper()
	lcm, _ := buildLCMReturningHashes(t, seq, txMetas)
	return lcm
}

// buildLCMWithTx builds a single-transaction V2 LCM and returns the tx hash.
func buildLCMWithTx(t *testing.T, seq uint32, meta xdr.TransactionMeta) (xdr.LedgerCloseMeta, [32]byte) {
	t.Helper()
	lcm, hashes := buildLCMReturningHashes(t, seq, []xdr.TransactionMeta{meta})
	require.Len(t, hashes, 1)
	return lcm, hashes[0]
}

// buildLCMReturningHashes assembles a V2 LedgerCloseMeta with one envelope per tx
// meta and returns the per-tx transaction hashes in order.
func buildLCMReturningHashes(
	t *testing.T, seq uint32, txMetas []xdr.TransactionMeta,
) (xdr.LedgerCloseMeta, [][32]byte) {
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

func testLogger() *supportlog.Entry {
	l := supportlog.New()
	l.SetLevel(logrus.ErrorLevel)
	return l
}

// viewOf marshals a zero-tx LCM fixture and returns it as a view.
func viewOf(t *testing.T, seq uint32) xdr.LedgerCloseMetaView {
	t.Helper()
	return xdr.LedgerCloseMetaView(marshalLCM(t, seq))
}

// extractFor runs the shared ExtractLedgerTxParts walk plus the close-time
// read over one raw ledger — what coldChunk.ingest hands the txhash/events
// writers. Tests that drive a single writer directly (no coldChunk) use it in
// place of the walk.
func extractFor(t *testing.T, raw []byte) ([]sdkingest.LedgerTxParts, int64) {
	t.Helper()
	view := xdr.LedgerCloseMetaView(raw)
	txParts, err := sdkingest.ExtractLedgerTxParts(view)
	require.NoError(t, err)
	closedAt, err := view.LedgerCloseTime()
	require.NoError(t, err)
	return txParts, closedAt
}

// marshalV0LCM builds a minimal V0 (pre-Soroban) LedgerCloseMeta with no
// transactions and returns its wire bytes. V0 LCMs carry no contract events,
// so the events ingesters record them as a zero-payload ledger.
func marshalV0LCM(t *testing.T, seq uint32) []byte {
	t.Helper()
	lcm := xdr.LedgerCloseMeta{V: 0, V0: &xdr.LedgerCloseMetaV0{
		LedgerHeader: xdr.LedgerHeaderHistoryEntry{
			Header: xdr.LedgerHeader{LedgerSeq: xdr.Uint32(seq)},
		},
	}}
	raw, err := lcm.MarshalBinary()
	require.NoError(t, err)
	return raw
}

// errAtSeqStream yields valid LCMs until it reaches errAtSeq, where it yields
// (nil, err) — modeling a backend that fails mid-stream. Used to exercise the
// drain RawLedgers error path.
type errAtSeqStream struct {
	t        *testing.T
	errAtSeq uint32
	err      error
}

var _ ledgerbackend.LedgerStream = (*errAtSeqStream)(nil)

func (s *errAtSeqStream) RawLedgers(
	_ context.Context, r ledgerbackend.Range, _ ...ledgerbackend.StreamOption,
) iter.Seq2[[]byte, error] {
	return func(yield func([]byte, error) bool) {
		for seq := r.From(); ; seq++ {
			if seq == s.errAtSeq {
				yield(nil, s.err)
				return
			}
			if !yield(marshalLCM(s.t, seq), nil) {
				return
			}
		}
	}
}

// ───────────────────────── per-writer unit tests ─────────────────────────

// TestLedgerColdWriter_Readback ingests one ledger via the cold ledger
// writer, finalizes, and reads back through the cold reader.
func TestLedgerColdWriter_Readback(t *testing.T) {
	chunkID := chunk.ID(0)
	seq := chunkID.FirstLedger()
	raw := marshalLCM(t, seq)
	coldDir := t.TempDir()

	ing, err := newLedgerCold(packPath(coldDir, chunkID), chunkID, nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, ing.close()) }()

	require.NoError(t, ing.write(seq, raw))
	require.NoError(t, ing.finalize(context.Background()))

	cr, err := ledger.OpenColdReader(packPath(coldDir, chunkID), nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, cr.Close()) }()
	got, err := readLedgerRaw(cr, seq)
	require.NoError(t, err)
	require.Equal(t, raw, got)
}

// txhashBinPath composes the documented raw-txhash chunk path under root for
// the tests' fixed chunk 0: {root}/{bucketID:05d}/{chunkID:08d}.bin.
func txhashBinPath(root string) string {
	c := chunk.ID(0)
	return filepath.Join(root, c.BucketID(), txhash.ColdBinName(c))
}

// TestTxhashColdWriter_Bin ingests two tx-bearing ledgers via the cold txhash
// writer, finalizes, and reads the .bin back through the store codec.
func TestTxhashColdWriter_Bin(t *testing.T) {
	chunkID := chunk.ID(0)
	first := chunkID.FirstLedger()
	coldDir := t.TempDir()

	ing, err := newTxhashCold(txhashBinPath(coldDir), filepath.Join(coldDir, "runs"), nil, testTxhashBin())
	require.NoError(t, err)
	defer func() { require.NoError(t, ing.close()) }()

	for _, seq := range []uint32{first, first + 1} {
		raw, _, _ := marshalLCMWithEvent(t, seq)
		txParts, _ := extractFor(t, raw)
		require.NoError(t, ing.write(seq, txParts))
	}
	require.NoError(t, ing.finalize(context.Background()))

	entries := rpcv2test.ReadColdBin(t, txhashBinPath(coldDir), testTxhashBin())
	require.Len(t, entries, 2)
}

// A writer that spilled runs merges them into the .bin it would have written
// from memory. Its runs directory, with what an earlier attempt left in it,
// is removed whether or not it spills or finalizes.
func TestTxhashColdWriter_SpilledRunsMergeToTheSameBin(t *testing.T) {
	first := chunk.ID(0).FirstLedger()
	ledgers := make([][]sdkingest.LedgerTxParts, 9)
	for i := range ledgers {
		raw, _, _ := marshalLCMWithEvent(t, first+uint32(i))
		ledgers[i], _ = extractFor(t, raw)
	}
	build := func(spillAt int, finalize bool) []byte {
		dir := t.TempDir()
		runs := filepath.Join(dir, "runs")
		plantStaleRun(t, runs)
		ing, err := newTxhashCold(txhashBinPath(dir), runs, nil, testTxhashBin())
		require.NoError(t, err)
		ing.spillAt = spillAt
		for i, txParts := range ledgers {
			require.NoError(t, ing.write(first+uint32(i), txParts))
		}
		if finalize {
			require.NoError(t, ing.finalize(context.Background()))
		}
		require.NoError(t, ing.close())
		require.NoDirExists(t, runs)
		if !finalize {
			return nil
		}
		b, err := os.ReadFile(txhashBinPath(dir))
		require.NoError(t, err)
		return b
	}
	require.Equal(t, build(txhashSpillEntries, true), build(2, true))
	build(2, false)
	build(txhashSpillEntries, false)
}

// A run is written in the background, and a failed write fails the build.
func TestTxhashColdWriter_FailedSpillFailsTheBuild(t *testing.T) {
	first := chunk.ID(0).FirstLedger()
	raw, _, _ := marshalLCMWithEvent(t, first)
	txParts, _ := extractFor(t, raw)
	dir := t.TempDir()
	runs := filepath.Join(dir, "runs")
	// A directory where the first run belongs fails its write.
	require.NoError(t, os.MkdirAll(filepath.Join(runs, "00000.bin"), 0o755))
	ing, err := newTxhashCold(txhashBinPath(dir), runs, nil, testTxhashBin())
	require.NoError(t, err)
	ing.spillAt = 1
	require.NoError(t, ing.write(first, txParts))
	require.ErrorContains(t, ing.finalize(context.Background()), "00000.bin")
	require.NoError(t, ing.close())
	require.NoDirExists(t, runs)
}

// A ledger outside the writer's chunk fails the build: the .bin's payloads
// name the chunk's ledgers only.
func TestTxhashColdWriter_RefusesALedgerOutsideTheChunk(t *testing.T) {
	seq := chunk.ID(1).FirstLedger()
	raw, _, _ := marshalLCMWithEvent(t, seq)
	txParts, _ := extractFor(t, raw)
	dir := t.TempDir()
	ing, err := newTxhashCold(txhashBinPath(dir), filepath.Join(dir, "runs"), nil, testTxhashBin())
	require.NoError(t, err)
	require.NoError(t, ing.write(seq, txParts))
	require.ErrorContains(t, ing.finalize(context.Background()), "outside chunk")
	require.NoError(t, ing.close())
	require.NoFileExists(t, txhashBinPath(dir))
}

// plantStaleRun leaves a run in dir as a crashed build would.
func plantStaleRun(t *testing.T, dir string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(dir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "99999.bin"), []byte("stale"), 0o600))
}

// TestEventsColdWriter_Readback ingests two event-bearing ledgers via the cold
// events writer, finalizes, and resolves the term through the cold reader.
func TestEventsColdWriter_Readback(t *testing.T) {
	chunkID := chunk.ID(0)
	first := chunkID.FirstLedger()
	coldDir := t.TempDir()

	ing, err := newEventsCold(sameDirs(filepath.Join(coldDir, chunkID.BucketID())), chunkID, nil, testEventsSecret())
	require.NoError(t, err)
	defer func() { require.NoError(t, ing.close()) }()

	var term event.Term
	for _, seq := range []uint32{first, first + 1} {
		raw, _, tk := marshalLCMWithEvent(t, seq)
		term = tk
		txParts, closedAt := extractFor(t, raw)
		require.NoError(t, ing.write(seq, closedAt, txParts))
	}
	require.NoError(t, ing.finalize(context.Background()))

	bucketDir := filepath.Join(coldDir, chunkID.BucketID())
	cr, err := event.OpenColdReader(chunkID, sameDirs(bucketDir), event.ColdReaderOptions{})
	require.NoError(t, err)
	defer func() { require.NoError(t, cr.Close()) }()
	cnt, err := cr.EventCount()
	require.NoError(t, err)
	require.Equal(t, uint32(2), cnt)
	bms, _, err := cr.LookupTerms(context.Background(), []event.Term{term}, termWindow)
	require.NoError(t, err)
	require.NotNil(t, bms[0])
	require.Equal(t, uint64(2), bms[0].GetCardinality())
}

// ───────────────────────── V0 (pre-Soroban) events handling ─────────────────────────

// TestEventsColdWriter_V0KeepsOffsetsContiguous ingests a V0 ledger followed by
// an event-bearing V2 ledger and asserts: the V0 ledger does not error, and the
// LedgerOffsets stay contiguous (both ledgers present, the event-bearing one's
// single event ID immediately follows the empty V0 ledger).
func TestEventsColdWriter_V0KeepsOffsetsContiguous(t *testing.T) {
	chunkID := chunk.ID(0)
	first := chunkID.FirstLedger()
	coldDir := t.TempDir()

	ing, err := newEventsCold(sameDirs(filepath.Join(coldDir, chunkID.BucketID())), chunkID, nil, testEventsSecret())
	require.NoError(t, err)
	defer func() { require.NoError(t, ing.close()) }()

	// Ledger `first`: V0 → zero events, no error.
	v0Parts, v0ClosedAt := extractFor(t, marshalV0LCM(t, first))
	require.NoError(t, ing.write(first, v0ClosedAt, v0Parts))
	// Ledger `first+1`: one contract event.
	rawEv, _, term := marshalLCMWithEvent(t, first+1)
	evParts, evClosedAt := extractFor(t, rawEv)
	require.NoError(t, ing.write(first+1, evClosedAt, evParts))
	require.NoError(t, ing.finalize(context.Background()))

	bucketDir := filepath.Join(coldDir, chunkID.BucketID())
	cr, err := event.OpenColdReader(chunkID, sameDirs(bucketDir), event.ColdReaderOptions{})
	require.NoError(t, err)
	defer func() { require.NoError(t, cr.Close()) }()

	// One event total, from the V2 ledger.
	cnt, err := cr.EventCount()
	require.NoError(t, err)
	require.Equal(t, uint32(1), cnt)

	// Offsets are contiguous: both ledgers recorded, V0 contributes [0,0), the
	// event-bearing ledger contributes exactly event ID 0.
	offsets, err := cr.Offsets()
	require.NoError(t, err)
	require.Equal(t, 2, offsets.LedgerCount(), "both V0 and V2 ledgers recorded")
	require.Equal(t, first, offsets.StartLedger())
	v0Start, v0End, err := offsets.EventIDs(first)
	require.NoError(t, err)
	require.Equal(t, uint32(0), v0Start)
	require.Equal(t, uint32(0), v0End, "V0 ledger has an empty event range")
	evStart, evEnd, err := offsets.EventIDs(first + 1)
	require.NoError(t, err)
	require.Equal(t, uint32(0), evStart, "event ID follows the empty V0 ledger contiguously")
	require.Equal(t, uint32(1), evEnd)

	// And the event is queryable by its term.
	bms, _, err := cr.LookupTerms(context.Background(), []event.Term{term}, termWindow)
	require.NoError(t, err)
	require.NotNil(t, bms[0])
	require.Equal(t, uint64(1), bms[0].GetCardinality())
}

// TestWriteColdChunk_EventlessChunk_FullyReadable drives a full cold chunk of V0
// (pre-Soroban, eventless) ledgers with Events enabled — the common backfill
// case for early history. The whole chunk has zero contract events;
// the events index writer publishes a valid EMPTY index for it, so all
// three cold artifacts exist and the chunk is fully readable: a term-filtered
// Lookup resolves to "no matches" through the ordinary path instead of a
// missing-file error.
func TestWriteColdChunk_EventlessChunk_FullyReadable(t *testing.T) {
	chunkID := chunk.ID(0)
	coldDir := t.TempDir()
	logger := testLogger()
	sink := &testSink{}

	// Every ledger in the chunk is a V0 (pre-Soroban) ledger → zero events.
	require.NoError(t, WriteColdChunk(
		context.Background(), logger, chunkID, rawChunk(fullStream(t, chunkID, marshalV0LCM), chunkID),
		coldDirsAt(coldDir, chunkID), sink, Config{Events: true, EventsSecret: testEventsSecretBytes()},
	))

	bucketDir := filepath.Join(coldDir, dataTypeEvents, chunkID.BucketID())

	// All three cold artifacts exist (events.pack + the empty index pair).
	for _, name := range []string{
		event.EventsPackName(chunkID),
		event.IndexPackName(chunkID),
		event.IndexHashName(chunkID),
	} {
		_, statErr := os.Stat(filepath.Join(bucketDir, name))
		require.NoError(t, statErr, "eventless chunk must publish %s", name)
	}

	// The chunk is readable end to end: zero events, and a filtered lookup
	// misses cleanly rather than erroring on a missing index.
	cr, err := event.OpenColdReader(chunkID, sameDirs(bucketDir), event.ColdReaderOptions{})
	require.NoError(t, err)
	defer func() { require.NoError(t, cr.Close()) }()
	cnt, err := cr.EventCount()
	require.NoError(t, err)
	require.Zero(t, cnt)
	anyTerm := event.NewTerm(event.FieldContractID, []byte("any"))
	bms, _, lerr := cr.LookupTerms(context.Background(), []event.Term{anyTerm}, termWindow)
	require.NoError(t, lerr)
	require.Nil(t, bms[0], "a term with no matching events misses cleanly (nil bitmap)")

	// Metrics still fired: one aggregate per-chunk, one (clean) per-ingester.
	require.Equal(t, 1, sink.coldChunkTotals, "ColdChunkTotal must fire for an eventless chunk")
	require.Equal(t, 1, sink.coldDataTypes()[dataTypeEvents], "one ColdIngest for events")
}

// ───────────────────────── coldChunk tests ─────────────────────────

// TestColdChunk_Success drives ledger+txhash+events cold writers through a
// coldChunk and asserts readback plus the metrics signals.
func TestColdChunk_Success(t *testing.T) {
	chunkID := chunk.ID(0)
	first := chunkID.FirstLedger()
	coldDir := t.TempDir()
	sink := &testSink{}

	cc, err := openColdChunk(coldDirsAt(coldDir, chunkID), chunkID, sink, testColdConfig())
	require.NoError(t, err)
	defer func() { require.NoError(t, cc.close()) }()

	var term event.Term
	for _, seq := range []uint32{first, first + 1} {
		raw, _, tk := marshalLCMWithEvent(t, seq)
		term = tk
		require.NoError(t, cc.ingest(seq, xdr.LedgerCloseMetaView(raw)))
	}
	require.NoError(t, cc.finalize(context.Background()))

	// Ledger cold readback: tx hashes use random keypairs, so bytes can't be
	// regenerated for comparison — assert the boundary ledger reads back and
	// decodes to the right sequence.
	lcr, err := ledger.OpenColdReader(packPath(filepath.Join(coldDir, dataTypeLedgers), chunkID), nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, lcr.Close()) }()
	gotFirst, err := readLedgerRaw(lcr, first)
	require.NoError(t, err)
	var decoded xdr.LedgerCloseMeta
	require.NoError(t, decoded.UnmarshalBinary(gotFirst))
	require.Equal(t, first, decoded.LedgerSequence())

	// Events cold readback.
	ecr, err := event.OpenColdReader(
		chunkID, sameDirs(filepath.Join(coldDir, dataTypeEvents, chunkID.BucketID())), event.ColdReaderOptions{})
	require.NoError(t, err)
	defer func() { require.NoError(t, ecr.Close()) }()
	bms, _, err := ecr.LookupTerms(context.Background(), []event.Term{term}, termWindow)
	require.NoError(t, err)
	require.Equal(t, uint64(2), bms[0].GetCardinality())

	// Txhash .bin count.
	binEntries := rpcv2test.ReadColdBin(t, txhashBinPath(filepath.Join(coldDir, dataTypeTxhash)), testTxhashBin())
	require.Len(t, binEntries, 2)

	// Metrics: the writers report nothing by themselves. WriteColdChunk owns
	// both report and the aggregate ColdChunkTotal (see the driver tests).
	require.Zero(t, sink.coldChunkTotals, "the aggregate belongs to WriteColdChunk, not coldChunk")
	require.Empty(t, sink.coldIngests, "finalize must not report the per-writer signals")
	cc.report()
	cdt := sink.coldDataTypes()
	require.Equal(t, 1, cdt[dataTypeLedgers])
	require.Equal(t, 1, cdt[dataTypeTxhash])
	require.Equal(t, 1, cdt[dataTypeEvents])

	// The shared per-ledger walk fires ONE ColdExtract per ledger — not one per
	// consuming type.
	require.Len(t, sink.coldExtracts, 2, "one shared extract walk per ledger")

	// Per-stage signals: the per-ledger stages fire once per (non-empty) ledger,
	// the per-chunk finalize stage once per writer. The exact map is asserted so
	// an unexpected stage emission (or a missing one) also fails — events emits
	// term_index/write for every ledger, and txhash does only its finalize sort +
	// .bin write (its cheap per-ledger accumulate folds into the ColdIngest
	// total).
	require.Equal(t, map[string]int{
		dataTypeLedgers + "/" + stageWrite:    2,
		dataTypeLedgers + "/" + stageFinalize: 1,
		dataTypeTxhash + "/" + stageFinalize:  1,
		dataTypeEvents + "/" + stageTermIndex: 2,
		dataTypeEvents + "/" + stageWrite:     2,
		dataTypeEvents + "/" + stageFinalize:  1,
	}, sink.stageCounts())

	// close adds no ColdIngest to the three that report sent.
	require.NoError(t, cc.close())
	require.Len(t, sink.coldIngests, 3, "close must not report per-writer signals")
}

// TestColdChunk_MidChunkFailure_NoArtifact aborts a chunk mid-ingest: the first
// ledger lands in both writers, then the second ledger's shared extract walk
// fails on garbage LCM bytes — AFTER the ledgers writer already appended them
// (the raw append does not decode). finalize must not run (coldChunk contract);
// close drops the partial ledger pack, so no finalized artifact remains, and
// neither writer reports a per-writer ColdIngest: only WriteColdChunk reports
// them, and only for a successful attempt.
func TestColdChunk_MidChunkFailure_NoArtifact(t *testing.T) {
	chunkID := chunk.ID(0)
	first := chunkID.FirstLedger()
	coldDir := t.TempDir()
	sink := &testSink{}

	cc, err := openColdChunk(coldDirsAt(coldDir, chunkID), chunkID, sink,
		Config{Ledgers: true, Events: true, EventsSecret: testEventsSecretBytes()})
	require.NoError(t, err)

	require.NoError(t, cc.ingest(first, viewOf(t, first)))

	garbage := bytes.Repeat([]byte{0xff}, 16)
	err = cc.ingest(first+1, xdr.LedgerCloseMetaView(garbage))
	require.Error(t, err)
	require.Contains(t, err.Error(), "extract ledger tx parts", "the shared walk rejects the garbage ledger")

	// The failed walk is metered: a ColdExtract with no items (its one metric —
	// no writer ran for that ledger), after the first ledger's clean one.
	require.Len(t, sink.coldExtracts, 2)
	require.Zero(t, sink.coldExtracts[1].items, "the failed shared walk reports no items")

	// Nothing is reported: the writers do not report by themselves.
	require.Empty(t, sink.coldDataTypes(), "no per-writer ColdIngest on the shared-walk failure path")

	// Close drops partials; still no per-writer sample.
	require.NoError(t, cc.close())
	require.Empty(t, sink.coldDataTypes(), "an abandoned chunk emits no per-writer ColdIngest")

	// No finalized ledger pack must exist.
	path := packPath(filepath.Join(coldDir, dataTypeLedgers), chunkID)
	_, statErr := os.Stat(path)
	require.True(t, os.IsNotExist(statErr), "expected no cold ledger artifact at %s, stat err: %v", path, statErr)
}

// TestColdWriter_Failure_ReportsNothing drives a real cold ledger writer so its
// OWN write fails, then close. The failure is an out-of-order seq: the per-chunk
// ColdWriter expects the chunk's first ledger, so AppendLedger rejects a later
// one. The failed writer reports no ColdIngest.
func TestColdWriter_Failure_ReportsNothing(t *testing.T) {
	chunkID := chunk.ID(0)
	coldDir := t.TempDir()
	sink := &testSink{}

	cc, err := openColdChunk(coldDirsAt(coldDir, chunkID), chunkID, sink, Config{Ledgers: true})
	require.NoError(t, err)

	// An out-of-order seq makes the writer's own AppendLedger fail inside write.
	// (drain would never feed this — the test targets the writer's metric path
	// directly.)
	wrongSeq := chunkID.FirstLedger() + 5
	require.Error(t, cc.ingest(wrongSeq, viewOf(t, wrongSeq)))
	require.Empty(t, sink.coldIngests, "a failed write reports no ColdIngest")

	// finalize is skipped on this path; close reports nothing.
	require.NoError(t, cc.close())
	require.Empty(t, sink.coldIngests, "close reports no ColdIngest")
}

// ───────────────────────── metrics sink tests ─────────────────────────

// TestPrometheusSink_Smoke asserts NewPrometheusSink registers without panic and
// its methods don't error.
func TestPrometheusSink_Smoke(t *testing.T) {
	reg := prometheus.NewRegistry()
	require.NotPanics(t, func() {
		sink := NewPrometheusSink(reg, "test")
		// The six hot per-ledger phases: extract/commit/apply carry no items, the
		// write phases carry per-type volume.
		sink.HotPhase(hotchunk.PhaseExtract, time.Millisecond, 0)
		sink.HotPhase(hotchunk.PhaseLedgers, time.Millisecond, 1)
		sink.HotPhase(hotchunk.PhaseTxhash, time.Millisecond, 5)
		sink.HotPhase(hotchunk.PhaseEvents, time.Millisecond, 3)
		sink.HotPhase(hotchunk.PhaseCommit, time.Millisecond, 0)
		sink.HotPhase(hotchunk.PhaseApply, time.Millisecond, 0)
		sink.HotLedger(6 * time.Millisecond)
		sink.ColdIngest(dataTypeTxhash, time.Second, 100)
		sink.ColdChunkTotal(time.Second)
		sink.ColdExtract(time.Millisecond, 3)
		sink.ColdExtract(time.Millisecond, 0)
		sink.IngestStage(dataTypeEvents, stageFinalize, time.Second, 0)
	})

	mfs, err := reg.Gather()
	require.NoError(t, err)
	require.NotEmpty(t, mfs)
}

// The phase label values are what dashboards and alerts select on: every phase
// has a series from startup, under these names.
func TestPrometheusSink_PhaseLabelValues(t *testing.T) {
	reg := prometheus.NewRegistry()
	NewPrometheusSink(reg, "test")

	mfs, err := reg.Gather()
	require.NoError(t, err)
	var phases []string
	for _, mf := range mfs {
		if !strings.HasSuffix(mf.GetName(), "_phase_duration_seconds") {
			continue
		}
		for _, m := range mf.GetMetric() {
			require.Len(t, m.GetLabel(), 1)
			require.Equal(t, "phase", m.GetLabel()[0].GetName())
			phases = append(phases, m.GetLabel()[0].GetValue())
		}
	}
	slices.Sort(phases)
	assert.Equal(t, "apply,commit,events,extract,ledgers,txhash", strings.Join(phases, ","))
}

// TestPrometheusSink_Metrics asserts the exported families: their names (no
// error counter), the live items counter's data_type series (no series for the
// phases that write no items), one ledger_duration sample per HotLedger, the
// chunk items counter, and the chunk duration histogram, which has no label.
func TestPrometheusSink_Metrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	sink := NewPrometheusSink(reg, "test")
	sink.HotPhase(hotchunk.PhaseExtract, time.Millisecond, 0)
	sink.HotPhase(hotchunk.PhaseLedgers, time.Millisecond, 1)
	sink.HotPhase(hotchunk.PhaseTxhash, time.Millisecond, 5)
	sink.HotPhase(hotchunk.PhaseEvents, time.Millisecond, 3)
	// Items on a phase with no data type are dropped, not a nil-counter panic.
	sink.HotPhase(hotchunk.PhaseCommit, time.Millisecond, 7)
	sink.HotLedger(5 * time.Millisecond)
	// Cold: one ColdIngest per writer of a successful chunk attempt.
	sink.ColdIngest(dataTypeTxhash, time.Second, 40)
	sink.ColdIngest(dataTypeEvents, time.Second, 100)
	sink.ColdExtract(time.Millisecond, 0)
	sink.ColdChunkTotal(time.Second)
	sink.ColdChunkTotal(time.Second)

	mfs, err := reg.Gather()
	require.NoError(t, err)
	names := make([]string, 0, len(mfs))
	items := map[string]float64{}
	chunkItems := map[string]float64{}
	var chunks uint64
	for _, mf := range mfs {
		names = append(names, mf.GetName())
		switch mf.GetName() {
		case "test_ingest_items_total":
			for _, m := range mf.GetMetric() {
				require.Len(t, m.GetLabel(), 1)
				require.Equal(t, "data_type", m.GetLabel()[0].GetName())
				items[m.GetLabel()[0].GetValue()] = m.GetCounter().GetValue()
			}
		case "test_ingest_ledger_duration_seconds":
			require.Len(t, mf.GetMetric(), 1)
			h := mf.GetMetric()[0].GetHistogram()
			assert.Equal(t, uint64(1), h.GetSampleCount())
			// A ledger takes milliseconds: the buckets must resolve below 5ms.
			assert.InDelta(t, 0.001, h.GetBucket()[0].GetUpperBound(), 1e-9)
		case "test_ingest_phase_duration_seconds":
			assert.Len(t, mf.GetMetric(), int(hotchunk.NumPhases), "one series per phase")
		case "test_ingest_chunk_items_total":
			for _, m := range mf.GetMetric() {
				require.Len(t, m.GetLabel(), 1)
				require.Equal(t, "data_type", m.GetLabel()[0].GetName())
				chunkItems[m.GetLabel()[0].GetValue()] = m.GetCounter().GetValue()
			}
		case "test_ingest_chunk_duration_seconds":
			require.Len(t, mf.GetMetric(), 1)
			require.Empty(t, mf.GetMetric()[0].GetLabel())
			chunks = mf.GetMetric()[0].GetHistogram().GetSampleCount()
		}
	}
	assert.ElementsMatch(t, []string{
		"test_ingest_items_total",
		"test_ingest_ledger_duration_seconds",
		"test_ingest_phase_duration_seconds",
		"test_ingest_chunk_duration_seconds",
		"test_ingest_chunk_writer_duration_seconds",
		"test_ingest_chunk_items_total",
		"test_ingest_chunk_stage_duration_seconds",
		"test_ingest_chunk_extract_duration_seconds",
	}, names)
	assert.Equal(t, map[string]float64{"ledgers": 1, "txhash": 5, "events": 3}, items)
	assert.Equal(t, map[string]float64{"ledgers": 0, "txhash": 40, "events": 100}, chunkItems)
	assert.Equal(t, uint64(2), chunks, "one sample per successful attempt")
}

// ───────────────────────── cold driver tests ─────────────────────────

func TestWriteColdChunk_RoundTrip(t *testing.T) {
	chunkID := chunk.ID(0)
	first, last := chunkID.FirstLedger(), chunkID.LastLedger()
	stream := fullStream(t, chunkID, nil)

	coldDir := t.TempDir()
	logger := supportlog.New()
	endLogs := logger.StartTest(logrus.InfoLevel)
	sink := &testSink{}

	require.NoError(t, WriteColdChunk(
		context.Background(), logger, chunkID, rawChunk(stream, chunkID),
		coldDirsAt(coldDir, chunkID), sink, Config{Ledgers: true},
	))

	// The completion log carries the item counts of the enabled writers only.
	var written []logrus.Entry
	for _, e := range endLogs() {
		if e.Message == "cold chunk written" {
			written = append(written, e)
		}
	}
	require.Len(t, written, 1)
	assert.Equal(t, int(last-first+1), written[0].Data["ledgers"])
	assert.Equal(t, chunkID.String(), written[0].Data["chunk"])
	assert.NotContains(t, written[0].Data, "events", "a disabled writer has no count")
	require.Equal(t, 1, sink.coldChunkTotals, "the successful attempt reports once")
	require.Equal(t, []coldCall{{dataTypeLedgers, int(last - first + 1)}}, sink.coldIngests,
		"the successful attempt reports each enabled writer once, with its items")

	path := packPath(filepath.Join(coldDir, dataTypeLedgers), chunkID)
	cr, err := ledger.OpenColdReader(path, nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, cr.Close()) }()

	rawFirst, err := readLedgerRaw(cr, first)
	require.NoError(t, err)
	require.Equal(t, marshalLCM(t, first), rawFirst)
	rawLast, err := readLedgerRaw(cr, last)
	require.NoError(t, err)
	require.Equal(t, marshalLCM(t, last), rawLast)

	require.Equal(t, 1, sink.coldChunkTotals)
	require.Equal(t, 1, sink.coldDataTypes()[dataTypeLedgers])
}

// eventRichLedger builds a multi-tx, multi-event ledger: tx0 with two op events,
// tx1 with BeforeAllTxs + AfterTx stage events straddling one op event, tx2 with
// no events. It exercises cross-tx and cross-stage cursor ordering, so the
// byte-identity check below is a real ordering test, not a single-event smoke.
func eventRichLedger(t *testing.T, seq uint32) []byte {
	t.Helper()
	tx0 := xdr.TransactionMeta{V: 4, V4: &xdr.TransactionMetaV4{
		Operations: []xdr.OperationMetaV2{{Events: []xdr.ContractEvent{
			buildContractEvent("a"), buildContractEvent("b"),
		}}},
	}}
	tx1 := xdr.TransactionMeta{V: 4, V4: &xdr.TransactionMetaV4{
		Events: []xdr.TransactionEvent{
			{Stage: xdr.TransactionEventStageTransactionEventStageBeforeAllTxs, Event: buildContractEvent("fee")},
			{Stage: xdr.TransactionEventStageTransactionEventStageAfterTx, Event: buildContractEvent("refund")},
		},
		Operations: []xdr.OperationMetaV2{{Events: []xdr.ContractEvent{buildContractEvent("c")}}},
	}}
	tx2 := xdr.TransactionMeta{V: 4, V4: &xdr.TransactionMetaV4{}}
	raw, err := buildLCM(t, seq, []xdr.TransactionMeta{tx0, tx1, tx2}).MarshalBinary()
	require.NoError(t, err)
	return raw
}

// TestWriteColdChunk_ByteIdentity_SharedWalk is the #836 invariant guard: the
// single-walk cold path must produce artifacts byte-identical to the old
// two-walk path. It drives the real WriteColdChunk entrypoint over a chunk with
// several rich sentinel ledgers and compares the artifacts to INDEPENDENT
// reference computations:
//
//   - txhash .bin vs. sorted, truncated entries built from an independent
//     ExtractLedgerTxParts run over the same fixtures (`.Hash`/`.InnerHash` per
//     element) — so an entry-by-entry match proves the ingester's shared walk
//     dropped or reshaped no hash.
//   - events per-term bitmaps + count vs. an independent PayloadsFromLedgerEvents
//     shaping, with chunk-relative event IDs assigned in ingest (ascending-seq)
//     order — proving the event-ID assignment is unchanged.
//
//nolint:funlen // one invariant, two inline reference computations — splitting would obscure it
func TestWriteColdChunk_ByteIdentity_SharedWalk(t *testing.T) {
	chunkID := chunk.ID(0)
	first := chunkID.FirstLedger()
	coldDir := t.TempDir()

	// Rich sentinels scattered across the chunk; the rest are cheap zero-tx
	// ledgers (no hashes, no events). Capture each sentinel's raw for the
	// reference computations.
	sentinels := []uint32{first, first + 1, first + 7}
	raws := map[uint32][]byte{}
	gen := func(tt *testing.T, seq uint32) []byte {
		if slices.Contains(sentinels, seq) {
			raw := eventRichLedger(tt, seq)
			raws[seq] = raw
			return raw
		}
		return marshalLCM(tt, seq)
	}
	require.NoError(t, WriteColdChunk(
		context.Background(), testLogger(), chunkID, rawChunk(fullStream(t, chunkID, gen), chunkID),
		coldDirsAt(coldDir, chunkID), nil, testColdConfig(),
	))

	// Reference #1 — txhash: sorted, keyed entries for every resolvable
	// hash (outer, plus a fee-bump's inner) over the sentinels.
	var wantEntries []txhash.ColdEntry
	for _, seq := range sentinels {
		txParts, err := sdkingest.ExtractLedgerTxParts(xdr.LedgerCloseMetaView(raws[seq]))
		require.NoError(t, err)
		for i := range txParts {
			wantEntries = append(wantEntries, txhash.ColdEntry{
				Key: txhash.RoutingKey(testTxhashSecret(), txParts[i].Hash),
				Seq: seq,
			})
			if txParts[i].FeeBump {
				wantEntries = append(wantEntries, txhash.ColdEntry{
					Key: txhash.RoutingKey(testTxhashSecret(), txParts[i].InnerHash),
					Seq: seq,
				})
			}
		}
	}
	slices.SortFunc(wantEntries, func(a, b txhash.ColdEntry) int { return bytes.Compare(a.Key[:], b.Key[:]) })
	gotEntries := rpcv2test.ReadColdBin(t, txhashBinPath(filepath.Join(coldDir, dataTypeTxhash)), testTxhashBin())
	require.Equal(t, wantEntries, gotEntries, "cold .bin must hold every resolvable hash, sorted and keyed")

	// Reference #2 — events: PayloadsFromLedgerEvents with chunk-relative IDs
	// assigned in ingest (ascending-seq) order, mapped to their terms.
	wantTermIDs := map[event.Term][]uint32{}
	var nextID uint32
	for _, seq := range sentinels {
		view := xdr.LedgerCloseMetaView(raws[seq])
		txParts, err := sdkingest.ExtractLedgerTxParts(view)
		require.NoError(t, err)
		closedAt, err := view.LedgerCloseTime()
		require.NoError(t, err)
		payloads, err := event.PayloadsFromLedgerEvents(txParts, seq, closedAt)
		require.NoError(t, err)
		for i := range payloads {
			terms, kerr := event.TermsForBytes(payloads[i].ContractEventBytes)
			require.NoError(t, kerr)
			for _, term := range terms {
				wantTermIDs[term] = append(wantTermIDs[term], nextID)
			}
			nextID++
		}
	}
	require.NotEmpty(t, wantTermIDs, "sentinels must carry events")

	ecr, err := event.OpenColdReader(
		chunkID, sameDirs(filepath.Join(coldDir, dataTypeEvents, chunkID.BucketID())), event.ColdReaderOptions{})
	require.NoError(t, err)
	defer func() { require.NoError(t, ecr.Close()) }()

	cnt, err := ecr.EventCount()
	require.NoError(t, err)
	require.Equal(t, nextID, cnt, "cold event count must match the reference payload count")

	terms := make([]event.Term, 0, len(wantTermIDs))
	for k := range wantTermIDs {
		terms = append(terms, k)
	}
	bms, _, err := ecr.LookupTerms(context.Background(), terms, termWindow)
	require.NoError(t, err)
	for i, k := range terms {
		require.NotNil(t, bms[i], "term %d present in reference must resolve", i)
		require.Equal(t, wantTermIDs[k], bms[i].ToArray(),
			"cold term bitmap must carry the same event IDs as the shaping reference")
	}
}

// TestWriteColdChunk_ShortStream_NoArtifact verifies a short stream makes WriteColdChunk error
// AND never produces a finalized cold artifact (completeness runs before
// Finalize, deferred Close drops the partial). The ledgers writer wrote three
// ledgers before the failure, and the failed attempt reports none of them: the
// retry writes them again.
func TestWriteColdChunk_ShortStream_NoArtifact(t *testing.T) {
	chunkID := chunk.ID(0)
	coldDir := t.TempDir()
	logger := testLogger()

	sink := &testSink{}
	short := &fakeStream{t: t, count: 3}
	err := WriteColdChunk(
		context.Background(), logger, chunkID, rawChunk(short, chunkID),
		coldDirsAt(coldDir, chunkID), sink, Config{Ledgers: true},
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "ended at")
	require.Empty(t, sink.coldIngests, "a failed attempt reports no per-writer ColdIngest")
	require.Zero(t, sink.coldChunkTotals, "a failed attempt reports no ColdChunkTotal")

	path := packPath(filepath.Join(coldDir, dataTypeLedgers), chunkID)
	_, statErr := os.Stat(path)
	require.True(t, os.IsNotExist(statErr), "expected no cold artifact at %s, stat err: %v", path, statErr)
}

// TestWriteColdChunk_Panic_NotReportedAsWritten: while a panic unwinds, the
// named result is still nil and close succeeds. The deferred functions must not
// report the metrics or log "cold chunk written".
func TestWriteColdChunk_Panic_NotReportedAsWritten(t *testing.T) {
	chunkID := chunk.ID(0)
	logger := supportlog.New()
	endLogs := logger.StartTest(logrus.InfoLevel)
	sink := &testSink{}

	panicking := func(func([]byte, error) bool) { panic("source panic") }
	require.PanicsWithValue(t, "source panic", func() {
		_ = WriteColdChunk(
			context.Background(), logger, chunkID, panicking,
			coldDirsAt(t.TempDir(), chunkID), sink, Config{Ledgers: true},
		)
	})

	require.Zero(t, sink.coldChunkTotals, "a panicked attempt reports no ColdChunkTotal")
	require.Empty(t, sink.coldIngests, "a panicked attempt reports no per-writer ColdIngest")
	for _, e := range endLogs() {
		require.NotEqual(t, "cold chunk written", e.Message)
	}
}

// TestWriteColdChunk_TxhashCold_Bin runs the cold txhash driver over a chunk whose
// sentinel ledgers carry one tx each and asserts the .bin entry count.
func TestWriteColdChunk_TxhashCold_Bin(t *testing.T) {
	chunkID := chunk.ID(0)
	first := chunkID.FirstLedger()
	coldDir := t.TempDir()
	logger := testLogger()

	txSeqs := map[uint32]bool{first: true, first + 1: true}
	gen := func(tt *testing.T, seq uint32) []byte {
		if txSeqs[seq] {
			raw, _, _ := marshalLCMWithEvent(tt, seq)
			return raw
		}
		return marshalLCM(tt, seq)
	}

	require.NoError(t, WriteColdChunk(
		context.Background(), logger, chunkID, rawChunk(fullStream(t, chunkID, gen), chunkID),
		coldDirsAt(coldDir, chunkID), nil,
		Config{Txhash: true, TxhashSecret: testTxhashSecretBytes(), TxhashPayloadBase: testTxhashBase},
	))

	entries := rpcv2test.ReadColdBin(t, txhashBinPath(filepath.Join(coldDir, dataTypeTxhash)), testTxhashBin())
	require.Len(t, entries, len(txSeqs))
}

// TestWriteColdChunk_EventsCold_Readback runs the cold events driver over a chunk whose
// sentinel ledgers carry one event each and resolves the term post-Finalize.
func TestWriteColdChunk_EventsCold_Readback(t *testing.T) {
	chunkID := chunk.ID(0)
	first := chunkID.FirstLedger()
	coldDir := t.TempDir()
	logger := testLogger()

	evSeqs := map[uint32]bool{first: true, first + 1: true}
	var term event.Term
	gen := func(tt *testing.T, seq uint32) []byte {
		if evSeqs[seq] {
			raw, _, tk := marshalLCMWithEvent(tt, seq)
			term = tk
			return raw
		}
		return marshalLCM(tt, seq)
	}

	require.NoError(t, WriteColdChunk(
		context.Background(), logger, chunkID, rawChunk(fullStream(t, chunkID, gen), chunkID),
		coldDirsAt(coldDir, chunkID), nil, Config{Events: true, EventsSecret: testEventsSecretBytes()},
	))

	bucketDir := filepath.Join(coldDir, "events", chunkID.BucketID())
	cr, err := event.OpenColdReader(chunkID, sameDirs(bucketDir), event.ColdReaderOptions{})
	require.NoError(t, err)
	defer func() { require.NoError(t, cr.Close()) }()

	cnt, err := cr.EventCount()
	require.NoError(t, err)
	require.Equal(t, uint32(len(evSeqs)), cnt)
	bms, _, err := cr.LookupTerms(context.Background(), []event.Term{term}, termWindow)
	require.NoError(t, err)
	require.NotNil(t, bms[0])
	require.Equal(t, uint64(len(evSeqs)), bms[0].GetCardinality())
}

// ───────────────────────── drain stream errors ─────────────────────────
//
// The per-seq order guard the shared cursor used to run in drain moved to the
// SOURCE (packStream reads positionally; hotLedgerStream key-checks its keyspace,
// see TestSource_RejectsGap; the SDK backends validate their own output), so drain
// keeps only its overrun + completeness checks on a local counter. The tests that
// fed an artificially mis-ordered stream to drain were deleted with the cursor.

// TestWriteColdChunk_DrainStreamError_NoArtifact exercises the drain mid-stream error
// path: the backend yields valid ledgers, then hands back (nil, err) at a seq in
// the middle of the chunk. drain must propagate the error (wrapped with the chunk),
// short-circuit before Finalize (so no cold artifact is committed), and the
// deferred Close must drop the partial.
func TestWriteColdChunk_DrainStreamError_NoArtifact(t *testing.T) {
	chunkID := chunk.ID(0)
	first := chunkID.FirstLedger()
	coldDir := t.TempDir()
	logger := testLogger()

	failAt := first + 3
	wantErr := errors.New("induced mid-stream backend failure")
	stream := &errAtSeqStream{t: t, errAtSeq: failAt, err: wantErr}

	err := WriteColdChunk(
		context.Background(), logger, chunkID, rawChunk(stream, chunkID),
		coldDirsAt(coldDir, chunkID), nil, Config{Ledgers: true},
	)
	require.Error(t, err)
	require.ErrorIs(t, err, wantErr, "the backend error must propagate")
	require.Contains(t, err.Error(), "stream for chunk", "error wraps the drained chunk")

	// Finalize never ran → no finalized artifact; deferred Close dropped the partial.
	path := packPath(filepath.Join(coldDir, dataTypeLedgers), chunkID)
	_, statErr := os.Stat(path)
	require.True(t, os.IsNotExist(statErr), "expected no cold artifact at %s, stat err: %v", path, statErr)
}

// ───────────────────────── hot service emission ─────────────────────────

func openTestHotDB(t *testing.T) *hotchunk.DB {
	t.Helper()
	dirs := geometry.NewLayout(t.TempDir()).HotChunkDirs(0)
	db, err := hotchunk.Open(dirs, chunk.ID(0), testHotSecrets{}, hotTestLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func hotTestLogger() *supportlog.Entry {
	l := supportlog.New()
	l.SetLevel(logrus.ErrorLevel)
	return l
}

// TestHotService_FeedsFeeWindowsAfterCommit: a successfully committed ledger's
// fee observations land in the injected windows.
func TestHotService_FeedsFeeWindowsAfterCommit(t *testing.T) {
	db := openTestHotDB(t)

	windows := feewindow.NewFeeWindows(10, 10)
	svc := NewHotService(db, windows, &testSink{})
	first := chunk.ID(0).FirstLedger()
	raw := rpcv2test.FeeTxLCMBytes(t, first, 500)
	_, err := svc.Ingest(first, xdr.LedgerCloseMetaView(raw))
	require.NoError(t, err)

	classic := windows.ClassicFeeDistribution()
	assert.Equal(t, uint32(1), classic.LedgerCount)
	assert.Equal(t, uint32(1), classic.FeeCount)
	assert.Equal(t, uint64(500), classic.Max)
}

// TestHotService_RejectedLedgerFeedsNoFees pins the append-after-commit
// ordering: a ledger the store rejects (skipping ahead of the chunk's
// next-expected seq) contributes nothing to the windows, so its retry cannot
// double-count.
func TestHotService_RejectedLedgerFeedsNoFees(t *testing.T) {
	db := openTestHotDB(t)

	windows := feewindow.NewFeeWindows(10, 10)
	svc := NewHotService(db, windows, &testSink{})
	first := chunk.ID(0).FirstLedger()

	skipped := rpcv2test.FeeTxLCMBytes(t, first+5, 500)
	_, err := svc.Ingest(first+5, xdr.LedgerCloseMetaView(skipped))
	require.Error(t, err)
	assert.Zero(t, windows.ClassicFeeDistribution().LedgerCount, "a rejected ledger must not feed the windows")

	// The "retry" (the in-order ledger) is then counted exactly once.
	retried := rpcv2test.FeeTxLCMBytes(t, first, 200)
	_, err = svc.Ingest(first, xdr.LedgerCloseMetaView(retried))
	require.NoError(t, err)
	classic := windows.ClassicFeeDistribution()
	assert.Equal(t, uint32(1), classic.LedgerCount)
	assert.Equal(t, uint64(200), classic.Max)
}

// TestHotService_FeeClassificationErrorFailsCommittedLedger: a corrupt fee
// shape (negative FeeCharged) fails the ledger loudly AFTER the store write —
// the ledger is durably committed, the windows stay unfed, and the loop's
// caller sees the error (tip-only trusted input, mirroring extract failures).
func TestHotService_FeeClassificationErrorFailsCommittedLedger(t *testing.T) {
	db := openTestHotDB(t)

	windows := feewindow.NewFeeWindows(10, 10)
	sink := &testSink{}
	svc := NewHotService(db, windows, sink)
	first := chunk.ID(0).FirstLedger()

	_, err := svc.Ingest(first, xdr.LedgerCloseMetaView(rpcv2test.FeeTxLCMBytes(t, first, -1)))
	require.Error(t, err)
	require.Contains(t, err.Error(), "fees")
	assert.Zero(t, sink.hotLedgers, "no whole-ledger sample when the fee append fails")

	maxSeq, ok, err := db.MaxCommittedSeq()
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, first, maxSeq, "the store write already committed when classification failed")
	assert.Zero(t, windows.ClassicFeeDistribution().LedgerCount, "no partial fee state lands")
}

// TestHotService_EmitsEveryPhaseOnSuccess constructs a HotService over a real hot
// DB with a recording sink and asserts one successful ingest emits every phase
// once, and the write phases carry per-type volume (extract/commit/apply carry
// none).
func TestHotService_EmitsEveryPhaseOnSuccess(t *testing.T) {
	db := openTestHotDB(t)

	sink := &testSink{}
	svc := NewHotService(db, nil, sink)
	first := chunk.ID(0).FirstLedger()
	raw, _, _ := marshalLCMWithEvent(t, first) // one tx, one event
	res, err := svc.Ingest(first, xdr.LedgerCloseMetaView(raw))
	require.NoError(t, err)
	assert.Equal(t, 1, res.Txhashes)
	assert.Equal(t, 1, res.Events)

	require.Len(t, sink.hotPhases, int(hotchunk.NumPhases), "every phase emitted once on success")
	items := sink.hotPhaseItems()
	assert.Equal(t, 1, items[hotchunk.PhaseLedgers], "one ledger")
	assert.Equal(t, 1, items[hotchunk.PhaseTxhash], "one tx hash")
	assert.Equal(t, 1, items[hotchunk.PhaseEvents], "one event")
	assert.Zero(t, items[hotchunk.PhaseExtract], "extract carries no items")
	assert.Zero(t, items[hotchunk.PhaseCommit], "commit carries no items")
	assert.Zero(t, items[hotchunk.PhaseApply], "apply carries no items")
	assert.Equal(t, 1, sink.hotLedgers, "one whole-ledger sample on success")
}

// A failed apply reports every phase, the write phases with what landed, and
// no whole-ledger sample.
func TestHotService_EmitsEveryPhaseOnFailedApply(t *testing.T) {
	dirs := geometry.NewLayout(t.TempDir()).HotChunkDirs(0)
	db, err := hotchunk.Open(dirs, chunk.ID(0), testHotSecrets{}, hotTestLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	// A file where the events index wants its load directory makes every
	// seal fail.
	require.NoError(t, os.WriteFile(filepath.Join(dirs.DB, "loading"), nil, 0o600))

	sink := &testSink{}
	svc := NewHotService(db, nil, sink)
	first := chunk.ID(0).FirstLedger()
	var contractID xdr.ContractId
	contractID[0] = 0xab
	events := func(n int) []xdr.ContractEvent {
		evs := make([]xdr.ContractEvent, n)
		for i := range evs {
			evs[i] = rpcv2test.SymbolContractEvent(contractID, "x", "x")
		}
		return evs
	}
	// The first ledger fills index slab 0, whose seal fails; the second
	// reaches the next slab boundary and learns of it.
	_, err = svc.Ingest(first, xdr.LedgerCloseMetaView(rpcv2test.EventsLCMBytes(t, first, events(1<<16+1)...)))
	require.NoError(t, err)
	sink.hotPhases, sink.hotLedgers = nil, 0
	_, err = svc.Ingest(first+1, xdr.LedgerCloseMetaView(rpcv2test.EventsLCMBytes(t, first+1, events(1<<16)...)))
	require.ErrorContains(t, err, "seal index slab 0")

	require.Len(t, sink.hotPhases, int(hotchunk.NumPhases), "every phase emitted once")
	items := sink.hotPhaseItems()
	assert.Equal(t, 1, items[hotchunk.PhaseLedgers])
	assert.Equal(t, 1, items[hotchunk.PhaseTxhash])
	assert.Equal(t, 1<<16, items[hotchunk.PhaseEvents])
	assert.Zero(t, sink.hotLedgers, "no whole-ledger sample on failure")
}

// TestHotService_CommitErrorLandsOnCommitPhase asserts a commit failure (a closed
// DB) surfaces the error on the commit phase — by construction, not by a
// separately-maintained label — and emits no items on the failure path.
func TestHotService_CommitErrorLandsOnCommitPhase(t *testing.T) {
	db := openTestHotDB(t)
	require.NoError(t, db.Close()) // closed => the batch commit fails

	sink := &testSink{}
	svc := NewHotService(db, nil, sink)
	first := chunk.ID(0).FirstLedger()
	raw, _, _ := marshalLCMWithEvent(t, first)
	_, err := svc.Ingest(first, xdr.LedgerCloseMetaView(raw))
	require.Error(t, err)
	assert.Zero(t, sink.hotLedgers, "no whole-ledger sample on failure")

	assert.Equal(t, hotchunk.PhaseCommit, sink.lastHotPhase(), "a commit failure stops at the commit phase")
	for p, n := range sink.hotPhaseItems() {
		assert.Zero(t, n, "no items on the failure path (phase %v)", p)
	}
}

// TestHotService_ExtractFailureLandsOnExtractPhase asserts a decode failure (garbage
// LCM bytes) surfaces on the extract phase — the pre-batch walk where every decode
// failure lands by construction — and emits ONLY that phase (no batch was opened, so
// no later phase ran).
func TestHotService_ExtractFailureLandsOnExtractPhase(t *testing.T) {
	db := openTestHotDB(t)

	sink := &testSink{}
	svc := NewHotService(db, nil, sink)
	first := chunk.ID(0).FirstLedger()
	// Garbage bytes fail XDR decode in ExtractLedgerTxParts, before any batch opens.
	garbage := bytes.Repeat([]byte{0xff}, 16)
	_, err := svc.Ingest(first, xdr.LedgerCloseMetaView(garbage))
	require.Error(t, err)

	assert.Equal(t, hotchunk.PhaseExtract, sink.lastHotPhase(), "a decode failure stops at the extract phase")
	require.Len(t, sink.hotPhases, 1, "a pre-batch decode failure emits only the extract phase")
}

// TestHotService_EventsQueueFailureLandsOnEventsPhase asserts an events-queue failure
// (a ledger that skips ahead of the chunk's next-expected seq) surfaces on the events
// phase — a queue-step failure AFTER extract/ledger/txhash ran. Because PhaseExtract is
// Failed's zero value, a NON-zero Failed is the discriminator that proves the phase was
// actually assigned rather than defaulted.
func TestHotService_EventsQueueFailureLandsOnEventsPhase(t *testing.T) {
	db := openTestHotDB(t)

	sink := &testSink{}
	svc := NewHotService(db, nil, sink)
	first := chunk.ID(0).FirstLedger()
	// A valid LCM but a seq that skips ahead: the events facade expects the empty
	// chunk's first ledger and rejects first+5 as out of order (ErrLedgerOutOfOrder).
	// The ledger + txhash queue steps do not sequence-check, so they run first.
	raw, _, _ := marshalLCMWithEvent(t, first+5)
	_, err := svc.Ingest(first+5, xdr.LedgerCloseMetaView(raw))
	require.Error(t, err)

	assert.Equal(t, hotchunk.PhaseEvents, sink.lastHotPhase(), "an events-queue failure stops at the events phase")
	// Phases [extract, ledgers, txhash, events] emitted; commit/apply never ran.
	assert.Len(t, sink.hotPhases, int(hotchunk.PhaseEvents)+1)
	// The ledger had one tx and one event, but nothing committed: no items.
	for p, n := range sink.hotPhaseItems() {
		assert.Zero(t, n, "no items on the failure path (phase %v)", p)
	}
}

// TestHotService_FailedPhaseCarriesPartialDuration asserts that a failed ledger ingest
// stamps the failed phase's PARTIAL wall-clock before returning (not a zero sample), and
// that completed earlier phases carry theirs too. Uses the same out-of-order failure as
// above, whose failed phase is the events queue.
func TestHotService_FailedPhaseCarriesPartialDuration(t *testing.T) {
	db := openTestHotDB(t)

	sink := &testSink{}
	svc := NewHotService(db, nil, sink)
	first := chunk.ID(0).FirstLedger()
	raw, _, _ := marshalLCMWithEvent(t, first+5)
	_, err := svc.Ingest(first+5, xdr.LedgerCloseMetaView(raw))
	require.Error(t, err)

	durs := sink.hotPhaseDurs()
	assert.Positive(t, durs[hotchunk.PhaseExtract], "a completed earlier phase carries its wall-clock")
	assert.Positive(t, durs[hotchunk.PhaseEvents], "the failed phase stamps its partial duration before returning")
}

// ───────────────────────── cold txhash .bin content (P1-d) ─────────────────────────

// TestTxhashColdWriter_BinContent ingests two tx-bearing ledgers, finalizes,
// then reads the .bin back through the store codec and asserts the contract
// the deferred streamhash builder relies on: each key == the fixture tx
// hash's txhash.RoutingKey (keyed at ingest, never the raw hash), each seq ==
// the ledger it was ingested in, and entries are in non-decreasing (keyed)
// key order.
func TestTxhashColdWriter_BinContent(t *testing.T) {
	chunkID := chunk.ID(0)
	first := chunkID.FirstLedger()
	coldDir := t.TempDir()

	ing, err := newTxhashCold(txhashBinPath(coldDir), filepath.Join(coldDir, "runs"), nil, testTxhashBin())
	require.NoError(t, err)
	defer func() { require.NoError(t, ing.close()) }()

	// Capture each fixture hash + the seq it was ingested in.
	wantSeqByKey := map[[txhash.ColdKeySize]byte]uint32{}
	for _, seq := range []uint32{first, first + 1} {
		raw, hash, _ := marshalLCMWithEvent(t, seq)
		wantSeqByKey[txhash.RoutingKey(testTxhashSecret(), hash)] = seq
		txParts, _ := extractFor(t, raw)
		require.NoError(t, ing.write(seq, txParts))
	}
	require.NoError(t, ing.finalize(context.Background()))

	entries := rpcv2test.ReadColdBin(t, txhashBinPath(coldDir), testTxhashBin())
	require.Len(t, entries, 2)

	var prevKey [txhash.ColdKeySize]byte
	for i, e := range entries {
		wantSeq, known := wantSeqByKey[e.Key]
		require.True(t, known, "entry %d key %x is not a keyed fixture hash", i, e.Key)
		require.Equal(t, wantSeq, e.Seq, "entry %d seq must equal the ledger it was ingested in", i)

		if i > 0 {
			require.LessOrEqual(t, bytes.Compare(prevKey[:], e.Key[:]), 0,
				"entries must be in non-decreasing key order")
		}
		prevKey = e.Key
	}
}

// ───────────────────────── canceled-context failure through the driver ─────────────────────────

// TestWriteColdChunk_CanceledContext asserts a worker that starts with an already
// canceled context (e.g. a sibling chunk failed and canceled the errgroup ctx)
// returns the cancellation error from the pre-build ctx check, and that the
// failed attempt emits no ColdChunkTotal.
func TestWriteColdChunk_CanceledContext(t *testing.T) {
	chunkID := chunk.ID(0)
	coldDir := t.TempDir()
	logger := testLogger()
	sink := &testSink{}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rerr := WriteColdChunk(
		ctx, logger, chunkID, rawChunk(fullStream(t, chunkID, nil), chunkID),
		coldDirsAt(coldDir, chunkID), sink, Config{Ledgers: true},
	)
	require.ErrorIs(t, rerr, context.Canceled)
	require.Zero(t, sink.coldChunkTotals, "a canceled chunk attempt emits no ColdChunkTotal")
}

// ───────────────────────── Config validate / guard negatives (P2-g) ─────────────────────────

// TestWriteColdChunk_ConfigGuards covers the validate guard on the cold materializer:
// an empty Config (no data types enabled), and a txhash Config without its payload
// base, are rejected.
func TestWriteColdChunk_ConfigGuards(t *testing.T) {
	logger := testLogger()
	chunkID := chunk.ID(0)

	err := WriteColdChunk(context.Background(), logger, chunkID,
		rawChunk(fullStream(t, chunkID, nil), chunkID), coldDirsAt(t.TempDir(), chunkID), nil, Config{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "enables no data types")

	err = WriteColdChunk(context.Background(), logger, chunkID,
		rawChunk(fullStream(t, chunkID, nil), chunkID), coldDirsAt(t.TempDir(), chunkID), nil,
		Config{Txhash: true, TxhashSecret: testTxhashSecretBytes()})
	require.ErrorContains(t, err, "TxhashPayloadBase is unset")
}

// ───────────────────────── constructor-rollback metrics ─────────────────────────

// TestOpenColdChunk_RollbackOneBuilt makes a LATER writer's open (txhash) fail
// by planting a regular file at the txhash per-type directory, so its own
// MkdirAll fails. The earlier-opened ledger writer is rolled back — closed
// only. Since close never emits a per-writer ColdIngest, a rolled-back writer
// (opened, never ingested or finalized) produces NO sample at all: no phantom
// success, no synthetic abort.
func TestOpenColdChunk_RollbackOneBuilt(t *testing.T) {
	chunkID := chunk.ID(0)
	coldDir := t.TempDir()
	sink := &testSink{}

	// Plant a regular FILE where the txhash per-type directory must be
	// created: the ledger writer opens first, then newTxhashCold fails its
	// bucket-dir MkdirAll.
	require.NoError(t, os.WriteFile(filepath.Join(coldDir, dataTypeTxhash), []byte("not a dir"), 0o644))

	_, err := openColdChunk(coldDirsAt(coldDir, chunkID), chunkID, sink,
		Config{
			Ledgers: true, Txhash: true,
			TxhashSecret: testTxhashSecretBytes(), TxhashPayloadBase: testTxhashBase,
		})
	require.Error(t, err, "the txhash open must fail on the planted file")

	// The ledger writer was opened then rolled back with no write/finalize, so
	// it emits nothing.
	require.Empty(t, sink.coldDataTypes(), "a rolled-back writer emits no per-writer ColdIngest")
}

// TestOpenColdChunk_RollbackTwoBuilt makes the LAST writer's open (events)
// fail AFTER both the ledger AND txhash writers were already opened, so the
// rollback closes two writers. Same invariant at greater rollback depth:
// neither rolled-back writer emits a per-writer ColdIngest.
func TestOpenColdChunk_RollbackTwoBuilt(t *testing.T) {
	chunkID := chunk.ID(0)
	coldDir := t.TempDir()
	sink := &testSink{}

	// Plant a directory at the events.pack path: the ledger and txhash
	// writers open first, then newEventsCold fails opening the pack over
	// the directory.
	packPath := filepath.Join(coldDir, dataTypeEvents, chunkID.BucketID(), event.EventsPackName(chunkID))
	require.NoError(t, os.MkdirAll(packPath, 0o755))

	_, err := openColdChunk(coldDirsAt(coldDir, chunkID), chunkID, sink, testColdConfig())
	require.Error(t, err, "the events open must fail on the planted directory")

	// Both the ledger and txhash writers were opened then rolled back with no
	// write/finalize, so neither emits a per-writer ColdIngest.
	require.Empty(t, sink.coldDataTypes(), "rolled-back writers emit no per-writer ColdIngest")
}

// TestWriteColdChunk_ConstructorFailure_NoAggregate drives a constructor failure
// through WriteColdChunk (not openColdChunk directly) and asserts the failed
// chunk attempt produces no aggregate ColdChunkTotal — the invariant is one
// aggregate per successful chunk attempt.
func TestWriteColdChunk_ConstructorFailure_NoAggregate(t *testing.T) {
	chunkID := chunk.ID(0)
	coldDir := t.TempDir()
	logger := testLogger()
	sink := &testSink{}

	// Plant a regular file where the ledgers per-type subdir must be created.
	require.NoError(t, os.WriteFile(filepath.Join(coldDir, dataTypeLedgers), []byte("not a dir"), 0o644))

	err := WriteColdChunk(
		context.Background(), logger, chunkID, rawChunk(fullStream(t, chunkID, nil), chunkID),
		coldDirsAt(coldDir, chunkID), sink, Config{Ledgers: true},
	)
	require.Error(t, err)
	require.Zero(t, sink.coldChunkTotals, "a constructor-failure chunk attempt emits no ColdChunkTotal")
	require.Empty(t, sink.coldDataTypes(), "no ColdIngest on the rollback path")
}

// ───────────────────────── events Finish-then-ColdIndexBuilder.Write failure ─────────────────────────

// TestEventsCold_FinishThenIndexFails_LeavesInertPack forces ColdIndexBuilder.Write to
// fail AFTER writer.Finish has committed events.pack, by planting a directory
// where the index.hash file must be written (buildMPHF then hits EISDIR).
// Finalize must surface the error; the index-less events.pack stays on disk —
// without the orchestrator's completion record it is inert scratch (see the
// package doc's artifact model), and a retry's overwrite is the cleanup.
func TestEventsCold_FinishThenIndexFails_LeavesInertPack(t *testing.T) {
	chunkID := chunk.ID(0)
	first := chunkID.FirstLedger()
	coldDir := t.TempDir()

	ing, err := newEventsCold(sameDirs(filepath.Join(coldDir, chunkID.BucketID())), chunkID, nil, testEventsSecret())
	require.NoError(t, err)

	// Ingest one event-bearing ledger so the index is non-empty, exercising a
	// real (non-empty) MPHF build.
	rawEv, _, _ := marshalLCMWithEvent(t, first)
	txParts, closedAt := extractFor(t, rawEv)
	require.NoError(t, ing.write(first, closedAt, txParts))

	// Plant a DIRECTORY where index.hash must be written → buildMPHF fails.
	bucketDir := filepath.Join(coldDir, chunkID.BucketID())
	indexHashPath := filepath.Join(bucketDir, event.IndexHashName(chunkID))
	require.NoError(t, os.Mkdir(indexHashPath, 0o755))

	ferr := ing.finalize(context.Background())
	require.Error(t, ferr, "Finalize must fail when ColdIndexBuilder.Write fails")
	require.Contains(t, ferr.Error(), "write cold index")

	// The committed events.pack stays in place as inert scratch (Finish ran,
	// so the later Close does not drop it either).
	packPath := filepath.Join(bucketDir, event.EventsPackName(chunkID))
	_, statErr := os.Stat(packPath)
	require.NoError(t, statErr, "the index-less events.pack stays on disk after ColdIndexBuilder.Write failure")

	// Close is still safe/idempotent afterwards and does not remove the pack.
	require.NoError(t, ing.close())
	_, statErr = os.Stat(packPath)
	require.NoError(t, statErr, "close after a committed Finish must not drop the pack")
}

// TestEventsCold_FinalizeAfterFailedIngest_Refuses asserts the failed-write
// latch: once a write errors (here shaping a malformed TransactionEvent),
// finalize must refuse rather than commit a pack+index whose index may be ahead
// of the offsets commit point.
func TestEventsCold_FinalizeAfterFailedIngest_Refuses(t *testing.T) {
	chunkID := chunk.ID(0)
	coldDir := t.TempDir()

	ing, err := newEventsCold(sameDirs(filepath.Join(coldDir, chunkID.BucketID())), chunkID, nil, testEventsSecret())
	require.NoError(t, err)
	defer func() { require.NoError(t, ing.close()) }()

	// A part with a garbage transaction event fails shaping inside
	// PayloadsFromLedgerEvents. The walk itself is coldChunk's job, so the
	// per-writer failure is a shaping error over the shared walk's output.
	badParts := []sdkingest.LedgerTxParts{{Events: sdkingest.TxEvents{
		TransactionEvents: []xdr.TransactionEventView{{0xff, 0xff}},
	}}}
	require.Error(t, ing.write(chunkID.FirstLedger(), 0, badParts))

	ferr := ing.finalize(context.Background())
	require.Error(t, ferr)
	require.Contains(t, ferr.Error(), "finalize after failed write")
}

// ───────────────────────── coldChunk.finalize first-error ─────────────────────────

// TestColdChunk_Finalize_FirstErrorStopsRemaining asserts coldChunk.finalize
// stops at the first writer's error and does NOT finalize (publish) the later
// writers — once a sibling failed, the rest are released (never finalized) by
// the caller's deferred close, so a failed chunk never gains newly committed
// artifacts past the failure. It also asserts the flip side: the artifact an
// EARLIER writer already committed in this attempt stays on disk as inert
// scratch (see the package doc's artifact model). All three writers are real:
// the txhash finalize is made to fail by planting a directory at its .bin
// path, after the ledgers finalize already committed its pack and before the
// events finalize would publish its index.
func TestColdChunk_Finalize_FirstErrorStopsRemaining(t *testing.T) {
	chunkID := chunk.ID(0)
	first := chunkID.FirstLedger()
	coldDir := t.TempDir()
	sink := &testSink{}

	cc, err := openColdChunk(coldDirsAt(coldDir, chunkID), chunkID, sink, testColdConfig())
	require.NoError(t, err)

	raw, _, _ := marshalLCMWithEvent(t, first)
	require.NoError(t, cc.ingest(first, xdr.LedgerCloseMetaView(raw)))

	// Plant a DIRECTORY at the .bin path: txhash's finalize (the sorted-file
	// writer's os.Create) fails after the ledgers finalize already ran.
	binPath := txhashBinPath(filepath.Join(coldDir, dataTypeTxhash))
	require.NoError(t, os.Mkdir(binPath, 0o755))

	ferr := cc.finalize(context.Background())
	require.Error(t, ferr, "finalize must surface the txhash failure")

	// The earlier writer's already-committed pack REMAINS on disk.
	path := packPath(filepath.Join(coldDir, dataTypeLedgers), chunkID)
	_, statErr := os.Stat(path)
	require.NoError(t, statErr, "the earlier writer's published artifact stays on disk")

	// The later (events) writer was never finalized: no index artifacts.
	bucketDir := filepath.Join(coldDir, dataTypeEvents, chunkID.BucketID())
	_, statErr = os.Stat(filepath.Join(bucketDir, event.IndexPackName(chunkID)))
	require.True(t, os.IsNotExist(statErr), "a later writer must NOT be finalized after a sibling failure")

	require.NoError(t, cc.close())
	_, statErr = os.Stat(path)
	require.NoError(t, statErr, "close after a committed finalize must not drop the published pack")
}

// ───────────────────────── drain overrun guard ─────────────────────────

// TestDrain_OverrunPastChunk asserts a stream that keeps yielding in order
// PAST the chunk's last ledger is rejected before the overrun ledger is
// ingested — not after the stream ends, by which point the extra ledgers
// would already be durably written on the hot path. The per-ledger write-stage
// count is the proof: the ledgers writer emits one per accepted ledger.
func TestDrain_OverrunPastChunk(t *testing.T) {
	chunkID := chunk.ID(0)
	ledgersInChunk := chunkID.LastLedger() - chunkID.FirstLedger() + 1
	// One ledger past the chunk, still in order.
	stream := &fakeStream{t: t, count: ledgersInChunk + 1}
	sink := &testSink{}
	cc, err := openColdChunk(coldDirsAt(t.TempDir(), chunkID), chunkID, sink, Config{Ledgers: true})
	require.NoError(t, err)
	defer func() { require.NoError(t, cc.close()) }()

	err = drain(rawChunk(stream, chunkID), chunkID, cc)
	require.Error(t, err)
	require.Contains(t, err.Error(), "overrun")
	require.Equal(t, int(ledgersInChunk), sink.stageCounts()[dataTypeLedgers+"/"+stageWrite],
		"the out-of-chunk ledger must not reach the writers")
}

// ───────────────────────── lazy-source / empty-stream failures ─────────────────────────

// lazyErrStream models a datastore-backed stream that is fully lazy: opening it
// succeeds (the SDK's buffered-storage stream is lazy), and the failure — bad
// config, missing objects, revoked credentials — only surfaces on the first
// RawLedgers pull.
type lazyErrStream struct{ err error }

func (s lazyErrStream) RawLedgers(
	context.Context, ledgerbackend.Range, ...ledgerbackend.StreamOption,
) iter.Seq2[[]byte, error] {
	return func(yield func([]byte, error) bool) {
		yield(nil, s.err)
	}
}

// TestWriteColdChunk_LazySourceFirstReadError covers the fully-lazy-source case: the
// iterator's first RawLedgers pull fails. The error surfaces from drain (after
// the cold ingesters were built); Finalize never runs, the deferred Close drops
// the ledger partial (Commit never ran), and the failed attempt emits no
// ColdChunkTotal.
func TestWriteColdChunk_LazySourceFirstReadError(t *testing.T) {
	chunkID := chunk.ID(0)
	coldDir := t.TempDir()
	logger := testLogger()
	sink := &testSink{}

	wantErr := errors.New("induced lazy-source failure (bad config / missing object)")
	err := WriteColdChunk(
		context.Background(), logger, chunkID, rawChunk(lazyErrStream{err: wantErr}, chunkID),
		coldDirsAt(coldDir, chunkID), sink, Config{Ledgers: true},
	)
	require.Error(t, err)
	require.ErrorIs(t, err, wantErr)
	require.Contains(t, err.Error(), "stream for chunk", "the error surfaces from drain's stream pull")

	// Finalize never committed → no finalized pack (Close dropped the partial).
	path := packPath(filepath.Join(coldDir, dataTypeLedgers), chunkID)
	_, statErr := os.Stat(path)
	require.True(t, os.IsNotExist(statErr), "expected no cold pack at %s, stat err: %v", path, statErr)
	require.Zero(t, sink.coldChunkTotals, "the failed attempt emits no aggregate")
}

// TestWriteColdChunk_EmptyStream: a source whose stream yields nothing fails drain's
// post-loop completeness check, so Finalize never runs and the deferred Close
// drops the ledger partial — no finalized artifact is committed.
func TestWriteColdChunk_EmptyStream(t *testing.T) {
	chunkID := chunk.ID(0)
	coldDir := t.TempDir()
	logger := testLogger()
	sink := &testSink{}

	err := WriteColdChunk(
		context.Background(), logger, chunkID, rawChunk(&fakeStream{t: t, count: 0}, chunkID),
		coldDirsAt(coldDir, chunkID), sink, Config{Ledgers: true},
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "ended at", "the completeness check rejects the empty stream")

	path := packPath(filepath.Join(coldDir, dataTypeLedgers), chunkID)
	_, statErr := os.Stat(path)
	require.True(t, os.IsNotExist(statErr), "expected no cold pack at %s, stat err: %v", path, statErr)
	require.Zero(t, sink.coldChunkTotals, "the failed attempt emits no aggregate")
}

// The earlier-artifact-stays-on-disk invariant when a LATER writer's finalize
// fails is covered by TestColdChunk_Finalize_FirstErrorStopsRemaining above.

// buildLCMWithFeeBump builds a single-transaction V2 LCM whose transaction is a
// fee-bump with a real txFEE_BUMP_INNER_SUCCESS result, returning the outer and
// inner hashes.
func buildLCMWithFeeBump(t *testing.T, seq uint32) (xdr.LedgerCloseMeta, [32]byte, [32]byte) {
	t.Helper()
	inner := xdr.Transaction{
		SourceAccount: xdr.MustMuxedAddress(keypair.MustRandom().Address()),
		Ext:           xdr.TransactionExt{V: 1, SorobanData: &xdr.SorobanTransactionData{}},
	}
	envelope := xdr.TransactionEnvelope{
		Type: xdr.EnvelopeTypeEnvelopeTypeTxFeeBump,
		FeeBump: &xdr.FeeBumpTransactionEnvelope{Tx: xdr.FeeBumpTransaction{
			Fee:       999,
			FeeSource: xdr.MustMuxedAddress(keypair.MustRandom().Address()),
			InnerTx: xdr.FeeBumpTransactionInnerTx{
				Type: xdr.EnvelopeTypeEnvelopeTypeTx,
				V1:   &xdr.TransactionV1Envelope{Tx: inner},
			},
		}},
	}
	outerHash, err := network.HashTransactionInEnvelope(envelope, testPassphrase)
	require.NoError(t, err)
	innerHash, err := network.HashTransactionInEnvelope(xdr.TransactionEnvelope{
		Type: xdr.EnvelopeTypeEnvelopeTypeTx, V1: envelope.FeeBump.Tx.InnerTx.V1,
	}, testPassphrase)
	require.NoError(t, err)

	ops := []xdr.OperationResult{}
	result := xdr.TransactionResult{FeeCharged: 200, Result: xdr.TransactionResultResult{
		Code: xdr.TransactionResultCodeTxFeeBumpInnerSuccess,
		InnerResultPair: &xdr.InnerTransactionResultPair{
			TransactionHash: innerHash,
			Result: xdr.InnerTransactionResult{Result: xdr.InnerTransactionResultResult{
				Code: xdr.TransactionResultCodeTxSuccess, Results: &ops,
			}},
		},
	}}
	comp := []xdr.TxSetComponent{{
		Type: xdr.TxSetComponentTypeTxsetCompTxsMaybeDiscountedFee,
		TxsMaybeDiscountedFee: &xdr.TxSetComponentTxsMaybeDiscountedFee{
			Txs: []xdr.TransactionEnvelope{envelope},
		},
	}}
	lcm := xdr.LedgerCloseMeta{V: 2, V2: &xdr.LedgerCloseMetaV2{
		LedgerHeader: xdr.LedgerHeaderHistoryEntry{Header: xdr.LedgerHeader{
			ScpValue: xdr.StellarValue{CloseTime: xdr.TimePoint(0)}, LedgerSeq: xdr.Uint32(seq),
		}},
		TxSet: xdr.GeneralizedTransactionSet{V: 1, V1TxSet: &xdr.TransactionSetV1{
			Phases: []xdr.TransactionPhase{{V: 0, V0Components: &comp}},
		}},
		TxProcessing: []xdr.TransactionResultMetaV1{{
			TxApplyProcessing: xdr.TransactionMeta{V: 3, V3: &xdr.TransactionMetaV3{}},
			Result:            xdr.TransactionResultPair{TransactionHash: outerHash, Result: result},
		}},
	}}
	return lcm, outerHash, innerHash
}

// TestTxhashColdWriter_FeeBumpBothHashes: a fee-bump ledger contributes two
// .bin entries — the outer and the inner hash — both mapping to the same seq,
// so the cold index resolves the transaction by either.
func TestTxhashColdWriter_FeeBumpBothHashes(t *testing.T) {
	chunkID := chunk.ID(0)
	seq := chunkID.FirstLedger()
	coldDir := t.TempDir()

	ing, err := newTxhashCold(txhashBinPath(coldDir), filepath.Join(coldDir, "runs"), nil, testTxhashBin())
	require.NoError(t, err)
	defer func() { require.NoError(t, ing.close()) }()

	lcm, outerHash, innerHash := buildLCMWithFeeBump(t, seq)
	raw, err := lcm.MarshalBinary()
	require.NoError(t, err)
	txParts, _ := extractFor(t, raw)
	require.NoError(t, ing.write(seq, txParts))
	require.NoError(t, ing.finalize(context.Background()))

	entries := rpcv2test.ReadColdBin(t, txhashBinPath(coldDir), testTxhashBin())
	require.Len(t, entries, 2)
	keys := make([][]byte, 0, len(entries))
	for i := range entries {
		require.Equal(t, seq, entries[i].Seq)
		keys = append(keys, entries[i].Key[:])
	}
	outerKey := txhash.RoutingKey(testTxhashSecret(), outerHash)
	innerKey := txhash.RoutingKey(testTxhashSecret(), innerHash)
	assert.Contains(t, keys, outerKey[:])
	assert.Contains(t, keys, innerKey[:])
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

// ───────────────────────── split events roots ─────────────────────────

// TestEventsCold_CreatesBothRootsOnFreeze pins that a freeze into two events
// roots that do not exist yet creates BOTH of them.
//
// This is the one regression a read-side test cannot catch. Until the roots
// could differ, all three events files shared a directory, and only the pack
// writer's constructor created it — the index writer, which runs at finalize,
// has never made a directory of its own. Split the roots and that omission
// fails every cold events freeze, at finalize rather than at open. Every other
// events test hands both roots one t.TempDir(), which always exists, so none
// of them would notice.
func TestEventsCold_CreatesBothRootsOnFreeze(t *testing.T) {
	chunkID := chunk.ID(0)
	first := chunkID.FirstLedger()
	root := t.TempDir()

	// Two roots, neither of which exists, as an operator gets on a fresh
	// deployment that puts the index on separate storage.
	dirs := event.ColdDirs{
		Data:    filepath.Join(root, "events", "data", chunkID.BucketID()),
		Index:   filepath.Join(root, "events", "index", chunkID.BucketID()),
		Scratch: filepath.Join(root, "hot", "scratch"),
	}
	require.NoDirExists(t, dirs.Data)
	require.NoDirExists(t, dirs.Index)

	ing, err := newEventsCold(dirs, chunkID, nil, testEventsSecret())
	require.NoError(t, err)

	rawEv, _, _ := marshalLCMWithEvent(t, first)
	txParts, closedAt := extractFor(t, rawEv)
	require.NoError(t, ing.write(first, closedAt, txParts))
	require.NoError(t, ing.finalize(context.Background()), "finalize writes the index into its own root")

	require.FileExists(t, filepath.Join(dirs.Data, event.EventsPackName(chunkID)))
	require.FileExists(t, filepath.Join(dirs.Index, event.IndexPackName(chunkID)))
	require.FileExists(t, filepath.Join(dirs.Index, event.IndexHashName(chunkID)))

	// The split is real: no index file was written beside the pack.
	require.NoFileExists(t, filepath.Join(dirs.Data, event.IndexPackName(chunkID)))
	require.NoFileExists(t, filepath.Join(dirs.Data, event.IndexHashName(chunkID)))
}
