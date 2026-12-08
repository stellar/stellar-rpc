package event

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"iter"
	"path/filepath"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	supportlog "github.com/stellar/go-stellar-sdk/support/log"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/rocksdb"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores"
)

// silentLogger returns a logger whose output is buffered into an
// internal sink so tests stay quiet. Debug-level so logged callers
// don't suppress output and mask a future logging regression.
func silentLogger() *supportlog.Entry {
	var buf bytes.Buffer
	log := supportlog.New()
	log.SetLevel(logrus.DebugLevel)
	log.SetOutput(&buf)
	return log
}

// testCatalogSecret is the catalog secret test hot stores open with.
var testCatalogSecret = [32]byte(bytes.Repeat([]byte{0xA5}, 32))

// hotStoreHarness bundles a HotStore + the root data directory used
// by tests. The store is registered for cleanup.
type hotStoreHarness struct {
	dataDir string
	store   *HotStore
	raw     *rocksdb.Store
}

// openHotStoreForTest opens a fresh per-Chunk hot DB for chunkID
// under a single t.TempDir() and returns a HotStore wrapping it. The
// DB auto-closes on test cleanup.
//
//nolint:unparam // chunkID kept as a param so tests can vary it; today every caller uses 0
func openHotStoreForTest(t *testing.T, chunkID chunk.ID) *hotStoreHarness {
	t.Helper()
	dir := t.TempDir()

	hot, raw := openHotStoreForTestAt(t, dir, chunkID)
	return &hotStoreHarness{dataDir: dir, store: hot, raw: raw}
}

func openHotStoreForTestAt(t *testing.T, dir string, chunkID chunk.ID) (*HotStore, *rocksdb.Store) {
	t.Helper()
	hot, raw, err := tryOpenHotStoreForTest(t, dir, chunkID)
	require.NoError(t, err)
	return hot, raw
}

func tryOpenHotStoreForTest(t *testing.T, dir string, chunkID chunk.ID) (*HotStore, *rocksdb.Store, error) {
	t.Helper()
	return tryOpenHotStoreSealing(t, dir, chunkID, sealLedgers)
}

// tryOpenHotStoreSealing opens a store whose data windows seal at the given
// ledger bound.
func tryOpenHotStoreSealing(
	t *testing.T, dir string, chunkID chunk.ID, maxLedgers int,
) (*HotStore, *rocksdb.Store, error) {
	t.Helper()
	raw := openRawHotChunkForTest(t, dir, chunkID)
	hot, err := newWithStore(raw, chunkID, testCatalogSecret, sealBytes, maxLedgers)
	if err == nil {
		err = replayTestLedgers(hot, raw)
	}
	if err != nil {
		_ = raw.Close()
		return nil, nil, err
	}
	t.Cleanup(func() { _ = raw.Close() })
	return hot, raw, nil
}

func openRawHotChunkForTest(t *testing.T, dir string, chunkID chunk.ID) *rocksdb.Store {
	t.Helper()
	raw, err := rocksdb.New(rocksdb.Config{
		Path:           filepath.Join(dir, chunkID.String()),
		ColumnFamilies: append(CFNames(), testLedgersCF),
		Logger:         silentLogger(),
		PerCFOptions:   CFOptions(),
	})
	require.NoError(t, err)
	return raw
}

// testLedgersCF stands in for the chunk's hot ledgers: ingestLedgerEvents
// commits each ledger's payloads to it, and testLedgerEvents reads them back.
const testLedgersCF = "ledgers"

// replayTestLedgers replays the ledgers hot had not sealed, as the store's
// caller does after an open.
func replayTestLedgers(hot *HotStore, raw *rocksdb.Store) error {
	tail, err := testLedgerEvents(raw, hot.Unsealed(), hot.Derive)
	if err != nil {
		return err
	}
	for _, e := range tail {
		if err := hot.Replay(e); err != nil {
			return err
		}
	}
	return hot.Replayed()
}

// testLedgerEvents derives the events of the test ledgers starting at from.
func testLedgerEvents(
	raw *rocksdb.Store, from uint32, derive func(seq uint32, payloads []Payload) (LedgerEvents, error),
) ([]LedgerEvents, error) {
	var out []LedgerEvents
	for seq := from; ; seq++ {
		v, ok, err := raw.Get(testLedgersCF, encodeOffsetKey(seq))
		if err != nil || !ok {
			return out, err
		}
		payloads, err := decodeTestLedger(v)
		if err != nil {
			return nil, err
		}
		e, err := derive(seq, payloads)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
}

func encodeTestLedger(payloads []Payload) []byte {
	var out []byte
	for i := range payloads {
		b, err := payloads[i].Marshal()
		if err != nil {
			panic(err)
		}
		out = binary.BigEndian.AppendUint32(out, uint32(len(b)))
		out = append(out, b...)
	}
	return out
}

func decodeTestLedger(raw []byte) ([]Payload, error) {
	var out []Payload
	for len(raw) > 0 {
		n := binary.BigEndian.Uint32(raw)
		var p Payload
		if err := p.Unmarshal(bytes.Clone(raw[4 : 4+n])); err != nil {
			return nil, err
		}
		out = append(out, p)
		raw = raw[4+n:]
	}
	return out, nil
}

func makePayload(symbol string) (Payload, []Term) {
	var cid xdr.ContractId
	cid[0] = 0xab
	sym := xdr.ScSymbol(symbol)
	ev := xdr.ContractEvent{
		ContractId: &cid,
		Type:       xdr.ContractEventTypeContract,
		Body: xdr.ContractEventBody{
			V: 0,
			V0: &xdr.ContractEventV0{
				Topics: []xdr.ScVal{{Type: xdr.ScValTypeScvSymbol, Sym: &sym}},
				Data:   xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &sym},
			},
		},
	}
	evBytes, err := ev.MarshalBinary()
	if err != nil {
		panic(err) // hardcoded test fixture; an error here is a test bug
	}
	terms, err := TermsForBytes(evBytes)
	if err != nil {
		panic(err)
	}
	p := Payload{
		TxHash:             xdr.Hash{0xde, 0xad},
		TxIdx:              1,
		ContractEventBytes: evBytes,
	}
	return p, terms
}

// eventOf decodes a Payload's ContractEventBytes back into the struct for
// fixtures and assertions. Payloads carry only the raw XDR; a decode
// failure means a corrupt fixture, so it panics.
func eventOf(p Payload) xdr.ContractEvent {
	var ev xdr.ContractEvent
	if err := ev.UnmarshalBinary(p.ContractEventBytes); err != nil {
		panic(err)
	}
	return ev
}

// dataSym returns a Payload's ScVal Data symbol. The event store read path
// yields Payloads carrying only raw event XDR (ContractEventBytes), so
// assertions decode it back to a ContractEvent first.
func dataSym(t *testing.T, p Payload) string {
	t.Helper()
	return string(*eventOf(p).Body.V0.Data.Sym)
}

func TestHotStore_FreshChunkHasEmptyState(t *testing.T) {
	const chunkID = chunk.ID(0)
	h := openHotStoreForTest(t, chunkID)

	assert.Equal(t, chunkID, h.store.ChunkID())
	assert.Equal(t, uint32(0), mustEventCount(t, h.store))
	assert.Equal(t, chunkID.FirstLedger(), mustOffsets(t, h.store).StartLedger())
}

func TestHotStore_IngestLedgerWritesOffsetsAndKeepsEventsInMemory(t *testing.T) {
	const chunkID = chunk.ID(0)
	h := openHotStoreForTest(t, chunkID)

	p, terms := makePayload("transfer")
	require.NoError(t, ingestLedgerEvents(h.store, 2, []Payload{p}))

	// The event is served from memory: events_data holds sealed windows only.
	got, err := h.store.FetchEvents(context.Background(), []uint32{0})
	require.NoError(t, err)
	assert.Equal(t, p.TxHash, got[0].TxHash)
	_, found, err := h.store.chunkStore.LastKey(DataCF)
	require.NoError(t, err)
	assert.False(t, found)

	// events_index holds sealed slabs only, and the first slab is not full.
	_, found, err = h.store.chunkStore.LastKey(IndexCF)
	require.NoError(t, err)
	assert.False(t, found)

	offVal, found, err := h.store.chunkStore.Get(OffsetsCF, encodeOffsetKey(2))
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, uint32(1), binary.BigEndian.Uint32(offVal))

	// The index sees the term.
	bm := lookupOne(t, h.store, terms[0])
	require.NotNil(t, bm)
	assert.True(t, bm.Contains(0))
	// A lookup covers the slabs its window touches.
	_, covered, err := h.store.LookupTerms(context.Background(), terms[:1], IDRange{Start: 0, End: 1})
	require.NoError(t, err)
	assert.Equal(t, IDRange{Start: 0, End: 1 << indexSlabShift}, covered.IDRange)

	assert.Equal(t, uint32(1), mustEventCount(t, h.store))
}

func TestHotStore_EventIDsAreMonotonic(t *testing.T) {
	const chunkID = chunk.ID(0)
	h := openHotStoreForTest(t, chunkID)
	first := chunkID.FirstLedger()

	p1, _ := makePayload("a")
	p2, _ := makePayload("b")
	require.NoError(t, ingestLedgerEvents(h.store, first, []Payload{p1, p2}))

	p3, _ := makePayload("c")
	require.NoError(t, ingestLedgerEvents(h.store, first+1, []Payload{p3}))

	got, err := h.store.FetchEvents(context.Background(), []uint32{0, 1, 2})
	require.NoError(t, err)
	assert.Len(t, got, 3)
	assert.Equal(t, uint32(3), mustEventCount(t, h.store))
}

func TestHotStore_EmptyLedgerStillWritesOffsetsAndState(t *testing.T) {
	const chunkID = chunk.ID(0)
	h := openHotStoreForTest(t, chunkID)

	require.NoError(t, ingestLedgerEvents(h.store, 2, nil))

	val, found, err := h.store.chunkStore.Get(OffsetsCF, encodeOffsetKey(2))
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, uint32(0), binary.BigEndian.Uint32(val))
}

func TestHotStore_LookupResultOutlivesLaterIngest(t *testing.T) {
	// HotStore.LookupTerms builds each bitmap for its caller. A later
	// IngestLedgerEvents must NOT affect a previously-returned bitmap —
	// callers can safely retain it across writes.
	const chunkID = chunk.ID(0)
	h := openHotStoreForTest(t, chunkID)

	p, terms := makePayload("snapshot")
	require.NoError(t, ingestLedgerEvents(h.store, 2, []Payload{p}))

	first := lookupOne(t, h.store, terms[0])
	cardBefore := first.GetCardinality()

	require.NoError(t, ingestLedgerEvents(h.store, 3, []Payload{p}))

	assert.Equal(t, cardBefore, first.GetCardinality(),
		"a later IngestLedgerEvents must not change a prior LookupTerms result")

	second := lookupOne(t, h.store, terms[0])
	assert.Equal(t, cardBefore+1, second.GetCardinality(),
		"a later LookupTerms must observe the new event")
}

func TestHotStore_FetchEventsRoundTrip(t *testing.T) {
	const chunkID = chunk.ID(0)
	h := openHotStoreForTest(t, chunkID)

	p1, _ := makePayload("a")
	p2, _ := makePayload("b")
	require.NoError(t, ingestLedgerEvents(h.store, 2, []Payload{p1, p2}))
	p3, _ := makePayload("c")
	require.NoError(t, ingestLedgerEvents(h.store, 3, []Payload{p3}))

	fetched, err := h.store.FetchEvents(context.Background(), []uint32{0, 1, 2})
	require.NoError(t, err)
	require.Len(t, fetched, 3)
	assert.Equal(t, "a", dataSym(t, fetched[0]))
	assert.Equal(t, "b", dataSym(t, fetched[1]))
	assert.Equal(t, "c", dataSym(t, fetched[2]))
}

func TestHotStore_FetchEventsErrorsOnMissingID(t *testing.T) {
	const chunkID = chunk.ID(0)
	h := openHotStoreForTest(t, chunkID)
	p, _ := makePayload("only")
	require.NoError(t, ingestLedgerEvents(h.store, 2, []Payload{p}))

	_, err := h.store.FetchEvents(context.Background(), []uint32{99})
	assert.Error(t, err)
}

// TestHotStore_FetchEventsLargeBatch exercises the BatchMultiGet
// path with enough keys to defeat any per-iteration optimization
// the wrapper might hide. The serial-Get implementation passed this
// trivially; the batched implementation must produce the same
// positional alignment across several matchBatchSize slices.
func TestHotStore_FetchEventsLargeBatch(t *testing.T) {
	const chunkID = chunk.ID(0)
	const n = 1100
	hot, _, err := tryOpenHotStoreSealing(t, t.TempDir(), chunkID, 1)
	require.NoError(t, err)

	payloads := make([]Payload, n)
	for i := range n {
		p, _ := makePayload(fmt.Sprintf("evt-%03d", i))
		payloads[i] = p
	}
	require.NoError(t, ingestLedgerEvents(hot, 2, payloads))
	require.NoError(t, ingestLedgerEvents(hot, 3, nil))
	require.NoError(t, hot.data.unsealed.Wait())
	first, _ := hot.data.inMemory()
	require.Equal(t, uint32(n), first, "every event is in DataCF")

	ids := make([]uint32, n)
	for i := range n {
		ids[i] = uint32(i)
	}
	fetched, err := hot.FetchEvents(context.Background(), ids)
	require.NoError(t, err)
	require.Len(t, fetched, n)
	for i := range n {
		expected := fmt.Sprintf("evt-%03d", i)
		assert.Equal(t, expected, dataSym(t, fetched[i]),
			"position %d", i)
	}
}

// TestHotStore_FetchEventsHonorsContext pins that a canceled context
// stops FetchEvents before its first BatchMultiGet.
func TestHotStore_FetchEventsHonorsContext(t *testing.T) {
	const chunkID = chunk.ID(0)
	h := openHotStoreForTest(t, chunkID)
	p, _ := makePayload("only")
	require.NoError(t, ingestLedgerEvents(h.store, 2, []Payload{p}))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := h.store.FetchEvents(ctx, []uint32{0})
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
}

// TestHotStore_FetchEventsRejectsUnsortedInput pins the sorted-input
// precondition: unsorted positions are rejected up front with
// ErrUnsortedEventIDs before any I/O — mirrors the cold-side
// behavior. Covers both out-of-order and duplicate.
func TestHotStore_FetchEventsRejectsUnsortedInput(t *testing.T) {
	const chunkID = chunk.ID(0)
	h := openHotStoreForTest(t, chunkID)
	p1, _ := makePayload("a")
	p1.LedgerSequence = 2
	p2, _ := makePayload("b")
	p2.LedgerSequence = 2
	p3, _ := makePayload("c")
	p3.LedgerSequence = 2
	require.NoError(t, ingestLedgerEvents(h.store, 2, []Payload{p1, p2, p3}))

	_, err := h.store.FetchEvents(context.Background(), []uint32{2, 0})
	require.ErrorIs(t, err, ErrUnsortedEventIDs, "out-of-order input must error")

	_, err = h.store.FetchEvents(context.Background(), []uint32{0, 0})
	require.ErrorIs(t, err, ErrUnsortedEventIDs, "duplicate input must error")
}

func TestHotStore_AllStreamsInEventIDOrder(t *testing.T) {
	const chunkID = chunk.ID(0)
	h := openHotStoreForTest(t, chunkID)
	p1, _ := makePayload("a")
	p1.LedgerSequence = 2
	p2, _ := makePayload("b")
	p2.LedgerSequence = 2
	require.NoError(t, ingestLedgerEvents(h.store, 2, []Payload{p1, p2}))
	p3, _ := makePayload("c")
	p3.LedgerSequence = 3
	require.NoError(t, ingestLedgerEvents(h.store, 3, []Payload{p3}))

	got := make([]string, 0, 3)
	gotLedgers := make([]uint32, 0, 3)
	for p, err := range h.store.All(context.Background()) {
		require.NoError(t, err)
		got = append(got, dataSym(t, p))
		gotLedgers = append(gotLedgers, p.LedgerSequence)
	}
	assert.Equal(t, []string{"a", "b", "c"}, got)
	assert.Equal(t, []uint32{2, 2, 3}, gotLedgers)
}

func TestHotStore_AllEmptyChunkYieldsNothing(t *testing.T) {
	h := openHotStoreForTest(t, 0)
	var count int
	for _, err := range h.store.All(context.Background()) {
		require.NoError(t, err)
		count++
	}
	assert.Zero(t, count)
}

func TestHotStore_CloseRejectsWrites(t *testing.T) {
	h := openHotStoreForTest(t, 0)
	require.NoError(t, h.raw.Close())
	err := ingestLedgerEvents(h.store, 2, nil)
	assert.ErrorIs(t, err, stores.ErrStoreClosed)
}

// Every read method fails loudly after Close.
func TestHotStore_PostCloseReadsError(t *testing.T) {
	const chunkID = chunk.ID(0)
	h := openHotStoreForTest(t, chunkID)

	p, terms := makePayload("seed")
	require.NoError(t, ingestLedgerEvents(h.store, chunkID.FirstLedger(), []Payload{p}))
	require.NoError(t, h.raw.Close())

	// LookupTerms must error rather than silently returning cached bitmaps.
	bms, _, err := h.store.LookupTerms(context.Background(), []Term{terms[0]}, everyID)
	assert.Nil(t, bms)
	require.ErrorIs(t, err, stores.ErrStoreClosed)

	// FetchEvents returns ErrStoreClosed.
	_, err = h.store.FetchEvents(context.Background(), []uint32{0})
	require.ErrorIs(t, err, stores.ErrStoreClosed)

	// All iterator yields ErrStoreClosed on first step.
	require.ErrorIs(t, firstIterError(h.store.All(context.Background())), stores.ErrStoreClosed)

	// Post-Close: ChunkID still works (constructor param);
	// EventCount and Offsets return ErrStoreClosed.
	assert.Equal(t, chunkID, h.store.ChunkID())
	_, err = h.store.EventCount()
	require.ErrorIs(t, err, stores.ErrStoreClosed)
	_, err = h.store.Offsets()
	require.ErrorIs(t, err, stores.ErrStoreClosed)
}

// TestHotStore_IngestLedgerEvents_DuplicateLedgerErrors pins the sequencing
// contract after the staging collapse (#30): re-ingesting an already-committed
// ledger is NOT a silent no-op — it is a mis-sequencing error (ErrLedgerOutOfOrder)
// that leaves state untouched (Store.Batch discards the WriteBatch on the error).
// Under decision (a) the ingestion loop always resumes at MaxCommittedSeq+1 and
// the shared cursor validates contiguity, so a duplicate can only mean a broken
// source — an error, never silent tolerance.
func TestHotStore_IngestLedgerEvents_DuplicateLedgerErrors(t *testing.T) {
	const chunkID = chunk.ID(0)
	h := openHotStoreForTest(t, chunkID)
	first := chunkID.FirstLedger()

	p1, _ := makePayload("a")
	require.NoError(t, ingestLedgerEvents(h.store, first, []Payload{p1}))

	countBefore := mustEventCount(t, h.store)

	// Re-ingesting the same ledger errors (expected is now first+1).
	p2, _ := makePayload("b")
	err := ingestLedgerEvents(h.store, first, []Payload{p2})
	require.ErrorIs(t, err, ErrLedgerOutOfOrder, "a re-delivered committed ledger must error, not no-op")

	assert.Equal(t, countBefore, mustEventCount(t, h.store), "event count must not advance on the rejected ingest")

	// The original ledger's event is untouched, and the rejected batch committed
	// nothing (Store.Batch discards the WriteBatch on the callback error).
	got, err := h.store.FetchEvents(context.Background(), []uint32{0})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "a", dataSym(t, got[0]), "original event must survive the rejected re-ingest")

	// The rejected payload must not reach the index. makePayload shares
	// its contract ID, type and topic count across symbols, so topic0 is
	// the term that tells the two payloads apart.
	assert.True(t, lookupOne(t, h.store, topic0Term(t, p2)).IsEmpty(),
		"the rejected payload's topic0 term must not appear in the index")
}

// TestHotStore_IngestLedgerEvents_RejectsLedgerGap pins the contract
// that skipping a ledger errors out without committing.
func TestHotStore_IngestLedgerEvents_RejectsLedgerGap(t *testing.T) {
	const chunkID = chunk.ID(0)
	h := openHotStoreForTest(t, chunkID)
	first := chunkID.FirstLedger()

	p1, _ := makePayload("a")
	require.NoError(t, ingestLedgerEvents(h.store, first, []Payload{p1}))

	countBefore := mustEventCount(t, h.store)

	// Skip first+1; jump directly to first+2.
	p2, _ := makePayload("c")
	err := ingestLedgerEvents(h.store, first+2, []Payload{p2})
	require.ErrorIs(t, err, ErrLedgerOutOfOrder)

	assert.Equal(t, countBefore, mustEventCount(t, h.store))
}

// TestHotStore_IngestLedgerEvents_RejectsOutOfRangeLedger pins the
// contract that a ledger outside [FirstLedger, LastLedger] is rejected.
func TestHotStore_IngestLedgerEvents_RejectsOutOfRangeLedger(t *testing.T) {
	const chunkID = chunk.ID(0)
	h := openHotStoreForTest(t, chunkID)

	p, _ := makePayload("a")

	// Below range (chunk 0's FirstLedger is FirstLedgerSeq == 2).
	err := ingestLedgerEvents(h.store, 1, []Payload{p})
	require.ErrorIs(t, err, ErrLedgerOutOfRange, "ledger below chunk range")

	// Above range — well past chunk 0's LastLedger.
	err = ingestLedgerEvents(h.store, chunkID.LastLedger()+1, []Payload{p})
	require.ErrorIs(t, err, ErrLedgerOutOfRange, "ledger above chunk range")

	// State must be unchanged after both rejections.
	assert.Equal(t, uint32(0), mustEventCount(t, h.store))
}

func TestHotStore_CloseIsIdempotent(t *testing.T) {
	h := openHotStoreForTest(t, 0)
	require.NoError(t, h.raw.Close())
	assert.NoError(t, h.raw.Close())
}

func TestHotStore_SatisfiesReader(t *testing.T) {
	// Compile-time guard already enforces this via the package-level
	// var declaration; this test demonstrates callers can hold a
	// *HotStore as a Reader for the freeze path and the events pager.
	h := openHotStoreForTest(t, 0)
	var r Reader = h.store
	assert.Equal(t, chunk.ID(0), r.ChunkID())
}

// fetchRangePayloads fully drains FetchRange into a slice for tests
// that want to compare against a known sequence. Shared with
// cold_reader_test.go via the package.
func fetchRangePayloads(t *testing.T, r Reader, start, count uint32) ([]Payload, error) {
	t.Helper()
	var out []Payload
	var firstErr error
	for p, err := range r.FetchRange(context.Background(), start, count) {
		if err != nil {
			firstErr = err
			break
		}
		// FetchRange yields borrowed Payloads (ContractEventBytes valid
		// only for the step); clone to retain past the loop.
		p.ContractEventBytes = bytes.Clone(p.ContractEventBytes)
		out = append(out, p)
	}
	return out, firstErr
}

// firstIterError returns the first non-nil error yielded by seq,
// or nil if the sequence finishes without one. Used by tests that
// pin "after Close, this iterator yields stores.ErrStoreClosed and
// stops" — the iterator returns immediately after the error yield,
// so the helper doesn't walk a long sequence in practice. Shared
// with cold_reader_test.go.
func firstIterError(seq iter.Seq2[Payload, error]) error {
	for _, err := range seq {
		if err != nil {
			return err
		}
	}
	return nil
}

// lookupOne resolves a single term over the whole chunk through the batched
// LookupTerms API and returns its bitmap. Shared by the hot/cold/query tests
// that assert on one term at a time. It requires LookupTerms to succeed, so
// closed/corrupt-path tests must call LookupTerms directly and assert on the
// error.
func lookupOne(t *testing.T, r Reader, term Term) *roaring.Bitmap {
	t.Helper()
	bms, _, err := r.LookupTerms(context.Background(), []Term{term}, everyID)
	require.NoError(t, err)
	require.Len(t, bms, 1)
	return bms[0]
}

func TestHotStore_FetchRangeMidRange(t *testing.T) {
	const chunkID = chunk.ID(0)
	h := openHotStoreForTest(t, chunkID)
	first := chunkID.FirstLedger()

	payloads := make([]Payload, 5)
	for i := range payloads {
		p, _ := makePayload(fmt.Sprintf("evt-%d", i))
		payloads[i] = p
	}
	require.NoError(t, ingestLedgerEvents(h.store, first, payloads))

	got, err := fetchRangePayloads(t, h.store, 1, 3)
	require.NoError(t, err)
	require.Len(t, got, 3)
	for i, p := range got {
		want := fmt.Sprintf("evt-%d", i+1)
		assert.Equal(t, want, dataSym(t, p))
	}
}

func TestHotStore_FetchRangeZeroCountYieldsNothing(t *testing.T) {
	h := openHotStoreForTest(t, 0)
	got, err := fetchRangePayloads(t, h.store, 0, 0)
	require.NoError(t, err)
	assert.Empty(t, got)
}

func TestHotStore_FetchRangeOutOfBoundsErrors(t *testing.T) {
	const chunkID = chunk.ID(0)
	h := openHotStoreForTest(t, chunkID)
	p, _ := makePayload("only")
	require.NoError(t, ingestLedgerEvents(h.store, chunkID.FirstLedger(), []Payload{p}))

	_, err := fetchRangePayloads(t, h.store, 0, 2) // count > EventCount
	require.Error(t, err)
	_, err = fetchRangePayloads(t, h.store, 1, 1) // start at EventCount
	require.Error(t, err)
}

func TestHotStore_FetchRangePostCloseYieldsErrClosed(t *testing.T) {
	const chunkID = chunk.ID(0)
	h := openHotStoreForTest(t, chunkID)
	require.NoError(t, h.raw.Close())

	require.ErrorIs(t, firstIterError(h.store.FetchRange(context.Background(), 0, 1)), stores.ErrStoreClosed)
}

func TestHotStore_AllMatchesFetchRange(t *testing.T) {
	const chunkID = chunk.ID(0)
	h := openHotStoreForTest(t, chunkID)
	first := chunkID.FirstLedger()
	payloads := make([]Payload, 4)
	for i := range payloads {
		p, _ := makePayload(fmt.Sprintf("e%d", i))
		payloads[i] = p
	}
	require.NoError(t, ingestLedgerEvents(h.store, first, payloads))

	allSyms := make([]string, 0, len(payloads))
	for p, err := range h.store.All(context.Background()) {
		require.NoError(t, err)
		allSyms = append(allSyms, dataSym(t, p))
	}
	got, err := fetchRangePayloads(t, h.store, 0, uint32(len(payloads)))
	require.NoError(t, err)
	rangeSyms := make([]string, 0, len(got))
	for _, p := range got {
		rangeSyms = append(rangeSyms, dataSym(t, p))
	}
	assert.Equal(t, allSyms, rangeSyms)
}

// mustEventCount asserts r.EventCount() succeeds and returns the
// count. Reduces test-side boilerplate around the (uint32, error)
// signature; failures bail out cleanly via t.Fatal.
func mustEventCount(t *testing.T, r Reader) uint32 {
	t.Helper()
	c, err := r.EventCount()
	require.NoError(t, err)
	return c
}

// mustOffsets asserts r.Offsets() succeeds and returns the offsets.
func mustOffsets(t *testing.T, r Reader) *LedgerOffsets {
	t.Helper()
	o, err := r.Offsets()
	require.NoError(t, err)
	require.NotNil(t, o)
	return o
}

// addPostings injects postings into the slab being filled, the way a term
// hash collision would. No ingest may run beside it.
func addPostings(h *HotStore, term Term, ids ...uint32) {
	live := h.index.unsealed.Load().Live
	for _, id := range ids {
		live.add(term.Key(h.index.secret), id)
	}
}

// ingestLedgerEvents commits one ledger's events through AddToBatch in a
// test-owned batch and then applies them: the production write shape,
// reduced to a test seeding call.
func ingestLedgerEvents(h *HotStore, ledgerSeq uint32, payloads []Payload) error {
	if h.chunkStore.IsClosed() {
		return stores.ErrStoreClosed
	}
	e, err := h.Derive(ledgerSeq, payloads)
	if err != nil {
		return err
	}
	if err := h.chunkStore.Batch(func(b *rocksdb.BatchWriter) error {
		b.Put(testLedgersCF, encodeOffsetKey(ledgerSeq), encodeTestLedger(payloads))
		return h.AddToBatch(b, e)
	}); err != nil {
		return err
	}
	return h.Apply(e)
}

// TestHotStore_MixedPayloadFlags tests that records with and without an inner
// hash in one ledger read back through FetchEvents and All with their own
// inner hashes.
func TestHotStore_MixedPayloadFlags(t *testing.T) {
	h := openHotStoreForTest(t, chunk.ID(0))
	p1, _ := makePayload("a")
	p1.InnerTxHash = xdr.Hash{0x0a}
	p2, _ := makePayload("b")
	p3, _ := makePayload("c")
	p3.InnerTxHash = xdr.Hash{0x0c}
	want := []Payload{p1, p2, p3}
	for i := range want {
		want[i].LedgerSequence = 2
	}
	require.NoError(t, ingestLedgerEvents(h.store, 2, want))

	fetched, err := h.store.FetchEvents(context.Background(), []uint32{0, 1, 2})
	require.NoError(t, err)
	require.Len(t, fetched, len(want))
	for i := range want {
		assert.Equal(t, want[i].InnerTxHash, fetched[i].InnerTxHash, "FetchEvents %d", i)
	}
	i := 0
	for p, err := range h.store.All(context.Background()) {
		require.NoError(t, err)
		assert.Equal(t, want[i].InnerTxHash, p.InnerTxHash, "All %d", i)
		assert.Equal(t, dataSym(t, want[i]), dataSym(t, p), "All %d", i)
		i++
	}
	assert.Equal(t, len(want), i)
}
