package event

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/packfile"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores"
)

// buildColdFixture writes a complete cold artifact set (events.pack
// + index.pack + index.hash) into a fresh directory by:
//   - writing every payload to events.pack in order,
//   - feeding the same payload's indexed (contractID + topic0)
//     fields into a fresh Bitmaps (matching what the freezer
//     would do via TermsForBytes + idx.Add),
//   - finalizing with ColdIndexBuilder.Write.
//
// Layout:
//
//   - ledgers [first, first+ledgersPerChunk) where first is
//     chunkID.FirstLedger().
//   - First ledger has `eventsPerLedger` events; subsequent ledgers
//     are empty (zero events). That gives a non-trivial offsets
//     array AND lets every test assert event IDs without modular
//     arithmetic.
//   - Each event carries a unique symbol so FetchEvents round-trips
//     can verify ordering by symbol.
//
// Returns the directory plus the list of payloads written.
//
//nolint:unparam // chunkID kept as a param to mirror production call sites and make per-test override easy
func buildColdFixture(t *testing.T, chunkID chunk.ID, eventsPerLedger, ledgersPerChunk int) (string, []Payload) {
	t.Helper()
	dir := t.TempDir()
	first := chunkID.FirstLedger()

	cw, err := NewColdWriter(chunkID, dir, ColdWriterOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cw.Close() })

	idx := NewBitmaps()
	offsets := NewLedgerOffsets(first)

	payloads := make([]Payload, 0, eventsPerLedger*ledgersPerChunk)
	eventID := uint32(0)
	for ledgerOffset := range ledgersPerChunk {
		ledgerSeq := first + uint32(ledgerOffset)
		var count uint32
		if ledgerOffset == 0 {
			count = uint32(eventsPerLedger)
		}
		for range count {
			p := makeColdPayload(ledgerSeq, 1, fmt.Sprintf("e%d", eventID))
			payloads = append(payloads, p)
			require.NoError(t, cw.Append(p))

			// Index the contractID and topic0 terms under the secret the reader keys with.
			ev := eventOf(p)
			idx.AddTo(NewTerm(FieldContractID, ev.ContractId[:]).Key(testIndexSecret), eventID)
			topicBytes, err := ev.Body.V0.Topics[0].MarshalBinary()
			require.NoError(t, err)
			idx.AddTo(NewTerm(FieldTopic0, topicBytes).Key(testIndexSecret), eventID)

			eventID++
		}
		require.NoError(t, offsets.Append(ledgerSeq, count))
	}

	require.NoError(t, cw.Finish(offsets))
	require.NoError(t, writeColdIndex(context.Background(), chunkID, idx, dir, testIndexSecret))
	return dir, payloads
}

// anyTerm is a term for a lookup whose result the test does not use.
const anyTerm = Term("any")

func contractTerm(p Payload) Term {
	return NewTerm(FieldContractID, eventOf(p).ContractId[:])
}

func topic0Term(t *testing.T, p Payload) Term {
	t.Helper()
	bytes, err := eventOf(p).Body.V0.Topics[0].MarshalBinary()
	require.NoError(t, err)
	return NewTerm(FieldTopic0, bytes)
}

func TestColdReader_OpenRoundTrip(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, payloads := buildColdFixture(t, chunkID, 5, 3)

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	assert.Equal(t, chunkID, cr.ChunkID())
	assert.Equal(t, uint32(len(payloads)), mustEventCount(t, cr))
	offsets := mustOffsets(t, cr)
	assert.Equal(t, chunkID.FirstLedger(), offsets.StartLedger())
	assert.Equal(t, 3, offsets.LedgerCount())
}

func TestColdReader_LookupKnownTerm(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, payloads := buildColdFixture(t, chunkID, 4, 1)

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	// Every payload's contractID is the same; lookup that term and
	// expect a bitmap containing every event's ID.
	bm := lookupOne(t, cr, contractTerm(payloads[0]))
	require.NotNil(t, bm)
	assert.Equal(t, uint64(len(payloads)), bm.GetCardinality())
	for i := range payloads {
		assert.True(t, bm.Contains(uint32(i)), "missing event id %d in contractID bitmap", i)
	}

	// Each payload has a unique topic0 (the symbol); each topic
	// looks up to exactly one event id.
	for i, p := range payloads {
		bm := lookupOne(t, cr, topic0Term(t, p))
		require.NotNil(t, bm, "topic0 lookup for payload %d", i)
		assert.Equal(t, uint64(1), bm.GetCardinality())
		assert.True(t, bm.Contains(uint32(i)))
	}
}

// TestColdReader_SplitRootsRoundTrip reads a chunk whose events.pack and index
// files live in different directories, the production layout.
func TestColdReader_SplitRootsRoundTrip(t *testing.T) {
	const chunkID = chunk.ID(0)
	dataDir, payloads := buildColdFixture(t, chunkID, 4, 1)
	indexDir := t.TempDir()
	for _, name := range []string{IndexPackName(chunkID), IndexHashName(chunkID)} {
		require.NoError(t, os.Rename(filepath.Join(dataDir, name), filepath.Join(indexDir, name)))
	}

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dataDir, Index: indexDir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	bm := lookupOne(t, cr, contractTerm(payloads[0]))
	require.NotNil(t, bm)
	assert.Equal(t, uint64(len(payloads)), bm.GetCardinality())

	last := uint32(len(payloads) - 1)
	got, err := cr.FetchEvents(context.Background(), []uint32{0, last})
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, dataSym(t, payloads[0]), dataSym(t, got[0]))
	assert.Equal(t, dataSym(t, payloads[last]), dataSym(t, got[1]))
}

func TestColdReader_LookupUnseenTermReturnsNil(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, _ := buildColdFixture(t, chunkID, 32, 1)

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	// Drive a batch of synthetic unseen keys. Both miss paths
	// (streamhash fast-no-match AND fingerprint mismatch) must
	// surface a clean miss: a nil bitmap and no error. We don't care
	// which path each key takes — only that every outcome is nil.
	for i := range 100 {
		term := NewTerm(FieldTopic1, fmt.Appendf(nil, "never-added-%d", i))
		assert.Nil(t, lookupOne(t, cr, term), "unseen term %d returned a bitmap", i)
	}
}

func TestColdReader_LookupTermsReturnsFreshBitmaps(t *testing.T) {
	// Two LookupTerms calls for the same term return independent
	// bitmaps — mutating one must not affect the other. The interface
	// contract says cold-side results are freshly unmarshaled and
	// logically owned by the caller; this pins that a mutation cannot
	// bleed into a later lookup.
	const chunkID = chunk.ID(0)
	dir, payloads := buildColdFixture(t, chunkID, 8, 1)

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	term := contractTerm(payloads[0])
	first := lookupOne(t, cr, term)
	require.NotNil(t, first)
	first.Add(999_999)

	second := lookupOne(t, cr, term)
	require.NotNil(t, second)
	assert.False(t, second.Contains(999_999),
		"a LookupTerms result mutation must not bleed into the next lookup")
}

func TestColdReader_FetchEventsRoundTrip(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, payloads := buildColdFixture(t, chunkID, 5, 1)

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	want := []uint32{0, 1, 2, 3, 4}
	got, err := cr.FetchEvents(context.Background(), want)
	require.NoError(t, err)
	require.Len(t, got, len(want))
	for i, id := range want {
		expected := dataSym(t, payloads[id])
		assert.Equal(t, expected, dataSym(t, got[i]),
			"position %d: id %d", i, id)
	}
}

func TestColdReader_FetchEventsRejectsOutOfRangeID(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, _ := buildColdFixture(t, chunkID, 3, 1)

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	_, err = cr.FetchEvents(context.Background(), []uint32{0, 99})
	assert.Error(t, err, "FetchEvents must error on out-of-range eventID")
}

func TestColdReader_AllStreamsInEventIDOrder(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, payloads := buildColdFixture(t, chunkID, 6, 1)

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	var seen int
	for p, err := range cr.All(context.Background()) {
		require.NoError(t, err)
		expected := dataSym(t, payloads[seen])
		got := dataSym(t, p)
		assert.Equal(t, expected, got, "position %d", seen)
		seen++
	}
	assert.Equal(t, len(payloads), seen)
}

func TestColdReader_AllEmptyChunkYieldsNothing(t *testing.T) {
	// An empty chunk shouldn't happen in production (freeze refuses
	// empty chunks), but the iterator path should handle count=0
	// cleanly anyway. Construct a chunk with one ledger of zero
	// events by writing only offsets — but ColdReader still expects
	// index.pack, so we must add a single dummy event for the
	// index. Skip this edge case and instead test a 1-event chunk
	// to validate the iteration loop bottoms out correctly.
	const chunkID = chunk.ID(0)
	dir, payloads := buildColdFixture(t, chunkID, 1, 1)

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	require.Len(t, payloads, 1)
	var seen int
	for _, err := range cr.All(context.Background()) {
		require.NoError(t, err)
		seen++
	}
	assert.Equal(t, 1, seen)
}

// TestColdReader_EventlessChunk round-trips a chunk with zero events
// (e.g. a pre-Soroban backfill range): ColdIndexBuilder.Write publishes a real
// empty index, and every read path resolves cleanly — no missing-file
// errors, no special casing for the orchestrator.
func TestColdReader_EventlessChunk(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, payloads := buildColdFixture(t, chunkID, 0, 2)
	require.Empty(t, payloads)

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	cnt, err := cr.EventCount()
	require.NoError(t, err)
	assert.Zero(t, cnt)

	// Term-filtered paths miss cleanly (nil bitmap, no error) instead
	// of surfacing a filesystem error.
	someTerm := NewTerm(FieldContractID, []byte("any"))
	bms, _, err := cr.LookupTerms(context.Background(), []Term{someTerm}, everyID)
	require.NoError(t, err)
	require.Len(t, bms, 1)
	assert.Nil(t, bms[0])

	// Full-scan path yields nothing.
	for _, err := range cr.All(context.Background()) {
		require.NoError(t, err)
		t.Fatal("eventless chunk must yield no events")
	}

	// Offsets still cover both (empty) ledgers.
	offsets, err := cr.Offsets()
	require.NoError(t, err)
	assert.Equal(t, 2, offsets.LedgerCount())
}

// TestColdReader_EmptyIndexOverNonEmptyPackErrors covers the cross-check
// guarding a zero-term index: it is only valid when events.pack is also
// empty. A real empty index.hash mispaired onto a chunk whose events.pack
// holds events must fail loudly at the first lookup, not silently match
// nothing.
func TestColdReader_EmptyIndexOverNonEmptyPackErrors(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, payloads := buildColdFixture(t, chunkID, 2, 1)
	require.NotEmpty(t, payloads)

	// Mispair a real empty index.hash (from an eventless build of the same
	// chunk) onto this non-empty chunk.
	emptyDir, _ := buildColdFixture(t, chunkID, 0, 1)
	emptyHash, err := os.ReadFile(filepath.Join(emptyDir, IndexHashName(chunkID)))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, IndexHashName(chunkID)), emptyHash, 0o644))

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err, "Open is lazy — the mismatch surfaces at first Lookup")
	t.Cleanup(func() { _ = cr.Close() })

	// The mismatch must surface as an error, not a clean miss (nil, no error).
	_, _, lerr := cr.LookupTerms(context.Background(), []Term{contractTerm(payloads[0])}, everyID)
	require.ErrorIs(t, lerr, stores.ErrCorrupt, "a mispaired empty index must error, not miss silently (nil bitmap)")
	assert.Contains(t, lerr.Error(), "holds zero terms")
}

// OpenColdReader is non-blocking: it does no I/O, so a missing or
// corrupted cold dir doesn't surface at Open time. Errors surface
// from the first method call that needs the missing piece —
// events.pack for metadata, index.hash for Lookup.

func TestColdReader_OpenMissingEventsPack(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir := t.TempDir()
	// No files written.

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err, "Open is lazy — files missing should not error at construction")
	t.Cleanup(func() { _ = cr.Close() })

	// First metadata access drives events.pack open → missing-file error.
	_, err = cr.EventCount()
	assert.Error(t, err, "missing events.pack must surface from the first metadata access")
}

// Routing only opens the files of a chunk the snapshot holds as frozen, so a
// missing one must count — once per file, however often the reader is asked.
func TestMissingFileOpens_CountsEachAbsentFileOnce(t *testing.T) {
	const chunkID = chunk.ID(0)
	for _, tc := range []struct {
		name   string
		remove func(chunk.ID) string
		read   func(*ColdReader) error
	}{
		{"events.pack", EventsPackName, func(cr *ColdReader) error {
			_, err := cr.EventCount()
			return err
		}},
		{"index.pack", IndexPackName, func(cr *ColdReader) error {
			_, _, err := cr.LookupTerms(context.Background(), []Term{anyTerm}, everyID)
			return err
		}},
		{"index.hash", IndexHashName, func(cr *ColdReader) error {
			_, _, err := cr.LookupTerms(context.Background(), []Term{anyTerm}, everyID)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, _ := buildColdFixture(t, chunkID, 2, 1)
			require.NoError(t, os.Remove(filepath.Join(dir, tc.remove(chunkID))))

			before := MissingFileOpens()
			cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
			require.NoError(t, err)
			t.Cleanup(func() { _ = cr.Close() })

			require.Error(t, tc.read(cr))
			require.Error(t, tc.read(cr), "the failed open is cached")
			assert.Equal(t, before+1, MissingFileOpens())
		})
	}
}

// A complete chunk counts nothing.
func TestMissingFileOpens_IgnoresPresentFiles(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, _ := buildColdFixture(t, chunkID, 2, 1)

	before := MissingFileOpens()
	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	_, err = cr.EventCount()
	require.NoError(t, err)
	_, _, err = cr.LookupTerms(context.Background(), []Term{anyTerm}, everyID)
	require.NoError(t, err)
	require.NoError(t, cr.Close())
	assert.Equal(t, before, MissingFileOpens())
}

func TestColdReader_OpenMissingIndexHash(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, _ := buildColdFixture(t, chunkID, 2, 1)

	// Delete index.hash to simulate a corrupted/incomplete cold dir.
	require.NoError(t, os.Remove(filepath.Join(dir, IndexHashName(chunkID))))

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err, "Open is lazy — files missing should not error at construction")
	t.Cleanup(func() { _ = cr.Close() })

	// First LookupTerms awaits the background MPHF load → missing-file error.
	_, _, err = cr.LookupTerms(context.Background(), []Term{""}, everyID)
	assert.Error(t, err, "missing index.hash must surface from the first LookupTerms")
}

func TestColdReader_CloseIsIdempotent(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, _ := buildColdFixture(t, chunkID, 2, 1)
	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	require.NoError(t, cr.Close())
	assert.NoError(t, cr.Close())
}

func TestColdReader_PostCloseMethodsError(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, payloads := buildColdFixture(t, chunkID, 2, 1)
	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	require.NoError(t, cr.Close())

	_, _, err = cr.LookupTerms(context.Background(), []Term{contractTerm(payloads[0])}, everyID)
	require.ErrorIs(t, err, stores.ErrStoreClosed)

	_, err = cr.FetchEvents(context.Background(), []uint32{0})
	require.ErrorIs(t, err, stores.ErrStoreClosed)

	assert.ErrorIs(t, firstIterError(cr.All(context.Background())), stores.ErrStoreClosed)
}

// TestColdReader_MetadataErrorsAfterClose pins the post-Close
// contract for the fallible metadata accessors: EventCount and
// Offsets return stores.ErrStoreClosed after Close. ChunkID is
// infallible (it's a constructor parameter, not loaded from the
// file) so it keeps returning the cached value.
func TestColdReader_MetadataErrorsAfterClose(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, _ := buildColdFixture(t, chunkID, 5, 3)
	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)

	require.NoError(t, cr.Close())

	assert.Equal(t, chunkID, cr.ChunkID(),
		"ChunkID must keep returning the constructor-supplied value after Close")

	_, err = cr.EventCount()
	require.ErrorIs(t, err, stores.ErrStoreClosed)

	_, err = cr.Offsets()
	require.ErrorIs(t, err, stores.ErrStoreClosed)
}

func TestColdReader_SatisfiesReaderInterface(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, _ := buildColdFixture(t, chunkID, 1, 1)
	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	var r Reader = cr
	assert.Equal(t, chunkID, r.ChunkID())
}

// TestColdReader_MPHFSurvivesIndexHashDeletion pins that an open reader
// keeps serving after its index.hash is unlinked: the mapping keeps the
// file's inode alive until Close.
//
// Open is lazy under the async-open design, so we drive a Lookup
// before the remove to force the MPHF goroutine to complete first.
func TestColdReader_MPHFSurvivesIndexHashDeletion(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, payloads := buildColdFixture(t, chunkID, 4, 1)

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	// Force the background MPHF open to complete before we delete
	// the file (otherwise the goroutine's open races our os.Remove).
	_ = lookupOne(t, cr, topic0Term(t, payloads[0]))

	require.NoError(t, os.Remove(filepath.Join(dir, IndexHashName(chunkID))))

	// Lookup must still find every term through the open mapping.
	for i, p := range payloads {
		bm := lookupOne(t, cr, topic0Term(t, p))
		require.NotNil(t, bm, "lookup after index.hash deletion (payload %d)", i)
		assert.True(t, bm.Contains(uint32(i)))
	}
}

// TestColdReader_OpenWithConcurrency pins that
// ColdReaderOptions.Concurrency is forwarded to both packfile.Open
// calls and the reader behaves identically to the default-concurrency
// path. The packfile reader normalizes Concurrency=0 to 1 (serial);
// values >1 must produce the same logical results.
func TestColdReader_OpenWithConcurrency(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, payloads := buildColdFixture(t, chunkID, 8, 1)

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{Concurrency: 4})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	// Metadata: identical to default-concurrency case.
	count := mustEventCount(t, cr)
	require.NoError(t, err)
	assert.Equal(t, uint32(len(payloads)), count)

	// Lookup path uses index.pack — exercise it.
	bm := lookupOne(t, cr, contractTerm(payloads[0]))
	assert.Equal(t, uint64(len(payloads)), bm.GetCardinality())

	// FetchEvents path uses events.pack — exercise it with a
	// multi-position request (the case Concurrency actually
	// accelerates via ReadItems in production).
	want := []uint32{0, 2, 5, 7}
	got, err := cr.FetchEvents(context.Background(), want)
	require.NoError(t, err)
	require.Len(t, got, len(want))
	for i, id := range want {
		expected := dataSym(t, payloads[id])
		assert.Equal(t, expected, dataSym(t, got[i]))
	}
}

// TestColdReader_OpenWithNegativeConcurrency pins that an invalid
// Concurrency value surfaces as an error from the first read call
// (packfile rejects negative Concurrency synchronously inside Open
// and stashes the error for the first metadata access — which for
// ColdReader is during OpenColdReader itself).
func TestColdReader_OpenWithNegativeConcurrency(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, _ := buildColdFixture(t, chunkID, 2, 1)

	_, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{Concurrency: -1})
	assert.Error(t, err)
}

// TestColdReader_FetchEventsRejectsUnsortedInput pins the sorted-input
// precondition: unsorted positions are rejected up front with
// ErrUnsortedEventIDs before any I/O. The test exercises both the
// duplicate case and the out-of-order case.
func TestColdReader_FetchEventsRejectsUnsortedInput(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, _ := buildColdFixture(t, chunkID, 5, 1)
	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	_, err = cr.FetchEvents(context.Background(), []uint32{2, 0})
	require.ErrorIs(t, err, ErrUnsortedEventIDs, "out-of-order input must error")

	_, err = cr.FetchEvents(context.Background(), []uint32{0, 0})
	require.ErrorIs(t, err, ErrUnsortedEventIDs, "duplicate input must error")
}

// TestColdReader_FetchEventsHonorsContext pins that a pre-canceled
// context is observed before any record I/O — FetchEvents returns
// context.Canceled, not a partial slice. packfile.ReadItems checks
// ctx.Err() between batches; for a single-batch request the check
// happens at the top of the function before any ReadAt fires.
func TestColdReader_FetchEventsHonorsContext(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, _ := buildColdFixture(t, chunkID, 5, 1)
	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err = cr.FetchEvents(ctx, []uint32{0, 1, 2, 3, 4})
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
}

// TestColdReader_LookupTerms exercises the batched LookupTerms API
// against a fixture with a mix of hit/miss keys. result[i] must
// align positionally with keys[i]; misses surface as a nil bitmap
// rather than an error.
func TestColdReader_LookupTerms(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, payloads := buildColdFixture(t, chunkID, 4, 1)

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{Concurrency: 4})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	contract := contractTerm(payloads[0])
	topic := topic0Term(t, payloads[0])
	missing := NewTerm(FieldTopic1, []byte("never-added"))

	terms := []Term{contract, missing, topic, missing}
	bms, covered, err := cr.LookupTerms(context.Background(), terms, everyID)
	require.NoError(t, err)
	require.Len(t, bms, len(terms))
	assert.Equal(t, IDRange{End: math.MaxUint32}, covered.IDRange, "whole terms cover the whole id space")

	require.NotNil(t, bms[0], "contract key should hit")
	assert.Equal(t, uint64(len(payloads)), bms[0].GetCardinality())

	assert.Nil(t, bms[1], "missing key should be nil")

	require.NotNil(t, bms[2], "topic key should hit")
	assert.Equal(t, uint64(1), bms[2].GetCardinality())
	assert.True(t, bms[2].Contains(0))

	assert.Nil(t, bms[3], "second missing must also be nil")
}

// TestColdReader_LookupTermsClonesAcrossCalls pins that two
// LookupTerms batches for the same key return independent bitmaps:
// mutating one must not bleed into the next.
func TestColdReader_LookupTermsClonesAcrossCalls(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, payloads := buildColdFixture(t, chunkID, 8, 1)

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	term := contractTerm(payloads[0])
	first, _, err := cr.LookupTerms(context.Background(), []Term{term}, everyID)
	require.NoError(t, err)
	require.Len(t, first, 1)
	require.NotNil(t, first[0])
	first[0].Add(999_999)

	second, _, err := cr.LookupTerms(context.Background(), []Term{term}, everyID)
	require.NoError(t, err)
	require.Len(t, second, 1)
	require.NotNil(t, second[0])
	assert.False(t, second[0].Contains(999_999),
		"a LookupTerms result mutation must not bleed into the next LookupTerms")
}

func TestColdReader_FetchRangeMidRange(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, payloads := buildColdFixture(t, chunkID, 6, 1)

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	got, ferr := fetchRangePayloads(t, cr, 2, 3)
	require.NoError(t, ferr)
	require.Len(t, got, 3)
	for i, p := range got {
		expected := dataSym(t, payloads[i+2])
		assert.Equal(t, expected, dataSym(t, p),
			"position %d", i)
	}
}

func TestColdReader_FetchRangeZeroCountYieldsNothing(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, _ := buildColdFixture(t, chunkID, 3, 1)

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	got, ferr := fetchRangePayloads(t, cr, 0, 0)
	require.NoError(t, ferr)
	assert.Empty(t, got)
}

func TestColdReader_FetchRangeOutOfBoundsErrors(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, payloads := buildColdFixture(t, chunkID, 3, 1)

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	_, ferr := fetchRangePayloads(t, cr, 0, uint32(len(payloads)+1))
	require.Error(t, ferr)
	_, ferr = fetchRangePayloads(t, cr, uint32(len(payloads)), 1)
	require.Error(t, ferr)
}

func TestColdReader_FetchRangePostCloseYieldsErrClosed(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, _ := buildColdFixture(t, chunkID, 3, 1)

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	require.NoError(t, cr.Close())

	require.ErrorIs(t, firstIterError(cr.FetchRange(context.Background(), 0, 1)), stores.ErrStoreClosed)
}

func TestColdReader_AllMatchesFetchRange(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, payloads := buildColdFixture(t, chunkID, 4, 1)

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	var allSyms []string
	for p, err := range cr.All(context.Background()) {
		require.NoError(t, err)
		allSyms = append(allSyms, dataSym(t, p))
	}
	got, ferr := fetchRangePayloads(t, cr, 0, uint32(len(payloads)))
	require.NoError(t, ferr)
	rangeSyms := make([]string, 0, len(got))
	for _, p := range got {
		rangeSyms = append(rangeSyms, dataSym(t, p))
	}
	assert.Equal(t, allSyms, rangeSyms)
}

// writeForeignPack overwrites path with a minimal, valid packfile whose
// trailer Format is not one of the event store's — the "mis-pointed or foreign
// pack" input the open-time format checks reject.
func writeForeignPack(t *testing.T, path string) {
	t.Helper()
	pw, err := packfile.Create(path, packfile.WriterOptions{
		Format:         0xDEADBEEF,
		ItemsPerRecord: 1,
		Overwrite:      true,
	})
	require.NoError(t, err)
	require.NoError(t, pw.AppendItem([]byte("x")))
	require.NoError(t, pw.Finish(nil))
}

// copyFile clobbers dst with src's bytes.
func copyFile(t *testing.T, src, dst string) {
	t.Helper()
	b, err := os.ReadFile(src)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(dst, b, 0o644))
}

// flipByteAt xors the byte at off in the file at path.
func flipByteAt(t *testing.T, path string, off int) {
	t.Helper()
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Greater(t, len(b), off)
	b[off] ^= 0x01
	require.NoError(t, os.WriteFile(path, b, 0o644))
}

// TestColdReader_CorruptIndexPackIsCorrupt is the reason index.pack carries a
// record checksum. roaring's UnmarshalBinary accepts a flipped container bit
// and hands back a DIFFERENT posting set, so without the checksum this lookup
// would return a wrong answer with no error. The first record starts at file
// offset 0, and its first bytes are a term fingerprint followed by that term's
// serialized bitmap.
func TestColdReader_CorruptIndexPackIsCorrupt(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, payloads := buildColdFixture(t, chunkID, 4, 1)
	flipByteAt(t, filepath.Join(dir, IndexPackName(chunkID)), 0)

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	_, _, err = cr.LookupTerms(context.Background(), []Term{contractTerm(payloads[0])}, everyID)
	require.ErrorIs(t, err, stores.ErrCorrupt)
	require.ErrorIs(t, err, packfile.ErrChecksum, "the underlying signal stays in the chain")
}

// TestColdReader_CorruptOffsetsBlobIsCorrupt covers the app-data section, whose
// decoded contents map ledgers to event-ID ranges. A flipped byte there can
// leave the blob structurally valid and silently shift those ranges.
func TestColdReader_CorruptOffsetsBlobIsCorrupt(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, _ := buildColdFixture(t, chunkID, 4, 3)

	eventsPath := filepath.Join(dir, EventsPackName(chunkID))
	b, err := os.ReadFile(eventsPath)
	require.NoError(t, err)

	// Locate the section by its bytes rather than by trailer arithmetic. It
	// sits just before the trailer, so search from the end.
	r := packfile.Open(eventsPath, packfile.ReaderOptions{})
	appData, err := r.AppData()
	require.NoError(t, err)
	require.NoError(t, r.Close())
	require.NotEmpty(t, appData, "fixture should carry an offsets blob")
	off := bytes.LastIndex(b, appData)
	require.GreaterOrEqual(t, off, 0)
	flipByteAt(t, eventsPath, off)

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	_, err = cr.EventCount()
	require.ErrorIs(t, err, stores.ErrCorrupt)
}

// TestColdReader_RejectsWrongFormatEventsPack pins the open-time Format
// dispatch: a mis-pointed events.pack fails loudly at first metadata
// access instead of mid-query with an opaque decode error.
func TestColdReader_RejectsWrongFormatEventsPack(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, _ := buildColdFixture(t, chunkID, 4, 1)
	writeForeignPack(t, filepath.Join(dir, EventsPackName(chunkID)))

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err, "open is lazy; the format check fires on first metadata access")
	t.Cleanup(func() { _ = cr.Close() })

	_, err = cr.EventCount()
	require.ErrorIs(t, err, stores.ErrCorrupt)
	require.ErrorContains(t, err, "expected format")
}

// TestColdReader_RejectsWrongFormatIndexPack is the index.pack half of the
// Format dispatch, firing on the lookup path.
func TestColdReader_RejectsWrongFormatIndexPack(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, payloads := buildColdFixture(t, chunkID, 4, 1)
	writeForeignPack(t, filepath.Join(dir, IndexPackName(chunkID)))

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	_, _, err = cr.LookupTerms(context.Background(), []Term{contractTerm(payloads[0])}, everyID)
	require.ErrorIs(t, err, stores.ErrCorrupt)
	require.ErrorContains(t, err, "expected format")
}

// TestColdReader_RejectsMispairedOffsets pins the load-time cross-check of
// the offsets blob's cumulative total against the pack's item count: a
// mispaired blob (right chunk, wrong build) would otherwise silently clip
// tail events off every per-ledger range.
func TestColdReader_RejectsMispairedOffsets(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir := t.TempDir()
	first := chunkID.FirstLedger()

	cw, err := NewColdWriter(chunkID, dir, ColdWriterOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cw.Close() })
	for i := range 3 {
		require.NoError(t, cw.Append(makeColdPayload(first, 1, fmt.Sprintf("e%d", i))))
	}
	// Offsets sum to 2 events; the pack holds 3. ColdWriter.Finish takes
	// the caller's offsets on trust — the reader-side check is the guard.
	offsets := NewLedgerOffsets(first)
	require.NoError(t, offsets.Append(first, 2))
	require.NoError(t, cw.Finish(offsets))

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	_, err = cr.EventCount()
	require.ErrorIs(t, err, stores.ErrCorrupt)
	require.ErrorContains(t, err, "mispaired offsets")
}

// TestColdReader_RejectsMispairedIndexHash pins the index-pair binding: an
// index.hash whose key count disagrees with index.pack's record count
// (halves from two different builds) must fail at load, not silently
// return a subset of matches.
func TestColdReader_RejectsMispairedIndexHash(t *testing.T) {
	const chunkID = chunk.ID(0)
	dirA, payloadsA := buildColdFixture(t, chunkID, 2, 1) // 4 terms
	dirB, _ := buildColdFixture(t, chunkID, 8, 1)         // 16 terms

	copyFile(t, filepath.Join(dirB, IndexHashName(chunkID)), filepath.Join(dirA, IndexHashName(chunkID)))

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dirA, Index: dirA}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	_, _, err = cr.LookupTerms(context.Background(), []Term{contractTerm(payloadsA[0])}, everyID)
	require.ErrorContains(t, err, "index pair mismatch")
}

// An index.pack with the same entries as its index.hash but another secret
// is refused.
func TestColdReader_RejectsIndexHashUnderAnotherSecret(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, payloads := buildColdFixture(t, chunkID, 4, 1)
	rewriteIndexPack(t, dir, func(a *indexArtifact) { a.appData[11] ^= 1 })

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	_, _, err = cr.LookupTerms(context.Background(), []Term{contractTerm(payloads[0])}, everyID)
	require.ErrorIs(t, err, stores.ErrCorrupt)
	require.ErrorContains(t, err, "different secrets")
}

// TestColdReader_RejectsNonEmptyIndexOnEventlessChunk is the converse of
// the empty-index check: a populated index pair copied onto an
// eventless chunk (a misrouted snapshot) must fail at load.
func TestColdReader_RejectsNonEmptyIndexOnEventlessChunk(t *testing.T) {
	const chunkID = chunk.ID(0)
	dirEventless, _ := buildColdFixture(t, chunkID, 0, 2)
	dirFull, payloads := buildColdFixture(t, chunkID, 4, 1)

	copyFile(t, filepath.Join(dirFull, IndexPackName(chunkID)), filepath.Join(dirEventless, IndexPackName(chunkID)))
	copyFile(t, filepath.Join(dirFull, IndexHashName(chunkID)), filepath.Join(dirEventless, IndexHashName(chunkID)))

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dirEventless, Index: dirEventless}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	_, _, err = cr.LookupTerms(context.Background(), []Term{contractTerm(payloads[0])}, everyID)
	require.ErrorContains(t, err, "eventless")
}

// TestColdReader_CorruptIndexOffsetsIsCorrupt covers the other half of
// index.pack. A record-level flip surfaces through LookupTerms' read; a flip in
// the offsets index or the trailer surfaces at open, through waitLayout,
// which is a different path and has to reach the same sentinel.
func TestColdReader_CorruptIndexOffsetsIsCorrupt(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, payloads := buildColdFixture(t, chunkID, 4, 1)

	// The offsets index sits before the app data and the 44-byte trailer.
	indexPath := filepath.Join(dir, IndexPackName(chunkID))
	b, err := os.ReadFile(indexPath)
	require.NoError(t, err)
	pr := packfile.Open(indexPath, packfile.ReaderOptions{})
	t.Cleanup(func() { _ = pr.Close() })
	tr, err := pr.Trailer()
	require.NoError(t, err)
	require.Positive(t, tr.IndexSize)
	flipByteAt(t, indexPath, len(b)-44-int(tr.AppDataSize)-int(tr.IndexSize))

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	_, _, err = cr.LookupTerms(context.Background(), []Term{contractTerm(payloads[0])}, everyID)
	require.ErrorIs(t, err, stores.ErrCorrupt)
}

// TestColdReader_CloseOnlySurfacesCorrupt covers the reader that is opened and
// closed without a read. Close waits for the background open, so it is the
// first and only place the corruption can surface, and it owes callers the
// same sentinel every other method gives them.
func TestColdReader_CloseOnlySurfacesCorrupt(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, _ := buildColdFixture(t, chunkID, 4, 1)

	indexPath := filepath.Join(dir, IndexPackName(chunkID))
	b, err := os.ReadFile(indexPath)
	require.NoError(t, err)
	pr := packfile.Open(indexPath, packfile.ReaderOptions{})
	t.Cleanup(func() { _ = pr.Close() })
	tr, err := pr.Trailer()
	require.NoError(t, err)
	require.Positive(t, tr.IndexSize)
	flipByteAt(t, indexPath, len(b)-44-int(tr.AppDataSize)-int(tr.IndexSize))

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	require.ErrorIs(t, cr.Close(), stores.ErrCorrupt)
}

// clearRecordChecksumFlag rewrites path's trailer so its record-checksum flag
// is absent and the trailer CRC32C still agrees, which is what a pack built
// before the checksum existed looks like to the reader.
func clearRecordChecksumFlag(t *testing.T, path string) {
	t.Helper()
	const (
		trailerSize = 44
		offFlags    = 5
		offCRC      = 40
		flagRecord  = 1 << 1
	)
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	tr := b[len(b)-trailerSize:]
	require.NotZero(t, tr[offFlags]&flagRecord, "fixture should have been written WITH the flag")
	tr[offFlags] &^= flagRecord
	binary.LittleEndian.PutUint32(tr[offCRC:], crc32.Checksum(tr[:offCRC], crc32.MakeTable(crc32.Castagnoli)))
	require.NoError(t, os.WriteFile(path, b, 0o600))
}

// TestColdReader_UncheckedIndexPackIsCorrupt pins the stale-build rejection.
// The pack is structurally valid and its trailer CRC agrees — only the record
// checksum is absent, which is precisely the artifact that could answer queries
// from unverified bitmaps.
func TestColdReader_UncheckedIndexPackIsCorrupt(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, payloads := buildColdFixture(t, chunkID, 4, 1)
	clearRecordChecksumFlag(t, filepath.Join(dir, IndexPackName(chunkID)))

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	before := stores.CorruptFileReads()
	_, _, err = cr.LookupTerms(context.Background(), []Term{contractTerm(payloads[0])}, everyID)
	require.ErrorIs(t, err, stores.ErrCorrupt)
	// The events reader's own check counts. Other tests may move the tally.
	require.Greater(t, stores.CorruptFileReads(), before)
	// Pin the guard itself: reading a widened record as a narrow one also fails,
	// so a bare ErrCorrupt assertion would survive the guard's removal.
	require.Contains(t, err.Error(), "built without a record checksum")
}

// rewriteIndexPackStamp replaces the chunk's index.pack with a zero-record
// pack carrying the given build stamp. The stamp gate runs before every
// count cross-check, so this exercises the schema/mask refusal on both
// eventful and eventless chunks.
func rewriteIndexPackStamp(t *testing.T, dir string, chunkID chunk.ID, schema uint16, mask uint64) {
	t.Helper()
	stamp := encodeIndexAppData(indexLayout{}, testIndexSecret)
	binary.BigEndian.PutUint16(stamp[1:3], schema)
	binary.BigEndian.PutUint64(stamp[3:11], mask)
	pw, err := packfile.Create(filepath.Join(dir, IndexPackName(chunkID)), indexPackWriterOptions())
	require.NoError(t, err)
	require.NoError(t, pw.Finish(stamp))
}

// TestColdReader_RejectsMismatchedBuildStamp pins the capability gate: an
// index built under a different term schema or field set must refuse at the
// lookup path, on eventful and eventless chunks alike, rather than serve
// as if it could answer this binary's filters.
func TestColdReader_RejectsMismatchedBuildStamp(t *testing.T) {
	cases := []struct {
		name   string
		schema uint16
		mask   uint64
	}{
		{"schema", TermSchemaVersion + 1, IndexedFieldMask()},
		{"mask", TermSchemaVersion, IndexedFieldMask() | 1<<63},
	}
	for _, eventsPerLedger := range []int{2, 0} {
		for _, tc := range cases {
			t.Run(fmt.Sprintf("eventsPerLedger=%d/%s", eventsPerLedger, tc.name), func(t *testing.T) {
				const chunkID = chunk.ID(0)
				dir, _ := buildColdFixture(t, chunkID, eventsPerLedger, 2)
				rewriteIndexPackStamp(t, dir, chunkID, tc.schema, tc.mask)

				cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
				require.NoError(t, err)
				t.Cleanup(func() { _ = cr.Close() })
				_, _, err = cr.LookupTerms(context.Background(), []Term{"\x01"}, everyID)
				require.ErrorContains(t, err, "was built under term schema")
			})
		}
	}
}

// A truncated index.hash is damage: the lookup returns stores.ErrCorrupt and
// counts, and it is not a missing file.
func TestColdReader_TruncatedIndexHashIsCorrupt(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir, payloads := buildColdFixture(t, chunkID, 4, 1)
	hashPath := filepath.Join(dir, IndexHashName(chunkID))
	b, err := os.ReadFile(hashPath)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(hashPath, b[:len(b)/2], 0o600))

	missing, corrupt := MissingFileOpens(), stores.CorruptFileReads()
	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	_, _, err = cr.LookupTerms(context.Background(), []Term{contractTerm(payloads[0])}, everyID)
	require.ErrorIs(t, err, stores.ErrCorrupt)
	assert.Equal(t, missing, MissingFileOpens())
	assert.Greater(t, stores.CorruptFileReads(), corrupt)
}

// A payload that passed its record checksum but does not decode is bad
// content, so it counts. An unknown version is an upgrade problem.
func TestColdPayloadErr(t *testing.T) {
	require.NoError(t, coldPayloadErr(nil))

	before := stores.CorruptFileReads()
	version := fmt.Errorf("%w: 0x09", ErrUnknownPayloadVersion)
	require.NotErrorIs(t, coldPayloadErr(version), stores.ErrCorrupt)
	require.Equal(t, before, stores.CorruptFileReads())

	for _, cause := range []error{ErrShortPayloadBuffer, ErrPayloadLengthMismatch} {
		err := coldPayloadErr(cause)
		require.ErrorIs(t, err, stores.ErrCorrupt)
		require.ErrorIs(t, err, cause)
	}
	require.Equal(t, before+2, stores.CorruptFileReads())
}

// TestColdReader_MixedPayloadVersions tests that one events.pack holding 0x02
// and 0x01 records reads back through FetchEvents and FetchRange.
func TestColdReader_MixedPayloadVersions(t *testing.T) {
	const chunkID = chunk.ID(0)
	dir := t.TempDir()
	first := chunkID.FirstLedger()
	cw, err := NewColdWriter(chunkID, dir, ColdWriterOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cw.Close() })

	want := []Payload{
		makeColdPayload(first, 1, "a"),
		makeColdPayload(first, 2, "b"),
		makeColdPayload(first, 3, "c"),
	}
	want[0].InnerTxHash[0] = 0x0a
	want[2].InnerTxHash[0] = 0x0c
	idx := NewBitmaps()
	for i, p := range want {
		require.NoError(t, cw.Append(p))
		idx.AddTo(contractTerm(p).Key(testIndexSecret), uint32(i))
	}
	offsets := NewLedgerOffsets(first)
	require.NoError(t, offsets.Append(first, uint32(len(want))))
	require.NoError(t, cw.Finish(offsets))
	require.NoError(t, writeColdIndex(context.Background(), chunkID, idx, dir, testIndexSecret))

	cr, err := OpenColdReader(chunkID, ColdDirs{Data: dir, Index: dir}, ColdReaderOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cr.Close() })

	fetched, err := cr.FetchEvents(context.Background(), []uint32{0, 1, 2})
	require.NoError(t, err)
	require.Len(t, fetched, len(want))
	for i := range want {
		assert.Equal(t, want[i].InnerTxHash, fetched[i].InnerTxHash, "FetchEvents %d", i)
		assert.Equal(t, want[i].TxIdx, fetched[i].TxIdx, "FetchEvents %d", i)
	}
	i := 0
	for p, err := range cr.FetchRange(context.Background(), 0, uint32(len(want))) {
		require.NoError(t, err)
		assert.Equal(t, want[i].InnerTxHash, p.InnerTxHash, "FetchRange %d", i)
		assert.Equal(t, dataSym(t, want[i]), dataSym(t, p), "FetchRange %d", i)
		i++
	}
	assert.Equal(t, len(want), i)
}
