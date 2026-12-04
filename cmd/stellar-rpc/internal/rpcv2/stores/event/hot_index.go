package event

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"sync"

	"github.com/RoaringBitmap/roaring/v2"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/rocksdb"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores"
)

// hotIndexKeyLen is an IndexCF key: slab (2 BE) || term key.
const hotIndexKeyLen = 2 + len(TermKey{})

func hotIndexKey(slab uint32, k TermKey) []byte {
	key := make([]byte, hotIndexKeyLen)
	binary.BigEndian.PutUint16(key, uint16(slab)) //nolint:gosec // a chunk has at most 1<<16 slabs
	copy(key[2:], k[:])
	return key
}

// hotIndex is a hot chunk's term index. The slab being filled lives in
// memory. A full slab is sealed: written as one sorted file and loaded into
// IndexCF under keys slab || term key. The files never overlap, so IndexCF
// never compacts, and the index holds at most two slabs of memory whatever
// the chunk holds: the one being filled and the one being sealed.
type hotIndex struct {
	store    *rocksdb.Store
	unsealed *stores.Unsealed[hotSlab]

	// secret keys every term, so callers cannot pick a term's bucket.
	secret [stores.SecretLen]byte
}

// newHotIndex returns the index of a chunk whose IndexCF holds the slabs
// before sealed; its live slab is empty.
func newHotIndex(store *rocksdb.Store, sealed uint32, secret [stores.SecretLen]byte) *hotIndex {
	return &hotIndex{store: store, secret: secret, unsealed: stores.NewUnsealed(newHotSlab(sealed))}
}

// sealedHotSlabs reads how many slabs IndexCF holds from its last key.
func sealedHotSlabs(store *rocksdb.Store) (uint32, error) {
	last, found, err := store.LastKey(IndexCF)
	if err != nil {
		return 0, fmt.Errorf("events: read last key of %s: %w", IndexCF, err)
	}
	if !found {
		return 0, nil
	}
	if len(last) != hotIndexKeyLen {
		return 0, fmt.Errorf("events: unexpected %s key length %d (want %d)", IndexCF, len(last), hotIndexKeyLen)
	}
	return uint32(binary.BigEndian.Uint16(last)) + 1, nil
}

// seal writes one full slab into IndexCF.
func (x *hotIndex) seal(s *hotSlab) error {
	err := x.store.LoadSorted(IndexCF, func(yield func(rocksdb.Entry, error) bool) {
		key := hotIndexKey(s.slab, TermKey{})
		for term, bitmap := range s.terms() {
			copy(key[2:], term[:])
			if !yield(rocksdb.Entry{Key: key, Value: bitmap}, nil) {
				return
			}
		}
	})
	if err != nil {
		return fmt.Errorf("events: seal index slab %d: %w", s.slab, err)
	}
	return nil
}

// ledgerTerms are consecutive events' terms, event i's at
// terms[ends[i-1]:ends[i]], with their keys at the same positions.
type ledgerTerms struct {
	terms Terms
	keys  []TermKey
	ends  []uint32
	// keying runs keyAsync's keying.
	keying sync.WaitGroup
}

// reset empties t once the last keyAsync is done.
func (t *ledgerTerms) reset() {
	t.keying.Wait()
	t.terms.Reset()
	t.keys, t.ends = t.keys[:0], t.ends[:0]
}

// appendEvent appends the next event's terms.
func (t *ledgerTerms) appendEvent(eventBytes []byte) error {
	if err := t.terms.AppendEvent(eventBytes); err != nil {
		return err
	}
	t.ends = append(t.ends, uint32(t.terms.Len())) //nolint:gosec // a ledger's postings fit in uint32
	return nil
}

// appendKeyed appends the next event's keys without keeping its terms.
func (t *ledgerTerms) appendKeyed(eventBytes []byte, secret [stores.SecretLen]byte) error {
	t.terms.Reset()
	if err := t.terms.AppendEvent(eventBytes); err != nil {
		return err
	}
	for i := range t.terms.Len() {
		t.keys = append(t.keys, t.terms.Key(i, secret))
	}
	t.ends = append(t.ends, uint32(len(t.keys))) //nolint:gosec // two slabs' postings fit in uint32
	return nil
}

// keyWorkers goroutines key a ledger's terms, each a contiguous range.
const keyWorkers = 4

func (t *ledgerTerms) key(secret [stores.SecretLen]byte) {
	n := t.terms.Len()
	t.keys = slices.Grow(t.keys[:0], n)[:n]
	step := max(1, (n+keyWorkers-1)/keyWorkers)
	var wg sync.WaitGroup
	for lo := 0; lo < n; lo += step {
		wg.Go(func() {
			for i := lo; i < min(lo+step, n); i++ {
				t.keys[i] = t.terms.Key(i, secret)
			}
		})
	}
	wg.Wait()
}

// keyAsync keys the terms on another goroutine; t.keying.Wait waits for it.
func (t *ledgerTerms) keyAsync(secret [stores.SecretLen]byte) {
	t.keying.Go(func() { t.key(secret) })
}

// add indexes committed events, the first of which has id startID, from
// their terms' keys. Only the ingest goroutine calls it. It fails once a
// seal has failed; the unsealed slabs stay readable from memory, and the
// next open indexes them again.
func (x *hotIndex) add(startID uint32, t *ledgerTerms) error {
	if err := x.unsealed.Failed(); err != nil {
		return err
	}
	live := x.unsealed.Load().Live
	var start uint32
	for i, end := range t.ends {
		id := startID + uint32(i)           // bounded by the store's overflow guard
		if id>>indexSlabShift < live.slab { // sealed already: a replayed event
			start = end
			continue
		}
		if id>>indexSlabShift != live.slab {
			next := func() *hotSlab { return newHotSlab(live.slab + 1) }
			var err error
			if live, err = x.unsealed.Rotate(next, x.seal); err != nil {
				return err
			}
		}
		for _, k := range t.keys[start:end] {
			live.add(k, id)
		}
		start = end
	}
	return nil
}

// lookup returns each term's event ids in the slabs the window touches, and
// the id range those slabs span: from IndexCF for the sealed slabs, then from
// memory for the slabs v holds, which are the newest.
func (x *hotIndex) lookup(ctx context.Context, terms []Term, window IDRange) ([]*roaring.Bitmap, IDRange, error) {
	out := make([]*roaring.Bitmap, len(terms))
	for i := range out {
		out[i] = roaring.New()
	}
	if window.isEmpty() {
		return out, window, nil
	}
	first, last := window.Start>>indexSlabShift, (window.End-1)>>indexSlabShift
	covered := IDRange{Start: first << indexSlabShift, End: math.MaxUint32}
	if last+1 < maxIndexSlabs {
		covered.End = (last + 1) << indexSlabShift
	}

	keys := keysUnder(x.secret, terms)
	v := x.unsealed.Load()
	inMemory := []*hotSlab{v.Live}
	if v.Prev != nil {
		inMemory = []*hotSlab{v.Prev, v.Live}
	}
	if err := x.orSealed(ctx, keys, first, min(last+1, inMemory[0].slab), out); err != nil {
		return nil, IDRange{}, err
	}
	if err := ctx.Err(); err != nil {
		return nil, IDRange{}, err
	}
	for _, slab := range inMemory {
		if slab.slab < first || slab.slab > last {
			continue
		}
		for i, k := range keys {
			if bm := slab.bitmap(k); bm != nil {
				out[i].Or(bm)
			}
		}
	}
	return out, covered, nil
}

// orSealed ORs each key's event ids in the sealed slabs [from, to) into out at
// the key's position, reading IndexCF matchBatchSize keys at a time as
// FetchEvents does. Keys are slab first, so taking the slabs in order with the
// terms sorted by key reads them in ascending order.
func (x *hotIndex) orSealed(ctx context.Context, keys []TermKey, from, to uint32, out []*roaring.Bitmap) error {
	if from >= to {
		return nil
	}
	byKey := make([]int, len(keys))
	for i := range byKey {
		byKey[i] = i
	}
	slices.SortFunc(byKey, func(a, b int) int { return bytes.Compare(keys[a][:], keys[b][:]) })

	step := max(1, matchBatchSize)
	batch := make([][]byte, 0, min(step, int(to-from)*len(keys)))
	batchTerms := make([]int, 0, cap(batch))
	read := func() error {
		values, err := x.store.BatchMultiGet(ctx, IndexCF, batch)
		if err != nil {
			return err
		}
		for j, val := range values {
			if val == nil {
				continue
			}
			bm := roaring.New()
			if _, err := bm.FromUnsafeBytes(val); err != nil {
				return fmt.Errorf("decode %s slab %d: %w", IndexCF, binary.BigEndian.Uint16(batch[j]), err)
			}
			out[batchTerms[j]].Or(bm)
		}
		batch, batchTerms = batch[:0], batchTerms[:0]
		return nil
	}
	for slab := from; slab < to; slab++ {
		for _, i := range byKey {
			batch = append(batch, hotIndexKey(slab, keys[i]))
			batchTerms = append(batchTerms, i)
			if len(batch) == step {
				if err := read(); err != nil {
					return err
				}
			}
		}
	}
	if len(batch) > 0 {
		return read()
	}
	return nil
}
