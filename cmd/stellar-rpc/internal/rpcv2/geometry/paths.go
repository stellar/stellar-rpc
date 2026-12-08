package geometry

import (
	"path/filepath"

	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/chunk"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/event"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/ledger"
	"github.com/stellar/stellar-rpc/cmd/stellar-rpc/internal/rpcv2/stores/txhash"
)

// Layout is the SINGLE source of truth for storage paths: a fixed key<->path
// bijection holding one root PER artifact tree, so a Layout plus a key finds any
// file without listing a directory. NewLayout defaults all roots under one data dir:
//
//	{root}/
//	├── catalog/rocksdb/
//	├── hot/{chunk:08d}/                     (a hot DB's data files, MANIFEST and other files)
//	├── hot-wal/{chunk:08d}/                 (a hot DB's WAL)
//	├── scratch/
//	│   ├── {chunk:08d}-index.runs/          (while a chunk's events index is built)
//	│   └── {chunk:08d}-txhash.runs/         (while a chunk's .bin is built)
//	├── ledgers/{bucket:05d}/{chunk:08d}.pack
//	├── events/
//	│   ├── data/{bucket:05d}/{chunk:08d}-events.pack
//	│   └── index/{bucket:05d}/{chunk:08d}-index.pack (+ -index.hash)
//	└── txhash/
//	    ├── raw/{bucket:05d}/{chunk:08d}.bin
//	    └── index/{idx:08d}/{lo:08d}-{hi:08d}.idx
//
// Each root is independently settable (NewLayoutFromRoots) for the [storage]
// path overrides. Bucket ids never appear in meta-store keys.
type Layout struct {
	roots  Roots
	txhash TxHashIndexLayout
}

// Roots are the per-tree roots of a Layout. Catalog is the meta-store RocksDB
// dir, a leaf rather than a tree root.
type Roots struct {
	Catalog     string
	Hot         string
	HotWAL      string
	Scratch     string
	Ledgers     string
	Events      string
	EventsIndex string
	TxHashRaw   string
	TxHashIndex string
}

// All is every root: the trees a second daemon could point at independently.
func (r Roots) All() []string {
	return []string{r.Catalog, r.Hot, r.HotWAL, r.Scratch, r.Ledgers, r.Events, r.EventsIndex, r.TxHashRaw, r.TxHashIndex}
}

// NewLayout is the no-override deployment: NewLayoutFromRoots of the per-tree
// roots a Config resolves with nothing overridden.
func NewLayout(root string) Layout {
	return NewLayoutFromRoots(Roots{
		Catalog:     filepath.Join(root, "catalog", "rocksdb"),
		Hot:         filepath.Join(root, "hot"),
		HotWAL:      filepath.Join(root, "hot-wal"),
		Scratch:     filepath.Join(root, "scratch"),
		Ledgers:     filepath.Join(root, "ledgers"),
		Events:      filepath.Join(root, "events", "data"),
		EventsIndex: filepath.Join(root, "events", "index"),
		TxHashRaw:   filepath.Join(root, "txhash", "raw"),
		TxHashIndex: filepath.Join(root, "txhash", "index"),
	})
}

// NewLayoutFromRoots binds a Layout to explicit per-tree roots — the resolved,
// independently-overridable storage paths the daemon prepares and opens. Taking
// Roots (rather than the config Paths struct) keeps geometry free of any
// config dependency; config.Paths embeds Roots, so prepared roots and data
// location can never disagree.
func NewLayoutFromRoots(roots Roots) Layout {
	return Layout{roots: roots, txhash: TxHashIndexLayout{cpi: ChunksPerTxhashIndex}}
}

// Roots are the layout's per-tree roots.
func (l Layout) Roots() Roots { return l.roots }

// WithTxHashIndex returns the layout with another tx-hash index width, which
// decides which window a chunk's index belongs to.
func (l Layout) WithTxHashIndex(t TxHashIndexLayout) Layout {
	l.txhash = t
	return l
}

// TxHashIndex is the tx-hash index arithmetic the layout was built with.
func (l Layout) TxHashIndex() TxHashIndexLayout { return l.txhash }

// CatalogPath is the meta-store RocksDB directory.
func (l Layout) CatalogPath() string { return l.roots.Catalog }

// HotRoot is the root of the hot DBs' directories.
func (l Layout) HotRoot() string { return l.roots.Hot }

// HotWALRoot is the root of the hot DBs' WALs, which every commit waits on.
func (l Layout) HotWALRoot() string { return l.roots.HotWAL }

// HotDirs are a hot DB's two directories: DB is its RocksDB directory (the data
// files, the MANIFEST and the other files), and WAL is where its WAL goes.
type HotDirs struct {
	DB  string
	WAL string
}

// All is both directories.
func (d HotDirs) All() []string { return []string{d.DB, d.WAL} }

// HotChunkDirs are a chunk's hot DB directories.
func (l Layout) HotChunkDirs(c chunk.ID) HotDirs {
	return HotDirs{DB: filepath.Join(l.roots.Hot, c.String()), WAL: filepath.Join(l.roots.HotWAL, c.String())}
}

// ScratchRoot is where builds keep what they remove before their key flips.
func (l Layout) ScratchRoot() string { return l.roots.Scratch }

// LedgerPackPath is a chunk's ledger pack. Layout composes the bucket dir; the
// leaf is owned by ledger.PackName (shared with the cold writer and reader).
// EventsPaths/TxHashBinPath follow the same split.
func (l Layout) LedgerPackPath(c chunk.ID) string {
	return LedgerPackPath(l.roots.Ledgers, c)
}

// LedgerPackPath composes a chunk's ledger pack path under an explicit ledgers
// root, for callers that hold only that one tree (a full Layout would carry
// six unused roots). Layout.LedgerPackPath delegates here so the formula has
// one home.
func LedgerPackPath(ledgersRoot string, c chunk.ID) string {
	return filepath.Join(ledgersRoot, c.BucketID(), ledger.PackName(c))
}

// EventsBucketDir is a chunk's events DATA directory — the bucket dir the
// events pack lives under. Its index files live under EventsIndexBucketDir,
// a separate root: the pack is streamed sequentially and is by far the
// largest artifact, while the index is probed randomly, so an operator can
// put the index on fast storage without moving terabytes of pack with it.
func (l Layout) EventsBucketDir(c chunk.ID) string {
	return filepath.Join(l.roots.Events, c.BucketID())
}

// EventsIndexBucketDir is a chunk's events INDEX directory — the bucket dir
// index.pack and index.hash live under.
func (l Layout) EventsIndexBucketDir(c chunk.ID) string {
	return filepath.Join(l.roots.EventsIndex, c.BucketID())
}

// EventsColdDirs are the directories a chunk's events artifacts live in and
// the one its index build spills under. Readers take the struct, so no
// caller composes it by hand and none can pick up one root while missing
// another.
func (l Layout) EventsColdDirs(c chunk.ID) event.ColdDirs {
	return event.ColdDirs{Data: l.EventsBucketDir(c), Index: l.EventsIndexBucketDir(c), Scratch: l.roots.Scratch}
}

// EventsPaths are a chunk's three events cold-segment files, which span the
// two events roots. Leaves owned by event.*. ArtifactPaths returns this for
// KindEvents, so the sweep and the freeze barrier cover both roots without
// knowing there are two.
func (l Layout) EventsPaths(c chunk.ID) []string {
	d := l.EventsColdDirs(c)
	return []string{
		filepath.Join(d.Data, event.EventsPackName(c)),
		filepath.Join(d.Index, event.IndexPackName(c)),
		filepath.Join(d.Index, event.IndexHashName(c)),
	}
}

// ChunkPaths are a (chunk, kind) key's files and scratch dirs, so the sweep and the freeze barrier cover the same ones.
func (l Layout) ChunkPaths(c chunk.ID, kind Kind) ([]string, []string) {
	return l.ArtifactPaths(c, kind), l.scratchPaths(c, kind)
}

// TxHashRunsDir is where a build of chunk c's .bin spills its sorted runs.
func (l Layout) TxHashRunsDir(c chunk.ID) string {
	return filepath.Join(l.roots.Scratch, txhash.RunsDirName(c))
}

// TxHashBinPath is a chunk's raw txhash run. Leaf owned by txhash.ColdBinName.
func (l Layout) TxHashBinPath(c chunk.ID) string {
	return filepath.Join(l.roots.TxHashRaw, c.BucketID(), txhash.ColdBinName(c))
}

// LedgersRoot is the root a cold ledger ingester composes LedgerPackPath under.
func (l Layout) LedgersRoot() string { return l.roots.Ledgers }

// EventsIndexRoot is the root the events index files live under.
func (l Layout) EventsIndexRoot() string { return l.roots.EventsIndex }

// EventsRoot is the root the events packs live under; EventsPaths also
// composes under EventsIndexRoot.
func (l Layout) EventsRoot() string { return l.roots.Events }

// TxHashRawRoot is its own root because the cold pipeline (ingest.WriteColdChunk)
// takes an explicit per-kind root (ingest.ColdDirs) rather than a single
// coldDir/<dataType> layout.
func (l Layout) TxHashRawRoot() string { return l.roots.TxHashRaw }

// TxHashIndexRoot is the root the tx-hash indexes live under.
func (l Layout) TxHashIndexRoot() string { return l.roots.TxHashIndex }

// TxHashIndexDir is a coverage's directory: its window's, under the txhash
// index root, whether the window is complete or still being rebuilt.
func (l Layout) TxHashIndexDir(cov TxHashIndexCoverage) string {
	return filepath.Join(l.roots.TxHashIndex, cov.Index.String())
}

// TxHashIndexFilePath derives the .idx name from a coverage: lo-hi names the range it
// covers.
func (l Layout) TxHashIndexFilePath(cov TxHashIndexCoverage) string {
	name := cov.Lo.String() + "-" + cov.Hi.String() + ".idx"
	return filepath.Join(l.TxHashIndexDir(cov), name)
}

// ArtifactPaths is the single (chunk, kind)->files map, so the sweep and the
// freeze writer agree on what a kind owns on disk.
func (l Layout) ArtifactPaths(c chunk.ID, kind Kind) []string {
	switch kind {
	case KindLedgers:
		return []string{l.LedgerPackPath(c)}
	case KindEvents:
		return l.EventsPaths(c)
	case KindTxHash:
		return []string{l.TxHashBinPath(c)}
	default:
		return nil
	}
}

// scratchPaths are the directories a build of (chunk, kind) uses and removes
// before the kind is frozen. A crashed build leaves them, and they are not
// in ArtifactPaths, so the sweep removes them with the key.
func (l Layout) scratchPaths(c chunk.ID, kind Kind) []string {
	if kind == KindTxHash {
		return []string{l.TxHashRunsDir(c)}
	}
	if kind != KindEvents {
		return nil
	}
	return []string{filepath.Join(l.roots.Scratch, event.IndexRunsDirName(c))}
}
