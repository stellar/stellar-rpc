// Package ingest drives full-history ingestion: it pulls raw ledgers
// (wire-format xdr.LedgerCloseMeta bytes) from an injected ledger stream
// and writes the three data types — ledgers, txhashes, contract events —
// into the full-history stores, one chunk at a time, via the zero-copy
// view extractors in the go-stellar-sdk ingest package and the RPC-side
// event.PayloadsFromLedgerEvents emitter.
//
// Both tiers extract each ledger with a SINGLE ExtractLedgerTxParts walk
// (the hot DB's IngestLedger, the cold coldChunk.ingest) — txhash reads
// each element's Hash and events shapes its EventsFromTxParts product —
// but they differ in everything else:
//
//   - Hot (HotService): one ledger at a time into the long-lived,
//     caller-owned per-chunk hot DB, driven by the daemon's live
//     ingestion loop. The DB is INJECTED and never opened or closed
//     here. Each ledger is written as ONE atomic synced WriteBatch
//     across all column families (decision (a) — no per-type fan-out),
//     so a ledger is fully present or absent before the next is pulled.
//   - Cold (WriteColdChunk): one chunk into per-chunk cold artifacts
//     (ledger .pack, txhash .bin, events pack+index). It is
//     SOURCE-BLIND — the caller resolves the chunk's ledger source and
//     passes the raw ledger iterator, so the materializer never learns
//     whether the bytes came from a local .pack or the bulk backend.
//     Each enabled data type gets its own per-chunk cold writer, opened
//     by openColdChunk; finalize publishes the artifacts and close drops
//     partials on the failure path (coldChunk orchestrates).
//
// Artifact model (cold) — the contract every layer here relies on:
//
//   - Cold artifacts are NOT authoritative on their own. The
//     orchestrator's completion record — written only after every
//     enabled ingester's Finalize returned and its data is durable
//     (writers fsync before reporting success) — is the single source
//     of truth for whether a chunk exists.
//   - Nothing may consume cold artifacts by scanning directories. A
//     consumer (the serving tier, the deferred index build) takes
//     explicit paths composed from the completion record.
//   - A chunk attempt owns its chunk's paths exclusively and
//     overwrites freely. Disk under the cold roots is scratch until the
//     completion record says otherwise: stale or partial files from a
//     failed or crashed attempt are inert, and the retry's overwrite
//     is the cleanup. No writer needs tmp+rename atomicity, no
//     constructor needs to pre-clean, and no failure path needs to
//     roll committed siblings back.
//
// Failure semantics (cold) follow from the model: a chunk either fully
// finalizes — and only then may the orchestrator record completion — or
// the attempt is abandoned and re-run from scratch; there is no
// mid-chunk resume. Once any ingest fails, the chunk is released via
// close (finalize must not run; see the coldChunk contract). Once any
// finalize fails, coldChunk stops at the first error; whatever the
// earlier writers already wrote stays on disk as inert scratch.
//
// Data types are processed in canonical ledgers→txhash→events order;
// openColdChunk is the order's single definition site. The on-disk
// formats and per-chunk filenames are owned by the store packages
// (ledger.PackName, txhash.ColdBinName + its .bin codec, the event store's
// cold-format helpers), and every directory they go in arrives already
// composed in ingest.ColdDirs — geometry.Layout is the one place the path
// formula lives, and this package never re-derives it.
//
// Inputs are borrowed: every ingest receives a view over the source
// stream's buffer, valid only until the next ledger is pulled, and
// each writer copies what it retains (see coldChunk.ingest). The raw
// ledger iterator's contract includes yielding an error on ctx
// cancellation — the drain loop relies on it for cancellation rather
// than polling ctx itself. Metrics flow through MetricSink (Prometheus in prod,
// recorders in tests); the cold tier's invariant is exactly one
// ColdChunkTotal and one ColdIngest per enabled writer for a successful chunk
// attempt, and none of them for a failed one.
package ingest
