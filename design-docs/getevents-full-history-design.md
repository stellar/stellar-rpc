# RPC getEvents Full-History Design

## Summary

The Stellar network has emitted over 30 billion events across more than 60 million ledgers and continues to grow. The existing `getEvents` RPC was designed for a limited retention window and does not scale to full-history queries. This document proposes a purpose-built backend that stores and indexes the complete event history and serves filtered queries with low, predictable latency.

---

# Part 1: Problem and Scope

## 1. Objective

Design a storage and indexing layer that lets RPC nodes serve filtered event queries across the full Stellar history.

Target characteristics:

* **p99 latency ≤ 500ms**  
* Filtering by **contract ID and up to four topic fields**  
* Boolean filter combinations  
* Compatible with the proposed [getEvents v2 API](https://github.com/orgs/stellar/discussions/1872) (bidirectional ordering, stateless cursors)

Populating a new RPC node with full history (e.g., via snapshot distribution) is not covered here. The backfill write path for building cold segments from historical data is covered in Section 13.

## 2. Event Structure

Each stored event corresponds to a [ContractEvent XDR](https://github.com/stellar/go-stellar-sdk/blob/main/xdr/Stellar-ledger.x#L371-L390) emitted:

| Field | Indexed | Notes |
| :---- | :---- | :---- |
| contractId | Yes | Which contract emitted it ([StrKey](https://stellar.github.io/js-stellar-sdk/StrKey.html) "C..." address) |
| topic0–3 | Yes | 1–4 typed labels categorizing the event (ScVal encoded). Additional topics beyond 4 are stored but not indexed. |
| type | No | `contract`, `system`, or `diagnostic` |
| value | No | The event payload (e.g., amount transferred) |

* The indexed fields (`contractId`, `topic0`–`topic3`) are the ones callers search on.  
* There are three event types (`contract`, `system`, and `diagnostic`), but diagnostic events are debug-only and not stored, and system events make up 0.000025% of the total. So for practical purposes, almost every event is a contract event.  
* Topics are encoded as ScVal, a binary format used across the Stellar contracts. The topics are indexed as opaque byte sequences without decoding.

During ingestion, the system attaches metadata from the surrounding ledger context:

| Field | Notes |
| :---- | :---- |
| txHash | Transaction hash |
| innerTxHash | Inner transaction hash, for a fee-bump transaction only |
| transactionIndex | Position of the transaction within the ledger |
| operationIndex | Position of the operation within the transaction |
| ledger | Ledger sequence number |
| ledgerClosedAt | Ledger close timestamp |
| eventIndex | Index of the event within the operation |

These metadata fields are stored with each event rather than derived during query execution.

> **Note:** The `eventIndex`, together with `ledger`, `transactionIndex`, and `operationIndex`, is used to construct the TOID-based event ID returned by the getEvents API. This is distinct from the internal sequential event ID described in Section 6, which is used only for bitmap indexing within a segment. Currently the API cursor and event ID are derived the same way, but this may change going forward. Regardless, these four metadata fields are sufficient to uniquely identify an event.

## 3. Query Model

A query specifies:

* a **start ledger** and optionally an **end ledger**   
* **Filters** on contract ID and up to 4 topic fields  
* A result **limit** (up to 1,000 events)  
* An **ordering** direction (ascending or descending by event ID)

If no end ledger is provided, the system internally caps the search range at 10,000 ledgers.

Only the first four topics are indexed to keep the index size bounded.

Filters can be combined using AND, OR, and combinations of both. The exact query syntax is defined in the [getEvents v2 API proposal](https://github.com/orgs/stellar/discussions/1872). Internally, each indexed value maps to a set of matching event IDs and query evaluation is boolean operations over these sets.

---

# Part 2: Architecture

The architecture relies on the following assumptions:

* **Range-bounded queries.** Every query specifies a ledger range, capped at 10,000 ledgers.
* **Append-only data.** Events are never updated or deleted once written.
* **Single writer per segment.** During live ingestion, a single writer handles the hot segment; readers operate concurrently. During backfill, multiple workers can build separate cold segments in parallel.

The system manages two types of data:

* **Events:** the raw event payloads (contract ID, topics, value) along with metadata for each event (ledger number, tx hash, timestamps).  
* **Index:** a reverse mapping from query terms to matching events. Five fields are indexed: `contractId`, `topic0`, `topic1`, `topic2`, and `topic3`. For each unique (field, value) pair seen in the data, the index stores a [roaring bitmap](https://roaringbitmap.org/) of the event IDs that contain it. This allows answering "which events match this filter?" without scanning every event. 

### Architecture Overview

![][image1]

## 4. Segments

The core organizational unit is the **segment**, which encompasses all events generated across a configurable range of 10,000 consecutive ledgers. Segments are stored in individual directories, named sequentially by segment number. See Part 4 for segment sizing estimates.

Since the query range is also capped at 10,000 ledgers, any single query touches at most 2 segments. Partitioning the event data into segments keeps each index manageable.

## 5. Hot and Cold Segments

Events are organized into two types of segments based on their mutability:

* **Hot Segment:** This is the single, currently mutable segment that receives all new events. Its index is built in memory one slab (65,536 event IDs) at a time; a full slab is sealed into the hot DB's index column family, and only the slab being filled (and one being sealed) stays in memory.
* **Cold Segments:** These segments are immutable, with both the events and their corresponding index stored on disk.

When the hot segment reaches capacity, it is frozen into a cold segment (see Section 10 for details).

---

# Part 3: Implementation Reference

## 6. Event Addressing

Every event in a segment is assigned a sequential ID from 0 to total_events - 1. These are internal IDs used for indexing within a segment. 

A ledger offset array tracks the running total of events through each ledger:

```
offsets[0] = 1,042       (ledger 0: 1,042 events, IDs 0–1,041)
offsets[1] = 2,029       (ledger 1: 987 events, IDs 1,042–2,028)
offsets[2] = 4,529       (ledger 2: 2,500 events, IDs 2,029–4,528)
...
```

This array is directly indexable by ledger number in O(1).

Sequential IDs keep event IDs within the 32-bit range required for standard roaring bitmaps and produce densely packed containers. Alternative schemes like TOID (64-bit) or ledger-prefixed IDs produce sparse ID spaces that inflate bitmap sizes. The tradeoff is that sequential IDs require the ledger offset array to translate between ledger numbers and event ID ranges.

## 7. Bitmap Index

For each unique value seen in an indexed field, the system stores a roaring bitmap of matching event IDs. Each such (field, value) pair is called a term:

```
(contractId, 0x3a1f...)  → {0, 4, 17, 203, 8741200, ...}
(topic0, 0x7b2c...)      → {0, 1, 5, 12, 13, 14, 98, 102, ...}
```

Each term is its field byte, which encodes the field type (contractId, topic0–3), followed by the value bytes, so the same value in two fields is two terms. A chunk files a term under a 16-byte key: the whole term hashed with SipHash-2-4-128 under the chunk's secret (`stores.BlindKey`). The key is used directly as the lookup key in the in-memory index and is fed into the MPHF without re-hashing. Because the key covers the whole term and the secret stays on the node, nobody without the secret can make two terms share a key, so an attacker cannot add their events to another term's bitmap.

Roaring bitmaps are used because term density varies widely across the data. Most terms match very few events while common terms like "transfer" can match millions. Roaring bitmaps handle this efficiently across the full range: array containers for sparse terms (where a full bitmap would be mostly empty) and compressed bitmap containers for dense terms (where a sorted array would be too large).

## 8. Hot Segment

### 8.1 Hot Event Storage

Events are stored as raw bytes (XDR payload + metadata), with direct access by event ID. The hot segment also maintains a ledger offset array (cumulative event counts per ledger).

A ledger's commit does not carry its events. The ledger itself is stored in the same hot database, and its events can be derived from it again, so the commit holds only the ledger's event count.

- **In memory.** After the commit, the ledger's events join the **data window**: one row per ledger with events, holding its events in events.pack's wire format.
- **Sealing.** When the next ledger would take the window past 64 MiB, or is 256 ledgers past the window's first, the window is written as one sorted file of event ID → event and loaded into the events data column family. This runs in the background while the next window fills. Event IDs ascend, so the files never overlap and the column family never compacts. The files are zstd-compressed in 32 KiB blocks.
- **Bound.** The writer waits for the previous seal before starting another, so at most two windows are in memory.
- **Reads.** An event below the first ID in memory is read from the column family, the rest from the windows, without a lock.

There are no per-ledger index deltas either: the index column family holds one (slab, term) → bitmap entry per sealed slab (Section 8.2).

### 8.2 Hot Index Storage

Event IDs are cut into **slabs** of 65,536. The index handles one slab at a time.

- **Filling.** The slab receiving events lives in memory as a list of **postings** (one term on one event), appended in arrival order. Adding an event's terms is one append each, with no I/O.
- **Sealing.** When a slab is full, its postings are grouped by term, each term's event IDs are serialized as one bitmap, and the slab is written as one sorted file of (slab ‖ term) → bitmap and loaded into the index column family. This runs in the background while the next slab fills.
- **Bound.** The writer waits for the previous seal before starting another, so at most two slabs are in memory.
- **Lookups.** A sealed slab is read from the column family. A slab still in memory is read without a lock: postings that share the leading 16 bits of their key form a chain, and a lookup walks one chain.
- **Keys.** Each term is filed under its key under the chunk secret, the key the cold index uses (Section 9.2).

### 8.3 Hot Write Path

```
For each incoming ledger:

1. Assign event IDs: start_id = next_event_id; next_event_id += len(events).

2. Marshal the ledger's events (XDR bytes + event metadata) into one row and derive their terms.

3. Atomically commit the ledger and its event count. The events and the index are derived state, rebuilt from the ledgers on open (Section 8.4).

4. After the commit, add the row to the data window; when the window is full, wait for the previous seal to finish and seal it into the events data column family in the background.

5. Append each event's terms to the live slab; when an event starts a new slab, wait for the previous seal to finish and seal the full slab into the index column family in the background. A seal that fails keeps its slab readable from memory and fails the next ledger's apply, which ends the ingestion run; the next open seals the slab again.
```

### 8.4 Restart

The events data column family's last key says how many events are sealed, and the ledger offsets say which ledger the next one belongs to. Opening the hot database replays the ledgers from that one on: each is decompressed and walked once, eight at a time, and its events are applied in order exactly as after a commit. The same pass rebuilds the tx-hash rows that were not sealed. At most two data windows are replayed, so at most 512 ledgers.

Each replayed ledger must yield the event count its commit recorded, or the open fails.

The index covers the events after its last sealed slab the same way. Those already in sealed data files are indexed again from the files, the rest as their ledgers are replayed.

## 9. Cold Segment

### 9.1 Cold Event Storage

Events are grouped into records of up to 128 events, compressed with zstd, and stored in `events.pack`. A record also closes before an event that would take it past 128 KiB uncompressed, bounding what a few large events add to reads of their neighbors. The ledger offset array is maintained during the ingestion workflow and passed to the packfile as app data. It is loaded asynchronously on segment open, allowing parallel I/O with other segment files opened during the same request. See the [packfile library](./packfile-library.md) design for details.

**On-disk Layout**

Cold events files follow the chunk-level bucketing convention defined
authoritatively in the backfill workflow design doc
(`full-history/design-docs/03-backfill-workflow.md`, §"Directory
Structure"). Chunks are grouped into buckets of 1,000 (hardcoded), and
each artifact is named by the chunk ID as a filename prefix inside its
bucket directory.

The pack and the index are **separate storage roots**. They are read
completely differently — the pack is streamed sequentially and holds
almost all of the bytes, while `index.pack` is probed at random — so a
deployment can put the index on storage with the IOPS to serve those
probes without moving the pack's terabytes with it. The runs an index
build spills (`{chunk}-index.runs/`) are written under the scratch root
and merged once at finalize. The two roots
default to siblings:

```
events/
├── data/
│   ├── 00000/
│   │   ├── 00000000-events.pack
│   │   ├── 00000001-events.pack
│   │   ...
│   ├── 00001/
│   │   ├── 00001000-events.pack
│   │   ...
└── index/
    ├── 00000/
    │   ├── 00000000-index.hash
    │   ├── 00000000-index.pack
    │   ├── 00000001-index.hash
    │   ├── 00000001-index.pack
    │   ...
    ├── 00001/
    │   ...
```

- Bucket ID: `chunk_id / 1000`, formatted `%05d`.
- Chunk ID: formatted `%08d`.
- Bucket path composition is the orchestrator's job (freeze service /
  backfill worker); the events package takes a `ColdDirs` — the pair of
  bucket directories, one per root — and composes per-chunk filenames via
  the helpers in `cold_format.go` (`EventsPackName`, `IndexPackName`,
  `IndexHashName`). Taking the pair rather than one directory is what
  stops a caller picking up one root and missing the other.

### 9.2 Cold Index Storage

Bitmaps are serialized to disk in a single index file (`index.pack`) covering all indexed fields. To look up a bitmap by term key, we need a way to map a term key to its position in `index.pack`. This is done using a [Minimal Perfect Hash Function](https://en.wikipedia.org/wiki/Perfect_hash_function#Minimal_perfect_hash_function) (MPHF), stored in `index.hash`, implemented using [streamhash](https://github.com/tamirms/streamhash).

An MPHF maps each known key to a unique slot in \[0, N) with O(1) lookup and no collisions, making it a compact and efficient key-to-position mapping. The MPHF file is small enough to load in a single I/O read at the start of a request and is loaded asynchronously.

| File | Description |
| :---- | :---- |
| `index.hash` | MPHF mapping term keys to slot positions in `index.pack` |
| `index.pack` | Serialized roaring bitmaps in slot order, each prefixed with a 4-byte fingerprint, except that a large term is stored one slab at a time |

Since an MPHF maps any input to a valid slot, even keys not in the build set, a query for a non-existent term would still resolve to a slot and retrieve whatever bitmap is stored there. Each term in `index.pack` therefore carries a 4-byte fingerprint to detect and reject these false positives. 

A 4-byte fingerprint can still collide, so query results are post-filtered after event fetch to verify all terms match (see Section 11.2, step 5).

**Records.** `index.pack` closes a record before an entry would take it past two of the largest slab entries, 16,480 bytes, so a dense split term's slabs pair up; there is no entry limit. A record adds 3.3 to 3.5 bytes of index (measured), so Open's first read, max(64 KiB, 4 × file size / 16,480 bytes) rounded up to 4 KiB, covers the tail in one read when records are mostly full, as in real chunks. Two dense slab entries never share a record, so a pack made mostly of them can take a second read.

**Split terms.** Popular terms are large: on pubnet chunk 6410 the fifteen most popular are 250 KiB to 1.08 MiB each, so reading them whole costs about 9 MB of index for a page that needs one to four slabs of them. A term whose serialized bitmap is over 64 KiB is therefore stored as C entries, one per slab of the chunk, where a slab is 65,536 event IDs (one roaring container) and C is the number of slabs the chunk's IDs span. Slab entry x holds the term's IDs in slab x, with no fingerprint, and is zero-length where the term has none. Whether a term splits depends on its bitmap alone, so the freeze and the backfill write identical bytes. Splitting costs about 6 bytes per slab entry, 56 KB on pubnet chunk 6465.

The app data names the split terms, behind the build stamp, and has an exact length:

```
offset  size  field
0       1     stamp version (0x01)
1       2     term schema version
3       8     indexed-field bitmask
11      16    secret the terms are keyed with
27      4     slab count C
31      8×D   one row per split term, ascending by slot: slot u32 ‖ fingerprint[4]
```

At open, the secret must be the one `index.hash` stores. The entry count must equal the MPHF's key count plus D × (C − 1), and the rows must be strictly ascending, each slot below the key count, since the lookup binary-searches them.

**Term Lookup:**

1. Key the term with the chunk secret `index.hash` stores, and query the MPHF with the key to obtain the slot s. A reader refuses an `index.hash` that records another chunk.
2. Binary-search the rows for r, the number of split slots below s. The term's entry, or its slab-0 entry, is at position s + r × (C − 1).
3. If s is not split, read that entry. If its fingerprint matches streamhash's fingerprint of the key (`streamhash.Fingerprint`), deserialize the bitmap; otherwise the term is not present.
4. If s is split, compare the fingerprint with the row's; on a mismatch the term is not present and nothing is read. Otherwise read each slab x the query window reaches, at the position plus x. A zero-length slab entry is not decoded, and a non-empty one must hold only IDs of slab x, which catches a wrong slab.
5. One read pass serves every term. A split term's slabs are adjacent entries, so a window of them is one contiguous read, and they are OR-ed back together in slab order.

The resulting bitmap contains the event IDs matching the term, over the range the read covered (§11.4).

## 10. Freeze Process (Hot → Cold)

```
1. Start new hot segment immediately.

2. Copy the hot segment's events, which the hot store holds in events.pack's wire format, into cold events.pack with offset index and ledger offset array embedded. The sealed data windows are copied from the column family. The events after them are derived from their ledgers again, as a restart derives them.

3. Build the index from the hot index: each sealed slab is already in a spilled run's form, so it becomes a run as it is; the events after the last sealed slab are indexed again from their data; then the runs merge into index.hash and index.pack as in backfill (§13). The files are the bytes backfill writes for the segment.

4. Mark segment as frozen in DB; queries now served from cold files.

5. Discard in-memory index and hot files.
```

The old hot segment continues serving reads throughout. During freeze, two hot segments coexist briefly: the old segment being frozen (still serving reads) and the new segment accepting writes. A hot index holds at most two slabs in memory (about 11 MiB each) whatever its segment holds, so the overlap costs at most that twice.

## 11. Query Path

The system identifies which segments overlap the query's ledger range. `last_committed_ledger` is read to limit the query to fully committed ledgers. Segments are queried sequentially — earlier segment first for ascending order, later segment first for descending — and iteration stops as soon as the result limit is reached.

A query may span a cold segment and the hot segment (e.g., a range straddling a segment boundary). Each segment is queried independently using its own read path (cold or hot), and post-filtering is applied per-segment. Results are concatenated in ledger order across segments.

### 11.1 Query Routing Flowchart

```mermaid
flowchart TD
    A([Query]) --> B[Identify segments]
    B --> C{How many segments?}
    C -->|1 segment| F[Fetch segment]
    C -->|2 segments| D{Query order?}
    D -->|Ascending| E1[Earlier segment first]
    D -->|Descending| E2[Later segment first]
    E1 --> F
    E2 --> F
    F --> G[Iterate matching event IDs\nup to remaining limit]
    G --> H{Limit reached?}
    H -->|Yes| I[Post-filter]
    H -->|No| J{More segments?}
    J -->|Yes| F
    J -->|No| I
    I --> K([Return results])
```

### 11.2 Hot Segment Read Path

```
1. Look up each term's bitmap in the slabs the query window touches: the live slab (and a slab being sealed) from memory, sealed slabs from the index column family; the answer covers those slabs.

2. Combine bitmaps with AND/OR according to the query filters.

3. Iterate matching event IDs in order up to the remaining limit. Use the event ID range derived from the ledger offset array to skip IDs outside the requested ledger range.

4. Fetch raw events by ID from the hot segment storage.

5. Post-filter events to verify that all query terms match.
```

### 11.3 Cold Segment Read Path

The cold segment read path follows the same workflow as the hot segment (steps 2, 3, and 5 are identical). The two differences are:

```
1. Load bitmaps from the immutable index files instead of the hot index:
   * Key the term with the chunk secret, query the MPHF in index.hash to
     get a slot, and find the slot's position in index.pack from the app
     data's rows (§9.2).
   * Read the entry at that position, or for a split term the slab entries
     the query window reaches.
   * Check the 4-byte fingerprint, the entry's own or the split term's row.
     If it matches, deserialize the bitmap. Otherwise the term has no
     matches and can be skipped.
   Note: The 4-byte fingerprint check can produce false positives,
   so post-filtering (step 5) is still necessary.

4. Fetch raw events from the immutable packfile instead of the hot segment storage:
   * Find the record holding event_id, and the event's position within it,
     in the packfile's offset index.
   * Decompress the record from events.pack.
   * Extract the event at that position.
```

### 11.4 Windowed Lookup

`LookupTerms(ctx, terms, window)` returns one bitmap per term, the ID range the answer covers, and which terms are whole.

* `nil` means the term is absent from the chunk. A present term with nothing in the window is a non-nil empty bitmap, since a `nil` would read as absent and drop that filter's plan for the rest of the query.
* Every returned bitmap agrees with the index on every ID in the covered range, and the covered range always contains the window. A whole term's bitmap agrees on every ID. Elsewhere IDs may be present or absent, and callers must not depend on them, neither as matches nor as the answer to a `NextValue` or `PreviousValue` that leaves it.
* The cold reader reads a split term's slab entries whole and reports their span, up to the top of the ID space when they reach the chunk's last slab, past which the index holds no ID. Every split term shares the chunk's slabs, so one range serves the whole lookup. A cold lookup that reached no split term reports the whole ID space. The hot store reads only the slabs the window touches and reports their span, with no term whole; it never returns `nil` for a term, since it has not looked at the other slabs.

**Stages.** A query materializes its window in stages, each one `LookupTerms` walked as far as that lookup says it covered. Stage 1 is the leading 4 slabs in the walk's direction (the trailing 4 when descending), and every later stage the next 16, each run only if the consumer is still pulling when the previous one runs out and no earlier lookup already covered it, and each starting where the walk stopped, so no slab is read twice. So a first page reads 4 slab entries of a split term, the common page makes one lookup, and a query never holds more than 16 slabs of a split term at once: at most one container per slab, so 128 KiB per split term whatever the chunk's density, under 2 MiB for queryEvents' 15-term budget (getEvents v1 has no term budget). Bitmaps, and bounds proved from them, do not carry across a stage; the cursor and the emitted count do. A whole term's bounds are the exception: its bitmap is exact on every ID. When every plan that can still match has a whole term, each later stage runs from the first to the last ID in its 16 slabs where some plan's sparsest whole term has an event, and the walk ends when none has one left. So a wallet's query, a popular contract and the account's address, reads only the slabs near the account's events.

## 12. Startup Procedure

The embedded key-value store (e.g., RocksDB) holds the state needed for atomic commits and crash recovery:

* `last_committed_ledger`: last fully committed ledger sequence number
* `current_hot_segment`: the segment currently accepting writes
* `freezing_segment`: the segment currently being frozen, if any
* Cold segment registry: `segment_start` and `segment_end` for each completed cold segment

```
On startup:
1. Read state from DB (last_committed_ledger, current_hot_segment, freezing_segment).

2. If freezing_segment is set, discard any partially written cold files and restart the freeze process.

3. Ensure no hot segment data exists beyond last_committed_ledger.

4. Load ledger offset array.

5. Rebuild the events and the index (Section 8.4):
   a. Read the number of sealed events and sealed slabs from the last keys of the events data and index column families.
   b. Fail if either is more than the committed events fill, or if the sealed events end inside a ledger.
   c. Index the sealed events after the last sealed slab again from the events data column family.
   d. Replay the ledgers whose events were not sealed, sealing each data window and slab as it fills.

6. Resume accepting writes.
```

The DB is the source of truth for segment state. Marking a segment as frozen is done in a single atomic commit only after all cold files are fully written, so a crash before that commit leaves the segment in freezing state and the freeze restarts from scratch. A crash after the commit finds a complete cold segment and recovers immediately.

## 13. Backfill Process

When populating cold segments from historical ledger data, the system writes cold segments directly, skipping the hot segment phase entirely. Since there are no concurrent reads during backfill, there is no need for per-ledger DB commits or crash recovery files.

```
For each segment (10,000 ledgers):
1. For each ledger:
   a. Append events to events.pack (record compression is handled internally by the packfile library).
   b. Add the event's terms to the in-memory slab; when the next slab starts, write the slab's terms as one sorted run under `{chunk}-index.runs/` in the scratch root, in the background while the next slab fills.
   c. Update in-memory ledger offset array.

2. At segment completion (10,000 ledgers):
   a. Finalize events.pack (flush remaining data, embed offset index and ledger offset array).
   b. Merge the runs once, into a terms file beside them holding each term's index.pack entries; the merge counts the distinct terms. Build the MPHF over the file's terms in key order (index.hash), then write each term's entries at its slot into index.pack, a term over 64 KiB as one entry per slab; then remove the runs directory.
   c. Mark segment as available in DB.
```

Only the ledger offset array is retained for the whole segment (the packfile metadata needs it). The index build holds at most two slabs of postings in memory, the one filling and the one being written; everything else waits on disk in the runs until step 2 merges them. The merge keeps about 12 KB of read buffers per run: about 50 MB for a sac-9000 chunk's 4,120 runs, about 350 MB at 29,600.

If a backfill worker fails mid-segment, the incomplete segment is discarded and restarted. Segments are independent so backfill can be parallelized across multiple workers. The cold segments produced are identical in format to those produced by freeze.

---

# Part 4: Capacity, Performance & Scaling

All calculations are based on current network observations and assume a segment size of 10,000 ledgers.

**Network Parameters:**  
These values are derived from recent ledgers and reflect current network behavior as of March 2026.

| Parameter | Value | Notes |
| :---- | :---- | :---- |
| Ledger rate | ~1 ledger / 6 seconds (~14,400 ledgers/day) | |
| Events per ledger | ~1,000 | |
| Total events (full history) | ~30 billion | Includes diagnostic events |
| Contract and system events | ~22 billion | Stored and indexed; diagnostic events are excluded (see Section 2) |

**Segment Estimates**:  
(segment size = 10,000 ledgers)  
Earlier ledgers contain fewer events and are therefore smaller; the estimates below are based on current network behavior and are intended for capacity planning.

| Parameter | Value | Notes |
| :---- | :---- | :---- |
| Events per segment | ~10,000,000 | 10,000 ledgers × 1,000 events/ledger |
| Segment growth rate | ~1.44 segments/day | 14,400 ledgers/day ÷ 10,000 |
| Segments in full history | ~6,000 | As of March 2026 |

---

## 14. Storage Estimates

Storage estimates are derived from measurements across 50 recent segments.
These empirical measurements differ slightly from the earlier back-of-the-envelope estimate of ~10M events/segment: in practice the average is closer to ~8M events/segment because the observed events-per-ledger distribution is lower than the 1,000 events/ledger planning assumption.

| Storage | Size |
| ----- | ----- |
| Average cold segment (~8 million events) | ~430 MB |
| Hot segment | ~3 GB |
| **Total storage for 22B events** | **~1.3 TB** |

### 14.1 Average Per-Event Storage Footprint

| Storage | Size (bytes) |
| ----- | ----- |
| Event (uncompressed) | ~250 |
| Event (compressed) | ~50 |
| Index overhead | ~10 |
| **Total storage per event** | **~60** |

The average uncompressed event size (~250 bytes) includes the raw event XDR and associated metadata.

## 15. Memory Profile

This section covers memory usage of the hot segment's index. It does not account for memory used during query execution against cold segments (e.g., decompressing packfile records, loading MPHF and bitmaps from disk) which occurs concurrently with ingestion.

The hot index holds at most two slabs in memory: the one being filled and the one being sealed.

| Item | Size |
|---|---|
| Postings: 65,536 events × 7 terms × 24 bytes | 10.5 MiB |
| Chain heads: 65,536 × 4 bytes | 0.25 MiB |
| One slab | about 11 MiB |
| Hot index: 2 slabs | about 22 MiB |

It does not grow with the number of unique terms: a segment with 1.8M unique terms used to cost about 370 MB. Sealed slabs live in the index column family and are read through the RocksDB block cache, which also holds their index and filter blocks, so a segment's many sealed files cost bounded memory.

**Other in-memory structures:**

- **Ledger offset array**: 10,000 entries × 8 bytes = ~80 KB (negligible).
- **Data windows**: at most two, of up to 64 MiB each (Section 8.1), so up to 128 MiB.

## 16. Ingestion Performance

These measurements cover backfill throughput using packfile with write concurrency=8. Numbers exclude LCM fetch, decompression, and XDR decoding.

> **Note:** Higher write concurrency values may improve throughput further and will be evaluated during implementation.

### 16.1 Backfill

**Ingestion (per segment, ~8.6M events):**

| Metric | Value |
| :---- | :---- |
| Throughput | ~302K events/sec |
| Wall time | ~29.7s |
| Per-ledger latency | 2.8 ms |

**Freeze (per segment):**

| Metric | Value |
| :---- | :---- |
| Wall time | ~25.3s |

In the backfill context, freeze means finalizing events.pack and building index.hash + index.pack for the segment.

**End-to-end (ingest + freeze):**

| Metric | Value |
| :---- | :---- |
| Throughput | ~163K events/sec |
| Wall time | ~55.0s |

## 17. Query Performance

All measurements in this section are averages from cold segments on NVMe (cold cache). Event lookups use packfile read concurrency of 8.

### 17.1 Event Fetch

Time to fetch 1000 matching events from a single segment. Performance depends on how scattered the matches are across packfile records.

| Records decompressed | Fetch | Decode | Total |
| :---- | :---- | :---- | :---- |
| 12–20 (dense) | 1.5 ms | 6.1 ms | 7.7 ms |
| 21–100 (moderate) | 2.3 ms | 6.5 ms | 8.8 ms |
| 101–350 (sparse) | 6.1 ms | 6.4 ms | 12.5 ms |
| 351–850 (very sparse) | 13.4 ms | 6.6 ms | 20.0 ms |
| 998 (worst) | 26.8 ms | 4.3 ms | 31.2 ms |

- Fetch cost scales with records decompressed.
- Worst case: fetching 1000 events scattered across 998 records takes ~31 ms per segment.

### 17.2 Index Lookup

Time to look up and intersect bitmaps for a single segment. Lookup loads the MPHF and resolves term slots. Decode deserializes the bitmaps. Intersect covers ledger range trimming and AND/OR operations.

**Single-term:**

| Index bytes | Lookup | Decode | Intersect | Total |
| :---- | :---- | :---- | :---- | :---- |
| < 10 KB | 1.4 ms | 0.0 ms | 0.0 ms | 1.4 ms |
| 10–100 KB | 1.4 ms | 0.0 ms | 0.1 ms | 1.5 ms |
| 100–500 KB | 1.3 ms | 0.1 ms | 0.4 ms | 1.8 ms |
| 500 KB+ | 1.4 ms | 1.3 ms | 0.9 ms | 3.6 ms |

**Multi-term:**

| Terms | Index bytes | Lookup | Decode | Intersect | Total |
| :---- | :---- | :---- | :---- | :---- | :---- |
| 2 (OR) | 39 KB | 1.9 ms | 0.0 ms | 0.0 ms | 2.0 ms |
| 2 (OR) | 706 KB | 2.2 ms | 1.6 ms | 5.4 ms | 9.2 ms |
| 3 (AND) | 1.77 MB | 2.2 ms | 1.9 ms | 3.4 ms | 7.5 ms |
| 3 (AND) | 2.81 MB | 2.5 ms | 3.5 ms | 4.7 ms | 10.8 ms |
| 15 (5-field AND) | 7.59 MB | 9.3 ms | 9.5 ms | 34.2 ms | 53.1 ms |

- Lookup includes a fixed ~1.4 ms cost for loading the index file from disk (cold cache); additional terms reuse the cached file.
- Decode scales with index bytes.
- Intersect scales with bitmap size and number of terms.
- Worst case (15 terms, 7.6 MB) is ~53 ms per segment.

End-to-end query latency per segment is approximately the sum of index (Section 17.2) and event fetch (Section 17.1) totals. Queries spanning two segments incur file load overhead (index and events) for each segment, increasing overall query time. The exact impact is not yet measured.

## 18. Scaling Projections

This section examines how the system behaves as event density grows beyond the current baseline of ~1,000 events per ledger. Event volume can increase from more events per ledger, faster ledger close times, or both. The segment size (10,000 ledgers) remains fixed.

### 18.1 Disk Storage

Storage scales linearly at ~60 bytes/event (compressed events + index overhead, see Section 14).

| Scenario | Events/ledger | Total storage/year |
| :---- | :---- | :---- |
| 1x (baseline) | 1,000 | ~315 GB |
| 2x | 2,000 | ~630 GB |
| 5x | 5,000 | ~1.6 TB |
| 10x | 10,000 | ~3.2 TB |

Beyond 2x, tiered storage becomes important to manage cost. See Section 19.

### 18.2 Memory

The hot index's memory is fixed at two slabs regardless of event volume (see Section 15). Volume changes how often a slab seals and how many files the index column family holds, whose index blocks are bounded by the block cache.

### 18.3 Query Performance

Higher event densities produce larger index and event files per segment, increasing both I/O and bitmap operation costs per query. The impact on query latency has not yet been measured.

## 19. Tiered Storage

### 19.1 Motivation

The existing RPC instance retains only 7 days of history and SDF does not run a public instance, so actual query patterns are unknown. Assuming most queries target recent data, older segments can be placed on cheaper, slower storage (e.g., EBS) while keeping the hot segment on NVMe.

### 19.2 Approach

The hot segment always resides on NVMe. When a segment is frozen, the resulting cold segment can be written directly to EBS.

```
NVMe:  hot segment (events, index)
EBS:   all cold segments (events.pack, index.hash, index.pack)
```

### 19.3 Query Latency on EBS

Based on [cold-cache scattered read benchmarks](https://github.com/tamirms/event-analysis/blob/main/BENCHMARKS-arm64.md#cold-cache-scattered-read-1000-indices-on-distinct-blocks-includes-open): on default gp3 (3,000 IOPS), 1,000 scattered event lookups take average ~333ms vs ~5ms on NVMe. Provisioning gp3 to 16,000 IOPS (~$65/month) improves this to ~62ms.

### 19.4 Future Considerations

- **Recent cold segments on NVMe**: If query latency on EBS is insufficient for recently frozen segments, a hybrid approach could keep the N most recent cold segments on NVMe and write older ones to EBS. This adds a migration step but keeps the most queried data on fast storage.

[image1]: events-architecture-overview.png
