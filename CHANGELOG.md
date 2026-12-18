# Changelog

## Unreleased

## [v30.1.0-rc.1](https://github.com/stellar/stellar-rpc/compare/v30.0.1...v30.1.0-rc.1)

### Added
* **A new storage engine, `tiered`, can keep any history window, up to full history.** It backfills older ledgers from a ledger datastore. It serves every method that the legacy engine serves, plus [`queryEvents`](https://developers.stellar.org/docs/data/apis/rpc/api-reference/methods/queryEvents). The default engine, `legacy`, is unchanged. It stays the default for now, but it will be deprecated in favor of `tiered` ([#1229](https://github.com/stellar/stellar-rpc/pull/1229), [#1230](https://github.com/stellar/stellar-rpc/pull/1230)). To use the tiered engine:
  * Run stellar-rpc with `--storage-engine=tiered` (or `STELLAR_RPC_STORAGE_ENGINE=tiered`).
  * Pass a new config file with `--config-path` (or `STELLAR_RPC_CONFIG_PATH`). It replaces your current config file and has a different format. The [sample config](cmd/stellar-rpc/internal/rpcv2/config/rpc-sample-config.toml) lists every setting.
  * Move any settings that you set through environment variables into the new file. The tiered engine takes no other settings from environment variables.
  * Follow the [operator runbook](docs/TIERED-ENGINE-RUNBOOK.md) for the recommended hardware and setup.
* With `--storage-engine=tiered`, `getVersionInfo` returns three new fields: `methods`, the sorted names of the methods the node serves; `limits`, the request limits it applies (the batch size, the largest `limit` of `getEvents`, `getLedgers`, `getTransactions` and `queryEvents`, and the `queryEvents` term budget and filter cap); and `retention`, the ledgers the node keeps. A client can use one call to find out if the node serves `queryEvents` and to check a request against the limits before it sends it. The legacy engine's responses do not change ([#1182](https://github.com/stellar/stellar-rpc/issues/1182)).
* `getTransaction` and `getTransactions` return two new fields for a fee-bump transaction (`feeBump: true`): `feeBumpTxHash`, the hash of the fee-bump envelope that the ledger applied, and `innerTxHash`, the hash of the inner transaction. `innerTxHash` is absent unless the result code is `txFEE_BUMP_INNER_SUCCESS` or `txFEE_BUMP_INNER_FAILED`. Both fields are absent for other transactions. This applies to both storage engines. In `getTransaction`, `txHash` is still the hash in the request, so a lookup by the inner hash returns the inner hash in `txHash`. Use `feeBumpTxHash` to join a `getTransaction` result to `getTransactions` and `getEvents`, which give the fee-bump hash in `txHash` ([#930](https://github.com/stellar/stellar-rpc/issues/930)).
* With `--storage-engine=tiered`, `getEvents` and `queryEvents` return a new field, `innerTxHash`, for each event of a fee-bump transaction: the hash of the inner transaction. `txHash` is still the hash of the fee-bump transaction. `innerTxHash` is absent unless the result code is `txFEE_BUMP_INNER_SUCCESS` or `txFEE_BUMP_INNER_FAILED`. A missing `innerTxHash` does not mean the transaction is not a fee-bump: call `getTransaction` with `txHash` to check `feeBump`. The legacy engine's responses do not change ([#1228](https://github.com/stellar/stellar-rpc/pull/1228)).
* Every `soroban_rpc_*` metric is now also served as `stellar_rpc_*`, with the same labels and values, so `/metrics` returns twice the series for these metrics. The `soroban_rpc_*` names are deprecated and a later release removes them.

### Fixed
* **`getLedgers` no longer fails for ledgers older than the local retention window when the config has no `[buffered_storage_backend_config]` section.** With `SERVE_LEDGERS_FROM_DATASTORE` enabled, those requests used to fail with `-32603` ("failed to create buffered storage backend: buffer size must be > 0"). The buffer size and worker count now default to 100 and 10 when the config leaves them unset. An invalid section, such as one with more workers than the buffer size, now stops stellar-rpc at startup instead of failing every such request.

### Changed
* The calls of a JSON-RPC batch now run one at a time, so a batch takes as long as its calls added together. A batch that runs past `MAX_REQUEST_EXECUTION_DURATION` (default 25 seconds) gets a 504.
* A call whose ID is longer than 4 KiB now fails with `-32600` and a null ID. Error messages are cut to 4 KiB, and error data longer than 4 KiB is dropped.
* `MAX_RESPONSE_BYTES` now also limits a batch as a whole. Once a batch's results reach it, its remaining calls fail with `-32602`. When it is set, `MAX_TOTAL_RESPONSE_BYTES` must be at least twice its value.
* Page items, `getLedgerEntries` entries and `getTransaction` results now count toward `MAX_TOTAL_RESPONSE_BYTES` in JSON as well as base64.
* A value too large to convert to JSON now fails with `-32602` and a message to request it in base64. `MAX_JSON_CONVERSION_BYTES` now also limits the XDR read.
* The `getLedgers` datastore fallback now reads one ledger at a time and stops when the page is full. `buffer_bytes` in `[buffered_storage_backend_config]` now defaults to 16 MiB, which bounds how much each call prefetches.
* Nodes that ran the full-history beta must start again from empty volumes. The flag, the config keys, the metrics and the on-disk formats have all changed since the beta. The [operator runbook](docs/TIERED-ENGINE-RUNBOOK.md) covers the new setup.

## [v30.0.1](https://github.com/stellar/stellar-rpc/compare/v30.0.0...v30.0.1)

### Breaking Changes
* JSON-RPC batches with more than `MAX_REQUEST_BATCH_SIZE` calls (default 10) are now rejected with one error, and none of their calls run.
* `simulateTransaction` error strings no longer include the event log or a backtrace. They now hold only the host error, such as `HostError: Error(WasmVm, MissingValue)`. The diagnostic events are still returned in the `events` field when `--preflight-enable-debug` is on.

### Fixed
* **`getTransaction`, `getTransactions` and `getLedgers` no longer fail in JSON for deeply nested transactions.** This changes wire behavior for BOTH rpcv1 and rpcv2 — the handlers are shared. With `xdrFormat: "json"`, a transaction whose XDR was deeper than the JSON converter's limit (depth 500) used to fail with `-32603` ("xdr_to_json() failed: ... depth limit exceeded"), although stellar-core accepts transactions up to depth 1000. In `getTransactions` and `getLedgers`, one such transaction failed the whole page, so the other transactions on that page could not be read in JSON either. Base64 responses were not affected. The converter now accepts every depth that stellar-core accepts. Clients need no changes.
* **`simulateTransaction` now says when the network's protocol is unsupported.** Each stellar-rpc release can simulate on two protocols only, the ones its bundled soroban hosts support (29 and 30 for v30). On a network running an older protocol, simulation used to fail with an opaque `HostError: Error(Context, InternalError)` and no diagnostic events. Simulation on any unsupported protocol now fails with an error that names the network's protocol and the protocols this stellar-rpc supports ([#1163](https://github.com/stellar/stellar-rpc/issues/1163)).
* **`getLedgers` no longer rejects its own cursor at the tip.** This changes wire behavior for BOTH rpcv1 and rpcv2 — the handler is shared. Resending the cursor of the last page used to fail with `-32602` ("cursor must be between the oldest ledger ... and the latest ledger ...") until the next ledger closed — the same code a malformed cursor gets, so a poller could not tell "wait and retry" from "bad cursor". A cursor at or past the tip now returns an empty page with the cursor echoed back. A cursor below the oldest ledger still errors (that data is gone), and an explicit `startLedger` above the tip still errors (only the server-issued token gets the echo).
* **`getTransactions` cursor no longer breaks a caught-up poller.** This changes wire behavior for BOTH rpcv1 and rpcv2 — the handler is shared. Two long-standing bugs, one fix: the returned `cursor` is now never below the request's cursor; at the tip, the request's cursor is echoed back. Before this fix: (1) a cursor at or above the node's latest ledger returned the literal cursor `"0"`, and resending it failed every poll with `-32602` — the client was stuck until it discarded its cursor (reported in [#745](https://github.com/stellar/stellar-rpc/issues/745)); (2) a cursor at a fully-consumed ledger returned a cursor pointing back at that ledger's start, and the next poll re-delivered all of its transactions as duplicates. Clients need no changes: the returned cursor now always does what the docs promise — fetch what comes next.
* `simulateTransaction` and `sendTransaction` no longer reject a transaction whose decoded form would exceed 1 MB, such as a contract call with a 6,000-element vector argument. The RPC now reads the XDR in requests without decoding it.
* `sendTransaction` with `xdrFormat: json` no longer fails with `couldn't decode events` when stellar-core rejects a classic transaction. It now returns the error result, as the base64 format already did.
* `getLedgerEntries` no longer fails with a 404 error just after a ledger closes. Ledger entry reads for `getLedgerEntries` and `simulateTransaction` now wait for stellar-core's query server to reach the ledger of the read.
* A failed ledger entry fetch now fails `simulateTransaction` instead of simulating as if the entry were missing, which could return a wrong result that looked successful.
* rpcv1 ingests a ledger whatever the size of its meta. A ledger whose meta was larger than 256 MiB stopped ingestion, and SQLite's 1 GB blob limit would have stopped it at the first ledger over that size.

### Changed
* The memory a node holds in responses waiting to be written is now capped (rpcv1: `MAX_TOTAL_RESPONSE_BYTES`, default 2 GiB; rpcv2: `[service].max_total_response_bytes`, default 4 GiB; `0` means no limit). At the cap, a response over 4 KiB fails with `-32098`, as a call to a full method queue does, and a response larger than the cap always fails, with a message to request fewer items. The `global_total_response_bytes_limit` counter counts those failures.
* A response now gets one write deadline, 30 seconds plus one second per MiB, and a client that has not read it by then is cut off.
* A request past its method's execution limit is now answered with `-32001` once its handler has stopped, so the handler no longer keeps running after the answer.
* With `xdrFormat: json`, a request now fails if one XDR value would convert to more than `MAX_JSON_CONVERSION_BYTES` of JSON (default 128 MiB; rpcv2: `[service].max_json_conversion_bytes`, default 256 MiB). The largest pubnet ledgers convert to about 10 MiB.
* A new setting, `MAX_RESPONSE_BYTES` (rpcv2: `[service].max_response_bytes`), limits the XDR or JSON one response may carry. It is off by default (`0`), so responses do not change until an operator sets it. When it is set, `getLedgerEntries` fails with `-32602` if its entries would exceed it, and `getLedgers`, `getTransactions` and `getEvents`, and rpcv2's `queryEvents`, end a page early, with a cursor, before an item that would take the page past it. A page always holds at least one item, and a page shorter than `limit` no longer means the data has run out. At 128 MiB, rpcv1's default 50-ledger `getLedgers` page holds about 25 ledgers in JSON format and about 48 in base64.
* `simulateTransaction` runs each simulation in a separate worker process. stellar-rpc starts `--preflight-worker-count` workers (`[service.methods.simulateTransaction].worker_count` in rpcv2) and replaces any worker that exits. A worker still simulating when its call reaches `MAX_SIMULATE_TRANSACTION_EXECUTION_DURATION` (`[service.methods.simulateTransaction].max_execution_duration` in rpcv2) is killed. A simulation that runs out of time, whether it is killed or stops waiting for a ledger read, fails with the same timeout error as before. A simulation whose worker runs out of memory or exits fails with `simulation exceeded its resource limits or failed`. The `preflight_pool_worker_exits_total` metric counts worker exits by cause.
* Each preflight worker limits the heap memory the simulation library may hold, to 8 times the network's per-transaction memory limit (320 MiB on mainnet today) or to the bytes `--preflight-simulation-memory-limit` (`[service.methods.simulateTransaction].memory_limit` in rpcv2) sets, which must be at least 16000000. A simulation that passes the limit fails with `simulation exceeded its resource limits or failed`, and its worker exits and is replaced. When the workers first report the limit, and whenever it changes, stellar-rpc logs the number of workers, the limit and their product. Plan for about the limit + 128 MiB per worker, on top of what stellar-rpc and captive core use.
* `simulateTransaction` calls no longer take one of the handler slots that all other methods share. A call that finds every preflight worker busy waits for one of the `--preflight-worker-queue-size` (`[service.methods.simulateTransaction].worker_queue_size` in rpcv2) queue places, and otherwise fails at once with the new JSON-RPC error `-32004` (`preflight queue full; retry later`) instead of a result whose `error` is `preflight queue full`, so clients can tell a busy server from a failed simulation. The queue now defaults to the larger of the number of CPUs and `MAX_REQUEST_BATCH_SIZE` (`[service].max_request_batch_size` in rpcv2), since the calls of one batch start at once. The request duration metric now labels such errors by their code, and any other handler error without a code as `error` rather than `ok`.
* The defaults sized by CPU count now use the number of CPUs the process may use (`GOMAXPROCS`), which follows a container's CPU limit: the number of handlers that run at once, `--preflight-worker-count`, `--preflight-worker-queue-size` and `--stellar-captive-core-http-query-thread-pool-size`, and the matching rpcv2 settings.
* `getTransactions` now scans at most 10,000 ledgers per request. On a sparse range a page can come back short — or even empty — while still carrying a `cursor`, so a response shorter than `limit` no longer implies end-of-data. Every response carries a `cursor`; to tell a sparse scan window from the tip, compare the cursor's ledger part against `latestLedger` and keep paging while it is below ([#908](https://github.com/stellar/stellar-rpc/pull/908)).
* `getEvents` now rejects malformed contract IDs in filters with `-32602`: a `C…` string with a valid checksum but wrong-length payload used to decode and silently match nothing, and now errors under the SDK's stricter SEP-23 strkey parsing ([#908](https://github.com/stellar/stellar-rpc/pull/908)).
* `getTransactions` now returns `-32603` (internal error) instead of `-32602` (invalid params) when the node cannot parse a transaction out of its own stored ledger meta in both rpcv1 and rpcv2. Because the request parameters are valid in that case, the previous error was misleading ([#962](https://github.com/stellar/stellar-rpc/pull/962)).
* `getTransaction` and `getTransactions` now serve transactions with legacy `TransactionMeta` V0. This changes wire behavior for BOTH rpcv1 and rpcv2 (though in practice only a full-history node retains ledgers old enough to carry V0 meta). Such a transaction used to fail the request with `-32603` ("unsupported TransactionMeta version: 0"), and in `getTransactions` one V0 transaction failed the whole page. They are now returned like any other pre-Soroban transaction, with no events ([#962](https://github.com/stellar/stellar-rpc/pull/962)).

## [v30.0.0](https://github.com/stellar/stellar-rpc/compare/v29.0.1...v30.0.0)

### Breaking Changes
* `getEvents` no longer returns the `inSuccessfulContractCall` field, deprecated since protocol 23 ([#1050](https://github.com/stellar/stellar-rpc/pull/1050)).

### Added
* Added Protocol 30 support. The preflight hosts have been rotated to soroban-env-host 30.0.0 (29.0.2 for the previous protocol) and integration tests now run against stellar-core 30.0.0 ([#1050](https://github.com/stellar/stellar-rpc/pull/1050)).

## [v29.0.1](https://github.com/stellar/stellar-rpc/compare/v29.0.0...v29.0.1)

### Fixed
* The protocol 29 preflight host is now soroban-env-host 29.0.1, which builds against the same `soroban-wasmi` as the protocol 29 host in stellar-core 29.0.0. The protocol 28 host is now built from the rs-soroban-env v28.0.1 commit, the same code as the crates.io 28.0.1 release, so that each host can use its own `soroban-wasmi` build.

## [v29.0.0](https://github.com/stellar/stellar-rpc/compare/v28.0.1...v29.0.0)

### Added
* The preflight hosts have been rotated to soroban-env-host 29.0.0 (28.0.1 for the previous protocol) and integration tests now run against stellar-core 29.0.0.

## [v28.0.1](https://github.com/stellar/stellar-rpc/compare/v28.0.0...v28.0.1)

### Fixed
* Integration tests and docker images now use the stellar-core 28.0.1 stable release (`28.0.1-3508.947aad841`).
* Bumped dependencies to latest versions, including `grpc`, `go-jose` and `opentelemetry` ([#958](https://github.com/stellar/stellar-rpc/pull/958)).

## [v28.0.0](https://github.com/stellar/stellar-rpc/compare/v27.1.1...v28.0.0)

### Added
* XDR has been updated to support Protocol 28 (CAP-0083, CAP-0085) ([#913](https://github.com/stellar/stellar-rpc/pull/913)).
* The preflight hosts have been rotated to soroban-env-host 28.0.1 (27.0.1 for the previous protocol) and integration tests now run against stellar-core 28.0.0 ([#913](https://github.com/stellar/stellar-rpc/pull/913)).

### Fixed
* Backfill ingestion is significantly faster: the bulk load defers index creation and batches its writes ([#854](https://github.com/stellar/stellar-rpc/pull/854)).
* Bumped dependencies to latest versions, and the release image no longer installs recommended packages ([#928](https://github.com/stellar/stellar-rpc/pull/928)).
* Bumped `go-stellar-sdk` to [v0.7.2](https://github.com/stellar/go-stellar-sdk/releases/tag/v0.7.2), so strkeys in requests are validated against their [SEP-23](https://github.com/stellar/stellar-protocol/blob/master/ecosystem/sep-0023.md) payload length: an address, contract ID or claimable balance ID whose checksum is valid but whose payload length is wrong is now rejected instead of accepted ([#929](https://github.com/stellar/stellar-rpc/pull/929)).

## [v27.1.1](https://github.com/stellar/stellar-rpc/compare/v27.1.0...v27.1.1)

### Fixed
* `getEvents` no longer misses events when one filter constrains `contractIds` or `type` and another filter leaves it empty ([#832](https://github.com/stellar/stellar-rpc/pull/832)).
* Bumped dependencies to latest versions ([#842](https://github.com/stellar/stellar-rpc/pull/842)).
* Disable built-in `rpc.*` methods ([#828](https://github.com/stellar/stellar-rpc/pull/828)).

## [v27.1.0](https://github.com/stellar/stellar-rpc/compare/v27.0.0...v27.1.0)

### Added
* `simulateTransaction` now has a `UseUpgradedAuth` flag to opt-in to the `AddressV2` authorization scheme ([#783](https://github.com/stellar/stellar-rpc/pull/783)).
* `getHealth` now returns `latestLedgerCloseTime` and `oldestLedgerCloseTime`, the unix timestamps (seconds) at which the latest and oldest ledgers closed. This lets clients assess ledger freshness from the lightweight health endpoint without fetching full ledger metadata via `getLatestLedger` ([#797](https://github.com/stellar/stellar-rpc/pull/797)).

### Fixed
* Query performance improvements via caching ([#801](https://github.com/stellar/stellar-rpc/pull/801)).
* `simulateTransaction` now returns the ledger's close time rather than the execution timestamp to accurately reflect simulation state ([#742](https://github.com/stellar/stellar-rpc/pull/742)).

## [v27.0.0](https://github.com/stellar/stellar-rpc/compare/v26.0.1...v27.0.0)

### Breaking Changes
* XDR has been updated to support Protocol 27 ([#761](https://github.com/stellar/stellar-rpc/pull/761), [#766](https://github.com/stellar/stellar-rpc/pull/766)).


## [v26.0.1](https://github.com/stellar/stellar-rpc/compare/v26.0.0...v26.0.1)

### Fixed
* We no longer log the entire response payload under `--log-level=debug`.


## [v26.0.0](https://github.com/stellar/stellar-rpc/compare/v25.1.1...v26.0.0)

### Breaking Changes
* XDR has been updated to support Protocol 26.

### Added
* Simulation now supports Protocol 26 transactions.

### Fixed
* Ensure we strip NUL bytes before `CString::new` ([#632](https://github.com/stellar/stellar-rpc/pull/632)).


## [v25.1.1](https://github.com/stellar/stellar-rpc/compare/v25.1.0...v25.1.1)

### Fixed
* Transaction insertion is batched to avoid SQLite limit ([#631](https://github.com/stellar/stellar-rpc/pull/631)).
* Backfill always ends at checkpoint aligned ledger ([#610](https://github.com/stellar/stellar-rpc/pull/610)).
* Backfill now works when your datastore's ledgers do not live in a subfolder ([#639](https://github.com/stellar/stellar-rpc/pull/639)).


## [v25.1.0](https://github.com/stellar/stellar-rpc/compare/v25.0.1...v25.1.0)

### Added
- Added `--backfill` configuration parameter providing synchronous backfilling of `HISTORY_RETENTION_WINDOW` ledgers to the local DB prior to RPC starting. For one week of ledgers (approximately 150Gb), this can be expected to complete in under three hours and use <3 Gb of memory (less than core itself). To use this, one must enable a datastore and `SERVE_LEDGERS_FROM_DATASTORE`, which also enables `getLedger` ([#571](https://github.com/stellar/stellar-rpc/pull/571)).

### Changed
- Fee stats retention windows (`classic-fee-stats-retention-window` and `soroban-fee-stats-retention-window`) are now capped at 1000 ledgers. Previously, very large values caused O(n^2) startup time ([#630](https://github.com/stellar/stellar-rpc/pull/630)).

### Fixed
- Fixes a race condition in `getTransaction` in which the `LatestLedger` field would sometimes be earlier than the transaction's `Ledger` field ([#619](https://github.com/stellar/stellar-rpc/pull/619)).
- `simulateTransaction` will now reject smart contract transaction requests that contain a memo ([#588](https://github.com/stellar/stellar-rpc/pull/588)).
- `getEvents` performance improvements ([#578](https://github.com/stellar/stellar-rpc/pull/578)).
- Fixes a bug where the `AfterJSON` field of `simulateTransaction` did not reflect the actual ledger entry ([#603](https://github.com/stellar/stellar-rpc/pull/603)).
- Misc. bug fixes that improve stability ([#599](https://github.com/stellar/stellar-rpc/pull/599), [#602](https://github.com/stellar/stellar-rpc/pull/602), [#605](https://github.com/stellar/stellar-rpc/pull/605), [#616](https://github.com/stellar/stellar-rpc/pull/616), [#624](https://github.com/stellar/stellar-rpc/pull/624)).
- Dependencies updated with security fixes.


## [v25.0.1](https://github.com/stellar/stellar-rpc/compare/v25.0.0...v25.0.1)

### Fixed
- Add batched event inserts to avoid SQLite bind variable limit when a transaction contains more than 3K events ([#608](https://github.com/stellar/stellar-rpc/pull/608)).


## [v25.0.0](https://github.com/stellar/stellar-rpc/compare/v24.0.0...v25.0.0): Protocol 25

### Breaking Changes
* The RPC client and schema definitions have been moved to the unified Stellar Go SDK. Please install them from there, instead:

```bash
go get -u github.com/stellar/go-stellar-sdk/clients/rpcclient
go get -u github.com/stellar/go-stellar-sdk/protocols/rpc
```

### Added
- Expanded `getLatestLedger` endpoint to also return `closeTime`, `headerXdr`, and `metadataXdr` ([#554](https://github.com/stellar/stellar-rpc/pull/554)).
- Added `soroban-env-host` info to `version` command ([#550](https://github.com/stellar/stellar-rpc/pull/550)).
- Added a new `--network` configuration parameter, allowing users to specify a default Stellar network (`testnet`, `pubnet`, or `futurenet`) ([#540](https://github.com/stellar/stellar-rpc/pull/540), [#543](https://github.com/stellar/stellar-rpc/pull/543)).
- Simulation has been updated to support Protocol 25 ([#548](https://github.com/stellar/stellar-rpc/pull/548)).

### Fixed
- `version` command now works consistently on MacOS ([#550](https://github.com/stellar/stellar-rpc/pull/550)).
- JSON-RPC methods now accept `params: {}` ([#551](https://github.com/stellar/stellar-rpc/issues/551)).


## [v24.0.0](https://github.com/stellar/stellar-rpc/compare/v23.0.4...v24.0.0): Protocol 24

### Breaking Changes
* **Support for Protocol 24**.
* Simulation will only work for transactions built for >= Protocol 23 ([#522](https://github.com/stellar/stellar-rpc/pull/522)).


## [v23.0.4](https://github.com/stellar/stellar-rpc/compare/v23.0.3...v23.0.4)

### Fixed
- The simulation library has been upgraded with bug fixes ([#515](https://github.com/stellar/stellar-rpc/pull/515)).


## [v23.0.3](https://github.com/stellar/stellar-rpc/compare/v23.0.2...v23.0.3)

**This release includes a database migration.** This migration may take up to an hour to build new indices with a 7-day retention window; this will depending on your hardware, so please deploy accordingly.

### Added (`rpcclient`)
- The RPC's `Client` now has a new method `LoadAccount` which returns an SDK-compatible `Account` interface for a public key ([#481](https://github.com/stellar/stellar-rpc/pull/481/)).

### Fixed
- `getLedgers` performance has been improved ([#505](https://github.com/stellar/stellar-rpc/pull/505)).
- `getEvents` performance has been drastically improved ([#510](https://github.com/stellar/stellar-rpc/pull/510)).


## [v23.0.2](https://github.com/stellar/stellar-rpc/compare/v23.0.1...v23.0.2)

### Fixed
- `simulateTransaction` would occasionally emit state changes that did not have a `type` ([#506](https://github.com/stellar/stellar-rpc/pull/506)).


## [v23.0.1](https://github.com/stellar/stellar-rpc/compare/v23.0.0...v23.0.1)
- Bump soroban-env lib to v23.0.1 ([#499](https://github.com/stellar/stellar-rpc/pull/499)).


## [v23.0.0](https://github.com/stellar/stellar-rpc/compare/v22.1.5...v23.0.0): Protocol 23 Release

### Breaking Changes
- **Support for Protocol 23,** notably `TransactionMetaV4` and `LedgerCloseMetaV2`, see [`stellar-xdr @ v23.0`](https://github.com/stellar/stellar-xdr/tree/v23.0) for the full protocol schema.
- The `getLedgerEntry` endpoint has been removed. This endpoint was already deprecated earlier in favor of `getLedgerEntries` and is completely removed in this release.
- The `pagingToken` field of `getEvents` results has been removed, use the `id` field for individual events or `cursor` at the top level for pagination ([#382](https://github.com/stellar/stellar-rpc/pull/382)).
- The `snake_case`d fields of `getVersionInfo` have been removed (`commit_hash`, etc.); prefer the `camelCase`d versions ([#382](https://github.com/stellar/stellar-rpc/pull/382)).
- Diagnostic events will **no longer be present** in the `getEvents` stream ([#4590](https://github.com/stellar/stellar-rpc/pull/4590)).

### Deprecations
- The `inSuccessfulContractCall` field of `getEvents` is now deprecated and will be removed in the next version ([#4590](https://github.com/stellar/stellar-rpc/pull/4590)).

### Added
- You can now use an external datastore as a source for `getLedgers` ([#437](https://github.com/stellar/stellar-rpc/pull/437)).
- Transactions that have expired footprints will now auto-restore in their simulation result ([#463](https://github.com/stellar/stellar-rpc/pull/463)).
- Added a top-level `"events"` structure to the `getTransaction` and `getTransactions` endpoint which breaks down events into disjoint `contractEvents[Xdr|Json]` and `transactionEvents[Xdr|Json]` ([#455](https://github.com/stellar/stellar-rpc/pull/455)).
- Added `"**"` wildcard to the `getEvents` endpoint, enabling flexible topic matching without manual padding. For example, `["X", "**"]` filter matches events with `"X"` as the first topic followed by any number of topics. The wildcard can be used only as the last or only topic ([#419](https://github.com/stellar/stellar-rpc/pull/419)).
- Added a field to `getLedgerEntries` results, the `extension[Xdr|Json]` field representing the `LedgerEntry`'s extension ([#388](https://github.com/stellar/stellar-rpc/pull/388)).
- Added support for non-root authorization to `simulateTransaction` with a new, optional parameter `authMode` which can be `enforce`, `record`, and `record_allow_nonroot` ([#432](https://github.com/stellar/stellar-rpc/pull/432)).
- `getEvents` now includes an `opIndex` for each event ([#383](https://github.com/stellar/stellar-rpc/pull/383)).
- Added missing ledger range fields to `getEvents`, namely `oldestLedger`, `latestLedgerCloseTime`, and `oldestLedgerCloseTime` to correspond to all other endpoints ([#409](https://github.com/stellar/stellar-rpc/pull/409)).
- `getLedgerEntries` now uses RPC's internal Captive Core's high-performance HTTP server rather than storing entries locally in sqlite ([#353](https://github.com/stellar/stellar-rpc/pull/353)).

### Fixed
- Event topic filters can now serialize and deserialize correctly ([#427](https://github.com/stellar/stellar-rpc/pull/427), [#449](https://github.com/stellar/stellar-rpc/pull/449)).
- Fixed a potential scenario where `getLedgers` would crash with invalid parameters ([#407](https://github.com/stellar/stellar-rpc/pull/407)).
- Various scenarios where memory could leak have been fixed ([#474](https://github.com/stellar/stellar-rpc/pull/474), [#472](https://github.com/stellar/stellar-rpc/pull/472)).
- The simulation library behind `simulateTransaction` has been updated to Protocol 23 ([#484](https://github.com/stellar/stellar-rpc/pull/484)).


## [v23.0.0-rc.2](https://github.com/stellar/stellar-rpc/compare/v22.1.4...v23.0.0-rc.2)

### Breaking Changes
- The new top-level `"events"` structure to the `getTransaction` and `getTransactions` endpoint no longer has the `diagnosticEvents[Xdr|Json]`; prefer the top-level field instead as it will contain *all* of the diagnostic events that occurred in a transaction ([#455](https://github.com/stellar/stellar-rpc/pull/455)).

### Added
- Auto-restoration for transactions that have expired footprints ([#463](https://github.com/stellar/stellar-rpc/pull/463)).


## [v23.0.0-rc.1](https://github.com/stellar/stellar-rpc/compare/v22.1.3...v23.0.0-rc.1)

### Breaking Changes
- **Support for Protocol 23.**
- The `getLedgerEntry` endpoint has been removed. This endpoint was already deprecated earlier in favor of `getLedgerEntries` and is completely removed in this release.
- Diagnostic events will **no longer be present** in the `getEvents` stream ([#4590](https://github.com/stellar/stellar-rpc/pull/4590)).
- The `inSuccessfulContractCall` field of `getEvents` is now deprecated and will be removed in the next version ([#4590](https://github.com/stellar/stellar-rpc/pull/4590)).

### Added
- Added a top-level `"events"` structure to the `getTransaction` and `getTransactions` endpoint which breaks down events into disjoint `diagnosticEvents[Xdr|Json]`, `contractEvents[Xdr|Json]`, and `transactionEvents[Xdr|Json]` ([#455](https://github.com/stellar/stellar-rpc/pull/455)).
- Added `"**"` wildcard to the `getEvents` endpoint, enabling flexible topic matching without manual padding. For example, `["X", "**"]` filter matches events with `"X"` as the first topic followed by any number of topics. The wildcard can be used only as the last or the only topic ([#419](https://github.com/stellar/stellar-rpc/pull/419)).
- Added a field to `getLedgerEntries` results, the `extension[Xdr|Json]` field representing the `LedgerEntry`'s extension ([#388](https://github.com/stellar/stellar-rpc/pull/388)).
- Added support for non-root authorization to `simulateTransaction` with a new, optional parameter `authMode` which can be `enforce`, `record`, and `record_allow_nonroot` ([#432](https://github.com/stellar/stellar-rpc/pull/432)).
- `getEvents` now includes an `opIndex` for each event ([#383](https://github.com/stellar/stellar-rpc/pull/383)).
- Added missing ledger range fields to `getEvents`, namely `oldestLedger`, `latestLedgerCloseTime`, and `oldestLedgerCloseTime` to correspond to all other endpoints ([#409](https://github.com/stellar/stellar-rpc/pull/409)).

### Fixed
- Event topic filters can now serialize and deserialize correctly ([#427](https://github.com/stellar/stellar-rpc/pull/427), [#449](https://github.com/stellar/stellar-rpc/pull/449)).
- Fixed a potential scenario where `getLedgers` would crash with invalid parameters ([#407](https://github.com/stellar/stellar-rpc/pull/407)).


## [v21.5.1](https://github.com/stellar/stellar-rpc/compare/v21.5.0...v21.5.1)

### Fixed
* Preserve field omission behavior of `simulateTransaction` ([#291](https://github.com/stellar/stellar-rpc/pull/291)).

## [v21.5.0](https://github.com/stellar/stellar-rpc/compare/v21.4.1...v21.5.0)

### Added

- Add `Cursor` in `GetEventsResponse`. This tells the client until what ledger events are being queried. e.g.: `startLEdger` (inclusive) - `endLedger` (exclusive)
- Limitation: getEvents are capped by 10K `LedgerScanLimit` which means you can query events for 10K ledger at maximum for a given request.
- Add `EndLedger` in `GetEventsRequest`. This provides finer control and clarity on the range of ledgers being queried.
- Disk-Based Event Storage: Events are now stored on disk instead of in memory. For context, storing approximately 3 million events will require around 1.5 GB of disk space.
This change enhances the scalability and can now support a larger retention window (~7 days) for events.
- Ledger Scanning Limitation: The getEvents RPC will now scan a maximum of `10,000` ledgers per request. This limits the resource usage and ensures more predictable performance, especially for queries spanning large ledger ranges.
- A migration process has been introduced to transition event storage from in-memory to disk-based storage.

* Add support for unpacked JSON responses of base64-encoded XDR fields via a new, optional parameter. When omitted, the behavior does not change and we encode fields as base64.
```typescript
xdrFormat?: "" | "base64" | "json"
```
  - `getTransaction`
  - `getTransactions`
  - `getLedgerEntry`
  - `getLedgerEntries`
  - `getEvents`
  - `sendTransaction`
  - `simulateTransaction`

There are new field names for the JSONified versions of XDR structures. Any field with an `Xdr` suffix (e.g., `resultXdr` in `getTransaction()`) will be replaced with one that has a `Json` suffix (e.g., `resultJson`) that is a JSON object verbosely and completely describing the XDR structure.

Certain XDR-encoded fields do not have an `Xdr` suffix, but those also have a `*Json` equivalent and are listed below:
  * _getEvents_: `topic` -> `topicJson`, `value` -> `valueJson`
  * _getLedgerEntries_: `key` -> `keyJson`, `xdr` -> `dataJson`
  * _getLedgerEntry_: `xdr` -> `entryJson`
  * _simulateTransaction_: `transactionData`, `events`, `results.auth`,
    `restorePreamble.transactionData`, `stateChanges.key|before|after` all have a
    `Json` suffix, and `results.xdr` is now `results.returnValueJson`

### Fixed
* Improve performance of `getVersionInfo` and `getNetwork` ([#198](https://github.com/stellar/stellar-rpc/pull/198)).


## [v21.4.1](https://github.com/stellar/stellar-rpc/compare/v21.4.0...v21.4.1)

### Fixed
* Fix parsing of the `--log-format` parameter ([#252](https://github.com/stellar/stellar-rpc/pull/252))


## [v21.4.0](https://github.com/stellar/stellar-rpc/compare/v21.2.0...v21.4.0)

### Added
* Transactions will now be stored in a database rather than in memory ([#174](https://github.com/stellar/stellar-rpc/pull/174)).

You can opt-in to longer transaction retention by setting `--transaction-retention-window` / `TRANSACTION_RETENTION_WINDOW` to a higher number of ledgers. This will also retain corresponding number of ledgers in the database. Keep in mind, of course, that this will cause an increase in disk usage for the growing database.

* Unify transaction and event retention windows ([#234](https://github.com/stellar/stellar-rpc/pull/234)).
* There is a new `getTransactions` endpoint with the following API ([#136](https://github.com/stellar/stellar-rpc/pull/136)):

```typescript
interface Request {
  startLedger: number; // uint32
  pagination?: {
    cursor?: string;
    limit?:  number; // uint
  }
}

interface Response {
  transactions: Transaction[];        // see below
  latestLedger: number;               // uint32
  latestLedgerCloseTimestamp: number; // int64
  oldestLedger: number;               // uint32
  oldestLedgerCloseTimestamp: number; // int64
  cursor: string;
}

interface Transaction {
  status: boolean;          // whether or not the transaction succeeded
  applicationOrder: number; // int32, index of the transaction in the ledger
  feeBump: boolean;         // if it's a fee-bump transaction
  envelopeXdr: string;      // TransactionEnvelope XDR
  resultXdr: string;        // TransactionResult XDR
  resultMetaXdr: string;    // TransactionMeta XDR
  ledger: number;           // uint32, ledger sequence with this transaction
  createdAt: int64;         // int64, UNIX timestamp the transaction's inclusion
  diagnosticEventsXdr?: string[]; // if failed, DiagnosticEvent XDRs
}
```

### Fixed
* Logging and typo fixes in ([#238](https://github.com/stellar/stellar-rpc/pull/238)).
* Fix calculation of ledger ranges across endpoints ([#217](https://github.com/stellar/stellar-rpc/pull/217)).


## [v21.2.0](https://github.com/stellar/stellar-rpc/compare/v21.1.0...v21.2.0)

### Added
* Dependencies have been updated (`stellar/go`) to enable `ENABLE_DIAGNOSTICS_FOR_TX_SUBMISSION` by default ([#179](https://github.com/stellar/stellar-rpc/pull/179)).

### Fixed
* The Captive Core path is supplied correctly for TOML generation ([#178](https://github.com/stellar/stellar-rpc/pull/178)).


## [v21.1.0](https://github.com/stellar/stellar-rpc/compare/v21.0.1...v21.1.0)

### Added
* A new `getVersionInfo` RPC endpoint providing versioning info ([#132](https://github.com/stellar/stellar-rpc/pull/132)):

```typescript
interface getVersionInfo {
  version: string;
  commit_hash: string;
  build_time_stamp: string;
  captive_core_version: string;
  protocol_version: number; // uint32
}
```

### Fixed
* Deadlock on events ingestion error ([#167](https://github.com/stellar/stellar-rpc/pull/167)).
* Correctly report row iteration errors in `StreamAllLedgers` ([#168](https://github.com/stellar/stellar-rpc/pull/168)).
* Increase default ingestion timeout ([#169](https://github.com/stellar/stellar-rpc/pull/169)).
* Surface an ignored error in `getRawLedgerEntries()` ([#170](https://github.com/stellar/stellar-rpc/pull/170)).


# Formatting Guidelines

This outlines the formatting expectations for the CHANGELOG.md file.

## [vMajor.Minor.Patch](GitHub compare diff to last version)
If necessary, drop a summary here (e.g. "This release supports Protocol 420.")

### Breaking Changes come first
* This is a pull request description and it should be quite detailed if it's a breaking change. Ideally, you would even include a bit of helpful notes on how to migrate/upgrade if that's necessary. For example, if an API changes, you should provide deep detail on the delta.

### Added stuff next
* Anything added should have a details on its schema or command line arguments ([#NNNN](link to github pr)).

### Fixed bugs last
* Be sure you describe who is affected and how.
