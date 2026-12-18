# Stellar RPC Tiered Storage Engine: API Changes

This guide lists only how the tiered engine's responses differ from the legacy engine's. The full method reference is in the [Stellar RPC API docs](https://developers.stellar.org/docs/data/apis/rpc/api-reference/methods). For running the node, see the [operator runbook](TIERED-ENGINE-RUNBOOK.md).

## 1. Changes to existing methods

No method, parameter, or response field of the legacy engine is missing. `getEvents`, `getLedgers`, `getTransaction`, and `getTransactions` serve every ledger the node keeps, up to full history.

| Method | Change with the tiered engine |
|---|---|
| `getEvents` | An event of a fee-bump transaction can have a new field, `innerTxHash`, the hash of the inner transaction. `txHash` is still the hash of the fee-bump transaction. `innerTxHash` is absent unless the result code is `txFEE_BUMP_INNER_SUCCESS` or `txFEE_BUMP_INNER_FAILED`. A missing `innerTxHash` does not mean the transaction is not a fee-bump: call `getTransaction` with `txHash` to check `feeBump`. `queryEvents` returns this field too. |
| `getHealth` | The `ledgerRetentionWindow` field in the response is `0` when the node keeps full history. With a retention window, it is `retention_window` rounded up to a multiple of 10,000, where the legacy engine returns the configured value. Use `oldestLedger` to find the oldest served ledger. |
| `getLedgers` | Page limits are maximum 20, default 5. The legacy engine uses 200 and 50. A `limit` above 20 returns an error. The operator can change the limits under `[service.methods.getLedgers]`. |
| `getVersionInfo` | The response has three new fields, `methods`, `limits`, and `retention`. See [getVersionInfo](#getversioninfo). |

### getVersionInfo

The response has all the fields of the legacy engine's response, and three new fields:

| Field | Type | Description |
|---|---|---|
| `methods` | string[] | The names of all JSON-RPC methods that the node serves, in sorted order. |
| `limits` | object | The request limits that the node applies. A client can check a request against them before it sends the request, except `queryEvents.termBudget`. |
| `retention` | object | The ledgers that the node keeps. See [Retention](#retention). |

`limits` has these fields:

| Field | Type | Description | Configuration |
|---|---|---|---|
| `maxBatchSize` | number | The maximum number of calls in one JSON-RPC batch. | `[service].max_request_batch_size` |
| `getEvents.maxLimit` | number | The maximum `limit` in one request. | `[service.methods.getEvents].max_limit` |
| `getLedgers.maxLimit` | number | The maximum `limit` in one request. | `[service.methods.getLedgers].max_limit` |
| `getTransactions.maxLimit` | number | The maximum `limit` in one request. | `[service.methods.getTransactions].max_limit` |
| `queryEvents.termBudget` | number | The maximum number of distinct filter terms in one query. Only the node can count a query's terms, so a query over the budget fails with `invalid_params`, with `termsUsed` and `termBudget` in `error.data`. See [queryEvents](https://developers.stellar.org/docs/data/apis/rpc/api-reference/methods/queryEvents). | `[service.methods.queryEvents].term_budget` |
| `queryEvents.maxFilters` | number | The maximum number of filters in one query. | None. The value is always 256. |
| `queryEvents.maxLimit` | number | The maximum `limit` in one request. | `[service.methods.queryEvents].max_limit` |

```json
"methods": ["getEvents", "getFeeStats", "getHealth", "...", "queryEvents", "sendTransaction", "simulateTransaction"],
"limits": {
  "maxBatchSize": 10,
  "getEvents": { "maxLimit": 10000 },
  "getLedgers": { "maxLimit": 20 },
  "getTransactions": { "maxLimit": 200 },
  "queryEvents": { "termBudget": 15, "maxFilters": 256, "maxLimit": 1000 }
},
"retention": { "keeps": "all", "fromLedger": 2 }
```

An SDK can use one `getVersionInfo` call to find if the node serves `queryEvents`, and to check a request against the limits other than the term budget before it sends the request. The legacy engine does not return `methods`. If `methods` is not in the response, call the method and look for the JSON-RPC error `-32601` (method not found).

#### Retention

`retention` has these fields:

| Field | Type | Description | Configuration |
|---|---|---|---|
| `keeps` | string | `"all"` when the node keeps every ledger from `fromLedger`. `"latest"` when the node keeps the most recent `ledgers` ledgers. | `[history].retention_window`: `0` gives `"all"` |
| `fromLedger` | number | The first ledger that the node keeps. Only when `keeps` is `"all"`. | `[history].earliest_ledger`, as fixed at first start |
| `ledgers` | number | The minimum number of ledgers that the node keeps: `retention_window` rounded up to a multiple of 10,000. The node can keep fewer than 10,000 ledgers more. Only when `keeps` is `"latest"`. | `[history].retention_window` |

`retention` gives the ledgers that the node keeps after it has all the data that its configuration sets. During backfill, or before the window is full, the node has fewer ledgers. `getHealth` gives the ledgers that the node has now.

## 2. New method: queryEvents

Only the tiered engine serves `queryEvents`. Compared with `getEvents`, it adds descending order, positional topic filters, and cursors that do not expire. See [queryEvents](https://developers.stellar.org/docs/data/apis/rpc/api-reference/methods/queryEvents) for its parameters, results and errors.
