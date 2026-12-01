# Stellar RPC Archive Node (Beta): Node Operator Runbook

## 1. Overview

The Stellar RPC Archive Node maintains full network history from genesis, whereas standard RPC nodes are optimized for short retention windows (e.g., 7 days). To support full history efficiently, the archive node uses a hybrid storage architecture combining RocksDB for recent hot data and immutable flat files for historical cold data.

The archive node is currently in beta, so details in this guide may change before the full release.

This guide covers running the node. See the [API changes guide](API-CHANGES-BETA.md) for endpoint differences.

### Storage Engine

The node groups ledgers into chunks of 10,000 (~15–17 hours). Data moves through a two-tier storage system:

- **Hot Tier (RocksDB):** Stores live incoming ledgers and serves queries for recent data.
- **Cold Tier (Flat Files):** When a chunk is complete, its data is packed from RocksDB into immutable flat files and then pruned from RocksDB.

---

## 2. Hardware & Infrastructure Requirements

| Resource | Minimum Specification | Operational Notes |
|---|---|---|
| CPU | 8 vCPU | |
| RAM | 32 GB | |
| Storage Volume | 7 TB initial | Grows by ~1.1 TB per year at current network activity rates. |
| Storage Type | Local, direct-attached NVMe | Network storage (e.g., AWS EBS, GCP Persistent Disk) is **NOT** tested. |

---

## 3. Data Lake Access for Backfill

During initial startup, the node downloads historical ledgers from an external ledger data lake. You have two options for your data lake source:

### Option 1: Public Data Lake

Use the public AWS Open Data bucket:

- **Pubnet Bucket:** `s3://aws-public-blockchain/v1.1/stellar/ledgers/pubnet`

See the [Galexie data lake providers](https://developers.stellar.org/docs/data/indexers/build-your-own/galexie/providers) page for the full list.

### Option 2: Self-Hosted Data Lake

Build and host your own data lake using Galexie.

- [Galexie Admin Guide](https://developers.stellar.org/docs/data/indexers/build-your-own/galexie)

The public AWS Open Data bucket supports anonymous access and requires no AWS credentials or IAM permissions. If using a self-hosted private data lake, configure access via IAM instance roles, mounted cloud credential files, or the standard AWS or Google Cloud credential environment variables.

---

## 4. Setup & Installation

Create local host directories to hold the configuration files and network data, respectively. Then, pull the container image. Put `/srv/rpc-archive` on the 7 TB NVMe volume:

```bash
mkdir -p /srv/rpc-archive/config /srv/rpc-archive/data
docker pull stellar/unsafe-stellar-rpc:archive-node-beta
```

---

## 5. Configuration Guide

The archive node requires two primary configuration files:

- **`rpc-archive.toml`:** Configures the RPC server settings, storage, and backfill sources.
- **`captive-core.toml`:** Configures the embedded Stellar Core instance.

These will go in the `/srv/rpc-archive/config/` folder.

**Upgrading an existing rpcv1 node:** an rpcv1 config converts to rpcv2 in one of two ways.

- `stellar-rpc upgrade config.toml` rewrites the file as an rpcv2 config and keeps the original as `config.toml.old`. It refuses to overwrite an existing `.old` unless given `--force`, and refuses a symlinked file, such as a mounted Kubernetes ConfigMap.
- `--storage-engine=tiered --upgrade-config` (or `STELLAR_RPC_UPGRADE_CONFIG=true`) converts the file in memory at each start and leaves it unchanged, so it works with read-only mounts. It logs the converted config: commit that to your ConfigMap or repository, then drop the flag.

Both read the rpcv1 config file and rpcv1's environment variables. rpcv1 command-line flags are not read; move them into the file first. `upgrade` reads the environment of the shell it runs in, so run it where the service's variables are set, or check the result against them. The conversion:

- keeps rpcv1's retention: `[history].retention_window` is always written, 120960 (seven days) unless the rpcv1 config set another value;
- puts the rpcv2 data in a `data/` directory next to rpcv1's `DB_PATH`, and leaves rpcv1's data untouched;
- turns `NETWORK` or a well-known `NETWORK_PASSPHRASE` into `[captive_core].network`, and fails on any other passphrase;
- on mainnet with no `[datastore_config]`, adds the public AWS data lake (`aws-public-blockchain/v1.1/stellar/ledgers/pubnet`) as `[backfill.datastore]`, so backfill downloads history instead of replaying it. Testnet's public lake moves on every reset, so add it by hand;
- warns about each rpcv1 setting rpcv2 has no place for, and leaves it out.
- writes only what the rpcv1 config set. A config made by rpcv1's `gen-config-file` sets every key, so it also pins the generating machine's CPU-sized values and rpcv1's page sizes; trim those first to take rpcv2's defaults.

The first rpcv2 start backfills into the new store before it is ready. To go back to rpcv1, restore the rpcv1 config and drop `--storage-engine=tiered`.

### 5.1 RPC Configuration (`/srv/rpc-archive/config/rpc-archive.toml`)

**Note:** The RPC server doesn't take its settings from environment variables, including the ones standard Stellar RPC uses (`ENDPOINT`, `NETWORK_PASSPHRASE`, `CAPTIVE_CORE_CONFIG_PATH` and so on). Set its parameters in `rpc-archive.toml`, or pass them as command-line flags named after their TOML path, such as `--service.endpoint=0.0.0.0:8000`.

Copy this minimal configuration into `rpc-archive.toml` to get started. Every key it leaves out takes its default. [`rpc-v2-sample-config.toml`](https://github.com/stellar/stellar-rpc/blob/archive-node-beta/cmd/stellar-rpc/rpcv2/rpc-v2-sample-config.toml) documents every key and its default.

Paths in this file are paths inside the container (see the `-v` mounts in [5.3](#53-launch-container)).

```toml
[storage]
# Data directory for RocksDB, flat files, and Captive Core scratch space. Must be on NVMe.
data_path = "/data"

[service]
endpoint       = "0.0.0.0:8000"  # JSON-RPC endpoint (Binds 0.0.0.0 for Docker forwarding)
admin_endpoint = "0.0.0.0:6061"  # Prometheus metrics & pprof (Internal only - DO NOT EXPOSE TO INTERNET)

[backfill.datastore]
type = "S3"                     # "S3" or "GCS"

[backfill.datastore.params]
destination_bucket_path = "aws-public-blockchain/v1.1/stellar/ledgers/pubnet"
region                  = "us-east-2" # AWS region hosting the public data lake bucket

[captive_core]
config_path          = "/config/captive-core.toml"
history_archive_urls = [
  "https://history.stellar.org/prd/core-live/core_live_001",
  "https://history.stellar.org/prd/core-live/core_live_002",
  "https://history.stellar.org/prd/core-live/core_live_003"
]
```

**Retention** defaults to full history. Leave the `[history]` section at its defaults.

**Splitting storage across disks (optional):** By default, the node keeps all of its data under `data_path`. If a single NVMe volume is too small for full history, you can put one of the two large stores (`ledgers` or `events`) on a second NVMe volume. The stores are:

| Store key | Default path | What it holds |
|---|---|---|
| `catalog` | `{data_path}/catalog/rocksdb` | The node's record of which chunks it holds and their state (small) |
| `ledgers` | `{data_path}/ledgers` | Ledger data for completed chunks (large) |
| `events` | `{data_path}/events/data` | Event data for completed chunks (large) |
| `events_index` | `{data_path}/events/index` | Indexes for event queries |
| `txhashes` | `{data_path}/txhash/raw` | Temporary files used to build the transaction-hash indexes |
| `txhash_index` | `{data_path}/txhash/index` | Indexes for looking up transactions by hash |
| `hot` | `{data_path}/hot` | The hot tier: one RocksDB database per chunk not yet moved to flat files, all but its write-ahead log |
| `hot_wal` | `{data_path}/hot-wal` | The hot databases' write-ahead log, which every ledger commit waits on |
| `scratch` | `{data_path}/scratch` | Temporary files used while moving chunks to flat files |

To put a store on a different volume, set its key inside `[storage]`. Mount that volume into the container with another `-v` flag, and use the container path in the key.

For example, with a second NVMe volume mounted on the host at `/mnt/nvme2`, this `[storage]` section puts `ledgers` on it and keeps `events` and everything else under `/data`:

```toml
[storage]
data_path = "/data"
ledgers          = "/data2/ledgers"
```

Add one flag to the `docker run` command in [5.3](#53-launch-container) to mount the volume at `/data2`:

```bash
  -v /mnt/nvme2/rpc-archive:/data2 \
```

Set store paths before the first start. If you change one after the node has data, the node can no longer find the data already stored there.

### 5.2 Captive Core Configuration (`/srv/rpc-archive/config/captive-core.toml`)

You should create a configuration file for [Stellar Core](https://github.com/stellar/stellar-core). If you are already running standard Stellar RPC, you can copy your existing Stellar Core configuration file. Otherwise, a sample configuration file for Pubnet is available here:

- [Pubnet Sample Config](https://github.com/stellar/go-stellar-sdk/blob/main/ingest/ledgerbackend/configs/captive-core-pubnet.cfg)

The sample file is not for production use. Its quorum set is only an example. Select the quorum set yourself before you run the node (see [Choosing your quorum set](https://developers.stellar.org/docs/validators/admin-guide/configuring#choosing-your-quorum-set)).

The file must set `NETWORK_PASSPHRASE`. A file copied from standard Stellar RPC may not have it. For Pubnet, add:

```toml
NETWORK_PASSPHRASE="Public Global Stellar Network ; September 2015"
```

### 5.3 Launch Container

Once configuration files are in place, run the container:

```bash
docker run -d --name stellar-rpc-v2 \
  -v /srv/rpc-archive/config:/config:ro \
  -v /srv/rpc-archive/data:/data \
  -p 8000:8000 \
  -p 127.0.0.1:6061:6061 \
  stellar/unsafe-stellar-rpc:archive-node-beta \
  --config /config/rpc-archive.toml
```

- **Persistent Storage:** Preserve `/srv/rpc-archive/data` across restarts. Wiping it triggers a full backfill.
- **Process Restarts:** The node exits non-zero on fatal errors. Check the logs, then start it again. Backfill progress is persisted per 10,000-ledger chunk, so a restart resumes without losing completed work.

---

## 6. Initial Backfill Phase

On initial startup, the container downloads ledger metadata from the configured data lake and backfills history before serving queries. **Nothing is served until the backfill completes.**

- **Estimated Duration:** 24 to 48 hours depending on network bandwidth and disk IOPS.
- **Port 8000 Status & Health Checks:** Port 8000 remains closed and `getHealth` fails throughout backfill. Do **not** configure liveness probes (or ECS target group checks) on port 8000, as failing health checks will trigger continuous restart loops. Use admin port 6061 for liveness checks (`GET /metrics` returns 200), and use `getHealth` on port 8000 only as a readiness check, with a probe like the one in [6.2](#62-verifying-node-readiness).
- **Admin Port (6061):** Open and serving metrics. `soroban_rpc_fullhistory_streaming_last_committed_ledger` stays flat for most of the backfill, so track progress with the backfill gauges in [6.1](#61-monitoring-backfill-progress).

### 6.1 Monitoring Backfill Progress

Monitor backfill progress via container logs (`docker logs -f stellar-rpc-v2`), disk capacity, or Prometheus metrics.

**Log Signals:**

- `msg="backfill pass starting"` / `msg="backfill pass complete"`: backfill can run more than one pass; the `backfill complete` line below marks the end.
- `msg="chunk frozen"`: a chunk was written to flat files; reports progress (e.g., `done=X of=Y`) and throughput
- A line that starts with `msg="backfill complete`, followed by `msg="read server listening"`: port 8000 is open. The node is ready once `getHealth` succeeds (see [6.2](#62-verifying-node-readiness)).

**Disk Growth:** Capacity increases primarily inside `events/` and `ledgers/` under your data directory.

**Prometheus Metrics:** Track progress via `soroban_rpc_fullhistory_streaming_backfill_chunks_planned` and `soroban_rpc_fullhistory_streaming_backfill_chunks_completed`. `soroban_rpc_fullhistory_streaming_backfill_task_retries_total` counts backfill tasks that failed and were retried. A task that keeps failing stops the node, so if this keeps rising, check the logs for the cause.

### 6.2 Verifying Node Readiness

Once `read server listening` appears in logs, verify node health:

```bash
curl -s localhost:8000 -H 'content-type: application/json' -d '{"jsonrpc":"2.0","id":1,"method":"getHealth"}'
```

> [!NOTE]
> `getHealth` returns an error until the node has committed a live ledger since it started and its newest ledger closed less than 30 seconds ago. That can take a while after `read server listening` appears. Send traffic to the node only once `getHealth` succeeds.

For a readiness probe, use this command. It exits 0 only when the node is healthy:

```bash
curl -s localhost:8000 -H 'content-type: application/json' -d '{"jsonrpc":"2.0","id":1,"method":"getHealth"}' | grep -q '"status":"healthy"'
```

---

## 7. Monitoring & Operational Alerting

Metrics are exposed via Prometheus on `service.admin_endpoint` at `/metrics` (namespace: `soroban_rpc`). Set alerts in your own monitoring system on the metrics below.

### Key Metrics to Monitor

| Metric Name | Description / Alert Condition |
|---|---|
| `soroban_rpc_fullhistory_streaming_last_committed_ledger` | Newest ledger the node can serve. Alert if it stays flat for more than 2 minutes once the node is serving; it is expected to stay flat during backfill. |
| `soroban_rpc_fullhistory_streaming_retention_floor_ledger` | Lowest ledger the retention policy allows. Expected: 2 for full history. It does not show whether the node holds that ledger or is ready to serve. |
| `soroban_rpc_fullhistory_streaming_live_hot_chunks` | Hot-tier chunk databases on disk. Expected: 1 (briefly 2 while a completed chunk is moved to flat files). |
| `soroban_rpc_json_rpc_request_duration_seconds` | Summary of request latency per method and status code. |

Also alert on free disk space on every volume that holds a store. The node's data only grows.

### Critical Error Counters

Alert if any of the following increases. Any increase means a fault in the node.

- `soroban_rpc_fullhistory_streaming_failed_destroys_total`
- `soroban_rpc_fullhistory_streaming_tx_index_inconsistencies_total`
- `soroban_rpc_fullhistory_streaming_store_ops_after_deferred_close_total`
- `soroban_rpc_fullhistory_streaming_unavailable_chunk_resolves_total`
- `soroban_rpc_fullhistory_streaming_missing_cold_pack_opens_total`

To report errors, open an issue at https://github.com/stellar/stellar-rpc/issues or reach out to SDF through your usual channels.
