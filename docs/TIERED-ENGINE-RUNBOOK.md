# Stellar RPC Tiered Storage Engine: Node Operator Runbook

## 1. Overview

Stellar RPC has two storage engines. The default, `legacy`, is designed for short retention windows, such as its default of 7 days. The `tiered` engine can keep any history window, up to full network history from genesis, which is its default. It stores recent ledgers in RocksDB and moves each completed range of 10,000 ledgers into immutable files.

This guide covers running the node in Docker. See the [API changes guide](TIERED-ENGINE-API-CHANGES.md) for how its responses differ from the legacy engine's.

If you ran the beta, start from empty volumes. The on-disk formats have changed since the beta.

---

## 2. Hardware & Infrastructure Requirements

We recommend an AWS `m6i.2xlarge` (8 vCPU, 32 GiB RAM) with every store on four gp3 volumes, and nothing on the instance's local disk:

| Volume | Holds | IOPS | Throughput | Size for full history | Size for 7 days |
|---|---|---|---|---|---|
| small | `catalog`, `hot_wal` | 3,000 | 125 MiB/s | 10 GiB | 10 GiB |
| hot | `hot`, captive core's `storage_path` | 3,000 | 175 MiB/s | 100 GiB | 100 GiB |
| query | `data_path`, which holds `ledgers`, `events`, `events_index` and `txhash_index` | 3,000 | 175 MiB/s | 8 TiB | 50 GiB |
| bin | `txhashes`, `scratch` | 3,000 | 125 MiB/s | 512 GiB | 10 GiB |

The names in the Holds column are the keys that put each store on its volume in [5.1](#51-rpc-configuration).

A full-history node uses about 6.7 TiB of the query volume on its first day. That grows by about 1.4 TiB a year at current network activity.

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

The lake must have a `.config.json` manifest for the same network as your captive-core file, or startup fails. The public data lake has one.

---

## 4. Setup & Installation

Create the four volumes from [2](#2-hardware--infrastructure-requirements) and mount them on the host at `/mnt/small`, `/mnt/hot`, `/mnt/query` and `/mnt/bin`. Then create a directory for the configuration files and pull the container image. The tiered engine needs stellar-rpc 30.1.0-rc.1 or later, so replace `TAG`, here and in [5.3](#53-launch-container), with the tag of such a release from [Docker Hub](https://hub.docker.com/r/stellar/stellar-rpc/tags):

```bash
mkdir -p /srv/rpc/config
docker pull stellar/stellar-rpc:TAG
```

---

## 5. Configuration Guide

The node requires two configuration files, both in `/srv/rpc/config/`:

- **`stellar-rpc.toml`:** Configures the RPC server, its storage, and the backfill source.
- **`captive-core.toml`:** Configures the embedded Stellar Core instance.

### 5.1 RPC Configuration

Put this configuration in `/srv/rpc/config/stellar-rpc.toml`. Every key it leaves out takes its default. The [sample config](../cmd/stellar-rpc/internal/rpcv2/config/rpc-sample-config.toml) documents every key and its default.

**Note:** The tiered engine takes its settings from only two environment variables, `STELLAR_RPC_STORAGE_ENGINE` and `STELLAR_RPC_CONFIG_PATH`. It ignores the ones the legacy engine reads (`ENDPOINT`, `NETWORK_PASSPHRASE`, `CAPTIVE_CORE_CONFIG_PATH` and so on). Set its parameters in this file, or pass them as command-line flags named after their TOML path, such as `--service.endpoint=0.0.0.0:8000`.

Paths in this file are paths inside the container. The `docker run` command in [5.3](#53-launch-container) mounts each volume at the same path as on the host.

```toml
[storage]
# query volume. ledgers, events, events_index and txhash_index go under data_path.
data_path = "/mnt/query/rpc"
# small volume
catalog   = "/mnt/small/catalog"
hot_wal   = "/mnt/small/hot-wal"
# hot volume
hot       = "/mnt/hot/hot"
# bin volume
txhashes  = "/mnt/bin/txhashes"
scratch   = "/mnt/bin/scratch"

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
storage_path         = "/mnt/hot/captive-core"
history_archive_urls = [
  "https://history.stellar.org/prd/core-live/core_live_001",
  "https://history.stellar.org/prd/core-live/core_live_002",
  "https://history.stellar.org/prd/core-live/core_live_003"
]
```

**Retention** defaults to full history. To keep about 7 days instead, add this section, and use the 7-day sizes in [2](#2-hardware--infrastructure-requirements):

```toml
[history]
retention_window = 120960
```

Set store paths before the first start. If you change one after the node has data, the node can no longer find the data already stored there.

### 5.2 Captive Core Configuration

Put a configuration file for [Stellar Core](https://github.com/stellar/stellar-core) in `/srv/rpc/config/captive-core.toml`. If you are already running Stellar RPC with the legacy engine, you can copy your existing Stellar Core configuration file. Otherwise, a sample configuration file for Pubnet is available here:

- [Pubnet Sample Config](https://github.com/stellar/go-stellar-sdk/blob/main/ingest/ledgerbackend/configs/captive-core-pubnet.cfg)

The sample file is not for production use. Its quorum set is only an example. Select the quorum set yourself before you run the node (see [Choosing your quorum set](https://developers.stellar.org/docs/validators/admin-guide/configuring#choosing-your-quorum-set)).

The file must set `NETWORK_PASSPHRASE`. A file copied from a legacy-engine node may not have it. For Pubnet, add:

```toml
NETWORK_PASSPHRASE="Public Global Stellar Network ; September 2015"
```

### 5.3 Launch Container

Once configuration files are in place, run the container:

```bash
docker run -d --name stellar-rpc \
  -v /srv/rpc/config:/config:ro \
  -v /mnt/small:/mnt/small \
  -v /mnt/hot:/mnt/hot \
  -v /mnt/query:/mnt/query \
  -v /mnt/bin:/mnt/bin \
  -p 8000:8000 \
  -p 127.0.0.1:6061:6061 \
  stellar/stellar-rpc:TAG \
  --storage-engine=tiered --config-path /config/stellar-rpc.toml
```

- **Persistent Storage:** Preserve the four volumes across restarts. Wiping them triggers a full backfill.
- **Process Restarts:** The node exits non-zero on fatal errors. Check the logs, then start it again. Backfill progress is saved every 10,000 ledgers, so a restart resumes without losing completed work.

---

## 6. Initial Backfill Phase

On initial startup, the container downloads ledger metadata from the configured data lake and backfills history before serving queries. **Nothing is served until the backfill completes.**

- **Time Until Ready:** About 22 hours for full history and about 40 minutes for 7 days, from the first start until `getHealth` succeeds, on the hardware in [2](#2-hardware--infrastructure-requirements).
- **Port 8000 Status & Health Checks:** Port 8000 remains closed and `getHealth` fails throughout backfill. Do **not** configure liveness probes (or ECS target group checks) on port 8000, as failing health checks will trigger continuous restart loops. Use admin port 6061 for liveness checks (`GET /metrics` returns 200), and use `getHealth` on port 8000 only as a readiness check, with a probe like the one in [6.2](#62-verifying-node-readiness).
- **Admin Port (6061):** Open and serving metrics. `stellar_rpc_ingest_local_latest_ledger` advances only after each backfill pass, so it stays flat for most of the backfill. Track progress with the backfill metrics in [6.1](#61-monitoring-backfill-progress).

### 6.1 Monitoring Backfill Progress

Monitor backfill progress via container logs (`docker logs -f stellar-rpc`), disk usage, or Prometheus metrics.

**Log Signals:**

- `msg="backfill pass starting"` / `msg="backfill pass complete"`: backfill can run more than one pass; the `backfill complete` line below marks the end.
- `msg="chunk frozen"`: another 10,000 ledgers were written to immutable files; reports progress (e.g., `done=X of=Y`) and throughput.
- A line that starts with `msg="backfill complete`, followed by `msg="read server listening"`: port 8000 is open. The node is ready once `getHealth` succeeds (see [6.2](#62-verifying-node-readiness)).

**Disk Growth:** Usage grows mostly on the query volume.

**Prometheus Metrics:** `stellar_rpc_ingest_immutable_ledgers_remaining` counts the ledgers not yet written to immutable files, and `stellar_rpc_ingest_txhash_indexes_remaining` counts the transaction hash indexes not yet built. `stellar_rpc_ingest_storage_build_retries_total` counts failed attempts that were retried. An attempt that keeps failing stops the node, so if this keeps rising, check the logs for the cause.

### 6.2 Verifying Node Readiness

Once `read server listening` appears in logs, verify node health:

```bash
curl -s localhost:8000 -H 'content-type: application/json' -d '{"jsonrpc":"2.0","id":1,"method":"getHealth"}'
```

> [!NOTE]
> `getHealth` returns an error until the node has committed a live ledger since it started and its newest ledger closed less than 30 seconds ago. On pubnet that takes about half an hour after `read server listening` appears. Send traffic to the node only once `getHealth` succeeds.

For a readiness probe, use this command. It exits 0 only when the node is healthy:

```bash
curl -s localhost:8000 -H 'content-type: application/json' -d '{"jsonrpc":"2.0","id":1,"method":"getHealth"}' | grep -q '"status":"healthy"'
```

---

## 7. Monitoring & Operational Alerting

Metrics are exposed via Prometheus on `service.admin_endpoint` at `/metrics` (namespace: `stellar_rpc`). Set alerts in your own monitoring system on the metrics below.

### Key Metrics to Monitor

| Metric Name | Description / Alert Condition |
|---|---|
| `stellar_rpc_ingest_local_latest_ledger` | Newest ledger the node stores. Alert if it stays flat for more than 2 minutes once the node is serving; it is expected to stay flat during backfill. |
| `stellar_rpc_ingest_immutable_ledgers_remaining` | Ledgers not yet written to immutable files. Once the node is serving, it is normally 0, or 10,000 for a few minutes each time 10,000 new ledgers are complete. |
| `stellar_rpc_json_rpc_request_duration_seconds` | Summary of request latency per method and status. |

Also alert on free disk space on every volume. The query volume of a full-history node only grows.

### Critical Error Counters

Alert if any of the following increases:

- `stellar_rpc_storage_integrity_errors_total`: reads found missing, damaged or inconsistent stored data. Its `reason` label says which. Any increase means a fault in the node.
- `stellar_rpc_storage_rocksdb_ops_after_close_total`: requests were still running more than 30 seconds past the longest request time limit, for example on a slow disk.

Also alert if `stellar_rpc_storage_failed_deletions` stays above 0. It counts the deletions that the latest storage cleanup deferred or that failed.

To report errors, open an issue at https://github.com/stellar/stellar-rpc/issues or reach out to SDF through your usual channels.
