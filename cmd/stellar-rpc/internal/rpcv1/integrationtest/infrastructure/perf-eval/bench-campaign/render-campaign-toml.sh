#!/usr/bin/env bash
# Renders a stellar-rpc-benchmarks campaign config from the bench-campaign.yml
# dispatch inputs, plus the launch parameters derived from it (budget, deadline,
# instance type). bench-campaign.yml renders its campaign config through this
# script rather than inline, so the phase matrix, the wall-clock estimate and
# every rejection are exercisable on a laptop:
#
#   PHASE=1 INGEST=both QUERY=no MACHINE=2x ./render-campaign-toml.sh
#
# Env in: PHASE INGEST QUERY RUNS WORKERS MACHINE TARGET_REF HOT_NUM_LEDGERS
# RUN_NAME BENCHMARKS_REF DATASET_SET, with PUBLISH_URI / INPUTS_PREFIX /
# CAPACITY_MINUTES / SETUP_MARGIN_MINUTES / QUERY_LEG_DURATION_SECONDS /
# NOW_EPOCH available as overrides for tests.
# BENCHMARKS_REF produces no output key: it is validated here and consumed by the
# workflow's launch job straight from the dispatch input.
# Out: key=value lines appended to $GITHUB_OUTPUT (stdout when unset); the
# human-readable estimate goes to stderr so it never lands in the outputs.
#
# Also runs on developer macOS, i.e. bash 3.2: no associative arrays, no
# `base64 -w0`.
set -euo pipefail

die() {
  echo "::error::$*" >&2
  exit 1
}

# Empty string is not an integer, which is what the WORKERS default relies on.
is_uint() {
  case "${1:-}" in
    '' | *[!0-9]*) return 1 ;;
    *) return 0 ;;
  esac
}

# require_uint <name> <value> <min> <max>
require_uint() {
  is_uint "$2" || die "$1 must be an integer, got '$2'"
  if [ "$2" -lt "$3" ] || [ "$2" -gt "$4" ]; then
    die "$1 must be between $3 and $4, got '$2'"
  fi
}

# GNU date wants -d @epoch, BSD date wants -r epoch.
fmt_epoch() {
  date -u -r "$1" +%FT%TZ 2>/dev/null || date -u -d "@$1" +%FT%TZ 2>/dev/null || echo "epoch $1"
}

PHASE="${PHASE:-}"
INGEST="${INGEST:-both}"
QUERY="${QUERY:-no}"
RUNS="${RUNS:-1}"
WORKERS="${WORKERS:-}"
MACHINE="${MACHINE:-2x}"
TARGET_REF="${TARGET_REF:-main}"
HOT_NUM_LEDGERS="${HOT_NUM_LEDGERS:-0}"
RUN_NAME="${RUN_NAME:-}"
BENCHMARKS_REF="${BENCHMARKS_REF:-main}"
# The synthetic dataset set. Both hold every profile, generated from the same
# core meta config except for diagnostic events:
#   c1 = ENABLE_SOROBAN_DIAGNOSTIC_EVENTS + EMIT_CLASSIC_EVENTS +
#        EMIT_SOROBAN_TRANSACTION_META_EXT_V1
#   c2 = c1 without ENABLE_SOROBAN_DIAGNOSTIC_EVENTS
DATASET_SET="${DATASET_SET:-c1}"

PUBLISH_URI="${PUBLISH_URI:-s3://stellar-rpc-bench/results}"
case "$DATASET_SET" in
  c1 | c2) ;;
  *) die "dataset_set must be c1|c2, got '$DATASET_SET'" ;;
esac
INPUTS_PREFIX="${INPUTS_PREFIX:-s3://stellar-rpc-bench/inputs/synthetic-ledgers/2026-10-apply-load-20k-${DATASET_SET}}"
# 21 h: four 5.3 h poller windows, the most the relay chain can cover.
CAPACITY_MINUTES="${CAPACITY_MINUTES:-1260}"
# Toolchain install, build, dataset sync, cold ingest legs, bundle upload.
SETUP_MARGIN_MINUTES="${SETUP_MARGIN_MINUTES:-120}"
NOW_EPOCH="${NOW_EPOCH:-$(date +%s)}"

# How long one `bench query` leg holds each rate of its ladder. This script
# renders no query_duration, so the legs run at the runner's default of 60s
# (DefaultQueryDuration in runner/internal/config/config.go). The override
# exists so the estimate can follow that default if it moves.
QUERY_LEG_DURATION_SECONDS="${QUERY_LEG_DURATION_SECONDS:-60}"
# The query grid the runner builds (runner/internal/plan/plan.go): one leg per
# dataset, per run, per tier (cold and hot), per query type, and the four types
# are ledgers, txpage, txhash and events.
query_type_count=4
# The rate ladders come from docs/targets.json in stellar-rpc-benchmarks:
# ledgers, txpage and events sweep three rates, and txhash sweeps the union of
# its SLA and end-to-end ladders, whose size depends on the profile.
non_txhash_rate_steps=9
# A leg's time outside its paced windows: corpus build, page-cache eviction or
# warmup, measured at ~1-15 s per leg on the phase 3b e2e runs.
query_leg_overhead_secs=15
# A hot leg opens the hot DB once per leg, and that open grows with the
# ledgers it holds.
max_hot_open_ms_per_ledger=61

# profile_txhash_rate_steps <dataset> prints how many rates its txhash leg sweeps.
profile_txhash_rate_steps() {
  case "${1%-*}" in
    sac) echo 6 ;;
    custom_token) echo 4 ;;
    soroswap) echo 3 ;;
    *) echo 6 ;;
  esac
}

# profile_hot_open_ms_per_ledger <dataset> prints its hot-DB open cost per
# ledger in ms, measured on the phase 3b e2e runs at f0509550.
profile_hot_open_ms_per_ledger() {
  case "${1%-*}" in
    sac) echo 61 ;;
    custom_token) echo 28 ;;
    soroswap) echo 33 ;;
    *) echo "$max_hot_open_ms_per_ledger" ;;
  esac
}

case "$INGEST" in
  both | cold | hot | none) ;;
  *) die "ingest must be one of both|cold|hot|none, got '$INGEST'" ;;
esac
case "$QUERY" in
  yes | no) ;;
  *) die "query must be yes|no, got '$QUERY'" ;;
esac
case "$MACHINE" in
  2x | 2x-ebs) instance_type=m6id.2xlarge; default_workers=8 ;;
  8x | 8x-ebs) instance_type=c6id.8xlarge; default_workers=32 ;;
  *) die "machine must be 2x|8x|2x-ebs|8x-ebs, got '$MACHINE'" ;;
esac
# 2x-ebs and 8x-ebs are the 2x and 8x boxes with the stores on gp3 volumes laid
# out like a production node: one volume per data_volumes entry
# (name:GiB:IOPS:MiB/s), mounted at /mnt/<name>, which the [storage] table
# below points the stores at. The source packs and results stay on the NVMe
# instance store, so only the stores' own I/O lands on the volumes. The box
# tells the volumes apart by size, so the sizes must stay distinct.
data_volumes=""
case "$MACHINE" in
  2x-ebs) data_volumes="small:20:3000:125 hot:300:3000:175 query:400:3000:175 bin:100:3000:125" ;;
  8x-ebs) data_volumes="small:20:3000:125 hot:300:5000:420 query:400:5500:450 bin:100:8000:390" ;;
esac

# Phase = the pacing campaign each dataset was generated for. The profile names
# are the dataset names and the S3 directory names under INPUTS_PREFIX.
case "$PHASE" in
  1) close_interval=2s;    interval_ms=2000; profiles="sac-6000 custom_token-4000 soroswap-1500" ;;
  2) close_interval=1s;    interval_ms=1000; profiles="sac-5000 custom_token-4000 soroswap-1500" ;;
  3) close_interval=600ms; interval_ms=600;  profiles="sac-6000 custom_token-3600 soroswap-1800" ;;
  3b) close_interval=900ms; interval_ms=900;  profiles="sac-9000 custom_token-5400 soroswap-2700" ;;
  *) die "phase must be 1|2|3|3b, got '$PHASE'" ;;
esac
# Measured on the phase 3b C1 e2e run: the m6id.2xlarge box has neither the disk
# nor the memory for the 3b profiles.
if [ "$PHASE" = 3b ] && [ "$MACHINE" = 2x ]; then
  die "phase 3b does not fit machine=2x (m6id.2xlarge): it needs ~470 GiB of disk" \
    "(214 GiB golden + ~106 GB cold stores + ~150 GB hot DBs at 10k ledgers) against ~441 GiB of NVMe," \
    "and the sac-9000 cold ingest peaks at 41.5 GB RSS against 32 GiB of RAM; dispatch with machine=8x"
fi
if [ "$PHASE" = 3b ] && [ "$MACHINE" = 2x-ebs ]; then
  die "phase 3b does not fit machine=2x-ebs (m6id.2xlarge): the sac-9000 cold ingest peaks at 41.5 GB RSS" \
    "against 32 GiB of RAM; dispatch with machine=8x-ebs"
fi

require_uint runs "$RUNS" 1 20
require_uint query_leg_duration_seconds "$QUERY_LEG_DURATION_SECONDS" 1 3600
# A campaign runs chunk 1 only, so a cap above the 10,000-ledger chunk is a typo.
require_uint hot_num_ledgers "$HOT_NUM_LEDGERS" 0 10000
if [ -n "$WORKERS" ]; then
  require_uint workers "$WORKERS" 1 128
  workers="$WORKERS"
else
  workers="$default_workers"
fi

if [ "$INGEST" = none ] && [ "$QUERY" = no ]; then
  die "ingest=none with query=no is an empty campaign; pick an ingest mode or set query=yes"
fi
# Both query suites read a database this campaign builds: the hot legs read the
# hot DB the hot ingest leaves behind, and the cold legs read the cold store the
# cold ingest builds (the golden dataset's banked cold tree is not read — it was
# frozen by an older binary, and #932 changed the cold-index format under it).
# Without both ingests a query leg fails on the box — after the toolchain
# install, the build and the dataset sync, an hour into a paid run. Fail here
# instead.
if [ "$QUERY" = yes ] && [ "$INGEST" != both ]; then
  die "query=yes needs both databases: use ingest=both (cold legs read the cold ingest's store, hot legs the hot ingest's DB), got ingest=$INGEST"
fi

# A leading `-` is rejected everywhere below: these values are passed as
# arguments to commands on the box (`git checkout "$ref"`, the runner CLI, the
# instance Name tag), where a value like `-f` is read as an option instead of a
# name and the campaign silently runs the wrong thing.
campaign_name="${RUN_NAME:-phase${PHASE}-${MACHINE}}"
case "$campaign_name" in
  -*) die "run_name must not start with '-' (it is read as a command option), got '$campaign_name'" ;;
  *[!A-Za-z0-9._-]*) die "run_name must match [A-Za-z0-9._-]+ (the runner rejects anything else), got '$campaign_name'" ;;
esac
# The ref is interpolated into the TOML, so keep it to git-ref characters.
case "$TARGET_REF" in
  -*) die "ref must not start with '-' (it is read as a command option), got '$TARGET_REF'" ;;
  *[!A-Za-z0-9._/-]*) die "ref must match [A-Za-z0-9._/-]+, got '$TARGET_REF'" ;;
esac
# The benchmarks ref never reaches the TOML: it is interpolated into the box
# user-data, which runs as root, so it is gated here rather than only quoted.
case "$BENCHMARKS_REF" in
  -*) die "benchmarks_ref must not start with '-' (it is read as a command option), got '$BENCHMARKS_REF'" ;;
  *[!A-Za-z0-9._/-]*) die "benchmarks_ref must match [A-Za-z0-9._/-]+, got '$BENCHMARKS_REF'" ;;
esac

# Two parts of the campaign run at a rate the campaign chooses, so their wall
# clock is known here. The hot ingest legs replay `ledgers` ledgers at the phase
# close interval, one leg per dataset per run. The query legs each hold a fixed
# arrival rate for a fixed duration, once per rate on the ladder, plus a
# per-leg overhead and, on a hot leg, a DB open that grows with the hot
# ledgers. The cold ingest legs run as fast as the box allows, so they stay in the setup margin
# together with the toolchain install, the build and the dataset sync.
dataset_count=0
for _p in $profiles; do
  dataset_count=$((dataset_count + 1))
done

if [ "$HOT_NUM_LEDGERS" -gt 0 ]; then
  ledgers="$HOT_NUM_LEDGERS"
else
  ledgers=10000
fi

if [ "$INGEST" = hot ] || [ "$INGEST" = both ]; then
  hot_secs=$(((dataset_count * RUNS * ledgers * interval_ms + 999) / 1000))
else
  hot_secs=0
fi

query_legs=0
query_secs=0
if [ "$QUERY" = yes ]; then
  for _p in $profiles; do
    rate_steps=$((non_txhash_rate_steps + $(profile_txhash_rate_steps "$_p")))
    paced_secs=$((rate_steps * QUERY_LEG_DURATION_SECONDS))
    hot_open_secs=$(((query_type_count * ledgers * $(profile_hot_open_ms_per_ledger "$_p") + 999) / 1000))
    cold_tier_secs=$((paced_secs + query_type_count * query_leg_overhead_secs))
    hot_tier_secs=$((paced_secs + query_type_count * query_leg_overhead_secs + hot_open_secs))
    query_secs=$((query_secs + RUNS * (cold_tier_secs + hot_tier_secs)))
    query_legs=$((query_legs + RUNS * 2 * query_type_count))
  done
fi
budget_minutes=$(((hot_secs + query_secs + 59) / 60 + SETUP_MARGIN_MINUTES))

if [ "$budget_minutes" -gt "$CAPACITY_MINUTES" ]; then
  hint="shrink runs (${RUNS}), cap hot_num_ledgers (${HOT_NUM_LEDGERS}), or split the phase into separate dispatches"
  if [ "$QUERY" = yes ]; then
    hint="$hint; the ${query_legs} query legs (${QUERY_LEG_DURATION_SECONDS}s per rate) cost ~$((query_secs / 60))m of it, so query=no is the other lever"
  fi
  die "estimated budget ${budget_minutes}m exceeds the ${CAPACITY_MINUTES}m relay-chain ceiling;" "$hint"
fi

# The deadline gives a still-progressing campaign 50% over its estimate, capped
# at what the relay chain can cover.
deadline_minutes=$(((budget_minutes * 3 + 1) / 2))
[ "$deadline_minutes" -le "$CAPACITY_MINUTES" ] || deadline_minutes="$CAPACITY_MINUTES"
deadline_epoch=$((NOW_EPOCH + deadline_minutes * 60))
# The box outlives the relay chain so a stuck run still uploads its log.
self_terminate_minutes=$((deadline_minutes + 30))

query_bool=false
[ "$QUERY" = yes ] && query_bool=true

toml_file="$(mktemp "${TMPDIR:-/tmp}/campaign-XXXXXX")"
{
  printf 'name = "%s"\n' "$campaign_name"
  printf 'ref = "%s"\n' "$TARGET_REF"
  printf 'ingest = "%s"\n' "$INGEST"
  printf 'query = %s\n' "$query_bool"
  printf 'close_interval = "%s"\n' "$close_interval"
  printf 'runs = %s\n' "$RUNS"
  printf 'workers = %s\n' "$workers"
  printf 'hot_num_ledgers = %s\n' "$HOT_NUM_LEDGERS"
  printf 'publish_uri = "%s"\n' "$PUBLISH_URI"
  if [ -n "$data_volumes" ]; then
    printf '\n[storage]\n'
    printf '%s = "/mnt/small"\n' catalog hot_wal
    printf '%s = "/mnt/hot"\n' hot
    printf '%s = "/mnt/query"\n' ledgers events events_index txhash_index
    printf '%s = "/mnt/bin"\n' txhashes scratch
  fi
  for profile in $profiles; do
    printf '\n[[dataset]]\n'
    printf 'name = "%s"\n' "$profile"
    printf 'kind = "packs-s3"\n'
    printf 'location = "%s/%s/packs-v4/cold"\n' "$INPUTS_PREFIX" "$profile"
    printf 'chunks = [1]\n'
  done
} > "$toml_file"

{
  echo "toml_b64=$(base64 < "$toml_file" | tr -d '\n')"
  echo "budget_minutes=$budget_minutes"
  echo "deadline_epoch=$deadline_epoch"
  echo "render_epoch=$NOW_EPOCH"
  echo "instance_type=$instance_type"
  echo "data_volumes=$data_volumes"
  echo "workers=$workers"
  echo "self_terminate_minutes=$self_terminate_minutes"
  echo "campaign_name=$campaign_name"
} >> "${GITHUB_OUTPUT:-/dev/stdout}"

{
  echo "campaign $campaign_name: phase $PHASE (close_interval $close_interval), ingest=$INGEST query=$QUERY"
  echo "datasets: $profiles (set $DATASET_SET, $INPUTS_PREFIX)"
  # The runner keys its dataset cache by name only, and both sets use the same
  # names, so a reused box would serve the other set's packs without a word.
  echo "note: the runner reuses \$BENCH_ROOT/golden/<name>/ whatever set filled it; on a box that ran the other set, rm -rf those dirs first"
  echo "machine $MACHINE = $instance_type, workers $workers, runs $RUNS, hot_num_ledgers $HOT_NUM_LEDGERS"
  echo "paced hot legs ~$((hot_secs / 60))m; ${query_legs} query legs ~$((query_secs / 60))m; budget ${budget_minutes}m of ${CAPACITY_MINUTES}m capacity"
  echo "deadline $(fmt_epoch "$deadline_epoch") (${deadline_minutes}m); box self-terminates after ${self_terminate_minutes}m"
  echo "rendered config: $toml_file"
} >&2
