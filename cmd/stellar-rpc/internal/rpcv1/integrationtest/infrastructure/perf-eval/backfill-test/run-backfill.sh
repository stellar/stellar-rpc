# Backfill ingestion leg. Concatenated after bootstrap-common.sh in the rendered
# EC2 user-data, so it relies on that file's env, helpers, bootstrap_box, and
# run_leg. It hands off to `runner instantiate`, which builds stellar-rpc and
# times a backfill run against the pubnet datastore. The other half, `runner
# gather`, polls S3 for the result object. With SERVE_AFTER_BACKFILL=true the
# box then keeps serving for the chained blaster leg.
LEG_TITLE="Backfill ingestion"

bootstrap_box
log "installing stellar-core"
./scripts/install-stellar-core.sh
install_native_libs
run_leg ./cmd/stellar-rpc/internal/rpcv1/integrationtest/infrastructure/perf-eval/backfill-test/runner
