#!/usr/bin/env bash
# The load of a scaling cell: sdk-core's orcher-bench raising a sustained load
# step by step until run start-to-end p99 passes STOP_AT_P99_MS. Run by
# bench/scale/run.sh, which sets ENGINE_ADDR, PG_URL_ARGS and LOAD_OUT.
#
#   ORCHER_BENCH   the orcher-bench binary (cargo build --release -p orcher-bench
#                  in an sdk-core checkout); default ../sdk-core/target/release
#   SCENARIOS      default throughput-1,throughput-10 (sequential and fan-out
#                  shapes are chosen there)
#   IN_FLIGHT      default 50,100,200,400,800,1600
#   STEP_SECS      default 60
#   WORKER_PROCS   default 4
#   STOP_AT_P99_MS default 1000
set -euo pipefail
BIN="${ORCHER_BENCH:-$(dirname "$0")/../../../sdk-core/target/release/orcher-bench}"
[ -x "$BIN" ] || { echo "orcher-bench not found at $BIN: set ORCHER_BENCH" >&2; exit 1; }
# shellcheck disable=SC2086 # PG_URL_ARGS is a list of --pg URL pairs
exec "$BIN" suite --engine "$ENGINE_ADDR" $PG_URL_ARGS \
    --label "$(basename "$(dirname "$LOAD_OUT")")" --out "$LOAD_OUT" \
    --only "${SCENARIOS:-throughput-1,throughput-10}" \
    --in-flight "${IN_FLIGHT:-50,100,200,400,800,1600}" --secs "${STEP_SECS:-60}" \
    --worker-processes "${WORKER_PROCS:-4}" --stop-at-p99-ms "${STOP_AT_P99_MS:-1000}"
