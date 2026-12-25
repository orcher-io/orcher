#!/usr/bin/env bash
#
# Upgrade a running deployment from the previous release to this build one
# engine at a time, then roll it back the same way, with workflows running
# throughout.
#
# Every release so far was checked to upgrade by hand, if at all. What breaks
# in a rolling upgrade is what no single-version test sees: a schema the old
# engines still run on after the new migrations, an engine of one version
# relaying to one of the other, shards handed between them, an old engine
# meeting a schema a newer one migrated (which is what a rollback is). So this
# runs two clustered engines of the previous release, migrates the database
# to this build's schema under them, replaces each with this build, then puts
# the previous release back on each. Each replacement happens while a batch of
# workflows runs through the other engine; every batch must finish, each task
# exactly once (the Rust SDK's stress harness checks both).
#
#   UPGRADE_OLD_BIN    directory with the previous release's orchestrator and
#                      orcher-migrate (required)
#   UPGRADE_NEW_BIN    directory with this build's (default: target/debug)
#   UPGRADE_STRESS_BIN the stress harness, sdk-rust's `orcher-contract`
#                      package, bin `stress` (required)
#   UPGRADE_CRON_BIN   starts a workflow with a cron schedule, this repo's
#                      `cron_start` example (default: in UPGRADE_NEW_BIN's
#                      examples)
#   UPGRADE_DATABASE_URL  a database to create afresh (dropped first)
#
# Ports are below Linux's ephemeral range and not the defaults, as in
# contract-suite.sh.

set -uo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OLD_BIN="${UPGRADE_OLD_BIN:?set UPGRADE_OLD_BIN to the binaries of the previous release}"
NEW_BIN="${UPGRADE_NEW_BIN:-${CARGO_TARGET_DIR:-$REPO_ROOT/target}/debug}"
STRESS="${UPGRADE_STRESS_BIN:?set UPGRADE_STRESS_BIN to the stress harness of sdk-rust}"
CRON_START="${UPGRADE_CRON_BIN:-$NEW_BIN/examples/cron_start}"
: "${UPGRADE_DATABASE_URL:=postgresql://${USER}@localhost:5432/orcher_upgrade}"
COUNT="${UPGRADE_COUNT:-60}"
FAN_OUT="${UPGRADE_FAN_OUT:-2}"
DEADLINE="${UPGRADE_DEADLINE_SECS:-90}"
LOG_DIR="${UPGRADE_LOG_DIR:-/tmp/orcher-upgrade}"
GRPC_BASE=7261
HTTP_BASE=8211
METRICS_BASE=9471

for bin in "$OLD_BIN/orchestrator" "$OLD_BIN/orcher-migrate" "$NEW_BIN/orchestrator" \
  "$NEW_BIN/orcher-migrate" "$STRESS" "$CRON_START"; do
  [ -x "$bin" ] || { echo "upgrade-test: $bin is missing or not executable" >&2; exit 2; }
done

rm -rf "$LOG_DIR"
mkdir -p "$LOG_DIR"
declare -a PIDS=("" "")
declare -a VERSIONS=("" "")

say() { echo "upgrade-test: $*"; }

cleanup() {
  local pid
  for pid in "${PIDS[@]}" ${BATCH_PID:-}; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null
  done
  wait 2>/dev/null
}
trap cleanup EXIT INT TERM

fail() {
  say "FAIL: $*"
  local log
  for log in "$LOG_DIR"/*.log; do
    echo "----- $(basename "$log") (last 40 lines)"
    tail -n 40 "$log"
  done
  exit 1
}

version_of() { "$1/orchestrator" --version 2>/dev/null | awk '{print $NF}'; }

# The database starts empty, as a new deployment's does.
admin_url="${UPGRADE_DATABASE_URL%/*}/postgres"
database="${UPGRADE_DATABASE_URL##*/}"
psql "$admin_url" -qtAc "DROP DATABASE IF EXISTS \"$database\" WITH (FORCE)" >/dev/null \
  && psql "$admin_url" -qtAc "CREATE DATABASE \"$database\"" >/dev/null \
  || fail "could not create $database"

migrate() {
  DATABASE_URL="$UPGRADE_DATABASE_URL" "$1/orcher-migrate" run >>"$LOG_DIR/migrate.log" 2>&1 \
    || fail "orcher-migrate from $1 failed"
}

start_engine() { # start_engine BIN INDEX
  local bin=$1 i=$2
  DATABASE_URL="$UPGRADE_DATABASE_URL" \
  GRPC_BIND_ADDR="127.0.0.1:$((GRPC_BASE + i))" \
  HTTP_BIND_ADDR="127.0.0.1:$((HTTP_BASE + i))" \
  METRICS_BIND_ADDR="127.0.0.1:$((METRICS_BASE + i))" \
  ORCHER_CLUSTER_ENABLED=true \
  ORCHER_NODE_ID="upgrade-$i" \
  ORCHER_ADVERTISE_ADDR="127.0.0.1:$((GRPC_BASE + i))" \
  ORCHER_CLUSTER_HEARTBEAT_SECS=2 \
  ORCHER_PG_MAX_CONNECTIONS=20 \
  ORCHER_PG_MIN_CONNECTIONS=2 \
    "$bin/orchestrator" >>"$LOG_DIR/engine-$i.log" 2>&1 &
  PIDS[i]=$!
  VERSIONS[i]=$(version_of "$bin")
  local _
  for _ in $(seq 1 120); do
    curl -fs "http://127.0.0.1:$((HTTP_BASE + i))/health/ready" >/dev/null && {
      say "engine $i is ready on ${VERSIONS[i]}"
      return 0
    }
    kill -0 "${PIDS[i]}" 2>/dev/null || fail "engine $i (${VERSIONS[i]}) exited at start"
    sleep 0.5
  done
  fail "engine $i (${VERSIONS[i]}) was not ready within 60 s"
}

# As Kubernetes stops a pod: SIGTERM, then SIGKILL after its grace period.
stop_engine() { # stop_engine INDEX
  local i=$1 pid=${PIDS[$1]} _
  kill -TERM "$pid" 2>/dev/null
  for _ in $(seq 1 60); do
    kill -0 "$pid" 2>/dev/null || { wait "$pid" 2>/dev/null; PIDS[i]=""; return 0; }
    sleep 0.5
  done
  say "engine $i did not stop within 30 s of SIGTERM; killing it"
  kill -9 "$pid" 2>/dev/null
  wait "$pid" 2>/dev/null
  PIDS[i]=""
}

start_batch() { # start_batch LABEL VIA
  local label=$1 via=$2
  "$STRESS" --server-url "http://127.0.0.1:$((GRPC_BASE + via))" \
    --task-queue "upgrade-$label" --count "$COUNT" --fan-out "$FAN_OUT" \
    --deadline-secs "$DEADLINE" >"$LOG_DIR/batch-$label.log" 2>&1 &
  BATCH_PID=$!
}

finish_batch() { # finish_batch LABEL
  local label=$1
  wait "$BATCH_PID"
  local status=$?
  BATCH_PID=""
  grep -E "FAIL|PASS" "$LOG_DIR/batch-$label.log" | sed 's/^/    /'
  [ "$status" -eq 0 ] || fail "the batch \"$label\" did not finish (engines: ${VERSIONS[*]})"
}

# Start a workflow with a cron schedule through each engine. The batches
# start none, and a schedule is stored by its own statements: a migration
# that drops a constraint an older engine's start still names breaks only
# this.
cron_starts() { # cron_starts LABEL
  local label=$1 i
  for i in 0 1; do
    "$CRON_START" "http://127.0.0.1:$((GRPC_BASE + i))" "upgrade-cron-$label-$i" \
      >>"$LOG_DIR/cron.log" 2>&1 \
      || fail "a cron start through engine $i (${VERSIONS[i]}) was refused at \"$label\": $(tail -n 1 "$LOG_DIR/cron.log")"
  done
}

# Replace engine INDEX with BIN while a batch runs through the other one.
replace() { # replace LABEL INDEX BIN
  local label=$1 i=$2 bin=$3 other=$((1 - $2))
  say "$label: engine $i (${VERSIONS[i]}) -> $(version_of "$bin"), workflows through engine $other"
  start_batch "$label" "$other"
  sleep 3
  stop_engine "$i"
  start_engine "$bin" "$i"
  finish_batch "$label"
  cron_starts "$label"
}

say "previous release $(version_of "$OLD_BIN"), this build $(version_of "$NEW_BIN")"
migrate "$OLD_BIN"
start_engine "$OLD_BIN" 0
start_engine "$OLD_BIN" 1

say "baseline: both engines on the previous release"
start_batch baseline 0
finish_batch baseline
cron_starts baseline

# A rolling upgrade migrates first: the old engines must keep working on the
# new schema until each is replaced.
say "migrating to this build's schema under the running engines"
start_batch migrate 1
migrate "$NEW_BIN"
finish_batch migrate
cron_starts migrate

replace upgrade-0 0 "$NEW_BIN"
replace upgrade-1 1 "$NEW_BIN"

say "upgraded: both engines on this build"
start_batch upgraded 0
finish_batch upgraded
cron_starts upgraded

# A rollback puts the previous release back on the schema this build left.
replace rollback-0 0 "$OLD_BIN"
replace rollback-1 1 "$OLD_BIN"

say "rolled back: both engines on the previous release"
start_batch rolled-back 1
finish_batch rolled-back
cron_starts rolled-back

if grep -l "panicked at" "$LOG_DIR"/engine-*.log >/dev/null 2>&1; then
  grep -h -A3 "panicked at" "$LOG_DIR"/engine-*.log | head -n 40
  fail "an engine panicked"
fi

say "PASS: upgraded and rolled back under load, every batch finished exactly once, every cron start taken"
