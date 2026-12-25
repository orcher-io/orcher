#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────────
# Scaling benchmark: one cell of the engines × shard databases matrix.
#
# Boots ENGINES clustered engines behind the per-request balancer
# (scripts/grpc-rr-proxy), each with SHARDS shard databases, every database a
# Postgres instance of its own, then runs a load command against the balancer
# and records, for the run:
#
#   per database   CPU, commits/s, lock waits sampled every 2 s, and the top
#                  statements by time (pg_stat_statements); pool 0 is also the
#                  coordination database, so it is reported apart
#   per engine     CPU and memory, and cross-engine forwards from /metrics
#   the load       whatever the load command writes to $OUT/load
#
# It does not judge the numbers: bench/scale/README.md says how a cell is read.
#
# Local mode (default) starts each database as a container on this machine.
# That is for checking the harness only: engines, databases and load share
# its cores, and a shared host hides the real limit. For numbers, give the
# databases with PG_URLS (one per shard, pool 0 first) on machines of their
# own, and run the load on another machine with LOAD_HOST.
#
# Usage:
#   bench/scale/run.sh --engines 2 --shards 2 --label e2s2 -- <load command>
#
# The load command runs with ENGINE_URL (the balancer, http://host:port),
# ENGINE_ADDR (host:port), COORD_PG_URL (pool 0), PG_URL_ARGS ("--pg URL" for
# every database, pool 0 first) and LOAD_OUT (a directory for its results) in
# its environment. bench/scale/load.sh runs sdk-core's orcher-bench ramp:
#
#   bench/scale/run.sh --engines 2 --shards 2 --label e2s2 -- bench/scale/load.sh
#
# Prereqs: cargo build --release --bin orchestrator --bin orcher-migrate;
# docker and psql (local mode); curl.
# ─────────────────────────────────────────────────────────────────────────────
set -uo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$PROJECT_ROOT"

ENGINES=1
SHARDS=1
LABEL=""
PG_IMAGE="${PG_IMAGE:-postgres:17-alpine}"
PG_URLS="${PG_URLS:-}"           # comma-separated, pool 0 first; empty: local containers
PG_PORT_BASE=55400
GRPC_BASE=50251
HTTP_BASE=50271
METRICS_BASE=50291
PROXY_PORT=50290
PG_MAX_CONN="${PG_MAX_CONN:-40}"  # per engine and pool
NAMESPACE="${NAMESPACE:-default}"
SAMPLE_SECS=2

TARGET_DIR="${CARGO_TARGET_DIR:-target}"
ORCH_BIN="${ORCH_BIN:-$TARGET_DIR/release/orchestrator}"
MIGRATE_BIN="${MIGRATE_BIN:-$TARGET_DIR/release/orcher-migrate}"
PROXY_BIN="${PROXY_BIN:-$TARGET_DIR/grpc-rr-proxy/release/grpc-rr-proxy}"

while [ $# -gt 0 ]; do
    case "$1" in
        --engines) ENGINES="$2"; shift 2 ;;
        --shards)  SHARDS="$2"; shift 2 ;;
        --label)   LABEL="$2"; shift 2 ;;
        --)        shift; break ;;
        -h|--help) grep '^#' "$0" | sed 's/^# \?//'; exit 0 ;;
        *) echo "unknown arg: $1" >&2; exit 2 ;;
    esac
done
[ $# -gt 0 ] || { echo "a load command is required after --" >&2; exit 2; }
LOAD_CMD=("$@")
LABEL="${LABEL:-e${ENGINES}s${SHARDS}}"
OUT="${OUT:-$PROJECT_ROOT/bench/scale/results/$LABEL}"
mkdir -p "$OUT/load"

log()  { printf '[scale] %s\n' "$*"; }
fail() { printf '[scale] FAIL %s\n' "$*" >&2; exit 1; }

PIDS=()
CONTAINERS=()
cleanup() {
    for pid in ${PIDS[@]+"${PIDS[@]}"}; do kill "$pid" 2>/dev/null || true; done
    wait 2>/dev/null || true
    for c in ${CONTAINERS[@]+"${CONTAINERS[@]}"}; do docker rm -f "$c" > /dev/null 2>&1 || true; done
}
trap cleanup EXIT INT TERM

wait_for_port() {
    local port="$1" tries=120
    while [ $tries -gt 0 ]; do
        if (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null; then exec 3>&- 3<&-; return 0; fi
        sleep 0.5; tries=$((tries-1))
    done
    return 1
}

for bin in "$ORCH_BIN" "$MIGRATE_BIN"; do
    [ -x "$bin" ] || fail "missing $bin: cargo build --release --bin orchestrator --bin orcher-migrate"
done
if [ ! -x "$PROXY_BIN" ]; then
    log "building the per-request balancer"
    cargo build -q --release --manifest-path scripts/grpc-rr-proxy/Cargo.toml \
        --target-dir "$TARGET_DIR/grpc-rr-proxy" || fail "balancer build"
fi

# ── Databases: one Postgres instance per shard ───────────────────────────────
DB_URLS=()
if [ -n "$PG_URLS" ]; then
    IFS=, read -r -a DB_URLS <<< "$PG_URLS"
    [ "${#DB_URLS[@]}" -eq "$SHARDS" ] || fail "PG_URLS lists ${#DB_URLS[@]} databases, --shards is $SHARDS"
    MODE=given
else
    MODE=local
    for s in $(seq 0 $((SHARDS-1))); do
        name="orcher-scale-pg-$s"
        port=$((PG_PORT_BASE+s))
        docker rm -f "$name" > /dev/null 2>&1 || true
        docker run -d --name "$name" -p "127.0.0.1:${port}:5432" \
            -e POSTGRES_USER=orcher -e POSTGRES_PASSWORD=orcher -e POSTGRES_DB=orcher \
            "$PG_IMAGE" postgres -c max_connections=400 -c shared_buffers=512MB \
            -c shared_preload_libraries=pg_stat_statements -c pg_stat_statements.track=all \
            > /dev/null || fail "start $name"
        CONTAINERS+=("$name")
        DB_URLS+=("postgresql://orcher:orcher@127.0.0.1:${port}/orcher")
    done
    for u in "${DB_URLS[@]}"; do
        tries=60
        until psql "$u" -tAc 'SELECT 1' > /dev/null 2>&1; do
            tries=$((tries-1)); [ $tries -gt 0 ] || fail "database $u did not start"; sleep 1
        done
    done
fi
COORD="${DB_URLS[0]}"
SHARD_CSV=""
[ "$SHARDS" -gt 1 ] && SHARD_CSV=$(IFS=,; echo "${DB_URLS[*]:1}")

log "migrating $SHARDS database(s)"
for i in "${!DB_URLS[@]}"; do
    u="${DB_URLS[$i]}"
    DATABASE_URL="$u" "$MIGRATE_BIN" run > "$OUT/migrate-$i.log" 2>&1 || fail "migrate pool $i"
    psql "$u" -tAq -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements" \
        -c "INSERT INTO namespaces (name, description, retention_period_days, status)
            SELECT '$NAMESPACE', 'scaling benchmark', 7, 'active'
            WHERE NOT EXISTS (SELECT 1 FROM namespaces WHERE name = '$NAMESPACE')" \
        > /dev/null || fail "prepare pool $i"
done

# ── Engines behind the balancer ──────────────────────────────────────────────
backends=()
for i in $(seq 0 $((ENGINES-1))); do
    grpc=$((GRPC_BASE+i)); http=$((HTTP_BASE+i))
    DATABASE_URL="$COORD" ORCHER_SHARD_DATABASE_URLS="$SHARD_CSV" \
    GRPC_BIND_ADDR="0.0.0.0:${grpc}" HTTP_BIND_ADDR="0.0.0.0:${http}" \
    METRICS_BIND_ADDR="127.0.0.1:$((METRICS_BASE+i))" \
    ORCHER_INSECURE=true ORCHER_PG_MAX_CONNECTIONS="$PG_MAX_CONN" ORCHER_PG_MIN_CONNECTIONS=5 \
    ORCHER_CLUSTER_ENABLED=true ORCHER_NODE_ID="node-$i" ORCHER_CLUSTER_HEARTBEAT_SECS=2 \
    ORCHER_ADVERTISE_ADDR="127.0.0.1:${grpc}" \
    RUST_LOG="${ENGINE_LOG:-warn}" \
        "$ORCH_BIN" > "$OUT/engine-$i.log" 2>&1 &
    PIDS+=($!)
    echo $! > "$OUT/engine-$i.pid"
    backends+=("127.0.0.1:${grpc}")
done
for i in $(seq 0 $((ENGINES-1))); do
    wait_for_port $((GRPC_BASE+i)) || fail "engine $i did not listen (see $OUT/engine-$i.log)"
done
"$PROXY_BIN" "127.0.0.1:${PROXY_PORT}" "${backends[@]}" > "$OUT/balancer.log" 2>&1 &
PIDS+=($!)
wait_for_port "$PROXY_PORT" || fail "balancer did not listen"
log "$ENGINES engine(s), $SHARDS database(s) ($MODE), balancer :$PROXY_PORT"

# ── Before ───────────────────────────────────────────────────────────────────
db_counters() {  # commits and rollbacks of every database, one line each
    for i in "${!DB_URLS[@]}"; do
        echo "$i $(psql "${DB_URLS[$i]}" -tA -F' ' -c \
            "SELECT xact_commit, xact_rollback FROM pg_stat_database WHERE datname = current_database()")"
    done
}
for u in "${DB_URLS[@]}"; do psql "$u" -tAq -c "SELECT pg_stat_statements_reset()" > /dev/null; done
db_counters > "$OUT/db-counters-before.txt"
started=$(date +%s.%N)

# ── Samplers: lock waits per database, CPU and memory per engine and container
(
    while :; do
        t=$(date +%s)
        for i in "${!DB_URLS[@]}"; do
            echo "$t $i $(psql "${DB_URLS[$i]}" -tA -c \
                "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'" 2>/dev/null)"
        done >> "$OUT/lock-waits.txt"
        for i in $(seq 0 $((ENGINES-1))); do
            echo "$t engine-$i $(ps -o %cpu=,rss= -p "$(cat "$OUT/engine-$i.pid")" 2>/dev/null)"
        done >> "$OUT/engine-cpu.txt"
        if [ "$MODE" = local ]; then
            docker stats --no-stream --format "$t {{.Name}} {{.CPUPerc}} {{.MemUsage}}" \
                ${CONTAINERS[@]+"${CONTAINERS[@]}"} >> "$OUT/db-cpu.txt" 2>/dev/null
        fi
        sleep "$SAMPLE_SECS"
    done
) &
SAMPLER=$!
PIDS+=($SAMPLER)

# ── Load ─────────────────────────────────────────────────────────────────────
log "load: ${LOAD_CMD[*]}"
ENGINE_URL="http://127.0.0.1:${PROXY_PORT}" ENGINE_ADDR="127.0.0.1:${PROXY_PORT}" \
COORD_PG_URL="$COORD" PG_URL_ARGS="$(printf -- '--pg %s ' "${DB_URLS[@]}")" LOAD_OUT="$OUT/load" \
    "${LOAD_CMD[@]}" > "$OUT/load.log" 2>&1
load_status=$?
ended=$(date +%s.%N)
kill "$SAMPLER" 2>/dev/null

# ── After ────────────────────────────────────────────────────────────────────
db_counters > "$OUT/db-counters-after.txt"
for i in "${!DB_URLS[@]}"; do
    psql "${DB_URLS[$i]}" -tA -F $'\t' -c \
        "SELECT round(total_exec_time::numeric, 1), calls, round(mean_exec_time::numeric, 3),
                shared_blks_hit + shared_blks_read, regexp_replace(query, '\s+', ' ', 'g')
         FROM pg_stat_statements ORDER BY total_exec_time DESC LIMIT 25" > "$OUT/statements-$i.tsv"
done
for i in $(seq 0 $((ENGINES-1))); do
    curl -s "http://127.0.0.1:$((METRICS_BASE+i))/metrics" > "$OUT/metrics-$i.txt" 2>/dev/null || true
done

secs=$(echo "$ended - $started" | bc)
{
    echo "label=$LABEL engines=$ENGINES shards=$SHARDS mode=$MODE secs=$secs load_status=$load_status"
    echo "engine_commit=$(git rev-parse --short HEAD 2>/dev/null)"
    echo "host_cpus=$(nproc)"
    echo
    echo "commits/s per database (pool 0 is also the coordination database):"
    join "$OUT/db-counters-before.txt" "$OUT/db-counters-after.txt" \
        | awk -v s="$secs" '{printf "  pool %s  %.0f commits/s  %.0f rollbacks/s\n", $1, ($4-$2)/s, ($5-$3)/s}'
    echo
    echo "lock waits per database (peak, mean of samples):"
    awk '{n[$2]++; s[$2]+=$3; if ($3>m[$2]) m[$2]=$3} END {for (k in n) printf "  pool %s  peak %d  mean %.1f\n", k, m[k], s[k]/n[k]}' \
        "$OUT/lock-waits.txt" 2>/dev/null | sort
    echo
    echo "engine CPU % (mean of samples):"
    awk '{n[$2]++; s[$2]+=$3} END {for (k in n) printf "  %s  %.0f%%\n", k, s[k]/n[k]}' \
        "$OUT/engine-cpu.txt" 2>/dev/null | sort
    if [ -s "$OUT/db-cpu.txt" ]; then
        echo
        echo "database CPU % (mean of samples):"
        awk '{gsub("%","",$3); n[$2]++; s[$2]+=$3} END {for (k in n) printf "  %s  %.0f%%\n", k, s[k]/n[k]}' \
            "$OUT/db-cpu.txt" | sort
    fi
    echo
    echo "cross-engine forwards:"
    for i in $(seq 0 $((ENGINES-1))); do
        grep '^orcher_forwarded_requests_total' "$OUT/metrics-$i.txt" 2>/dev/null \
            | awk -v e="$i" '{s+=$NF} END {printf "  engine-%s  %d\n", e, s}'
    done
    echo
    echo "top statements by time, pool 0:"
    head -5 "$OUT/statements-0.tsv" | cut -c1-160 | sed 's/^/  /'
} > "$OUT/summary.txt"
cat "$OUT/summary.txt"
[ "$MODE" = local ] && log "local mode: these numbers check the harness, they are not a measurement"
exit "$load_status"
