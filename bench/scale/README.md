# Scaling benchmark

Measures how throughput and latency grow with engines (1, 2, 4) and shard
databases (1, 2, 4), and which limit is reached first: task matching on the
coordination database, sweeps over every shard database, the outbox claim
under sharding, or cross-engine forwarding.

`run.sh` runs one cell of the matrix: it boots the engines, clustered, behind
the per-request balancer (`scripts/grpc-rr-proxy`), gives each shard a
Postgres instance of its own, runs a load command against the balancer, and
records per-database and per-engine statistics. `load.sh` is the load:
sdk-core's `orcher-bench` raising a sustained load step by step until run
start-to-end p99 passes 1 s.

```bash
cargo build --release --bin orchestrator --bin orcher-migrate
# in an sdk-core checkout: cargo build --release -p orcher-bench
ORCHER_BENCH=../sdk-core/target/release/orcher-bench \
  bench/scale/run.sh --engines 2 --shards 2 -- bench/scale/load.sh
```

Results go to `bench/scale/results/<label>/`: `summary.txt`, the statement
statistics of each database (`statements-N.tsv`), lock waits, CPU samples,
each engine's `/metrics` and log, and the load's own results under `load/`.

## Reading a cell

- **Throughput** is the last ramp step whose run start-to-end p99 stayed under
  1 s, from `load/<label>.md`.
- **The first limit** is the resource that saturates at that step: a database
  near a full core or with lock waits, an engine near a full core, or forwards
  growing faster than throughput. `statements-0.tsv` is the coordination
  database; compare it with the shard databases to tell matching from data.
- Run each cell three times and report the median, with the engine commit
  from `summary.txt`.

## Machines

Local mode (no `PG_URLS`) starts every database as a container on the same
machine as the engines and the load. Use it to check the harness only: a
shared host hides the real limit. For numbers, give each database a machine
of its own and pass them with `PG_URLS` (pool 0 first), and run the load on
another machine by making the load command run it there (for example over
`ssh`, with `ENGINE_ADDR` set to an address that machine can reach). The
engines run where `run.sh` runs, so that machine needs a core budget for
all of them; engines on separate machines are not supported yet.
