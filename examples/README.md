# Examples

The Rust SDK's examples live in the SDK repository, where CI builds them
against the current SDK:
[github.com/orcher-io/sdk-rust/tree/main/examples](https://github.com/orcher-io/sdk-rust/tree/main/examples).

This directory holds the TypeScript and Python versions of the durable
execution example:

| Directory | SDK |
| --- | --- |
| [`sdk-ts/durable-execution`](sdk-ts/durable-execution/README.md) | TypeScript, built from a sibling `sdk-ts` checkout |
| [`sdk-py/durable-execution`](sdk-py/durable-execution/README.md) | Python |

## Benchmarking

Throughput and scaling are measured by the benchmark suite in
[sdk-core's `bench/`](https://github.com/orcher-io/sdk-core/tree/main/bench),
which starts an engine image and Postgres of its own and runs the same
workloads on the Rust core, the Python SDK or the TypeScript SDK. Its
`scaling-1`, `scaling-2` and `scaling-4` scenarios measure runs per second on
1, 2 and 4 worker processes and the scaling efficiency between them, which
`scripts/benchmark.sh` measured before:

```bash
# in an sdk-core checkout
bench/run.sh my-change --only scaling-1,scaling-2,scaling-4
bench/run.sh my-change --only scaling-1,scaling-2 --worker python
```
