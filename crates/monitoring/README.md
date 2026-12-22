# orcher-monitoring

The engine's logging setup, its Prometheus exporter, and the metrics it records.

Part of the Orcher engine workspace; it is built into the `orchestrator` binary and is not published on its own.

## What is where

- `logging`: log initialization: level, format (compact, json, pretty)
- `metrics`: the engine's metric definitions and labels
- `exporters`: the Prometheus exporter

## Tests

```bash
cargo test -p orcher-monitoring
```

Tests that bind a network port are marked `#[ignore]`; run them with:

```bash
cargo test -p orcher-monitoring -- --ignored
```
