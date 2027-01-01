- **A clustered engine needs an id of its own.** With
  `ORCHER_CLUSTER_ENABLED=true`, an engine that has no `ORCHER_NODE_ID`, no
  advertise address (`ORCHER_ADVERTISE_ADDR` or `cluster.advertise_address`)
  and a wildcard or loopback gRPC bind address (such as `0.0.0.0:50051` or
  the default `127.0.0.1:50051`) now refuses to start, and says which
  setting to give. Before, such an engine took its bind address as its id,
  which is the same on every engine, so engines took each other's shards and
  claims. Set `ORCHER_NODE_ID` to a name unique to each engine, as the Helm
  chart and the Kubernetes manifests already do. An engine bound to a
  specific address keeps that address as its id. One with only an advertise
  address now takes that address as its id, where before it took the bind
  address.
- A config file that cannot be read is now reported by line, column and
  setting, with what was expected, but without the text of the line or its
  value, which can hold a password.
