- **Actors on one engine: a dead worker's key is freed too.** On an engine
  that runs alone, without clustering, an operation handed to a worker that
  died was failed only at the completion timeout (5 minutes by default), so
  its exclusive key waited that long. The engine now tells from its own
  registrations and heartbeats that the worker has gone, as a cluster does,
  and the key is freed within about 25 seconds, or about a minute when its
  connection's close is not seen, such as behind a proxy that holds its own
  connections to the engine (see 0.7.11). A worker that ends
  its registration to stop gracefully is now also counted as heard from
  while it finishes what it holds, and is no longer asked to register
  again meanwhile. Nothing to migrate.
