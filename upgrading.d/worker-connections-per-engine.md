- Each engine now records which worker processes have a connection open to
  it (migration V140, table `worker_connections`), and removes the record
  when the last one closes. It writes them all again on every refresh. When
  a worker's connections to one engine close, that engine releases what the
  worker held only if no other running engine records a connection from it.
  Before, it went by when other engines had last written that they saw the
  worker, which they do only every refresh, so a worker still connected to
  another engine, as when a load balancer recycles one of its connections,
  could have its work released and run again. An engine counts as running
  while its heartbeat in `cluster_members` is no older than the heartbeat
  timeout. An engine clears its own records when it starts, and removes
  those of engines without a heartbeat for 10 minutes. Engines from before
  V140 ignore the table; while they still run beside newer ones, a worker's
  connections to them are not recorded and it is judged by sightings alone,
  as before.
