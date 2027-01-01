- A worker session that serves actor operations now counts as a sighting of
  its worker process for as long as it is open, as a poll does. Before, a
  process serving only actors was never recorded as seen, so it was marked
  released a lapse after it connected and could not resume its session
  after a short disconnect.
- With several engines (actor operations in the database), each engine now
  records which actor workers poll over a connection open to it (migration
  V142, tables `actor_taker_connections` and `actor_connection_recorders`),
  and writes them all again every two seconds. When a polling actor
  worker's connections to an engine close, that engine fails the
  operations it took for the worker before then once the worker has been
  disconnected for its heartbeat interval and 3 seconds more (13 seconds by
  default) without a heartbeat, unless another live engine records a
  connection from it. Before, it waited until the worker had been silent
  for 25 seconds, and the callers of a killed worker's operations waited up
  to about a minute. While any live engine does not record connections (one
  from before V142), every engine waits the 25 seconds, as before. One
  engine alone, with the operations in memory, is unchanged.
