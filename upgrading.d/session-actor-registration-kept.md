- When a worker session's stream is dropped, rather than ended by the
  worker, the engine or a revoked key, its actor handler registration is
  now kept for the disconnect grace (2 seconds by default), as what its
  process holds already is, and ended after it. Before, it was ended at
  once, so until the worker was back calls to its actors found no handler,
  and the operations it was running could be taken for lost. A worker that
  comes back registers again as before; ending the old registration after
  the grace leaves the new one alone.
