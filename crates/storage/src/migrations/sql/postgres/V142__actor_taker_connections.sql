-- V142: which engine each polling actor worker is connected to now.
--
-- An engine whose every connection from an actor worker has closed records
-- the operations its polls took for that worker as lost, unless the worker
-- is alive elsewhere. It used to tell that only by the worker's heartbeats,
-- and so waited a heartbeat window (25 seconds) before failing the
-- operations of a worker that was killed. Here each engine keeps a row for
-- every worker registration that polls over a connection open to it,
-- written when the first opens and removed when the last closes, and
-- written again every few seconds. A worker with a row of another live
-- engine is alive. Once every live engine keeps rows
-- (actor_connection_recorders), a worker with none is gone once it has been
-- disconnected for its heartbeat interval and 3 seconds more (13 seconds by
-- default) without a heartbeat since.
--
-- Engines before this one ignore both tables; while they run, the others
-- wait the heartbeat window, as before.

CREATE TABLE IF NOT EXISTS actor_taker_connections (
    organization_id UUID NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    service_id TEXT NOT NULL,
    registration_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    connected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (organization_id, service_id, registration_id, node_id)
);

CREATE INDEX IF NOT EXISTS idx_actor_taker_connections_node
    ON actor_taker_connections (node_id);

-- The engines that keep rows above, and when each last wrote them.
CREATE TABLE IF NOT EXISTS actor_connection_recorders (
    node_id TEXT PRIMARY KEY,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
