-- V140: which engine each worker process is connected to now.
--
-- An engine that sees a worker process's last connection to it close waits
-- a short grace, then reads whether any engine has seen the process since
-- (worker_instances.last_seen) and, if none has, releases what it held. An
-- engine writes its sightings every few seconds, so a process that keeps a
-- connection open to another engine, and is alive there, could be read as
-- gone before that engine wrote. Here each engine keeps a row for every
-- process with a connection open to it, written when the first opens and
-- removed when the last closes. A process with a row of another engine that
-- is alive (cluster_members.heartbeat_at) is not gone. Rows of an engine
-- that stopped without removing them stop counting once its heartbeat is
-- stale, and are removed by the engines still running.
--
-- Engines before this one ignore the table and judge by sightings alone.

CREATE TABLE IF NOT EXISTS worker_connections (
    organization_id UUID NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    namespace TEXT NOT NULL,
    worker_instance_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    connected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (organization_id, namespace, worker_instance_id, node_id)
);

-- An engine clears its own rows when it starts; others clear a stopped
-- engine's.
CREATE INDEX IF NOT EXISTS idx_worker_connections_node
    ON worker_connections (node_id);
