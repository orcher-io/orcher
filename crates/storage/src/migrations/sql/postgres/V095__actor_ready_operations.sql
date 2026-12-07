-- V095: actor operations waiting for a worker, where every engine can see them
--
-- An invoke is admitted by the engine it reached, which queues the actor
-- instance's operations one after another and answers the caller once a
-- worker has run the operation. The operations it admitted waited in that
-- engine's memory, so a worker polling another engine behind the same
-- balancer was never handed them (orcher-io/orcher#51). With clustering on,
-- an admitted operation waits here instead: a worker polling any engine
-- claims it, and its completion is relayed to the engine that admitted it,
-- which the operation id names.
--
-- A row lives from admission to claim. A claim deletes it, so no two workers
-- are handed one operation. The admitting engine deletes a row nobody claimed
-- before its completion timeout, and its own rows when it starts. A row whose
-- engine has left the cluster is not handed out, and is deleted by the next
-- engine to clean up.
--
-- organization_id is NULL for an operation invoked without one: only a worker
-- that names no organization is handed it, as in memory.
CREATE TABLE IF NOT EXISTS actor_ready_operations (
    seq BIGSERIAL NOT NULL,
    operation_id TEXT PRIMARY KEY,
    owner_node TEXT NOT NULL,
    organization_id UUID,
    actor_name TEXT NOT NULL,
    operation TEXT NOT NULL,
    key TEXT NOT NULL,
    payload BYTEA NOT NULL,
    mode INTEGER NOT NULL,
    execution_id TEXT NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}',
    ready_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- A poll claims the oldest operations a worker handles.
CREATE INDEX IF NOT EXISTS idx_actor_ready_operations_handler
    ON actor_ready_operations (actor_name, operation, seq);

CREATE INDEX IF NOT EXISTS idx_actor_ready_operations_owner
    ON actor_ready_operations (owner_node);
