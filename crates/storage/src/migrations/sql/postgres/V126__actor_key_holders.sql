-- V126: the exclusive actor operation each actor instance is running.
--
-- An instance's exclusive operations run one at a time, queued on the engine
-- that owns the instance. When engines see the cluster differently, or one
-- stops while a worker runs its operation, two engines can admit operations
-- on the same instance, and two workers run them at once: each read the
-- state, and each engine accepted its own operation's write, so the later
-- write overwrote the earlier one and both callers were told it succeeded.
--
-- A worker taking an exclusive operation now records it here, in the same
-- statement, replacing the one before it. A state write made for an
-- operation is accepted only while that operation is the one recorded: a
-- write from an operation a later one has replaced is refused, and its
-- caller told so, instead of overwriting state the later operation read.
-- An instance with no row (its last operation was taken by an engine older
-- than this migration) accepts writes as before.
CREATE TABLE IF NOT EXISTS actor_key_holders (
    -- NULL organizations are stored as the nil UUID, so the key is complete.
    organization_id UUID NOT NULL,
    namespace       TEXT NOT NULL,
    actor_name      TEXT NOT NULL,
    key             TEXT NOT NULL,
    operation_id    TEXT NOT NULL,
    taken_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (organization_id, namespace, actor_name, key)
);

-- Who took each operation: the engine whose poll claimed it and the worker
-- it was for. The engine that admitted the operation waits for its worker's
-- answer; when that engine has left the cluster or that worker stopped
-- heartbeating, no answer will come (the handout was lost with the engine,
-- or the worker died), and the operation is failed at once rather than at
-- its completion timeout. Rows of operations no longer waited for are
-- deleted by the engine that admitted them.
CREATE TABLE IF NOT EXISTS actor_operation_takers (
    operation_id    TEXT PRIMARY KEY,
    organization_id UUID NOT NULL,
    namespace       TEXT NOT NULL,
    service_id      TEXT NOT NULL,
    taker_node      TEXT NOT NULL,
    taken_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
