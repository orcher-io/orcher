-- V143: actor calls made with an idempotency key run once.
--
-- A call that names an idempotency key is recorded here when an engine
-- admits it, under its organization, namespace, actor, instance key and the
-- idempotency key. A second call with the same key joins the first while it
-- runs, and gets its answer, kept here, once it has ended: a worker's
-- result or its handler's error, as the first caller got it. A call whose
-- outcome is unknown, because the engine or worker running it was lost, is
-- recorded as such, and a repeat is refused rather than run again. A call
-- that never reached a worker leaves no row. Rows are kept for the
-- engine's idempotency window (24 hours by default) after the call ended,
-- then swept.
--
-- Engines before this one ignore the key and the table.

CREATE TABLE IF NOT EXISTS actor_call_keys (
    organization_id UUID NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    namespace TEXT NOT NULL,
    actor_name TEXT NOT NULL,
    instance_key TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    -- SHA-256 of the operation name and the payload: a repeat must ask for
    -- the same.
    request_hash BYTEA NOT NULL,
    operation_id TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    -- The engine that admitted the call and waits for its answer.
    admitted_by TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'running'
        CHECK (state IN ('running', 'answered', 'unknown')),
    -- Once answered: the response the first caller got.
    status INTEGER,
    result BYTEA,
    error_message TEXT,
    error_code TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ended_at TIMESTAMPTZ,
    -- When the row is swept; a running row's is its admission plus the
    -- window, moved to its end plus the window when it ends.
    expires_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, namespace, actor_name, instance_key, idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_actor_call_keys_expires_at
    ON actor_call_keys (expires_at);
