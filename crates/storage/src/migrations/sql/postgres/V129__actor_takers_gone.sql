-- V129: tell soon after a worker dies that the actor operations it took
-- will get no answer.
--
-- An engine that sees every connection a worker's actor polls came over
-- close, and the worker not poll again within a short grace, marks the
-- operations it took for that worker gone. The engine waiting for each then
-- fails it at once, rather than once the worker's service has missed its
-- heartbeats (about a minute), and the operation's actor key moves on.
--
-- A worker is named by its service id and the registration its polls were
-- made under, so the process that took an operation is told from another
-- registered under the same service id since. Rows from engines before this
-- one have an empty registration and are never marked: those are failed by
-- the heartbeats, as before.

ALTER TABLE actor_operation_takers
    ADD COLUMN IF NOT EXISTS registration_id TEXT NOT NULL DEFAULT '';
ALTER TABLE actor_operation_takers
    ADD COLUMN IF NOT EXISTS gone_at TIMESTAMPTZ;

-- A worker that stops gracefully ends its registration first, so it is
-- handed nothing more, and then finishes the operations it holds, still
-- heartbeating. Its registration's row used to be deleted at once, and an
-- operation whose worker had no row was taken for lost: failed while the
-- worker still ran it, so the key's next operation started beside it. An
-- ended registration is now kept here while its worker heartbeats, and an
-- operation taken under it is lost only once those heartbeats stop.
CREATE TABLE IF NOT EXISTS actor_draining_registrations (
    organization_id UUID NOT NULL,
    namespace       TEXT NOT NULL,
    service_id      TEXT NOT NULL,
    registration_id TEXT NOT NULL,
    last_heartbeat  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (organization_id, service_id, registration_id)
);
CREATE INDEX IF NOT EXISTS idx_actor_draining_registrations_heartbeat
    ON actor_draining_registrations (last_heartbeat);
