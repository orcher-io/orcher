-- V093: actor handler registrations every engine can see
--
-- A worker running actors registers the operations it handles, then
-- heartbeats and polls. Each engine kept those registrations in memory, so
-- with more than one engine behind a balancer the calls of one worker landed
-- on engines that had not seen its registration: its polls were handed
-- nothing, its heartbeats were answered "register again", and an invoke on an
-- engine it had not registered with was refused as having no handler
-- (orcher-io/orcher#51). With clustering on, registrations are kept here.
--
-- actor_services holds one row per registered worker and its last heartbeat;
-- actor_service_handlers the operations it handles, with the mode each was
-- declared with. Registering again replaces the worker's operations.
--
-- organization_id is the nil UUID for a worker that names no organization, as
-- in worker_shutdowns, so the key needs no NULL handling: two tenants'
-- workers that happen to share a service id are distinct rows.
--
-- A worker not heard from for twice the heartbeat timeout is gone: reads skip
-- it, and whichever engine runs its cleanup first deletes it.
CREATE TABLE IF NOT EXISTS actor_services (
    organization_id UUID NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    service_id TEXT NOT NULL,
    registration_id TEXT NOT NULL,
    status INTEGER NOT NULL,
    registered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_heartbeat TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (organization_id, service_id)
);

CREATE INDEX IF NOT EXISTS idx_actor_services_last_heartbeat
    ON actor_services (last_heartbeat);

CREATE TABLE IF NOT EXISTS actor_service_handlers (
    organization_id UUID NOT NULL,
    service_id TEXT NOT NULL,
    actor_name TEXT NOT NULL,
    operation TEXT NOT NULL,
    mode INTEGER NOT NULL,
    PRIMARY KEY (organization_id, service_id, actor_name, operation),
    FOREIGN KEY (organization_id, service_id)
        REFERENCES actor_services (organization_id, service_id) ON DELETE CASCADE
);

-- An invoke asks which workers handle an operation.
CREATE INDEX IF NOT EXISTS idx_actor_service_handlers_operation
    ON actor_service_handlers (actor_name, operation, organization_id);
