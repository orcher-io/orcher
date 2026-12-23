-- V118: actors are kept apart by namespace
--
-- Actor instances, their state and their workers belonged to an
-- organization, whatever namespace a caller or worker was in: a worker in
-- one namespace was handed operations invoked in another, and two
-- namespaces using one actor name shared its state. Now each belongs to a
-- namespace as workflows and tasks do. Everything kept before belongs to
-- "default", the namespace a request naming none is in.
--
-- Actor state keeps its rows as they are: a state key names its namespace
-- only when it is not "default", so the keys of existing state are already
-- those of the default namespace.

ALTER TABLE actor_ready_operations
    ADD COLUMN IF NOT EXISTS namespace TEXT NOT NULL DEFAULT 'default';

CREATE INDEX IF NOT EXISTS idx_actor_ready_operations_namespace_handler
    ON actor_ready_operations (namespace, actor_name, operation, seq);

DROP INDEX IF EXISTS idx_actor_ready_operations_handler;

-- A service id names one registration per namespace.
ALTER TABLE actor_service_handlers
    DROP CONSTRAINT IF EXISTS actor_service_handlers_organization_id_service_id_fkey;

ALTER TABLE actor_services
    ADD COLUMN IF NOT EXISTS namespace TEXT NOT NULL DEFAULT 'default';
ALTER TABLE actor_services DROP CONSTRAINT IF EXISTS actor_services_pkey;
ALTER TABLE actor_services ADD PRIMARY KEY (organization_id, namespace, service_id);

ALTER TABLE actor_service_handlers
    ADD COLUMN IF NOT EXISTS namespace TEXT NOT NULL DEFAULT 'default';
ALTER TABLE actor_service_handlers DROP CONSTRAINT IF EXISTS actor_service_handlers_pkey;
ALTER TABLE actor_service_handlers
    ADD PRIMARY KEY (organization_id, namespace, service_id, actor_name, operation);
ALTER TABLE actor_service_handlers
    ADD CONSTRAINT actor_service_handlers_service_fkey
        FOREIGN KEY (organization_id, namespace, service_id)
        REFERENCES actor_services (organization_id, namespace, service_id) ON DELETE CASCADE;

DROP INDEX IF EXISTS idx_actor_service_handlers_operation;
CREATE INDEX IF NOT EXISTS idx_actor_service_handlers_namespace_operation
    ON actor_service_handlers (actor_name, operation, organization_id, namespace);

-- A stream's key already names its namespace; the column is for reading.
ALTER TABLE actor_streams
    ADD COLUMN IF NOT EXISTS namespace TEXT NOT NULL DEFAULT 'default';
