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
--
-- Only columns and indexes are added, so an engine of the release before
-- keeps working beside one of this release while a deployment upgrades:
-- its statements name their columns, and a registration it makes is in
-- "default". A registration is still keyed by organization and service id
-- alone, so a service id serves one namespace of its organization at a
-- time; registering it in another moves it there. A later release keys it
-- by namespace too, once no engine of the release before can be running.

ALTER TABLE actor_ready_operations
    ADD COLUMN IF NOT EXISTS namespace TEXT NOT NULL DEFAULT 'default';

CREATE INDEX IF NOT EXISTS idx_actor_ready_operations_namespace_handler
    ON actor_ready_operations (namespace, actor_name, operation, seq);

ALTER TABLE actor_services
    ADD COLUMN IF NOT EXISTS namespace TEXT NOT NULL DEFAULT 'default';

ALTER TABLE actor_service_handlers
    ADD COLUMN IF NOT EXISTS namespace TEXT NOT NULL DEFAULT 'default';

CREATE INDEX IF NOT EXISTS idx_actor_service_handlers_namespace_operation
    ON actor_service_handlers (actor_name, operation, organization_id, namespace);

-- A stream's key already names its namespace; the column is for reading.
ALTER TABLE actor_streams
    ADD COLUMN IF NOT EXISTS namespace TEXT NOT NULL DEFAULT 'default';
