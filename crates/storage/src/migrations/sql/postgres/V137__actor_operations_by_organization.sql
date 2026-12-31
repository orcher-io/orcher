-- V137: actor operations waiting for a worker, by organization.
--
-- A worker that serves every organization takes turns between the
-- organizations with operations waiting, as workflow and task claims take
-- turns between fairness keys. Each turn reads one organization's
-- operations for the worker's handlers, highest priority first, then
-- oldest, and the organizations with any are found by a walk of this index
-- that reads one row per organization. The key is the one the fairness gate
-- counts an organization's work under: its id, or '' for operations invoked
-- without one.
--
-- Only adds an index: engines of the release before neither need nor mind
-- it. The table holds only operations waiting for a worker, so building it
-- holds back their offers for moments.
CREATE INDEX IF NOT EXISTS idx_actor_ready_operations_by_organization
    ON actor_ready_operations
       (namespace, (COALESCE(organization_id::text, '')), actor_name, operation, priority DESC, seq);
