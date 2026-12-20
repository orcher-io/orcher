-- orcher: outside a transaction
-- V106: count the work out with workers by fairness key
--
-- The fairness gate (#12) reads, a few times a second on every engine that
-- caps a key, how much work each key has out with workers: the activations
-- claimed and not yet answered, and the task attempts running. Partial over
-- exactly those rows, which are bounded by the workers' slots however large
-- the tables grow, so the read costs about a millisecond (measured: 10,000 in
-- flight among 3 million rows).
--
-- CONCURRENTLY, as in V061, so building them does not block writes; the
-- runner executes this outside a transaction, statement by statement.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_workflow_executions_in_flight_by_key
    ON workflow_executions (organization_id, namespace, fairness_key)
    WHERE claimed_by IS NOT NULL
      AND activation_seq > COALESCE(completed_activation, 0);

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_task_executions_in_flight_by_key
    ON task_executions (organization_id, namespace, fairness_key)
    WHERE status = 'started';
