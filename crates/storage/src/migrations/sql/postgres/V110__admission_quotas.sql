-- orcher: outside a transaction
-- V110: quotas at admission
--
-- Fairness step 4 (#12). A namespace may cap how many of its runs are open
-- at once. A start over the cap is written held: awaiting its start
-- (awaiting_start, V069) with no due time (start_after unset), so no claim
-- and no delayed-start release takes it. The engine releases held runs
-- oldest first as the namespace's open runs make room.
--
-- The first index counts a namespace's open runs that are not awaiting their
-- start, the second finds its held runs in order. Both are partial, so they
-- hold only those rows. CONCURRENTLY, as in V061, so building them does not
-- block writes; the runner executes this outside a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_workflow_executions_open_by_namespace
    ON workflow_executions (organization_id, namespace)
    WHERE status IN ('pending', 'queued', 'running', 'retrying', 'waiting')
      AND NOT awaiting_start;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_workflow_executions_held_for_admission
    ON workflow_executions (organization_id, namespace, submitted_at)
    WHERE awaiting_start AND start_after IS NULL;
