-- orcher: outside a transaction
-- V139: the retry sweep's ready retries by organization
--
-- The once-a-second retry sweep takes turns between organizations: it lists
-- the organizations with scheduled retries, one probe each, then reads each
-- one's earliest ready retries, at most its share. This index leads with the
-- organization, as the sweep names it (empty for rows from before tasks were
-- stamped with one), then the time the retry is due, so that both are one
-- index probe however long an organization's backlog is.
--
-- Same rows as V039's idx_task_exec_retry_sweep, which engines of the
-- release before still read; it is dropped in a later release.
--
-- CONCURRENTLY, as in V138, so building it does not block writes; the
-- runner executes this outside a transaction, statement by statement. A
-- build that fails leaves an invalid index, which is dropped first on a
-- re-run.
-- contract: only an invalid copy left by a failed run of this migration; no release has this index.
DROP INDEX CONCURRENTLY IF EXISTS idx_task_exec_retry_sweep_by_organization;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_task_exec_retry_sweep_by_organization
    ON task_executions ((COALESCE(organization_id::text, '')), scheduled_at, last_dispatched_at)
    WHERE status = 'scheduled' AND attempt_number > 1;
