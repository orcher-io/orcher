-- V130: find a run's last UpdateCompleted entry without reading its journal
--
-- Each query and update a client asks reads its run's last answered update,
-- so that the activation that answers it carries that update. Without this
-- index Postgres reads back through the run's whole journal to learn that it
-- has none, or that its last one is far back.
--
-- Built CONCURRENTLY, as in V124, so writes to the journal carry on while it
-- builds; the migration runner executes this file outside a transaction,
-- statement by statement. A build that fails leaves an invalid index, which
-- is dropped first on a re-run.
-- contract: only an invalid copy left by a failed run of this migration; no release has this index.
DROP INDEX CONCURRENTLY IF EXISTS idx_journal_update_completed;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_journal_update_completed
    ON workflow_execution_journal (workflow_id, execution_id, event_id)
    WHERE event_type = 'UpdateCompleted';
