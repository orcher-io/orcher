-- V130: find a run's last UpdateCompleted entry without reading its journal
--
-- Each query and update a client asks reads its run's last answered update,
-- so that the activation that answers it carries that update. Without this
-- index Postgres reads back through the run's whole journal to learn that it
-- has none, or that its last one is far back.
--
-- CONCURRENTLY, as in V088, so building it on a large journal does not block
-- the writes that go on meanwhile; the migration runner executes this file
-- outside a transaction, statement by statement.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_journal_update_completed
    ON workflow_execution_journal (workflow_id, execution_id, event_id)
    WHERE event_type = 'UpdateCompleted';
