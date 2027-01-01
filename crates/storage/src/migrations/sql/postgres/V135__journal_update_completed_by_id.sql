-- V135: find a run's UpdateCompleted entry for one update id by index.
--
-- An update asked again under an id its run has already answered is
-- answered from the run's journal rather than run again. Each update a
-- client asks under its own id looks its answer up first, so the lookup
-- must not read the run's other answered updates: V130's index finds a
-- run's UpdateCompleted entries, and a run that has answered many updates
-- then has them all read for one id. This index holds each entry by its
-- update id.
--
-- Only ids an engine takes now (at most 1,024 bytes) are held: an engine
-- before 0.8.0 took ids of any length, and one past what an index entry can
-- hold would fail the build. A longer id is refused before it is looked up.
--
-- Built CONCURRENTLY, as in V124 and V130, so writes to the journal carry
-- on while it builds; the migration runner executes this file outside a
-- transaction, statement by statement. A build that fails leaves an invalid
-- index, which is dropped first on a re-run.
-- contract: only an invalid copy left by a failed run of this migration; no release has this index.
DROP INDEX CONCURRENTLY IF EXISTS idx_journal_update_completed_by_id;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_journal_update_completed_by_id
    ON workflow_execution_journal (workflow_id, execution_id, (payload->>'update_id'), event_id)
    WHERE event_type = 'UpdateCompleted'
      AND octet_length(payload->>'update_id') <= 1024;
