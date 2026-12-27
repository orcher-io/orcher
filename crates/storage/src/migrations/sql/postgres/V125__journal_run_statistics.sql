-- V125: plan a run's journal lookups for the run's real length.
--
-- A journal entry's workflow_id and execution_id always go together: one
-- execution belongs to one workflow. PostgreSQL treats them as independent,
-- so a generic plan for `workflow_id = $1 AND execution_id = $2` estimated
-- under one entry per run, whatever the runs' length. With that estimate:
--
-- * get_next_event_id, on every append, read MAX(event_id) by scanning all
--   of the run's entries instead of reading the last one, so each step of a
--   long run cost more than the one before;
-- * a task's completion, looking for the task's earliest TaskCompleted
--   entry, could walk the run's entries in event order instead of seeking
--   the task in its index, when runs share task ids, as SDKs number them
--   (task-1, task-2, ...). In a run of 5,000 tasks it read all 5,000.
--
-- Statistics on the pair tell the planner how many entries a run has. They
-- are filled by the next ANALYZE, which this migration runs: it reads a
-- sample of the table, not all of it.
CREATE STATISTICS IF NOT EXISTS workflow_execution_journal_run
    (ndistinct, dependencies) ON workflow_id, execution_id
    FROM workflow_execution_journal;

ANALYZE workflow_execution_journal;

-- And the next event id reads the run's last entry whatever the estimate:
-- the last entry in event order, which the unique index on (workflow_id,
-- execution_id, event_id) gives directly. Same lock and result as V032.
CREATE OR REPLACE FUNCTION get_next_event_id(
    p_workflow_id VARCHAR(255),
    p_execution_id VARCHAR(255)
) RETURNS BIGINT AS $$
DECLARE
    v_max_event_id BIGINT;
BEGIN
    PERFORM pg_advisory_xact_lock(
        hashtextextended(p_workflow_id || ':' || p_execution_id, 0)
    );

    SELECT event_id INTO v_max_event_id
    FROM workflow_execution_journal
    WHERE workflow_id = p_workflow_id
      AND execution_id = p_execution_id
    ORDER BY event_id DESC
    LIMIT 1;

    RETURN COALESCE(v_max_event_id, 0) + 1;
END;
$$ LANGUAGE plpgsql;
