-- V097: let the once-only checks read their own workflow's rows
--
-- Starting a timer, firing it, receiving an event and recording a child's
-- outcome each first check that the same thing was not recorded before. Each
-- check names its workflow, but two of them were planned through an index
-- that does not, and scanned every row of their kind in the table: their cost
-- grew with every workflow ever run (orcher-io/orcher#156, #157).
--
-- The journal. Every journal query names the workflow or execution it reads,
-- and idx_journal_workflow_execution or uq_journal_event_id serves it. The
-- index on event_type alone served none of them; what it did was lure the
-- generic plan of the journal's once-only check,
--
--   SELECT EXISTS(SELECT 1 FROM workflow_execution_journal
--    WHERE workflow_id = $1 AND execution_id = $2
--      AND event_type IN ('TimerStarted') AND payload->>'timer_id' = $3)
--
-- into scanning every entry of that type: on a database holding 4,000
-- TimerStarted entries, 2,395 buffers and 15ms for a check that reads a
-- handful of rows through the execution's own index. The partial indexes on
-- StepCompleted, TaskCompleted and WorkflowExecutionCancelRequested stay: they
-- lead with the execution.
--
-- The timer queue. Whether a workflow already has a timer of a name is asked
-- of its timers in any status, and the only index leading with workflow_id
-- held pending and processing ones; so the check scanned idx_timer_task_type,
-- every fire_timer ever made (2,000 rows a check in the same database). One
-- index on (workflow_id, fire_at) for every status serves it, and serves the
-- pending-or-processing lookups the partial one did; nothing needs task_type
-- leading.
--
-- CONCURRENTLY, so that nothing here blocks appends or timers on a live
-- engine; the runner executes it outside a transaction. The new index is built
-- before the one it replaces is dropped.

DROP INDEX CONCURRENTLY IF EXISTS idx_journal_event_type;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_timer_queue_workflow
    ON timer_queue (workflow_id, fire_at);
DROP INDEX CONCURRENTLY IF EXISTS idx_timer_workflow;
DROP INDEX CONCURRENTLY IF EXISTS idx_timer_task_type;
