-- V099: let a step's journal lookups read one entry, however long the run
--
-- Two lookups made for every step of a run read every entry the run had, so
-- each step of a long workflow cost more than the one before it
-- (orcher-io/orcher#180).
--
-- The next event id. Every append asks get_next_event_id (V032) for
-- MAX(event_id) over the run's entries. The planner served that through
-- idx_journal_workflow_execution (workflow_id, execution_id), which has no
-- event_id, and read every entry: 15,002 rows and 9.2 ms for a run 5,000
-- steps long, three times a step. Without that index it is an index-only
-- backward scan of one entry. uq_journal_event_id (workflow_id,
-- execution_id, event_id) serves every query the dropped index served, and
-- idx_journal_event_id is the same three columns again, which every append
-- paid to maintain.
--
-- A task's completion. Before it applies, a completion looks for the task's
-- earliest TaskCompleted entry, ORDER BY event_id LIMIT 1. The partial index
-- on (workflow_id, execution_id, task_id) gave that no order, so the generic
-- plan walked the run's entries in event order instead and filtered them:
-- 9,000 rows and 6.8 ms on the same run. With event_id at the end of the
-- index the entry is read directly.
--
-- CONCURRENTLY, so that nothing here blocks appends on a live engine; the
-- runner executes it outside a transaction. The new index is built before the
-- one it replaces is dropped.

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_journal_task_completed_in_order
    ON workflow_execution_journal (workflow_id, execution_id, (payload->>'task_id'), event_id)
    WHERE event_type = 'TaskCompleted';
DROP INDEX CONCURRENTLY IF EXISTS idx_journal_task_completed;

DROP INDEX CONCURRENTLY IF EXISTS idx_journal_workflow_execution;
DROP INDEX CONCURRENTLY IF EXISTS idx_journal_event_id;
