-- V103: answer "has this task an unfinished attempt?" from the task's own entry
--
-- Every task outcome asks whether its task still has an attempt scheduled or
-- started, to decide whether to wake the workflow (has_open_attempt):
-- WHERE workflow_id = $1 AND task_id = $2 AND status IN ('scheduled',
-- 'started'). idx_task_executions_open (V077) holds the unfinished tasks by
-- workflow_id only, so the planner rated it no better than
-- idx_task_executions_status_scheduled_at and took that one: a walk over every
-- unfinished task of every workflow, filtered down to one. Its cost grew with
-- everything in flight across the deployment, not with the task asked about:
-- 1.9 ms a completion on average, the most expensive statement of a
-- 100-task fan-out (orcher-io/orcher#143).
--
-- With task_id in the index the lookup is one index-only seek (0.04 ms). The
-- index replaces idx_task_executions_open rather than joining it: workflow_id
-- still leads, so every query that index served it serves, and the table
-- keeps the same number of indexes to maintain on every write.
--
-- CONCURRENTLY, so that nothing here blocks task writes on a live engine; the
-- runner executes it outside a transaction. The new index is built before the
-- one it replaces is dropped.

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_task_executions_open_by_task
    ON task_executions (workflow_id, task_id)
    WHERE status IN ('scheduled', 'started');
DROP INDEX CONCURRENTLY IF EXISTS idx_task_executions_open;
