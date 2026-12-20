-- V107: index a task's attempts by workflow and task, and drop the indexes
-- no query needs
--
-- Every task changes status at least three times (scheduled, started,
-- completed). status is indexed, so none of those updates is a HOT update:
-- each writes a new entry into every index on task_executions. V096 brought
-- the table down to 21 indexes. This replaces six of them with two narrower
-- ones (orcher-io/orcher#198).
--
-- Traced the same way as V096: every statement the storage, core and
-- dispatch integration suites send to task_executions (74 of them) was
-- planned generically against a table of 1.6M tasks, before and after, and
-- each dropped index was searched for in the engine's SQL. No engine
-- statement plans worse. A zero scan count alone was never the reason.
--
-- (task_id, workflow_id) and (task_id, attempt_number) lead with task_id,
-- which every workflow repeats ("task-0", "charge" ...): the planner used
-- the first for lookups by workflow and task, where it is the second column
-- that narrows. (workflow_id, execution_id, task_id) needs the execution to
-- reach the task. One index on (workflow_id, task_id, attempt_number) serves
-- all three: a task's attempts by workflow, in order, with the execution
-- checked on the few rows that match. No engine query asks for a task id
-- across workflows.
--
-- task_queue is asked only for unfinished tasks (a worker session ending
-- fails the rest of its queue), so it is indexed for those only, a few rows
-- per queue instead of every task the queue ever ran.
--
-- (organization_id, workflow_id, task_id) and shard_id: no query filters on
-- them. Tenancy and shard routing read the workflow's row, not its tasks.
--
-- CONCURRENTLY, so that nothing here blocks task writes on a live engine; the
-- runner executes it outside a transaction. The new indexes are built before
-- the ones they replace are dropped.

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_task_executions_workflow_task
    ON task_executions (workflow_id, task_id, attempt_number);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_task_executions_open_by_queue
    ON task_executions (task_queue)
    WHERE status IN ('scheduled', 'started');

DROP INDEX CONCURRENTLY IF EXISTS idx_task_executions_task_id_lookup;
DROP INDEX CONCURRENTLY IF EXISTS idx_task_executions_retries;
DROP INDEX CONCURRENTLY IF EXISTS idx_task_executions_idempotency_key;
DROP INDEX CONCURRENTLY IF EXISTS idx_task_executions_task_queue;
DROP INDEX CONCURRENTLY IF EXISTS idx_task_executions_org_workflow_task;
DROP INDEX CONCURRENTLY IF EXISTS idx_task_exec_shard_id;
