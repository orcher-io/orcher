-- V092: no foreign key ties a run's rows to another run's database
--
-- With more than one database, a run's rows live on the database its id
-- hashes to (its shard). Three foreign keys still pointed at
-- workflow_executions from rows that are not on the run's shard:
--
--   * workflow_executions.parent_execution_id: a child is placed by its own
--     id, so its parent is usually on another database;
--   * workflow_execution_logs.execution_id: log lines are kept on the primary
--     database, where most runs are not;
--   * schedule_executions.workflow_execution_id: a schedule's fires are kept
--     on the primary database, beside the schedule, and the run a fire started
--     is on its own shard.
--
-- Each refused the write: a child could not be started on another shard than
-- its parent, a log line was dropped, and a fire could not be recorded
-- (orcher-io/orcher#47). The engine compares these ids; it never relied on the
-- database to look them up.
--
-- What the keys also did, on delete, is not wanted either. Deleting a parent
-- deleted its children, even a child left running when the parent ended; a
-- child is now deleted, like any run, once it has ended and aged out. Log lines
-- and fires are deleted by their own age, as they already were.
--
-- The keys are found by table, column and referenced table rather than by
-- name, so a database whose constraints were named otherwise is handled the
-- same. Dropping a key is a catalog change, but it locks both tables briefly;
-- a lock not had within five seconds fails the migration, which is retried at
-- the next start, rather than stalling the engines still serving.
SET LOCAL lock_timeout = '5s';

DO $$
DECLARE
    fk record;
BEGIN
    FOR fk IN
        SELECT c.conrelid::regclass AS tbl, c.conname
        FROM pg_constraint c
        JOIN pg_attribute a
          ON a.attrelid = c.conrelid AND a.attnum = ANY (c.conkey)
        WHERE c.contype = 'f'
          AND c.confrelid = to_regclass('workflow_executions')
          AND (c.conrelid, a.attname) IN (
              (to_regclass('workflow_executions'), 'parent_execution_id'),
              (to_regclass('workflow_execution_logs'), 'execution_id'),
              (to_regclass('schedule_executions'), 'workflow_execution_id')
          )
    LOOP
        EXECUTE format('ALTER TABLE %s DROP CONSTRAINT %I', fk.tbl, fk.conname);
    END LOOP;
END
$$;
