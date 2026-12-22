-- V116: the timeout watcher's workflow sweeps read only open runs
--
-- Every few seconds, on every engine, the timeout watcher looks for runs past
-- their execution or run timeout, and for cancelled runs past their cleanup
-- deadline. Both asked for runs whose status is not one a run ends in. A
-- `NOT IN` cannot be read through an index, so the first read every run the
-- database ever held, and the second every run ever given a cancel deadline:
-- a cancelled run keeps its deadline after it ends. Their reads grew with the
-- database's history, not with its open work. Measured with 400,000 ended
-- runs and 200 open ones: the timeout sweep scanned all 400,000 (41 ms), the
-- cancel sweep the 100,000 cancelled ones (22 ms), every five seconds.
--
-- The sweeps now name the open statuses (OPEN_RUN_STATUSES). For the timeout
-- sweep that is enough: idx_workflow_exec_status reads only the statuses
-- named, so it needs no index of its own, and the runs table, updated several
-- times per step, gets no new one. The cancel sweep's index is replaced by one
-- that holds only the runs it can return.
--
-- CONCURRENTLY, so that building it does not block writes to the runs on a
-- live engine; the runner executes this file outside a transaction.

-- The cancel sweep: runs with a cleanup deadline that can still be ended,
-- open or failed with a retry still to settle. It replaces the index over
-- every run that was ever given a deadline, which nothing else reads.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_workflow_executions_cancel_deadline_open
    ON workflow_executions (cancel_deadline)
    WHERE cancel_deadline IS NOT NULL
      AND (status IN ('pending', 'queued', 'running', 'paused', 'retrying', 'waiting')
           OR (status IN ('failed', 'timed_out') AND retries_settled_at IS NULL));

DROP INDEX CONCURRENTLY IF EXISTS idx_workflow_executions_cancel_deadline;
