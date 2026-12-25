-- V098: hand a queue's waiting tasks out by priority, then age
--
-- A workflow can give a task a dispatch priority (ScheduleTask.priority,
-- higher first, 0 the default). The task's row records it, and a retry keeps
-- its first attempt's: no index reads it, so writing it costs nothing more
-- and the row's updates stay eligible for Postgres's in-place path.
--
-- The dispatch carries it in its payload, as it carries the queue it is
-- matched on, and the claims that hand dispatches to a poll take the highest
-- priority first, oldest first within one. The indexes those claims read in
-- order gain the priority between the queue and the age, so a claim still
-- stops at the first row it can take. A payload written before this, with
-- no priority, counts as 0. The new indexes are built before the old ones are
-- dropped, CONCURRENTLY, so the claims are never left without one and writes
-- are never blocked.
ALTER TABLE task_executions ADD COLUMN IF NOT EXISTS priority INTEGER NOT NULL DEFAULT 0;

-- The claim of a poll made for an organization (V068).
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_outbox_pending_dispatch_by_queue_priority
    ON outbox_queue (organization_id, (payload->>'task_queue'), (payload->>'namespace'),
                     (COALESCE((payload->>'priority')::integer, 0)) DESC, created_at)
    WHERE status = 'pending' AND task_type = 'dispatch_task';

DROP INDEX CONCURRENTLY IF EXISTS idx_outbox_pending_dispatch_by_queue;

-- The claim of a poll made for no organization (V014).
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_outbox_queue_task_queue_match_priority
    ON outbox_queue ((payload->>'task_queue'), (payload->>'namespace'),
                     (COALESCE((payload->>'priority')::integer, 0)) DESC, created_at)
    WHERE status = 'pending' AND task_type = 'dispatch_task';

DROP INDEX CONCURRENTLY IF EXISTS idx_outbox_queue_task_queue_match;

-- The matching layer's claim (V031).
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_matching_ready_priority
    ON matching_partitions (namespace, task_queue,
                            (COALESCE((payload->>'priority')::integer, 0)) DESC, created_at)
    WHERE status = 'ready';

DROP INDEX CONCURRENTLY IF EXISTS idx_matching_ready;
