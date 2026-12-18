-- V096: drop indexes on the three hottest tables that no query can use
--
-- Every workflow step updates task_executions three times (dispatched,
-- started, completed), workflow_executions about three times (claim,
-- activation completion, requeue flag) and outbox_queue twice. Each of those
-- updates changes an indexed column (status, claim columns, timestamps), so
-- none is a HOT update: Postgres writes a new entry into every index on the
-- table whose predicate the row matches. Before this migration that was 43
-- indexes on workflow_executions, 29 on task_executions and 17 on outbox_queue.
--
-- Measured on one 4-vCPU machine, fresh database per run, 800 workflows of 10
-- no-op steps, 50 in flight: dropping the 49 indexes that workload never
-- scanned cut Postgres execution time per step by ~20% and raised throughput
-- ~10%. That set includes indexes the workload simply did not exercise
-- (listing, retries, sweeps, multi-tenant and sharded paths), so this
-- migration drops only the 21 that were traced to no query in the engine, or
-- whose every query another index serves at least as well. As in V036, a
-- zero scan count alone was never the reason.
--
-- CONCURRENTLY, so that dropping an index does not block writes to these
-- tables on a live engine; the runner executes it outside a transaction.

-- workflow_executions --------------------------------------------------------

-- Exact duplicates of a unique index on the same column.
DROP INDEX CONCURRENTLY IF EXISTS idx_workflow_exec_execution_id;   -- = workflow_executions_execution_id_key
DROP INDEX CONCURRENTLY IF EXISTS idx_workflow_exec_idempotency;    -- ⊂ workflow_executions_idempotency_key_key

-- Leading columns of another index with the same (or no) predicate.
DROP INDEX CONCURRENTLY IF EXISTS idx_workflow_exec_namespace;      -- idx_workflow_exec_namespace_status
DROP INDEX CONCURRENTLY IF EXISTS idx_workflow_exec_user_id;        -- idx_workflow_exec_user_status
DROP INDEX CONCURRENTLY IF EXISTS idx_workflow_exec_organization;   -- idx_workflow_exec_org_status
DROP INDEX CONCURRENTLY IF EXISTS idx_workflow_exec_workflow_name;  -- idx_workflow_exec_namespace_name; listing searches names with ILIKE, which a btree cannot serve
-- Lookups by execution_id are served by its unique index.
DROP INDEX CONCURRENTLY IF EXISTS idx_workflow_executions_org_namespace_exec;

-- No query filters on these columns. triggered_by and tags are read only by the
-- chronicle query builder, which nothing calls; listing filters by labels, not
-- tags. Claims are found by execution_id; no query looks a run up by the
-- worker that claimed it.
DROP INDEX CONCURRENTLY IF EXISTS idx_workflow_exec_triggered_by;
DROP INDEX CONCURRENTLY IF EXISTS idx_workflow_exec_root;
DROP INDEX CONCURRENTLY IF EXISTS idx_workflow_exec_tags_gin;
DROP INDEX CONCURRENTLY IF EXISTS idx_workflow_executions_claimed_by;

-- task_executions -------------------------------------------------------------

-- Leading columns of another index.
DROP INDEX CONCURRENTLY IF EXISTS idx_task_executions_task_id;          -- idx_task_executions_task_id_lookup, idx_task_executions_retries
DROP INDEX CONCURRENTLY IF EXISTS idx_task_executions_workflow_id;      -- idx_task_executions_workflow_status, idx_task_executions_idempotency_key
DROP INDEX CONCURRENTLY IF EXISTS idx_task_executions_organization_id;  -- idx_task_executions_org_workflow_task
-- Same two columns as idx_task_executions_task_id_lookup; every query that
-- names both gives each an equality.
DROP INDEX CONCURRENTLY IF EXISTS idx_task_executions_workflow_task;
-- Every query on task_queue either leads with workflow_id or names task_queue
-- alone (idx_task_executions_task_queue).
DROP INDEX CONCURRENTLY IF EXISTS idx_task_executions_namespace_queue;

-- Served only repository functions that nothing calls (find_by_service_identity,
-- average_duration_by_type, success_rate_by_type). The timeout watcher's
-- started_at conditions are expressions over status = 'started' rows, which
-- idx_task_executions_status_scheduled_at narrows to.
DROP INDEX CONCURRENTLY IF EXISTS idx_task_executions_service_identity;
DROP INDEX CONCURRENTLY IF EXISTS idx_task_executions_task_type;
DROP INDEX CONCURRENTLY IF EXISTS idx_task_executions_started_at;

-- outbox_queue ----------------------------------------------------------------

-- Leading column of idx_outbox_queue_org_type_status, same predicate.
DROP INDEX CONCURRENTLY IF EXISTS idx_outbox_queue_organization_id;
-- Every pending-row claim names a workflow (idx_outbox_queue_workflow_ordering),
-- a task type (idx_outbox_queue_task_polling) or a queue (the dispatch-by-queue
-- indexes); none filters on status and next_retry_at alone.
DROP INDEX CONCURRENTLY IF EXISTS idx_outbox_claim_tasks;

-- Deliberately KEPT despite zero scans in that workload, because a query needs
-- them: listing (submitted_at, namespace_name, user_status, org_status, parent,
-- labels), workflow and task retries (pending_retry, failed, retry_ready,
-- failures), startup recovery (started_at), sweeps (pending_requeue,
-- claimed_on_node, lease_expiry), sharding (the shard_id indexes), versioning
-- (bound_version), retention (task completed_at), multi-tenant claims
-- (org_type_status, pending_dispatch_by_queue, org_workflow_task) and the
-- timeout watcher (task_queue, execution_id).
