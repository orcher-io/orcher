-- ready_at: when a run last became ready to be handed out, so that
-- orcher_schedule_to_start_seconds measures how long its activation waited
-- for a worker, not how long the run has existed.
--
-- Set by every statement that releases a run's claim (it is ready from then,
-- or from when its wake-up was deferred, pending_requeue_at) and by the
-- release of a delayed start. NULL for a run never released: it has been
-- ready since start_after for a delayed start, otherwise since submitted_at.
--
-- Nullable without a default, so adding it rewrites nothing and takes its
-- lock only for an instant; older engines name their columns and never see
-- it.
ALTER TABLE workflow_executions ADD COLUMN IF NOT EXISTS ready_at TIMESTAMPTZ;

COMMENT ON COLUMN workflow_executions.ready_at IS
    'When the run last became ready to be handed out; NULL: since start_after, or submitted_at';
