-- orcher: outside a transaction
-- V112: rate limits a task counts against, such as a model provider's
--
-- A task may name a rate-limit key (ScheduleTask.rate_limit), such as
-- "openai/gpt-4o", which every run of its namespace shares, and how much of
-- the key's token limit it is expected to use. The namespace's settings give
-- each key its limits (rate_limit.<key>.requests_per_minute,
-- .tokens_per_minute, .max_in_flight). The gate that holds a key's tasks
-- back once a limit is spent counts the attempts each key has running
-- through the partial index below, as V106 does for fairness keys.
--
-- The key and cost are kept from the command's metadata on every attempt, so
-- a retry counts against the same limit.
ALTER TABLE task_executions ADD COLUMN IF NOT EXISTS rate_limit_key TEXT;
ALTER TABLE task_executions ADD COLUMN IF NOT EXISTS rate_limit_cost BIGINT;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_task_executions_in_flight_by_rate_limit
    ON task_executions (organization_id, namespace, rate_limit_key)
    WHERE status = 'started' AND rate_limit_key IS NOT NULL;

-- A key the service behind it refused over its own limit, and until when:
-- every engine reads these a few times a second and hands out none of the
-- key's tasks until then. A row past its time is ignored, and replaced by
-- the next refusal.
CREATE TABLE IF NOT EXISTS rate_limit_pauses (
    organization_id UUID,
    namespace TEXT NOT NULL,
    rate_limit_key TEXT NOT NULL,
    paused_until TIMESTAMPTZ NOT NULL
);

CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS uq_rate_limit_pauses
    ON rate_limit_pauses (
        COALESCE(organization_id, '00000000-0000-0000-0000-000000000000'::uuid),
        namespace,
        rate_limit_key
    );
