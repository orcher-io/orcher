-- orcher: outside a transaction
-- V109: claim a queue's work key by key
--
-- Fairness step 3 (#12): on a queue where several fairness keys have ready
-- work, a claim takes the key whose turn it is, then that key's highest
-- priority, oldest work. These indexes lead with the key after the queue, so
-- that claim reads one key's rows and never passes over another's, and so
-- the keys with ready work on a queue can be listed one index probe per key
-- rather than by reading the backlog.
--
-- Same rows as the plain claim indexes (V069 for runs, V098 for tasks), with
-- the key the claim computes: its own, else its organization's, else empty.
--
-- CONCURRENTLY, as in V061, so building them does not block writes; the
-- runner executes this outside a transaction, statement by statement.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_workflow_executions_claim_by_key
    ON workflow_executions (task_queue, namespace,
                            (COALESCE(fairness_key, organization_id::text, '')),
                            priority DESC, submitted_at)
    WHERE status IN ('pending', 'queued', 'running', 'retrying', 'waiting')
      AND claimed_at IS NULL
      AND cancelled_at IS NULL
      AND NOT awaiting_start;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_matching_ready_by_key
    ON matching_partitions (namespace, task_queue,
                            (COALESCE(payload->>'fairness_key', organization_id::text, '')),
                            (COALESCE((payload->>'priority')::integer, 0)) DESC, created_at)
    WHERE status = 'ready';
