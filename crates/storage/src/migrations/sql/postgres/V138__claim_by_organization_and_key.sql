-- orcher: outside a transaction
-- V138: claim a queue's work organization by organization, key by key
--
-- A turn on a queue with a backlog is a fairness key of one organization: a
-- worker serving every organization takes the organization whose turn it is,
-- then one of its keys. These indexes lead with the organization after the
-- queue, then the key, so that the organizations with ready work, and each
-- one's keys, are listed one index probe each, and a turn's claim reads only
-- that organization's rows of that key.
--
-- Same rows as V109's indexes. Those are no longer read by this release's
-- claims, but engines of the release before still read them, so they are
-- dropped in a later release.
--
-- CONCURRENTLY, as in V109, so building them does not block writes; the
-- runner executes this outside a transaction, statement by statement. A
-- build that fails leaves an invalid index, which is dropped first on a
-- re-run.
-- contract: only an invalid copy left by a failed run of this migration; no release has this index.
DROP INDEX CONCURRENTLY IF EXISTS idx_workflow_executions_claim_by_organization_key;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_workflow_executions_claim_by_organization_key
    ON workflow_executions (task_queue, namespace,
                            (COALESCE(organization_id::text, '')),
                            (COALESCE(fairness_key, organization_id::text, '')),
                            priority DESC, submitted_at)
    WHERE status IN ('pending', 'queued', 'running', 'retrying', 'waiting')
      AND claimed_at IS NULL
      AND cancelled_at IS NULL
      AND NOT awaiting_start;

-- contract: only an invalid copy left by a failed run of this migration; no release has this index.
DROP INDEX CONCURRENTLY IF EXISTS idx_matching_ready_by_organization_key;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_matching_ready_by_organization_key
    ON matching_partitions (namespace, task_queue,
                            (COALESCE(organization_id::text, '')),
                            (COALESCE(payload->>'fairness_key', organization_id::text, '')),
                            (COALESCE((payload->>'priority')::integer, 0)) DESC, created_at)
    WHERE status = 'ready';
