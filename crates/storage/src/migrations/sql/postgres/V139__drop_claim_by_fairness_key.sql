-- orcher: outside a transaction
-- V139: drop V109's claim-by-key indexes
--
-- V138's indexes lead with the organization, then the fairness key, and
-- serve every read V109's served: the list of each queue's keys with ready
-- work, and a turn's claim of one key. Dropped, each run or task that
-- becomes claimable again writes one index entry fewer.
--
-- A contract step: it ships in the release after the one that added V138,
-- so that a rollback by one minor still finds every index it reads.
--
-- CONCURRENTLY, so that dropping them does not block writes; the runner
-- executes this outside a transaction, statement by statement.

-- contract: since V138 the release before reads idx_workflow_executions_claim_by_organization_key instead
DROP INDEX CONCURRENTLY IF EXISTS idx_workflow_executions_claim_by_key;

-- contract: since V138 the release before reads idx_matching_ready_by_organization_key instead
DROP INDEX CONCURRENTLY IF EXISTS idx_matching_ready_by_key;
