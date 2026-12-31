-- PROTOTYPE, not for a release: measures a narrow claim table.
-- The claim indexes move off workflow_executions to run_claims, kept right
-- by a trigger, so that a claim, completion fence or release changes no
-- indexed column of workflow_executions and is a HOT update there.

CREATE TABLE IF NOT EXISTS run_claims (
    id UUID PRIMARY KEY,
    task_queue VARCHAR(255),
    namespace VARCHAR(255),
    organization_id UUID,
    fairness_key TEXT,
    priority INTEGER,
    submitted_at TIMESTAMPTZ,
    status VARCHAR(50),
    cancelled_at TIMESTAMPTZ,
    awaiting_start BOOLEAN,
    claimed_by TEXT,
    claimed_at TIMESTAMPTZ,
    claim_timeout_at TIMESTAMPTZ,
    claimed_on_node TEXT,
    claimed_by_instance TEXT,
    activation_seq BIGINT,
    completed_activation BIGINT,
    pending_requeue BOOLEAN
);

CREATE INDEX IF NOT EXISTS run_claims_claim ON run_claims
    (task_queue, namespace, priority DESC, submitted_at)
    WHERE status IN ('pending', 'queued', 'running', 'retrying', 'waiting')
      AND claimed_at IS NULL AND cancelled_at IS NULL AND NOT awaiting_start;
CREATE INDEX IF NOT EXISTS run_claims_claim_by_key ON run_claims
    (task_queue, namespace, COALESCE(fairness_key, organization_id::text, ''), priority DESC, submitted_at)
    WHERE status IN ('pending', 'queued', 'running', 'retrying', 'waiting')
      AND claimed_at IS NULL AND cancelled_at IS NULL AND NOT awaiting_start;
CREATE INDEX IF NOT EXISTS run_claims_claim_by_organization ON run_claims
    (task_queue, namespace, organization_id, priority DESC, submitted_at)
    WHERE status IN ('pending', 'queued', 'running', 'retrying', 'waiting')
      AND claimed_at IS NULL AND cancelled_at IS NULL AND NOT awaiting_start;
CREATE INDEX IF NOT EXISTS run_claims_stale ON run_claims (claim_timeout_at)
    WHERE claimed_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS run_claims_on_node ON run_claims (claimed_on_node, claimed_at)
    WHERE claimed_by IS NOT NULL AND claimed_on_node IS NOT NULL
      AND activation_seq > COALESCE(completed_activation, 0);
CREATE INDEX IF NOT EXISTS run_claims_by_instance ON run_claims (claimed_by_instance, claimed_at)
    WHERE claimed_by IS NOT NULL AND claimed_by_instance IS NOT NULL
      AND activation_seq > COALESCE(completed_activation, 0);
CREATE INDEX IF NOT EXISTS run_claims_in_flight_by_key ON run_claims (organization_id, namespace, fairness_key)
    WHERE claimed_by IS NOT NULL AND activation_seq > COALESCE(completed_activation, 0);
CREATE INDEX IF NOT EXISTS run_claims_pending_requeue ON run_claims (id) WHERE pending_requeue;

CREATE OR REPLACE FUNCTION orcher_run_claims_sync() RETURNS trigger AS $$
BEGIN
    IF NEW.status IN ('completed', 'cancelled', 'terminated') THEN
        DELETE FROM run_claims WHERE id = NEW.id;
        RETURN NULL;
    END IF;
    INSERT INTO run_claims VALUES (
        NEW.id, NEW.task_queue, NEW.namespace, NEW.organization_id, NEW.fairness_key,
        NEW.priority, NEW.submitted_at, NEW.status, NEW.cancelled_at, NEW.awaiting_start,
        NEW.claimed_by, NEW.claimed_at, NEW.claim_timeout_at, NEW.claimed_on_node,
        NEW.claimed_by_instance, NEW.activation_seq, NEW.completed_activation, NEW.pending_requeue)
    ON CONFLICT (id) DO UPDATE SET
        task_queue = EXCLUDED.task_queue, namespace = EXCLUDED.namespace,
        organization_id = EXCLUDED.organization_id, fairness_key = EXCLUDED.fairness_key,
        priority = EXCLUDED.priority, submitted_at = EXCLUDED.submitted_at,
        status = EXCLUDED.status, cancelled_at = EXCLUDED.cancelled_at,
        awaiting_start = EXCLUDED.awaiting_start, claimed_by = EXCLUDED.claimed_by,
        claimed_at = EXCLUDED.claimed_at, claim_timeout_at = EXCLUDED.claim_timeout_at,
        claimed_on_node = EXCLUDED.claimed_on_node,
        claimed_by_instance = EXCLUDED.claimed_by_instance,
        activation_seq = EXCLUDED.activation_seq,
        completed_activation = EXCLUDED.completed_activation,
        pending_requeue = EXCLUDED.pending_requeue;
    RETURN NULL;
END
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS run_claims_on_insert ON workflow_executions;
CREATE TRIGGER run_claims_on_insert AFTER INSERT ON workflow_executions
    FOR EACH ROW EXECUTE FUNCTION orcher_run_claims_sync();
DROP TRIGGER IF EXISTS run_claims_on_update ON workflow_executions;
CREATE TRIGGER run_claims_on_update AFTER UPDATE ON workflow_executions
    FOR EACH ROW WHEN ((OLD.status, OLD.task_queue, OLD.namespace, OLD.organization_id,
        OLD.fairness_key, OLD.priority, OLD.submitted_at, OLD.cancelled_at, OLD.awaiting_start,
        OLD.claimed_by, OLD.claimed_at, OLD.claim_timeout_at, OLD.claimed_on_node,
        OLD.claimed_by_instance, OLD.activation_seq, OLD.completed_activation, OLD.pending_requeue)
        IS DISTINCT FROM (NEW.status, NEW.task_queue, NEW.namespace, NEW.organization_id,
        NEW.fairness_key, NEW.priority, NEW.submitted_at, NEW.cancelled_at, NEW.awaiting_start,
        NEW.claimed_by, NEW.claimed_at, NEW.claim_timeout_at, NEW.claimed_on_node,
        NEW.claimed_by_instance, NEW.activation_seq, NEW.completed_activation, NEW.pending_requeue))
    EXECUTE FUNCTION orcher_run_claims_sync();

INSERT INTO run_claims
SELECT id, task_queue, namespace, organization_id, fairness_key, priority, submitted_at, status,
       cancelled_at, awaiting_start, claimed_by, claimed_at, claim_timeout_at, claimed_on_node,
       claimed_by_instance, activation_seq, completed_activation, pending_requeue
FROM workflow_executions
WHERE status NOT IN ('completed', 'cancelled', 'terminated')
ON CONFLICT (id) DO NOTHING;

-- contract: prototype only; these move to run_claims.
DROP INDEX IF EXISTS idx_workflow_executions_claim;
-- contract: prototype only.
DROP INDEX IF EXISTS idx_workflow_executions_claim_by_key;
-- contract: prototype only.
DROP INDEX IF EXISTS idx_workflow_executions_claim_by_organization;
-- contract: prototype only.
DROP INDEX IF EXISTS idx_workflow_executions_claimed_by_instance;
-- contract: prototype only.
DROP INDEX IF EXISTS idx_workflow_executions_claimed_on_node;
-- contract: prototype only.
DROP INDEX IF EXISTS idx_workflow_executions_in_flight_by_key;
-- contract: prototype only.
DROP INDEX IF EXISTS idx_workflow_executions_pending_requeue;
-- contract: prototype only.
DROP INDEX IF EXISTS idx_workflow_executions_poll_available;
-- contract: prototype only.
DROP INDEX IF EXISTS idx_workflow_executions_stale_claims;
-- contract: prototype only; updated_at changes on every update.
DROP INDEX IF EXISTS idx_workflow_exec_retry_in_flight;

-- Room on each page for HOT updates.
ALTER TABLE workflow_executions SET (fillfactor = 80);
