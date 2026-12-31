-- V134: a run held for a saved completion is no claim's candidate.
--
-- While a run has a completion saved and not yet applied whole (V132), it is
-- not handed out. Claims left it out of their candidates with a filter read
-- on every claim, whose cost grows with the number of runs held: past what
-- fits in memory it slows every claim, and a plan made while none were held
-- reads them one by one. A run released while held now keeps a claim time
-- (claimed_at) and no claimant: every claim's candidates, and the indexes
-- that serve them, take only runs with no claim time, so a held run is never
-- read by a claim, however many are held. With no claimant (claimed_by) it
-- holds no worker's place, counts in no work in flight and has no claim to
-- time out, as a released run.
--
-- Kept in the database, whichever engine or release changes the rows:
--   * a release of a held run keeps its claim time;
--   * a completion saved for a run with none takes one;
--   * the saved completion's removal, applied whole or forgotten, takes the
--     claim time of a run it held, so it is a candidate again.
--
-- Each looks one row up by its key, with the index whatever the plan: one
-- made while a table was empty, and kept, read it whole instead, for every
-- run released or claimed.

-- Creating a trigger waits for every transaction using its table, and every
-- write to workflow_executions waits behind it: give up rather than stall
-- them (the migration is retried).
SET LOCAL lock_timeout = '5s';

-- Whether the run `run` has a completion saved and not yet applied whole:
-- the check every claim and release makes of the rows it chose.
CREATE OR REPLACE FUNCTION orcher_completion_saved(run TEXT)
RETURNS BOOLEAN
LANGUAGE sql STABLE
SET enable_seqscan = off
AS $$ SELECT EXISTS (SELECT 1 FROM unfinished_completions WHERE execution_id = run) $$;

CREATE OR REPLACE FUNCTION orcher_keep_held_run_out_of_claims()
RETURNS trigger AS $$
BEGIN
    IF orcher_completion_saved(NEW.execution_id) THEN
        NEW.claimed_at := OLD.claimed_at;
        NEW.claimed_by := NULL;
        NEW.claim_timeout_at := NULL;
        NEW.claim_renewed_at := NULL;
        NEW.claimed_on_node := NULL;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql SET enable_seqscan = off;

-- contract: workflow_executions_held_run_kept_out is new in V134; no released engine has or uses it.
DROP TRIGGER IF EXISTS workflow_executions_held_run_kept_out ON workflow_executions;
CREATE TRIGGER workflow_executions_held_run_kept_out
    BEFORE UPDATE OF claimed_at ON workflow_executions
    FOR EACH ROW
    WHEN (OLD.claimed_at IS NOT NULL AND NEW.claimed_at IS NULL)
    EXECUTE FUNCTION orcher_keep_held_run_out_of_claims();

CREATE OR REPLACE FUNCTION orcher_hold_run_for_saved_completion()
RETURNS trigger AS $$
BEGIN
    -- Locked before it is read: a release under way, which read no saved
    -- completion and so cleared the claim time, commits first, and the
    -- claim time is then read as it left it.
    PERFORM 1 FROM workflow_executions
    WHERE execution_id = NEW.execution_id
    FOR UPDATE;
    UPDATE workflow_executions
    SET claimed_at = NOW()
    WHERE execution_id = NEW.execution_id
      AND claimed_at IS NULL;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql SET enable_seqscan = off;

-- contract: unfinished_completions_hold_run is new in V134; no released engine has or uses it.
DROP TRIGGER IF EXISTS unfinished_completions_hold_run ON unfinished_completions;
CREATE TRIGGER unfinished_completions_hold_run
    AFTER INSERT ON unfinished_completions
    FOR EACH ROW
    EXECUTE FUNCTION orcher_hold_run_for_saved_completion();

-- The run's row is locked before it is read, so a release that read the
-- saved completion still there, and kept the claim time, has committed
-- first, and one that comes after reads it gone.
CREATE OR REPLACE FUNCTION orcher_free_run_of_saved_completion()
RETURNS trigger AS $$
DECLARE
    held BOOLEAN;
BEGIN
    SELECT claimed_by IS NULL AND claimed_at IS NOT NULL INTO held
    FROM workflow_executions
    WHERE execution_id = OLD.execution_id
    FOR UPDATE;
    IF held THEN
        UPDATE workflow_executions
        SET claimed_at = NULL
        WHERE execution_id = OLD.execution_id;
    END IF;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql SET enable_seqscan = off;

-- contract: unfinished_completions_free_run is new in V134; no released engine has or uses it.
DROP TRIGGER IF EXISTS unfinished_completions_free_run ON unfinished_completions;
CREATE TRIGGER unfinished_completions_free_run
    AFTER DELETE ON unfinished_completions
    FOR EACH ROW
    EXECUTE FUNCTION orcher_free_run_of_saved_completion();

-- Runs held now, released before this.
UPDATE workflow_executions we
SET claimed_at = NOW()
FROM unfinished_completions u
WHERE u.execution_id = we.execution_id
  AND we.claimed_at IS NULL;
