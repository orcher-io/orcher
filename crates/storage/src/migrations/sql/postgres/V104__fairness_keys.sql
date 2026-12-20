-- V104: the key a run's work is shared out by, and its weight
--
-- Fairness step 2 (#12). A run may name a fairness key and a weight when it
-- is started; its tasks and children take them unless they set their own.
-- Every handout path asks one gate in the engine whether the key is within
-- the in-flight cap and handout rate its namespace sets, scaled by the
-- weight. NULL is the default: the key is the run's organization (the empty
-- key for none), and the weight 1. Readers resolve it as
-- COALESCE(fairness_key, organization_id::text, '').
--
-- Nullable columns with no default change only the catalogue. SET LOCAL
-- holds for this migration only, which the runner executes inside a
-- transaction.
SET LOCAL lock_timeout = '5s';

ALTER TABLE workflow_executions
    ADD COLUMN IF NOT EXISTS fairness_key TEXT,
    ADD COLUMN IF NOT EXISTS fairness_weight REAL;

ALTER TABLE task_executions
    ADD COLUMN IF NOT EXISTS fairness_key TEXT,
    ADD COLUMN IF NOT EXISTS fairness_weight REAL;
