-- V132: a workflow completion takes effect whole or not at all.
--
-- A completion's commands were applied one by one, each in its own
-- transaction. An engine that stopped part way, or a write that failed,
-- left some applied and the rest never: a recorded value made the worker
-- skip, on replay, the code whose send or task had not been applied, and
-- they were lost. A completion with more than one command is now saved here
-- before it is applied, and removed in the transaction that records its
-- activation applied. While a run has one here it is not handed out, and a
-- sweep applies what is left, from the completion as the worker sent it.

CREATE TABLE IF NOT EXISTS unfinished_completions (
    execution_id TEXT PRIMARY KEY,
    activation_seq BIGINT NOT NULL,
    organization_id UUID,
    request BYTEA NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    saved_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_unfinished_completions_due
    ON unfinished_completions (next_attempt_at);
