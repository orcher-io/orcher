-- V133: a worker's answers to a run's queries and updates, kept for the
-- engine where the question waits.
--
-- A question waits in memory on the engine that handed out the activation
-- carrying it, and the worker's completion goes to the engine that owns the
-- run. While engines disagree on who owns it, as one starts, stops or comes
-- back, the two differ, and the answer reached an engine with nothing
-- waiting for it. The engine that takes the completion now keeps such an
-- answer here before the activation counts as completed, and the engine
-- where the question waits takes it from here.
--
-- An update's answer is journaled where it arrives instead (carried_updates,
-- below); only an update no record names, handed out by an engine from
-- before these were written, is kept here.
--
-- kind: 1 a query, 2 an update. answer: the worker's QueryResult or
-- UpdateResult, encoded; NULL for an update whose answer was past what a run
-- may keep, as a record that it ran. A run keeps a bounded number; rows are
-- removed when taken, with their run, and swept once old.

CREATE TABLE IF NOT EXISTS question_answers (
    execution_id TEXT NOT NULL,
    kind SMALLINT NOT NULL,
    question_id TEXT NOT NULL,
    activation BIGINT NOT NULL,
    answer BYTEA,
    saved_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (execution_id, kind, question_id)
);

CREATE INDEX IF NOT EXISTS idx_question_answers_saved_at ON question_answers (saved_at);

-- The updates handed out with an activation, as they went: each one's type
-- and arguments, written before the activation goes out. The engine that
-- takes the worker's answer journals the update (UpdateAccepted, then
-- UpdateCompleted) from this, in the transaction that records the
-- activation completed, whether or not a caller still waits for it and on
-- whichever engine: a worker that ran an update has it in the run's history
-- for replay.
--
-- activation: the last activation that carried it, NULL once that one was
-- handed back unrun. earlier_may_run: an earlier activation that carried it
-- was not handed back (it completed, or was taken from its worker), so its
-- worker may still run it. A hand-back of the last carrier deletes the row
-- unless an earlier one may run it; the row also goes when its update is
-- answered, with its run, and once old. A run keeps a bounded number and
-- size; an update past them waits for a later activation.
CREATE TABLE IF NOT EXISTS carried_updates (
    execution_id TEXT NOT NULL,
    update_id TEXT NOT NULL,
    activation BIGINT,
    earlier_may_run BOOLEAN NOT NULL DEFAULT FALSE,
    update_type TEXT NOT NULL,
    args BYTEA NOT NULL,
    carried_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (execution_id, update_id)
);

CREATE INDEX IF NOT EXISTS idx_carried_updates_carried_at ON carried_updates (carried_at);
