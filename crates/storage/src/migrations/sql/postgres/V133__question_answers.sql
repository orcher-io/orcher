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
