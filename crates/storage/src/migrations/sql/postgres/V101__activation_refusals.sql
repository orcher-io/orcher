-- V101: activation refusals
--
-- A worker whose code does not replay a run's history hands the activation
-- back instead of failing the run, and the run is offered again with backoff
-- until a worker whose code replays it takes it. Without a record of why, such
-- a run looks like an idle RUNNING one. This keeps, per run, the latest
-- refusal: where the code disagrees with the history (as a release check's
-- ReplayDiverged), how many refusals in a row, when, and by which worker and
-- release.
--
-- Kept beside the run, in the same database, and written in the same
-- transaction that gives the refused activation's claim back.
--
-- A refusal stands only while the run has not moved since: since_completed is
-- the run's completed_activation when it was recorded, and a run whose
-- completed_activation has passed it, or that has ended, is not blocked. So
-- the completion path writes nothing here; a later refusal of a run that moved
-- in between starts the count over.

CREATE TABLE IF NOT EXISTS activation_refusals (
    execution_id     TEXT PRIMARY KEY
                     REFERENCES workflow_executions (execution_id) ON DELETE CASCADE,
    since_completed  BIGINT NOT NULL,
    attempts         INTEGER NOT NULL,
    first_refused_at TIMESTAMPTZ NOT NULL,
    last_refused_at  TIMESTAMPTZ NOT NULL,
    worker_identity  TEXT NOT NULL,
    version_id       TEXT,
    -- Where the code first disagrees with the history (ReplayDiverged).
    kind             TEXT NOT NULL,
    step_id          TEXT,
    entry_id         BIGINT,
    description      TEXT NOT NULL,
    expected         TEXT,
    actual           TEXT
);
