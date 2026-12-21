-- V111: run streams
--
-- A running task appends chunks to named streams of its workflow run
-- (AppendRunStream), and clients read them from an offset (ReadRunStream),
-- so a run's output can be followed while it runs and picked up again after
-- a disconnect. The run's result stays the full answer.
--
-- run_streams holds one row per (run, stream): the next offset to give out,
-- and whether the stream is sealed. An append locks the row (its upsert), so
-- appends to one stream take offsets one after another, without gaps. A
-- stream is sealed once its run has ended; sealing takes the same row lock,
-- so a reader that sealed a stream has seen every chunk it will ever hold.
--
-- run_stream_chunks holds the chunks. A chunk is identified for retries by
-- (task_id, attempt, writer_seq): a resent append finds the chunk it stored
-- the first time instead of storing it again. payload is the encoded Payload
-- message, opaque to the database.
--
-- Both are kept beside the run, in the same database, and go with it.

CREATE TABLE IF NOT EXISTS run_streams (
    execution_id TEXT NOT NULL
                 REFERENCES workflow_executions (execution_id) ON DELETE CASCADE,
    stream       TEXT NOT NULL,
    next_offset  BIGINT NOT NULL DEFAULT 0,
    sealed       BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (execution_id, stream)
);

CREATE TABLE IF NOT EXISTS run_stream_chunks (
    execution_id TEXT NOT NULL,
    stream       TEXT NOT NULL,
    chunk_offset BIGINT NOT NULL,
    task_id      TEXT NOT NULL,
    attempt      INTEGER NOT NULL,
    writer_seq   BIGINT NOT NULL,
    payload      BYTEA NOT NULL,
    appended_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (execution_id, stream, chunk_offset),
    UNIQUE (execution_id, stream, task_id, attempt, writer_seq),
    FOREIGN KEY (execution_id, stream)
        REFERENCES run_streams (execution_id, stream) ON DELETE CASCADE
);
