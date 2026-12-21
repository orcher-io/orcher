-- V114: actor streams
--
-- An actor operation appends chunks to named streams of the actor instance it
-- runs on (AppendRunStream with an actor writer), and clients read them from
-- an offset (ReadActorStream), for example a conversation actor's replies as
-- they are written. A stream belongs to the instance, not to one operation:
-- its offsets count from 0 without gaps across every operation that appends
-- to it, and each chunk names the operation that wrote it.
--
-- actor_streams holds one row per (instance, stream). stream_key identifies
-- it: a hash of the organization, actor name, key and stream name, which is
-- also what an append notifies, so a read can wait on a stream that does not
-- exist yet. next_offset is the offset the next chunk gets; an append locks
-- the row (its upsert), so appends to one stream take offsets one after
-- another. first_offset is the lowest offset still held: an instance never
-- ends, so old chunks are trimmed by age or count instead, under the same row
-- lock, and first_offset moves up.
--
-- actor_stream_chunks holds the chunks. A chunk is identified for retries by
-- (operation_id, attempt, writer_seq): a resent append finds the chunk it
-- stored the first time instead of storing it again. payload is the encoded
-- Payload message, opaque to the database.
--
-- Actor state lives in the primary database, and so do its streams.

CREATE TABLE IF NOT EXISTS actor_streams (
    id BIGSERIAL PRIMARY KEY,
    stream_key TEXT NOT NULL UNIQUE,
    organization_id UUID,
    actor_name TEXT NOT NULL,
    actor_key TEXT NOT NULL,
    stream TEXT NOT NULL,
    next_offset BIGINT NOT NULL DEFAULT 0,
    first_offset BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS actor_stream_chunks (
    stream_id BIGINT NOT NULL REFERENCES actor_streams (id) ON DELETE CASCADE,
    chunk_offset BIGINT NOT NULL,
    operation_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    writer_seq BIGINT NOT NULL,
    payload BYTEA NOT NULL,
    appended_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (stream_id, chunk_offset),
    -- Finds a resent chunk, and an operation's chunks for a read narrowed to
    -- that operation.
    UNIQUE (stream_id, operation_id, attempt, writer_seq)
);
