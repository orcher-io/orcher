-- V112: external payload storage
--
-- Payloads too large to travel inline are stored once, outside the journal
-- (PayloadService.StorePayload), and a reference takes their place in every
-- message: a sealed envelope whose encoding is "orcher/external". The engine
-- stores that envelope like any other payload.
--
-- payload_blobs records every stored payload, by organization, namespace and
-- key (the SHA-256 of its bytes). It lives in the primary database, whatever
-- shard the runs that use it are on. With the Postgres backend the bytes are
-- in payload_blob_chunks, as they arrived (up to 1 MiB a row), each row at
-- its offset in the payload; with an object store backend they are in the
-- bucket and the row records where.
--
-- A Postgres upload writes its row incomplete and commits each chunk as it
-- arrives, so no transaction stays open for the length of an upload. The
-- row is marked complete once every byte is in and its hash checked. Only
-- complete rows are unique by key and are ever read; an incomplete one that
-- is abandoned is collected like an unreferenced blob.
--
-- A blob is kept while something refers to it:
--
-- - run_payload_refs: a run whose journal carries the reference. Written by
--   the journal's own statements, in the same transaction as the entries,
--   beside the run (its shard) and deleted with it.
-- - actor_payload_refs: an actor state value that carries it. Kept by the
--   trigger below, so every way state is written is covered, and deleted
--   with the state.
--
-- A blob nothing refers to is collected once it is older than the grace
-- period, which covers an upload whose run has not started yet.

CREATE TABLE IF NOT EXISTS payload_blobs (
    id              UUID PRIMARY KEY,
    organization_id UUID,
    namespace       TEXT NOT NULL,
    payload_key     TEXT NOT NULL,
    size_bytes      BIGINT NOT NULL,
    -- 'postgres', or the object store location the bytes are at.
    location        TEXT NOT NULL,
    complete        BOOLEAN NOT NULL DEFAULT FALSE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- One blob per key in a namespace. organization_id is NULL without tenancy,
-- and NULLs never collide in a plain unique index, so it is folded to a
-- fixed value here.
CREATE UNIQUE INDEX IF NOT EXISTS idx_payload_blobs_key
    ON payload_blobs (
        COALESCE(organization_id, '00000000-0000-0000-0000-000000000000'::uuid),
        namespace,
        payload_key
    )
    WHERE complete;

-- The collector's scan: blobs past the grace period, oldest first.
CREATE INDEX IF NOT EXISTS idx_payload_blobs_created_at
    ON payload_blobs (created_at);

CREATE TABLE IF NOT EXISTS payload_blob_chunks (
    blob_id      UUID NOT NULL REFERENCES payload_blobs (id) ON DELETE CASCADE,
    start_offset BIGINT NOT NULL,
    data         BYTEA NOT NULL,
    PRIMARY KEY (blob_id, start_offset)
);

CREATE TABLE IF NOT EXISTS run_payload_refs (
    execution_id TEXT NOT NULL
                 REFERENCES workflow_executions (execution_id) ON DELETE CASCADE,
    payload_key  TEXT NOT NULL,
    PRIMARY KEY (execution_id, payload_key)
);

-- The collector asks whether any run refers to a key.
CREATE INDEX IF NOT EXISTS idx_run_payload_refs_key
    ON run_payload_refs (payload_key);

CREATE TABLE IF NOT EXISTS actor_payload_refs (
    state_key   VARCHAR(512) NOT NULL
                REFERENCES actor_state (key) ON DELETE CASCADE,
    payload_key TEXT NOT NULL,
    PRIMARY KEY (state_key, payload_key)
);

CREATE INDEX IF NOT EXISTS idx_actor_payload_refs_key
    ON actor_payload_refs (payload_key);

-- Keep actor_payload_refs in step with actor_state.value. Values that carry
-- no reference (nearly all) cost one byte search; only a value that carries
-- one, or replaces one that did, is parsed.
CREATE OR REPLACE FUNCTION orcher_actor_payload_refs() RETURNS trigger AS $$
DECLARE
    marker CONSTANT BYTEA := convert_to('orcher/external', 'UTF8');
    doc    JSONB;
BEGIN
    IF TG_OP = 'UPDATE' AND position(marker IN OLD.value) > 0 THEN
        DELETE FROM actor_payload_refs WHERE state_key = NEW.key;
    END IF;
    IF position(marker IN NEW.value) = 0 THEN
        RETURN NULL;
    END IF;
    BEGIN
        doc := convert_from(NEW.value, 'UTF8')::jsonb;
    EXCEPTION WHEN others THEN
        -- Not JSON, so not an envelope the engine can read.
        RETURN NULL;
    END;
    INSERT INTO actor_payload_refs (state_key, payload_key)
    SELECT DISTINCT NEW.key, k #>> '{}'
    FROM jsonb_path_query(
        doc,
        'strict $.** ? (@.metadata.encoding == "orcher/external").metadata."orcher-payload-key"'
    ) AS k
    ON CONFLICT DO NOTHING;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS actor_payload_refs_on_write ON actor_state;
CREATE TRIGGER actor_payload_refs_on_write
    AFTER INSERT OR UPDATE OF value ON actor_state
    FOR EACH ROW EXECUTE FUNCTION orcher_actor_payload_refs();
