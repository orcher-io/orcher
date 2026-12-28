-- V127: which databases a workflow id's runs can be on.
--
-- Every run of a workflow id is written to one database, the one the id
-- routes to, so the id's hold (a unique index) sees all of its open runs.
-- Which database that is depends on the list of databases the engine runs
-- with: a database added to the list moves some ids to it, while their
-- earlier runs stay where they were written. So a start under a workflow id
-- read every database for the id's runs, and with one database down, every
-- such start, child workflows' too, waited for it.
--
-- Each database now has an identity of its own, and the primary keeps every
-- list of databases engines have run with. A start reads only the databases
-- its id routes to under one of those lists. Runs written before the lists
-- were kept may be anywhere: until a check finds every run of a workflow id
-- on one of its id's databases, starts read every database, as before.

-- This database's identity. A copy of the database (a restore, a replica
-- promoted in its place) keeps it, and is the same database.
CREATE TABLE IF NOT EXISTS database_identity (
    only_row   BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (only_row),
    id         UUID NOT NULL DEFAULT gen_random_uuid(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
INSERT INTO database_identity DEFAULT VALUES ON CONFLICT (only_row) DO NOTHING;

-- On the primary: each list of databases engines have run with, by the
-- databases' identities in the order engines were given them, with the
-- number of virtual shards. `complete` is false only on the first list
-- recorded over runs written before: their places are not known until
-- checked.
CREATE TABLE IF NOT EXISTS database_layouts (
    databases   UUID[] NOT NULL,
    vshards     INTEGER NOT NULL,
    complete    BOOLEAN NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (databases, vshards)
);

-- On the primary: when runs' places were last checked, so one engine at a
-- time checks them.
CREATE TABLE IF NOT EXISTS database_layout_checks (
    only_row   BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (only_row),
    checked_at TIMESTAMPTZ NOT NULL
);
