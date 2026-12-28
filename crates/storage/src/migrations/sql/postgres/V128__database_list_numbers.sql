-- V128: a number for each list of databases, carried in the ids of new runs.
--
-- A run's database was worked out from its id and the number of databases.
-- Adding a database changed that answer for runs already written, and while
-- engines were restarted one at a time with the new list, engines with the
-- old list and with the new one sent one run's rows to different databases:
-- work was lost or done twice.
--
-- Each list now has a number, and a new run's id carries the number of the
-- list in use when it was made, so every engine finds its database from the
-- id alone, now and after any later change. Runs whose ids carry no number,
-- those written before, belong to the first list. New runs use a list only
-- once every running engine has it: each engine says which list it runs
-- with, and the list in use moves on when none runs an older one.

ALTER TABLE database_layouts ADD COLUMN IF NOT EXISTS epoch INTEGER;
UPDATE database_layouts l
SET epoch = n.number
FROM (
    SELECT databases, vshards,
           (row_number() OVER (ORDER BY recorded_at, databases::text)) - 1 AS number
    FROM database_layouts
) n
WHERE l.databases = n.databases AND l.vshards = n.vshards AND l.epoch IS NULL;
-- contract: database_layouts is new since v0.7.21 (V127); no released engine reads or writes it.
ALTER TABLE database_layouts ALTER COLUMN epoch SET NOT NULL;
-- contract: database_layouts is new since v0.7.21 (V127); no released engine reads or writes it.
CREATE UNIQUE INDEX IF NOT EXISTS uq_database_layouts_epoch ON database_layouts (epoch);

-- The list new runs are made under.
CREATE TABLE IF NOT EXISTS database_layout_active (
    only_row BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (only_row),
    epoch    INTEGER NOT NULL,
    since    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
INSERT INTO database_layout_active (epoch)
SELECT MAX(epoch) FROM database_layouts HAVING COUNT(*) > 0
ON CONFLICT (only_row) DO NOTHING;

-- Which list each running engine has, said every few seconds.
CREATE TABLE IF NOT EXISTS engine_database_lists (
    engine_id TEXT PRIMARY KEY,
    epoch     INTEGER NOT NULL,
    seen_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
