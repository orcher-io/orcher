-- V119: remember when a worker process's claims were last released
--
-- A worker process whose stream to the engine drops opens another and asks
-- to resume its earlier session: to keep running what it holds and complete
-- it as if nothing happened. That is only right while the engine still holds
-- those claims for it. They are released once the process has gone unseen
-- past its grace, by whichever engine judges it gone, which need not be the
-- engine the new stream reaches. released_at records when that judgment was
-- last made, in the same statement that makes it, so any engine can tell a
-- resuming process whether its claims outlived its earlier session: they did
-- unless a release was made after that session opened.
--
-- A nullable column with no default changes only the catalogue; the lock it
-- takes is bounded, as in V060.
SET LOCAL lock_timeout = '5s';

ALTER TABLE worker_instances
    ADD COLUMN IF NOT EXISTS released_at TIMESTAMPTZ;
