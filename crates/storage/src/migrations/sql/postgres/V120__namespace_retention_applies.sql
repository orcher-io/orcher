-- V120: apply a namespace's retention only where it was set
--
-- Every namespace has carried retention_period_days since V019, 7 by
-- default, and retention never read it: runs were kept for the engine's
-- [retention] workflow_executions period (90 days by default) in every
-- namespace. Applying the stored values now would delete months of history
-- in every namespace left at the default. So a namespace's own period applies
-- only once it is set again, through the API; until then the engine's does.
-- retention_period_days stays as it is, NOT NULL, for engines that read it.
--
-- A column with a constant default changes only the catalogue; the lock it
-- takes is bounded, as in V060.
SET LOCAL lock_timeout = '5s';

ALTER TABLE namespaces
    ADD COLUMN IF NOT EXISTS retention_applies BOOLEAN NOT NULL DEFAULT false;

COMMENT ON COLUMN namespaces.retention_applies IS
    'Whether retention_period_days applies to this namespace''s runs; when false the engine''s own retention period does';
