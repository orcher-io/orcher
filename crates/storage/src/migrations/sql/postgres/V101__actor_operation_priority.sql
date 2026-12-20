-- V101: hand actor operations waiting for a worker out by priority, then age
--
-- An invoke can give its operation a dispatch priority (InvokeOperation's
-- priority, higher first, 0 the default). The operation's row records it,
-- and a poll claims the highest priority first, oldest first within one, as
-- a queue's tasks are claimed (V098). The index the claim reads in order
-- gains the priority between the handler and the age; it is built before the
-- old one is dropped, so the claim is never left without one.
ALTER TABLE actor_ready_operations ADD COLUMN IF NOT EXISTS priority INTEGER NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS idx_actor_ready_operations_handler_priority
    ON actor_ready_operations (actor_name, operation, priority DESC, seq);

DROP INDEX IF EXISTS idx_actor_ready_operations_handler;
