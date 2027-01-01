-- V136: an actor worker may name how often it heartbeats when it registers.
--
-- Every wait the engine counts on a worker's heartbeats (still healthy, gone,
-- forgotten) is set for a worker heartbeating every 10 seconds. One that
-- names another interval, kept here with its registration, has each of those
-- waits scaled by its interval over 10 seconds. NULL is a worker that named
-- none: the waits stay as they were. The engine keeps a named interval within
-- 1 to 60 seconds.
--
-- Engines before this one ignore the column and count every worker's waits
-- as before.

ALTER TABLE actor_services
    ADD COLUMN IF NOT EXISTS heartbeat_interval_secs DOUBLE PRECISION;
ALTER TABLE actor_draining_registrations
    ADD COLUMN IF NOT EXISTS heartbeat_interval_secs DOUBLE PRECISION;
