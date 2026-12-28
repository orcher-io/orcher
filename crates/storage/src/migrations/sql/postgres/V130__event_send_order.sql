-- V130: events one workflow sends another arrive in the order sent.
--
-- A send whose delivery failed was retried after a backoff, while a later
-- send from the same run to the same workflow could be delivered at once,
-- so the target saw them out of order. Each owed send now has a number, in
-- the order its sender recorded it, and a send is delivered only once no
-- earlier send from the same run to the same target is owed.
--
-- Rows owed when this runs are numbered in the order they were made.

ALTER TABLE event_sends ADD COLUMN IF NOT EXISTS seq BIGINT;
CREATE SEQUENCE IF NOT EXISTS event_sends_seq OWNED BY event_sends.seq;
UPDATE event_sends s
SET seq = n.seq
FROM (
    SELECT send_id, nextval('event_sends_seq') AS seq
    FROM (SELECT send_id FROM event_sends WHERE seq IS NULL ORDER BY created_at, send_id) o
) n
WHERE s.send_id = n.send_id;
ALTER TABLE event_sends ALTER COLUMN seq SET DEFAULT nextval('event_sends_seq');

CREATE INDEX IF NOT EXISTS idx_event_sends_order
    ON event_sends (sender_execution_id, target_workflow_id, target_run_id, seq);
