-- V124: answer "does this run already hold this event or send?" from one
-- entry.
--
-- An event is saved in its target's journal once per identity: a client
-- request's id, or a workflow's send id. A send is recorded in its sender's
-- journal once per send id. Both checks match an id inside the entry's
-- payload, which no index covered, so each read the run's whole journal;
-- these partial indexes answer them whatever the run's length, as V077 does
-- for task completions.
--
-- Built CONCURRENTLY, so writes to the journal carry on while they build; a
-- build that fails leaves an invalid index, which is dropped first on a re-run.
-- contract: only an invalid copy left by a failed run of this migration; no release has this index.
DROP INDEX CONCURRENTLY IF EXISTS idx_journal_event_received_identity;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_journal_event_received_identity
    ON workflow_execution_journal (workflow_id, execution_id, (payload->>'identity'))
    WHERE event_type = 'EventReceived';

-- contract: only an invalid copy left by a failed run of this migration; no release has this index.
DROP INDEX CONCURRENTLY IF EXISTS idx_journal_event_sent_send_id;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_journal_event_sent_send_id
    ON workflow_execution_journal (workflow_id, execution_id, (payload->>'send_id'))
    WHERE event_type = 'ExternalEventSent';
