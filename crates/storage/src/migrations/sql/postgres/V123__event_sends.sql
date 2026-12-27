-- event_sends: events a workflow has sent another, not yet delivered.
--
-- A SendEvent command writes its row in the transaction that records the
-- send in the sender's journal, on the sender's database, so the send is
-- either recorded and owed or not made at all. The engine delivers it to the
-- target, which saves it once by send_id, and deletes the row; a row left by
-- a failed delivery or a stopped engine is delivered again later. Before
-- this, the event was written to the target outside any transaction with the
-- send: a delivery that failed was only logged, and a completion applied
-- twice delivered it twice.
--
-- send_id is the sender's execution id and the send's step id, which stays
-- the same on every replay; a worker that sends no step id gets a new one
-- for each send.
CREATE TABLE IF NOT EXISTS event_sends (
    send_id TEXT PRIMARY KEY,
    organization_id UUID,
    namespace TEXT NOT NULL,
    sender_workflow_id TEXT NOT NULL,
    sender_execution_id TEXT NOT NULL,
    target_workflow_id TEXT NOT NULL,
    target_run_id TEXT NOT NULL DEFAULT '',
    event_name TEXT NOT NULL,
    payload BYTEA NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_event_sends_due ON event_sends (next_attempt_at);
