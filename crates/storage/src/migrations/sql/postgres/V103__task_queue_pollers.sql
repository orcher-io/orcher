-- V103: which worker processes poll each task queue, and when last
--
-- A run whose queue nobody polls sits claimable with nothing to say why: the
-- engine knew which processes polled it (V060) but not which queues. Every
-- engine already writes the processes it sees polling every few seconds; it
-- now writes, in the same pass, the queues they polled and for what (a
-- workflow poll or a task poll). Read by the task queue endpoint, which lists
-- a queue's recent pollers next to its backlog.
--
-- organization_id is the nil UUID for a poll that names no organization, as
-- in worker_instances. kind is 'workflow' or 'task'. Rows are deleted with
-- the processes' own rows in worker_instances, once nobody has seen them for
-- longer than a claim lasts, so the table holds the last minutes of polling.
CREATE TABLE IF NOT EXISTS task_queue_pollers (
    organization_id UUID NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    namespace TEXT NOT NULL,
    task_queue TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('workflow', 'task')),
    worker_instance_id TEXT NOT NULL,
    identity TEXT NOT NULL DEFAULT '',
    last_seen TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (organization_id, namespace, task_queue, kind, worker_instance_id)
);

CREATE INDEX IF NOT EXISTS idx_task_queue_pollers_last_seen
    ON task_queue_pollers (last_seen);
