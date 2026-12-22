-- V117: run migration
--
-- A run binds to the release that first activates it and, until now, stayed
-- there however many releases came after: a fix never reached a long run, and
-- an old release's workers had to run until its last run finished. Now a run
-- bound to an older release moves to the queue's current release at its next
-- activation, if the current release's code replays its history. The
-- activation goes to a worker of the current release as a candidate; if that
-- worker completes it, the run is rebound with the completion. If the code
-- does not replay the history, the run is pinned to its own release for good,
-- and a worker of its own release takes the activation at once.

-- Whether runs move, per queue: 'checked' (the default) moves a run whose
-- replay passes, 'pinned' keeps every run on its release, 'manual' moves runs
-- only when an operator moves the ones a release check found replay.
ALTER TABLE task_queue_releases
    ADD COLUMN IF NOT EXISTS move_policy TEXT NOT NULL DEFAULT 'checked'
        CHECK (move_policy IN ('checked', 'pinned', 'manual'));

-- When a worker of the current release that answers candidate activations
-- last polled the queue. Only while one has polled lately does a run on an
-- older release wait for it: otherwise its own release keeps serving it, so
-- a current release with no such workers stalls nothing.
ALTER TABLE task_queue_releases
    ADD COLUMN IF NOT EXISTS candidates_seen_at TIMESTAMPTZ;

-- A workflow type whose policy differs from its queue's.
CREATE TABLE IF NOT EXISTS workflow_type_move_policies (
    organization_id UUID,
    namespace       TEXT NOT NULL,
    task_queue      TEXT NOT NULL,
    workflow_type   TEXT NOT NULL,
    move_policy     TEXT NOT NULL CHECK (move_policy IN ('checked', 'pinned', 'manual')),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT workflow_type_move_policies_key
        UNIQUE NULLS NOT DISTINCT (organization_id, namespace, task_queue, workflow_type)
);

-- The release a claimed activation would move the run to: set by a claim that
-- hands a run bound to one release to a worker of another (a candidate
-- activation), NULL for every other claim. Applying the activation's
-- completion rebinds the run to it; a refusal pins the run instead.
ALTER TABLE workflow_executions
    ADD COLUMN IF NOT EXISTS moving_to TEXT;

-- A release whose code does not replay a run: the run is never offered to it
-- again. Written when a candidate activation is refused, and when a release
-- check finds the run diverges. Lives with the run, so on the run's own
-- database.
CREATE TABLE IF NOT EXISTS release_pins (
    execution_id    TEXT NOT NULL,
    version_id      TEXT NOT NULL,
    organization_id UUID,
    pinned_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- 'candidate' (a worker refused the run) or 'check' (a release check
    -- found it diverges).
    source          TEXT NOT NULL CHECK (source IN ('candidate', 'check')),
    -- Where and why, as the worker reported it: kind, step_id, entry_id,
    -- description, expected, actual.
    detail          JSONB,
    PRIMARY KEY (execution_id, version_id)
);
