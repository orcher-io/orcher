-- V100: release checks
--
-- A release check replays a queue's open runs on a candidate release's
-- workers, without running anything, and keeps one verdict per run: whether
-- that release's code can take the run over (sdk-core
-- docs/workflow-versioning.md, Release check).
--
-- Coordination state, like task_queue_releases: held once for the
-- deployment on the default pool, never sharded with the runs it names.
--
-- release_checks is one check of one release on one queue. release_check_runs
-- is each run it covers. A run is offered to the release's workers as a
-- verify activation under a lease (lease_token, leased_until). Once a lease
-- runs out unanswered, the run is offered again. A run is judged once:
-- verdict is set, and the lease token that judged it stays, so the same
-- answer sent again changes nothing.

CREATE TABLE IF NOT EXISTS release_checks (
    check_id        UUID PRIMARY KEY,
    organization_id UUID,
    namespace       TEXT NOT NULL,
    task_queue      TEXT NOT NULL,
    version_id      TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_release_checks_release
    ON release_checks (namespace, task_queue, version_id, created_at DESC);

CREATE TABLE IF NOT EXISTS release_check_runs (
    check_id           UUID NOT NULL REFERENCES release_checks (check_id) ON DELETE CASCADE,
    execution_id       TEXT NOT NULL,
    -- The id the run's users know it by, and its type, for the report.
    workflow_id        TEXT NOT NULL,
    workflow_type      TEXT NOT NULL,
    -- The release the run was bound to when the check began.
    bound_version_id   TEXT,
    lease_token        TEXT,
    leased_until       TIMESTAMPTZ,
    leased_by          TEXT,
    -- The last journal entry the verify activation carried: the verdict
    -- holds for the run's history up to it.
    checked_entry_id   BIGINT,
    -- replays, diverged, failed, or ended (the run finished before it was
    -- checked). NULL until judged.
    verdict            TEXT,
    old_branch_patches TEXT[] NOT NULL DEFAULT '{}',
    -- For diverged: kind, step_id, entry_id, description, expected, actual.
    -- For failed: message.
    detail             JSONB,
    judged_at          TIMESTAMPTZ,
    PRIMARY KEY (check_id, execution_id)
);

-- The runs still to judge, which a verify poll leases from.
CREATE INDEX IF NOT EXISTS idx_release_check_runs_unjudged
    ON release_check_runs (check_id, execution_id) WHERE verdict IS NULL;

CREATE UNIQUE INDEX IF NOT EXISTS uq_release_check_runs_lease
    ON release_check_runs (lease_token) WHERE lease_token IS NOT NULL;
