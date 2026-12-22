//! Moving open runs to a queue's current release (V117).
//!
//! A run binds to the release that first activates it. When a newer release
//! is the queue's current one, the queue's move policy decides what happens
//! to the runs bound to older ones:
//!
//! - `checked` (the default): at its next activation the run is offered to a
//!   worker of the current release as a candidate. If that worker's code
//!   replays its history and completes the activation, the run moves with the
//!   completion ([`ActivationFence::applied`](super::ActivationFence::applied)).
//!   If not, the run is pinned to its own release
//!   ([`ActivationFence::refused`](super::ActivationFence::refused)) and is
//!   never offered to the current one again. The claim's routing rule is
//!   `release_predicate`.
//! - `pinned`: runs finish on the release they are bound to.
//! - `manual`: runs move only with [`move_checked_runs`], after a check.
//!
//! A workflow type may override its queue's policy.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use uuid::Uuid;

use super::WorkflowExecutionRepository;
use orcher_common::{error::OrcherError, OrcherResult};

/// Whether runs bound to an older release move to the queue's current one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MovePolicy {
    /// A run moves at its next activation if the current release's code
    /// replays its history.
    #[default]
    Checked,
    /// Runs finish on the release they are bound to.
    Pinned,
    /// Runs move only when an operator moves the ones a check found replay.
    Manual,
}

impl MovePolicy {
    /// The name stored, and shown.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Checked => "checked",
            Self::Pinned => "pinned",
            Self::Manual => "manual",
        }
    }

    /// The policy stored as `name`.
    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "checked" => Some(Self::Checked),
            "pinned" => Some(Self::Pinned),
            "manual" => Some(Self::Manual),
            _ => None,
        }
    }
}

/// A queue's move policy, and the workflow types on it that override it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MovePolicies {
    /// The queue's.
    pub queue: MovePolicy,
    /// Workflow types whose policy is not the queue's.
    pub workflow_types: BTreeMap<String, MovePolicy>,
}

/// What moving the runs a check found replay did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MovedRuns {
    /// Runs moved to the release.
    pub moved: u64,
    /// Runs the check found replay that recorded more history since, so were
    /// left where they are.
    pub changed_since_check: u64,
}

/// How often, at most, a poll of the current release records that workers
/// answering candidate activations are polling. Far inside
/// `CANDIDATE_LIVENESS_SECS`, so the record never lapses while they poll.
const CANDIDATES_SEEN_EVERY_SECS: i64 = 5;

/// A queue's release: organization, namespace, queue and release id.
type QueueRelease = (Option<Uuid>, String, String, String);

/// When this engine last recorded candidates polling, per queue release.
#[derive(Default)]
pub(super) struct CandidatesSeen(
    std::sync::Mutex<std::collections::HashMap<QueueRelease, Instant>>,
);

impl std::fmt::Debug for CandidatesSeen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CandidatesSeen")
    }
}

impl CandidatesSeen {
    /// Whether to record a poll of this queue and release now: not if this
    /// engine recorded one in the last few seconds.
    fn due(&self, key: (Option<Uuid>, String, String, String)) -> bool {
        let now = Instant::now();
        let every = Duration::from_secs(CANDIDATES_SEEN_EVERY_SECS as u64);
        let mut seen = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if seen.len() > 10_000 {
            seen.retain(|_, at| now.duration_since(*at) < every);
        }
        match seen.get(&key) {
            Some(at) if now.duration_since(*at) < every => false,
            _ => {
                seen.insert(key, now);
                true
            }
        }
    }
}

impl WorkflowExecutionRepository {
    /// The move policy of `task_queue`, and its workflow types'.
    pub async fn move_policy(
        &self,
        task_queue: &str,
        namespace: &str,
        organization_id: Option<Uuid>,
    ) -> OrcherResult<MovePolicies> {
        // The default pool: release policy is coordination state, as the
        // current release is.
        let queue: Option<String> = sqlx::query_scalar(
            "SELECT move_policy FROM task_queue_releases \
             WHERE namespace = $1 AND task_queue = $2 \
               AND organization_id IS NOT DISTINCT FROM $3",
        )
        .bind(namespace)
        .bind(task_queue)
        .bind(organization_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to read the move policy: {e}")))?;
        let types: Vec<(String, String)> = sqlx::query_as(
            "SELECT workflow_type, move_policy FROM workflow_type_move_policies \
             WHERE namespace = $1 AND task_queue = $2 \
               AND organization_id IS NOT DISTINCT FROM $3 \
             ORDER BY workflow_type",
        )
        .bind(namespace)
        .bind(task_queue)
        .bind(organization_id)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to read the move policies: {e}")))?;
        Ok(MovePolicies {
            queue: queue
                .as_deref()
                .and_then(MovePolicy::parse)
                .unwrap_or_default(),
            workflow_types: types
                .into_iter()
                .filter_map(|(workflow_type, policy): (String, String)| {
                    MovePolicy::parse(&policy).map(|policy| (workflow_type, policy))
                })
                .collect(),
        })
    }

    /// Set the move policy of `task_queue`, or of `workflow_type` on it.
    /// `None` clears a workflow type's, so the queue's applies, and sets a
    /// queue's to the default.
    pub async fn set_move_policy(
        &self,
        task_queue: &str,
        namespace: &str,
        workflow_type: Option<&str>,
        policy: Option<MovePolicy>,
        organization_id: Option<Uuid>,
    ) -> OrcherResult<MovePolicies> {
        let workflow_type = workflow_type.filter(|t| !t.trim().is_empty());
        let result = match (workflow_type, policy) {
            (None, policy) => {
                sqlx::query(
                    "INSERT INTO task_queue_releases \
                         (organization_id, namespace, task_queue, move_policy, updated_at) \
                     VALUES ($1, $2, $3, $4, now()) \
                     ON CONFLICT (organization_id, namespace, task_queue) \
                     DO UPDATE SET move_policy = EXCLUDED.move_policy, updated_at = now()",
                )
                .bind(organization_id)
                .bind(namespace)
                .bind(task_queue)
                .bind(policy.unwrap_or_default().as_str())
                .execute(&self.pool)
                .await
            }
            (Some(workflow_type), Some(policy)) => {
                sqlx::query(
                    "INSERT INTO workflow_type_move_policies \
                         (organization_id, namespace, task_queue, workflow_type, move_policy) \
                     VALUES ($1, $2, $3, $4, $5) \
                     ON CONFLICT ON CONSTRAINT workflow_type_move_policies_key \
                     DO UPDATE SET move_policy = EXCLUDED.move_policy, updated_at = now()",
                )
                .bind(organization_id)
                .bind(namespace)
                .bind(task_queue)
                .bind(workflow_type)
                .bind(policy.as_str())
                .execute(&self.pool)
                .await
            }
            (Some(workflow_type), None) => {
                sqlx::query(
                    "DELETE FROM workflow_type_move_policies \
                     WHERE namespace = $2 AND task_queue = $3 AND workflow_type = $4 \
                       AND organization_id IS NOT DISTINCT FROM $1",
                )
                .bind(organization_id)
                .bind(namespace)
                .bind(task_queue)
                .bind(workflow_type)
                .execute(&self.pool)
                .await
            }
        };
        result.map_err(|e| OrcherError::internal(format!("Failed to set the move policy: {e}")))?;
        self.move_policy(task_queue, namespace, organization_id)
            .await
    }

    /// Record that a worker of `version_id`, answering candidate activations,
    /// polled `task_queue` now: if `version_id` is the queue's current
    /// release, runs on older releases wait for such a worker for a while
    /// (`CANDIDATE_LIVENESS_SECS`) rather than go to their own. Writes at most
    /// every few seconds per queue, however often workers poll.
    pub async fn saw_candidates(
        &self,
        task_queue: &str,
        namespace: &str,
        version_id: &str,
        organization_id: Option<Uuid>,
    ) -> OrcherResult<()> {
        if !self.candidates_seen.due((
            organization_id,
            namespace.to_string(),
            task_queue.to_string(),
            version_id.to_string(),
        )) {
            return Ok(());
        }
        sqlx::query(
            "UPDATE task_queue_releases SET candidates_seen_at = now() \
             WHERE namespace = $1 AND task_queue = $2 \
               AND organization_id IS NOT DISTINCT FROM $3 \
               AND current_version_id = $4 \
               AND (candidates_seen_at IS NULL \
                    OR candidates_seen_at < now() - make_interval(secs => $5))",
        )
        .bind(namespace)
        .bind(task_queue)
        .bind(organization_id)
        .bind(version_id)
        .bind(CANDIDATES_SEEN_EVERY_SECS as f64)
        .execute(&self.pool)
        .await
        .map_err(|e| {
            OrcherError::internal(format!(
                "Failed to record the current release's workers: {e}"
            ))
        })?;
        Ok(())
    }

    /// Move to `version_id` every open run its latest check on `task_queue`
    /// found it replays, whatever the move policy: what a queue under
    /// `manual` moves runs with. A run that recorded history after it was
    /// checked is left where it is and counted, since the verdict says
    /// nothing about what came after. `None` when the release has no finished
    /// check on the queue.
    pub async fn move_checked_runs(
        &self,
        task_queue: &str,
        namespace: &str,
        version_id: &str,
        organization_id: Option<Uuid>,
    ) -> OrcherResult<Option<MovedRuns>> {
        let Some(check) = self
            .latest_release_check(task_queue, namespace, version_id, organization_id)
            .await?
        else {
            return Ok(None);
        };
        if check.runs.iter().any(|run| run.verdict.is_none()) {
            return Ok(None);
        }
        let replays: Vec<(String, i64)> = check
            .runs
            .iter()
            .filter(|run| run.verdict.as_deref() == Some("replays"))
            // A verdict that names no position cannot say the run is still
            // as checked: such a run is left for its next activation.
            .filter_map(|run| Some((run.execution_id.clone(), run.checked_entry_id?)))
            .collect();
        let (ids, entries): (Vec<String>, Vec<i64>) = replays.into_iter().unzip();
        let mut moved = MovedRuns::default();
        for pool in self.scan_pools() {
            let (moved_here, changed_here): (i64, i64) = sqlx::query_as(
                r#"
                WITH checked AS (
                    SELECT c.execution_id, c.entry_id,
                           COALESCE((SELECT MAX(j.event_id) FROM workflow_execution_journal j
                                     WHERE j.execution_id = c.execution_id), 0) AS last_entry
                    FROM unnest($1::text[], $2::bigint[]) AS c(execution_id, entry_id)
                ), open AS (
                    SELECT we.execution_id, checked.entry_id, checked.last_entry
                    FROM workflow_executions we JOIN checked USING (execution_id)
                    WHERE we.status IN ('pending', 'queued', 'running', 'retrying', 'waiting')
                      AND we.bound_version_id IS DISTINCT FROM $3
                      AND ($4::uuid IS NULL OR we.organization_id = $4)
                ), moved AS (
                    UPDATE workflow_executions we
                    SET bound_version_id = $3, updated_at = NOW()
                    FROM open
                    WHERE we.execution_id = open.execution_id
                      AND open.last_entry = open.entry_id
                    RETURNING we.execution_id
                )
                SELECT (SELECT COUNT(*) FROM moved),
                       (SELECT COUNT(*) FROM open WHERE last_entry <> entry_id)
                "#,
            )
            .bind(&ids)
            .bind(&entries)
            .bind(version_id)
            .bind(organization_id)
            .fetch_one(pool)
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to move runs: {e}")))?;
            moved.moved += moved_here as u64;
            moved.changed_since_check += changed_here as u64;
        }
        Ok(Some(moved))
    }
}
