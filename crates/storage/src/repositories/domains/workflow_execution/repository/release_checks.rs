//! Release checks: a candidate release's workers replay a queue's open runs
//! without running anything, and each run gets a verdict, which says whether
//! that release's code can take the run over (sdk-core
//! `docs/workflow-versioning.md`, Release check).
//!
//! Coordination state, held on the default pool as `task_queue_releases` is
//! (V100). Only the selection of the runs to check reads the sharded runs.

use orcher_common::{error::OrcherError, OrcherResult};
use serde::Serialize;
use uuid::Uuid;

use super::WorkflowExecutionRepository;

/// How long a verify activation is the leasing worker's to answer, before
/// the run is offered to another poll.
pub const VERIFY_LEASE_SECS: i64 = 60;

/// A check begun: its id and how many open runs it covers.
#[derive(Debug, Clone)]
pub struct ReleaseCheckStarted {
    /// The check's id.
    pub check_id: Uuid,
    /// How many runs it covers.
    pub selected: usize,
}

/// A run leased to a poll, to be sent as a verify activation.
#[derive(Debug, Clone)]
pub struct VerifyLease {
    /// The check the run is covered by.
    pub check_id: Uuid,
    /// The run.
    pub execution_id: String,
    /// Sent as the activation's verify token, and named by its verdict.
    pub lease_token: String,
}

/// What replaying a run on the checked release found.
#[derive(Debug, Clone)]
pub enum ReplayJudgement {
    /// The code replays the whole history; the patches it answered false.
    Replays {
        /// The patch ids whose `patched` call answered false.
        old_branch_patches: Vec<String>,
    },
    /// The code disagrees with the history, at the call `detail` names.
    Diverged {
        /// kind, stepId, entryId, description, expected, actual.
        detail: serde_json::Value,
    },
    /// The replay could not be judged.
    Failed {
        /// Why, for a person to read.
        message: String,
    },
    /// The run finished before it was checked: there is nothing to move.
    Ended,
}

impl ReplayJudgement {
    fn verdict(&self) -> &'static str {
        match self {
            Self::Replays { .. } => "replays",
            Self::Diverged { .. } => "diverged",
            Self::Failed { .. } => "failed",
            Self::Ended => "ended",
        }
    }
}

/// One run a check covers, and its verdict once judged.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReleaseCheckRun {
    /// The run.
    pub execution_id: String,
    /// The id the run's users know it by.
    pub workflow_id: String,
    /// The run's workflow type.
    pub workflow_type: String,
    /// The release the run was bound to when the check began.
    pub bound_version_id: Option<String>,
    /// `replays`, `diverged`, `failed` or `ended`; `None` until judged.
    pub verdict: Option<String>,
    /// The patch ids whose `patched` call answered false.
    pub old_branch_patches: Vec<String>,
    /// For `diverged`: kind, stepId, entryId, description, expected, actual.
    /// For `failed`: message.
    pub detail: Option<serde_json::Value>,
    /// The last journal entry the verdict holds for.
    pub checked_entry_id: Option<i64>,
    /// When the verdict was recorded.
    pub judged_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// A check of a release on a queue, and every run it covers.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReleaseCheck {
    /// The check's id.
    pub check_id: Uuid,
    /// The release checked.
    pub version_id: String,
    /// When the check began.
    pub created_at: chrono::DateTime<chrono::Utc>,
    /// Every run it covers.
    pub runs: Vec<ReleaseCheckRun>,
}

type RunRow = (
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    Vec<String>,
    Option<serde_json::Value>,
    Option<i64>,
    Option<chrono::DateTime<chrono::Utc>>,
);

impl WorkflowExecutionRepository {
    /// Begin a check of `version_id` on a queue: every open run there bound
    /// to another release, or `sample` of them at random. Runs not bound to
    /// any release have not been activated, so any release can take them, and
    /// are not checked.
    pub async fn start_release_check(
        &self,
        task_queue: &str,
        namespace: &str,
        version_id: &str,
        sample: Option<usize>,
        organization_id: Option<Uuid>,
    ) -> OrcherResult<ReleaseCheckStarted> {
        let mut runs: Vec<(String, String, String, Option<String>)> = Vec::new();
        for pool in self.scan_pools() {
            let rows: Vec<(String, String, String, Option<String>)> = sqlx::query_as(
                "SELECT execution_id, COALESCE(workflow_id, execution_id), workflow_type, \
                        bound_version_id \
                 FROM workflow_executions \
                 WHERE task_queue = $1 AND namespace = $2 \
                   AND ($3::uuid IS NULL OR organization_id = $3) \
                   AND status IN ('pending', 'queued', 'running', 'retrying', 'waiting') \
                   AND cancelled_at IS NULL \
                   AND bound_version_id IS NOT NULL AND bound_version_id <> $4",
            )
            .bind(task_queue)
            .bind(namespace)
            .bind(organization_id)
            .bind(version_id)
            .fetch_all(pool)
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to select runs to check: {e}")))?;
            runs.extend(rows);
        }
        if let Some(sample) = sample {
            use rand::seq::SliceRandom;
            runs.shuffle(&mut rand::thread_rng());
            runs.truncate(sample);
        }
        runs.sort();

        let check_id = orcher_common::types::identifiers::new_record_id();
        let mut tx =
            self.pool.begin().await.map_err(|e| {
                OrcherError::internal(format!("Failed to begin a release check: {e}"))
            })?;
        sqlx::query(
            "INSERT INTO release_checks \
                 (check_id, organization_id, namespace, task_queue, version_id) \
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(check_id)
        .bind(organization_id)
        .bind(namespace)
        .bind(task_queue)
        .bind(version_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to record a release check: {e}")))?;
        for chunk in runs.chunks(1_000) {
            let (ids, rest): (Vec<_>, Vec<_>) = chunk
                .iter()
                .cloned()
                .map(|(execution_id, workflow_id, workflow_type, bound)| {
                    (execution_id, (workflow_id, workflow_type, bound))
                })
                .unzip();
            let (workflow_ids, rest): (Vec<_>, Vec<_>) = rest
                .into_iter()
                .map(|(workflow_id, workflow_type, bound)| (workflow_id, (workflow_type, bound)))
                .unzip();
            let (types, bound): (Vec<_>, Vec<Option<String>>) = rest.into_iter().unzip();
            sqlx::query(
                "INSERT INTO release_check_runs \
                     (check_id, execution_id, workflow_id, workflow_type, bound_version_id) \
                 SELECT $1, * FROM UNNEST($2::text[], $3::text[], $4::text[], $5::text[])",
            )
            .bind(check_id)
            .bind(&ids)
            .bind(&workflow_ids)
            .bind(&types)
            .bind(&bound)
            .execute(&mut *tx)
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to record runs to check: {e}")))?;
        }
        tx.commit()
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to begin a release check: {e}")))?;
        Ok(ReleaseCheckStarted {
            check_id,
            selected: runs.len(),
        })
    }

    /// Lease the next run the latest check of `version_id` on this queue has
    /// still to judge, to a poll from a worker running that release. A run
    /// whose lease ran out unanswered is offered again; a newer check of the
    /// same release supersedes an older one. `None` when nothing is left.
    ///
    /// `organization_id` is the poll's: as for claims, without one any
    /// organization's checks are served.
    pub async fn lease_verify_activation(
        &self,
        task_queue: &str,
        namespace: &str,
        version_id: &str,
        identity: &str,
        organization_id: Option<Uuid>,
    ) -> OrcherResult<Option<VerifyLease>> {
        let token = Uuid::new_v4().to_string();
        let row: Option<(Uuid, String)> = sqlx::query_as(
            "UPDATE release_check_runs r \
             SET lease_token = $5, leased_until = now() + make_interval(secs => $7), \
                 leased_by = $6 \
             WHERE (r.check_id, r.execution_id) = ( \
                 SELECT q.check_id, q.execution_id \
                 FROM release_check_runs q JOIN release_checks c USING (check_id) \
                 WHERE c.task_queue = $1 AND c.namespace = $2 AND c.version_id = $3 \
                   AND ($4::uuid IS NULL OR c.organization_id = $4) \
                   AND q.verdict IS NULL \
                   AND c.created_at = ( \
                       SELECT max(l.created_at) FROM release_checks l \
                       WHERE l.task_queue = c.task_queue AND l.namespace = c.namespace \
                         AND l.version_id = c.version_id \
                         AND l.organization_id IS NOT DISTINCT FROM c.organization_id) \
                   AND (q.leased_until IS NULL OR q.leased_until < now()) \
                 ORDER BY c.created_at, q.execution_id \
                 LIMIT 1 \
                 FOR UPDATE OF q SKIP LOCKED) \
             RETURNING r.check_id, r.execution_id",
        )
        .bind(task_queue)
        .bind(namespace)
        .bind(version_id)
        .bind(organization_id)
        .bind(&token)
        .bind(identity)
        .bind(VERIFY_LEASE_SECS as f64)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to lease a run to check: {e}")))?;
        Ok(row.map(|(check_id, execution_id)| VerifyLease {
            check_id,
            execution_id,
            lease_token: token,
        }))
    }

    /// Note the last journal entry the verify activation under `lease_token`
    /// carries: its verdict holds for the run's history up to there.
    pub async fn note_verify_position(
        &self,
        lease_token: &str,
        checked_entry_id: i64,
    ) -> OrcherResult<()> {
        sqlx::query(
            "UPDATE release_check_runs SET checked_entry_id = $2 \
             WHERE lease_token = $1 AND verdict IS NULL",
        )
        .bind(lease_token)
        .bind(checked_entry_id)
        .execute(&self.pool)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to note a check's position: {e}")))?;
        Ok(())
    }

    /// Record the verdict for the run leased under `lease_token`. `false`
    /// when no run is leased under it unjudged: the lease was taken over,
    /// the check is gone, or the verdict was recorded before, and nothing
    /// changes.
    pub async fn record_replay_verdict(
        &self,
        lease_token: &str,
        judgement: &ReplayJudgement,
    ) -> OrcherResult<bool> {
        let (patches, detail): (Vec<String>, Option<serde_json::Value>) = match judgement {
            ReplayJudgement::Replays { old_branch_patches } => (old_branch_patches.clone(), None),
            ReplayJudgement::Diverged { detail } => (Vec::new(), Some(detail.clone())),
            ReplayJudgement::Failed { message } => {
                (Vec::new(), Some(serde_json::json!({ "message": message })))
            }
            ReplayJudgement::Ended => (Vec::new(), None),
        };
        let judged: Option<(String, String)> = sqlx::query_as(
            "UPDATE release_check_runs r \
             SET verdict = $2, old_branch_patches = $3, detail = $4, judged_at = now(), \
                 leased_until = NULL \
             FROM release_checks c \
             WHERE r.lease_token = $1 AND r.verdict IS NULL AND c.check_id = r.check_id \
             RETURNING r.execution_id, c.version_id",
        )
        .bind(lease_token)
        .bind(judgement.verdict())
        .bind(&patches)
        .bind(&detail)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to record a verdict: {e}")))?;
        let Some((execution_id, version_id)) = judged else {
            return Ok(false);
        };
        // A run the checked release's code does not replay is never offered
        // to that release (V117): pinned now, before the release is promoted,
        // so no candidate activation has to find out again.
        if matches!(judgement, ReplayJudgement::Diverged { .. }) {
            // On the run's own database first; the rest only when it is not
            // there.
            for pool in self.pools_for_execution(&execution_id) {
                let pinned = sqlx::query(
                    "INSERT INTO release_pins \
                         (execution_id, version_id, organization_id, source, detail) \
                     SELECT execution_id, $2, organization_id, 'check', $3 \
                     FROM workflow_executions WHERE execution_id = $1 \
                     ON CONFLICT (execution_id, version_id) DO NOTHING",
                )
                .bind(&execution_id)
                .bind(&version_id)
                .bind(&detail)
                .execute(pool)
                .await
                .map_err(|e| OrcherError::internal(format!("Failed to pin a run: {e}")))?;
                if pinned.rows_affected() > 0 {
                    break;
                }
            }
        }
        Ok(true)
    }

    /// The latest check of `version_id` on this queue, with every run it
    /// covers; `None` when the release was never checked there.
    pub async fn latest_release_check(
        &self,
        task_queue: &str,
        namespace: &str,
        version_id: &str,
        organization_id: Option<Uuid>,
    ) -> OrcherResult<Option<ReleaseCheck>> {
        let check: Option<(Uuid, chrono::DateTime<chrono::Utc>)> = sqlx::query_as(
            "SELECT check_id, created_at FROM release_checks \
             WHERE task_queue = $1 AND namespace = $2 AND version_id = $3 \
               AND organization_id IS NOT DISTINCT FROM $4 \
             ORDER BY created_at DESC LIMIT 1",
        )
        .bind(task_queue)
        .bind(namespace)
        .bind(version_id)
        .bind(organization_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to read a release check: {e}")))?;
        let Some((check_id, created_at)) = check else {
            return Ok(None);
        };
        let rows: Vec<RunRow> = sqlx::query_as(
            "SELECT execution_id, workflow_id, workflow_type, bound_version_id, verdict, \
                    old_branch_patches, detail, checked_entry_id, judged_at \
             FROM release_check_runs WHERE check_id = $1 ORDER BY execution_id",
        )
        .bind(check_id)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to read a check's runs: {e}")))?;
        Ok(Some(ReleaseCheck {
            check_id,
            version_id: version_id.to_string(),
            created_at,
            runs: rows
                .into_iter()
                .map(
                    |(
                        execution_id,
                        workflow_id,
                        workflow_type,
                        bound_version_id,
                        verdict,
                        old_branch_patches,
                        detail,
                        checked_entry_id,
                        judged_at,
                    )| ReleaseCheckRun {
                        execution_id,
                        workflow_id,
                        workflow_type,
                        bound_version_id,
                        verdict,
                        old_branch_patches,
                        detail,
                        checked_entry_id,
                        judged_at,
                    },
                )
                .collect(),
        }))
    }
}
