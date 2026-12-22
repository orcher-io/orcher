//! Activation refusals: a worker whose code does not replay a run's history
//! hands the activation back instead of failing the run, and the run is
//! offered again with backoff. The latest refusal is kept beside the run
//! (V102), so the run shows as blocked rather than idle, with where its code
//! disagrees with the history and which worker and release said so.
//!
//! A refusal stands only while the run has not moved since it was recorded:
//! the completion path writes nothing here, and a refusal recorded before the
//! run's last applied activation, or of a run that has ended, is not read.

use std::collections::HashMap;

use orcher_common::types::time::Timestamptz;
use orcher_common::{error::OrcherError, OrcherResult};
use sqlx::PgPool;

use super::{ActivationFence, DeferredResume, WorkflowExecutionRepository};
use crate::schema::types::execution::WorkflowExecution;

/// What a worker said when it refused an activation.
#[derive(Debug, Clone, Default)]
pub struct Refusal {
    /// The worker, as it identifies itself when it polls.
    pub worker_identity: String,
    /// The release the worker declared on its polls, if any.
    pub version_id: Option<String>,
    /// What differs, as the kernel names it ("task type", "order of steps",
    /// ...), or "non-determinism" when the SDK reported it itself.
    pub kind: String,
    /// The step the disagreement is at, when it is at one.
    pub step_id: Option<String>,
    /// The journal entry it was found at, when known.
    pub entry_id: Option<i64>,
    /// For a person to read.
    pub description: String,
    /// What the history recorded, where it applies.
    pub expected: Option<String>,
    /// What the code issued, where it applies.
    pub actual: Option<String>,
}

/// A run's standing refusal: the latest, and how long workers have refused.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ActivationRefusal {
    /// The run.
    pub execution_id: String,
    /// Refusals since the run last moved.
    pub attempts: i32,
    /// The first of them.
    pub first_refused_at: Timestamptz,
    /// The latest.
    pub last_refused_at: Timestamptz,
    /// The worker that refused last.
    pub worker_identity: String,
    /// The release it declared, if any.
    pub version_id: Option<String>,
    /// See [`Refusal::kind`].
    pub kind: String,
    /// See [`Refusal::step_id`].
    pub step_id: Option<String>,
    /// See [`Refusal::entry_id`].
    pub entry_id: Option<i64>,
    /// See [`Refusal::description`].
    pub description: String,
    /// See [`Refusal::expected`].
    pub expected: Option<String>,
    /// See [`Refusal::actual`].
    pub actual: Option<String>,
}

/// The refusals of `execution_ids` that still stand: the run is open and has
/// not applied an activation since.
const STANDING: &str = r#"
    SELECT r.execution_id, r.attempts, r.first_refused_at, r.last_refused_at,
           r.worker_identity, r.version_id, r.kind, r.step_id, r.entry_id,
           r.description, r.expected, r.actual
    FROM activation_refusals r
    JOIN workflow_executions e ON e.execution_id = r.execution_id
    WHERE r.execution_id = ANY($1)
      AND r.since_completed = COALESCE(e.completed_activation, 0)
      AND e.status IN ('pending', 'queued', 'running', 'retrying', 'waiting')
"#;

impl ActivationFence {
    /// Give the refused `activation` back, as [`abandon`](Self::abandon)
    /// does, and record why, in the same transaction. Recorded only if
    /// `activation` still holds the run's claim: a refusal that arrives after
    /// the run was handed out again, or after it moved, says nothing about
    /// it now. A refusal of a run that has moved since the last one starts
    /// the count over.
    ///
    /// A refused candidate activation (V117) is not a blocked run: the run
    /// stays on its own release, which replays it. It is pinned there instead,
    /// so it is never offered to the refusing release again, and nothing is
    /// recorded as a refusal of the run.
    pub async fn refused(
        mut self,
        activation: i64,
        refusal: &Refusal,
    ) -> OrcherResult<Option<DeferredResume>> {
        let pinned = sqlx::query(
            r#"
            INSERT INTO release_pins (execution_id, version_id, organization_id, source, detail)
            SELECT execution_id, moving_to, organization_id, 'candidate',
                   jsonb_build_object(
                       'kind', $3::text, 'step_id', $4::text, 'entry_id', $5::bigint,
                       'description', $6::text, 'expected', $7::text, 'actual', $8::text,
                       'worker_identity', $9::text)
            FROM workflow_executions
            WHERE execution_id = $1
              AND activation_seq = $2
              AND claimed_by IS NOT NULL
              AND moving_to IS NOT NULL
            ON CONFLICT (execution_id, version_id) DO NOTHING
            "#,
        )
        .bind(&self.execution_id)
        .bind(activation)
        .bind(&refusal.kind)
        .bind(&refusal.step_id)
        .bind(refusal.entry_id)
        .bind(&refusal.description)
        .bind(&refusal.expected)
        .bind(&refusal.actual)
        .bind(&refusal.worker_identity)
        .execute(&mut *self.tx)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to pin the run: {e}")))?
        .rows_affected()
            > 0
            || self.moving(activation).await?;
        if pinned {
            return self.abandon(activation).await;
        }
        sqlx::query(
            r#"
            INSERT INTO activation_refusals (
                execution_id, since_completed, attempts, first_refused_at, last_refused_at,
                worker_identity, version_id, kind, step_id, entry_id, description,
                expected, actual
            )
            SELECT execution_id, COALESCE(completed_activation, 0), 1, NOW(), NOW(),
                   $3, $4, $5, $6, $7, $8, $9, $10
            FROM workflow_executions
            WHERE execution_id = $1
              AND activation_seq = $2
              AND claimed_by IS NOT NULL
            ON CONFLICT (execution_id) DO UPDATE SET
                attempts = CASE
                    WHEN activation_refusals.since_completed = EXCLUDED.since_completed
                    THEN activation_refusals.attempts + 1
                    ELSE 1
                END,
                first_refused_at = CASE
                    WHEN activation_refusals.since_completed = EXCLUDED.since_completed
                    THEN activation_refusals.first_refused_at
                    ELSE EXCLUDED.first_refused_at
                END,
                since_completed = EXCLUDED.since_completed,
                last_refused_at = EXCLUDED.last_refused_at,
                worker_identity = EXCLUDED.worker_identity,
                version_id = EXCLUDED.version_id,
                kind = EXCLUDED.kind,
                step_id = EXCLUDED.step_id,
                entry_id = EXCLUDED.entry_id,
                description = EXCLUDED.description,
                expected = EXCLUDED.expected,
                actual = EXCLUDED.actual
            "#,
        )
        .bind(&self.execution_id)
        .bind(activation)
        .bind(&refusal.worker_identity)
        .bind(&refusal.version_id)
        .bind(&refusal.kind)
        .bind(&refusal.step_id)
        .bind(refusal.entry_id)
        .bind(&refusal.description)
        .bind(&refusal.expected)
        .bind(&refusal.actual)
        .execute(&mut *self.tx)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to record the refusal: {e}")))?;
        self.abandon(activation).await
    }
}

impl ActivationFence {
    /// Whether `activation`, still holding the run's claim, is a candidate
    /// activation (V117).
    async fn moving(&mut self, activation: i64) -> OrcherResult<bool> {
        let moving: Option<bool> = sqlx::query_scalar(
            "SELECT moving_to IS NOT NULL FROM workflow_executions \
             WHERE execution_id = $1 AND activation_seq = $2 AND claimed_by IS NOT NULL",
        )
        .bind(&self.execution_id)
        .bind(activation)
        .fetch_optional(&mut *self.tx)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to read the activation: {e}")))?;
        Ok(moving.unwrap_or(false))
    }
}

impl WorkflowExecutionRepository {
    /// The refusal that stands on `execution`, if workers are refusing it.
    pub async fn activation_refusal(
        &self,
        execution: &WorkflowExecution,
    ) -> OrcherResult<Option<ActivationRefusal>> {
        let pool = self.pool_for(None, execution.id.as_uuid());
        Ok(
            standing(pool, std::slice::from_ref(&execution.execution_id))
                .await?
                .into_iter()
                .next(),
        )
    }

    /// The refusals that stand on any of `executions`, by execution id: one
    /// read per database the runs are kept in.
    pub async fn activation_refusals(
        &self,
        executions: &[WorkflowExecution],
    ) -> OrcherResult<HashMap<String, ActivationRefusal>> {
        // Pools are told apart by address; the addresses are gone before any
        // await, as raw pointers may not cross one.
        let groups: Vec<Vec<usize>> = {
            let mut pools: Vec<*const PgPool> = Vec::new();
            let mut groups: Vec<Vec<usize>> = Vec::new();
            for (i, execution) in executions.iter().enumerate() {
                if !matches!(
                    execution.status.as_str(),
                    "pending" | "queued" | "running" | "retrying" | "waiting"
                ) {
                    continue;
                }
                let pool = self.pool_for(None, execution.id.as_uuid()) as *const PgPool;
                match pools.iter().position(|p| *p == pool) {
                    Some(g) => groups[g].push(i),
                    None => {
                        pools.push(pool);
                        groups.push(vec![i]);
                    }
                }
            }
            groups
        };
        let mut found = HashMap::new();
        for group in groups {
            let pool = self.pool_for(None, executions[group[0]].id.as_uuid());
            let ids: Vec<String> = group
                .iter()
                .map(|&i| executions[i].execution_id.clone())
                .collect();
            for refusal in standing(pool, &ids).await? {
                found.insert(refusal.execution_id.clone(), refusal);
            }
        }
        Ok(found)
    }
}

async fn standing(pool: &PgPool, execution_ids: &[String]) -> OrcherResult<Vec<ActivationRefusal>> {
    sqlx::query_as::<_, ActivationRefusal>(STANDING)
        .bind(execution_ids)
        .fetch_all(pool)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to read refusals: {e}")))
}
