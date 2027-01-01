//! Background retry scheduling.

use orcher_common::error::{OrcherError, OrcherResult};
use orcher_common::types::identifiers::{ExecutionId, TaskExecutionId, WorkflowId};
use orcher_common::types::time::Timestamptz;
use sqlx::PgPool;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use super::retry_policy::{DlqReason, RetryDecision, RetryPolicyEvaluator};
use orcher_storage::schema::types::execution::TaskExecution;
use orcher_storage::sharding::pool_routing::ShardPoolResolver;
use orcher_storage::sharding::{workflow_shard_predicate, ClaimScope, ScopedPools};

/// Workflow statuses after which none of a workflow's tasks is to be
/// dispatched: neither a retry nor a first attempt found never dispatched.
const FINISHED_WORKFLOW_STATUSES: &[&str] = &[
    "completed",
    "failed",
    "cancelled",
    "terminated",
    "timed_out",
];

// ================================================================================================
// RETRY SCHEDULER
// ================================================================================================

/// How long a swept retry is left alone before the sweep considers it again.
///
/// The sweep does not own these rows — a worker claims them — so this is not a
/// lock, just a way of not re-reading the same head of the queue every tick
/// while the rest of the backlog goes unseen.
const RETRY_DISPATCH_LEASE_SECS: i64 = 30;

/// At most how many ready retries one sweep hands out.
pub const SWEEP_BUDGET: usize = 100;

/// At most how many organizations one sweep lists on each database. With
/// more, the next sweep lists the ones after.
pub const SWEEP_ORGANIZATIONS: usize = 100;

/// The budget shared out between `listed`, each an organization with its
/// ready retries on a database: one retry each in turn, until the budget or
/// the retries run out. Organizations take their turns in the order they
/// were listed, the databases' lists taken one entry from each in turn, so
/// no database's organizations wait behind another's. An organization's
/// shares on several databases count together, its turns going to each of
/// them in turn, so it gets no more turns for spreading over more of them.
fn shares_in_turns(listed: &[(usize, String, usize)]) -> Vec<usize> {
    let mut shares = vec![0usize; listed.len()];
    let mut left = SWEEP_BUDGET;
    // The listing order, the databases' lists interleaved.
    let databases = listed.iter().map(|(p, _, _)| *p + 1).max().unwrap_or(0);
    let mut by_database: Vec<std::collections::VecDeque<usize>> =
        vec![Default::default(); databases];
    for (i, (p, _, _)) in listed.iter().enumerate() {
        by_database[*p].push_back(i);
    }
    let mut order = Vec::with_capacity(listed.len());
    while order.len() < listed.len() {
        for entries in &mut by_database {
            if let Some(i) = entries.pop_front() {
                order.push(i);
            }
        }
    }
    // Each organization's entries, in that order, and whose turn is next.
    let mut organizations: Vec<(&str, Vec<usize>, usize)> = Vec::new();
    for i in order {
        let organization = listed[i].1.as_str();
        match organizations
            .iter_mut()
            .find(|(o, _, _)| *o == organization)
        {
            Some((_, entries, _)) => entries.push(i),
            None => organizations.push((organization, vec![i], 0)),
        }
    }
    while left > 0 {
        let mut any = false;
        for (_, entries, next) in &mut organizations {
            if left == 0 {
                break;
            }
            // This organization's next database with retries not yet shared.
            let count = entries.len();
            for step in 0..count {
                let e = (*next + step) % count;
                let i = entries[e];
                if shares[i] < listed[i].2 {
                    shares[i] += 1;
                    left -= 1;
                    any = true;
                    *next = (e + 1) % count;
                    break;
                }
            }
        }
        if !any {
            break;
        }
    }
    shares
}

/// Where the next sweep's list goes on, on database `p`, whose list
/// started after `started_after` and listed `list` (`full` when it listed
/// as many as it may). When an organization there with ready retries got no
/// share, after the last one there that got one, so that it is first next
/// time, or where this list started when none got one. Otherwise after the
/// last one listed, or from the beginning when the list reached the end.
fn goes_on_after(
    p: usize,
    started_after: Option<String>,
    list: &[String],
    full: bool,
    listed: &[(usize, String, usize)],
    shares: &[usize],
) -> Option<String> {
    let here: Vec<(&str, usize)> = listed
        .iter()
        .zip(shares)
        .filter(|((q, _, _), _)| *q == p)
        .map(|((_, o, _), share)| (o.as_str(), *share))
        .collect();
    if here.iter().any(|(_, share)| *share == 0) {
        return here
            .iter()
            .filter(|(_, share)| *share > 0)
            .map(|(o, _)| o.to_string())
            .next_back()
            .or(started_after);
    }
    if full {
        list.last().cloned()
    } else {
        None
    }
}

/// A transaction on `pool` whose reads of retries walk the sweep indexes in
/// due order and stop at their limit. A bitmap scan would read every one of
/// an organization's index entries first, and a sequential scan the whole
/// table; the planner picks them when it takes the table for small, as a
/// plan made on an empty table does, and a backlog would then be read whole
/// on every sweep.
///
/// Nor does it sort. Two indexes hold the same scheduled retries: V039's in
/// due order, for the earliest of all, and V139's by organization, then due
/// order, for the turns. A planner that takes them both for empty, as a plan
/// made with statistics from before a backlog does, costs them alike and may
/// walk V039's for one organization's retries, reading every other
/// organization's on the way. Each query orders by the columns of the index
/// it is meant to walk, so that without sorting only that index serves it.
async fn read_in_index_order(
    pool: &PgPool,
) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET LOCAL enable_bitmapscan = off")
        .execute(&mut *tx)
        .await?;
    sqlx::query("SET LOCAL enable_seqscan = off")
        .execute(&mut *tx)
        .await?;
    sqlx::query("SET LOCAL enable_sort = off")
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

/// A database's place, to keep where the sweep's list goes on there.
fn pool_place(pool: &PgPool) -> String {
    let options = pool.connect_options();
    format!(
        "{}:{}/{}",
        options.get_host(),
        options.get_port(),
        options.get_database().unwrap_or_default()
    )
}
/// Service for scheduling task retries and managing retry lifecycle
#[derive(Debug, Clone)]
pub struct TaskRetryScheduler {
    pool: PgPool,
    evaluator: RetryPolicyEvaluator,
    /// Optional shard-pool routing for partitioned persistence. A retry's task rows live
    /// on the same shard as their workflow (routing key = `workflow_executions.id`).
    /// Unset ⇒ the single `pool` is used, byte-identical to before.
    shard_resolver: std::sync::Arc<std::sync::OnceLock<std::sync::Arc<dyn ShardPoolResolver>>>,
    /// The shards this engine owns: its periodic sweeps read only their
    /// databases. Unset ⇒ every database.
    claim_scope: std::sync::Arc<std::sync::OnceLock<std::sync::Arc<dyn ClaimScope>>>,
    /// Where the retry sweep's list of organizations goes on, by database.
    sweep_after: std::sync::Arc<std::sync::Mutex<std::collections::HashMap<String, String>>>,
}

impl TaskRetryScheduler {
    /// Create a new task retry scheduler
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            evaluator: RetryPolicyEvaluator::new(),
            shard_resolver: std::sync::Arc::new(std::sync::OnceLock::new()),
            claim_scope: std::sync::Arc::new(std::sync::OnceLock::new()),
            sweep_after: Default::default(),
        }
    }

    /// Create a new task retry scheduler with a custom evaluator
    pub fn with_evaluator(pool: PgPool, evaluator: RetryPolicyEvaluator) -> Self {
        Self {
            pool,
            evaluator,
            shard_resolver: std::sync::Arc::new(std::sync::OnceLock::new()),
            claim_scope: std::sync::Arc::new(std::sync::OnceLock::new()),
            sweep_after: Default::default(),
        }
    }

    /// Inject the shard-pool resolver (partitioned persistence). Idempotent; a second
    /// call is ignored. Wired once at startup after the router is built.
    pub fn set_shard_resolver(&self, resolver: std::sync::Arc<dyn ShardPoolResolver>) {
        let _ = self.shard_resolver.set(resolver);
    }

    /// The pool owning `workflow_id`'s shard (resolver's pick if set, else the single
    /// pool). `None` namespace ⇒ shared default set (OSS / single-tenant routing).
    fn pool_for(&self, workflow_id: Uuid) -> &PgPool {
        match self.shard_resolver.get() {
            Some(resolver) => resolver.pool_for_workflow(None, workflow_id),
            None => &self.pool,
        }
    }

    /// Restrict the periodic sweeps to the databases holding the shards
    /// `scope` reports: every engine sweeps its own, so between them they
    /// sweep every one. Set once at startup when clustering is on.
    pub fn set_claim_scope(&self, scope: std::sync::Arc<dyn ClaimScope>) {
        let _ = self.claim_scope.set(scope);
    }

    /// What a periodic sweep reads: the rows on this engine's shards, in the
    /// databases holding them. Every row in every database without a scope
    /// or while ownership is unknown. Engines sharing a database so split
    /// its sweeps between them rather than each running all of them.
    fn owned_scope(&self) -> ScopedPools<'_> {
        orcher_storage::sharding::scoped_pools::for_owned(
            self.shard_resolver.get().map(|r| r.as_ref()),
            &self.pool,
            self.claim_scope.get(),
        )
    }

    /// Handle a failed task execution - evaluate retry policy and either reschedule or move to DLQ
    ///
    /// # Arguments
    ///
    /// * `failed_task` - The failed task execution
    ///
    /// # Returns
    ///
    /// The result of the retry decision: either a new scheduled task execution or DLQ information
    pub async fn handle_task_failure(
        &self,
        failed_task: &TaskExecution,
    ) -> OrcherResult<RetryOutcome> {
        info!(
            "Handling task failure: task_id={}, attempt={}, error_type={:?}",
            failed_task.task_id, failed_task.attempt_number, failed_task.error_type
        );

        // Evaluate retry decision
        let decision = self.evaluator.evaluate_retry(
            failed_task.attempt_number,
            failed_task.retry_policy.as_ref(),
            failed_task.error_type.as_deref(),
        )?;

        match decision {
            RetryDecision::Retry {
                backoff_duration,
                next_attempt,
                scheduled_at,
            } => {
                info!(
                    "Scheduling retry attempt {} with backoff {:?}",
                    next_attempt, backoff_duration
                );
                let new_task = self
                    .schedule_retry(failed_task, next_attempt, scheduled_at)
                    .await?;
                Ok(RetryOutcome::Rescheduled {
                    new_task_execution_id: new_task.id,
                    next_attempt,
                    scheduled_at,
                })
            }
            RetryDecision::MoveToDlq { reason } => {
                warn!(
                    "Task has no attempts left: task_id={}, reason={}",
                    failed_task.task_id, reason
                );
                self.move_to_dlq(failed_task, reason.clone()).await?;
                Ok(RetryOutcome::MovedToDlq { reason })
            }
        }
    }

    /// Whether a failed task is retried or moved to the dead-letter queue,
    /// decided from its policy, its attempt and the kind of failure — nothing
    /// is written.
    ///
    /// `error_type` is the failure being reported now. It has to be passed in
    /// because the decision is taken before the row is marked failed, and a
    /// started row has no error type yet: reading the row's instead made every
    /// reported type look unknown, so a failure the policy names as
    /// non-retryable was retried to exhaustion. The row's own type is used
    /// only when the report names none.
    ///
    /// `non_retryable` is the reporter saying no retry can succeed. It is
    /// final: the policy's attempts and its list of types are not consulted,
    /// because the code that raised the failure knows something the policy
    /// was written without.
    pub fn decide(
        &self,
        failed_task: &TaskExecution,
        error_type: Option<&str>,
        non_retryable: bool,
    ) -> OrcherResult<RetryDecision> {
        let error_type = error_type
            .filter(|t| !t.is_empty())
            .or(failed_task.error_type.as_deref());
        if non_retryable {
            return Ok(RetryDecision::MoveToDlq {
                reason: DlqReason::NonRetryableError {
                    error_type: error_type.unwrap_or("Unknown").to_string(),
                },
            });
        }
        self.evaluator
            .evaluate_retry(
                counted_attempts(failed_task),
                failed_task.retry_policy.as_ref(),
                error_type,
            )
            .map(|decision| renumbered(decision, failed_task))
    }

    /// Decide what a timed-out attempt gets, without writing anything: the
    /// timeout's counterpart of [`decide`](Self::decide), carried out the
    /// same way with [`apply_on`](Self::apply_on).
    pub fn decide_timeout(
        &self,
        timed_out_task: &TaskExecution,
        timeout_type: &str,
    ) -> OrcherResult<RetryDecision> {
        self.evaluator
            .evaluate_timeout_retry(
                counted_attempts(timed_out_task),
                timed_out_task.retry_policy.as_ref(),
                timeout_type,
            )
            .map(|decision| renumbered(decision, timed_out_task))
    }

    /// Carry out a [`decide`](Self::decide) decision on `conn`, so the retry
    /// row or dead-letter mark commits together with whatever else the
    /// caller's transaction records about the failure.
    pub async fn apply_on(
        &self,
        conn: &mut sqlx::PgConnection,
        failed_task: &TaskExecution,
        decision: RetryDecision,
    ) -> OrcherResult<RetryOutcome> {
        match decision {
            RetryDecision::Retry {
                next_attempt,
                scheduled_at,
                ..
            } => {
                let new_task =
                    Self::schedule_retry_on(&mut *conn, failed_task, next_attempt, scheduled_at)
                        .await?;
                Ok(RetryOutcome::Rescheduled {
                    new_task_execution_id: new_task.id,
                    next_attempt,
                    scheduled_at,
                })
            }
            RetryDecision::MoveToDlq { reason } => {
                Self::move_to_dlq_on(&mut *conn, failed_task, reason.clone()).await?;
                Ok(RetryOutcome::MovedToDlq { reason })
            }
        }
    }

    /// Handle a timed-out task execution
    ///
    /// # Arguments
    ///
    /// * `timed_out_task` - The timed-out task execution
    /// * `timeout_type` - The type of timeout (e.g., "ScheduleToStart", "StartToClose", "Heartbeat")
    pub async fn handle_task_timeout(
        &self,
        timed_out_task: &TaskExecution,
        timeout_type: &str,
    ) -> OrcherResult<RetryOutcome> {
        info!(
            "Handling task timeout: task_id={}, attempt={}, timeout_type={}",
            timed_out_task.task_id, timed_out_task.attempt_number, timeout_type
        );

        let decision = self.decide_timeout(timed_out_task, timeout_type)?;

        match decision {
            RetryDecision::Retry {
                backoff_duration,
                next_attempt,
                scheduled_at,
            } => {
                info!(
                    "Scheduling retry attempt {} after timeout with backoff {:?}",
                    next_attempt, backoff_duration
                );
                let new_task = self
                    .schedule_retry(timed_out_task, next_attempt, scheduled_at)
                    .await?;
                Ok(RetryOutcome::Rescheduled {
                    new_task_execution_id: new_task.id,
                    next_attempt,
                    scheduled_at,
                })
            }
            RetryDecision::MoveToDlq { reason } => {
                warn!(
                    "Moving timed-out task to DLQ: task_id={}, reason={}",
                    timed_out_task.task_id, reason
                );
                self.move_to_dlq(timed_out_task, reason.clone()).await?;
                Ok(RetryOutcome::MovedToDlq { reason })
            }
        }
    }

    /// Schedule a retry attempt by creating a new task_execution record
    async fn schedule_retry(
        &self,
        original_task: &TaskExecution,
        next_attempt: i32,
        scheduled_at: Timestamptz,
    ) -> OrcherResult<TaskExecution> {
        // Co-locate the retry attempt on the workflow's shard (matches the create path).
        Self::schedule_retry_on(
            self.pool_for(original_task.workflow_id.as_uuid()),
            original_task,
            next_attempt,
            scheduled_at,
        )
        .await
    }

    /// [`schedule_retry`](Self::schedule_retry) on a given connection, so it
    /// can join a caller's transaction.
    async fn schedule_retry_on<'e, E: sqlx::PgExecutor<'e>>(
        executor: E,
        original_task: &TaskExecution,
        next_attempt: i32,
        scheduled_at: Timestamptz,
    ) -> OrcherResult<TaskExecution> {
        debug!(
            "Creating new task execution for retry: task_id={}, attempt={}",
            original_task.task_id, next_attempt
        );

        // Create new scheduled task execution with incremented attempt number
        let new_task_id =
            TaskExecutionId::from_uuid(orcher_common::types::identifiers::new_record_id());

        let result = sqlx::query_as::<_, TaskExecutionRow>(
            r#"
            INSERT INTO task_executions (
                id, task_id, task_type, workflow_id, execution_id,
                task_queue, namespace, attempt_number, status, scheduled_at,
                schedule_to_start_timeout_secs, start_to_close_timeout_secs,
                heartbeat_timeout_secs, input, retry_policy, headers, metadata,
                created_at, updated_at, organization_id, priority,
                rate_limit_key, rate_limit_cost
            )
            -- The workflow's organization where the workflow is on this
            -- database, the attempt's own otherwise: an attempt written before
            -- tasks were stamped carries none, and its retry would otherwise
            -- reach only a worker acting for none.
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19,
                    COALESCE(
                        (SELECT organization_id FROM workflow_executions WHERE id = $4),
                        $20
                    ),
                    -- The failed attempt's priority as stored: not every read
                    -- of an attempt selects it.
                    COALESCE(
                        (SELECT priority FROM task_executions WHERE id = $21),
                        $22
                    ),
                    -- The rate limit the task counts against, from the
                    -- metadata the retry keeps (V112).
                    NULLIF(TRIM($17::jsonb #>> '{rate_limit,key}'), ''),
                    ($17::jsonb #>> '{rate_limit,cost}')::bigint)
            RETURNING id, organization_id, task_id, task_type, workflow_id, execution_id,
                      task_queue, namespace, service_identity, attempt_number, status,
                      scheduled_at, started_at, completed_at, task_token,
                      schedule_to_start_timeout_secs, start_to_close_timeout_secs,
                      heartbeat_timeout_secs, input, result, error_message, error_type,
                      error_details, retry_policy, headers, metadata,
                      last_heartbeat_at, heartbeat_details, created_at, updated_at, priority
            "#,
        )
        .bind(new_task_id.as_uuid())
        .bind(&original_task.task_id)
        .bind(&original_task.task_type)
        .bind(original_task.workflow_id.as_uuid())
        .bind(original_task.execution_id.as_uuid())
        .bind(&original_task.task_queue)
        .bind(&original_task.namespace)
        .bind(next_attempt)
        .bind("scheduled")
        .bind(scheduled_at)
        .bind(original_task.schedule_to_start_timeout_secs)
        .bind(original_task.start_to_close_timeout_secs)
        .bind(original_task.heartbeat_timeout_secs)
        .bind(&original_task.input)
        .bind(&original_task.retry_policy)
        .bind(&original_task.headers)
        .bind(&original_task.metadata)
        .bind(Timestamptz::now())
        .bind(Timestamptz::now())
        .bind(original_task.organization_id)
        .bind(original_task.id.as_uuid())
        .bind(original_task.priority)
        .fetch_one(executor)
        .await
        .map_err(|e| {
            error!("Failed to create retry task execution: {}", e);
            OrcherError::internal(format!("Failed to schedule retry: {}", e))
        })?;

        let new_task = TaskExecution::from(result);
        super::retry_dispatcher::retry_due_at(
            scheduled_at,
            new_task.id.as_uuid(),
            new_task.workflow_id.as_uuid(),
            super::retry_dispatcher::RetryTurn::of(
                new_task.organization_id,
                &new_task.namespace,
                &new_task.task_queue,
                new_task.workflow_id.as_uuid(),
                &new_task.task_id,
            ),
        );

        info!(
            "Created retry task execution: id={}, attempt={}",
            new_task.id, next_attempt
        );

        Ok(new_task)
    }

    /// Record on a task that has no attempts left why it failed for good
    /// (`dlq_reason` and `dlq_timestamp` in its metadata). Nothing is written
    /// to the `dead_letter_queue` table, which holds the engine's own queue
    /// entries and timers: a task that failed for good is found through its
    /// failed run.
    async fn move_to_dlq(&self, task: &TaskExecution, reason: DlqReason) -> OrcherResult<()> {
        Self::move_to_dlq_on(self.pool_for(task.workflow_id.as_uuid()), task, reason).await
    }

    /// [`move_to_dlq`](Self::move_to_dlq) on a given connection.
    async fn move_to_dlq_on<'e, E: sqlx::PgExecutor<'e>>(
        executor: E,
        task: &TaskExecution,
        reason: DlqReason,
    ) -> OrcherResult<()> {
        debug!(
            "Recording a task's final failure: task_id={}, attempt={}, reason={}",
            task.task_id, task.attempt_number, reason
        );

        // Store DLQ information in the task execution metadata
        let mut metadata = task.metadata.clone();
        if let Some(obj) = metadata.as_object_mut() {
            obj.insert("dlq_reason".to_string(), serde_json::json!(reason));
            obj.insert(
                "dlq_timestamp".to_string(),
                serde_json::json!(Timestamptz::now()),
            );
        }

        // Kept on the task's own row.
        sqlx::query(
            r#"
            UPDATE task_executions
            SET metadata = $1,
                updated_at = $2
            WHERE id = $3
            "#,
        )
        .bind(&metadata)
        .bind(Timestamptz::now())
        .bind(task.id.as_uuid())
        .execute(executor)
        .await
        .map_err(|e| {
            error!("Failed to update task execution DLQ metadata: {}", e);
            OrcherError::internal(format!("Failed to move task to DLQ: {}", e))
        })?;

        info!(
            "Task failed with no attempts left: task_id={}, attempt={}, reason={}",
            task.task_id, task.attempt_number, reason
        );

        Ok(())
    }

    /// Check if a task should be retried (without performing the retry)
    pub fn should_retry_task(&self, task: &TaskExecution) -> bool {
        self.evaluator.should_retry(
            task.attempt_number,
            task.retry_policy.as_ref(),
            task.error_type.as_deref(),
        )
    }

    /// Get retry statistics for a workflow execution
    pub async fn get_retry_stats(
        &self,
        workflow_id: &WorkflowId,
        execution_id: &ExecutionId,
    ) -> OrcherResult<RetryStats> {
        let result = sqlx::query_as::<_, RetryStatsRow>(
            r#"
            SELECT
                COUNT(*) as total_tasks,
                COUNT(DISTINCT task_id) as unique_tasks,
                SUM(CASE WHEN attempt_number > 1 THEN 1 ELSE 0 END) as retried_tasks,
                MAX(attempt_number) as max_attempts,
                -- AVG of an integer is NUMERIC: read as the f64 it is decoded into.
                AVG(attempt_number)::float8 as avg_attempts,
                COUNT(CASE WHEN metadata->>'dlq_reason' IS NOT NULL THEN 1 END) as dlq_tasks
            FROM task_executions
            WHERE workflow_id = $1 AND execution_id = $2
            "#,
        )
        .bind(workflow_id.as_uuid())
        .bind(execution_id.as_uuid())
        .fetch_one(self.pool_for(workflow_id.as_uuid()))
        .await
        .map_err(|e| {
            error!("Failed to fetch retry stats: {}", e);
            OrcherError::internal(format!("Failed to get retry stats: {}", e))
        })?;

        Ok(RetryStats {
            total_tasks: result.total_tasks.unwrap_or(0) as u32,
            unique_tasks: result.unique_tasks.unwrap_or(0) as u32,
            retried_tasks: result.retried_tasks.unwrap_or(0) as u32,
            max_attempts: result.max_attempts.unwrap_or(1),
            avg_attempts: result.avg_attempts.unwrap_or(1.0),
            dlq_tasks: result.dlq_tasks.unwrap_or(0) as u32,
        })
    }

    /// Note that a retry has just been handed to the outbox.
    ///
    /// The sweep does not own the row — a worker claims it — so this only stops
    /// the next sweep from re-reading the same head of the queue while the rest
    /// of the backlog goes unseen.
    pub async fn mark_dispatched(&self, task: &TaskExecution) -> OrcherResult<()> {
        // On its workflow's database, where the retry row is written.
        sqlx::query("UPDATE task_executions SET last_dispatched_at = NOW() WHERE id = $1")
            .bind(task.id.as_uuid())
            .execute(self.pool_for(task.workflow_id.as_uuid()))
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to record retry dispatch: {e}")))?;
        Ok(())
    }

    /// Find tasks ready for retry (scheduled time has passed), at most
    /// [`SWEEP_BUDGET`] of them, in turns by organization.
    ///
    /// Keyed by status/time, not the routing id, so it reads every shard pool
    /// this engine owns — a retry row lives on its workflow's shard. On each,
    /// it lists up to [`SWEEP_ORGANIZATIONS`] organizations with scheduled
    /// retries, one index probe each, starting after the last one the sweep
    /// before listed, and counts each one's ready retries up to the budget.
    /// The budget is then shared out between them, one retry each in turn,
    /// and each organization's share is read, its earliest first. So one
    /// organization's backlog delays only its own retries, and no sweep reads
    /// more than the budget of one organization's rows.
    pub async fn find_ready_retries(&self) -> OrcherResult<Vec<TaskExecution>> {
        // A retry row's organization, as the sweep index has it: rows from
        // before tasks were stamped with one share the empty one.
        const KEY: &str = "COALESCE(t.organization_id::text, '')";
        let ready = format!(
            r#"t.status = 'scheduled'
              AND t.attempt_number > 1
              AND t.scheduled_at <= $1
              -- Skip what this sweep handed over recently.
              --
              -- A row stays 'scheduled' until a worker claims it, so a retry
              -- nobody will run — its queue has no workers left, its workflow
              -- is gone — held its place at the head of this ordering for good.
              -- A hundred of those and every newer retry was starved, silently:
              -- tasks stopped retrying and nothing said so.
              AND (t.last_dispatched_at IS NULL OR t.last_dispatched_at <= $2)
              -- And skip retries for workflows that have already finished.
              -- Nothing prunes those rows, so they accumulate forever; the
              -- oldest found in practice was two weeks old, still at the head.
              AND NOT EXISTS (
                  SELECT 1 FROM workflow_executions w
                  WHERE w.id = t.workflow_id
                    AND w.status = ANY($3)
              )
              AND {shard}"#,
            shard = workflow_shard_predicate("t.workflow_id", 4),
        );
        // One organization's rows, as a range of the sweep index's first
        // column rather than an equality: the planner drops a column that
        // equals a value from the order a query asks for, so that V039's
        // index, in due order only, would serve `ORDER BY {KEY}, scheduled_at`
        // without a sort too.
        let one_organization = format!("{KEY} >= o.organization AND {KEY} <= o.organization");
        let list = |after: bool| {
            format!(
                r#"
            -- The organizations with scheduled retries, in the order of the
            -- sweep index, one probe each whatever their backlogs; then each
            -- one's ready retries, counted up to the budget.
            WITH RECURSIVE organizations(organization, n) AS (
                (SELECT {KEY}, 1 FROM task_executions t
                 WHERE t.status = 'scheduled' AND t.attempt_number > 1 {after}
                 ORDER BY {KEY} LIMIT 1)
              UNION ALL
                SELECT (SELECT {KEY} FROM task_executions t
                        WHERE t.status = 'scheduled' AND t.attempt_number > 1
                          AND {KEY} > o.organization
                        ORDER BY {KEY} LIMIT 1),
                       o.n + 1
                FROM organizations o
                WHERE o.organization IS NOT NULL AND o.n < $8
            )
            SELECT o.organization,
                   (SELECT count(*) FROM (
                        SELECT 1 FROM task_executions t
                        WHERE {one_organization} AND {ready}
                        ORDER BY {KEY}, t.scheduled_at
                        LIMIT {SWEEP_BUDGET}) r)::int4
            FROM organizations o
            WHERE o.organization IS NOT NULL
            "#,
                after = if after {
                    format!("AND {KEY} > $9")
                } else {
                    String::new()
                },
            )
        };
        let read = format!(
            r#"
            SELECT r.* FROM UNNEST($8::text[], $9::int4[]) AS o(organization, share)
            CROSS JOIN LATERAL (
                -- The organization is the workflow's, as for a claim: the
                -- dispatch made from this row is stamped with it, and a row
                -- from before tasks were stamped carries none of its own.
                SELECT id,
                       COALESCE(
                           (SELECT w.organization_id FROM workflow_executions w
                            WHERE w.id = t.workflow_id),
                           t.organization_id
                       ) AS organization_id,
                       task_id, task_type, workflow_id, execution_id,
                       task_queue, namespace, service_identity, attempt_number, status,
                       scheduled_at, started_at, completed_at, task_token,
                       schedule_to_start_timeout_secs, start_to_close_timeout_secs,
                       heartbeat_timeout_secs, input, result, error_message, error_type,
                       error_details, retry_policy, headers, metadata,
                       last_heartbeat_at, heartbeat_details, created_at, updated_at, priority
                FROM task_executions t
                WHERE {one_organization} AND {ready}
                ORDER BY {KEY}, t.scheduled_at
                LIMIT o.share
            ) r
            "#
        );
        // The earliest ready retries, whoever's they are. Fewer than the
        // budget are all there are, and go as they are.
        let earliest = format!(
            r#"
            SELECT id,
                   COALESCE(
                       (SELECT w.organization_id FROM workflow_executions w
                        WHERE w.id = t.workflow_id),
                       t.organization_id
                   ) AS organization_id,
                   task_id, task_type, workflow_id, execution_id,
                   task_queue, namespace, service_identity, attempt_number, status,
                   scheduled_at, started_at, completed_at, task_token,
                   schedule_to_start_timeout_secs, start_to_close_timeout_secs,
                   heartbeat_timeout_secs, input, result, error_message, error_type,
                   error_details, retry_policy, headers, metadata,
                   last_heartbeat_at, heartbeat_details, created_at, updated_at, priority
            FROM task_executions t
            WHERE {ready}
            ORDER BY t.scheduled_at ASC
            LIMIT {SWEEP_BUDGET}
            "#
        );
        let now = Timestamptz::now();
        // How long a row waits before this sweep looks at it again. Long enough
        // that a worker has a fair chance to claim it first, short enough that a
        // genuine redelivery is not left for minutes.
        let lease_cutoff = now
            .checked_sub(jiff::SignedDuration::from_secs(RETRY_DISPATCH_LEASE_SECS))
            .unwrap_or(now);
        let ScopedPools {
            params: (los, his, min, max),
            pools,
        } = self.owned_scope();
        let fail = |e: sqlx::Error| {
            if !orcher_storage::sharding::database_health::count_if_down(&e.to_string()) {
                error!("Failed to fetch ready retries: {}", e);
            }
            OrcherError::internal(format!("Failed to find ready retries: {}", e))
        };
        let mut earliest_rows: Vec<TaskExecutionRow> = Vec::new();
        let mut full = false;
        for &pool in &pools {
            let query = sqlx::query_as::<_, TaskExecutionRow>(sqlx::AssertSqlSafe(&*earliest))
                .bind(now)
                .bind(lease_cutoff)
                .bind(FINISHED_WORKFLOW_STATUSES)
                .bind(los.clone())
                .bind(his.clone())
                .bind(min)
                .bind(max);
            let mut tx = read_in_index_order(pool).await.map_err(fail)?;
            let batch = query.fetch_all(&mut *tx).await.map_err(fail)?;
            tx.commit().await.map_err(fail)?;
            full |= batch.len() >= SWEEP_BUDGET;
            earliest_rows.extend(batch);
        }
        earliest_rows.sort_by_key(|a| a.scheduled_at);
        if !full && earliest_rows.len() <= SWEEP_BUDGET {
            return Ok(earliest_rows.into_iter().map(TaskExecution::from).collect());
        }

        // More are ready than the budget: turns. Each database's
        // organizations with ready retries, and how many; and what each
        // database listed.
        let mut listed: Vec<(usize, String, usize)> = Vec::new();
        let mut lists: Vec<(Vec<String>, bool)> = Vec::new();
        for (p, &pool) in pools.iter().enumerate() {
            let after = self.sweep_after(pool);
            let list_from = |after: Option<String>, at_most: usize| {
                let sql = list(after.is_some());
                let (los, his) = (los.clone(), his.clone());
                async move {
                    let mut query = sqlx::query_as::<_, (String, i32)>(sqlx::AssertSqlSafe(&*sql))
                        .bind(now)
                        .bind(lease_cutoff)
                        .bind(FINISHED_WORKFLOW_STATUSES)
                        .bind(los)
                        .bind(his)
                        .bind(min)
                        .bind(max)
                        .bind(at_most as i32);
                    if let Some(after) = after {
                        query = query.bind(after);
                    }
                    let mut tx = read_in_index_order(pool).await?;
                    let organizations = query.fetch_all(&mut *tx).await?;
                    tx.commit().await?;
                    Ok::<_, sqlx::Error>(organizations)
                }
            };
            let mut organizations = list_from(after.clone(), SWEEP_ORGANIZATIONS)
                .await
                .map_err(fail)?;
            // A list that reached the end goes on from the beginning, up to
            // where it started, so that no sweep is spent on the end alone.
            if let Some(after) = &after {
                if organizations.len() < SWEEP_ORGANIZATIONS {
                    let more = list_from(None, SWEEP_ORGANIZATIONS - organizations.len())
                        .await
                        .map_err(fail)?;
                    organizations.extend(more.into_iter().take_while(|(o, _)| o <= after));
                }
            }
            lists.push((
                organizations.iter().map(|(o, _)| o.clone()).collect(),
                organizations.len() >= SWEEP_ORGANIZATIONS,
            ));
            listed.extend(
                organizations
                    .into_iter()
                    .filter(|(_, ready)| *ready > 0)
                    .map(|(o, ready)| (p, o, ready as usize)),
            );
        }
        let shares = shares_in_turns(&listed);
        for (p, &pool) in pools.iter().enumerate() {
            let (list, full) = &lists[p];
            let started_after = self.sweep_after(pool);
            self.set_sweep_after(
                pool,
                goes_on_after(p, started_after, list, *full, &listed, &shares),
            );
        }
        let mut rows: Vec<TaskExecutionRow> = Vec::new();
        for (p, &pool) in pools.iter().enumerate() {
            let (organizations, share): (Vec<String>, Vec<i32>) = listed
                .iter()
                .zip(&shares)
                .filter(|((q, _, _), share)| *q == p && **share > 0)
                .map(|((_, o, _), share)| (o.clone(), *share as i32))
                .unzip();
            if organizations.is_empty() {
                continue;
            }
            let batch = sqlx::query_as::<_, TaskExecutionRow>(sqlx::AssertSqlSafe(&*read))
                .bind(now)
                .bind(lease_cutoff)
                .bind(FINISHED_WORKFLOW_STATUSES)
                .bind(los.clone())
                .bind(his.clone())
                .bind(min)
                .bind(max)
                .bind(organizations)
                .bind(share);
            let mut tx = read_in_index_order(pool).await.map_err(fail)?;
            let batch = batch.fetch_all(&mut *tx).await.map_err(fail)?;
            tx.commit().await.map_err(fail)?;
            rows.extend(batch);
        }
        // What the turns leave unspent, as when an organization listed had
        // fewer ready than counted, goes to the earliest: a sweep never hands
        // out fewer than the earliest first would.
        if rows.len() < SWEEP_BUDGET {
            let taken: std::collections::HashSet<Uuid> = rows.iter().map(|r| r.id).collect();
            let left = SWEEP_BUDGET - rows.len();
            rows.extend(
                earliest_rows
                    .into_iter()
                    .filter(|r| !taken.contains(&r.id))
                    .take(left),
            );
        }
        // Merge across shards: earliest-scheduled first.
        rows.sort_by_key(|a| a.scheduled_at);
        rows.truncate(SWEEP_BUDGET);

        Ok(rows.into_iter().map(TaskExecution::from).collect())
    }

    /// Where the retry sweep's list of organizations goes on, on `pool`:
    /// after the last one the sweep before listed, or from the beginning.
    fn sweep_after(&self, pool: &PgPool) -> Option<String> {
        self.sweep_after
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&pool_place(pool))
            .cloned()
    }

    fn set_sweep_after(&self, pool: &PgPool, after: Option<String>) {
        let mut places = self
            .sweep_after
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match after {
            Some(after) => places.insert(pool_place(pool), after),
            None => places.remove(&pool_place(pool)),
        };
    }

    /// The retries among `due`, each a retry's id and its workflow's, whose
    /// backoff has elapsed and that the sweep would hand out: these are the
    /// ones this engine scheduled, so it hands them out when they come due,
    /// whether or not it owns their workflows' shards. Each is asked of its
    /// workflow's database alone; a database found down is passed over, and
    /// one that fails does not keep the others' retries back.
    pub async fn find_due_retries(&self, due: &[(Uuid, Uuid)]) -> Vec<TaskExecution> {
        if due.is_empty() {
            return Vec::new();
        }
        let sql = r#"
            SELECT id,
                   COALESCE(
                       (SELECT w.organization_id FROM workflow_executions w
                        WHERE w.id = t.workflow_id),
                       t.organization_id
                   ) AS organization_id,
                   task_id, task_type, workflow_id, execution_id,
                   task_queue, namespace, service_identity, attempt_number, status,
                   scheduled_at, started_at, completed_at, task_token,
                   schedule_to_start_timeout_secs, start_to_close_timeout_secs,
                   heartbeat_timeout_secs, input, result, error_message, error_type,
                   error_details, retry_policy, headers, metadata,
                   last_heartbeat_at, heartbeat_details, created_at, updated_at, priority
            FROM task_executions t
            WHERE t.id = ANY($1)
              AND t.status = 'scheduled'
              AND t.attempt_number > 1
              AND t.scheduled_at <= $2
              AND (t.last_dispatched_at IS NULL OR t.last_dispatched_at <= $3)
              AND NOT EXISTS (
                  SELECT 1 FROM workflow_executions w
                  WHERE w.id = t.workflow_id
                    AND w.status = ANY($4)
              )
            "#;
        let now = Timestamptz::now();
        let lease_cutoff = now
            .checked_sub(jiff::SignedDuration::from_secs(RETRY_DISPATCH_LEASE_SECS))
            .unwrap_or(now);
        let mut by_pool: Vec<(&PgPool, Vec<Uuid>)> = Vec::new();
        for (id, workflow_id) in due {
            let pool = self.pool_for(*workflow_id);
            match by_pool.iter_mut().find(|(p, _)| std::ptr::eq(*p, pool)) {
                Some((_, ids)) => ids.push(*id),
                None => by_pool.push((pool, vec![*id])),
            }
        }
        let mut rows: Vec<TaskExecutionRow> = Vec::new();
        for (pool, ids) in by_pool {
            if !orcher_storage::sharding::database_health::answers(pool) {
                continue;
            }
            match sqlx::query_as::<_, TaskExecutionRow>(sql)
                .bind(&ids)
                .bind(now)
                .bind(lease_cutoff)
                .bind(FINISHED_WORKFLOW_STATUSES)
                .fetch_all(pool)
                .await
            {
                Ok(batch) => rows.extend(batch),
                Err(e) => {
                    if !orcher_storage::sharding::database_health::count_if_down(&e.to_string()) {
                        error!("Failed to fetch due retries: {}", e);
                    }
                }
            }
        }
        rows.sort_by_key(|a| a.scheduled_at);
        rows.into_iter().map(TaskExecution::from).collect()
    }

    /// Find first attempts scheduled between `scheduled_since` and `grace`
    /// ago that were never marked dispatched.
    ///
    /// Before a task row and its dispatch were written in one transaction, an
    /// engine that stopped between the two left the row scheduled with nothing
    /// to deliver it. The workflow's next replay repairs its own row, but only
    /// if something replays it; these are the rows found without one.
    ///
    /// A row found here may yet have its dispatch: one written by an engine
    /// from before rows were marked. Claiming it writes its dispatch under the
    /// attempt's outbox key, which finds that one and adds nothing, and marks
    /// the row, so it is not found again.
    ///
    /// A row younger than `grace` is left to the engine that may still be
    /// writing its dispatch — during a rolling upgrade, an older engine writes
    /// the two apart. That is only to spare work: the dispatch is claimed on
    /// the row and keyed in the outbox, so finding a row too early can never
    /// dispatch its task twice.
    ///
    /// A row older than `scheduled_since` is never found. Its outbox row, if
    /// it had one, may have been deleted by data retention, and without it a
    /// dispatched task cannot be told from one that was never dispatched; see
    /// [`undispatched_repair_window`](crate::engine::undispatched_repair_window).
    pub async fn find_undispatched_first_attempts(
        &self,
        grace: std::time::Duration,
        scheduled_since: Timestamptz,
    ) -> OrcherResult<Vec<TaskExecution>> {
        let sql = format!(
            r#"
            -- The organization is the workflow's, as for a claim: the dispatch
            -- made from this row is stamped with it, and a row from before
            -- tasks were stamped carries none of its own.
            SELECT id,
                   COALESCE(
                       (SELECT w.organization_id FROM workflow_executions w
                        WHERE w.id = t.workflow_id),
                       t.organization_id
                   ) AS organization_id,
                   task_id, task_type, workflow_id, execution_id,
                   task_queue, namespace, service_identity, attempt_number, status,
                   scheduled_at, started_at, completed_at, task_token,
                   schedule_to_start_timeout_secs, start_to_close_timeout_secs,
                   heartbeat_timeout_secs, input, result, error_message, error_type,
                   error_details, retry_policy, headers, metadata,
                   last_heartbeat_at, heartbeat_details, created_at, updated_at, priority
            FROM task_executions t
            WHERE t.status = 'scheduled'
              AND t.attempt_number = 1
              AND t.last_dispatched_at IS NULL
              AND t.scheduled_at >= $1
              AND t.scheduled_at <= $2
              AND NOT EXISTS (
                  SELECT 1 FROM workflow_executions w
                  WHERE w.id = t.workflow_id
                    AND w.status = ANY($3)
              )
              AND {shard}
            ORDER BY t.scheduled_at ASC
            LIMIT 100
            "#,
            shard = workflow_shard_predicate("t.workflow_id", 4),
        );
        let now = Timestamptz::now();
        let cutoff = jiff::SignedDuration::try_from(grace)
            .ok()
            .and_then(|g| now.checked_sub(g))
            .unwrap_or(now);
        let mut rows: Vec<TaskExecutionRow> = Vec::new();
        let ScopedPools {
            params: (los, his, min, max),
            pools,
        } = self.owned_scope();
        for &pool in &pools {
            let batch = sqlx::query_as::<_, TaskExecutionRow>(sqlx::AssertSqlSafe(&*sql))
                .bind(scheduled_since)
                .bind(cutoff)
                .bind(FINISHED_WORKFLOW_STATUSES)
                .bind(los.clone())
                .bind(his.clone())
                .bind(min)
                .bind(max)
                .fetch_all(pool)
                .await
                .map_err(|e| {
                    error!("Failed to find undispatched tasks: {}", e);
                    OrcherError::internal(format!("Failed to find undispatched tasks: {}", e))
                })?;
            rows.extend(batch);
        }
        rows.sort_by_key(|a| a.scheduled_at);
        rows.truncate(100);

        Ok(rows.into_iter().map(TaskExecution::from).collect())
    }
}

// ================================================================================================
// TYPES
// ================================================================================================

/// Outcome of a retry operation
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetryOutcome {
    /// Task was rescheduled for retry
    Rescheduled {
        /// ID of the new task execution
        new_task_execution_id: TaskExecutionId,
        /// Next attempt number
        next_attempt: i32,
        /// Scheduled time for the retry
        scheduled_at: Timestamptz,
    },
    /// Task was moved to dead letter queue
    MovedToDlq {
        /// Reason for moving to DLQ
        reason: DlqReason,
    },
}

/// Statistics about task retries for a workflow execution
#[derive(Debug, Clone, PartialEq)]
pub struct RetryStats {
    /// Total number of task execution records
    pub total_tasks: u32,
    /// Number of unique task IDs
    pub unique_tasks: u32,
    /// Number of tasks that were retried (attempt > 1)
    pub retried_tasks: u32,
    /// Maximum attempt number seen
    pub max_attempts: i32,
    /// Average attempt number
    pub avg_attempts: f64,
    /// Number of tasks in DLQ
    pub dlq_tasks: u32,
}

// ================================================================================================
// DATABASE TYPES
// ================================================================================================

#[derive(Debug, sqlx::FromRow)]
struct TaskExecutionRow {
    id: uuid::Uuid,
    organization_id: Option<uuid::Uuid>,
    task_id: String,
    task_type: String,
    workflow_id: uuid::Uuid,
    execution_id: uuid::Uuid,
    task_queue: String,
    namespace: String,
    service_identity: Option<String>,
    attempt_number: i32,
    status: String,
    scheduled_at: Timestamptz,
    started_at: Option<Timestamptz>,
    completed_at: Option<Timestamptz>,
    task_token: Option<String>,
    schedule_to_start_timeout_secs: Option<i32>,
    start_to_close_timeout_secs: Option<i32>,
    heartbeat_timeout_secs: Option<i32>,
    input: Option<Vec<u8>>,
    result: Option<Vec<u8>>,
    error_message: Option<String>,
    error_type: Option<String>,
    error_details: Option<serde_json::Value>,
    retry_policy: Option<serde_json::Value>,
    headers: serde_json::Value,
    metadata: serde_json::Value,
    last_heartbeat_at: Option<Timestamptz>,
    heartbeat_details: Option<Vec<u8>>,
    created_at: Timestamptz,
    updated_at: Timestamptz,
    #[sqlx(default)]
    priority: i32,
}

impl From<TaskExecutionRow> for TaskExecution {
    fn from(row: TaskExecutionRow) -> Self {
        Self {
            id: TaskExecutionId::from_uuid(row.id),
            organization_id: row.organization_id,
            task_id: row.task_id,
            task_type: row.task_type,
            workflow_id: WorkflowId::from_uuid(row.workflow_id),
            execution_id: ExecutionId::from_uuid(row.execution_id),
            task_queue: row.task_queue,
            namespace: row.namespace,
            service_identity: row.service_identity,
            attempt_number: row.attempt_number,
            status: row.status,
            scheduled_at: row.scheduled_at,
            started_at: row.started_at,
            completed_at: row.completed_at,
            task_token: row.task_token,
            schedule_to_start_timeout_secs: row.schedule_to_start_timeout_secs,
            start_to_close_timeout_secs: row.start_to_close_timeout_secs,
            heartbeat_timeout_secs: row.heartbeat_timeout_secs,
            input: row.input,
            result: row.result,
            error_message: row.error_message,
            error_type: row.error_type,
            error_details: row.error_details,
            retry_policy: row.retry_policy,
            headers: row.headers,
            metadata: row.metadata,
            last_heartbeat_at: row.last_heartbeat_at,
            heartbeat_details: row.heartbeat_details,
            created_at: row.created_at,
            updated_at: row.updated_at,
            priority: row.priority,
            fairness_key: None,
            fairness_weight: None,
        }
    }
}

#[derive(Debug, sqlx::FromRow)]
struct RetryStatsRow {
    total_tasks: Option<i64>,
    unique_tasks: Option<i64>,
    retried_tasks: Option<i64>,
    max_attempts: Option<i32>,
    avg_attempts: Option<f64>,
    dlq_tasks: Option<i64>,
}

// ================================================================================================
// TESTS
// ================================================================================================

/// The metadata field counting a task's attempts that the service behind its
/// rate limit refused, which its retry policy does not count.
pub const REFUSED_ATTEMPTS: &str = "rate_limit_refused_attempts";

/// How many of `task`'s attempts the service behind its rate limit refused.
pub fn refused_attempts(task: &TaskExecution) -> u64 {
    task.metadata
        .get(REFUSED_ATTEMPTS)
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0)
}

/// `task`'s attempt as its retry policy counts it: without the attempts a
/// rate limit's service refused.
fn counted_attempts(task: &TaskExecution) -> i32 {
    let refused = i32::try_from(refused_attempts(task)).unwrap_or(i32::MAX);
    task.attempt_number.saturating_sub(refused).max(1)
}

/// A retry decision numbered after `task`'s own attempt, whatever attempt
/// the policy counted.
fn renumbered(decision: RetryDecision, task: &TaskExecution) -> RetryDecision {
    match decision {
        RetryDecision::Retry {
            backoff_duration,
            scheduled_at,
            ..
        } => RetryDecision::Retry {
            backoff_duration,
            next_attempt: task.attempt_number + 1,
            scheduled_at,
        },
        other => other,
    }
}

#[cfg(test)]
mod tests {

    /// The sweep's budget goes one retry each in turn: an organization with
    /// a large backlog gets what the others leave, and one spread over two
    /// databases gets no more turns than one on a single database.
    #[test]
    fn the_sweep_budget_goes_in_turns_by_organization() {
        let listed = vec![
            (0, "busy".to_string(), 100),
            (0, "few".to_string(), 3),
            (0, "spread".to_string(), 100),
            (1, "spread".to_string(), 100),
        ];
        let shares = shares_in_turns(&listed);
        assert_eq!(shares.iter().sum::<usize>(), SWEEP_BUDGET);
        assert_eq!(shares[1], 3, "the few are all taken");
        assert_eq!(shares[0], 49);
        assert_eq!(shares[2] + shares[3], 48, "spread counts as one");
        assert_eq!(shares_in_turns(&[(0, "one".to_string(), 7)]), vec![7]);
        assert!(shares_in_turns(&[]).is_empty());
    }

    /// Organizations on two databases take turns as one list: a hundred on
    /// the first leave the second's fifty their turns, and one with retries
    /// on both gets some on each. The next sweep goes on after the last
    /// organization served on each database, not the last listed.
    #[test]
    fn databases_take_turns_and_the_next_sweep_goes_on_after_the_last_served() {
        let mut listed: Vec<(usize, String, usize)> =
            (0..100).map(|i| (0, format!("a{i:03}"), 1)).collect();
        listed.extend((0..50).map(|i| (1, format!("b{i:03}"), 1)));
        let shares = shares_in_turns(&listed);
        assert_eq!(shares[..100].iter().sum::<usize>(), 50);
        assert_eq!(shares[100..].iter().sum::<usize>(), 50);
        let first: Vec<String> = listed[..100].iter().map(|(_, o, _)| o.clone()).collect();
        let second: Vec<String> = listed[100..].iter().map(|(_, o, _)| o.clone()).collect();
        assert_eq!(
            goes_on_after(0, None, &first, true, &listed, &shares),
            Some("a049".to_string()),
            "the first unserved is next"
        );
        assert_eq!(
            goes_on_after(1, None, &second, false, &listed, &shares),
            None,
            "all served and the end reached"
        );
        assert_eq!(
            goes_on_after(1, None, &second, true, &listed, &shares),
            Some("b049".to_string())
        );

        let both = vec![(0, "one".to_string(), 100), (1, "one".to_string(), 5)];
        let shares = shares_in_turns(&both);
        assert_eq!(shares, vec![95, 5], "its turns go to each database");
    }

    use super::*;

    #[test]
    fn test_retry_outcome_equality() {
        let outcome1 = RetryOutcome::Rescheduled {
            new_task_execution_id: TaskExecutionId::new_v4(),
            next_attempt: 2,
            scheduled_at: Timestamptz::now(),
        };

        let outcome2 = RetryOutcome::MovedToDlq {
            reason: DlqReason::MaxAttemptsExceeded {
                max_attempts: 3,
                current_attempt: 3,
            },
        };

        assert_ne!(outcome1, outcome2);
    }

    #[test]
    fn test_retry_stats_default() {
        let stats = RetryStats {
            total_tasks: 10,
            unique_tasks: 5,
            retried_tasks: 3,
            max_attempts: 4,
            avg_attempts: 1.8,
            dlq_tasks: 1,
        };

        assert_eq!(stats.total_tasks, 10);
        assert_eq!(stats.unique_tasks, 5);
        assert_eq!(stats.retried_tasks, 3);
        assert_eq!(stats.max_attempts, 4);
        assert!((stats.avg_attempts - 1.8).abs() < 0.01);
        assert_eq!(stats.dlq_tasks, 1);
    }
}
