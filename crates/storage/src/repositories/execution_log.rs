//! # ExecutionLog Repository
//!
//! Storage layer for durable step-level execution tracking (ctx.execute() API).
//!
//! This repository provides persistence for the ExecutionLog feature in Orcher v2.2,
//! enabling step-level replay protection and result caching.
//!
//! ## Features
//!
//! - Step-level result storage and retrieval
//! - Execution status tracking (pending, running, completed, failed)
//! - Retry attempt counting
//! - Input/output serialization (JSONB)
//! - Query capabilities for workflow introspection
//!
//! ## Usage
//!
//! ```rust,no_run
//! use orcher_storage::repositories::execution_log::{
//!     ExecutionLogRepository, PostgresExecutionLogRepository, ExecutionLogEntry, ExecutionLogStatus
//! };
//! use sqlx::PgPool;
//! use uuid::Uuid;
//!
//! # async fn example(pool: PgPool) -> Result<(), Box<dyn std::error::Error>> {
//! let repo = PostgresExecutionLogRepository::new(pool);
//! let workflow_id = Uuid::new_v4();
//!
//! // Check if step has already completed
//! if let Some(entry) = repo.get_entry(workflow_id, "fetch_user").await? {
//!     if entry.status == ExecutionLogStatus::Completed {
//!         println!("Step already completed, replaying result");
//!         return Ok(());
//!     }
//! }
//!
//! // Store new execution entry
//! let entry = ExecutionLogEntry {
//!     workflow_id,
//!     step_name: "fetch_user".to_string(),
//!     status: ExecutionLogStatus::Running,
//!     input: Some(serde_json::json!({"user_id": 123})),
//!     ..Default::default()
//! };
//! repo.store_entry(&entry).await?;
//! # Ok(())
//! # }
//! ```

use async_trait::async_trait;
use orcher_common::types::time::Timestamptz;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::fmt;
use uuid::Uuid;

use crate::error::{StorageError, StorageResult};

// ============================================================================
// Types and Enums
// ============================================================================

/// ExecutionLog entry status
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, sqlx::Type)]
#[sqlx(type_name = "execution_log_status", rename_all = "lowercase")]
pub enum ExecutionLogStatus {
    /// Step is queued for execution
    Pending,
    /// Step is currently executing
    Running,
    /// Step completed successfully
    Completed,
    /// Step failed with error
    Failed,
    /// Step was cancelled before completion
    Cancelled,
}

/// ExecutionLog step type (Option C: Generic step model)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, sqlx::Type)]
#[sqlx(type_name = "execution_step_type")]
pub enum ExecutionStepType {
    /// Distributed task execution (ctx.execute_task)
    #[sqlx(rename = "task")]
    Task,
    /// Inline closure execution (ctx.execute)
    #[sqlx(rename = "closure")]
    Closure,
    /// Child workflow execution
    #[sqlx(rename = "child_workflow")]
    ChildWorkflow,
    /// Side effects, local activities, etc.
    #[sqlx(rename = "side_effect")]
    SideEffect,
}

impl fmt::Display for ExecutionStepType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Task => write!(f, "task"),
            Self::Closure => write!(f, "closure"),
            Self::ChildWorkflow => write!(f, "child_workflow"),
            Self::SideEffect => write!(f, "side_effect"),
        }
    }
}

impl fmt::Display for ExecutionLogStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pending => write!(f, "pending"),
            Self::Running => write!(f, "running"),
            Self::Completed => write!(f, "completed"),
            Self::Failed => write!(f, "failed"),
            Self::Cancelled => write!(f, "cancelled"),
        }
    }
}

/// ExecutionLog entry (database row)
#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow)]
pub struct ExecutionLogEntry {
    /// Workflow execution identifier
    pub workflow_id: Uuid,
    /// Unique step name within the workflow
    pub step_name: String,
    /// Step execution type (task, closure, child_workflow, side_effect)
    pub step_type: ExecutionStepType,
    /// Execution attempt number
    pub execution_attempt: i32,
    /// Current status
    pub status: ExecutionLogStatus,
    /// Step input (JSONB)
    pub input: Option<serde_json::Value>,
    /// Step result (JSONB, NULL until completed)
    pub result: Option<serde_json::Value>,
    /// Error message (if failed)
    pub error_message: Option<String>,
    /// Error details (JSONB)
    pub error_details: Option<serde_json::Value>,
    /// Entry creation timestamp
    pub created_at: Timestamptz,
    /// Step started timestamp
    pub started_at: Option<Timestamptz>,
    /// Step completed/failed timestamp
    pub completed_at: Option<Timestamptz>,
    /// Duration in milliseconds
    pub duration_ms: Option<i64>,
    /// Retry count
    pub retry_count: i32,
    /// Last error message
    pub last_error: Option<String>,
}

impl Default for ExecutionLogEntry {
    fn default() -> Self {
        Self {
            workflow_id: Uuid::nil(),
            step_name: String::new(),
            step_type: ExecutionStepType::Task,
            execution_attempt: 1,
            status: ExecutionLogStatus::Pending,
            input: None,
            result: None,
            error_message: None,
            error_details: None,
            created_at: Timestamptz::now(),
            started_at: None,
            completed_at: None,
            duration_ms: None,
            retry_count: 0,
            last_error: None,
        }
    }
}

/// Query filter for execution log entries
#[derive(Debug, Clone, Default)]
pub struct ExecutionLogFilter {
    /// Filter by workflow ID
    pub workflow_id: Option<Uuid>,
    /// Filter by status
    pub status: Option<ExecutionLogStatus>,
    /// Limit results
    pub limit: Option<i64>,
    /// Offset for pagination
    pub offset: Option<i64>,
}

// ============================================================================
// Repository Trait
// ============================================================================

/// ExecutionLog storage repository trait
#[async_trait]
pub trait ExecutionLogRepository: Send + Sync {
    /// Get a single execution log entry by workflow_id + step_name
    async fn get_entry(
        &self,
        workflow_id: Uuid,
        step_name: &str,
    ) -> StorageResult<Option<ExecutionLogEntry>>;

    /// Store a new execution log entry (or update existing)
    async fn store_entry(&self, entry: &ExecutionLogEntry) -> StorageResult<()>;

    /// Store a step's terminal failure or cancellation, unless the step has
    /// already completed. Returns whether the row was written.
    ///
    /// A failure can be recorded while the same attempt's completion races
    /// it; the completion is the step's outcome, and an upsert that replaced
    /// it would hand the workflow a failure for a task that succeeded.
    async fn store_failure(&self, entry: &ExecutionLogEntry) -> StorageResult<bool>;

    /// Mark an entry as running (set started_at)
    async fn mark_running(&self, workflow_id: Uuid, step_name: &str) -> StorageResult<()>;

    /// Mark an entry as completed (set result, completed_at, duration)
    async fn mark_completed(
        &self,
        workflow_id: Uuid,
        step_name: &str,
        result: serde_json::Value,
    ) -> StorageResult<()>;

    /// Mark an entry as failed (set error, completed_at, duration, increment retry_count)
    async fn mark_failed(
        &self,
        workflow_id: Uuid,
        step_name: &str,
        error_message: &str,
        error_details: Option<serde_json::Value>,
    ) -> StorageResult<()>;

    /// List all entries for a workflow
    async fn list_entries(&self, workflow_id: Uuid) -> StorageResult<Vec<ExecutionLogEntry>>;

    /// List entries with filter
    async fn list_entries_filtered(
        &self,
        filter: &ExecutionLogFilter,
    ) -> StorageResult<Vec<ExecutionLogEntry>>;

    /// Count entries matching filter
    async fn count_entries(&self, filter: &ExecutionLogFilter) -> StorageResult<i64>;

    /// Delete all entries for a workflow (for cleanup)
    async fn delete_workflow_entries(&self, workflow_id: Uuid) -> StorageResult<u64>;

    /// Get execution statistics for a workflow
    async fn get_workflow_stats(&self, workflow_id: Uuid) -> StorageResult<WorkflowExecutionStats>;

    /// Store a completed step's row, as [`store_entry`](Self::store_entry)
    /// does, but where the process has a step-log writer
    /// ([`init_step_log_writer`]), in its next multi-row write rather than
    /// a commit of its own. Only for a step whose result its run's journal
    /// holds: nothing replays from this row, and should it be lost with the
    /// process, [`store_missing`](Self::store_missing) puts it back.
    async fn store_completed_soon(&self, entry: ExecutionLogEntry) -> StorageResult<()> {
        self.store_entry(&entry).await
    }

    /// Store each of `entries` whose step has no row yet, leaving the rows
    /// there as they are. Returns how many were written.
    async fn store_missing(&self, entries: &[ExecutionLogEntry]) -> StorageResult<u64> {
        let mut written = 0;
        for entry in entries {
            if self
                .get_entry(entry.workflow_id, &entry.step_name)
                .await?
                .is_none()
            {
                self.store_entry(entry).await?;
                written += 1;
            }
        }
        Ok(written)
    }
}

/// Execution statistics for a workflow
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowExecutionStats {
    /// The workflow execution ID
    pub workflow_id: Uuid,
    /// Total number of steps in the workflow
    pub total_steps: i64,
    /// Number of steps that have completed
    pub completed_steps: i64,
    /// Number of steps that have failed
    pub failed_steps: i64,
    /// Number of steps currently running
    pub running_steps: i64,
    /// Number of steps that are pending execution
    pub pending_steps: i64,
    /// Total duration of all steps in milliseconds
    pub total_duration_ms: i64,
    /// Average duration per step in milliseconds
    pub average_step_duration_ms: Option<i64>,
}

// ============================================================================
// PostgreSQL Implementation
// ============================================================================

/// PostgreSQL implementation of ExecutionLogRepository
#[derive(Clone)]
pub struct PostgresExecutionLogRepository {
    pool: PgPool,
}

impl PostgresExecutionLogRepository {
    /// Create a new PostgreSQL ExecutionLog repository
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Get reference to the underlying database pool
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

/// The columns every insert of a row writes, in order.
const ENTRY_COLUMNS: &str = "INSERT INTO execution_log (workflow_id, step_name, step_type, \
     execution_attempt, status, input, result, error_message, error_details, created_at, \
     started_at, completed_at, duration_ms, retry_count, last_error) ";

/// A multi-row insert of `entries`, each step once.
fn push_entries<'a>(
    builder: &mut sqlx::QueryBuilder<sqlx::Postgres>,
    entries: impl IntoIterator<Item = &'a ExecutionLogEntry>,
) {
    builder.push_values(entries, |mut b, entry| {
        b.push_bind(entry.workflow_id)
            .push_bind(&entry.step_name)
            .push_bind(entry.step_type)
            .push_bind(entry.execution_attempt)
            .push_bind(entry.status)
            .push_bind(&entry.input)
            .push_bind(&entry.result)
            .push_bind(&entry.error_message)
            .push_bind(&entry.error_details)
            .push_bind(entry.created_at)
            .push_bind(entry.started_at)
            .push_bind(entry.completed_at)
            .push_bind(entry.duration_ms)
            .push_bind(entry.retry_count)
            .push_bind(&entry.last_error);
    });
}

/// The last of `entries` for each step (one statement may not write a row
/// twice), ordered by workflow and step.
///
/// Every multi-row write of the table goes through here, so each takes its
/// rows' locks in that one order. In the order the rows came, the step-log
/// writer and a run's completion restoring its rows could each hold a row
/// the other was waiting for, and one of the two was cancelled as a
/// deadlock.
fn last_per_step(entries: &[ExecutionLogEntry]) -> Vec<&ExecutionLogEntry> {
    let mut last = std::collections::BTreeMap::new();
    for entry in entries {
        last.insert((entry.workflow_id, entry.step_name.as_str()), entry);
    }
    last.into_values().collect()
}

impl PostgresExecutionLogRepository {
    /// [`store_entry`](ExecutionLogRepository::store_entry) for each of
    /// `entries`, in one statement; where a step comes more than once, its
    /// last entry is the one kept.
    pub async fn store_entries(&self, entries: &[ExecutionLogEntry]) -> StorageResult<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut builder = sqlx::QueryBuilder::new(ENTRY_COLUMNS);
        push_entries(&mut builder, last_per_step(entries));
        builder.push(
            r#" ON CONFLICT (workflow_id, step_name) DO UPDATE SET
                step_type = EXCLUDED.step_type,
                execution_attempt = EXCLUDED.execution_attempt,
                status = EXCLUDED.status,
                input = EXCLUDED.input,
                result = EXCLUDED.result,
                error_message = EXCLUDED.error_message,
                error_details = EXCLUDED.error_details,
                started_at = EXCLUDED.started_at,
                completed_at = EXCLUDED.completed_at,
                duration_ms = EXCLUDED.duration_ms,
                retry_count = EXCLUDED.retry_count,
                last_error = EXCLUDED.last_error"#,
        );
        builder
            .build()
            .persistent(false)
            .execute(&self.pool)
            .await
            .map_err(|e| StorageError::DatabaseError(e.to_string()))?;
        Ok(())
    }
}

// ============================================================================
// Step-log writer
// ============================================================================

/// Rows a step-log writer takes before it writes them, at most.
const STEP_LOG_BATCH: usize = 256;
/// How long a row waits for others before it is written, at most.
const STEP_LOG_WAIT: std::time::Duration = std::time::Duration::from_millis(10);
/// Rows queued for the writer, at most; past it a row is written on its own.
const STEP_LOG_QUEUE: usize = 16_384;
/// Bytes of values a writer's statement carries, at most: one statement of
/// 256 large results would grow its connection's buffers, and the copies
/// made to send it, to several times their sum.
const STEP_LOG_BATCH_BYTES: usize = 16 << 20;
/// Bytes of values queued for the writer, at most; past it a row is written
/// on its own. A queued row is acknowledged, so its values are held where
/// nothing that bounds the engine's memory by what it receives sees them:
/// a row written on its own keeps its completion's caller waiting, and the
/// room its message took, until it is written.
const STEP_LOG_QUEUE_BYTES: usize = 32 << 20;

/// Bytes of values queued for the writer now.
static STEP_LOG_QUEUED_BYTES: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// About the bytes a JSON value holds: its text, and a little for each part.
fn json_bytes(value: &serde_json::Value) -> usize {
    use serde_json::Value;
    const PART: usize = 16;
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => PART,
        Value::String(s) => PART + s.len(),
        Value::Array(items) => PART + items.iter().map(json_bytes).sum::<usize>(),
        Value::Object(fields) => {
            PART + fields
                .iter()
                .map(|(k, v)| PART + k.len() + json_bytes(v))
                .sum::<usize>()
        }
    }
}

impl ExecutionLogEntry {
    /// About the bytes its values hold.
    fn value_bytes(&self) -> usize {
        let text = |s: &Option<String>| s.as_ref().map_or(0, String::len);
        let json = |v: &Option<serde_json::Value>| v.as_ref().map_or(0, json_bytes);
        self.step_name.len()
            + json(&self.input)
            + json(&self.result)
            + text(&self.error_message)
            + json(&self.error_details)
            + text(&self.last_error)
    }
}

/// Room for `bytes` more in the writer's queue, taken; false if there is none.
fn take_queue_room(bytes: usize) -> bool {
    use std::sync::atomic::Ordering;
    let before = STEP_LOG_QUEUED_BYTES.fetch_add(bytes, Ordering::AcqRel);
    if before.saturating_add(bytes) <= STEP_LOG_QUEUE_BYTES {
        return true;
    }
    STEP_LOG_QUEUED_BYTES.fetch_sub(bytes, Ordering::AcqRel);
    false
}

fn give_back_queue_room(bytes: usize) {
    STEP_LOG_QUEUED_BYTES.fetch_sub(bytes, std::sync::atomic::Ordering::AcqRel);
}

static STEP_LOG_WRITER: std::sync::OnceLock<tokio::sync::mpsc::Sender<(ExecutionLogEntry, usize)>> =
    std::sync::OnceLock::new();

/// Start this process's step-log writer: completed steps' rows handed to
/// [`store_completed_soon`](ExecutionLogRepository::store_completed_soon)
/// are written together, every [`STEP_LOG_WAIT`] or [`STEP_LOG_BATCH`] rows,
/// one statement and one commit each time. Only the first call starts one.
///
/// A row is acknowledged before it is written. It is not lost by that: the
/// step's result is in its run's journal, committed with its completion, and
/// [`store_missing`](ExecutionLogRepository::store_missing) restores a row
/// from it.
pub fn init_step_log_writer(pool: PgPool) {
    STEP_LOG_WRITER.get_or_init(|| {
        let (tx, rx) = tokio::sync::mpsc::channel(STEP_LOG_QUEUE);
        tokio::spawn(write_step_logs(
            PostgresExecutionLogRepository::new(pool),
            rx,
        ));
        tx
    });
}

async fn write_step_logs(
    repo: PostgresExecutionLogRepository,
    mut rx: tokio::sync::mpsc::Receiver<(ExecutionLogEntry, usize)>,
) {
    let mut batch = Vec::with_capacity(STEP_LOG_BATCH);
    // A row taken that did not fit the last batch: the next one's first.
    let mut next: Option<(ExecutionLogEntry, usize)> = None;
    loop {
        let first = match next.take() {
            Some(first) => first,
            None => match rx.recv().await {
                Some(first) => first,
                None => break,
            },
        };
        let mut bytes = first.1;
        batch.push(first.0);
        let deadline = tokio::time::Instant::now() + STEP_LOG_WAIT;
        while batch.len() < STEP_LOG_BATCH && bytes < STEP_LOG_BATCH_BYTES {
            match tokio::time::timeout_at(deadline, rx.recv()).await {
                Ok(Some((entry, size))) if bytes + size > STEP_LOG_BATCH_BYTES => {
                    next = Some((entry, size));
                    break;
                }
                Ok(Some((entry, size))) => {
                    bytes += size;
                    batch.push(entry);
                }
                Ok(None) | Err(_) => break,
            }
        }
        if let Err(e) = repo.store_entries(&batch).await {
            // One bad row must not cost the others theirs.
            tracing::warn!(
                rows = batch.len(),
                error = %e,
                "Writing step log rows together failed; writing each on its own"
            );
            for entry in &batch {
                if let Err(e) = repo.store_entry(entry).await {
                    tracing::warn!(
                        workflow_id = %entry.workflow_id,
                        step_name = %entry.step_name,
                        error = %e,
                        "Failed to write a step log row; the workflow's completion restores it"
                    );
                }
            }
        }
        batch.clear();
        give_back_queue_room(bytes);
    }
}

#[async_trait]
impl ExecutionLogRepository for PostgresExecutionLogRepository {
    async fn store_completed_soon(&self, entry: ExecutionLogEntry) -> StorageResult<()> {
        let bytes = entry.value_bytes();
        let entry = match STEP_LOG_WRITER.get() {
            Some(writer) if take_queue_room(bytes) => match writer.try_send((entry, bytes)) {
                Ok(()) => return Ok(()),
                Err(tokio::sync::mpsc::error::TrySendError::Full((entry, _)))
                | Err(tokio::sync::mpsc::error::TrySendError::Closed((entry, _))) => {
                    give_back_queue_room(bytes);
                    entry
                }
            },
            _ => entry,
        };
        self.store_entry(&entry).await
    }

    async fn store_missing(&self, entries: &[ExecutionLogEntry]) -> StorageResult<u64> {
        if entries.is_empty() {
            return Ok(0);
        }
        let mut builder = sqlx::QueryBuilder::new(ENTRY_COLUMNS);
        push_entries(&mut builder, last_per_step(entries));
        builder.push(" ON CONFLICT (workflow_id, step_name) DO NOTHING");
        let written = builder
            .build()
            .persistent(false)
            .execute(&self.pool)
            .await
            .map_err(|e| StorageError::DatabaseError(e.to_string()))?
            .rows_affected();
        Ok(written)
    }

    async fn get_entry(
        &self,
        workflow_id: Uuid,
        step_name: &str,
    ) -> StorageResult<Option<ExecutionLogEntry>> {
        let result = sqlx::query_as::<_, ExecutionLogEntry>(
            r#"
            SELECT
                workflow_id,
                step_name,
                step_type,
                execution_attempt,
                status,
                input,
                result,
                error_message,
                error_details,
                created_at,
                started_at,
                completed_at,
                duration_ms,
                retry_count,
                last_error
            FROM execution_log
            WHERE workflow_id = $1 AND step_name = $2
            "#,
        )
        .bind(workflow_id)
        .bind(step_name)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| StorageError::DatabaseError(e.to_string()))?;

        Ok(result)
    }

    async fn store_entry(&self, entry: &ExecutionLogEntry) -> StorageResult<()> {
        sqlx::query(
            r#"
            INSERT INTO execution_log (
                workflow_id,
                step_name,
                step_type,
                execution_attempt,
                status,
                input,
                result,
                error_message,
                error_details,
                created_at,
                started_at,
                completed_at,
                duration_ms,
                retry_count,
                last_error
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
            ON CONFLICT (workflow_id, step_name) DO UPDATE SET
                step_type = EXCLUDED.step_type,
                execution_attempt = EXCLUDED.execution_attempt,
                status = EXCLUDED.status,
                input = EXCLUDED.input,
                result = EXCLUDED.result,
                error_message = EXCLUDED.error_message,
                error_details = EXCLUDED.error_details,
                started_at = EXCLUDED.started_at,
                completed_at = EXCLUDED.completed_at,
                duration_ms = EXCLUDED.duration_ms,
                retry_count = EXCLUDED.retry_count,
                last_error = EXCLUDED.last_error
            "#,
        )
        .bind(entry.workflow_id)
        .bind(&entry.step_name)
        .bind(entry.step_type)
        .bind(entry.execution_attempt)
        .bind(entry.status)
        .bind(&entry.input)
        .bind(&entry.result)
        .bind(&entry.error_message)
        .bind(&entry.error_details)
        .bind(entry.created_at)
        .bind(entry.started_at)
        .bind(entry.completed_at)
        .bind(entry.duration_ms)
        .bind(entry.retry_count)
        .bind(&entry.last_error)
        .execute(&self.pool)
        .await
        .map_err(|e| StorageError::DatabaseError(e.to_string()))?;

        Ok(())
    }

    async fn store_failure(&self, entry: &ExecutionLogEntry) -> StorageResult<bool> {
        let written = sqlx::query(
            r#"
            INSERT INTO execution_log (
                workflow_id,
                step_name,
                step_type,
                execution_attempt,
                status,
                input,
                result,
                error_message,
                error_details,
                created_at,
                started_at,
                completed_at,
                duration_ms,
                retry_count,
                last_error
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
            ON CONFLICT (workflow_id, step_name) DO UPDATE SET
                step_type = EXCLUDED.step_type,
                execution_attempt = EXCLUDED.execution_attempt,
                status = EXCLUDED.status,
                input = EXCLUDED.input,
                result = EXCLUDED.result,
                error_message = EXCLUDED.error_message,
                error_details = EXCLUDED.error_details,
                started_at = EXCLUDED.started_at,
                completed_at = EXCLUDED.completed_at,
                duration_ms = EXCLUDED.duration_ms,
                retry_count = EXCLUDED.retry_count,
                last_error = EXCLUDED.last_error
            WHERE execution_log.status <> 'completed'::execution_log_status
            "#,
        )
        .bind(entry.workflow_id)
        .bind(&entry.step_name)
        .bind(entry.step_type)
        .bind(entry.execution_attempt)
        .bind(entry.status)
        .bind(&entry.input)
        .bind(&entry.result)
        .bind(&entry.error_message)
        .bind(&entry.error_details)
        .bind(entry.created_at)
        .bind(entry.started_at)
        .bind(entry.completed_at)
        .bind(entry.duration_ms)
        .bind(entry.retry_count)
        .bind(&entry.last_error)
        .execute(&self.pool)
        .await
        .map_err(|e| StorageError::DatabaseError(e.to_string()))?
        .rows_affected();
        Ok(written > 0)
    }

    async fn mark_running(&self, workflow_id: Uuid, step_name: &str) -> StorageResult<()> {
        sqlx::query(
            r#"
            UPDATE execution_log
            SET
                status = 'running'::execution_log_status,
                started_at = NOW()
            WHERE workflow_id = $1 AND step_name = $2
            "#,
        )
        .bind(workflow_id)
        .bind(step_name)
        .execute(&self.pool)
        .await
        .map_err(|e| StorageError::DatabaseError(e.to_string()))?;

        Ok(())
    }

    async fn mark_completed(
        &self,
        workflow_id: Uuid,
        step_name: &str,
        result: serde_json::Value,
    ) -> StorageResult<()> {
        sqlx::query(
            r#"
            UPDATE execution_log
            SET
                status = 'completed'::execution_log_status,
                result = $3,
                completed_at = NOW(),
                duration_ms = EXTRACT(EPOCH FROM (NOW() - started_at)) * 1000
            WHERE workflow_id = $1 AND step_name = $2
            "#,
        )
        .bind(workflow_id)
        .bind(step_name)
        .bind(result)
        .execute(&self.pool)
        .await
        .map_err(|e| StorageError::DatabaseError(e.to_string()))?;

        Ok(())
    }

    async fn mark_failed(
        &self,
        workflow_id: Uuid,
        step_name: &str,
        error_message: &str,
        error_details: Option<serde_json::Value>,
    ) -> StorageResult<()> {
        sqlx::query(
            r#"
            UPDATE execution_log
            SET
                status = 'failed'::execution_log_status,
                error_message = $3,
                error_details = $4,
                completed_at = NOW(),
                duration_ms = EXTRACT(EPOCH FROM (NOW() - started_at)) * 1000,
                retry_count = retry_count + 1,
                last_error = $3
            WHERE workflow_id = $1 AND step_name = $2
            "#,
        )
        .bind(workflow_id)
        .bind(step_name)
        .bind(error_message)
        .bind(error_details)
        .execute(&self.pool)
        .await
        .map_err(|e| StorageError::DatabaseError(e.to_string()))?;

        Ok(())
    }

    async fn list_entries(&self, workflow_id: Uuid) -> StorageResult<Vec<ExecutionLogEntry>> {
        let results = sqlx::query_as::<_, ExecutionLogEntry>(
            r#"
            SELECT
                workflow_id,
                step_name,
                step_type,
                execution_attempt,
                status,
                input,
                result,
                error_message,
                error_details,
                created_at,
                started_at,
                completed_at,
                duration_ms,
                retry_count,
                last_error
            FROM execution_log
            WHERE workflow_id = $1
            ORDER BY created_at ASC
            "#,
        )
        .bind(workflow_id)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| StorageError::DatabaseError(e.to_string()))?;

        Ok(results)
    }

    async fn list_entries_filtered(
        &self,
        filter: &ExecutionLogFilter,
    ) -> StorageResult<Vec<ExecutionLogEntry>> {
        let mut query = String::from(
            r#"
            SELECT
                workflow_id,
                step_name,
                step_type,
                execution_attempt,
                status,
                input,
                result,
                error_message,
                error_details,
                created_at,
                started_at,
                completed_at,
                duration_ms,
                retry_count,
                last_error
            FROM execution_log
            WHERE 1=1
            "#,
        );

        if filter.workflow_id.is_some() {
            query.push_str(" AND workflow_id = $1");
        }
        if filter.status.is_some() {
            query.push_str(" AND status = $2");
        }

        query.push_str(" ORDER BY created_at ASC");

        if let Some(limit) = filter.limit {
            query.push_str(&format!(" LIMIT {}", limit));
        }
        if let Some(offset) = filter.offset {
            query.push_str(&format!(" OFFSET {}", offset));
        }

        let mut q = sqlx::query_as::<_, ExecutionLogEntry>(sqlx::AssertSqlSafe(&*query));

        if let Some(wf_id) = filter.workflow_id {
            q = q.bind(wf_id);
        }
        if let Some(status) = filter.status {
            q = q.bind(status);
        }

        let entries = q
            .fetch_all(&self.pool)
            .await
            .map_err(|e| StorageError::DatabaseError(e.to_string()))?;

        Ok(entries)
    }

    async fn count_entries(&self, filter: &ExecutionLogFilter) -> StorageResult<i64> {
        let mut query = String::from("SELECT COUNT(*) as count FROM execution_log WHERE 1=1");

        if filter.workflow_id.is_some() {
            query.push_str(" AND workflow_id = $1");
        }
        if filter.status.is_some() {
            query.push_str(" AND status = $2");
        }

        let mut q = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(&*query));

        if let Some(wf_id) = filter.workflow_id {
            q = q.bind(wf_id);
        }
        if let Some(status) = filter.status {
            q = q.bind(status);
        }

        let count = q
            .fetch_one(&self.pool)
            .await
            .map_err(|e| StorageError::DatabaseError(e.to_string()))?;

        Ok(count)
    }

    async fn delete_workflow_entries(&self, workflow_id: Uuid) -> StorageResult<u64> {
        let result = sqlx::query(
            r#"
            DELETE FROM execution_log
            WHERE workflow_id = $1
            "#,
        )
        .bind(workflow_id)
        .execute(&self.pool)
        .await
        .map_err(|e| StorageError::DatabaseError(e.to_string()))?;

        Ok(result.rows_affected())
    }

    async fn get_workflow_stats(&self, workflow_id: Uuid) -> StorageResult<WorkflowExecutionStats> {
        #[derive(sqlx::FromRow)]
        struct StatsRow {
            total_steps: i64,
            completed_steps: i64,
            failed_steps: i64,
            running_steps: i64,
            pending_steps: i64,
            total_duration_ms: i64,
            avg_duration_ms: Option<f64>,
        }

        let stats = sqlx::query_as::<_, StatsRow>(
            r#"
            SELECT
                COUNT(*) as total_steps,
                COUNT(*) FILTER (WHERE status = 'completed'::execution_log_status) as completed_steps,
                COUNT(*) FILTER (WHERE status = 'failed'::execution_log_status) as failed_steps,
                COUNT(*) FILTER (WHERE status = 'running'::execution_log_status) as running_steps,
                COUNT(*) FILTER (WHERE status = 'pending'::execution_log_status) as pending_steps,
                COALESCE(SUM(duration_ms), 0) as total_duration_ms,
                AVG(duration_ms) as avg_duration_ms
            FROM execution_log
            WHERE workflow_id = $1
            "#,
        )
        .bind(workflow_id)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| StorageError::DatabaseError(e.to_string()))?;

        Ok(WorkflowExecutionStats {
            workflow_id,
            total_steps: stats.total_steps,
            completed_steps: stats.completed_steps,
            failed_steps: stats.failed_steps,
            running_steps: stats.running_steps,
            pending_steps: stats.pending_steps,
            total_duration_ms: stats.total_duration_ms,
            average_step_duration_ms: stats.avg_duration_ms.map(|v| v as i64),
        })
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_rows_values_are_counted_by_the_text_they_hold() {
        let big = "x".repeat(4 << 20);
        let entry = ExecutionLogEntry {
            step_name: "step".into(),
            result: Some(serde_json::json!({ "out": big, "n": [1, 2] })),
            ..Default::default()
        };
        let bytes = entry.value_bytes();
        assert!(bytes >= 4 << 20, "{bytes}");
        assert!(bytes < (4 << 20) + 1024, "{bytes}");
        assert!(ExecutionLogEntry::default().value_bytes() < 64);
    }

    #[test]
    fn the_writers_queue_takes_rows_up_to_its_bytes() {
        // The only test of this process's queue: others would race with it.
        assert!(take_queue_room(STEP_LOG_QUEUE_BYTES - 10));
        assert!(!take_queue_room(11));
        assert!(take_queue_room(10));
        give_back_queue_room(STEP_LOG_QUEUE_BYTES);
        assert!(take_queue_room(STEP_LOG_QUEUE_BYTES));
        give_back_queue_room(STEP_LOG_QUEUE_BYTES);
    }

    #[test]
    fn test_execution_log_status_display() {
        assert_eq!(ExecutionLogStatus::Pending.to_string(), "pending");
        assert_eq!(ExecutionLogStatus::Running.to_string(), "running");
        assert_eq!(ExecutionLogStatus::Completed.to_string(), "completed");
        assert_eq!(ExecutionLogStatus::Failed.to_string(), "failed");
    }

    #[test]
    fn test_execution_log_entry_default() {
        let entry = ExecutionLogEntry::default();
        assert_eq!(entry.execution_attempt, 1);
        assert_eq!(entry.status, ExecutionLogStatus::Pending);
        assert_eq!(entry.retry_count, 0);
        assert!(entry.result.is_none());
    }

    /// Rows written together keep each step's last entry and come in one
    /// order, by workflow and step, whatever order they were handed over in,
    /// so that two batches sharing rows lock them in the same order.
    #[test]
    fn rows_written_together_are_ordered_by_workflow_and_step() {
        let row = |workflow: u128, step: &str, attempt: i32| ExecutionLogEntry {
            workflow_id: Uuid::from_u128(workflow),
            step_name: step.to_string(),
            execution_attempt: attempt,
            ..ExecutionLogEntry::default()
        };
        let entries = vec![
            row(2, "b", 1),
            row(1, "z", 1),
            row(2, "a", 1),
            row(1, "z", 2),
            row(1, "c", 1),
        ];
        let written: Vec<(Uuid, &str, i32)> = last_per_step(&entries)
            .into_iter()
            .map(|e| (e.workflow_id, e.step_name.as_str(), e.execution_attempt))
            .collect();
        assert_eq!(
            written,
            vec![
                (Uuid::from_u128(1), "c", 1),
                (Uuid::from_u128(1), "z", 2),
                (Uuid::from_u128(2), "a", 1),
                (Uuid::from_u128(2), "b", 1),
            ]
        );
    }

    #[test]
    fn test_execution_log_filter_default() {
        let filter = ExecutionLogFilter::default();
        assert!(filter.workflow_id.is_none());
        assert!(filter.status.is_none());
        assert!(filter.limit.is_none());
        assert!(filter.offset.is_none());
    }
}
