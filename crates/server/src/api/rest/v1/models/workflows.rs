//! Workflows Models
//!
//! This module defines request and response types for workflow execution operations.

use orcher_common::types::time::Timestamptz;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Request to execute a workflow
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecuteWorkflowRequest {
    /// Workflow name (package name)
    pub workflow_name: String,

    /// Workflow version
    #[serde(default = "default_version")]
    pub workflow_version: String,

    /// Namespace for the workflow
    #[serde(default = "default_namespace")]
    pub namespace: String,

    /// The task queue whose workers run the workflow
    #[serde(default = "default_task_queue")]
    pub task_queue: String,

    /// The workflow's id; the engine chooses one when omitted (derived from
    /// `idempotencyKey`, when one is given, so a repeat names the same
    /// workflow)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_id: Option<String>,

    /// Input parameters for the workflow (JSON)
    #[serde(default)]
    pub parameters: serde_json::Value,

    /// Optional execution timeout in seconds
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,

    /// Dispatch priority of the run, 0 (the default, the lowest) to 100;
    /// higher first. Its tasks and child workflows take it unless they set
    /// their own
    #[serde(skip_serializing_if = "Option::is_none")]
    pub priority: Option<i32>,

    /// The key the run's work is shared out by among keys competing for the
    /// same workers; the run's organization when unset. At most 255 bytes.
    /// Its tasks and child workflows take it unless they set their own
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fairness_key: Option<String>,

    /// The key's weight, above 0 and at most 1000; 1 when unset
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fairness_weight: Option<f32>,

    /// Optional idempotency key: a repeat of a start with the same key
    /// answers the run the first one started
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,

    /// What the start does when `workflowId` is already in use; unset, the
    /// engine's default, which starts an id only once
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_id_reuse_policy: Option<WorkflowIdReuse>,

    /// Labels for the execution
    #[serde(default)]
    pub tags: HashMap<String, String>,
}

/// What a start does when its workflow id is already in use. An id whose run
/// is still open is refused under every policy but `TERMINATE_IF_RUNNING`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkflowIdReuse {
    /// Start once the previous run has closed, however it closed
    AllowDuplicate,
    /// Start once the previous run has closed without completing
    AllowDuplicateFailedOnly,
    /// Never start an id a run has carried before (the default)
    RejectDuplicate,
    /// Terminate the open run, if there is one, and start
    TerminateIfRunning,
}

impl WorkflowIdReuse {
    /// The policy as the engine's start request names it.
    pub fn to_proto(self) -> orcher_proto::orcher::v1::WorkflowIdReusePolicy {
        use orcher_proto::orcher::v1::WorkflowIdReusePolicy as P;
        match self {
            Self::AllowDuplicate => P::AllowDuplicate,
            Self::AllowDuplicateFailedOnly => P::AllowDuplicateFailedOnly,
            Self::RejectDuplicate => P::RejectDuplicate,
            Self::TerminateIfRunning => P::TerminateIfRunning,
        }
    }
}

/// Response after submitting a workflow for execution
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecuteWorkflowResponse {
    /// Unique execution ID
    pub execution_id: String,

    /// The workflow's id
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_id: Option<String>,

    /// Workflow name
    pub workflow_name: String,

    /// Workflow version
    pub workflow_version: String,

    /// Current execution status
    pub status: ExecutionStatus,

    /// When the execution was submitted
    pub submitted_at: Timestamptz,

    /// Optional idempotency key if provided
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
}

/// Response containing execution status
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionStatusResponse {
    /// Execution ID
    pub execution_id: String,

    /// The workflow id the client chose when it started the run
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workflow_id: Option<String>,

    /// Workflow name
    pub workflow_name: String,

    /// Workflow version
    pub workflow_version: String,

    /// Namespace the execution runs in
    pub namespace: String,

    /// Task queue its tasks are dispatched on
    pub task_queue: String,

    /// The release the run is bound to: only workers of that release take
    /// its next steps. `null` while unbound, when any release may take it
    /// (written out, so a client can tell it from an engine that predates it).
    /// Set on first claim; `POST /executions/:id/rebind` changes it.
    #[serde(default)]
    pub bound_version_id: Option<String>,

    /// Current execution status
    pub status: ExecutionStatus,

    /// When the execution was submitted
    pub submitted_at: Timestamptz,

    /// When the execution started (if started)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<Timestamptz>,

    /// When the execution completed (if completed)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<Timestamptz>,

    /// Execution progress information
    #[serde(skip_serializing_if = "Option::is_none")]
    pub progress: Option<ExecutionProgress>,

    /// Error message if execution failed
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,

    /// Set while workers refuse the run's activations because their code
    /// does not replay its history: the run is blocked, not idle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refusal: Option<ActivationRefusal>,

    /// Execution tags
    #[serde(default)]
    pub tags: HashMap<String, String>,
}

/// Workers are refusing a run's activations: their code does not replay its
/// history, so each hands the activation back instead of failing the run,
/// which is offered again with backoff until code that replays it takes it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivationRefusal {
    /// Where the code first disagrees with the history, as the worker that
    /// refused last found it.
    pub divergence: Divergence,
    /// Refusals since the run last moved.
    pub attempts: u32,
    /// The first of them.
    pub first_refused_at: Timestamptz,
    /// The latest.
    pub last_refused_at: Timestamptz,
    /// The worker that refused last.
    pub worker_identity: String,
    /// The release that worker declared, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_id: Option<String>,
}

/// Where workflow code first disagrees with a run's history.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Divergence {
    /// What differs: "task type", "order of steps", ...; "non-determinism"
    /// when the SDK reported it itself.
    pub kind: String,
    /// The step it is at, when it is at one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_id: Option<String>,
    /// The journal entry it was found at, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry_id: Option<i64>,
    /// For a person to read.
    pub description: String,
    /// What the history recorded, where it applies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected: Option<String>,
    /// What the code issued, where it applies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actual: Option<String>,
}

/// Response containing execution result
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionResultResponse {
    /// Execution ID
    pub execution_id: String,

    /// Workflow name
    pub workflow_name: String,

    /// Workflow version
    pub workflow_version: String,

    /// Final execution status
    pub status: ExecutionStatus,

    /// Execution result (if completed successfully)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<serde_json::Value>,

    /// Error message if execution failed
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,

    /// When the execution was submitted
    pub submitted_at: Timestamptz,

    /// When the execution started
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<Timestamptz>,

    /// When the execution completed
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<Timestamptz>,

    /// Total execution duration in milliseconds (if completed)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,

    /// Execution statistics
    #[serde(skip_serializing_if = "Option::is_none")]
    pub statistics: Option<ExecutionStatistics>,
}

/// Request to reset an execution to a journal entry
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResetExecutionRequest {
    /// The journal entry to reset to: entries up to and including it are
    /// kept, and the workflow runs again from there
    pub target_event_id: i64,

    /// Why, recorded in the journal
    #[serde(default)]
    pub reason: Option<String>,
}

/// Response after resetting an execution
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResetExecutionResponse {
    /// The execution that was reset
    pub execution_id: String,

    /// The new execution that runs from the journal entry
    pub new_execution_id: String,
}

/// Response after cancelling an execution
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CancelExecutionResponse {
    /// Execution ID
    pub execution_id: String,

    /// New status after cancellation request
    pub status: ExecutionStatus,

    /// Cancellation message
    pub message: String,

    /// When the cancellation was requested
    pub cancelled_at: Timestamptz,
}

/// How many executions match the filters, per status
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionCountsResponse {
    /// All matching executions
    pub total: u64,

    /// Matching executions per status, keyed as an execution's `status` is in
    /// the list (`RUNNING`, `COMPLETED`, ...); a status with none is left out
    pub by_status: std::collections::BTreeMap<String, u64>,

    /// The same counts per workflow type, when asked for with
    /// `groupBy=workflow`; a type with no matching execution is left out
    #[serde(skip_serializing_if = "Option::is_none")]
    pub by_workflow: Option<std::collections::BTreeMap<String, WorkflowTypeCounts>>,
}

/// How many executions of one workflow type match the filters, per status
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowTypeCounts {
    /// All matching executions of this type
    pub total: u64,

    /// Matching executions of this type per status, keyed as in `byStatus`
    pub by_status: std::collections::BTreeMap<String, u64>,
}

/// Response containing list of executions
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListExecutionsResponse {
    /// List of execution summaries
    pub executions: Vec<ExecutionSummary>,

    /// Total number of executions matching the filters
    pub total: u64,

    /// Number of results in this page
    pub count: u32,

    /// Offset used for this page
    pub offset: u32,
}

/// Summary of a workflow execution
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionSummary {
    /// Execution ID
    pub execution_id: String,

    /// The workflow id the client chose when it started the run
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workflow_id: Option<String>,

    /// Workflow name
    pub workflow_name: String,

    /// Workflow version
    pub workflow_version: String,

    /// Current execution status
    pub status: ExecutionStatus,

    /// When the execution was submitted
    pub submitted_at: Timestamptz,

    /// When the execution completed (if applicable)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<Timestamptz>,

    /// Duration in milliseconds (if completed)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,

    /// Namespace
    #[serde(skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,

    /// Task queue
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_queue: Option<String>,

    /// Set while workers refuse the run's activations; see
    /// [`ExecutionStatusResponse::refusal`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refusal: Option<ActivationRefusal>,

    /// Execution tags
    #[serde(default)]
    pub tags: HashMap<String, String>,
}

/// Execution status enum
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ExecutionStatus {
    /// Execution has been submitted but not yet started
    Pending,
    /// Execution is currently running
    Running,
    /// Execution completed successfully
    Completed,
    /// Execution failed with an error
    Failed,
    /// Execution was cancelled: asked to stop, it ran its cleanup and ended
    #[serde(alias = "CANCELED")]
    Cancelled,
    /// Execution was terminated: stopped at once, with no cleanup
    Terminated,
    /// Execution timed out
    TimedOut,
    /// Execution ended by restarting fresh: its workflow goes on in a new run
    RestartedFresh,
    /// Execution was reset: its workflow goes on in a new run from an earlier point
    Reset,
}

/// Execution progress information
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionProgress {
    /// Current step being executed
    pub current_step: String,
    /// Total number of steps in the workflow
    pub total_steps: u32,
    /// Number of completed steps
    pub completed_steps: u32,
    /// Progress percentage (0-100)
    pub progress_percent: f32,
    /// Optional progress message
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// Execution statistics
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionStatistics {
    /// Total number of steps executed
    pub total_steps: u32,
    /// Number of successful steps
    pub successful_steps: u32,
    /// Number of failed steps
    pub failed_steps: u32,
    /// Number of retried steps
    pub retried_steps: u32,
    /// Total execution time in milliseconds
    pub total_duration_ms: u64,
    /// Average step duration in milliseconds
    #[serde(skip_serializing_if = "Option::is_none")]
    pub average_step_duration_ms: Option<u64>,
}

/// Log entry for streaming logs
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LogEntry {
    /// Timestamp of the log entry
    pub timestamp: Timestamptz,
    /// Log level (debug, info, warn, error)
    pub level: LogLevel,
    /// Log message
    pub message: String,
    /// Optional step name
    #[serde(skip_serializing_if = "Option::is_none")]
    pub step: Option<String>,
}

/// Log level enum
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum LogLevel {
    Debug,
    Info,
    Warn,
    Error,
}

// Default functions for serde
fn default_version() -> String {
    "latest".to_string()
}

fn default_namespace() -> String {
    "default".to_string()
}

fn default_task_queue() -> String {
    "default".to_string()
}

impl ExecutionStatus {
    /// Check if execution is in a terminal state
    #[must_use]
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            ExecutionStatus::Completed
                | ExecutionStatus::Failed
                | ExecutionStatus::Cancelled
                | ExecutionStatus::Terminated
                | ExecutionStatus::TimedOut
                | ExecutionStatus::RestartedFresh
                | ExecutionStatus::Reset
        )
    }

    /// Check if execution is active
    #[must_use]
    pub fn is_active(&self) -> bool {
        matches!(self, ExecutionStatus::Pending | ExecutionStatus::Running)
    }
}

/// What a run is waiting on: its timers that have not fired and its tasks
/// that have not finished. Both lists are empty for a run that has finished.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionPendingResponse {
    /// Execution ID
    pub execution_id: String,

    /// Current execution status
    pub status: ExecutionStatus,

    /// Timers still to fire, soonest first
    pub timers: Vec<PendingTimer>,

    /// Tasks waiting for a worker or running on one, oldest first
    pub tasks: Vec<PendingTask>,
}

/// A timer of a run that has not fired yet
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingTimer {
    /// What the timer is for: `fire_timer` (a timer the workflow started),
    /// `timeout_step`, `timeout_task`, `retry_step` or `schedule_to_start_timeout`
    pub kind: String,

    /// The name the workflow gave the timer, if it has one
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,

    /// When it fires
    pub fires_at: Timestamptz,
}

/// A task of a run that has not finished
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingTask {
    /// The task's id within its workflow
    pub task_id: String,

    /// Task type
    pub task_type: String,

    /// The queue it waits on, or was taken from
    pub task_queue: String,

    /// `scheduled` (waiting for a worker) or `started` (a worker has it)
    pub status: String,

    /// Attempt number, 1 for the first
    pub attempt: i32,

    /// When this attempt was scheduled
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scheduled_at: Option<Timestamptz>,

    /// When a worker took it
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<Timestamptz>,

    /// The worker that took it
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service_identity: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_start_may_name_its_id_reuse_policy() {
        let request: ExecuteWorkflowRequest = serde_json::from_value(serde_json::json!({
            "workflowName": "order",
            "workflowId": "order-42",
            "workflowIdReusePolicy": "ALLOW_DUPLICATE_FAILED_ONLY"
        }))
        .unwrap();
        assert_eq!(
            request
                .workflow_id_reuse_policy
                .map(WorkflowIdReuse::to_proto),
            Some(orcher_proto::orcher::v1::WorkflowIdReusePolicy::AllowDuplicateFailedOnly)
        );
        let unset: ExecuteWorkflowRequest =
            serde_json::from_value(serde_json::json!({"workflowName": "order"})).unwrap();
        assert_eq!(unset.workflow_id_reuse_policy, None);
        assert!(
            serde_json::from_value::<ExecuteWorkflowRequest>(serde_json::json!({
                "workflowName": "order",
                "workflowIdReusePolicy": "SOMETIMES"
            }))
            .is_err()
        );
    }

    #[test]
    fn an_execution_names_the_clients_workflow_id_only_when_there_is_one() {
        let summary = serde_json::json!({
            "executionId": "31f014b8-2755-43d5-a53a-729b495a9acc",
            "workflowId": "order-42",
            "workflowName": "order",
            "workflowVersion": "1.0",
            "status": "COMPLETED",
            "submittedAt": "2026-01-01T00:00:00Z",
            "tags": {}
        });
        let parsed: ExecutionSummary = serde_json::from_value(summary).unwrap();
        assert_eq!(parsed.workflow_id.as_deref(), Some("order-42"));
        let written = serde_json::to_value(&parsed).unwrap();
        assert_eq!(written["workflowId"], "order-42");

        // A run started without one says nothing, rather than `null`
        let mut without = parsed;
        without.workflow_id = None;
        let written = serde_json::to_value(&without).unwrap();
        assert!(written.get("workflowId").is_none());
    }

    #[test]
    fn a_run_names_its_release_or_null_while_unbound() {
        let status = serde_json::json!({
            "executionId": "31f014b8-2755-43d5-a53a-729b495a9acc",
            "workflowName": "order",
            "workflowVersion": "1.0",
            "namespace": "default",
            "taskQueue": "orders",
            "boundVersionId": "build-41",
            "status": "RUNNING",
            "submittedAt": "2026-01-01T00:00:00Z",
            "tags": {}
        });
        let parsed: ExecutionStatusResponse = serde_json::from_value(status).unwrap();
        assert_eq!(parsed.bound_version_id.as_deref(), Some("build-41"));
        assert_eq!(
            serde_json::to_value(&parsed).unwrap()["boundVersionId"],
            "build-41"
        );

        // Unbound: any release may take it, and the field says so with `null`
        let mut unbound = parsed;
        unbound.bound_version_id = None;
        let written = serde_json::to_value(&unbound).unwrap();
        assert_eq!(
            written.get("boundVersionId"),
            Some(&serde_json::Value::Null)
        );
    }

    #[test]
    fn test_execution_status_is_terminal() {
        assert!(ExecutionStatus::Completed.is_terminal());
        assert!(ExecutionStatus::Failed.is_terminal());
        assert!(!ExecutionStatus::Pending.is_terminal());
    }

    #[test]
    fn test_execution_status_is_active() {
        assert!(ExecutionStatus::Pending.is_active());
        assert!(ExecutionStatus::Running.is_active());
        assert!(!ExecutionStatus::Completed.is_active());
    }
}
