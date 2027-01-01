//! # Workflow Execution Domain Repository Module
//!
//! This module provides repository implementations for workflow execution persistence.
//! It handles CRUD operations, hierarchy queries, progress tracking, filtering, and analytics
//! for workflow execution instances.
//!
//! ## Usage
//!
//! ```rust,ignore
//! use orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository;
//! use orcher_storage::schema::types::execution::WorkflowExecution;
//!
//! let repo = WorkflowExecutionRepository::new(pool);
//!
//! // Create execution
//! let execution = WorkflowExecution::new(workflow_id, input_data, ExecutionTrigger::Manual, None);
//! let created = repo.create(execution).await?;
//!
//! // Find by ID
//! let found = repo.find_by_id(execution_id).await?;
//!
//! // Update progress
//! repo.update_progress(execution_id, 5, 10).await?;
//!
//! // Complete successfully
//! repo.complete_success(execution_id, output_data).await?;
//!
//! // Query hierarchy
//! let children = repo.find_children(parent_id).await?;
//! ```

pub mod logs;
pub mod repository;

#[cfg(test)]
mod pending_requeue_race_tests;

pub use logs::{
    async_log_writer_installed, init_async_log_writer, LogWriterConfig, WorkflowExecutionLog,
    WorkflowExecutionLogsRepository,
};
pub use repository::{
    is_start_request_held, is_workflow_id_held, keep_answers_with, question_id_is_usable,
    release_claim_to_resume_on, start_dispatch_payload, sweep_kept_answers,
    take_carried_updates_with, ActivationFence, ActivationRefusal, CancelRequestTarget,
    CarriedUpdate, ClaimFailureReason, ClaimFor, ClaimStateCheck, DeadNode, DeferredResume,
    DueStart, EarlierRuns, HandOut, HandOver, KeptAnswer, ListCursor, ListExecutionsFilters,
    ListOrder, MovePolicies, MovePolicy, MovedRuns, PendingRequeueInfo, PendingRequeueWorkflow,
    Refusal, ReleaseCheck, ReleaseCheckRun, ReleaseCheckStarted, ReleasedClaim, Renewal,
    ReplayJudgement, ResetOutcome, Resume, RunRef, StartLookups, UnfinishedCompletion, VerifyLease,
    WorkflowExecutionRepository, ANSWER_KIND_QUERY, ANSWER_KIND_UPDATE, CANDIDATE_LIVENESS_SECS,
    CARRIED_UPDATES_KEPT_FOR, DEFAULT_IN_FLIGHT_BOUND_SECS, DEFAULT_JOURNAL_HOLD,
    MAX_CARRIED_UPDATES, MAX_CARRIED_UPDATE_BYTES, MAX_QUESTION_ID_BYTES, OPEN_RUN_STATUSES,
    START_REQUEST_INDEX, STILL_LIVE, VERIFY_LEASE_SECS, WORKFLOW_ID_HOLD_INDEX,
};
pub use repository::{
    AppendOutcome, StreamAppend, StreamChunk, StreamRead, StreamWriter, RUN_STREAM_CHANNEL,
};
