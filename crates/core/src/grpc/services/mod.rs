//! gRPC service implementations.

/// Execution service for service polling and execution
/// Note: Using ORCHER terminology - "Service" not "Worker"
pub mod execution;
mod task_completions;
mod wake_rounds;

/// Workflow service for client workflow management API
/// Note: Using ORCHER terminology - "Service" not "Worker", "Event" not "Signal"
pub mod workflow;

/// Actor service for stateful actor operations
/// Note: Using ORCHER terminology - "Service" not "Worker"
pub mod actor;

/// Namespace service for CRUD management of namespaces
pub mod namespace;

/// Release service: current releases and release checks
pub mod release;

/// A run's standing activation refusal, as clients read it
pub(crate) mod refusal;

/// Query service for searching and querying workflow executions
/// Note: Using ORCHER terminology - "Execution Journal" not "History"
pub mod query;
mod run_listing;

/// Worker registration service for lifecycle tracking
/// Handles RegisterWorker, WorkerHeartbeat, and DeregisterWorker RPCs.
pub mod worker;

/// Worker sessions: the stream transport, work pushed against worker credits.
pub mod worker_session;

/// Live query dispatch infrastructure for querying running workflows.
pub mod pending_answers;
pub mod query_dispatch;

/// Live update dispatch infrastructure for synchronous workflow mutations.
pub mod update_dispatch;
/// How many queries and updates each organization may have waiting at once.
pub mod waiting_questions;

// Re-export main service types for convenience
pub use actor::ActorServiceImpl;
pub use execution::ExecutionService;
pub use namespace::NamespaceServiceImpl;
pub use query::QueryService;
pub use release::ReleaseServiceImpl;
pub use worker::WorkerServiceImpl;
pub use workflow::WorkflowService;
