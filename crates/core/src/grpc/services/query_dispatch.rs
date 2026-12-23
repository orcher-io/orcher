//! Live query dispatch infrastructure for querying running workflows.
//!
//! The registry is shared between `WorkflowService` (which receives
//! `QueryWorkflow` requests from clients) and `ExecutionService` (which
//! attaches queries to poll responses and receives results from workers).
//! See [`pending_answers`](super::pending_answers).

use orcher_proto::orcher::v1::{QueryRequest, QueryResult};
use std::sync::Arc;

use super::pending_answers::PendingAnswers;

/// Queries waiting for a worker, by run and query id.
pub type PendingQueryRegistry = Arc<PendingAnswers<QueryRequest, QueryResult>>;

/// Create a new empty pending query registry.
pub fn new_pending_query_registry() -> PendingQueryRegistry {
    Arc::new(PendingAnswers::default())
}
