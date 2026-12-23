//! Live update dispatch infrastructure for synchronous workflow mutations.
//!
//! The registry is shared between `WorkflowService` (which receives
//! `UpdateWorkflow` requests from clients) and `ExecutionService` (which
//! attaches updates to poll responses, journals the results, and notifies the
//! waiting client). See [`pending_answers`](super::pending_answers).

use orcher_proto::orcher::v1::{UpdateRequest, UpdateResult};
use std::sync::Arc;

use super::pending_answers::PendingAnswers;

/// Updates waiting for a worker, by run and update id.
pub type PendingUpdateRegistry = Arc<PendingAnswers<UpdateRequest, UpdateResult>>;

/// Create a new empty pending update registry.
pub fn new_pending_update_registry() -> PendingUpdateRegistry {
    Arc::new(PendingAnswers::default())
}
