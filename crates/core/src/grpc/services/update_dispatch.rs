//! Live update dispatch infrastructure for synchronous workflow mutations.
//!
//! The registry is shared between `WorkflowService` (which receives
//! `UpdateWorkflow` requests from clients) and `ExecutionService` (which
//! attaches updates to poll responses, journals the results, and notifies the
//! waiting client). See [`pending_answers`](super::pending_answers).

use orcher_proto::orcher::v1::{UpdateRequest, UpdateResult};
use std::sync::Arc;

use super::pending_answers::{Answering, PendingAnswers};
use crate::workflows::JournalService;
use tracing::{debug, warn};

/// Updates waiting for a worker, by run and update id.
pub type PendingUpdateRegistry = Arc<PendingAnswers<UpdateRequest, UpdateResult>>;

/// Create a new empty pending update registry.
pub fn new_pending_update_registry() -> PendingUpdateRegistry {
    Arc::new(PendingAnswers::default())
}

/// Journal the worker's answer `ur` to an update of the run `execution_id`
/// (`UpdateAccepted` then `UpdateCompleted`), and hand it to the callers
/// waiting on it. `pending` is the right to answer it, taken from `registry`.
pub async fn journal_and_deliver(
    journal_service: &JournalService,
    registry: &PendingUpdateRegistry,
    execution_id: &str,
    pending: Answering<UpdateRequest, UpdateResult>,
    ur: &UpdateResult,
) {
    // Journal UpdateAccepted entry
    let accepted_attrs = serde_json::json!({
        "update_id": ur.update_id,
        "update_type": pending.request.update_type,
        "args": base64::Engine::encode(&base64::engine::general_purpose::STANDARD,&pending.request.args),
        "identity": "client",
    });
    if let Err(e) = journal_service
        .append_entry(
            &pending.workflow_id,
            execution_id,
            "UpdateAccepted",
            accepted_attrs,
        )
        .await
    {
        warn!(
            error = %e,
            update_id = %ur.update_id,
            "Failed to journal UpdateAccepted"
        );
    }

    // Journal UpdateCompleted entry
    let completed_attrs = match &ur.result {
        Some(orcher_proto::orcher::v1::update_result::Result::Answer(answer)) => {
            serde_json::json!({
                "update_id": ur.update_id,
                "update_type": pending.request.update_type,
                "result": base64::Engine::encode(&base64::engine::general_purpose::STANDARD,answer),
            })
        }
        Some(orcher_proto::orcher::v1::update_result::Result::ErrorMessage(msg)) => {
            serde_json::json!({
                "update_id": ur.update_id,
                "update_type": pending.request.update_type,
                "failure": { "message": msg },
            })
        }
        None => {
            serde_json::json!({
                "update_id": ur.update_id,
                "update_type": pending.request.update_type,
            })
        }
    };
    match journal_service
        .append_entry(
            &pending.workflow_id,
            execution_id,
            "UpdateCompleted",
            completed_attrs,
        )
        .await
    {
        // Kept now it is in the history, before anyone learns
        // the answer and asks again.
        Ok(entry) => registry.record_answered(execution_id, entry),
        Err(e) => warn!(
            error = %e,
            update_id = %ur.update_id,
            "Failed to journal UpdateCompleted"
        ),
    }
    // Hand the result to the waiting clients
    pending.deliver(ur.clone());

    debug!(
        update_id = %ur.update_id,
        "Update result journaled and delivered to waiting client"
    );
}

/// The answer to the update `update_id` as its `UpdateCompleted` journal
/// entry's `payload` records it, as [`journal_and_deliver`] wrote it.
pub fn result_from_journal(update_id: &str, payload: &serde_json::Value) -> UpdateResult {
    use orcher_proto::orcher::v1::{update_result, UpdateResultType};
    let answer = payload
        .get("result")
        .and_then(serde_json::Value::as_str)
        .and_then(|encoded| {
            base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded).ok()
        });
    let failure = payload
        .get("failure")
        .and_then(|failure| failure.get("message"))
        .and_then(serde_json::Value::as_str);
    let (result_type, result) = match (answer, failure) {
        (Some(answer), _) => (
            UpdateResultType::Completed,
            Some(update_result::Result::Answer(answer)),
        ),
        (None, Some(message)) => (
            UpdateResultType::Failed,
            Some(update_result::Result::ErrorMessage(message.to_string())),
        ),
        (None, None) => (UpdateResultType::Completed, None),
    };
    UpdateResult {
        update_id: update_id.to_string(),
        result_type: result_type as i32,
        result,
    }
}
