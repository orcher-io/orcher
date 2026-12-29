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

/// What became of an update waiting on this engine that activation
/// `carried`, handed out here, carried; see [`update_carried_elsewhere`].
pub enum UpdateCarried {
    /// The activation is out still.
    Out,
    /// Answered by its worker, the answer kept for this engine: journal it
    /// here and deliver it.
    Kept(UpdateResult),
    /// Answered, and journaled where it was answered: deliver it.
    Answered(UpdateResult),
    /// Its activation completed without an answer to it: it may have run, so
    /// it goes out with no other activation.
    Ran,
    /// Its activation is over without completing, or passed by a later one,
    /// and the update is nowhere answered: it can go out again.
    Again,
}

/// What became of the update `update_id` of the run `execution_id` (internal
/// id `workflow_id`) that activation `carried` carried, once the run's
/// completion may have gone to another engine: one that took itself for the
/// run's owner while engines disagreed on it, and kept the answers it found
/// nothing waiting for (V133).
pub async fn update_carried_elsewhere(
    runs: &orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository,
    journal: &orcher_storage::repositories::domains::journal::JournalRepository,
    execution_id: &str,
    workflow_id: &str,
    update_id: &str,
    carried: i64,
) -> orcher_common::error::OrcherResult<UpdateCarried> {
    use orcher_storage::repositories::domains::workflow_execution::{
        KeptAnswer, ANSWER_KIND_UPDATE,
    };
    let kept = || async {
        Ok::<_, orcher_common::error::OrcherError>(
            match runs
                .take_saved_answer(execution_id, ANSWER_KIND_UPDATE, update_id)
                .await?
            {
                Some(KeptAnswer::Answer(encoded)) => {
                    use prost::Message;
                    match UpdateResult::decode(encoded.as_slice()) {
                        Ok(result) => Some(UpdateCarried::Kept(result)),
                        Err(e) => {
                            warn!(update_id = %update_id, error = %e, "A kept answer could not be read");
                            Some(UpdateCarried::Answered(ran_unanswered(update_id)))
                        }
                    }
                }
                Some(KeptAnswer::Ran) => Some(UpdateCarried::Answered(ran_unanswered(update_id))),
                None => None,
            },
        )
    };
    if let Some(found) = kept().await? {
        return Ok(found);
    }
    let Some(settled) = runs.activation_settled(execution_id, carried).await? else {
        return Ok(UpdateCarried::Out);
    };
    if !settled.over {
        return Ok(UpdateCarried::Out);
    }
    // Kept in the transaction that recorded the activation completed: what
    // is not kept now, its completion did not bring.
    if let Some(found) = kept().await? {
        return Ok(found);
    }
    if let Some(payload) = journal
        .update_completed(workflow_id, execution_id, update_id)
        .await?
    {
        return Ok(UpdateCarried::Answered(result_from_journal(
            update_id, &payload,
        )));
    }
    Ok(if settled.completed {
        UpdateCarried::Ran
    } else {
        UpdateCarried::Again
    })
}

/// The answer to give the callers of an update that ran, but whose answer
/// could not be kept for the engine where they wait.
fn ran_unanswered(update_id: &str) -> UpdateResult {
    UpdateResult {
        update_id: update_id.to_string(),
        result_type: orcher_proto::orcher::v1::UpdateResultType::Failed as i32,
        result: Some(
            orcher_proto::orcher::v1::update_result::Result::ErrorMessage(
                "the update ran, but its answer was too large to pass to the engine its caller \
             waits on"
                    .to_string(),
            ),
        ),
    }
}

/// Where an update carried by an earlier activation stands, once
/// [`settle_update_carried`] has acted on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Settle {
    /// Its activation is out still, or it could not be told: it waits.
    Waiting,
    /// Answered, or held as having run: it goes out no more.
    Settled,
    /// It can go out again.
    Again,
}

/// Find out with [`update_carried_elsewhere`] what became of the update
/// `update_id` that activation `carried` carried, and act on it: deliver
/// its answer, journaling one kept for this engine, or hold it as having
/// run.
pub async fn settle_update_carried(
    registry: &PendingUpdateRegistry,
    runs: &orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository,
    journal: &Arc<orcher_storage::repositories::domains::journal::JournalRepository>,
    execution_id: &str,
    workflow_id: &str,
    update_id: &str,
    carried: i64,
) -> Settle {
    match update_carried_elsewhere(runs, journal, execution_id, workflow_id, update_id, carried)
        .await
    {
        Ok(UpdateCarried::Out) => Settle::Waiting,
        Ok(UpdateCarried::Kept(result)) => {
            if let Some(answering) = registry.answer(execution_id, update_id) {
                journal_and_deliver(
                    &JournalService::new(journal.clone()),
                    registry,
                    execution_id,
                    answering,
                    &result,
                )
                .await;
            }
            Settle::Settled
        }
        Ok(UpdateCarried::Answered(result)) => {
            if let Some(answering) = registry.answer(execution_id, update_id) {
                answering.deliver(result);
            }
            Settle::Settled
        }
        Ok(UpdateCarried::Ran) => {
            registry.ran(execution_id, update_id);
            Settle::Settled
        }
        Ok(UpdateCarried::Again) => Settle::Again,
        Err(e) => {
            warn!(update_id = %update_id, error = %e, "Could not tell what became of an update sent out");
            Settle::Waiting
        }
    }
}
