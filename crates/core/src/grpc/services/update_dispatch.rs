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

/// The payload of the `UpdateAccepted` journal entry of the update
/// `update_id` of type `update_type`, asked with `args`.
pub fn accepted_payload(update_id: &str, update_type: &str, args: &[u8]) -> serde_json::Value {
    serde_json::json!({
        "update_id": update_id,
        "update_type": update_type,
        "args": base64::Engine::encode(&base64::engine::general_purpose::STANDARD, args),
        "identity": "client",
    })
}

/// The payload of the `UpdateCompleted` journal entry of the worker's answer
/// `ur` to an update of type `update_type`; read back by
/// [`result_from_journal`].
pub fn completed_payload(ur: &UpdateResult, update_type: &str) -> serde_json::Value {
    match &ur.result {
        Some(orcher_proto::orcher::v1::update_result::Result::Answer(answer)) => {
            serde_json::json!({
                "update_id": ur.update_id,
                "update_type": update_type,
                "result": base64::Engine::encode(&base64::engine::general_purpose::STANDARD, answer),
            })
        }
        Some(orcher_proto::orcher::v1::update_result::Result::ErrorMessage(msg)) => {
            let mut failure = serde_json::json!({ "message": msg });
            if !ur.error_type.is_empty() {
                failure["failure_type"] = ur.error_type.clone().into();
            }
            let mut payload = serde_json::json!({
                "update_id": ur.update_id,
                "update_type": update_type,
                "failure": failure,
            });
            // Refused before changing anything, rather than failed applying.
            if ur.result_type == orcher_proto::orcher::v1::UpdateResultType::Rejected as i32 {
                payload["rejected"] = true.into();
            }
            payload
        }
        None => serde_json::json!({
            "update_id": ur.update_id,
            "update_type": update_type,
        }),
    }
}

/// Journal the worker's answer `ur` to an update of the run `execution_id`
/// (`UpdateAccepted` then `UpdateCompleted`), and hand it to the callers
/// waiting on it. `pending` is the right to answer it, taken from `registry`.
/// For an answer kept by an engine from before updates carried were
/// recorded; see [`journal_update_answers`] for the rest.
pub async fn journal_and_deliver(
    journal_service: &JournalService,
    registry: &PendingUpdateRegistry,
    execution_id: &str,
    pending: Answering<UpdateRequest, UpdateResult>,
    ur: &UpdateResult,
) {
    let update_type = &pending.request.update_type;
    if let Err(e) = journal_service
        .append_entry(
            &pending.workflow_id,
            execution_id,
            "UpdateAccepted",
            accepted_payload(&ur.update_id, update_type, &pending.request.args),
        )
        .await
    {
        warn!(
            error = %e,
            update_id = %ur.update_id,
            "Failed to journal UpdateAccepted"
        );
    }
    match journal_service
        .append_entry(
            &pending.workflow_id,
            execution_id,
            "UpdateCompleted",
            completed_payload(ur, update_type),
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

/// A worker's answers to updates, as [`journal_update_answers`] journaled
/// them.
#[derive(Debug, Default)]
pub struct JournaledUpdates {
    /// Each answer journaled, with its `UpdateCompleted` entry's event id:
    /// to deliver with [`deliver_journaled`] once the journal entries are
    /// committed.
    pub journaled: Vec<(UpdateResult, i64)>,
    /// Answers to updates no record names and none waits for here: handed
    /// out by an engine from before updates carried were recorded, or not an
    /// answer to anything asked. Not known to be strays, they are kept for
    /// the engine where they may wait.
    pub unknown: Vec<UpdateResult>,
}

/// Journal the worker's `answers` to updates of the run `execution_id`
/// (internal id `workflow_id`) through `conn`, in the caller's transaction:
/// `UpdateAccepted` and `UpdateCompleted` for each, as the activation that
/// carried it recorded it, whether a caller still waits for it or not, and
/// on whichever engine: a worker that ran an update has it in the run's
/// history, for replay. An update recorded by none but waiting here
/// (`waiting_here`) is journaled as asked here. The first answer to an
/// update counts; one whose id no question can have is left out.
pub async fn journal_update_answers(
    conn: &mut sqlx::PgConnection,
    workflow_id: &str,
    execution_id: &str,
    answers: &[UpdateResult],
    waiting_here: impl Fn(&str) -> Option<UpdateRequest>,
) -> orcher_common::error::OrcherResult<JournaledUpdates> {
    use orcher_storage::repositories::domains::journal::JournalRepository;
    use orcher_storage::repositories::domains::workflow_execution::{
        question_id_is_usable, take_carried_updates_with,
    };
    use orcher_storage::schema::types::journal::JournalEntry;
    let mut seen = std::collections::HashSet::new();
    let answers: Vec<&UpdateResult> = answers
        .iter()
        .filter(|ur| question_id_is_usable(&ur.update_id) && seen.insert(ur.update_id.as_str()))
        .collect();
    if answers.is_empty() {
        return Ok(JournaledUpdates::default());
    }
    let ids: Vec<&str> = answers.iter().map(|ur| ur.update_id.as_str()).collect();
    let mut carried: std::collections::HashMap<String, (String, Vec<u8>)> =
        take_carried_updates_with(conn, execution_id, &ids)
            .await?
            .into_iter()
            .map(|c| (c.update_id, (c.update_type, c.args)))
            .collect();
    let mut done = JournaledUpdates::default();
    let mut entries = Vec::new();
    let mut journaled = Vec::new();
    for ur in answers {
        let asked = carried.remove(&ur.update_id).or_else(|| {
            waiting_here(&ur.update_id).map(|request| (request.update_type, request.args))
        });
        let Some((update_type, args)) = asked else {
            done.unknown.push(ur.clone());
            continue;
        };
        let entry = |event_type: &str, payload| {
            JournalEntry::new(
                workflow_id.to_string(),
                execution_id.to_string(),
                0,
                event_type.to_string(),
                payload,
            )
        };
        entries.push(entry(
            "UpdateAccepted",
            accepted_payload(&ur.update_id, &update_type, &args),
        ));
        entries.push(entry(
            "UpdateCompleted",
            completed_payload(ur, &update_type),
        ));
        journaled.push(ur.clone());
    }
    let event_ids = JournalRepository::append_all_next_on(conn, &entries).await?;
    done.journaled = journaled
        .into_iter()
        .zip(event_ids.chunks(2).map(|pair| pair[pair.len() - 1]))
        .collect();
    Ok(done)
}

/// Hand each answer [`journal_update_answers`] journaled, now committed, to
/// the callers waiting on it here, if any.
pub fn deliver_journaled(
    registry: &PendingUpdateRegistry,
    execution_id: &str,
    journaled: Vec<(UpdateResult, i64)>,
) {
    for (ur, entry) in journaled {
        // Kept now it is in the history, before anyone learns the answer and
        // asks again.
        registry.record_answered(execution_id, entry);
        if let Some(answering) = registry.answer(execution_id, &ur.update_id) {
            answering.deliver(ur);
        }
    }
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
    let failure = payload.get("failure");
    let message = failure
        .and_then(|failure| failure.get("message"))
        .and_then(serde_json::Value::as_str);
    let error_type = failure
        .and_then(|failure| failure.get("failure_type"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_string();
    let rejected = payload
        .get("rejected")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let (result_type, result) = match (answer, message) {
        (Some(answer), _) => (
            UpdateResultType::Completed,
            Some(update_result::Result::Answer(answer)),
        ),
        (None, Some(message)) => (
            if rejected {
                UpdateResultType::Rejected
            } else {
                UpdateResultType::Failed
            },
            Some(update_result::Result::ErrorMessage(message.to_string())),
        ),
        (None, None) => (UpdateResultType::Completed, None),
    };
    UpdateResult {
        update_id: update_id.to_string(),
        result_type: result_type as i32,
        result,
        error_type,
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
    /// Answered, and journaled where it was answered, at this event id:
    /// deliver it.
    Journaled(UpdateResult, i64),
    /// Its activation is over, and the update is nowhere answered: it can go
    /// out again. A completion journals the updates it answers in the
    /// transaction that records it completed, so one that left none in the
    /// journal, and none kept, did not answer it; its handler may still be
    /// waiting, and the worker matches the update by its id.
    Again,
    /// Its activation is over and was handed back unrun, which forgets the
    /// updates it carried: no worker has the update, and it can go out
    /// again, from any engine.
    HandedBack,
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
    // The update's record goes in the transaction that journals its answer,
    // and an activation is over only once its completion, with what it
    // journaled, is committed. Read after that, a record still there is of
    // an update not answered.
    if runs.update_carried(execution_id, update_id).await? {
        return Ok(if settled.over {
            UpdateCarried::Again
        } else {
            UpdateCarried::Out
        });
    }
    // Answered, wherever it was, or handed back, or never recorded by the
    // engine that handed it out.
    if let Some((entry, payload)) = journal
        .update_completed(workflow_id, execution_id, update_id)
        .await?
    {
        return Ok(UpdateCarried::Journaled(
            result_from_journal(update_id, &payload),
            entry,
        ));
    }
    if !settled.over {
        return Ok(UpdateCarried::Out);
    }
    // Kept in the transaction that recorded the activation completed: what
    // is not kept now, its completion did not bring.
    if let Some(found) = kept().await? {
        return Ok(found);
    }
    if let Some((entry, payload)) = journal
        .update_completed(workflow_id, execution_id, update_id)
        .await?
    {
        return Ok(UpdateCarried::Journaled(
            result_from_journal(update_id, &payload),
            entry,
        ));
    }
    // Over, its record gone and nothing journaled: forgotten as its
    // activation was handed back.
    Ok(UpdateCarried::HandedBack)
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
        // Not the handler's failure: it has no type.
        error_type: String::new(),
    }
}

/// What became of an update waiting here that an activation this engine
/// handed out carried once, and none carries now; see
/// [`settle_carried_once`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CarriedOnce {
    /// Answered, with an activation handed out wherever: its answer is
    /// delivered. It goes out no more.
    Answered,
    /// Its record is there: an activation that carried it may still run
    /// it. It must not move to another engine; it may go out again from
    /// here.
    MayRun,
    /// A read failed: it stays, and goes out with no activation, until a
    /// read tells.
    Unknown,
    /// Its record is gone and nothing is journaled for it: every activation
    /// that carried it was handed back unrun, and no worker has it. It may
    /// go out again, or move.
    Free,
}

/// Find out what became of the update `update_id` of the run `execution_id`
/// (internal id `workflow_id`) waiting here, carried once by an activation
/// this engine handed out and by none now, and deliver its answer if it was
/// answered. Its record first, then the journal: the record is deleted in
/// the transaction that journals the answer, so a record seen gone has its
/// answer, if any, in the journal read after. Read the other way round, an
/// answer committed between the two reads was missed.
pub async fn settle_carried_once(
    registry: &PendingUpdateRegistry,
    runs: &orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository,
    journal: &orcher_storage::repositories::domains::journal::JournalRepository,
    execution_id: &str,
    workflow_id: &str,
    update_id: &str,
) -> CarriedOnce {
    match runs.update_carried(execution_id, update_id).await {
        Ok(true) => CarriedOnce::MayRun,
        Ok(false) => {
            settle_record_gone(registry, journal, execution_id, workflow_id, update_id).await
        }
        Err(e) => {
            warn!(update_id = %update_id, error = %e, "Could not read an update's record");
            CarriedOnce::Unknown
        }
    }
}

/// The second read of [`settle_carried_once`], once the update's record is
/// seen gone: the journal.
pub async fn settle_record_gone(
    registry: &PendingUpdateRegistry,
    journal: &orcher_storage::repositories::domains::journal::JournalRepository,
    execution_id: &str,
    workflow_id: &str,
    update_id: &str,
) -> CarriedOnce {
    match journal
        .update_completed(workflow_id, execution_id, update_id)
        .await
    {
        Ok(Some((entry, payload))) => {
            deliver_journaled(
                registry,
                execution_id,
                vec![(result_from_journal(update_id, &payload), entry)],
            );
            CarriedOnce::Answered
        }
        Ok(None) => CarriedOnce::Free,
        Err(e) => {
            warn!(update_id = %update_id, error = %e, "Could not look for an update's answer");
            CarriedOnce::Unknown
        }
    }
}

/// Where an update carried by an earlier activation stands, once
/// [`settle_update_carried`] has acted on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Settle {
    /// Its activation is out still, or what became of it could not be told:
    /// it waits, and goes out with no other activation until that is known.
    Waiting,
    /// Answered: it goes out no more.
    Settled,
    /// It can go out again.
    Again,
    /// It can go out again, and no worker has it: its activation was
    /// handed back unrun.
    HandedBack,
}

/// Find out with [`update_carried_elsewhere`] what became of the update
/// `update_id` that activation `carried` carried, and act on it: deliver
/// its answer, journaling one kept for this engine.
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
        Ok(UpdateCarried::Journaled(result, entry)) => {
            deliver_journaled(registry, execution_id, vec![(result, entry)]);
            Settle::Settled
        }
        Ok(UpdateCarried::Again) => Settle::Again,
        Ok(UpdateCarried::HandedBack) => Settle::HandedBack,
        Err(e) => {
            warn!(update_id = %update_id, error = %e, "Could not tell what became of an update sent out");
            Settle::Waiting
        }
    }
}

#[cfg(test)]
mod answers {
    use super::*;
    use orcher_proto::orcher::v1::{update_result, UpdateResultType};

    fn failed(result_type: UpdateResultType, error_type: &str) -> UpdateResult {
        UpdateResult {
            update_id: "u-1".to_string(),
            result_type: result_type as i32,
            result: Some(update_result::Result::ErrorMessage(
                "amount must be positive".to_string(),
            )),
            error_type: error_type.to_string(),
        }
    }

    /// A refused update is still refused, with its error type, once read
    /// back from the journal; a failed one is still failed.
    #[test]
    fn a_journaled_answer_keeps_whether_it_was_refused_and_its_type() {
        for (kind, error_type) in [
            (UpdateResultType::Rejected, "ValidationError"),
            (UpdateResultType::Failed, "KeyError"),
            (UpdateResultType::Failed, ""),
        ] {
            let answer = failed(kind, error_type);
            let kept = result_from_journal("u-1", &completed_payload(&answer, "deposit"));
            assert_eq!(kept, answer);
        }
    }

    /// An answer journaled before the journal said either reads as failed,
    /// with no type.
    #[test]
    fn an_older_journaled_failure_reads_as_failed() {
        let kept = result_from_journal(
            "u-1",
            &serde_json::json!({
                "update_id": "u-1",
                "update_type": "deposit",
                "failure": { "message": "amount must be positive" },
            }),
        );
        assert_eq!(kept, failed(UpdateResultType::Failed, ""));
    }
}
