//! Event command handlers.

use orcher_common::{error::OrcherError, OrcherResult};
use orcher_proto::orcher::v1::Command;
use orcher_storage::repositories::domains::journal::EventSend;
use orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository;
use orcher_storage::schema::types::journal::JournalEntry;
use std::sync::Arc;
use tracing::{debug, info, warn};

use crate::engine::dispatch::PollingManager;
use crate::workflows::event_delivery::{EventDelivery, SEND_RETRY_AFTER};
use crate::workflows::JournalService;

/// Handle SendEvent command
///
/// Sends an event (signal) to another workflow execution. The send is
/// recorded in the sender's journal and its delivery owed, in one
/// transaction on the sender's database, then delivered: the target saves it
/// once by its send id, its claim is released and its queue woken. A
/// delivery that fails is left owed and tried again by the sweep, so the
/// event is neither lost nor, when the completion is applied again or its
/// activation handed out again, delivered twice.
///
/// The send id is the sender's execution id and the command's step id,
/// which the worker gives the same on every replay. A worker that sends no
/// step id gets a new send id for each command, so a repeat of its
/// completion is not recognised.
pub async fn handle_send_event(
    journal_service: &Arc<JournalService>,
    workflow_execution_repository: &Arc<WorkflowExecutionRepository>,
    polling_manager: Option<&Arc<PollingManager>>,
    workflow_id: &str,
    execution_id: &str,
    command: &Command,
) -> OrcherResult<()> {
    debug!(
        workflow_id = %workflow_id,
        execution_id = %execution_id,
        "Handling SendEvent command"
    );

    let attrs = command
        .attributes
        .as_ref()
        .and_then(|a| match a {
            orcher_proto::orcher::v1::command::Attributes::SendEvent(attrs) => Some(attrs),
            _ => None,
        })
        .ok_or_else(|| OrcherError::invalid_input("Missing SendEvent attributes"))?;

    // The target is looked up as the sender sees it, as every request naming
    // a run resolves it (find_run): in the sender's organization and, by
    // workflow id, its namespace.
    let sender = workflow_execution_repository
        .find_by_execution_id(execution_id)
        .await?
        .ok_or_else(|| OrcherError::not_found("sending execution", execution_id))?;

    let send_id = if attrs.step_id.is_empty() {
        format!("{execution_id}:{}", uuid::Uuid::new_v4())
    } else {
        format!("{execution_id}:{}", attrs.step_id)
    };
    let send = EventSend {
        send_id: send_id.clone(),
        organization_id: sender.organization_id,
        namespace: sender.namespace.clone(),
        sender_workflow_id: workflow_id.to_string(),
        sender_execution_id: execution_id.to_string(),
        target_workflow_id: attrs.workflow_id.clone(),
        target_run_id: attrs.run_id.clone(),
        event_name: attrs.event_name.clone(),
        payload: attrs.payload.clone(),
    };
    let entry = JournalEntry::new(
        workflow_id.to_string(),
        execution_id.to_string(),
        0,
        "ExternalEventSent".to_string(),
        serde_json::json!({
            "target_workflow_id": attrs.workflow_id,
            "target_run_id": attrs.run_id,
            "event_name": attrs.event_name,
            "payload_size": attrs.payload.len(),
            "send_id": send_id,
        }),
    );
    let journal = journal_service.repository();
    let new = journal
        .record_event_send(entry, &send, SEND_RETRY_AFTER)
        .await?;

    // Deliver it now, whether recorded just now or by an earlier attempt at
    // this completion that stopped before delivering. Once delivered it is no
    // longer owed, and this finds nothing to do.
    let Some(owed) = journal.owed_event_send(workflow_id, &send_id).await? else {
        debug!(send_id = %send_id, new, "Sent event already delivered");
        return Ok(());
    };
    let mut delivery = EventDelivery::new(journal.clone(), workflow_execution_repository.clone());
    if let Some(pm) = polling_manager {
        delivery = delivery.with_wake(pm.clone());
    }
    if let Err(e) = delivery.deliver_send(&owed).await {
        warn!(
            error = %e,
            send_id = %send_id,
            target_workflow_id = %attrs.workflow_id,
            event_name = %attrs.event_name,
            "Delivering a sent event failed; it is tried again later"
        );
    }
    Ok(())
}

/// Handle RequestCancellation command
///
/// Requests cancellation of the current workflow execution. Records the
/// cancellation request in the journal for replay durability.
pub async fn handle_request_cancellation(
    journal_service: &Arc<JournalService>,
    workflow_id: &str,
    execution_id: &str,
    command: &Command,
) -> OrcherResult<()> {
    debug!(
        workflow_id = %workflow_id,
        execution_id = %execution_id,
        "Handling RequestCancellation command"
    );

    let attrs = command
        .attributes
        .as_ref()
        .and_then(|a| match a {
            orcher_proto::orcher::v1::command::Attributes::RequestCancellation(attrs) => {
                Some(attrs)
            }
            _ => None,
        })
        .ok_or_else(|| OrcherError::invalid_input("Missing RequestCancellation attributes"))?;

    // Record the cancellation request in the journal
    journal_service
        .append_entry(
            workflow_id,
            execution_id,
            "ExternalCancellationRequested",
            serde_json::json!({
                "reason": attrs.reason,
            }),
        )
        .await?;

    info!(
        workflow_id = %workflow_id,
        execution_id = %execution_id,
        reason = %attrs.reason,
        "External cancellation requested"
    );

    Ok(())
}
