//! Delivering an event to a run.
//!
//! An event reaches a run the same way whoever sends it: `SendEvent`, the
//! existing-run half of `SendEventWithStart`, `BatchSendEvent`, and a batch
//! operation started over the REST API. Delivery is three steps, and a run
//! that gets the first without the other two has the event in its journal
//! and nothing to make it read it:
//!
//! 1. Journal the event in the run, once for the request id: a client that
//!    retries a send whose answer it lost delivers nothing new.
//! 2. Release the run's claim so it can be handed out again. If an activation
//!    is in flight, the release is deferred to that activation's completion,
//!    which then hands the run out again with the event in its journal.
//! 3. Wake the polls on the run's task queue, so a worker claims it now rather
//!    than at its next scan.
//!
//! A repeat (step 1 appends nothing) still does 2 and 3: the request it
//! repeats may have stopped after journaling.

use crate::engine::dispatch::PollingManager;
use crate::workflows::journal::JournalService;
use orcher_common::error::{OrcherError, OrcherResult};
use orcher_storage::repositories::domains::journal::JournalRepository;
use orcher_storage::repositories::domains::workflow_execution::repository::WorkflowExecutionRepository;
use orcher_storage::schema::types::WorkflowExecution;
use std::sync::Arc;

/// Delivers events to runs: journal, release, wake.
#[derive(Clone)]
pub struct EventDelivery {
    journal: Arc<JournalRepository>,
    executions: Arc<WorkflowExecutionRepository>,
    wake: Option<Arc<PollingManager>>,
}

impl EventDelivery {
    /// Delivery through `journal` and `executions`. Without
    /// [`with_wake`](Self::with_wake) a run is handed out at the next scan of
    /// its task queue.
    pub fn new(
        journal: Arc<JournalRepository>,
        executions: Arc<WorkflowExecutionRepository>,
    ) -> Self {
        Self {
            journal,
            executions,
            wake: None,
        }
    }

    /// Wake the polls on a run's task queue when an event is delivered to it.
    pub fn with_wake(mut self, polling: Arc<PollingManager>) -> Self {
        self.wake = Some(polling);
        self
    }

    /// Deliver the event `name` with `payload` to `run`, once for
    /// `request_id` (an empty one is never deduplicated). Answers whether the
    /// event was journaled now, rather than by an earlier request with the
    /// same id.
    ///
    /// An error after the event is journaled leaves it for the run to read
    /// when it is next handed out; the caller should report the failure, and a
    /// retry with the same request id completes the delivery without
    /// journaling it twice.
    pub async fn deliver(
        &self,
        run: &WorkflowExecution,
        name: &str,
        payload: &[u8],
        request_id: &str,
    ) -> OrcherResult<bool> {
        let journal = JournalService::new(self.journal.clone());
        let run_id = run.id.as_uuid().to_string();
        let appended = if request_id.is_empty() {
            journal
                .append_event_received(&run_id, &run.execution_id, name, payload, "")
                .await
                .map(|_| true)?
        } else {
            journal
                .append_event_received_once(&run_id, &run.execution_id, name, payload, request_id)
                .await?
        };

        self.executions
            .release_claim_to_resume(&run.execution_id)
            .await
            .map_err(|e| {
                OrcherError::internal(format!(
                    "event {name:?} is recorded in execution {}, but the run could not be \
                     released to read it: {e}",
                    run.execution_id
                ))
            })?;

        if let Some(polling) = &self.wake {
            polling
                .notify_run_ready(
                    run.organization_id,
                    &run.task_queue,
                    &run.namespace,
                    &run.execution_id,
                )
                .await;
        }
        Ok(appended)
    }
}

/// How long a send left owed by its own delivery waits before a sweep
/// delivers it, so the two do not race: the completion that made it
/// delivers it at once.
pub const SEND_RETRY_AFTER: std::time::Duration = std::time::Duration::from_secs(10);
/// A send whose delivery failed is tried again after this, doubled for
/// each failed attempt up to [`SEND_MAX_BACKOFF`].
pub const SEND_BACKOFF: std::time::Duration = std::time::Duration::from_secs(1);
/// The longest wait between two attempts at one send.
pub const SEND_MAX_BACKOFF: std::time::Duration = std::time::Duration::from_secs(300);
/// How many owed sends one sweep of a database takes.
const SWEEP_BATCH: i64 = 100;

impl EventDelivery {
    /// Deliver a send one workflow made to another, owed in `event_sends`,
    /// and clear it. A target that does not exist clears it too: there is
    /// nowhere to deliver it, as a send to a missing workflow always was.
    /// An error leaves it owed, for a sweep to try again; the target saves it
    /// once whatever the number of attempts.
    ///
    /// A send waits while an earlier send from the same run to the same
    /// target is owed, so the target gets them in the order they were sent:
    /// it is left owed, and the sweep delivers it after the earlier one.
    pub async fn deliver_send(
        &self,
        send: &orcher_storage::repositories::domains::journal::EventSend,
    ) -> OrcherResult<()> {
        use orcher_storage::repositories::domains::workflow_execution::RunRef;
        if self.journal.earlier_send_owed(send).await? {
            tracing::debug!(
                send_id = %send.send_id,
                target_workflow_id = %send.target_workflow_id,
                "Sent event waits for an earlier send to the same workflow"
            );
            return self.journal.defer_event_send(send, SEND_BACKOFF).await;
        }
        let target = self
            .executions
            .find_run(RunRef {
                organization_id: send.organization_id,
                namespace: &send.namespace,
                workflow_id: &send.target_workflow_id,
                execution_id: &send.target_run_id,
            })
            .await?;
        match target {
            Some(run) => {
                self.deliver(&run, &send.event_name, &send.payload, &send.send_id)
                    .await?;
                tracing::info!(
                    sender_execution_id = %send.sender_execution_id,
                    target_workflow_id = %send.target_workflow_id,
                    target_execution_id = %run.execution_id,
                    event_name = %send.event_name,
                    "Sent event delivered to its target"
                );
            }
            None => {
                tracing::warn!(
                    sender_execution_id = %send.sender_execution_id,
                    target_workflow_id = %send.target_workflow_id,
                    target_run_id = %send.target_run_id,
                    event_name = %send.event_name,
                    "Target workflow of a sent event not found; the event is dropped"
                );
            }
        }
        self.journal.clear_event_send(send).await
    }

    /// Deliver every owed send that is due, on every database; how many
    /// were delivered. A send that fails again waits longer each time.
    pub async fn deliver_due_sends(&self) -> usize {
        let mut delivered = 0;
        for db in self.journal.event_send_databases() {
            let due = match JournalRepository::take_due_event_sends(
                db,
                SWEEP_BATCH,
                SEND_BACKOFF,
                SEND_MAX_BACKOFF,
            )
            .await
            {
                Ok(due) => due,
                Err(e) => {
                    tracing::warn!(error = %e, "Could not read owed event sends");
                    continue;
                }
            };
            for send in due {
                match self.deliver_send(&send).await {
                    Ok(()) => delivered += 1,
                    Err(e) => tracing::warn!(
                        send_id = %send.send_id,
                        target_workflow_id = %send.target_workflow_id,
                        error = %e,
                        "Delivering a sent event failed; it is tried again later"
                    ),
                }
            }
        }
        delivered
    }

    /// Deliver owed sends every `interval` until `shutdown` changes.
    pub fn spawn_sweep(
        self,
        interval: std::time::Duration,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        self.deliver_due_sends().await;
                    }
                    _ = shutdown.changed() => break,
                }
            }
        })
    }
}
