//! Task dispatch service.

use crate::engine::dispatch::PollingManager;
use crate::engine::queues::OutboxTask;
use orcher_common::error::{OrcherError, OrcherResult};
use orcher_storage::repositories::domains::journal::JournalRepository;
use orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository;
use std::sync::Arc;
use tracing::{debug, warn};

/// Service responsible for dispatching tasks to workers
///
/// It wakes the polls waiting on the queue of the work in an outbox row,
/// which pollers then claim from PostgreSQL.
pub struct TaskDispatchService {
    /// Polling manager for PostgreSQL-based notifications
    polling_manager: Arc<PollingManager>,
    /// Workflow execution repository (fast-path)
    workflow_execution_repo: Option<Arc<WorkflowExecutionRepository>>,
    /// Journal repository (fast-path)
    journal_repo: Option<Arc<JournalRepository>>,
    /// Matching store (partitioned task delivery). When set, a `DispatchTask` is
    /// transferred into its `(namespace, task_queue)` matching partition instead of the
    /// legacy task-dispatch path — the emitter side of the matching layer. Unset ⇒
    /// legacy path, unchanged. Injected once at startup, gated by a flag.
    matching_store: std::sync::OnceLock<
        Arc<dyn orcher_storage::repositories::domains::matching::MatchingStore>,
    >,
    /// Task polling manager, whose waiting task polls a dispatch wakes; without
    /// it they only re-check on their ~200ms retry interval. Unset ⇒ unchanged
    /// (the pollers still claim on their retry).
    task_polling_manager: std::sync::OnceLock<Arc<crate::engine::dispatch::TaskPollingManager>>,
}

impl TaskDispatchService {
    /// Create a new task dispatch service (legacy mode)
    ///
    /// # Arguments
    /// * `polling_manager` - Manager for PostgreSQL polling and notifications
    pub fn new(polling_manager: Arc<PollingManager>) -> Self {
        Self {
            polling_manager,
            workflow_execution_repo: None,
            journal_repo: None,
            matching_store: std::sync::OnceLock::new(),
            task_polling_manager: std::sync::OnceLock::new(),
        }
    }

    /// As [`Self::new`]; kept for the engine's sync-match configuration.
    pub fn with_sync_match(polling_manager: Arc<PollingManager>) -> Self {
        Self {
            polling_manager,
            workflow_execution_repo: None,
            journal_repo: None,
            matching_store: std::sync::OnceLock::new(),
            task_polling_manager: std::sync::OnceLock::new(),
        }
    }

    /// Enable fast-path optimization with repository access
    ///
    /// This allows building complete poll responses at dispatch time
    pub fn with_repositories(
        mut self,
        workflow_execution_repo: Arc<WorkflowExecutionRepository>,
        journal_repo: Arc<JournalRepository>,
    ) -> Self {
        self.workflow_execution_repo = Some(workflow_execution_repo);
        self.journal_repo = Some(journal_repo);
        self
    }

    /// Enable the matching layer: transfer `DispatchTask` outbox rows into their
    /// `(namespace, task_queue)` matching partition instead of the legacy dispatch.
    /// Idempotent; a second call is ignored. Wired once at startup behind a flag.
    pub fn set_matching_store(
        &self,
        store: Arc<dyn orcher_storage::repositories::domains::matching::MatchingStore>,
    ) {
        let _ = self.matching_store.set(store);
    }

    /// Wire the [`TaskPollingManager`](crate::engine::dispatch::TaskPollingManager) so a
    /// dispatch wakes the activity task pollers directly. They register their waiters in
    /// this manager's registry, which is separate from `polling_manager`'s — so without
    /// this, a dispatch's notify never reaches them and they only pick up work on their
    /// ~200ms retry. Idempotent; a second call is ignored.
    pub fn set_task_polling_manager(
        &self,
        manager: Arc<crate::engine::dispatch::TaskPollingManager>,
    ) {
        let _ = self.task_polling_manager.set(manager);
    }

    /// Dispatch a workflow step execution
    ///
    /// This handles `DispatchStep` tasks by
    /// notifying the PostgreSQL pollers of its queue.
    ///
    /// # Arguments
    /// * `task` - The outbox task containing workflow dispatch information
    pub async fn dispatch_workflow_step(&self, task: &OutboxTask) -> OrcherResult<()> {
        debug!(
            task_id = %task.task_id,
            workflow_id = %task.workflow_id,
            "DISPATCH_STEP: Entering dispatch_workflow_step"
        );

        let payload = &task.payload;

        let task_queue = payload
            .get("task_queue")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                orcher_common::error::OrcherError::internal(
                    "DispatchStep task missing task_queue in payload",
                )
            })?;

        let namespace = payload
            .get("namespace")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                orcher_common::error::OrcherError::internal(
                    "DispatchStep task missing namespace in payload",
                )
            })?;

        let execution_id = payload
            .get("execution_id")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                orcher_common::error::OrcherError::internal(
                    "DispatchStep task missing execution_id in payload",
                )
            })?;

        // The run is ready: its database is marked for the queue's polls.
        // Its organization is in the payload (`null` for none); a payload
        // written without it leaves it unknown.
        let organization = dispatched_organization(payload);
        self.polling_manager
            .notify_dispatched_run(organization, task_queue, namespace, execution_id)
            .await;

        debug!(
            task_queue = %task_queue,
            namespace = %namespace,
            execution_id = %execution_id,
            "DISPATCH_STEP: Workflow step dispatched successfully"
        );

        Ok(())
    }

    /// Transfer a `DispatchTask` outbox row into its `(namespace, task_queue)` matching
    /// partition — the emitter side of the matching layer. The partition key comes from
    /// the payload; enqueue is idempotent on `task_id`. Then wake any worker parked on
    /// the partition so it claims promptly (correctness doesn't depend on the wake — the
    /// poll loop also drains on its interval).
    async fn transfer_to_matching(
        &self,
        store: &dyn orcher_storage::repositories::domains::matching::MatchingStore,
        task: &OutboxTask,
    ) -> OrcherResult<()> {
        use orcher_storage::repositories::domains::matching::MatchTask;

        let namespace = task
            .payload
            .get("namespace")
            .and_then(|v| v.as_str())
            .ok_or_else(|| OrcherError::internal("DispatchTask missing namespace in payload"))?
            .to_string();
        let task_queue = task
            .payload
            .get("task_queue")
            .and_then(|v| v.as_str())
            .ok_or_else(|| OrcherError::internal("DispatchTask missing task_queue in payload"))?
            .to_string();

        store
            .enqueue(&MatchTask {
                task_id: task.task_id,
                namespace: namespace.clone(),
                task_queue: task_queue.clone(),
                workflow_id: task.workflow_id,
                payload: task.payload.clone(),
                organization_id: task.organization_id,
            })
            .await?;

        // Wake a task poll of the task's organization. Task polls wait in the
        // `TaskPollingManager`, which the `polling_manager` notify below never
        // reaches, so they'd otherwise only claim this task on their ~200ms
        // retry. Enqueue is committed above, so the row is visible when a woken
        // poller claims. When the manager isn't wired, pollers wait for their
        // retry.
        if let Some(tpm) = self.task_polling_manager.get() {
            tpm.notify_work_available(task.organization_id, &task_queue, &namespace)
                .await;
        }

        self.polling_manager
            .notify_work_available(&task_queue, &namespace)
            .await;
        Ok(())
    }

    /// Hand an outbox task to the pollers serving its queue.
    pub async fn dispatch_activity_task(&self, task: &OutboxTask) -> OrcherResult<()> {
        debug!(
            task_id = %task.task_id,
            workflow_id = %task.workflow_id,
            "DISPATCH_ACTIVITY: Entering dispatch_activity_task"
        );

        let payload = &task.payload;

        let task_queue = payload
            .get("task_queue")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                orcher_common::error::OrcherError::internal(
                    "DispatchTask missing task_queue in payload",
                )
            })?;

        let namespace = payload
            .get("namespace")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                orcher_common::error::OrcherError::internal(
                    "DispatchTask missing namespace in payload",
                )
            })?;

        let task_id = payload
            .get("task_id")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                orcher_common::error::OrcherError::internal(
                    "DispatchTask missing task_id in payload",
                )
            })?;

        // Notify PostgreSQL pollers (fallback mechanism)
        self.polling_manager
            .notify_work_available(task_queue, namespace)
            .await;

        debug!(
            task_queue = %task_queue,
            namespace = %namespace,
            task_id = %task_id,
            "DISPATCH_ACTIVITY: Activity task dispatched successfully"
        );

        Ok(())
    }

    /// Execute an outbox task
    ///
    /// This is the main entry point called by the OutboxProcessor.
    /// It routes tasks to the appropriate handler based on task type.
    ///
    /// # Arguments
    /// * `task` - The outbox task to execute
    pub async fn execute_task(&self, task: OutboxTask) -> OrcherResult<()> {
        debug!(
            task_id = %task.task_id,
            task_type = ?task.task_type,
            workflow_id = %task.workflow_id,
            "TASK_DISPATCH: Entering execute_task"
        );

        // Route to appropriate handler based on task type
        let task_type_str = format!("{:?}", task.task_type);

        debug!(
            task_id = %task.task_id,
            task_type = %task_type_str,
            workflow_id = %task.workflow_id,
            "TASK_DISPATCH: Routing task based on type"
        );

        match task_type_str.as_str() {
            "DispatchStep" => {
                debug!(
                    task_id = %task.task_id,
                    workflow_id = %task.workflow_id,
                    "TASK_DISPATCH: Routing to dispatch_workflow_step"
                );
                self.dispatch_workflow_step(&task).await
            }
            "DispatchTask" => {
                // Matching layer (emitter): when a matching store is wired, transfer the
                // task into its (namespace, task_queue) partition and let the worker poll
                // claim it from there. The per-shard outbox processor runs this executor,
                // so it is the transfer emitter for its shard. Off ⇒ legacy dispatch.
                if let Some(store) = self.matching_store.get() {
                    return self.transfer_to_matching(store.as_ref(), &task).await;
                }
                debug!(
                    task_id = %task.task_id,
                    workflow_id = %task.workflow_id,
                    "TASK_DISPATCH: Routing to dispatch_activity_task"
                );
                self.dispatch_activity_task(&task).await
            }
            _ => {
                warn!(
                    task_id = %task.task_id,
                    task_type = ?task.task_type,
                    "TASK_DISPATCH: Outbox task type not handled by TaskDispatchService, marking as complete"
                );
                Ok(())
            }
        }
    }
}

/// Whose run a `dispatch_step` payload wakes: `Some(None)` for a run of no
/// organization (`null`), `None` when the payload, written before it carried
/// the field, does not say.
fn dispatched_organization(payload: &serde_json::Value) -> Option<Option<uuid::Uuid>> {
    payload.get("organization_id").map(|organization| {
        organization
            .as_str()
            .and_then(|organization| uuid::Uuid::parse_str(organization).ok())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_dispatch_says_whose_run_it_wakes_when_its_payload_does() {
        let organization = uuid::Uuid::new_v4();
        let of = |payload: serde_json::Value| dispatched_organization(&payload);
        assert_eq!(
            of(
                serde_json::json!({"execution_id": "e", "organization_id": organization.to_string()})
            ),
            Some(Some(organization))
        );
        assert_eq!(
            of(serde_json::json!({"execution_id": "e", "organization_id": null})),
            Some(None)
        );
        assert_eq!(of(serde_json::json!({"execution_id": "e"})), None);
    }

    #[test]
    fn test_task_dispatch_service_construction() {
        // Ensure service can be constructed (compile-time validation)
        fn _assert_send_sync() {
            fn _is_send<T: Send>() {}
            fn _is_sync<T: Sync>() {}
            _is_send::<TaskDispatchService>();
            _is_sync::<TaskDispatchService>();
        }
    }
}
