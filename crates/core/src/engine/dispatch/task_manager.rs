//! Task lifecycle management (create, complete, fail).

use orcher_common::{error::OrcherError, OrcherResult};
use orcher_storage::schema::types::coordination::OutboxTask;
use std::sync::Arc;
use tokio::time::{Duration, Instant};
use tracing::{debug, warn};

use crate::engine::dispatch::waiters::WaitersRegistry;
use crate::engine::queues::outbox::OutboxQueue;
use orcher_dispatch::polling::notifier::Notifier;

/// How many polls of one organization's queue wait to be woken, unless set
/// otherwise; see [`TaskPollingManager::with_max_waiters_per_queue`].
pub const DEFAULT_MAX_WAITERS_PER_QUEUE: usize = 10_000;

/// Request for polling task execution work
#[derive(Debug, Clone)]
pub struct PollTaskRequest {
    /// Task queue to poll from
    pub task_queue: String,

    /// Namespace for isolation
    pub namespace: String,

    /// Identity of the polling service
    pub identity: String,

    /// How long to wait for work (long-poll timeout)
    pub poll_timeout: Duration,

    /// Optional organization ID for multi-tenant task filtering
    pub organization_id: Option<uuid::Uuid>,

    /// The process the poll came from, if the worker said; see
    /// [`crate::worker::shutdowns`].
    pub worker_instance_id: Option<String>,
}

impl PollTaskRequest {
    /// Create a new poll task request
    pub fn new(
        task_queue: impl Into<String>,
        namespace: impl Into<String>,
        identity: impl Into<String>,
        poll_timeout: Duration,
    ) -> Self {
        Self {
            task_queue: task_queue.into(),
            namespace: namespace.into(),
            identity: identity.into(),
            poll_timeout,
            organization_id: None,
            worker_instance_id: None,
        }
    }

    /// Scope this poll request to a specific organization.
    pub fn with_organization_id(mut self, org_id: Option<uuid::Uuid>) -> Self {
        self.organization_id = org_id;
        self
    }

    /// The process the poll came from; empty means it did not say.
    pub fn with_worker_instance_id(mut self, worker_instance_id: Option<String>) -> Self {
        self.worker_instance_id = worker_instance_id.filter(|id| !id.is_empty());
        self
    }

    /// This poll, as far as worker shutdowns are concerned.
    fn as_shutdown_poll(&self) -> crate::worker::shutdowns::Poll<'_> {
        crate::worker::shutdowns::Poll {
            organization_id: self.organization_id,
            namespace: &self.namespace,
            identity: &self.identity,
            worker_instance_id: self.worker_instance_id.as_deref().unwrap_or_default(),
            task_queue: &self.task_queue,
        }
    }
}

/// Task polling manager for distributing task work to service workers.
pub struct TaskPollingManager {
    /// Outbox queue for claiming tasks
    outbox: Arc<OutboxQueue>,

    /// Notifier for waking waiting services (fallback)
    notifier: Arc<Notifier>,

    /// The polls waiting for work, per organization's queue, for new work to
    /// wake one of them.
    waiters_registry: Arc<WaitersRegistry>,

    /// Short retry interval when notification-based polling is active
    retry_interval: Duration,

    /// Matching store (partitioned task delivery). When set, a poll claims from the
    /// `(namespace, task_queue)` matching partition instead of scanning the primary
    /// outbox — the claim side of the matching layer. Unset ⇒ legacy outbox claim,
    /// unchanged. Injected once at startup, gated by a flag.
    matching_store: std::sync::OnceLock<
        Arc<dyn orcher_storage::repositories::domains::matching::MatchingStore>,
    >,

    /// The workers that have said they are shutting down, whose polls are
    /// answered with nothing. Unset ⇒ no poll is refused.
    worker_shutdowns: std::sync::OnceLock<Arc<crate::worker::WorkerShutdowns>>,
}

impl TaskPollingManager {
    /// Create a new task polling manager
    ///
    /// # Arguments
    ///
    /// * `outbox` - Outbox queue for task claiming
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// let manager = TaskPollingManager::new(outbox_queue);
    /// ```
    pub fn new(outbox: Arc<OutboxQueue>) -> Self {
        Self {
            outbox,
            notifier: Arc::new(Notifier::new()),
            waiters_registry: Arc::new(WaitersRegistry::new(DEFAULT_MAX_WAITERS_PER_QUEUE)),
            retry_interval: Duration::from_millis(200),
            matching_store: std::sync::OnceLock::new(),
            worker_shutdowns: std::sync::OnceLock::new(),
        }
    }

    /// Let at most `max` polls of one organization's queue wait to be woken
    /// by new work; polls past it wait on the queue's shared notifier. At
    /// least 1.
    pub fn with_max_waiters_per_queue(mut self, max: usize) -> Self {
        self.waiters_registry = Arc::new(WaitersRegistry::new(max.max(1)));
        self
    }

    /// Answer the polls of workers that have said they are shutting down with
    /// nothing. A second call is ignored.
    pub fn set_worker_shutdowns(&self, shutdowns: Arc<crate::worker::WorkerShutdowns>) {
        let _ = self.worker_shutdowns.set(shutdowns);
    }

    /// Whether the worker sending `request` has said it is shutting down.
    fn shut_down(&self, request: &PollTaskRequest) -> bool {
        self.worker_shutdowns
            .get()
            .is_some_and(|shutdowns| shutdowns.is_shut_down(&request.as_shutdown_poll()))
    }

    /// Claim a task for `request`, unless its worker is shutting down.
    ///
    /// Asked before the claim, and again after it: a shutdown recorded while
    /// the claim was running is answered as if it had come first, and the task
    /// goes back to the outbox for another worker. From the matching layer,
    /// which has no way to give a claim back, the task is handed over, and its
    /// lease is what brings it back if the worker does not run it.
    async fn claim_unless_shut_down(
        &self,
        request: &PollTaskRequest,
    ) -> OrcherResult<Option<OutboxTask>> {
        if self.shut_down(request) {
            return Ok(None);
        }
        let claimed = self.try_claim_from_outbox(request).await?;
        match claimed {
            Some(task) if self.shut_down(request) && self.matching_store.get().is_none() => {
                if let Err(e) = self.outbox.release_claimed_task(task.task_id).await {
                    warn!(
                        task_id = %task.task_id,
                        error = %e,
                        "Could not give back a task claimed as its worker shut down"
                    );
                }
                Ok(None)
            }
            claimed => Ok(claimed),
        }
    }

    /// Enable the matching layer: claim tasks from the `(namespace, task_queue)`
    /// matching partition instead of the primary outbox. Idempotent; a second call is
    /// ignored. Wired once at startup behind a flag.
    pub fn set_matching_store(
        &self,
        store: Arc<dyn orcher_storage::repositories::domains::matching::MatchingStore>,
    ) {
        let _ = self.matching_store.set(store);
    }

    /// Remove a delivered task's row from its matching partition, when tasks
    /// are delivered from the matching layer; otherwise nothing.
    ///
    /// Called once the task a poll claimed is taken — marked started for the
    /// worker it goes to — or found already taken by another dispatch. Either
    /// way the row has done its work, and a row left behind stays claimed for
    /// good: nothing else ever removed one, so the table grew by a row for
    /// every task delivered. A failure is only logged; the row's lease expires
    /// and the next poll to claim it finds the task taken and drops it then.
    pub async fn settle_matching(&self, task_id: uuid::Uuid) {
        let Some(store) = self.matching_store.get() else {
            return;
        };
        if let Err(e) = store.ack(task_id).await {
            warn!(task_id = %task_id, error = %e, "Could not remove a delivered task's matching row");
        }
    }

    /// Get a reference to the notifier for external notification
    ///
    /// This allows other components (like CommandProcessor) to notify
    /// the manager when new tasks are available.
    pub fn notifier(&self) -> Arc<Notifier> {
        Arc::clone(&self.notifier)
    }

    /// Get a reference to the waiters registry
    pub fn waiters_registry(&self) -> &Arc<WaitersRegistry> {
        &self.waiters_registry
    }

    /// Poll for task execution work (long-poll with notifications)
    ///
    /// Attempts to claim a task from the outbox queue. If no task is
    /// immediately available, blocks up to `request.poll_timeout` waiting for
    /// work to become available via notifications.
    ///
    /// This implementation prevents CPU spinning by:
    /// 1. Using notifications instead of tight polling loops
    /// 2. Only querying the database when notified or on initial attempt
    /// 3. Sleeping between retries to avoid hammering the database
    ///
    /// # Arguments
    ///
    /// * `request` - Poll request with task_queue, namespace, identity, timeout
    ///
    /// # Returns
    ///
    /// - `Ok(Some(task))` - Task was claimed and returned
    /// - `Ok(None)` - No task available (poll timeout)
    /// - `Err(_)` - Database error
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// let request = PollTaskRequest::new(
    ///     "etl-jobs",
    ///     "data-pipeline",
    ///     "worker-1",
    ///     Duration::from_secs(60),
    /// );
    ///
    /// match manager.poll_task(request).await? {
    ///     Some(task) => {
    ///         // Execute task
    ///         process_task(task).await?;
    ///     }
    ///     None => {
    ///         // No work available, poll again
    ///     }
    /// }
    /// ```
    pub async fn poll_task(&self, request: PollTaskRequest) -> OrcherResult<Option<OutboxTask>> {
        debug!(
            task_queue = %request.task_queue,
            namespace = %request.namespace,
            identity = %request.identity,
            poll_timeout_secs = request.poll_timeout.as_secs(),
            "TaskPollingManager::poll_task ENTRY"
        );

        let start = Instant::now();
        let deadline = start + request.poll_timeout;

        // First attempt: try claiming from outbox (handles tasks dispatched before we registered)
        if let Some(task) = self.claim_unless_shut_down(&request).await? {
            return Ok(Some(task));
        }

        // Ends the waits below when a shutdown covering this poll is added.
        let shutdown = crate::worker::shutdowns::ShutdownWatch::new(
            self.worker_shutdowns.get().map(|s| &**s),
            request.as_shutdown_poll(),
        );

        // Main loop: wait to be woken, then claim
        loop {
            // A worker that has said it is shutting down is answered now, not
            // at the end of its poll timeout.
            if shutdown.is_shut_down() {
                debug!(
                    task_queue = %request.task_queue,
                    namespace = %request.namespace,
                    identity = %request.identity,
                    "TaskPollingManager: worker is shutting down, answering with no task"
                );
                return Ok(None);
            }

            // Check if timeout reached
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                debug!(
                    task_queue = %request.task_queue,
                    namespace = %request.namespace,
                    elapsed_ms = start.elapsed().as_millis(),
                    "TaskPollingManager: Poll timeout reached"
                );
                return Ok(None);
            }

            let wait_duration = remaining.min(self.retry_interval);

            // Wait among this organization's polls of the queue, for new work
            // of its own to wake one of them.
            if let Some((wait_id, wake_notify)) = self.waiters_registry.register_with_wake(
                request.organization_id,
                &request.namespace,
                &request.task_queue,
                &request.identity,
                wait_duration,
            ) {
                // Out of the queue's waiters once this wait ends, however it
                // ends: on drop, so a poll cancelled while it waits leaves too.
                // Left there, every pass of every poll stayed in the list
                // until it was full, and each poll after that was refused.
                let _registered = Registered {
                    registry: &self.waiters_registry,
                    organization_id: request.organization_id,
                    namespace: &request.namespace,
                    task_queue: &request.task_queue,
                    wait_id,
                };
                // Wait for wake signal or timeout, then claim from outbox
                tokio::select! {
                    _ = wake_notify.notified() => {}
                    _ = tokio::time::sleep(wait_duration) => {}
                    _ = shutdown.wait() => continue,
                }
            } else {
                // This organization's queue is full: wait on the generic
                // notifier instead.
                let notify = self
                    .notifier
                    .get_or_create(&request.task_queue, &request.namespace)
                    .await;
                tokio::select! {
                    _ = tokio::time::timeout(wait_duration, notify.notified()) => {}
                    _ = shutdown.wait() => continue,
                }
            }
            if let Some(task) = self.claim_unless_shut_down(&request).await? {
                return Ok(Some(task));
            }

            tokio::task::yield_now().await;
        }
    }

    /// Try to claim a matching task from the outbox
    /// Claim the next ready task from this poll's `(namespace, task_queue)` matching
    /// partition, adapting it to an [`OutboxTask`] for the existing response path. The
    /// matching `task_id` is preserved so completion acks the right partition row.
    async fn claim_from_matching(
        &self,
        store: &dyn orcher_storage::repositories::domains::matching::MatchingStore,
        request: &PollTaskRequest,
    ) -> OrcherResult<Option<OutboxTask>> {
        use orcher_storage::schema::types::coordination::OutboxTaskType;

        // Lease long enough for the worker to build a response and start the task; the
        // matching reclaimer returns an expired lease to `ready`.
        let lease = Duration::from_secs(300);
        // The claim names the worker process when the poll says which it is, so
        // that if the process dies before the task is started its claim can be
        // found and returned at once (see `lapsed_worker_claims`), not after the
        // lease. A poll that names no process is named by its identity.
        let owner = request
            .worker_instance_id
            .as_deref()
            .unwrap_or(&request.identity);
        let claimed = store
            .claim(
                &request.namespace,
                &request.task_queue,
                owner,
                lease,
                request.organization_id,
            )
            .await?;

        Ok(claimed.map(|mt| {
            let mut task = OutboxTask::new(
                mt.workflow_id,
                OutboxTaskType::DispatchTask,
                mt.payload,
                None,
            );
            task.task_id = mt.task_id;
            task
        }))
    }

    async fn try_claim_from_outbox(
        &self,
        request: &PollTaskRequest,
    ) -> OrcherResult<Option<OutboxTask>> {
        // Matching layer (claim): when wired, claim from the (namespace, task_queue)
        // partition — already SQL-filtered to this queue, so no primary-outbox scan and
        // no in-code namespace/task_queue matching.
        if let Some(store) = self.matching_store.get() {
            return self.claim_from_matching(store.as_ref(), request).await;
        }

        // One task, of this poll's own queue: the claim is filtered to it in
        // the statement, so there is nothing to claim and give back. Claiming
        // across queues and releasing what did not match held other queues'
        // rows away from their own pollers meanwhile, and let a workflow's
        // dispatch on a queue nobody serves stand in front of its others.
        let tasks = self
            .outbox
            .claim_dispatch_tasks(
                request.organization_id,
                1,
                &request.task_queue,
                &request.namespace,
            )
            .await
            .map_err(|e| OrcherError::Internal {
                message: format!("Failed to claim tasks from outbox: {}", e),
                source: Some(e.to_string()),
            })?;

        Ok(tasks.into_iter().next())
    }

    /// Settle the outbox row of a dispatch a poll claimed but could not
    /// deliver because its task is no longer waiting: started by another
    /// dispatch, or ended before it started. The row has nothing left to
    /// deliver; left `processing`, it was put back to `pending` by the
    /// stuck-task sweep and claimed again every few minutes for good. From the
    /// matching layer, the partition row is removed instead.
    pub async fn settle_undeliverable(&self, task_id: uuid::Uuid) {
        if self.matching_store.get().is_some() {
            return self.settle_matching(task_id).await;
        }
        if let Err(e) = self.outbox.settle_claimed(task_id).await {
            warn!(task_id = %task_id, error = %e, "Could not settle an undeliverable task's outbox row");
        }
    }

    /// Wake a poll waiting for task work on `task_queue` in `namespace`,
    /// now that some is there, whose claim can take it. `organization_id` is
    /// the organization the task's row is stamped with. A stamped task wakes
    /// one of its organization's polls, or, with none waiting, one acting for
    /// no organization, which claims any organization's task. A row without a
    /// stamp is claimed by its workflow's organization too, which is not
    /// known here, so it wakes one poll of each organization waiting on those
    /// names.
    ///
    /// Call it once the work is committed: the woken poll claims from
    /// PostgreSQL, so delivery stays the claim's and a wake only saves the
    /// poll its retry interval.
    pub async fn notify_work_available(
        &self,
        organization_id: Option<uuid::Uuid>,
        task_queue: &str,
        namespace: &str,
    ) {
        let organization = organization_id.map(Some);
        debug!(
            task_queue = %task_queue,
            namespace = %namespace,
            organization = ?organization,
            "Notifying waiting services that task work is available"
        );
        // One poll, not all: every poll woken would race to claim the same
        // task.
        self.waiters_registry
            .wake_waiters(organization, namespace, task_queue);
        // The polls that found their organization's queue full wait on the
        // generic notifier, shared by every organization's polls of the queue.
        self.notifier
            .notify_work_available(task_queue, namespace)
            .await;
    }

    /// Get statistics about task polling (for debugging/monitoring)
    ///
    /// Returns information about the task polling manager.
    pub fn get_stats(&self) -> TaskPollingStats {
        TaskPollingStats {
            // Note: Notifier doesn't expose waiter count
            // This is intentional to keep the API simple
        }
    }
}

/// Statistics about task polling manager
#[derive(Debug, Clone)]
pub struct TaskPollingStats {
    // Currently empty - can be extended with metrics in the future
    // Examples: notification_count, poll_count, timeout_count, etc.
}

/// A poll's place among its queue's waiters, given up when dropped.
struct Registered<'a> {
    registry: &'a WaitersRegistry,
    organization_id: Option<uuid::Uuid>,
    namespace: &'a str,
    task_queue: &'a str,
    wait_id: uuid::Uuid,
}

impl Drop for Registered<'_> {
    fn drop(&mut self) {
        self.registry.unregister(
            self.organization_id,
            self.namespace,
            self.task_queue,
            self.wait_id,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orcher_storage::repositories::domains::coordination::OutboxRepository;
    use sqlx::PgPool;

    async fn create_test_pool() -> PgPool {
        // Use test database
        let database_url = std::env::var("DATABASE_URL")
            .unwrap_or_else(|_| "postgres://localhost/orcher_test".to_string());
        PgPool::connect(&database_url)
            .await
            .expect("Failed to connect to test database")
    }

    /// A task's wake reaches the polls whose claim can take it: a task
    /// stamped with an organization none of whose polls wait wakes a poll
    /// acting for no organization, and a row without a stamp, which its
    /// workflow's organization claims too, wakes a poll of each organization.
    #[tokio::test]
    async fn a_task_wakes_the_polls_that_can_claim_it() {
        // Never connects: a wake reads nothing from the database.
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/unused")
            .expect("a lazy pool");
        let repo = Arc::new(OutboxRepository::new(Arc::new(pool)));
        let manager = TaskPollingManager::new(Arc::new(OutboxQueue::new(repo)));
        let registry = manager.waiters_registry();
        let wait = Duration::from_secs(30);
        let woken = |notify: Arc<tokio::sync::Notify>| async move {
            tokio::time::timeout(Duration::from_secs(1), notify.notified())
                .await
                .is_ok()
        };
        let (a, b) = (uuid::Uuid::new_v4(), uuid::Uuid::new_v4());
        let (_, any) = registry
            .register_with_wake(None, "ns", "q", "worker-any", wait)
            .unwrap();
        let (_, of_a) = registry
            .register_with_wake(Some(a), "ns", "q", "worker-a", wait)
            .unwrap();

        manager.notify_work_available(Some(b), "q", "ns").await;
        assert!(
            woken(any.clone()).await,
            "b's task did not wake the poll of no organization"
        );

        manager.notify_work_available(None, "q", "ns").await;
        assert!(
            woken(any).await,
            "an unstamped task did not wake the poll of no organization"
        );
        assert!(woken(of_a).await, "an unstamped task did not wake a's poll");
    }

    /// A poll that waits out its timeout with nothing to claim leaves no
    /// waiter behind: each pass of its wait gives its place up when it ends.
    #[tokio::test]
    #[ignore] // Requires database
    async fn an_idle_poll_leaves_no_waiter_behind() {
        let pool = create_test_pool().await;
        orcher_storage::setup::run_migrations(&pool)
            .await
            .expect("apply migrations");
        let repo = Arc::new(OutboxRepository::new(Arc::new(pool)));
        let manager = TaskPollingManager::new(Arc::new(OutboxQueue::new(repo)));
        let queue = format!("idle-{}", uuid::Uuid::new_v4().simple());

        let polled = manager
            .poll_task(PollTaskRequest::new(
                queue.as_str(),
                "default",
                "idle-worker",
                Duration::from_secs(1),
            ))
            .await
            .expect("poll");
        assert!(polled.is_none());
        assert_eq!(
            manager
                .waiters_registry()
                .waiter_count(None, "default", &queue),
            0,
            "the idle poll's waiters are still registered"
        );

        // Cancelled mid-wait, as when its worker hangs up.
        let cancelled = tokio::time::timeout(
            Duration::from_millis(300),
            manager.poll_task(PollTaskRequest::new(
                queue.as_str(),
                "default",
                "idle-worker",
                Duration::from_secs(5),
            )),
        )
        .await;
        assert!(cancelled.is_err(), "the poll was not still waiting");
        assert_eq!(
            manager
                .waiters_registry()
                .waiter_count(None, "default", &queue),
            0,
            "the cancelled poll's waiter is still registered"
        );
    }

    #[tokio::test]
    #[ignore] // Requires database
    async fn test_poll_task_immediate_work() {
        // A queue of its own: rows other tests left are not on it.
        let queue = format!("test-queue-{}", uuid::Uuid::new_v4().simple());
        let pool = create_test_pool().await;
        let repo = Arc::new(OutboxRepository::new(Arc::new(pool)));
        let outbox = Arc::new(OutboxQueue::new(repo));
        let manager = TaskPollingManager::new(outbox);

        // TODO: Create test task in outbox
        // For now, test structure is in place

        let request =
            PollTaskRequest::new(&queue, "default", "test-worker", Duration::from_secs(1));

        // If task exists, should return immediately
        let result = manager.poll_task(request).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    #[ignore] // Requires database with outbox_queue schema (organization_id column)
    async fn test_poll_task_timeout() {
        // Create manager with empty outbox (in-memory for this test)
        let pool = create_test_pool().await;
        let repo = Arc::new(OutboxRepository::new(Arc::new(pool)));
        let outbox = Arc::new(OutboxQueue::new(repo));
        let manager = TaskPollingManager::new(outbox);

        let request = PollTaskRequest::new(
            "empty-queue",
            "default",
            "test-worker",
            Duration::from_millis(500), // Short timeout for test
        );

        let start = Instant::now();
        let result = manager.poll_task(request).await.unwrap();
        let elapsed = start.elapsed();

        // Should timeout and return None
        assert!(result.is_none());
        // Should wait approximately the timeout duration
        assert!(elapsed >= Duration::from_millis(400));
        assert!(elapsed <= Duration::from_millis(700));
    }

    #[tokio::test]
    #[ignore] // Requires database with outbox_queue schema (organization_id column)
    async fn test_poll_task_with_notification() {
        // A queue of its own: rows other tests left are not on it.
        let queue = format!("test-queue-{}", uuid::Uuid::new_v4().simple());
        let pool = create_test_pool().await;
        let repo = Arc::new(OutboxRepository::new(Arc::new(pool)));
        let outbox = Arc::new(OutboxQueue::new(repo));
        let manager = Arc::new(TaskPollingManager::new(outbox));

        // Spawn a task that polls (will wait for notification)
        let manager_clone = Arc::clone(&manager);
        let polled_queue = queue.clone();
        let poll_handle = tokio::spawn(async move {
            let request = PollTaskRequest::new(
                polled_queue,
                "default",
                "test-worker",
                Duration::from_secs(10),
            );
            manager_clone.poll_task(request).await
        });

        // Give poller time to start waiting
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Send notification
        manager.notify_work_available(None, &queue, "default").await;

        // Poller should wake up and check for work
        // (In this test, it will still return None since no task was added,
        // but the notification mechanism is tested)
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Cancel the poll (since we didn't add actual work)
        poll_handle.abort();
    }

    #[test]
    fn test_poll_request_creation() {
        let request = PollTaskRequest::new(
            "orders-queue",
            "production",
            "worker-123",
            Duration::from_secs(60),
        );

        assert_eq!(request.task_queue, "orders-queue");
        assert_eq!(request.namespace, "production");
        assert_eq!(request.identity, "worker-123");
        assert_eq!(request.poll_timeout, Duration::from_secs(60));
    }
}
