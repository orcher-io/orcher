//! A worker's permit goes back to the engine that handed its activation out,
//! whichever engine the activation is completed on.
//!
//! An engine takes a permit from the worker when it hands an activation out,
//! and returns it when the activation is completed. With several engines the
//! completion can be applied on another one: the run's owner, when the poll
//! that claimed it ran elsewhere (a sweep poll, or a run put back in a queue
//! there), or any engine a balancer sends the call to. That engine held no
//! permit, and the one that did returned it only when the claim expired: at
//! ten workflows a second every worker's permits on an engine were used up
//! within minutes, and it handed out nothing more until they expired. The
//! engine that applies the completion now says so, and the one holding the
//! permit returns it.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test permits_returned_across_engines -- --ignored --test-threads=1
//! ```

use std::sync::Arc;
use std::time::{Duration, Instant};

use orcher_core::engine::dispatch::{PollingManager, TaskPollingManager};
use orcher_core::engine::queues::outbox::OutboxQueue;
use orcher_core::engine::WorkflowCoordinator;
use orcher_core::events::EventBus;
use orcher_core::grpc::services::{ExecutionService, WorkflowService};
use orcher_core::workflows::{
    ChildWorkflowManager, CommandProcessor, JournalService, WorkflowExecutionService,
};
use orcher_events::bus::EventBusConfig;
use orcher_proto::orcher::v1::execution_service_server::ExecutionService as ExecutionServiceTrait;
use orcher_proto::orcher::v1::workflow_service_server::WorkflowService as WorkflowServiceTrait;
use orcher_proto::orcher::v1::{
    command, Command, CommandType, CompleteWorkflowCommandAttributes,
    CompleteWorkflowExecutionRequest, PollWorkflowExecutionRequest, PollWorkflowExecutionResponse,
    ReleaseWorkflowExecutionRequest, StartWorkflowRequest,
};
use orcher_proto::prost_types;
use orcher_storage::repositories::domains::{
    child_workflow::ChildWorkflowRepository, coordination::OutboxRepository,
    journal::JournalRepository, task_execution::TaskExecutionRepository,
    workflow_execution::WorkflowExecutionRepository,
};
use orcher_storage::repositories::{ExecutionLogRepository, PostgresExecutionLogRepository};
use orcher_storage::sharding::work_signals::WorkSignals;
use sqlx::PgPool;
use tonic::Request;
use uuid::Uuid;

const NAMESPACE: &str = "default";
const WORKER: &str = "permits-across-engines-worker";
/// Far under the claim timeout, after which the permit came back anyway.
const RETURNED_WITHIN: Duration = Duration::from_secs(2);

async fn pool() -> PgPool {
    let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
        "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
    });
    let pool = PgPool::connect(&url)
        .await
        .expect("connect to the test database");
    static MIGRATED: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();
    MIGRATED
        .get_or_init(|| async {
            orcher_storage::setup::run_migrations(&pool)
                .await
                .expect("apply migrations");
        })
        .await;
    pool
}

/// One engine of a deployment: its own services, permits and signals.
struct Engine {
    pool: PgPool,
    task_queue: String,
    workflows: Arc<WorkflowService>,
    execution: ExecutionService,
}

impl Engine {
    async fn new(pool: PgPool, task_queue: &str, returns_permits: bool) -> Self {
        let task_queue = task_queue.to_string();
        let journal_repo = Arc::new(JournalRepository::new(pool.clone()));
        let journal_service = Arc::new(JournalService::new(journal_repo.clone()));
        let runs = Arc::new(WorkflowExecutionRepository::new(pool.clone()));
        // Each engine its own signals, listening on the one database, as
        // engines in a deployment do on each of theirs.
        let signals = Arc::new(WorkSignals::single(pool.clone(), Duration::from_secs(60)));
        runs.set_work_signals(signals.clone());
        let outbox_queue = Arc::new(OutboxQueue::new(Arc::new(OutboxRepository::new(Arc::new(
            pool.clone(),
        )))));
        let event_bus = EventBus::new(EventBusConfig::default());
        let execution_log_repo = Arc::new(PostgresExecutionLogRepository::new(pool.clone()));
        let task_execution_repo = Arc::new(TaskExecutionRepository::new(pool.clone()));
        let polling = Arc::new(PollingManager::new(runs.clone(), journal_repo.clone(), 300));
        let starts = Arc::new(
            WorkflowExecutionService::new(
                runs.clone(),
                journal_service.clone(),
                outbox_queue.clone(),
                event_bus.clone(),
                pool.clone(),
            )
            .with_polling_manager(polling.clone()),
        );
        let command_processor = CommandProcessor::new(
            journal_service.clone(),
            Arc::new(ChildWorkflowManager::new(
                Arc::new(ChildWorkflowRepository::new(pool.clone())),
                journal_service,
                starts.clone(),
            )),
            event_bus,
            execution_log_repo.clone(),
            task_execution_repo.clone(),
            runs.clone(),
            Arc::new(pool.clone()),
        )
        .with_coordinator(Arc::new(
            WorkflowCoordinator::new(
                Arc::new(pool.clone()),
                orcher_core::engine::CoordinatorConfig::default(),
            )
            .await
            .expect("create coordinator"),
        ))
        .with_polling_manager(polling.clone());
        let workflows = Arc::new(WorkflowService::new(starts, runs.clone()));
        // The waiter and the completion path share one notifier, as the
        // engine wires them.
        let execution = ExecutionService::new(
            Arc::new(command_processor),
            polling,
            execution_log_repo as Arc<dyn ExecutionLogRepository>,
            journal_repo,
            runs.clone(),
            task_execution_repo,
            pool.clone(),
        )
        .with_task_polling_manager(Arc::new(TaskPollingManager::new(outbox_queue)))
        .with_workflow_completion_notifier(workflows.completion_notifier());
        if returns_permits {
            signals.on_permit_returned(execution.return_permits_completed_elsewhere());
        }
        signals.start();
        Self {
            pool,
            task_queue,
            workflows,
            execution,
        }
    }

    async fn start(&self) -> String {
        let response = self
            .workflows
            .start_workflow(Request::new(StartWorkflowRequest {
                workflow_id: format!("wf-{}", Uuid::new_v4().simple()),
                workflow_type: "orders".to_string(),
                task_queue: self.task_queue.clone(),
                namespace: NAMESPACE.to_string(),
                ..Default::default()
            }))
            .await
            .expect("start the workflow")
            .into_inner();
        response.execution_id
    }

    /// Hand the run's activation out to the worker, taking one of its permits
    /// here.
    async fn hand_out(&self, execution_id: &str) -> PollWorkflowExecutionResponse {
        let activation = self
            .execution
            .poll_workflow_execution(Request::new(PollWorkflowExecutionRequest {
                task_queue: self.task_queue.clone(),
                namespace: NAMESPACE.to_string(),
                identity: WORKER.to_string(),
                poll_timeout: Some(prost_types::Duration {
                    seconds: 10,
                    nanos: 0,
                }),
                ..Default::default()
            }))
            .await
            .expect("poll for the workflow")
            .into_inner();
        assert_eq!(activation.execution_id, execution_id);
        activation
    }

    /// Complete the activation here, ending the workflow.
    async fn complete(&self, activation: &PollWorkflowExecutionResponse) {
        self.execution
            .complete_workflow_execution(Request::new(CompleteWorkflowExecutionRequest {
                workflow_id: activation.workflow_id.clone(),
                execution_id: activation.execution_id.clone(),
                namespace: NAMESPACE.to_string(),
                identity: WORKER.to_string(),
                stream_entry_id: activation.stream_entry_id.clone(),
                commands: vec![Command {
                    command_type: CommandType::CompleteWorkflow as i32,
                    attributes: Some(command::Attributes::CompleteWorkflow(
                        CompleteWorkflowCommandAttributes {
                            result: br#"{"ok":true}"#.to_vec(),
                        },
                    )),
                }],
                ..Default::default()
            }))
            .await
            .expect("complete the activation");
    }

    /// Hand the activation back here, as a worker that cannot run it does.
    async fn hand_back(&self, activation: &PollWorkflowExecutionResponse) {
        self.execution
            .release_workflow_execution(Request::new(ReleaseWorkflowExecutionRequest {
                workflow_id: activation.workflow_id.clone(),
                execution_id: activation.execution_id.clone(),
                namespace: NAMESPACE.to_string(),
                identity: WORKER.to_string(),
                task_token: activation.stream_entry_id.clone().into_bytes(),
                ..Default::default()
            }))
            .await
            .expect("hand the activation back");
    }

    /// The worker's permits held here.
    fn held(&self) -> usize {
        self.execution
            .capacity_registry()
            .workers(None, &self.task_queue, NAMESPACE)
            .iter()
            .map(|permits| permits.used())
            .sum()
    }

    async fn cleanup(&self) {
        for q in [
            "DELETE FROM workflow_execution_journal WHERE execution_id IN \
             (SELECT execution_id FROM workflow_executions WHERE task_queue = $1)",
            "DELETE FROM workflow_execution_logs WHERE execution_id IN \
             (SELECT execution_id FROM workflow_executions WHERE task_queue = $1)",
            "DELETE FROM execution_log WHERE workflow_id IN \
             (SELECT id FROM workflow_executions WHERE task_queue = $1)",
            "DELETE FROM outbox_queue WHERE workflow_id IN \
             (SELECT id FROM workflow_executions WHERE task_queue = $1)",
            "DELETE FROM workflow_executions WHERE task_queue = $1",
        ] {
            let _ = sqlx::query(q)
                .bind(&self.task_queue)
                .execute(&self.pool)
                .await;
        }
    }
}

/// Wait until `engine` holds no permit, and say how long that took; `None`
/// when it still held one after `within`.
async fn returned(engine: &Engine, within: Duration) -> Option<Duration> {
    let since = Instant::now();
    while since.elapsed() < within {
        if engine.held() == 0 {
            return Some(since.elapsed());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    None
}

/// Engine A hands the activation out and B applies its completion: B holds
/// no permit for it, says so, and A returns the worker's permit at once.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_permit_comes_back_to_the_engine_that_handed_the_activation_out() {
    let pool = pool().await;
    let task_queue = format!("permits-across-{}", Uuid::new_v4().simple());
    let a = Engine::new(pool.clone(), &task_queue, true).await;
    let b = Engine::new(pool, &task_queue, true).await;
    // Both engines listening before anything is announced.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let execution_id = a.start().await;
    let activation = a.hand_out(&execution_id).await;
    assert_eq!(a.held(), 1, "handing the activation out took a permit on A");

    b.complete(&activation).await;
    let took = returned(&a, RETURNED_WITHIN).await;
    a.cleanup().await;
    assert!(
        took.is_some(),
        "A still held the worker's permit {RETURNED_WITHIN:?} later"
    );
    assert_eq!(b.held(), 0, "B took no permit and returned none");
}

/// Without the announcement heard, the permit stays where it was taken: the
/// case above passes because of it, not because of the completion alone.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn without_hearing_of_it_the_engine_keeps_the_permit() {
    let pool = pool().await;
    let task_queue = format!("permits-kept-{}", Uuid::new_v4().simple());
    let a = Engine::new(pool.clone(), &task_queue, false).await;
    let b = Engine::new(pool, &task_queue, true).await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    let execution_id = a.start().await;
    let activation = a.hand_out(&execution_id).await;
    b.complete(&activation).await;
    let took = returned(&a, Duration::from_secs(1)).await;
    a.cleanup().await;
    assert_eq!(took, None, "A returned the permit without hearing of it");
    assert_eq!(a.held(), 1);
}

/// An activation handed back, rather than completed, on another engine than
/// the one that handed it out: its permit comes back the same way.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_permit_comes_back_when_the_activation_is_handed_back_elsewhere() {
    let pool = pool().await;
    let task_queue = format!("permits-handed-back-{}", Uuid::new_v4().simple());
    let a = Engine::new(pool.clone(), &task_queue, true).await;
    let b = Engine::new(pool, &task_queue, true).await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    let execution_id = a.start().await;
    let activation = a.hand_out(&execution_id).await;
    assert_eq!(a.held(), 1, "handing the activation out took a permit on A");

    b.hand_back(&activation).await;
    let took = returned(&a, RETURNED_WITHIN).await;
    a.cleanup().await;
    assert!(
        took.is_some(),
        "A still held the worker's permit {RETURNED_WITHIN:?} later"
    );
}
