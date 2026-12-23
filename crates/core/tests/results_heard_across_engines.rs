//! A client waiting on a run's result through one engine is answered when
//! another engine ends the run, not at its waiter's next look (#280).
//!
//! The engine that applies a run's final completion answers the waiters in
//! its own memory. A client usually waits through another engine, which
//! read the run again only every 3 s, so with several engines most results
//! came about 3 s late. The ending engine now announces the end through the
//! database notifications every engine listens to.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test results_heard_across_engines -- --ignored --test-threads=1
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
use orcher_proto::orcher::v1::get_workflow_result_response::Outcome;
use orcher_proto::orcher::v1::workflow_service_server::WorkflowService as WorkflowServiceTrait;
use orcher_proto::orcher::v1::{
    command, Command, CommandType, CompleteWorkflowCommandAttributes,
    CompleteWorkflowExecutionRequest, GetWorkflowResultRequest, PollWorkflowExecutionRequest,
    StartWorkflowRequest,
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
const WORKER: &str = "results-across-engines-worker";
/// Well under the 3 s a waiter took to look at the run again.
/// A JSON result, stored and returned as it is.
const RESULT: &[u8] = br#"{"ok":true}"#;
const ANSWERED_WITHIN: Duration = Duration::from_millis(1500);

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

/// One engine of a deployment: its own services, waiters and signals.
struct Engine {
    pool: PgPool,
    task_queue: String,
    workflows: Arc<WorkflowService>,
    execution: ExecutionService,
}

impl Engine {
    async fn new(pool: PgPool, task_queue: &str, heard_across_engines: bool) -> Self {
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
        if heard_across_engines {
            signals.on_run_ended(workflows.answer_runs_ended_elsewhere());
        }
        signals.start();
        Self {
            pool,
            task_queue,
            workflows,
            execution,
        }
    }

    async fn start(&self) -> (String, String) {
        let workflow_id = format!("wf-{}", Uuid::new_v4().simple());
        let response = self
            .workflows
            .start_workflow(Request::new(StartWorkflowRequest {
                workflow_id: workflow_id.clone(),
                workflow_type: "orders".to_string(),
                task_queue: self.task_queue.clone(),
                namespace: NAMESPACE.to_string(),
                ..Default::default()
            }))
            .await
            .expect("start the workflow")
            .into_inner();
        (workflow_id, response.execution_id)
    }

    /// Take the run's activation and complete the workflow with `result`.
    async fn complete(&self, execution_id: &str, result: &[u8]) {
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
                            result: result.to_vec(),
                        },
                    )),
                }],
                ..Default::default()
            }))
            .await
            .expect("complete the activation");
    }

    /// Wait on the workflow's result through this engine, in the background,
    /// and return once the wait has begun.
    async fn wait_for_result(
        &self,
        workflow_id: &str,
        execution_id: &str,
    ) -> tokio::task::JoinHandle<Instant> {
        let workflows = self.workflows.clone();
        let request = GetWorkflowResultRequest {
            workflow_id: workflow_id.to_string(),
            namespace: NAMESPACE.to_string(),
            timeout: Some(prost_types::Duration {
                seconds: 30,
                nanos: 0,
            }),
            ..Default::default()
        };
        let waiter = tokio::spawn(async move {
            let response = workflows
                .get_workflow_result(Request::new(request))
                .await
                .expect("wait on the result")
                .into_inner();
            match response.outcome {
                Some(Outcome::Result(result)) => assert_eq!(result, RESULT.to_vec()),
                other => panic!("the client was answered with {other:?}"),
            }
            Instant::now()
        });
        let notifier = self.workflows.completion_notifier();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !notifier.has_waiters(execution_id) {
            assert!(Instant::now() < deadline, "no client came to wait");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        waiter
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

/// The run ends on engine A while its client waits on engine B: B hears of
/// it from A and answers the client at once.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_client_waiting_on_another_engine_is_answered_when_the_run_ends() {
    let pool = pool().await;
    let task_queue = format!("results-across-{}", Uuid::new_v4().simple());
    let a = Engine::new(pool.clone(), &task_queue, true).await;
    let b = Engine::new(pool, &task_queue, true).await;
    // Both engines listening before anything is announced.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let (workflow_id, execution_id) = b.start().await;
    let waiter = b.wait_for_result(&workflow_id, &execution_id).await;

    a.complete(&execution_id, RESULT).await;
    let ended = Instant::now();
    let answered = tokio::time::timeout(Duration::from_secs(10), waiter)
        .await
        .expect("the client was never answered")
        .expect("the waiter");
    let took = answered.saturating_duration_since(ended);
    a.cleanup().await;
    assert!(
        took < ANSWERED_WITHIN,
        "the client on the other engine was answered {took:?} after the run ended"
    );
}
