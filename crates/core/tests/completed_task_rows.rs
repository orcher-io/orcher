//! A completed task's execution log row, for a run that replays from its
//! journal, is written in a batch after its completion is acknowledged
//! (orcher-io/orcher#186). Should that batch be lost, as with an engine that
//! crashed before writing it, the workflow's completion restores the row from
//! the task's `StepCompleted` entry before it counts the run's steps.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test completed_task_rows -- --ignored --test-threads=1
//! ```

use std::sync::Arc;

use orcher_core::engine::dispatch::{PollingManager, TaskPollingManager};
use orcher_core::engine::queues::outbox::OutboxQueue;
use orcher_core::engine::WorkflowCoordinator;
use orcher_core::events::EventBus;
use orcher_core::grpc::services::ExecutionService;
use orcher_core::workflows::{
    ChildWorkflowManager, CommandProcessor, JournalService, WorkflowExecutionService,
};
use orcher_events::bus::EventBusConfig;
use orcher_proto::orcher::v1::execution_service_client::ExecutionServiceClient;
use orcher_proto::orcher::v1::execution_service_server::ExecutionServiceServer;
use orcher_proto::orcher::v1::{
    command, Command, CommandType, CompleteTaskExecutionRequest, CompleteWorkflowCommandAttributes,
    CompleteWorkflowExecutionRequest, PollTaskExecutionRequest, PollWorkflowExecutionRequest,
    PollWorkflowExecutionResponse, ScheduleTaskCommandAttributes,
};
use orcher_storage::repositories::domains::{
    child_workflow::ChildWorkflowRepository, coordination::OutboxRepository,
    journal::JournalRepository, task_execution::TaskExecutionRepository,
    workflow_execution::WorkflowExecutionRepository,
};
use orcher_storage::repositories::{ExecutionLogRepository, PostgresExecutionLogRepository};
use sqlx::PgPool;
use tonic::transport::Channel;
use tonic::Request;
use uuid::Uuid;

const NAMESPACE: &str = "default";
const WORKER: &str = "rows-worker";
const CLAIM_TIMEOUT_SECS: i64 = 300;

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

/// An engine serving its execution service over gRPC, and a worker's client
/// to it.
async fn engine(pool: &PgPool) -> ExecutionServiceClient<Channel> {
    let journal_repo = Arc::new(JournalRepository::new(pool.clone()));
    let journal_service = Arc::new(JournalService::new(journal_repo.clone()));
    let exec_repo = Arc::new(WorkflowExecutionRepository::new(pool.clone()));
    let task_execution_repo = Arc::new(TaskExecutionRepository::new(pool.clone()));
    let outbox_queue = Arc::new(OutboxQueue::new(Arc::new(OutboxRepository::new(Arc::new(
        pool.clone(),
    )))));
    let event_bus = EventBus::new(EventBusConfig::default());
    let execution_log_repo = Arc::new(PostgresExecutionLogRepository::new(pool.clone()));
    let child_workflow_manager = Arc::new(ChildWorkflowManager::new(
        Arc::new(ChildWorkflowRepository::new(pool.clone())),
        journal_service.clone(),
        Arc::new(WorkflowExecutionService::new(
            exec_repo.clone(),
            journal_service.clone(),
            outbox_queue.clone(),
            event_bus.clone(),
            pool.clone(),
        )),
    ));
    let polling_manager = Arc::new(PollingManager::new(
        exec_repo.clone(),
        journal_repo.clone(),
        CLAIM_TIMEOUT_SECS,
    ));
    let coordinator = Arc::new(
        WorkflowCoordinator::new(
            Arc::new(pool.clone()),
            orcher_core::engine::CoordinatorConfig::default(),
        )
        .await
        .expect("create coordinator"),
    );
    let command_processor = CommandProcessor::new(
        journal_service,
        child_workflow_manager,
        event_bus,
        execution_log_repo.clone(),
        task_execution_repo.clone(),
        exec_repo.clone(),
        Arc::new(pool.clone()),
    )
    .with_coordinator(coordinator)
    .with_polling_manager(polling_manager.clone());
    let service = ExecutionService::new(
        Arc::new(command_processor),
        polling_manager,
        execution_log_repo as Arc<dyn ExecutionLogRepository>,
        journal_repo,
        exec_repo,
        task_execution_repo,
        pool.clone(),
    )
    .with_task_polling_manager(Arc::new(TaskPollingManager::new(outbox_queue)));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a local port");
    let address = listener.local_addr().unwrap();
    let incoming = tonic::transport::server::TcpIncoming::from_listener(listener, true, None)
        .expect("incoming");
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(ExecutionServiceServer::new(service))
            .serve_with_incoming(incoming)
            .await
            .expect("engine server");
    });

    let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .expect("connect to the engine");
    ExecutionServiceClient::new(channel)
}

/// A running workflow, unclaimed, on a queue of its own.
async fn workflow(pool: &PgPool) -> (Uuid, String, String) {
    let id = Uuid::new_v4();
    let execution_id = Uuid::new_v4().to_string();
    let queue = format!("completed-task-rows-{}", id.simple());
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_version, namespace,
            task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps
        )
        VALUES ($1, $2, $1, 'completed-task-rows', '1.0.0', $3, $4, 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0)
        "#,
    )
    .bind(id)
    .bind(&execution_id)
    .bind(NAMESPACE)
    .bind(&queue)
    .execute(pool)
    .await
    .expect("insert workflow");
    (id, execution_id, queue)
}

async fn poll_workflow(
    client: &mut ExecutionServiceClient<Channel>,
    queue: &str,
    wait_secs: i64,
) -> PollWorkflowExecutionResponse {
    client
        .poll_workflow_execution(Request::new(PollWorkflowExecutionRequest {
            task_queue: queue.to_string(),
            namespace: NAMESPACE.to_string(),
            identity: WORKER.to_string(),
            poll_timeout: Some(orcher_proto::prost_types::Duration {
                seconds: wait_secs,
                nanos: 0,
            }),
            ..Default::default()
        }))
        .await
        .expect("poll for the workflow")
        .into_inner()
}

fn schedule(task_id: &str, queue: &str) -> Command {
    Command {
        command_type: CommandType::ScheduleTask as i32,
        attributes: Some(command::Attributes::ScheduleTask(
            ScheduleTaskCommandAttributes {
                task_id: task_id.to_string(),
                task_type: "Charge".to_string(),
                task_queue: queue.to_string(),
                input: b"null".to_vec(),
                ..Default::default()
            },
        )),
    }
}

/// Run the workflow's first activation, which schedules `task_id`, and take
/// the task as its worker does. Returns the token the worker reports with.
async fn started_task(
    client: &mut ExecutionServiceClient<Channel>,
    queue: &str,
    task_id: &str,
) -> Vec<u8> {
    let first = poll_workflow(client, queue, 10).await;
    assert!(
        !first.execution_id.is_empty(),
        "the workflow was not handed out"
    );
    let eager = client
        .complete_workflow_execution(Request::new(CompleteWorkflowExecutionRequest {
            workflow_id: first.workflow_id.clone(),
            execution_id: first.execution_id.clone(),
            namespace: NAMESPACE.to_string(),
            identity: WORKER.to_string(),
            stream_entry_id: first.stream_entry_id.clone(),
            commands: vec![schedule(task_id, queue)],
            ..Default::default()
        }))
        .await
        .expect("complete the activation")
        .into_inner()
        .eager_tasks;
    if let Some(task) = eager.into_iter().next() {
        return task.task_token;
    }
    let task = client
        .poll_task_execution(Request::new(PollTaskExecutionRequest {
            task_queue: queue.to_string(),
            namespace: NAMESPACE.to_string(),
            identity: WORKER.to_string(),
            poll_timeout: Some(orcher_proto::prost_types::Duration {
                seconds: 5,
                nanos: 0,
            }),
            ..Default::default()
        }))
        .await
        .expect("poll for the task")
        .into_inner();
    assert!(!task.task_token.is_empty(), "the task was not handed out");
    task.task_token
}

async fn cleanup(pool: &PgPool, id: Uuid) {
    for sql in [
        "DELETE FROM execution_log WHERE workflow_id = $1",
        "DELETE FROM task_executions WHERE workflow_id = $1",
        "DELETE FROM outbox_queue WHERE workflow_id = $1",
        "DELETE FROM workflow_executions WHERE id = $1",
    ] {
        let _ = sqlx::query(sql).bind(id).execute(pool).await;
    }
    let _ = sqlx::query("DELETE FROM workflow_execution_journal WHERE workflow_id = $1")
        .bind(id.to_string())
        .execute(pool)
        .await;
}

/// The step's row as the run's step list shows it: its status and attempt.
async fn step_row(pool: &PgPool, id: Uuid, task_id: &str) -> Option<(String, i32)> {
    sqlx::query_as(
        "SELECT status::text, execution_attempt FROM execution_log \
         WHERE workflow_id = $1 AND step_name = $2",
    )
    .bind(id)
    .bind(task_id)
    .fetch_optional(pool)
    .await
    .expect("read the step")
}

/// The step counts the workflow's completion recorded on its row.
async fn step_counts(pool: &PgPool, id: Uuid) -> (i32, i32) {
    sqlx::query_as("SELECT total_steps, completed_steps FROM workflow_executions WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .expect("read the workflow")
}

/// Finish the workflow from its next activation.
async fn complete_workflow(client: &mut ExecutionServiceClient<Channel>, queue: &str) {
    let activation = poll_workflow(client, queue, 10).await;
    assert!(
        !activation.execution_id.is_empty(),
        "the workflow was not woken by its task's completion"
    );
    client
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
                        result: br#""done""#.to_vec(),
                    },
                )),
            }],
            ..Default::default()
        }))
        .await
        .expect("complete the workflow");
}

/// A run that replays from its journal: every run created now.
async fn journaled_workflow(pool: &PgPool) -> (Uuid, String) {
    let (id, _, queue) = workflow(pool).await;
    sqlx::query("UPDATE workflow_executions SET step_results_journaled = TRUE WHERE id = $1")
        .bind(id)
        .execute(pool)
        .await
        .expect("mark the run journaled");
    (id, queue)
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_completed_tasks_row_lost_before_it_was_written_is_restored_when_its_workflow_completes()
{
    let pool = pool().await;
    let mut client = engine(&pool).await;
    let (id, queue) = journaled_workflow(&pool).await;

    let token = started_task(&mut client, &queue, "charge_0").await;
    client
        .complete_task_execution(Request::new(CompleteTaskExecutionRequest {
            task_token: token,
            namespace: NAMESPACE.to_string(),
            identity: WORKER.to_string(),
            result: br#""charged""#.to_vec(),
            ..Default::default()
        }))
        .await
        .expect("complete the task");
    // As if the batch holding the row went down with its engine.
    sqlx::query("DELETE FROM execution_log WHERE workflow_id = $1")
        .bind(id)
        .execute(&pool)
        .await
        .expect("lose the row");

    complete_workflow(&mut client, &queue).await;

    assert_eq!(
        step_row(&pool, id, "charge_0").await,
        Some(("completed".to_string(), 1)),
        "the task's row is restored from its journal entry"
    );
    assert_eq!(step_counts(&pool, id).await, (1, 1), "and counted");

    cleanup(&pool, id).await;
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_row_that_was_written_is_kept_as_it_is_when_its_workflow_completes() {
    let pool = pool().await;
    let mut client = engine(&pool).await;
    let (id, queue) = journaled_workflow(&pool).await;

    let token = started_task(&mut client, &queue, "charge_0").await;
    client
        .complete_task_execution(Request::new(CompleteTaskExecutionRequest {
            task_token: token,
            namespace: NAMESPACE.to_string(),
            identity: WORKER.to_string(),
            result: br#""charged""#.to_vec(),
            ..Default::default()
        }))
        .await
        .expect("complete the task");
    let input: Option<serde_json::Value> = sqlx::query_scalar(
        "SELECT input FROM execution_log WHERE workflow_id = $1 AND step_name = 'charge_0'",
    )
    .bind(id)
    .fetch_one(&pool)
    .await
    .expect("the row is written");

    complete_workflow(&mut client, &queue).await;

    let kept: Option<serde_json::Value> = sqlx::query_scalar(
        "SELECT input FROM execution_log WHERE workflow_id = $1 AND step_name = 'charge_0'",
    )
    .bind(id)
    .fetch_one(&pool)
    .await
    .expect("read the row");
    assert_eq!(
        kept, input,
        "the written row, with its input, is not replaced"
    );
    assert_eq!(step_counts(&pool, id).await, (1, 1));

    cleanup(&pool, id).await;
}
