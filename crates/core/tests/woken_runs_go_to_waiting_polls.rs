//! A run woken by its task's completion goes straight to a poll waiting for
//! it (orcher-io/orcher#276): its claim is released and the run claimed for
//! that poll in one transaction, so no other claim takes it meanwhile, and
//! nothing is queued for the other polls. With no poll waiting, it is
//! released and its database marked, and the next poll's scan takes it: it is
//! not queued for a claim by id as well, which a scan most often beat.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test woken_runs_go_to_waiting_polls -- --ignored --test-threads=1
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
    command, Command, CommandType, CompleteTaskExecutionRequest, CompleteWorkflowExecutionRequest,
    PollTaskExecutionRequest, PollWorkflowExecutionRequest, PollWorkflowExecutionResponse,
    ScheduleTaskCommandAttributes,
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
const WORKER: &str = "handoff-worker";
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

/// An engine serving its execution service over gRPC, a worker's client to
/// it, and its polling manager.
async fn engine(pool: &PgPool) -> (ExecutionServiceClient<Channel>, Arc<PollingManager>) {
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
        polling_manager.clone(),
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
    (ExecutionServiceClient::new(channel), polling_manager)
}

/// A running workflow, unclaimed, on a queue of its own.
async fn workflow(pool: &PgPool) -> (Uuid, String, String) {
    let id = Uuid::new_v4();
    let execution_id = Uuid::new_v4().to_string();
    let queue = format!("woken-runs-handed-{}", id.simple());
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_version, namespace,
            task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps
        )
        VALUES ($1, $2, $1, 'woken-runs-handed', '1.0.0', $3, $4, 'running',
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

/// The task of the workflow's first activation, completed.
async fn complete_task(client: &mut ExecutionServiceClient<Channel>, token: Vec<u8>) {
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
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_poll_waiting_when_the_task_completes_is_handed_the_run() {
    let pool = pool().await;
    let (mut client, polling) = engine(&pool).await;
    let (id, execution_id, queue) = workflow(&pool).await;
    let token = started_task(&mut client, &queue, "charge_0").await;

    let waiting = {
        let (mut client, queue) = (client.clone(), queue.clone());
        tokio::spawn(async move { poll_workflow(&mut client, &queue, 20).await })
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !polling.poll_waits_for_a_run(None, &queue, NAMESPACE) {
        assert!(
            std::time::Instant::now() < deadline,
            "the poll never waited"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    complete_task(&mut client, token).await;
    let handed = tokio::time::timeout(std::time::Duration::from_secs(10), waiting)
        .await
        .expect("the waiting poll answers")
        .expect("the poll");
    assert_eq!(
        handed.execution_id, execution_id,
        "the waiting poll is handed the woken run"
    );
    assert_eq!(
        polling.try_pop_continuation(&queue, NAMESPACE, ""),
        None,
        "nothing is queued for other polls: the run went to the one waiting"
    );
    let claimed_by: Option<String> =
        sqlx::query_scalar("SELECT claimed_by FROM workflow_executions WHERE id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .expect("read the run");
    assert_eq!(claimed_by.as_deref(), Some(WORKER), "claimed for the poll");

    cleanup(&pool, id).await;
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn with_no_poll_waiting_the_run_is_left_to_the_scan() {
    let pool = pool().await;
    let (mut client, polling) = engine(&pool).await;
    let (id, execution_id, queue) = workflow(&pool).await;
    let token = started_task(&mut client, &queue, "charge_0").await;
    assert!(!polling.poll_waits_for_a_run(None, &queue, NAMESPACE));

    complete_task(&mut client, token).await;
    assert_eq!(
        polling.try_pop_continuation(&queue, NAMESPACE, WORKER),
        None,
        "nothing is queued for a claim by id beside the scan"
    );
    let claimed_by: Option<String> =
        sqlx::query_scalar("SELECT claimed_by FROM workflow_executions WHERE id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .expect("read the run");
    assert_eq!(claimed_by, None, "the run is released for any claim");
    let next = poll_workflow(&mut client, &queue, 5).await;
    assert_eq!(
        next.execution_id, execution_id,
        "and the next poll's scan takes it"
    );

    cleanup(&pool, id).await;
}
