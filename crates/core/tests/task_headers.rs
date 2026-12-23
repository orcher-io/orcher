//! A header a workflow sets on a task reaches the worker that runs it.
//!
//! `ScheduleTaskCommandAttributes.headers` is kept with the task and handed
//! out in `PollTaskExecutionResponse.headers`, whether the task is polled or
//! returned eagerly with the activation that scheduled it. Values are bytes,
//! and come back exactly as they were sent.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test task_headers -- --ignored --test-threads=1
//! ```

use std::collections::HashMap;
use std::sync::Arc;

use orcher_core::engine::dispatch::{PollingManager, TaskPollingManager};
use orcher_core::engine::queues::outbox::OutboxQueue;
use orcher_core::engine::WorkflowCoordinator;
use orcher_core::events::EventBus;
use orcher_core::grpc::services::ExecutionService;
use orcher_core::workflows::{
    ChildWorkflowManager, CommandProcessor, JournalService, RunStart, RunTimeouts,
    WorkflowExecutionService,
};
use orcher_events::bus::EventBusConfig;
use orcher_proto::orcher::v1::execution_service_server::ExecutionService as ExecutionServiceTrait;
use orcher_proto::orcher::v1::{
    command, Command, CommandType, CompleteWorkflowExecutionRequest, PollTaskExecutionRequest,
    PollTaskExecutionResponse, PollWorkflowExecutionRequest, PollWorkflowExecutionResponse,
    ScheduleTaskCommandAttributes,
};
use orcher_storage::repositories::domains::{
    child_workflow::ChildWorkflowRepository, coordination::OutboxRepository,
    journal::JournalRepository, task_execution::TaskExecutionRepository,
    workflow_execution::WorkflowExecutionRepository,
};
use orcher_storage::repositories::{ExecutionLogRepository, PostgresExecutionLogRepository};
use orcher_storage::schema::types::execution::WorkflowExecution;
use sqlx::PgPool;
use tonic::Request;
use uuid::Uuid;

const NAMESPACE: &str = "default";
const WORKER: &str = "task-headers-worker";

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

struct Engine {
    starts: WorkflowExecutionService,
    execution: ExecutionService,
}

async fn engine(pool: &PgPool) -> Engine {
    let journal_repo = Arc::new(JournalRepository::new(pool.clone()));
    let journal_service = Arc::new(JournalService::new(journal_repo.clone()));
    let exec_repo = Arc::new(WorkflowExecutionRepository::new(pool.clone()));
    let outbox_queue = Arc::new(OutboxQueue::new(Arc::new(OutboxRepository::new(Arc::new(
        pool.clone(),
    )))));
    let event_bus = EventBus::new(EventBusConfig::default());
    let execution_log_repo = Arc::new(PostgresExecutionLogRepository::new(pool.clone()));
    let task_execution_repo = Arc::new(TaskExecutionRepository::new(pool.clone()));
    let polling_manager = Arc::new(PollingManager::new(
        exec_repo.clone(),
        journal_repo.clone(),
        300,
    ));
    let starts = WorkflowExecutionService::new(
        exec_repo.clone(),
        journal_service.clone(),
        outbox_queue.clone(),
        event_bus.clone(),
        pool.clone(),
    )
    .with_polling_manager(polling_manager.clone());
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
    let execution = ExecutionService::new(
        Arc::new(command_processor),
        polling_manager,
        execution_log_repo as Arc<dyn ExecutionLogRepository>,
        journal_repo.clone(),
        exec_repo.clone(),
        task_execution_repo.clone(),
        pool.clone(),
    )
    .with_task_polling_manager(Arc::new(TaskPollingManager::new(outbox_queue)));
    Engine { starts, execution }
}

async fn activation(engine: &Engine, task_queue: &str) -> PollWorkflowExecutionResponse {
    let activation = engine
        .execution
        .poll_workflow_execution(Request::new(PollWorkflowExecutionRequest {
            task_queue: task_queue.to_string(),
            namespace: NAMESPACE.to_string(),
            identity: WORKER.to_string(),
            poll_timeout: Some(orcher_proto::prost_types::Duration {
                seconds: 10,
                nanos: 0,
            }),
            ..Default::default()
        }))
        .await
        .expect("poll for the workflow")
        .into_inner();
    assert!(
        !activation.execution_id.is_empty(),
        "the workflow was not handed out"
    );
    activation
}

async fn start(
    engine: &Engine,
    task_queue: &str,
    workflow_id: Option<String>,
) -> WorkflowExecution {
    engine
        .starts
        .start_workflow(
            RunStart {
                workflow_name: "orders".to_string(),
                workflow_version: "1.0".to_string(),
                namespace: NAMESPACE.to_string(),
                task_queue: task_queue.to_string(),
                input: serde_json::Value::Null,
                workflow_id,
                labels: None,
                max_retries: None,
                retry_policy: None,
                timeouts: RunTimeouts::default(),
                annotations: None,
                start_delay: None,
                request_id: None,
                priority: 0,
                fairness: Default::default(),
            },
            None,
            None,
        )
        .await
        .expect("start a run")
}

async fn cleanup(pool: &PgPool, task_queue: &str) {
    for q in [
        "DELETE FROM workflow_execution_journal WHERE execution_id IN \
         (SELECT execution_id FROM workflow_executions WHERE task_queue = $1)",
        "DELETE FROM workflow_execution_logs WHERE execution_id IN \
         (SELECT execution_id FROM workflow_executions WHERE task_queue = $1)",
        "DELETE FROM execution_log WHERE workflow_id IN \
         (SELECT id FROM workflow_executions WHERE task_queue = $1)",
        "DELETE FROM outbox_queue WHERE workflow_id IN \
         (SELECT id FROM workflow_executions WHERE task_queue = $1)",
        "DELETE FROM task_executions WHERE workflow_id IN \
         (SELECT id FROM workflow_executions WHERE task_queue = $1)",
        "DELETE FROM workflow_executions WHERE task_queue = $1",
    ] {
        let _ = sqlx::query(q).bind(task_queue).execute(pool).await;
    }
}

fn schedule(task_id: &str, task_queue: &str, headers: &HashMap<String, Vec<u8>>) -> Command {
    Command {
        command_type: CommandType::ScheduleTask as i32,
        attributes: Some(command::Attributes::ScheduleTask(
            ScheduleTaskCommandAttributes {
                task_id: task_id.to_string(),
                task_type: "charge".to_string(),
                task_queue: task_queue.to_string(),
                input: b"null".to_vec(),
                headers: headers.clone(),
                ..Default::default()
            },
        )),
    }
}

/// Answers `activation` with `commands`, from a worker that takes tasks back
/// eagerly; the tasks returned with the answer.
async fn answer(
    engine: &Engine,
    activation: &PollWorkflowExecutionResponse,
    commands: Vec<Command>,
) -> Vec<PollTaskExecutionResponse> {
    engine
        .execution
        .complete_workflow_execution(Request::new(CompleteWorkflowExecutionRequest {
            workflow_id: activation.workflow_id.clone(),
            execution_id: activation.execution_id.clone(),
            namespace: NAMESPACE.to_string(),
            identity: WORKER.to_string(),
            stream_entry_id: activation.stream_entry_id.clone(),
            commands,
            // Room for every task, so those on the workflow's queue come back.
            eager_task_slots: 100,
            ..Default::default()
        }))
        .await
        .expect("answer the activation")
        .into_inner()
        .eager_tasks
}

async fn polled_task(engine: &Engine, task_queue: &str) -> PollTaskExecutionResponse {
    // A poll that claims a dispatch whose task was already taken answers with
    // nothing, and the worker polls again.
    for _ in 0..5 {
        let task = engine
            .execution
            .poll_task_execution(Request::new(PollTaskExecutionRequest {
                task_queue: task_queue.to_string(),
                namespace: NAMESPACE.to_string(),
                identity: WORKER.to_string(),
                poll_timeout: Some(orcher_proto::prost_types::Duration {
                    seconds: 10,
                    nanos: 0,
                }),
                ..Default::default()
            }))
            .await
            .expect("poll for a task")
            .into_inner();
        if !task.task_token.is_empty() {
            return task;
        }
    }
    panic!("no task was handed out on {task_queue}");
}

fn headers() -> HashMap<String, Vec<u8>> {
    HashMap::from([
        ("trace-id".to_string(), b"\"abc123\"".to_vec()),
        ("binary".to_string(), vec![0, 159, 255]),
    ])
}

/// A polled task and an eagerly returned one both carry their headers; a
/// task scheduled without any carries none.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_task_is_handed_the_headers_its_workflow_set() {
    let pool = pool().await;
    let engine = engine(&pool).await;
    let task_queue = format!("task-headers-{}", Uuid::new_v4().simple());
    let session_queue = format!("{task_queue}__session__{WORKER}");

    start(&engine, &task_queue, None).await;
    let activation = activation(&engine, &task_queue).await;
    let eager = answer(
        &engine,
        &activation,
        vec![
            schedule("charge_0", &task_queue, &headers()),
            schedule("charge_1", &session_queue, &headers()),
            schedule("charge_2", &session_queue, &HashMap::new()),
        ],
    )
    .await;

    assert_eq!(
        eager.iter().map(|t| t.task_id.as_str()).collect::<Vec<_>>(),
        ["charge_0"],
        "the task on the workflow's own queue was not returned eagerly"
    );
    assert_eq!(eager[0].headers, headers(), "an eagerly returned task");

    let mut polled = [
        polled_task(&engine, &session_queue).await,
        polled_task(&engine, &session_queue).await,
    ];
    polled.sort_by(|a, b| a.task_id.cmp(&b.task_id));
    assert_eq!(polled[0].task_id, "charge_1");
    assert_eq!(polled[0].headers, headers(), "a polled task");
    assert_eq!(polled[1].task_id, "charge_2");
    assert!(
        polled[1].headers.is_empty(),
        "a task scheduled without headers"
    );

    cleanup(&pool, &task_queue).await;
}
