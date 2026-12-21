//! Run streams: a running task appends chunks to its run's streams, and a
//! client reads them from an offset while the run goes on. Offsets are dense
//! per stream, a resent append stores nothing twice, a read waiting on the
//! stream is woken by the next append, and once the run has ended its streams
//! take no more chunks and a read that has every chunk says the stream is
//! closed.
//!
//! Requires PostgreSQL. The schema is created by the engine's own migration
//! runner. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test run_streams -- --ignored --test-threads=1
//! ```

// Helpers return `tonic::Status`, the error the engine's gRPC services answer with.
#![allow(clippy::result_large_err)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use orcher_core::engine::dispatch::PollingManager;
use orcher_core::engine::queues::outbox::OutboxQueue;
use orcher_core::engine::WorkflowCoordinator;
use orcher_core::events::EventBus;
use orcher_core::grpc::services::{ExecutionService, WorkflowService};
use orcher_core::grpc::task_token::{self, NewTaskToken};
use orcher_core::workflows::{
    ChildWorkflowManager, CommandProcessor, JournalService, WorkflowExecutionService,
};
use orcher_events::bus::EventBusConfig;
use orcher_proto::orcher::v1::execution_service_server::ExecutionService as ExecutionServiceTrait;
use orcher_proto::orcher::v1::workflow_service_server::WorkflowService as WorkflowServiceTrait;
use orcher_proto::orcher::v1::{
    AppendRunStreamRequest, Payload, ReadRunStreamRequest, ReadRunStreamResponse, RunStreamAppend,
};
use orcher_storage::repositories::domains::{
    child_workflow::ChildWorkflowRepository, coordination::OutboxRepository,
    journal::JournalRepository, task_execution::TaskExecutionRepository,
    workflow_execution::WorkflowExecutionRepository,
};
use orcher_storage::repositories::{ExecutionLogRepository, PostgresExecutionLogRepository};
use sqlx::PgPool;
use tonic::{Code, Request};
use uuid::Uuid;

const NAMESPACE: &str = "default";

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
    executions: ExecutionService,
    workflows: WorkflowService,
}

async fn engine(pool: &PgPool) -> Engine {
    let journal_repo = Arc::new(JournalRepository::new(pool.clone()));
    let journal_service = Arc::new(JournalService::new(journal_repo.clone()));
    let exec_repo = Arc::new(WorkflowExecutionRepository::new(pool.clone()));
    let task_execution_repo = Arc::new(TaskExecutionRepository::new(pool.clone()));
    let outbox_queue = Arc::new(OutboxQueue::new(Arc::new(OutboxRepository::new(Arc::new(
        pool.clone(),
    )))));
    let event_bus = EventBus::new(EventBusConfig::default());
    let execution_log_repo = Arc::new(PostgresExecutionLogRepository::new(pool.clone()));
    let workflow_execution_service = Arc::new(WorkflowExecutionService::new(
        exec_repo.clone(),
        journal_service.clone(),
        outbox_queue,
        event_bus.clone(),
        pool.clone(),
    ));
    let child_workflow_manager = Arc::new(ChildWorkflowManager::new(
        Arc::new(ChildWorkflowRepository::new(pool.clone())),
        journal_service.clone(),
        workflow_execution_service.clone(),
    ));
    let polling_manager = Arc::new(PollingManager::new(
        exec_repo.clone(),
        journal_repo.clone(),
        300,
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
    let executions = ExecutionService::new(
        Arc::new(command_processor),
        polling_manager,
        execution_log_repo as Arc<dyn ExecutionLogRepository>,
        journal_repo,
        exec_repo.clone(),
        task_execution_repo,
        pool.clone(),
    );
    let workflows = WorkflowService::new(workflow_execution_service, exec_repo);
    Engine {
        executions,
        workflows,
    }
}

/// A running run, and a task of it running its first attempt.
struct Run {
    id: Uuid,
    execution_id: String,
    workflow_id: String,
    task_row: Uuid,
    token: String,
}

async fn running_task(pool: &PgPool) -> Run {
    let id = Uuid::new_v4();
    let execution_id = Uuid::new_v4().to_string();
    let workflow_id = format!("chat-{}", Uuid::new_v4().simple());
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_type, workflow_version,
            namespace, task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps
        )
        VALUES ($1, $2, $3, 'chat', 'chat', '1.0.0', $4, 'streams', 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0)
        "#,
    )
    .bind(id)
    .bind(&execution_id)
    .bind(&workflow_id)
    .bind(NAMESPACE)
    .execute(pool)
    .await
    .expect("insert run");

    let token = task_token::encode(&NewTaskToken {
        workflow_id: &id.to_string(),
        execution_id: &execution_id,
        task_id: "reply",
        attempt: 1,
        started_at_ms: 1,
        organization_id: None,
    });
    let task_row = Uuid::new_v4();
    sqlx::query(
        r#"
        INSERT INTO task_executions (
            id, task_id, task_type, workflow_id, execution_id, task_queue, namespace,
            attempt_number, status, scheduled_at, started_at, task_token
        )
        VALUES ($1, 'reply', 'generate', $2, $3, 'streams', $4, 1, 'started', NOW(), NOW(), $5)
        "#,
    )
    .bind(task_row)
    .bind(id)
    .bind(Uuid::parse_str(&execution_id).unwrap())
    .bind(NAMESPACE)
    .bind(&token)
    .execute(pool)
    .await
    .expect("insert task");

    Run {
        id,
        execution_id,
        workflow_id,
        task_row,
        token,
    }
}

fn chunk(stream: &str, sequence: u64, text: &str) -> RunStreamAppend {
    RunStreamAppend {
        stream: stream.to_string(),
        sequence,
        data: Some(Payload {
            data: text.as_bytes().to_vec(),
            metadata: [("encoding".to_string(), b"json".to_vec())].into(),
        }),
    }
}

async fn append(
    engine: &Engine,
    run: &Run,
    appends: Vec<RunStreamAppend>,
) -> Result<Vec<u64>, tonic::Status> {
    engine
        .executions
        .append_run_stream(Request::new(AppendRunStreamRequest {
            namespace: NAMESPACE.to_string(),
            identity: "worker-1".to_string(),
            task_token: run.token.as_bytes().to_vec(),
            appends,
            actor: None,
        }))
        .await
        .map(|response| response.into_inner().offsets)
}

async fn read(engine: &Engine, run: &Run, offset: u64, wait: Duration) -> ReadRunStreamResponse {
    engine
        .workflows
        .read_run_stream(Request::new(ReadRunStreamRequest {
            namespace: NAMESPACE.to_string(),
            workflow_id: run.workflow_id.clone(),
            offset,
            wait: Some(wait.try_into().unwrap()),
            ..Default::default()
        }))
        .await
        .expect("read")
        .into_inner()
}

fn texts(response: &ReadRunStreamResponse) -> Vec<String> {
    response
        .chunks
        .iter()
        .map(|c| String::from_utf8(c.data.clone().unwrap().data).unwrap())
        .collect()
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn chunks_get_dense_offsets_per_stream_and_a_resend_stores_nothing_twice() {
    let pool = pool().await;
    let engine = engine(&pool).await;
    let run = running_task(&pool).await;

    let sent = vec![
        chunk("", 1, "Hel"),
        chunk("tools", 1, "{}"),
        chunk("", 2, "lo"),
    ];
    assert_eq!(
        append(&engine, &run, sent.clone()).await.unwrap(),
        [0, 0, 1]
    );
    // The answer was lost and the worker sends the call again.
    assert_eq!(append(&engine, &run, sent).await.unwrap(), [0, 0, 1]);
    assert_eq!(
        append(&engine, &run, vec![chunk("default", 3, "!")])
            .await
            .unwrap(),
        [2],
        "an empty stream name is the default stream"
    );

    let response = read(&engine, &run, 0, Duration::ZERO).await;
    assert_eq!(texts(&response), ["Hel", "lo", "!"]);
    assert_eq!(response.next_offset, 3);
    assert!(!response.closed, "the run is still going");
    assert_eq!(response.execution_id, run.execution_id);
    assert_eq!(response.chunks[1].offset, 1);
    assert_eq!(response.chunks[1].task_id, "reply");
    assert_eq!(response.chunks[1].attempt, 1);

    let resumed = read(&engine, &run, 2, Duration::ZERO).await;
    assert_eq!(texts(&resumed), ["!"], "a reader resumes from its offset");
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_waiting_read_is_woken_by_the_next_append() {
    let pool = pool().await;
    let engine = Arc::new(engine(&pool).await);
    let run = Arc::new(running_task(&pool).await);

    let writer = {
        let (engine, run) = (engine.clone(), run.clone());
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            append(&engine, &run, vec![chunk("", 1, "late")])
                .await
                .unwrap();
        })
    };
    let started = Instant::now();
    let response = read(&engine, &run, 0, Duration::from_secs(10)).await;
    writer.await.unwrap();
    assert_eq!(texts(&response), ["late"]);
    assert!(
        started.elapsed() < Duration::from_millis(1500),
        "woken by the append, not by looking again: {:?}",
        started.elapsed()
    );

    let nothing = read(&engine, &run, 1, Duration::from_millis(200)).await;
    assert!(
        nothing.chunks.is_empty(),
        "a wait that runs out answers empty"
    );
    assert_eq!(nothing.next_offset, 1);
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn an_ended_attempt_or_run_appends_nothing_and_the_stream_closes() {
    let pool = pool().await;
    let engine = engine(&pool).await;
    let run = running_task(&pool).await;
    append(&engine, &run, vec![chunk("", 1, "partial")])
        .await
        .unwrap();

    // The attempt timed out and the task waits for its retry.
    sqlx::query(
        "UPDATE task_executions SET status = 'scheduled', attempt_number = 2 WHERE id = $1",
    )
    .bind(run.task_row)
    .execute(&pool)
    .await
    .unwrap();
    let refused = append(&engine, &run, vec![chunk("", 2, "stale")])
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);

    // The run is cancelled while the task still runs.
    sqlx::query("UPDATE task_executions SET status = 'started', attempt_number = 1 WHERE id = $1")
        .bind(run.task_row)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE workflow_executions SET status = 'cancelled', completed_at = NOW() WHERE id = $1",
    )
    .bind(run.id)
    .execute(&pool)
    .await
    .unwrap();
    let refused = append(&engine, &run, vec![chunk("", 2, "after")])
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);

    let response = read(&engine, &run, 0, Duration::from_secs(10)).await;
    assert_eq!(texts(&response), ["partial"]);
    assert!(response.closed, "every chunk of an ended run has been read");
    assert!(response.successor_execution_id.is_empty());

    let at_end = read(&engine, &run, 1, Duration::from_secs(10)).await;
    assert!(at_end.chunks.is_empty());
    assert!(
        at_end.closed,
        "a read at the end of a closed stream answers at once"
    );
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_chunk_over_the_limit_is_refused_and_nothing_is_stored() {
    let pool = pool().await;
    let engine = engine(&pool).await;
    let run = running_task(&pool).await;

    let big = "x".repeat(orcher_core::grpc::run_streams::MAX_CHUNK_BYTES + 1);
    let refused = append(&engine, &run, vec![chunk("", 1, "ok"), chunk("", 2, &big)])
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert!(read(&engine, &run, 0, Duration::ZERO)
        .await
        .chunks
        .is_empty());
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_read_of_a_replaced_run_names_the_run_to_follow() {
    let pool = pool().await;
    let engine = engine(&pool).await;
    let run = running_task(&pool).await;
    append(&engine, &run, vec![chunk("", 1, "first try")])
        .await
        .unwrap();

    // Reset: the run is replaced by a successor of the same workflow.
    sqlx::query(
        "UPDATE workflow_executions SET status = 'reset', completed_at = NOW() WHERE id = $1",
    )
    .bind(run.id)
    .execute(&pool)
    .await
    .unwrap();
    let successor = Uuid::new_v4().to_string();
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_type, workflow_version,
            namespace, task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps, parent_execution_id
        )
        VALUES ($1, $2, $3, 'chat', 'chat', '1.0.0', $4, 'streams', 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0, $5)
        "#,
    )
    .bind(Uuid::new_v4())
    .bind(&successor)
    .bind(&run.workflow_id)
    .bind(NAMESPACE)
    .bind(&run.execution_id)
    .execute(&pool)
    .await
    .expect("insert successor");

    let response = engine
        .workflows
        .read_run_stream(Request::new(ReadRunStreamRequest {
            namespace: NAMESPACE.to_string(),
            workflow_id: run.workflow_id.clone(),
            execution_id: run.execution_id.clone(),
            wait: Some(Duration::from_secs(10).try_into().unwrap()),
            ..Default::default()
        }))
        .await
        .expect("read")
        .into_inner();
    assert_eq!(texts(&response), ["first try"]);
    assert!(response.closed);
    assert_eq!(response.successor_execution_id, successor);
}
