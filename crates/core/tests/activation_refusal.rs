//! A run that workers refuse: their code does not replay its history, so each
//! hands the activation back with where the code disagrees, instead of failing
//! the run. The engine keeps the latest refusal beside the run, counts the
//! refusals in a row, and shows the run as blocked for as long as it has not
//! moved. A refusal that arrives after the run was handed out again is not
//! recorded, and once the run applies an activation the refusal no longer
//! stands; a later refusal starts the count over.
//!
//! Requires PostgreSQL. The schema is created by the engine's own migration
//! runner. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test activation_refusal -- --ignored --test-threads=1
//! ```

use std::sync::Arc;

use orcher_core::engine::dispatch::PollingManager;
use orcher_core::engine::queues::outbox::OutboxQueue;
use orcher_core::engine::WorkflowCoordinator;
use orcher_core::events::EventBus;
use orcher_core::grpc::services::ExecutionService;
use orcher_core::workflows::{
    ChildWorkflowManager, CommandProcessor, JournalService, WorkflowExecutionService,
};
use orcher_events::bus::EventBusConfig;
use orcher_proto::orcher::v1::execution_service_server::ExecutionService as ExecutionServiceTrait;
use orcher_proto::orcher::v1::{
    PollWorkflowExecutionRequest, PollWorkflowExecutionResponse, ReleaseWorkflowExecutionRequest,
    ReplayDiverged,
};
use orcher_storage::repositories::domains::workflow_execution::ActivationRefusal;
use orcher_storage::repositories::domains::{
    child_workflow::ChildWorkflowRepository, coordination::OutboxRepository,
    journal::JournalRepository, task_execution::TaskExecutionRepository,
    workflow_execution::WorkflowExecutionRepository,
};
use orcher_storage::repositories::{ExecutionLogRepository, PostgresExecutionLogRepository};
use orcher_storage::schema::types::journal::JournalEntry;
use sqlx::PgPool;
use tonic::Request;
use uuid::Uuid;

const NAMESPACE: &str = "default";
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

struct Engine {
    service: Arc<ExecutionService>,
    repo: Arc<WorkflowExecutionRepository>,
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
    let child_workflow_manager = Arc::new(ChildWorkflowManager::new(
        Arc::new(ChildWorkflowRepository::new(pool.clone())),
        journal_service.clone(),
        Arc::new(WorkflowExecutionService::new(
            exec_repo.clone(),
            journal_service.clone(),
            outbox_queue,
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
    let service = Arc::new(ExecutionService::new(
        Arc::new(command_processor),
        polling_manager,
        execution_log_repo as Arc<dyn ExecutionLogRepository>,
        journal_repo,
        exec_repo.clone(),
        task_execution_repo,
        pool.clone(),
    ));
    Engine {
        service,
        repo: exec_repo,
    }
}

fn queue() -> String {
    format!("refusals-{}", Uuid::new_v4().simple())
}

/// A running run on `task_queue`, unclaimed, with one entry of history.
async fn run(pool: &PgPool, task_queue: &str) -> (Uuid, String) {
    let id = Uuid::new_v4();
    let execution_id = Uuid::new_v4().to_string();
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_type, workflow_version,
            namespace, task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps, bound_version_id
        )
        VALUES ($1, $2, $1, 'refusals', 'refusals', '1.0.0', $3, $4, 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0, $5)
        "#,
    )
    .bind(id)
    .bind(&execution_id)
    .bind(NAMESPACE)
    .bind(task_queue)
    .bind(None::<String>)
    .execute(pool)
    .await
    .expect("insert run");
    JournalRepository::new(pool.clone())
        .append_next(JournalEntry::new(
            id.to_string(),
            execution_id.clone(),
            0,
            "WorkflowExecutionStarted".to_string(),
            serde_json::json!({ "workflow_type": "refusals", "input": {} }),
        ))
        .await
        .expect("append history");
    (id, execution_id)
}

async fn claim(engine: &Engine, task_queue: &str) -> PollWorkflowExecutionResponse {
    let activation = engine
        .service
        .poll_workflow_execution(Request::new(PollWorkflowExecutionRequest {
            task_queue: task_queue.to_string(),
            namespace: NAMESPACE.to_string(),
            identity: "worker-1".to_string(),
            poll_timeout: Some(orcher_proto::prost_types::Duration {
                seconds: 1,
                nanos: 0,
            }),
            worker_instance_id: Uuid::new_v4().to_string(),
            version_id: "v3".to_string(),
            ..Default::default()
        }))
        .await
        .expect("poll")
        .into_inner();
    assert!(
        !activation.execution_id.is_empty(),
        "an activation was handed out"
    );
    activation
}

fn divergence(step: &str) -> ReplayDiverged {
    ReplayDiverged {
        kind: "task type".to_string(),
        step_id: step.to_string(),
        entry_id: 4,
        description: "the code schedules `validate` where the history has `charge`".to_string(),
        expected: "charge".to_string(),
        actual: "validate".to_string(),
    }
}

async fn refuse(engine: &Engine, activation: &PollWorkflowExecutionResponse, step: &str) {
    engine
        .service
        .release_workflow_execution(Request::new(ReleaseWorkflowExecutionRequest {
            workflow_id: activation.workflow_id.clone(),
            execution_id: activation.execution_id.clone(),
            namespace: NAMESPACE.to_string(),
            identity: "worker-1".to_string(),
            task_token: activation.stream_entry_id.as_bytes().to_vec(),
            refused: Some(divergence(step)),
            version_id: "v3".to_string(),
            ..Default::default()
        }))
        .await
        .expect("the release is acknowledged");
}

async fn refusal_of(engine: &Engine, execution_id: &str) -> Option<ActivationRefusal> {
    let execution = engine
        .repo
        .find_by_execution_id(execution_id)
        .await
        .expect("read the run")
        .expect("the run exists");
    let one = engine
        .repo
        .activation_refusal(&execution)
        .await
        .expect("read the refusal");
    let listed = engine
        .repo
        .activation_refusals(std::slice::from_ref(&execution))
        .await
        .expect("read the refusals");
    assert_eq!(
        one.as_ref().map(|r| r.attempts),
        listed.get(execution_id).map(|r| r.attempts),
        "a run and a page of runs read the same refusal"
    );
    one
}

#[tokio::test]
#[ignore = "requires PostgreSQL (TEST_DATABASE_URL)"]
async fn a_refused_run_shows_why_and_how_often() {
    let pool = pool().await;
    let engine = engine(&pool).await;
    let task_queue = queue();
    let (_, execution_id) = run(&pool, &task_queue).await;
    assert!(refusal_of(&engine, &execution_id).await.is_none());

    let first = claim(&engine, &task_queue).await;
    refuse(&engine, &first, "task-0").await;
    let refusal = refusal_of(&engine, &execution_id)
        .await
        .expect("the run is blocked");
    assert_eq!(refusal.attempts, 1);
    assert_eq!(refusal.kind, "task type");
    assert_eq!(refusal.step_id.as_deref(), Some("task-0"));
    assert_eq!(refusal.entry_id, Some(4));
    assert_eq!(refusal.expected.as_deref(), Some("charge"));
    assert_eq!(refusal.actual.as_deref(), Some("validate"));
    assert_eq!(refusal.worker_identity, "worker-1");
    assert_eq!(refusal.version_id.as_deref(), Some("v3"));
    assert_eq!(refusal.first_refused_at, refusal.last_refused_at);

    // Handed out again at once, and refused again: counted, the first kept.
    let second = claim(&engine, &task_queue).await;
    assert_eq!(second.execution_id, execution_id);
    refuse(&engine, &second, "task-1").await;
    let again = refusal_of(&engine, &execution_id)
        .await
        .expect("still blocked");
    assert_eq!(again.attempts, 2);
    assert_eq!(again.first_refused_at, refusal.first_refused_at);
    assert!(again.last_refused_at >= refusal.last_refused_at);
    assert_eq!(
        again.step_id.as_deref(),
        Some("task-1"),
        "the latest is shown"
    );
}

#[tokio::test]
#[ignore = "requires PostgreSQL (TEST_DATABASE_URL)"]
async fn a_refusal_of_an_activation_handed_out_again_is_not_recorded() {
    let pool = pool().await;
    let engine = engine(&pool).await;
    let task_queue = queue();
    let (_, execution_id) = run(&pool, &task_queue).await;

    let first = claim(&engine, &task_queue).await;
    // An ordinary release: the run goes to the next poll.
    engine
        .service
        .release_workflow_execution(Request::new(ReleaseWorkflowExecutionRequest {
            workflow_id: first.workflow_id.clone(),
            execution_id: first.execution_id.clone(),
            namespace: NAMESPACE.to_string(),
            identity: "worker-1".to_string(),
            task_token: first.stream_entry_id.as_bytes().to_vec(),
            ..Default::default()
        }))
        .await
        .expect("released");
    assert!(
        refusal_of(&engine, &execution_id).await.is_none(),
        "not a refusal"
    );
    let _second = claim(&engine, &task_queue).await;

    // The first activation's refusal arrives late: it says nothing of now.
    refuse(&engine, &first, "task-0").await;
    assert!(refusal_of(&engine, &execution_id).await.is_none());
}

#[tokio::test]
#[ignore = "requires PostgreSQL (TEST_DATABASE_URL)"]
async fn a_run_that_moves_is_no_longer_blocked() {
    let pool = pool().await;
    let engine = engine(&pool).await;
    let task_queue = queue();
    let (_, execution_id) = run(&pool, &task_queue).await;

    let first = claim(&engine, &task_queue).await;
    refuse(&engine, &first, "task-0").await;
    assert!(refusal_of(&engine, &execution_id).await.is_some());

    // Code that replays the run takes it and its activation is applied, as
    // the activation fence records one.
    let taken = claim(&engine, &task_queue).await;
    sqlx::query(
        "UPDATE workflow_executions SET completed_activation = activation_seq, \
         claimed_by = NULL WHERE execution_id = $1",
    )
    .bind(&taken.execution_id)
    .execute(&pool)
    .await
    .expect("apply the activation");
    assert!(
        refusal_of(&engine, &execution_id).await.is_none(),
        "a run that moved is not blocked"
    );

    // Handed out again later, as a new outcome would, and refused: the count
    // starts over. Without a token, the release is the claim holder's.
    sqlx::query(
        "UPDATE workflow_executions SET activation_seq = activation_seq + 1, \
         claimed_by = 'worker-1', claimed_at = NOW() WHERE execution_id = $1",
    )
    .bind(&execution_id)
    .execute(&pool)
    .await
    .expect("hand the run out again");
    let next = PollWorkflowExecutionResponse {
        stream_entry_id: String::new(),
        ..taken
    };
    refuse(&engine, &next, "task-2").await;
    let refusal = refusal_of(&engine, &execution_id)
        .await
        .expect("blocked again");
    assert_eq!(refusal.attempts, 1);
    assert!(refusal.first_refused_at > Default::default());

    // An ended run is not blocked, whatever was recorded.
    sqlx::query("UPDATE workflow_executions SET status = 'terminated' WHERE execution_id = $1")
        .bind(&execution_id)
        .execute(&pool)
        .await
        .expect("end the run");
    assert!(refusal_of(&engine, &execution_id).await.is_none());
}
