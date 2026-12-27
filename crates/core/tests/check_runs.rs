//! CheckRuns: a worker asks which of the runs it holds something for are no
//! longer open, and learns that and nothing else. A run of another
//! organization or namespace answers "not open" as a missing one does, so the
//! call tells nobody that a run exists; a caller without a polling right is
//! refused.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test check_runs -- --include-ignored --test-threads=1
//! ```

use std::sync::Arc;

use orcher_core::engine::dispatch::PollingManager;
use orcher_core::engine::queues::outbox::OutboxQueue;
use orcher_core::engine::WorkflowCoordinator;
use orcher_core::events::EventBus;
use orcher_core::grpc::service_auth::{ServiceIdentity, ServicePermissions};
use orcher_core::grpc::services::ExecutionService;
use orcher_core::grpc::tenant::ORGANIZATION_METADATA_KEY;
use orcher_core::workflows::{
    ChildWorkflowManager, CommandProcessor, JournalService, WorkflowExecutionService,
};
use orcher_events::bus::EventBusConfig;
use orcher_proto::orcher::v1::execution_service_server::ExecutionService as ExecutionServiceTrait;
use orcher_proto::orcher::v1::CheckRunsRequest;
use orcher_storage::repositories::domains::{
    child_workflow::ChildWorkflowRepository, coordination::OutboxRepository,
    journal::JournalRepository, task_execution::TaskExecutionRepository,
    workflow_execution::WorkflowExecutionRepository,
};
use orcher_storage::repositories::{ExecutionLogRepository, PostgresExecutionLogRepository};
use sqlx::PgPool;
use tonic::{Code, Request};
use uuid::Uuid;

const NAMESPACE: &str = "check-runs";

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

async fn engine(pool: &PgPool) -> ExecutionService {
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
    ExecutionService::new(
        Arc::new(command_processor),
        polling_manager,
        execution_log_repo as Arc<dyn ExecutionLogRepository>,
        journal_repo,
        exec_repo,
        task_execution_repo,
        pool.clone(),
    )
}

async fn organization(pool: &PgPool) -> Uuid {
    let owner = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO users (id, email, password_hash, hash_algorithm, password_changed_at) \
         VALUES ($1, $2, 'x', 'argon2', NOW())",
    )
    .bind(owner)
    .bind(format!("owner-{owner}@check-runs.test"))
    .execute(pool)
    .await
    .expect("seed user");
    let organization = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO organizations (id, name, display_name, slug, owner_id) \
         VALUES ($1, $2, $2, $2, $3)",
    )
    .bind(organization)
    .bind(format!("org-{organization}"))
    .bind(owner)
    .execute(pool)
    .await
    .expect("seed organization");
    organization
}

/// A run of `organization` in `namespace` with `status`; its execution id.
async fn run(pool: &PgPool, organization: Uuid, namespace: &str, status: &str) -> String {
    let id = Uuid::new_v4();
    let execution_id = Uuid::new_v4().to_string();
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_version, namespace,
            task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps, organization_id
        )
        VALUES ($1, $2, $1, 'check-runs', '1.0.0', $3, 'check-runs', $4,
                '{}', '{}', '{}', '{}', 0, 0, 0, 0, $5)
        "#,
    )
    .bind(id)
    .bind(&execution_id)
    .bind(namespace)
    .bind(status)
    .bind(organization)
    .execute(pool)
    .await
    .expect("insert workflow");
    execution_id
}

/// A CheckRuns call of `organization`, as a worker key of `permissions`.
fn ask(
    organization: Uuid,
    permissions: ServicePermissions,
    ids: &[&String],
) -> Request<CheckRunsRequest> {
    let mut request = Request::new(CheckRunsRequest {
        namespace: NAMESPACE.to_string(),
        execution_ids: ids.iter().map(|id| id.to_string()).collect(),
    });
    request.metadata_mut().insert(
        ORGANIZATION_METADATA_KEY,
        organization.to_string().parse().unwrap(),
    );
    request.extensions_mut().insert(ServiceIdentity::new(
        "worker".to_string(),
        NAMESPACE.to_string(),
        Vec::new(),
        permissions,
    ));
    request
}

async fn cleanup(pool: &PgPool, ids: &[&String]) {
    for id in ids {
        let _ = sqlx::query("DELETE FROM workflow_executions WHERE execution_id = $1")
            .bind(id.as_str())
            .execute(pool)
            .await;
    }
}

/// A worker key learns which of its runs closed, and every run it cannot
/// see reads as closed, whatever the reason.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_worker_learns_only_which_runs_are_no_longer_open() {
    let pool = pool().await;
    let service = engine(&pool).await;
    let mine = organization(&pool).await;
    let theirs = organization(&pool).await;
    let open = run(&pool, mine, NAMESPACE, "running").await;
    let closed = run(&pool, mine, NAMESPACE, "completed").await;
    let other_namespace = run(&pool, mine, "check-runs-elsewhere", "running").await;
    let other_organization = run(&pool, theirs, NAMESPACE, "running").await;
    let missing = Uuid::new_v4().to_string();
    let asked = [
        &open,
        &closed,
        &other_namespace,
        &other_organization,
        &missing,
    ];

    let answer = service
        .check_runs(ask(mine, ServicePermissions::worker(), &asked))
        .await
        .map(|r| r.into_inner().closed_execution_ids);
    cleanup(
        &pool,
        &[&open, &closed, &other_namespace, &other_organization],
    )
    .await;

    let mut closed_ids = answer.expect("a worker key may check runs");
    closed_ids.sort();
    let mut expected = vec![
        closed.clone(),
        other_namespace.clone(),
        other_organization.clone(),
        missing.clone(),
    ];
    expected.sort();
    assert_eq!(closed_ids, expected, "only the open run of mine is open");
}

/// A failed run with retries left is open until its retry is settled,
/// whether or not the retry is scheduled yet: a worker must not close a run
/// that will run again.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_failed_run_is_open_until_its_retry_is_settled() {
    let pool = pool().await;
    let service = engine(&pool).await;
    let mine = organization(&pool).await;
    let undecided = run(&pool, mine, NAMESPACE, "failed").await;
    let scheduled = run(&pool, mine, NAMESPACE, "failed").await;
    let settled = run(&pool, mine, NAMESPACE, "failed").await;
    for (id, next_retry, settled_at) in [
        (&undecided, false, false),
        (&scheduled, true, false),
        (&settled, false, true),
    ] {
        sqlx::query(
            "UPDATE workflow_executions SET retry_count = 0, max_retries = 3, \
               next_retry_at = CASE WHEN $2 THEN NOW() + INTERVAL '1 minute' END, \
               retries_settled_at = CASE WHEN $3 THEN NOW() END \
             WHERE execution_id = $1",
        )
        .bind(id.as_str())
        .bind(next_retry)
        .bind(settled_at)
        .execute(&pool)
        .await
        .expect("set the retry state");
    }

    let answer = service
        .check_runs(ask(
            mine,
            ServicePermissions::worker(),
            &[&undecided, &scheduled, &settled],
        ))
        .await
        .map(|r| r.into_inner().closed_execution_ids);
    cleanup(&pool, &[&undecided, &scheduled, &settled]).await;

    assert_eq!(
        answer.expect("a worker key may check runs"),
        vec![settled.clone()],
        "only the run whose retries are settled is closed"
    );
}

/// A key without a polling right is refused, and so is a call naming too
/// many runs, or an id that can't be one.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_key_that_cannot_poll_is_refused() {
    let pool = pool().await;
    let service = engine(&pool).await;
    let mine = organization(&pool).await;
    let open = run(&pool, mine, NAMESPACE, "running").await;

    let client_only = ServicePermissions {
        can_poll_workflow_steps: false,
        can_poll_activity_tasks: false,
        ..ServicePermissions::default()
    };
    let refused = service.check_runs(ask(mine, client_only, &[&open])).await;
    let too_many: Vec<String> = (0..=orcher_core::grpc::services::execution::MAX_CHECKED_RUNS)
        .map(|_| Uuid::new_v4().to_string())
        .collect();
    let too_many: Vec<&String> = too_many.iter().collect();
    let over = service
        .check_runs(ask(mine, ServicePermissions::worker(), &too_many))
        .await;
    let zero = "run\0id".to_string();
    let not_an_id = service
        .check_runs(ask(mine, ServicePermissions::worker(), &[&open, &zero]))
        .await;
    cleanup(&pool, &[&open]).await;

    assert_eq!(
        refused.expect_err("refused").code(),
        Code::PermissionDenied,
        "a key that cannot poll may not check runs"
    );
    assert_eq!(over.expect_err("refused").code(), Code::InvalidArgument);
    assert_eq!(
        not_an_id.expect_err("refused").code(),
        Code::InvalidArgument,
        "an id with a zero byte is refused, not retried"
    );
}
