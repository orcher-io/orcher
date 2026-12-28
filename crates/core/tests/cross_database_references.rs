//! Rows that name a run on another database are written.
//!
//! With more than one database, a run's rows live on the database its id
//! hashes to. A child is placed by its own id, so its parent is usually
//! elsewhere; log lines and a schedule's fires are kept on the primary
//! database, where most runs are not. Foreign keys from V003 and V024 still
//! tied each of these to a run on the same database, so a child could not be
//! started on another database than its parent, a log line was dropped and a
//! fire could not be recorded (orcher-io/orcher#47).
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test cross_database_references -- --ignored --test-threads=1
//! ```

// Helpers return `tonic::Status`, the error the engine's gRPC services answer with.
#![allow(clippy::result_large_err)]

use std::sync::Arc;

use orcher_cluster::{MultiPoolRouter, ShardRouter};
use orcher_common::types::time::Timestamptz;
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
    command, Command, CommandType, CompleteWorkflowExecutionRequest,
    StartChildWorkflowCommandAttributes,
};
use orcher_storage::repositories::base::CrudOperations;
use orcher_storage::repositories::domains::workflow_execution::logs::{
    WorkflowExecutionLog, WorkflowExecutionLogsRepository,
};
use orcher_storage::repositories::domains::{
    child_workflow::ChildWorkflowRepository, coordination::OutboxRepository,
    journal::JournalRepository, schedule::ScheduleRepository,
    task_execution::TaskExecutionRepository, workflow_execution::WorkflowExecutionRepository,
};
use orcher_storage::repositories::{ExecutionLogRepository, PostgresExecutionLogRepository};
use orcher_storage::schema::types::schedule::Schedule;
use sqlx::PgPool;
use tonic::Request;
use uuid::Uuid;

const NAMESPACE: &str = "cross-database";
const TASK_QUEUE: &str = "cross-database";
const WORKER: &str = "worker-a";
/// Children one activation starts. Each lands on either database by its own
/// id, so with this many at least one is on the parent's other database but
/// for a one-in-65536 chance, which the test reports rather than passes.
const CHILDREN: usize = 16;

async fn primary() -> PgPool {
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

/// A second database beside the test database, created and migrated on first
/// use.
async fn second_database(primary: &PgPool) -> PgPool {
    use sqlx::postgres::PgConnectOptions;
    use std::str::FromStr;

    let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
        "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
    });
    let options = PgConnectOptions::from_str(&url).expect("TEST_DATABASE_URL");
    let name = format!(
        "{}_crossref_shard",
        options.get_database().unwrap_or("orcher_test")
    );
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = $1)")
            .bind(&name)
            .fetch_one(primary)
            .await
            .expect("look for the second database");
    if !exists {
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE \"{name}\"")))
            .execute(primary)
            .await
            .expect("create the second database");
    }
    let second = PgPool::connect_with(options.database(&name))
        .await
        .expect("connect to the second database");
    orcher_storage::setup::run_migrations(&second)
        .await
        .expect("migrate the second database");
    second
}

/// Both databases, and a router that spreads runs over them.
struct Databases {
    primary: PgPool,
    second: PgPool,
    router: Arc<MultiPoolRouter>,
}

impl Databases {
    async fn new() -> Self {
        let primary = primary().await;
        let second = second_database(&primary).await;
        let router = Arc::new(MultiPoolRouter::with_vshards(
            vec![primary.clone(), second.clone()],
            16,
        ));
        Self {
            primary,
            second,
            router,
        }
    }

    /// The index of the database the router puts `id` on.
    fn database_of(&self, id: Uuid) -> usize {
        let pool = ShardRouter::pool_for_workflow(self.router.as_ref(), &id.to_string());
        ShardRouter::all_pools(self.router.as_ref())
            .iter()
            .position(|p| std::ptr::eq(*p, pool))
            .expect("the router picks one of its pools")
    }

    /// A run id the router puts on database `db`.
    fn id_on(&self, db: usize) -> Uuid {
        std::iter::repeat_with(Uuid::new_v4)
            .find(|id| self.database_of(*id) == db)
            .expect("an id for each database")
    }

    fn pool(&self, db: usize) -> &PgPool {
        [&self.primary, &self.second][db]
    }

    /// A running run with row id `id` on the database the router puts it on,
    /// claimed by the worker. Returns its execution id.
    async fn running(&self, id: Uuid, name: &str) -> String {
        let execution_id = Uuid::new_v4().to_string();
        sqlx::query(
            r#"
            INSERT INTO workflow_executions (
                id, execution_id, workflow_name, workflow_version, namespace, task_queue,
                status, parameters, context, environment, progress,
                total_steps, completed_steps, failed_steps, retried_steps,
                claimed_by, claimed_at, claim_timeout_at
            )
            VALUES ($1, $2, $3, '1.0.0', $4, $5, 'running', '{}', '{}', '{}', '{}',
                    0, 0, 0, 0, $6, NOW(), NOW() + INTERVAL '5 minutes')
            "#,
        )
        .bind(id)
        .bind(&execution_id)
        .bind(name)
        .bind(NAMESPACE)
        .bind(TASK_QUEUE)
        .bind(WORKER)
        .execute(self.pool(self.database_of(id)))
        .await
        .expect("insert the run");
        execution_id
    }

    /// Delete runs and every row the tests write for them, on both databases.
    async fn cleanup(&self, execution_ids: &[String]) {
        for pool in [&self.primary, &self.second] {
            for execution_id in execution_ids {
                for q in [
                    "DELETE FROM child_workflow_executions WHERE parent_execution_id = $1",
                    "DELETE FROM workflow_execution_journal WHERE execution_id = $1",
                    "DELETE FROM workflow_execution_logs WHERE execution_id = $1",
                    "DELETE FROM outbox_queue WHERE payload->>'execution_id' = $1",
                    "DELETE FROM workflow_executions WHERE parent_execution_id = $1",
                    "DELETE FROM workflow_executions WHERE execution_id = $1",
                ] {
                    let _ = sqlx::query(q).bind(execution_id).execute(pool).await;
                }
            }
        }
    }
}

/// One engine's completion path, with runs spread over both databases as a
/// multi-database deployment wires it.
async fn engine(dbs: &Databases) -> ExecutionService {
    let pool = dbs.primary.clone();
    let router = dbs.router.clone();
    let journal_repo = Arc::new(JournalRepository::new(pool.clone()));
    let exec_repo = Arc::new(WorkflowExecutionRepository::new(pool.clone()));
    let task_execution_repo = Arc::new(TaskExecutionRepository::new(pool.clone()));
    journal_repo.set_shard_resolver(router.clone());
    exec_repo.set_shard_resolver(router.clone());
    task_execution_repo.set_shard_resolver(router.clone());
    let journal_service = Arc::new(JournalService::new(journal_repo.clone()));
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
        workflow_execution_service,
    ));
    let polling_manager = Arc::new(PollingManager::new(
        exec_repo.clone(),
        journal_repo.clone(),
        300,
    ));
    let coordinator = WorkflowCoordinator::new(
        Arc::new(pool.clone()),
        orcher_core::engine::CoordinatorConfig::default(),
    )
    .await
    .expect("create coordinator");
    coordinator.set_shard_router(router);
    let command_processor = CommandProcessor::new(
        journal_service,
        child_workflow_manager,
        event_bus,
        execution_log_repo.clone(),
        task_execution_repo.clone(),
        exec_repo.clone(),
        Arc::new(pool.clone()),
    )
    .with_coordinator(Arc::new(coordinator))
    .with_polling_manager(polling_manager.clone());
    ExecutionService::new(
        Arc::new(command_processor),
        polling_manager,
        execution_log_repo as Arc<dyn ExecutionLogRepository>,
        journal_repo,
        exec_repo,
        task_execution_repo,
        pool,
    )
}

fn start_child(child_workflow_id: &str) -> Command {
    Command {
        command_type: CommandType::StartChildWorkflow as i32,
        attributes: Some(command::Attributes::StartChildWorkflow(
            StartChildWorkflowCommandAttributes {
                workflow_id: child_workflow_id.to_string(),
                workflow_type: "child-type".to_string(),
                task_queue: TASK_QUEUE.to_string(),
                input: br#"{"n":1}"#.to_vec(),
                ..Default::default()
            },
        )),
    }
}

/// A parent starts children, each on the database its id puts it on; those on
/// the other database than the parent's are started like the rest.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_child_starts_on_another_database_than_its_parent() {
    let dbs = Databases::new().await;
    let service = engine(&dbs).await;
    let parent = dbs.id_on(0);
    let parent_execution = dbs.running(parent, "cross-database-parent").await;
    let prefix = format!("crossref-child-{}", Uuid::new_v4());

    let completed = service
        .complete_workflow_execution(Request::new(CompleteWorkflowExecutionRequest {
            workflow_id: parent.to_string(),
            execution_id: parent_execution.clone(),
            namespace: NAMESPACE.to_string(),
            identity: WORKER.to_string(),
            commands: (0..CHILDREN)
                .map(|i| start_child(&format!("{prefix}-{i}")))
                .collect(),
            ..Default::default()
        }))
        .await;

    let mut children = Vec::new();
    for db in 0..2 {
        let started: Vec<(Uuid, String)> = sqlx::query_as(
            "SELECT id, execution_id FROM workflow_executions WHERE parent_execution_id = $1",
        )
        .bind(&parent_execution)
        .fetch_all(dbs.pool(db))
        .await
        .expect("read the children");
        children.extend(started.into_iter().map(|run| (db, run)));
    }
    let mut runs: Vec<String> = children.iter().map(|(_, (_, e))| e.clone()).collect();
    runs.push(parent_execution);
    dbs.cleanup(&runs).await;

    completed.expect("the parent's completion is accepted");
    assert_eq!(children.len(), CHILDREN, "every child is started");
    assert!(
        children
            .iter()
            .all(|(db, (id, _))| *db == dbs.database_of(*id)),
        "each child is on the database its id puts it on: {children:?}"
    );
    assert!(
        children.iter().any(|(db, _)| *db == 1),
        "a child is on the other database than its parent"
    );
}

/// Log lines are kept on the primary database. One for a run on the other
/// database is kept, whether a worker reports it or the engine writes it.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_log_line_is_kept_for_a_run_on_another_database() {
    let dbs = Databases::new().await;
    let run = dbs.id_on(1);
    let execution_id = dbs.running(run, "cross-database-logs").await;

    let reported = WorkflowExecutionLogsRepository::new(dbs.primary.clone())
        .add_log(&WorkflowExecutionLog::info(
            execution_id.clone(),
            "reported by the worker".to_string(),
        ))
        .await;

    let coordinator = WorkflowCoordinator::new(
        Arc::new(dbs.primary.clone()),
        orcher_core::engine::CoordinatorConfig::default(),
    )
    .await
    .expect("create coordinator");
    coordinator.set_shard_router(dbs.router.clone());
    // A dispatch is one of the engine's writes that logs a line for its run.
    let dispatched = coordinator
        .dispatch_task(
            run,
            orcher_core::engine::OutboxTaskType::DispatchTask,
            serde_json::json!({ "execution_id": execution_id, "task_id": "log-line" }),
        )
        .await;

    let lines: Vec<(Option<String>, String)> = sqlx::query_as(
        "SELECT source, message FROM workflow_execution_logs \
         WHERE execution_id = $1 ORDER BY id",
    )
    .bind(&execution_id)
    .fetch_all(&dbs.primary)
    .await
    .expect("read the log lines");
    dbs.cleanup(std::slice::from_ref(&execution_id)).await;

    reported.expect("the worker's log line is accepted");
    dispatched.expect("the task is dispatched");
    assert!(
        lines.iter().any(|(_, m)| m == "reported by the worker"),
        "the worker's line is kept: {lines:?}"
    );
    assert!(
        lines
            .iter()
            .any(|(s, _)| s.as_deref() == Some("WorkflowCoordinator")),
        "the engine's line is kept: {lines:?}"
    );
}

/// A schedule's fires are kept beside it, on the primary database; a fire
/// that started a run on the other database records it.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_schedule_fire_records_a_run_on_another_database() {
    let dbs = Databases::new().await;
    let run = dbs.id_on(1);
    let execution_id = dbs.running(run, "cross-database-fire").await;
    let schedules = ScheduleRepository::new(dbs.primary.clone());
    let schedule = schedules
        .create(Schedule::new(
            format!("crossref-{}", Uuid::new_v4()),
            "* * * * *".to_string(),
            "UTC".to_string(),
            serde_json::json!({}),
        ))
        .await
        .expect("create the schedule");

    let recorded = schedules
        .insert_execution(schedule.id, 1, Timestamptz::now(), Some(run))
        .await;
    let linked: Option<Uuid> = sqlx::query_scalar(
        "SELECT workflow_execution_id FROM schedule_executions WHERE schedule_id = $1",
    )
    .bind(schedule.id.as_uuid())
    .fetch_optional(&dbs.primary)
    .await
    .expect("read the fire")
    .flatten();

    let _ = sqlx::query("DELETE FROM schedules WHERE id = $1")
        .bind(schedule.id.as_uuid())
        .execute(&dbs.primary)
        .await;
    dbs.cleanup(std::slice::from_ref(&execution_id)).await;

    recorded.expect("the fire is recorded");
    assert_eq!(linked, Some(run), "the fire links the run it started");
}
