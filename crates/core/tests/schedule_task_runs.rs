//! A completion's run of ScheduleTask commands is applied in one go.
//!
//! A workflow that fans out to many tasks used to schedule them one at a
//! time, each with commits of its own and each `TaskScheduled` entry waiting
//! for the journal lock behind the completions of the tasks before it. The
//! run is now written in one transaction. What it writes must not change:
//! one row, one dispatch and one entry per task, in the commands' order;
//! nothing more when the commands come again; and a command refused as
//! invalid still refused, after the ones before it.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test schedule_task_runs -- --ignored --test-threads=1
//! ```

use std::sync::Arc;

use orcher_core::engine::dispatch::PollingManager;
use orcher_core::engine::queues::outbox::OutboxQueue;
use orcher_core::engine::WorkflowCoordinator;
use orcher_core::events::EventBus;
use orcher_core::workflows::{
    ChildWorkflowManager, CommandProcessor, JournalService, WorkflowExecutionService,
};
use orcher_events::bus::EventBusConfig;
use orcher_proto::orcher::v1::{command, Command, CommandType, ScheduleTaskCommandAttributes};
use orcher_storage::repositories::domains::{
    child_workflow::ChildWorkflowRepository, coordination::OutboxRepository,
    journal::JournalRepository, task_execution::TaskExecutionRepository,
    workflow_execution::WorkflowExecutionRepository,
};
use orcher_storage::repositories::PostgresExecutionLogRepository;
use sqlx::PgPool;
use uuid::Uuid;

const NAMESPACE: &str = "default";

fn url() -> String {
    std::env::var("TEST_DATABASE_URL")
        .unwrap_or_else(|_| "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string())
}

async fn pool() -> PgPool {
    let pool = PgPool::connect(&url())
        .await
        .expect("connect to the test database");
    orcher_storage::setup::run_migrations(&pool)
        .await
        .expect("apply migrations");
    pool
}

async fn processor(pool: &PgPool) -> CommandProcessor {
    let journal_repo = Arc::new(JournalRepository::new(pool.clone()));
    let journal_service = Arc::new(JournalService::new(journal_repo.clone()));
    let exec_repo = Arc::new(WorkflowExecutionRepository::new(pool.clone()));
    let outbox_queue = Arc::new(OutboxQueue::new(Arc::new(OutboxRepository::new(Arc::new(
        pool.clone(),
    )))));
    let event_bus = EventBus::new(EventBusConfig::default());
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
    let polling_manager = Arc::new(PollingManager::new(exec_repo.clone(), journal_repo, 300));
    let coordinator = Arc::new(
        WorkflowCoordinator::new(
            Arc::new(pool.clone()),
            orcher_core::engine::CoordinatorConfig::default(),
        )
        .await
        .expect("create coordinator"),
    );
    CommandProcessor::new(
        journal_service,
        child_workflow_manager,
        event_bus,
        Arc::new(PostgresExecutionLogRepository::new(pool.clone())),
        Arc::new(TaskExecutionRepository::new(pool.clone())),
        exec_repo,
        Arc::new(pool.clone()),
    )
    .with_coordinator(coordinator)
    .with_polling_manager(polling_manager)
}

/// A running workflow on a task queue of its own.
async fn workflow(pool: &PgPool) -> (Uuid, String) {
    let id = Uuid::new_v4();
    let execution_id = Uuid::new_v4().to_string();
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_version, namespace,
            task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps
        )
        VALUES ($1, $2, $1, 'fan-out', '1.0.0', $3, $4, 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0)
        "#,
    )
    .bind(id)
    .bind(&execution_id)
    .bind(NAMESPACE)
    .bind(format!("runs-{}", Uuid::new_v4().simple()))
    .execute(pool)
    .await
    .expect("insert workflow");
    (id, execution_id)
}

fn schedule(n: usize) -> Command {
    Command {
        command_type: CommandType::ScheduleTask as i32,
        attributes: Some(command::Attributes::ScheduleTask(
            ScheduleTaskCommandAttributes {
                task_id: format!("task-{n}"),
                task_type: "work".to_string(),
                task_queue: "runs-tasks".to_string(),
                input: b"{}".to_vec(),
                ..Default::default()
            },
        )),
    }
}

/// The task ids of the execution's `TaskScheduled` entries, by event id,
/// and whether those event ids follow on from each other.
async fn scheduled_entries(pool: &PgPool, execution_id: &str) -> (Vec<String>, bool) {
    let rows: Vec<(i64, String)> = sqlx::query_as(
        "SELECT event_id, payload->>'task_id' FROM workflow_execution_journal \
         WHERE execution_id = $1 AND event_type = 'TaskScheduled' ORDER BY event_id",
    )
    .bind(execution_id)
    .fetch_all(pool)
    .await
    .expect("read entries");
    let consecutive = rows.windows(2).all(|w| w[1].0 == w[0].0 + 1);
    (rows.into_iter().map(|(_, t)| t).collect(), consecutive)
}

async fn count(pool: &PgPool, sql: &str, id: Uuid, execution_id: &str) -> i64 {
    sqlx::query_scalar(sql)
        .bind(id)
        .bind(execution_id)
        .fetch_one(pool)
        .await
        .expect("count")
}

async fn task_rows(pool: &PgPool, id: Uuid, execution_id: &str) -> i64 {
    count(
        pool,
        "SELECT COUNT(*) FROM task_executions WHERE workflow_id = $1 AND execution_id = $2::uuid",
        id,
        execution_id,
    )
    .await
}

async fn dispatches(pool: &PgPool, id: Uuid, execution_id: &str) -> i64 {
    count(
        pool,
        "SELECT COUNT(*) FROM outbox_queue WHERE workflow_id = $1 \
         AND idempotency_key LIKE '%' || $2 || '%'",
        id,
        execution_id,
    )
    .await
}

async fn clean_up(pool: &PgPool, id: Uuid, execution_id: &str) {
    for q in [
        "DELETE FROM workflow_execution_journal WHERE execution_id = $1",
        "DELETE FROM workflow_execution_logs WHERE execution_id = $1",
        "DELETE FROM task_executions WHERE execution_id = $1::uuid",
    ] {
        let _ = sqlx::query(q).bind(execution_id).execute(pool).await;
    }
    for q in [
        "DELETE FROM outbox_queue WHERE workflow_id = $1",
        "DELETE FROM workflow_executions WHERE id = $1",
    ] {
        let _ = sqlx::query(q).bind(id).execute(pool).await;
    }
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_run_of_scheduled_tasks_is_written_once_each_in_order() {
    const TASKS: usize = 50;
    let pool = pool().await;
    let processor = processor(&pool).await;
    let (id, execution_id) = workflow(&pool).await;
    let commands: Vec<Command> = (0..TASKS).map(schedule).collect();

    let result = processor
        .process_commands_with_result(&id.to_string(), &execution_id, NAMESPACE, commands.clone())
        .await
        .expect("apply the run");

    assert_eq!(result.commands_processed, TASKS);
    let handed_out: Vec<&str> = result
        .scheduled_tasks
        .iter()
        .map(|t| t.task_id.as_str())
        .collect();
    let expected: Vec<String> = (0..TASKS).map(|n| format!("task-{n}")).collect();
    assert_eq!(handed_out, expected, "every task handed out, in order");
    assert_eq!(task_rows(&pool, id, &execution_id).await, TASKS as i64);
    assert_eq!(dispatches(&pool, id, &execution_id).await, TASKS as i64);
    let (entries, consecutive) = scheduled_entries(&pool, &execution_id).await;
    assert_eq!(entries, expected, "one TaskScheduled per task, in order");
    assert!(consecutive, "the entries take consecutive event ids");

    // The same commands again, as a replay re-emits them while the tasks are
    // in flight: nothing is scheduled a second time.
    let again = processor
        .process_commands_with_result(&id.to_string(), &execution_id, NAMESPACE, commands)
        .await
        .expect("apply the run again");
    assert!(again.scheduled_tasks.is_empty(), "nothing handed out again");
    assert_eq!(task_rows(&pool, id, &execution_id).await, TASKS as i64);
    assert_eq!(dispatches(&pool, id, &execution_id).await, TASKS as i64);
    assert_eq!(scheduled_entries(&pool, &execution_id).await.0, expected);

    clean_up(&pool, id, &execution_id).await;
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_run_of_scheduled_tasks_adds_only_the_tasks_not_yet_in_flight() {
    let pool = pool().await;
    let processor = processor(&pool).await;
    let (id, execution_id) = workflow(&pool).await;

    processor
        .process_commands_with_result(
            &id.to_string(),
            &execution_id,
            NAMESPACE,
            (0..3).map(schedule).collect(),
        )
        .await
        .expect("apply the first run");
    let result = processor
        .process_commands_with_result(
            &id.to_string(),
            &execution_id,
            NAMESPACE,
            (0..6).map(schedule).collect(),
        )
        .await
        .expect("apply the longer run");

    let handed_out: Vec<&str> = result
        .scheduled_tasks
        .iter()
        .map(|t| t.task_id.as_str())
        .collect();
    assert_eq!(handed_out, ["task-3", "task-4", "task-5"]);
    assert_eq!(task_rows(&pool, id, &execution_id).await, 6);
    assert_eq!(dispatches(&pool, id, &execution_id).await, 6);
    let (entries, consecutive) = scheduled_entries(&pool, &execution_id).await;
    assert_eq!(
        entries,
        (0..6).map(|n| format!("task-{n}")).collect::<Vec<_>>()
    );
    assert!(consecutive);

    clean_up(&pool, id, &execution_id).await;
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn an_invalid_command_in_a_run_is_refused_after_the_ones_before_it() {
    let pool = pool().await;
    let processor = processor(&pool).await;
    let (id, execution_id) = workflow(&pool).await;
    let mut commands: Vec<Command> = (0..3).map(schedule).collect();
    commands.push(Command {
        command_type: CommandType::ScheduleTask as i32,
        attributes: None,
    });
    commands.extend((3..5).map(schedule));

    let result = processor
        .process_commands_with_result(&id.to_string(), &execution_id, NAMESPACE, commands)
        .await
        .expect("an invalid command fails the workflow, not the completion");

    assert!(result.workflow_failed, "the workflow fails");
    assert_eq!(result.failure_type.as_deref(), Some("InvalidCommand"));
    assert!(
        result.scheduled_tasks.is_empty(),
        "nothing is handed out for a workflow that has failed"
    );
    assert_eq!(
        scheduled_entries(&pool, &execution_id).await.0,
        ["task-0", "task-1", "task-2"],
        "the tasks before the invalid command were scheduled, none after it"
    );

    clean_up(&pool, id, &execution_id).await;
}

/// A task scheduled on its own is journaled with its row and dispatch, in one
/// commit. Journaled after them, the task could run and its completion be
/// journaled first, and a replay would read the task's result before the
/// task (orcher-io/orcher#210). Held up on the execution's journal lock, the
/// schedule must leave nothing dispatched until it can journal the task.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_task_scheduled_alone_is_journaled_with_its_dispatch() {
    let pool = pool().await;
    let processor = Arc::new(processor(&pool).await);
    let (id, execution_id) = workflow(&pool).await;

    // The lock every append to this execution's journal takes.
    let mut holder = orcher_storage::begin(&pool).await.expect("begin");
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1 || ':' || $2, 0))")
        .bind(id.to_string())
        .bind(&execution_id)
        .execute(&mut *holder)
        .await
        .expect("take the journal lock");

    let scheduling = {
        let processor = processor.clone();
        let (workflow_id, execution_id) = (id.to_string(), execution_id.clone());
        tokio::spawn(async move {
            processor
                .process_commands_with_result(
                    &workflow_id,
                    &execution_id,
                    NAMESPACE,
                    vec![schedule(0)],
                )
                .await
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let dispatched_before_journaled = dispatches(&pool, id, &execution_id).await;
    let rows_before_journaled = task_rows(&pool, id, &execution_id).await;

    holder.commit().await.expect("release the journal lock");
    scheduling
        .await
        .expect("schedule task")
        .expect("schedule the task");
    let (entries, _) = scheduled_entries(&pool, &execution_id).await;
    let dispatched = dispatches(&pool, id, &execution_id).await;
    clean_up(&pool, id, &execution_id).await;

    assert_eq!(
        (dispatched_before_journaled, rows_before_journaled),
        (0, 0),
        "the task was dispatched before its TaskScheduled entry could be journaled"
    );
    assert_eq!(entries, vec!["task-0".to_string()]);
    assert_eq!(dispatched, 1);
}

/// A ScheduleTask on the run's own queue, at `priority`.
fn schedule_on(n: usize, task_queue: &str, priority: u32) -> Command {
    Command {
        command_type: CommandType::ScheduleTask as i32,
        attributes: Some(command::Attributes::ScheduleTask(
            ScheduleTaskCommandAttributes {
                task_id: format!("task-{n}"),
                task_type: "work".to_string(),
                task_queue: task_queue.to_string(),
                input: b"{}".to_vec(),
                priority,
                ..Default::default()
            },
        )),
    }
}

/// Whether a poll could still be handed the task `task_id`: its dispatch is
/// pending in the outbox or waiting in its matching partition.
async fn open_dispatches(pool: &PgPool, id: Uuid, task_id: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT COUNT(*) FROM outbox_queue o WHERE o.workflow_id = $1 \
         AND o.payload->>'task_id' = $2 \
         AND (o.status IN ('pending', 'processing') OR EXISTS ( \
             SELECT 1 FROM matching_partitions m WHERE m.task_id = o.task_id \
             AND m.status = 'ready'))",
    )
    .bind(id)
    .bind(task_id)
    .fetch_one(pool)
    .await
    .expect("count open dispatches")
}

async fn run_queue(pool: &PgPool, id: Uuid) -> String {
    sqlx::query_scalar("SELECT task_queue FROM workflow_executions WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .expect("read the run's queue")
}

fn eager(slots: usize) -> orcher_core::workflows::commands::EagerReturn {
    orcher_core::workflows::commands::EagerReturn::new(
        "completing-worker",
        slots,
        4 * 1024 * 1024,
        std::time::Duration::from_secs(10),
        None,
        Arc::new(orcher_core::fairness::FairnessGate::new()),
    )
}

/// Of a run of tasks, those going back with the completion are started for
/// its worker as they are written, the highest priority first, and leave no
/// dispatch a poll could take; the rest wait for a poll as before
/// (orcher-io/orcher#214).
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn tasks_going_back_eagerly_are_never_open_to_a_poll() {
    let pool = pool().await;
    let processor = processor(&pool).await;
    let (id, execution_id) = workflow(&pool).await;
    let queue = run_queue(&pool, id).await;
    let eager = eager(1);

    let result = processor
        .process_commands_returning(
            &id.to_string(),
            &execution_id,
            NAMESPACE,
            vec![schedule_on(0, &queue, 0), schedule_on(1, &queue, 5)],
            Some(&eager),
        )
        .await
        .expect("schedule the tasks");
    let started: Vec<_> = result
        .eager_started
        .iter()
        .map(|s| {
            (
                s.task.task_id.clone(),
                s.task.status.to_string(),
                s.task.service_identity.clone(),
            )
        })
        .collect();
    let open = (
        open_dispatches(&pool, id, "task-0").await,
        open_dispatches(&pool, id, "task-1").await,
    );
    let (entries, _) = scheduled_entries(&pool, &execution_id).await;
    clean_up(&pool, id, &execution_id).await;

    assert_eq!(started.len(), 1, "one slot, one task back: {started:?}");
    assert_eq!(started[0].0, "task-1", "the higher priority goes back");
    assert_eq!(started[0].2.as_deref(), Some("completing-worker"));
    assert_eq!(
        open,
        (1, 0),
        "a task going back eagerly was left open to a poll"
    );
    assert_eq!(entries, vec!["task-0".to_string(), "task-1".to_string()]);
}

/// A task scheduled alone goes back the same way, and one on another queue,
/// which its worker may not serve, is left to a poll.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_task_alone_goes_back_eagerly_only_on_the_runs_queue() {
    let pool = pool().await;
    let processor = processor(&pool).await;
    let (id, execution_id) = workflow(&pool).await;
    let queue = run_queue(&pool, id).await;
    let eager = eager(4);

    let own = processor
        .process_commands_returning(
            &id.to_string(),
            &execution_id,
            NAMESPACE,
            vec![schedule_on(0, &queue, 0)],
            Some(&eager),
        )
        .await
        .expect("schedule on the run's queue");
    let other = processor
        .process_commands_returning(
            &id.to_string(),
            &execution_id,
            NAMESPACE,
            vec![schedule_on(1, "another-queue", 0)],
            Some(&eager),
        )
        .await
        .expect("schedule on another queue");
    let open = (
        open_dispatches(&pool, id, "task-0").await,
        open_dispatches(&pool, id, "task-1").await,
    );
    clean_up(&pool, id, &execution_id).await;

    assert_eq!(own.eager_started.len(), 1);
    assert!(
        other.eager_started.is_empty(),
        "a task on another queue went back"
    );
    assert_eq!(open, (0, 1));
}
