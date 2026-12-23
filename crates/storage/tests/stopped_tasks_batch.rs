//! Which of many task attempts their workflows' cancellation stops, read in
//! one statement: what a worker session's cancel watch asks every second for
//! the tasks its sessions run.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-storage --test stopped_tasks_batch -- --ignored --test-threads=1
//! ```

use orcher_storage::repositories::domains::task_execution::TaskExecutionRepository;
use sqlx::PgPool;
use uuid::Uuid;

async fn pool() -> PgPool {
    let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
        "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
    });
    let pool = PgPool::connect(&url)
        .await
        .expect("connect to the test database");
    orcher_storage::setup::run_migrations(&pool)
        .await
        .expect("apply migrations");
    pool
}

/// A workflow in `status` with one started task `task_id`, attempt 1, whose
/// task token is `token`.
async fn workflow_with_task(pool: &PgPool, status: &str, task_id: &str, token: &str) -> Uuid {
    let id = Uuid::new_v4();
    let execution_id = format!("stopped-batch-{id}");
    sqlx::query(
        "INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_version, namespace,
            task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps
        )
        VALUES ($1, $2, $1::text, 'stopped-batch', '1.0.0', 'default', 'stopped-batch', $3,
                '{}', '{}', '{}', '{}', 0, 0, 0, 0)",
    )
    .bind(id)
    .bind(&execution_id)
    .bind(status)
    .execute(pool)
    .await
    .expect("insert the workflow");
    sqlx::query(
        "INSERT INTO task_executions (id, task_id, task_type, workflow_id, execution_id, \
             task_queue, status, scheduled_at, started_at, attempt_number, task_token) \
         VALUES ($1, $2, 'charge', $3, $4, 'stopped-batch', 'started', NOW(), NOW(), 1, $5)",
    )
    .bind(Uuid::new_v4())
    .bind(task_id)
    .bind(id)
    .bind(id)
    .bind(token)
    .execute(pool)
    .await
    .expect("insert the task");
    id
}

async fn cleanup(pool: &PgPool, ids: &[Uuid]) {
    for id in ids {
        let _ = sqlx::query("DELETE FROM task_executions WHERE workflow_id = $1")
            .bind(id)
            .execute(pool)
            .await;
        let _ = sqlx::query("DELETE FROM workflow_executions WHERE id = $1")
            .bind(id)
            .execute(pool)
            .await;
    }
}

/// Only the attempts of a cancelled or terminated workflow are reported, by
/// their index; a running workflow's, and attempts that do not exist, are
/// not.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn only_attempts_a_cancellation_stops_are_reported() {
    let pool = pool().await;
    let tag = Uuid::new_v4();
    let token = |name: &str| format!("stopped-batch-{tag}-{name}");
    let running = workflow_with_task(&pool, "running", "charge_0", &token("running")).await;
    let cancelled = workflow_with_task(&pool, "cancelled", "charge_0", &token("cancelled")).await;
    let terminated = workflow_with_task(&pool, "terminated", "ship_0", &token("terminated")).await;
    let tasks = TaskExecutionRepository::new(pool.clone());

    let attempts = vec![
        (token("running"), running.to_string()),
        (token("cancelled"), cancelled.to_string()),
        (token("retried"), cancelled.to_string()),
        (token("terminated"), terminated.to_string()),
        (token("missing"), Uuid::new_v4().to_string()),
    ];
    let mut stopped = tasks
        .stopped_by_cancellation_among(&attempts)
        .await
        .expect("read stopped tasks");
    stopped.sort_unstable();
    assert_eq!(stopped, vec![1, 3]);

    assert!(tasks
        .stopped_by_cancellation_among(&[])
        .await
        .expect("read nothing")
        .is_empty());

    cleanup(&pool, &[running, cancelled, terminated]).await;
}
