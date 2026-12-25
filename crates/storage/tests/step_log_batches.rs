//! Completed steps' execution log rows written together
//! (orcher-io/orcher#186): one statement for a batch of rows, the last row
//! of a step kept where a batch holds it twice, and rows restored from a
//! run's journal leaving the rows already there as they are.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-storage --test step_log_batches -- --ignored --test-threads=1
//! ```

use orcher_common::types::time::Timestamptz;
use orcher_storage::repositories::{
    ExecutionLogEntry, ExecutionLogRepository, ExecutionLogStatus, ExecutionStepType,
    PostgresExecutionLogRepository,
};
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

fn completed(workflow_id: Uuid, step: &str, attempt: i32, result: &str) -> ExecutionLogEntry {
    let now = Timestamptz::now();
    ExecutionLogEntry {
        workflow_id,
        step_name: step.to_string(),
        step_type: ExecutionStepType::Task,
        execution_attempt: attempt,
        status: ExecutionLogStatus::Completed,
        input: Some(serde_json::json!({ "step": step })),
        result: Some(serde_json::json!(result)),
        error_message: None,
        error_details: None,
        created_at: now,
        started_at: Some(now),
        completed_at: Some(now),
        duration_ms: Some(1),
        retry_count: attempt - 1,
        last_error: None,
    }
}

async fn results(pool: &PgPool, workflow_id: Uuid) -> Vec<(String, i32, serde_json::Value)> {
    sqlx::query_as(
        "SELECT step_name, execution_attempt, result FROM execution_log \
         WHERE workflow_id = $1 ORDER BY step_name",
    )
    .bind(workflow_id)
    .fetch_all(pool)
    .await
    .expect("read the rows")
}

async fn clean_up(pool: &PgPool, workflow_id: Uuid) {
    let _ = sqlx::query("DELETE FROM execution_log WHERE workflow_id = $1")
        .bind(workflow_id)
        .execute(pool)
        .await;
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_batch_writes_each_step_once_keeping_its_last_row_and_updates_rows_there() {
    let pool = pool().await;
    let repo = PostgresExecutionLogRepository::new(pool.clone());
    let workflow_id = Uuid::new_v4();
    repo.store_entry(&completed(workflow_id, "fetch_0", 1, "stale"))
        .await
        .expect("an earlier row");

    repo.store_entries(&[
        completed(workflow_id, "fetch_0", 2, "first"),
        completed(workflow_id, "fetch_1", 1, "one"),
        completed(workflow_id, "fetch_0", 2, "fresh"),
        completed(workflow_id, "fetch_2", 1, "two"),
    ])
    .await
    .expect("write the batch");

    assert_eq!(
        results(&pool, workflow_id).await,
        vec![
            ("fetch_0".to_string(), 2, serde_json::json!("fresh")),
            ("fetch_1".to_string(), 1, serde_json::json!("one")),
            ("fetch_2".to_string(), 1, serde_json::json!("two")),
        ]
    );
    clean_up(&pool, workflow_id).await;
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn restoring_rows_writes_the_missing_ones_and_leaves_the_rest() {
    let pool = pool().await;
    let repo = PostgresExecutionLogRepository::new(pool.clone());
    let workflow_id = Uuid::new_v4();
    repo.store_entry(&completed(workflow_id, "fetch_0", 1, "written"))
        .await
        .expect("a row that was written");

    let restored = repo
        .store_missing(&[
            completed(workflow_id, "fetch_0", 1, "from the journal"),
            completed(workflow_id, "fetch_1", 1, "lost"),
        ])
        .await
        .expect("restore the rows");

    assert_eq!(restored, 1, "only the missing row is written");
    assert_eq!(
        results(&pool, workflow_id).await,
        vec![
            ("fetch_0".to_string(), 1, serde_json::json!("written")),
            ("fetch_1".to_string(), 1, serde_json::json!("lost")),
        ]
    );
    assert_eq!(
        repo.store_missing(&[]).await.expect("nothing to restore"),
        0
    );
    clean_up(&pool, workflow_id).await;
}
