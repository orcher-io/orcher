//! Whether a task has an unfinished attempt is answered from that task's own
//! entry in the index of unfinished tasks, however many tasks are in flight.
//!
//! Every task outcome asks it before waking the workflow. With the unfinished
//! tasks indexed by workflow alone, the planner took the index of unfinished
//! tasks by status and scheduled time instead, and walked every unfinished
//! task of the deployment to find one (orcher-io/orcher#143). V105 indexes
//! them by workflow and task; the check's generic plan must seek there.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-storage --test open_task_lookup -- --ignored --test-threads=1
//! ```

use sqlx::PgPool;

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

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn an_open_attempt_check_seeks_the_task_itself() {
    let pool = pool().await;
    let mut conn = pool.acquire().await.expect("a connection");
    sqlx::query("SET plan_cache_mode = force_generic_plan")
        .execute(&mut *conn)
        .await
        .expect("plan generically");
    // The test database is small enough to read whole; which index a plan
    // takes is the question.
    sqlx::query("SET enable_seqscan = off")
        .execute(&mut *conn)
        .await
        .expect("plan through an index");
    // The statement `TaskExecutionRepository::has_open_attempt` runs.
    sqlx::query(
        "PREPARE open_attempt(uuid, text) AS \
         SELECT EXISTS (SELECT 1 FROM task_executions \
          WHERE workflow_id = $1 AND task_id = $2 \
            AND status IN ('scheduled', 'started'))",
    )
    .execute(&mut *conn)
    .await
    .expect("prepare the check");
    let plan: Vec<String> = sqlx::query_scalar(
        "EXPLAIN EXECUTE open_attempt('00000000-0000-0000-0000-000000000000', 't')",
    )
    .fetch_all(&mut *conn)
    .await
    .expect("explain the check");
    let _ = sqlx::query("DEALLOCATE open_attempt")
        .execute(&mut *conn)
        .await;
    let plan = plan.join("\n");

    assert!(
        plan.contains("idx_task_executions_open_by_task"),
        "the check does not seek the task's own unfinished attempts:\n{plan}"
    );
    assert!(
        plan.lines()
            .any(|line| line.contains("Index Cond") && line.contains("task_id")),
        "the check filters the task out of a wider scan:\n{plan}"
    );
}

/// A task's attempts are found by workflow and task with both in the index
/// condition (V107), and no index on the table leads with task_id, which
/// every workflow repeats.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_tasks_attempts_are_found_by_workflow_and_task() {
    let pool = pool().await;
    let leading_task_id: Vec<String> = sqlx::query_scalar(
        "SELECT i.relname::text \
         FROM pg_index x \
         JOIN pg_class i ON i.oid = x.indexrelid \
         JOIN pg_class t ON t.oid = x.indrelid \
         JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = x.indkey[0] \
         WHERE t.relname = 'task_executions' AND a.attname = 'task_id'",
    )
    .fetch_all(&pool)
    .await
    .expect("read the table's indexes");
    assert!(
        leading_task_id.is_empty(),
        "an index on task_executions leads with task_id: {leading_task_id:?}"
    );

    let mut conn = pool.acquire().await.expect("a connection");
    sqlx::query("SET plan_cache_mode = force_generic_plan")
        .execute(&mut *conn)
        .await
        .expect("plan generically");
    sqlx::query("SET enable_seqscan = off")
        .execute(&mut *conn)
        .await
        .expect("plan through an index");
    sqlx::query(
        "PREPARE attempts(uuid, text) AS \
         SELECT status FROM task_executions \
          WHERE workflow_id = $1 AND task_id = $2 ORDER BY attempt_number",
    )
    .execute(&mut *conn)
    .await
    .expect("prepare the lookup");
    let plan: Vec<String> =
        sqlx::query_scalar("EXPLAIN EXECUTE attempts('00000000-0000-0000-0000-000000000000', 't')")
            .fetch_all(&mut *conn)
            .await
            .expect("explain the lookup");
    let _ = sqlx::query("DEALLOCATE attempts").execute(&mut *conn).await;
    let plan = plan.join("\n");

    assert!(
        plan.contains("idx_task_executions_workflow_task"),
        "the lookup does not use the workflow-and-task index:\n{plan}"
    );
    assert!(
        plan.lines()
            .any(|line| line.contains("Index Cond") && line.contains("task_id")),
        "the lookup filters the task out of the workflow's rows:\n{plan}"
    );
}
