//! A step's journal lookups read one entry, however long the run's journal
//! is.
//!
//! Every append asks `get_next_event_id` for MAX(event_id) over the run's
//! entries. Planned through the index on (workflow_id, execution_id), which
//! has no event_id, that read every entry the run had. A task's completion
//! looks for the task's earliest TaskCompleted entry in event order, and the
//! generic plan walked the run's entries in that order and filtered them. So
//! each step of a long workflow cost more than the one before it
//! (orcher-io/orcher#180). V099 drops the index without event_id and its
//! duplicate on (workflow_id, execution_id, event_id), and puts event_id at
//! the end of the TaskCompleted index.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-storage --test long_journals_read_one_entry -- --ignored --test-threads=1
//! ```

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

/// A run with a long journal: the next event id is read from one entry.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn the_next_event_id_reads_one_entry_of_a_long_journal() {
    let pool = pool().await;
    let (workflow_id, execution_id) = (Uuid::new_v4().to_string(), Uuid::new_v4().to_string());
    const ENTRIES: i64 = 5_000;
    sqlx::query(
        "INSERT INTO workflow_execution_journal (workflow_id, execution_id, event_id, event_type) \
         SELECT $1, $2, n, 'TaskCompleted' FROM generate_series(1, $3) AS n",
    )
    .bind(&workflow_id)
    .bind(&execution_id)
    .bind(ENTRIES)
    .execute(&pool)
    .await
    .expect("write a long journal");

    let next: i64 = sqlx::query_scalar("SELECT get_next_event_id($1, $2)")
        .bind(&workflow_id)
        .bind(&execution_id)
        .fetch_one(&pool)
        .await
        .expect("next event id");
    assert_eq!(next, ENTRIES + 1);

    // The statement inside get_next_event_id, as it is planned there.
    let rows_read = rows_read_generically(
        &pool,
        "SELECT COALESCE(MAX(event_id), 0) FROM workflow_execution_journal \
         WHERE workflow_id = $1 AND execution_id = $2",
        &[&workflow_id, &execution_id],
    )
    .await;
    sqlx::query("DELETE FROM workflow_execution_journal WHERE workflow_id = $1")
        .bind(&workflow_id)
        .execute(&pool)
        .await
        .expect("clean up");
    assert!(
        rows_read <= 1.0,
        "finding the next event id read {rows_read} of {ENTRIES} entries"
    );
}

/// A completion's lookup of the task's earlier completion, among many
/// completed tasks, reads that task's entry alone.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_completion_finds_its_tasks_entry_among_many() {
    let pool = pool().await;
    let (workflow_id, execution_id) = (Uuid::new_v4().to_string(), Uuid::new_v4().to_string());
    const TASKS: i64 = 5_000;
    sqlx::query(
        "INSERT INTO workflow_execution_journal \
             (workflow_id, execution_id, event_id, event_type, payload) \
         SELECT $1, $2, n, 'TaskCompleted', jsonb_build_object('task_id', 'task-' || n) \
         FROM generate_series(1, $3) AS n",
    )
    .bind(&workflow_id)
    .bind(&execution_id)
    .bind(TASKS)
    .execute(&pool)
    .await
    .expect("write a long journal");
    // Planned with what the table holds now, as autovacuum would have it.
    sqlx::query("ANALYZE workflow_execution_journal")
        .execute(&pool)
        .await
        .expect("analyze");
    let last = format!("task-{TASKS}");

    // The lookup the completion makes (task_completions.rs), without the
    // StepCompleted subquery, which has an index of its own.
    let rows_read = rows_read_generically(
        &pool,
        "SELECT tc.payload->>'result' FROM workflow_execution_journal tc \
         WHERE tc.workflow_id = $1 AND tc.execution_id = $2 \
           AND tc.event_type = 'TaskCompleted' AND tc.payload->>'task_id' = $3 \
         ORDER BY tc.event_id LIMIT 1",
        &[&workflow_id, &execution_id, &last],
    )
    .await;
    sqlx::query("DELETE FROM workflow_execution_journal WHERE workflow_id = $1")
        .bind(&workflow_id)
        .execute(&pool)
        .await
        .expect("clean up");
    assert!(
        rows_read <= 1.0,
        "finding the task's completion read {rows_read} of {TASKS} entries"
    );
}

/// No index on the journal duplicates the unique constraint's columns, or
/// leads with them while leaving event_id out.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn the_journal_keeps_one_index_on_the_runs_entries() {
    let pool = pool().await;
    let indexes: Vec<String> = sqlx::query_scalar(
        "SELECT indexname::text FROM pg_indexes \
         WHERE tablename = 'workflow_execution_journal' \
           AND indexname IN ('idx_journal_workflow_execution', 'idx_journal_event_id', \
                             'idx_journal_task_completed')",
    )
    .fetch_all(&pool)
    .await
    .expect("read the journal's indexes");
    assert!(indexes.is_empty(), "still there: {indexes:?}");
}

/// How many journal rows `sql`, prepared with varchar parameters and planned
/// generically as the engine's prepared statements are, reads for `args`.
async fn rows_read_generically(pool: &PgPool, sql: &str, args: &[&str]) -> f64 {
    let mut conn = pool.acquire().await.expect("a connection");
    sqlx::query("SET plan_cache_mode = force_generic_plan")
        .execute(&mut *conn)
        .await
        .expect("plan generically");
    let types = vec!["varchar"; args.len()].join(", ");
    sqlx::query(&format!("PREPARE lookup({types}) AS {sql}"))
        .execute(&mut *conn)
        .await
        .expect("prepare");
    let values = args
        .iter()
        .map(|a| format!("'{a}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let plan: serde_json::Value = sqlx::query_scalar(&format!(
        "EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE lookup({values})"
    ))
    .fetch_one(&mut *conn)
    .await
    .expect("explain");
    let _ = sqlx::query("DEALLOCATE lookup").execute(&mut *conn).await;
    let _ = sqlx::query("RESET plan_cache_mode")
        .execute(&mut *conn)
        .await;
    let mut rows = 0.0;
    walk(&plan[0]["Plan"], &mut |node| {
        if node["Relation Name"] == "workflow_execution_journal" {
            rows += node["Actual Rows"].as_f64().unwrap_or(0.0)
                + node["Rows Removed by Filter"].as_f64().unwrap_or(0.0);
        }
    });
    rows
}

fn walk(node: &serde_json::Value, f: &mut impl FnMut(&serde_json::Value)) {
    f(node);
    if let Some(children) = node["Plans"].as_array() {
        for child in children {
            walk(child, f);
        }
    }
}
