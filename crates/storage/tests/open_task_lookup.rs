//! Tasks looked up by key are found through that key, whatever the table's
//! statistics say about status.
//!
//! ANALYZE samples task_executions when the engine is quiet, when every task
//! is finished, so the statistics say no task is ever unfinished. The planner
//! then took each partial index of unfinished tasks for empty and looked a
//! task up by id, or by workflow and task, through one of them, filtering
//! every unfinished task of the deployment to find it (orcher-io/orcher#139).
//! A keyed lookup writes its status test `IS TRUE`, which no partial index
//! takes, so its key's own index answers it.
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

/// The generic plan of `statement` (with `args` to EXPLAIN EXECUTE it).
async fn generic_plan(
    conn: &mut sqlx::PgConnection,
    name: &str,
    statement: &str,
    args: &str,
) -> String {
    sqlx::query(&format!("PREPARE {name} AS {statement}"))
        .execute(&mut *conn)
        .await
        .unwrap_or_else(|e| panic!("prepare {name}: {e}"));
    let plan: Vec<String> = sqlx::query_scalar(&format!("EXPLAIN EXECUTE {name}({args})"))
        .fetch_all(&mut *conn)
        .await
        .unwrap_or_else(|e| panic!("explain {name}: {e}"));
    sqlx::query(&format!("DEALLOCATE {name}"))
        .execute(&mut *conn)
        .await
        .expect("deallocate");
    plan.join("\n")
}

/// Whether `plan` finds its rows with every one of `columns` in an index
/// condition, rather than filtering them out of a wider scan.
fn seeks(plan: &str, columns: &[&str]) -> bool {
    plan.lines().any(|line| {
        line.contains("Index Cond") && columns.iter().all(|column| line.contains(column))
    })
}

const ID: &str = "'00000000-0000-0000-0000-000000000000'";

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn keyed_lookups_seek_their_key_when_statistics_say_every_task_is_finished() {
    let pool = pool().await;
    let mut tx = pool.begin().await.expect("a transaction");
    // A copy of the table with all its indexes, in a schema of its own, so
    // the statistics made here touch no other test. All of it is rolled back.
    for statement in [
        "CREATE SCHEMA keyed_lookups",
        "CREATE TABLE keyed_lookups.task_executions \
         (LIKE public.task_executions INCLUDING ALL)",
        "SET LOCAL search_path = keyed_lookups, public",
        // The quiet engine ANALYZE sees: every task finished.
        "INSERT INTO task_executions (id, task_id, task_type, workflow_id, execution_id, \
             task_queue, status, scheduled_at, started_at, completed_at, attempt_number) \
         SELECT gen_random_uuid(), 'task-' || (n % 100), 'work', w, w, 'queue', \
                'completed', NOW(), NOW(), NOW(), 1 \
         FROM generate_series(1, 20000) AS n, \
              LATERAL (SELECT md5((n / 100)::text)::uuid AS w) AS workflow",
        "ANALYZE task_executions",
        "SET LOCAL plan_cache_mode = force_generic_plan",
    ] {
        sqlx::query(statement)
            .execute(&mut *tx)
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }

    // What the statistics do to a status test the planner can match to a
    // partial index: the lookup by id walks unfinished tasks instead.
    let unpinned = generic_plan(
        &mut tx,
        "unpinned",
        "SELECT id FROM task_executions WHERE id = $1 AND status = 'scheduled'",
        ID,
    )
    .await;
    assert!(
        !seeks(&unpinned, &["id = $1"]),
        "the statistics no longer mislead the planner, so this test proves nothing:\n{unpinned}"
    );

    // The shapes the engine's lookups by key take.
    let lookups = [
        (
            "by_id_scheduled",
            "SELECT t.id FROM task_executions t \
             WHERE t.id = $1 AND (t.status = 'scheduled') IS TRUE FOR UPDATE",
            ID.to_string(),
            vec!["id = $1"],
        ),
        (
            "by_id_started",
            "UPDATE task_executions SET updated_at = NOW() \
             WHERE id = $1 AND (status = 'started') IS TRUE",
            ID.to_string(),
            vec!["id = $1"],
        ),
        (
            "by_id_open",
            "UPDATE task_executions SET updated_at = NOW() \
             WHERE id = $1 AND (status IN ('scheduled', 'started')) IS TRUE",
            ID.to_string(),
            vec!["id = $1"],
        ),
        (
            "first_dispatch",
            "UPDATE task_executions SET last_dispatched_at = NOW() \
             WHERE id = $1 AND (status = 'scheduled') IS TRUE \
               AND attempt_number = 1 AND last_dispatched_at IS NULL",
            ID.to_string(),
            vec!["id = $1"],
        ),
        (
            "still_scheduled",
            "SELECT id FROM task_executions \
             WHERE id = ANY($1) AND (status = 'scheduled') IS TRUE",
            format!("ARRAY[{ID}]::uuid[]"),
            vec!["id = ANY"],
        ),
        (
            "open_attempt",
            "SELECT EXISTS (SELECT 1 FROM task_executions \
              WHERE workflow_id = $1 AND task_id = $2 \
                AND (status IN ('scheduled', 'started')) IS TRUE)",
            format!("{ID}, 'task-0'"),
            vec!["workflow_id = $1", "task_id"],
        ),
    ];
    for (name, statement, args, key) in lookups {
        let plan = generic_plan(&mut tx, name, statement, &args).await;
        assert!(seeks(&plan, &key), "{name} does not seek {key:?}:\n{plan}");
    }
    tx.rollback().await.expect("roll back");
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
