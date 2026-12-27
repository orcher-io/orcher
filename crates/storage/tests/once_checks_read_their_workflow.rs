//! The once-only checks read the one workflow's rows, however many rows of
//! their kind the table holds.
//!
//! An append that must happen once — a timer started or fired, an event
//! received, a child's outcome — first checks the execution for an entry of
//! its type with the same key. Prepared, that check is planned generically,
//! and with an index on event_type alone the plan scanned every entry of the
//! type in the table and filtered it down to the execution: a check that
//! grew with every workflow ever run (orcher-io/orcher#156). V097 drops that
//! index. Here no such index may come back, and the generic plan of the
//! check must go through an index that leads with the workflow.
//!
//! Starting a timer asks the same of the timer queue, in any status, and the
//! only index leading with the workflow held pending and processing timers
//! alone; the check scanned every fire-timer ever made (#157). V097 indexes
//! the workflow's timers in every status.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-storage --test once_checks_read_their_workflow -- --ignored --test-threads=1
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

/// No index on the journal leads with event_type unless it is partial: a
/// plain one is what generic plans of the check chose and scanned whole.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn no_journal_index_leads_with_event_type_alone() {
    let pool = pool().await;
    let indexes: Vec<String> = sqlx::query_scalar(
        "SELECT i.relname::text \
         FROM pg_index x \
         JOIN pg_class i ON i.oid = x.indexrelid \
         JOIN pg_class t ON t.oid = x.indrelid \
         JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = x.indkey[0] \
         WHERE t.relname = 'workflow_execution_journal' \
           AND a.attname = 'event_type' AND x.indpred IS NULL",
    )
    .fetch_all(&pool)
    .await
    .expect("read the journal's indexes");
    assert!(
        indexes.is_empty(),
        "the journal has an index leading with event_type alone: {indexes:?}"
    );
}

/// And the check's generic plan goes through the execution's own entries.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_once_only_check_is_planned_through_the_execution() {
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
    sqlx::query(
        "PREPARE once_check(text, text, text) AS \
         SELECT EXISTS(SELECT 1 FROM workflow_execution_journal \
          WHERE workflow_id = $1 AND execution_id = $2 \
            AND event_type IN ('TimerStarted') AND payload->>'timer_id' = $3)",
    )
    .execute(&mut *conn)
    .await
    .expect("prepare the check");
    let plan: Vec<String> = sqlx::query_scalar("EXPLAIN EXECUTE once_check('w', 'e', 't')")
        .fetch_all(&mut *conn)
        .await
        .expect("explain the check");
    let _ = sqlx::query("DEALLOCATE once_check")
        .execute(&mut *conn)
        .await;
    let plan = plan.join("\n");

    assert!(
        !plan.contains("idx_journal_event_type"),
        "the check scans every entry of its type in the table:\n{plan}"
    );
    // Any index that leads with the execution reads only its entries: with
    // the run statistics of V125 the planner may take the one on
    // (execution_id, event_id).
    assert!(
        plan.contains("idx_journal_workflow_execution")
            || plan.contains("uq_journal_event_id")
            || plan.contains("idx_journal_event_id")
            || plan.contains("idx_journal_execution_event"),
        "the check does not go through the execution's own entries:\n{plan}"
    );
}

/// Whether a workflow already has a timer of a name is asked of its timers
/// in any status, through an index that holds them all.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_timer_check_is_planned_through_the_workflow() {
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
    sqlx::query(
        "PREPARE timer_check(uuid, text) AS \
         SELECT EXISTS(SELECT 1 FROM timer_queue \
          WHERE workflow_id = $1 AND task_type = 'fire_timer' \
            AND payload->>'timer_name' = $2)",
    )
    .execute(&mut *conn)
    .await
    .expect("prepare the check");
    let plan: Vec<String> = sqlx::query_scalar(
        "EXPLAIN EXECUTE timer_check('00000000-0000-0000-0000-000000000000', 't')",
    )
    .fetch_all(&mut *conn)
    .await
    .expect("explain the check");
    let _ = sqlx::query("DEALLOCATE timer_check")
        .execute(&mut *conn)
        .await;
    let plan = plan.join("\n");

    assert!(
        plan.contains("idx_timer_queue_workflow"),
        "the check does not go through the workflow's own timers:\n{plan}"
    );
}
