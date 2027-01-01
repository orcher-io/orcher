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

/// A run with a long journal, among many short ones: the next event id is
/// read from one entry. get_next_event_id's MAX(event_id) was planned as a
/// scan of every entry of the run when the planner estimated a run at under
/// one entry (V125).
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn the_next_event_id_reads_one_entry_of_a_long_journal() {
    let pool = pool().await;
    let mut tx = many_runs_and_a_long_one(&pool).await;
    let next: i64 = sqlx::query_scalar("SELECT get_next_event_id('wf-long', 'ex-long')")
        .fetch_one(&mut *tx)
        .await
        .expect("next event id");
    assert_eq!(next, TASKS + 1);
    let mut read = Vec::new();
    // The statement inside get_next_event_id, as it is planned there, and the
    // journal repository's own reading of the last entry.
    for (name, statement) in [
        (
            "next",
            "SELECT event_id FROM workflow_execution_journal \
             WHERE workflow_id = $1 AND execution_id = $2 ORDER BY event_id DESC LIMIT 1",
        ),
        (
            "max",
            "SELECT MAX(event_id) FROM workflow_execution_journal \
             WHERE workflow_id = $1 AND execution_id = $2",
        ),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "PREPARE {name}(varchar, varchar) AS {statement}"
        )))
        .execute(&mut *tx)
        .await
        .expect("prepare");
        let plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE {name}('wf-long', 'ex-long')"
        )))
        .fetch_one(&mut *tx)
        .await
        .expect("explain");
        read.push((name, journal_rows_read(&plan[0]["Plan"]), plan));
    }
    tx.rollback().await.expect("roll back");
    for (name, rows_read, plan) in read {
        assert!(
            rows_read <= 1.0,
            "{name}: finding the next event id read {rows_read} of {TASKS} entries:\n{plan:#}"
        );
    }
}

/// A run with a long journal and no answered update: every query and update
/// asked of it reads its last UpdateCompleted entry (V130), and that read
/// finds none without reading the run's entries.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn the_last_answered_update_of_a_long_journal_reads_no_entry() {
    let pool = pool().await;
    let mut tx = many_runs_and_a_long_one(&pool).await;
    // As JournalRepository::last_update_completed asks it.
    sqlx::query(
        "PREPARE last_update(varchar, varchar) AS \
         SELECT MAX(event_id) FROM workflow_execution_journal \
         WHERE workflow_id = $1 AND execution_id = $2 \
           AND event_type = 'UpdateCompleted'",
    )
    .execute(&mut *tx)
    .await
    .expect("prepare");
    let plan: serde_json::Value = sqlx::query_scalar(
        "EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE last_update('wf-long', 'ex-long')",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("explain");
    tx.rollback().await.expect("roll back");
    let rows_read = journal_rows_read(&plan[0]["Plan"]);
    assert!(
        rows_read < 1.0,
        "finding the last answered update read {rows_read} of {TASKS} entries:\n{plan:#}"
    );
}

/// A run that has answered many updates: an update asked again under its id
/// finds that id's UpdateCompleted entry, or that it has none, without
/// reading the run's other answered updates (V135).
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn an_update_found_by_its_id_reads_one_entry_of_many_answered() {
    let pool = pool().await;
    let mut tx = many_runs_and_a_long_one(&pool).await;
    for statement in [
        format!(
            "INSERT INTO workflow_execution_journal \
                 (workflow_id, execution_id, event_id, event_type, payload) \
             SELECT 'wf-long', 'ex-long', {TASKS} + n, 'UpdateCompleted', \
                    jsonb_build_object('update_id', 'u-' || n) \
             FROM generate_series(1, {TASKS}) AS n"
        ),
        "ANALYZE workflow_execution_journal".to_string(),
        // As JournalRepository::update_completed asks it.
        "PREPARE by_id(varchar, varchar, text) AS \
         SELECT event_id, payload FROM workflow_execution_journal \
         WHERE workflow_id = $1 AND execution_id = $2 \
           AND event_type = 'UpdateCompleted' AND payload->>'update_id' = $3 \
           AND octet_length(payload->>'update_id') <= 1024 \
         ORDER BY event_id DESC LIMIT 1"
            .to_string(),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(&*statement))
            .execute(&mut *tx)
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
    let mut read = Vec::new();
    // The first answered, which a walk back from the last reaches last, and
    // one never asked.
    for id in ["u-1", "u-unknown"] {
        let plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE by_id('wf-long', 'ex-long', '{id}')"
        )))
        .fetch_one(&mut *tx)
        .await
        .expect("explain");
        read.push((id, journal_rows_read(&plan[0]["Plan"]), plan));
    }
    tx.rollback().await.expect("roll back");
    for (id, rows_read, plan) in read {
        assert!(
            rows_read <= 1.0,
            "finding update {id} read {rows_read} of {TASKS} answered:\n{plan:#}"
        );
    }
}

/// Entries of a long run: as many as a long workflow's tasks.
const TASKS: i64 = 5_000;

/// A transaction planning in a copy of the journal with all its indexes and
/// statistics of its own, so what other tests leave in the shared table, and
/// when it was last analyzed, cannot change the plan; roll it back. The copy
/// holds many short runs, each with tasks numbered as SDKs number them, and
/// one long run (`wf-long`, `ex-long`) of [`TASKS`] tasks;
/// statements are planned generically.
async fn many_runs_and_a_long_one(pool: &PgPool) -> sqlx::Transaction<'static, sqlx::Postgres> {
    let mut tx = pool.begin().await.expect("a transaction");
    for statement in [
        "CREATE SCHEMA journal_plans".to_string(),
        "CREATE TABLE journal_plans.workflow_execution_journal \
         (LIKE public.workflow_execution_journal INCLUDING ALL)"
            .to_string(),
        "SET LOCAL search_path = journal_plans, public".to_string(),
        "INSERT INTO workflow_execution_journal \
             (workflow_id, execution_id, event_id, event_type, payload) \
         SELECT 'wf-' || r, 'ex-' || r, n, 'TaskCompleted', \
                jsonb_build_object('task_id', 'task-' || n) \
         FROM generate_series(1, 2000) AS r, generate_series(1, 20) AS n"
            .to_string(),
        format!(
            "INSERT INTO workflow_execution_journal \
                 (workflow_id, execution_id, event_id, event_type, payload) \
             SELECT 'wf-long', 'ex-long', n, 'TaskCompleted', \
                    jsonb_build_object('task_id', 'task-' || n) \
             FROM generate_series(1, {TASKS}) AS n"
        ),
        "ANALYZE workflow_execution_journal".to_string(),
        "SET LOCAL plan_cache_mode = force_generic_plan".to_string(),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(&*statement))
            .execute(&mut *tx)
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
    tx
}

/// The lookup a task's completion makes (task_completions.rs): the task's
/// earliest TaskCompleted entry, and its step's StepCompleted entry.
const COMPLETION_LOOKUP: &str = "\
    SELECT tc.result, sc.result \
    FROM (SELECT 1) one \
    LEFT JOIN LATERAL ( \
        SELECT payload->>'result' AS result FROM workflow_execution_journal \
        WHERE workflow_id = $1 AND execution_id = $2 \
          AND event_type = 'TaskCompleted' AND payload->>'task_id' = $3 \
        ORDER BY event_id LIMIT 1 \
    ) tc ON true \
    LEFT JOIN LATERAL ( \
        SELECT payload->'result' AS result FROM workflow_execution_journal \
        WHERE workflow_id = $1 AND execution_id = $2 \
          AND event_type = 'StepCompleted' AND payload->>'step_name' = $3 \
        LIMIT 1 \
    ) sc ON true";

/// A completion's lookup of the task's earlier completion reads that task's
/// entry alone, in a long run among many short ones whose tasks have the
/// same ids, as SDKs number them (`task-1`, `task-2`, ...).
///
/// Without statistics on (workflow_id, execution_id) (V125) the generic plan
/// estimated a run at under one entry, so walking the run in event order cost
/// the same as seeking the task, and PostgreSQL could pick the walk: a
/// completion in a run of 5,000 tasks read all 5,000.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_completion_finds_its_tasks_entry_among_many() {
    let pool = pool().await;
    let mut tx = many_runs_and_a_long_one(&pool).await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "PREPARE lookup(varchar, varchar, varchar) AS {COMPLETION_LOOKUP}"
    )))
    .execute(&mut *tx)
    .await
    .expect("prepare");
    let plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE lookup('wf-long', 'ex-long', 'task-{TASKS}')"
    )))
    .fetch_one(&mut *tx)
    .await
    .expect("explain");
    tx.rollback().await.expect("roll back");

    let rows_read = journal_rows_read(&plan[0]["Plan"]);
    assert!(
        rows_read <= 1.0,
        "finding the task's completion read {rows_read} of {TASKS} entries:\n{plan:#}"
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

/// The journal entries a plan's nodes read: those they returned and those
/// they filtered out.
fn journal_rows_read(plan: &serde_json::Value) -> f64 {
    let mut rows = 0.0;
    walk(plan, &mut |node| {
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
