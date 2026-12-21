//! The timeout watcher's workflow sweeps read open runs, not the history.
//!
//! Every few seconds the watcher looks for runs past their execution or run
//! timeout, and for cancelled runs past their cleanup deadline. Both asked
//! for runs whose status was not one a run ends in, a `NOT IN` that Postgres
//! can only check row by row: the first read every run the database ever
//! held, the second every run ever given a cancel deadline, since a run keeps
//! its deadline after it ends. Their reads grew with the history.
//!
//! The test seeds a history of ended runs beside two open runs due for each
//! sweep, runs one pass of the watcher on a pool of its own, and counts the
//! rows of `workflow_executions` read meanwhile. The statistics are reported
//! when a connection ends, so the pool is closed before the count is taken.
//!
//! Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test sweeps_read_open_runs -- --ignored --test-threads=1
//! ```

use std::time::Duration;

use orcher_core::retries::timeout_watcher::{TimeoutWatcher, TimeoutWatcherConfig};
use sqlx::PgPool;

/// Runs that ended, every one of them with a cancel deadline long past.
const HISTORY: i32 = 40_000;
/// The name of every run this test writes, so cleanup finds them.
const NAME: &str = "sweeps_read_open_runs";

fn database_url() -> String {
    std::env::var("TEST_DATABASE_URL")
        .unwrap_or_else(|_| "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string())
}

async fn pool(max_connections: u32) -> PgPool {
    sqlx::postgres::PgPoolOptions::new()
        .max_connections(max_connections)
        .connect(&database_url())
        .await
        .expect("connect to the test database")
}

/// Rows of `workflow_executions` read so far, by index and by scan.
async fn rows_read(pool: &PgPool) -> i64 {
    sqlx::query_scalar(
        "SELECT COALESCE(idx_tup_fetch, 0) + COALESCE(seq_tup_read, 0) \
         FROM pg_stat_user_tables WHERE relname = 'workflow_executions'",
    )
    .fetch_one(pool)
    .await
    .expect("read the run statistics")
}

/// [`rows_read`] once it has stopped moving: a backend reports what it read
/// when it ends, a moment after it closes.
async fn settled_rows_read(pool: &PgPool) -> i64 {
    let mut read = rows_read(pool).await;
    let mut steady = 0;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let now = rows_read(pool).await;
        steady = if now == read { steady + 1 } else { 0 };
        read = now;
        if steady == 3 {
            return read;
        }
    }
    panic!("the run statistics never settled");
}

async fn cleanup(pool: &PgPool) {
    sqlx::query("DELETE FROM workflow_executions WHERE workflow_name = $1")
        .bind(NAME)
        .execute(pool)
        .await
        .expect("clean up the runs");
}

/// Insert runs with the status given, submitted `age_secs` ago, with an
/// execution timeout of `timeout_secs` and a cancel deadline `deadline_ago`
/// seconds ago (none if `None`). Returns their execution ids.
async fn runs(
    pool: &PgPool,
    count: i32,
    status: &str,
    age_secs: f64,
    timeout_secs: i32,
    deadline_ago: Option<f64>,
) -> Vec<String> {
    let ended = !matches!(status, "running" | "pending");
    sqlx::query_scalar(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_name, workflow_version, namespace, task_queue,
            status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps,
            submitted_at, started_at, completed_at, timeout_secs,
            cancelled_at, cancel_deadline, retries_settled_at
        )
        SELECT id, id::text, $1, '1.0.0', 'default', 'sweeps-read-open-runs', $2,
               '{}', '{}', '{}', '{}', 0, 0, 0, 0,
               NOW() - make_interval(secs => $3), NOW() - make_interval(secs => $3),
               CASE WHEN $6 THEN NOW() - make_interval(secs => $3) + INTERVAL '1 second' END,
               $4,
               CASE WHEN $5::float8 IS NOT NULL THEN NOW() - make_interval(secs => $5) END,
               CASE WHEN $5::float8 IS NOT NULL
                    THEN NOW() - make_interval(secs => $5) + INTERVAL '1 second' END,
               CASE WHEN $6 THEN NOW() END
        FROM (SELECT gen_random_uuid() AS id FROM generate_series(1, $7)) r
        RETURNING execution_id
        "#,
    )
    .bind(NAME)
    .bind(status)
    .bind(age_secs)
    .bind(timeout_secs)
    .bind(deadline_ago)
    .bind(ended)
    .bind(count)
    .fetch_all(pool)
    .await
    .expect("seed runs")
}

async fn status_of(pool: &PgPool, execution_id: &str) -> String {
    sqlx::query_scalar("SELECT status FROM workflow_executions WHERE execution_id = $1")
        .bind(execution_id)
        .fetch_one(pool)
        .await
        .expect("read the run's status")
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn the_workflow_sweeps_read_open_runs_not_the_history() {
    let setup = pool(2).await;
    orcher_storage::setup::run_migrations(&setup)
        .await
        .expect("apply migrations");
    cleanup(&setup).await;

    // The history: runs that ended long ago, each cancelled with a cleanup
    // deadline long past, as a cancelled run keeps it.
    runs(
        &setup,
        HISTORY,
        "cancelled",
        30.0 * 86_400.0,
        3_600,
        Some(29.0 * 86_400.0),
    )
    .await;
    // Two open runs, older than anything else so each heads its sweep's
    // batch: one past its execution timeout, one past its cleanup deadline.
    let timed_out = runs(&setup, 1, "running", 400.0 * 86_400.0, 60, None).await;
    let terminated = runs(&setup, 1, "running", 1.0, 3_600, Some(400.0 * 86_400.0)).await;
    sqlx::query("ANALYZE workflow_executions")
        .execute(&setup)
        .await
        .expect("analyze the runs");
    setup.close().await;

    let observer = pool(1).await;
    let before = settled_rows_read(&observer).await;

    let watcher_pool = pool(2).await;
    TimeoutWatcher::new(
        watcher_pool.clone(),
        TimeoutWatcherConfig {
            enable_schedule_to_start: false,
            enable_start_to_close: false,
            enable_heartbeat: false,
            enable_workflow_timeout: true,
            grace_period_secs: 0,
            ..Default::default()
        },
    )
    .check_timeouts()
    .await
    .expect("one pass of the watcher");
    watcher_pool.close().await;
    let read = settled_rows_read(&observer).await - before;

    let timed_out_status = status_of(&observer, &timed_out[0]).await;
    let terminated_status = status_of(&observer, &terminated[0]).await;
    cleanup(&observer).await;

    assert_eq!(
        timed_out_status, "timed_out",
        "the run past its timeout is ended"
    );
    assert_eq!(
        terminated_status, "terminated",
        "the run past its deadline is ended"
    );
    // Open runs left by other tests are read too; the history never is.
    // Reading it once, as both sweeps did, costs 2 × HISTORY.
    let bound = i64::from(HISTORY / 2);
    assert!(
        read < bound,
        "one pass read {read} runs beside a history of {HISTORY} ended runs; \
         fewer than {bound} were expected"
    );
}
