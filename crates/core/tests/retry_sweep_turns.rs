//! The once-a-second retry sweep takes turns between organizations: one
//! organization's backlog of ready retries delays only its own, and no
//! sweep reads that backlog whole.
//!
//! Requires PostgreSQL (TEST_DATABASE_URL). Each test removes the scheduled
//! retries it finds first, so run them one at a time.

use std::str::FromStr;
use std::time::{Duration, Instant};

use orcher_core::retries::TaskRetryScheduler;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;
use uuid::Uuid;

/// A pool whose statements are planned once, generically, as a long-lived
/// engine's cached plans are; migrated, with no scheduled retries left.
async fn pool() -> PgPool {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL");
    let options = PgConnectOptions::from_str(&url)
        .expect("TEST_DATABASE_URL")
        .options([("plan_cache_mode", "force_generic_plan")]);
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options)
        .await
        .expect("connect");
    orcher_storage::setup::run_migrations(&pool)
        .await
        .expect("apply migrations");
    sqlx::query("DELETE FROM task_executions WHERE status = 'scheduled' AND attempt_number > 1")
        .execute(&pool)
        .await
        .expect("no scheduled retries");
    // Nor the index entries of the rows an earlier test deleted.
    sqlx::query("VACUUM task_executions")
        .execute(&pool)
        .await
        .expect("vacuum");
    pool
}

/// `count` ready retries of `organization`, due `ago_ms` ago and one
/// millisecond apart, the earliest first. Returns their ids.
async fn ready(pool: &PgPool, organization: Option<Uuid>, count: usize, ago_ms: i64) -> Vec<Uuid> {
    let ids: Vec<Uuid> = (0..count).map(|_| Uuid::new_v4()).collect();
    sqlx::query(
        "INSERT INTO task_executions (id, task_id, task_type, workflow_id, execution_id, \
         task_queue, namespace, attempt_number, status, scheduled_at, organization_id) \
         SELECT id, 'step', 'Echo', gen_random_uuid(), gen_random_uuid(), 'sweep-turns', \
                'default', 2, 'scheduled', \
                NOW() - make_interval(secs => ($2 - n) / 1000.0), $3 \
         FROM UNNEST($1::uuid[]) WITH ORDINALITY AS r(id, n)",
    )
    .bind(&ids)
    .bind(ago_ms as f64)
    .bind(organization)
    .execute(pool)
    .await
    .expect("ready retries");
    ids
}

/// How many sequential scans of task_executions there have been, and how
/// many index entries of it have been read, once this session's counts are
/// in.
async fn table_reads(pool: &PgPool) -> (i64, i64) {
    tokio::time::sleep(Duration::from_millis(1200)).await;
    // Every connection's counts, not only one's: an idle connection sends
    // its own only every few seconds, so what it did before (the clean-up
    // in `pool`, the inserts) could otherwise be counted as the sweep's.
    let mut connections = Vec::new();
    for _ in 0..pool.options().get_max_connections() {
        connections.push(pool.acquire().await.expect("connection"));
    }
    for connection in &mut connections {
        sqlx::query("SELECT pg_stat_force_next_flush()")
            .execute(&mut **connection)
            .await
            .ok();
        // The flush happens as the next statement ends.
        sqlx::query("SELECT 1")
            .execute(&mut **connection)
            .await
            .ok();
    }
    drop(connections);
    sqlx::query_as(
        "SELECT seq_scan, COALESCE(idx_tup_fetch, 0) + \
                (SELECT COALESCE(sum(idx_tup_read), 0)::int8 FROM pg_stat_user_indexes \
                 WHERE relname = 'task_executions') \
         FROM pg_stat_user_tables WHERE relname = 'task_executions'",
    )
    .fetch_one(pool)
    .await
    .expect("table statistics")
}

/// Another organization's few retries, due after a large backlog of one
/// organization's, are in the first sweep all the same, and so are the
/// retries of rows stamped with no organization.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn one_organizations_backlog_does_not_hold_back_anothers_retries() {
    backlog_of_one_organization(false).await;
}

/// The same, with the plans made from statistics of a table that holds
/// other rows (first attempts) but no scheduled retries, as an engine's are once the table
/// has been analyzed before a backlog builds up.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn one_organizations_backlog_is_read_in_turns_with_statistics_from_before_it() {
    backlog_of_one_organization(true).await;
}

async fn backlog_of_one_organization(analyzed: bool) {
    let pool = pool().await;
    if analyzed {
        sqlx::query(
            "INSERT INTO task_executions (id, task_id, task_type, workflow_id, execution_id, \
             task_queue, namespace, attempt_number, status, scheduled_at, organization_id) \
             SELECT gen_random_uuid(), 'step', 'Echo', gen_random_uuid(), gen_random_uuid(), \
                    'sweep-turns', 'default', 1, 'scheduled', NOW(), gen_random_uuid() \
             FROM generate_series(1, 20000)",
        )
        .execute(&pool)
        .await
        .expect("other rows");
        sqlx::query("ANALYZE task_executions")
            .execute(&pool)
            .await
            .expect("analyze");
    }
    let scheduler = TaskRetryScheduler::new(pool.clone());
    // Planned while there is nothing to find.
    assert!(scheduler
        .find_ready_retries()
        .await
        .expect("sweep")
        .is_empty());

    let busy = Some(Uuid::new_v4());
    ready(&pool, busy, 200_000, 400_000).await;
    let theirs = ready(&pool, Some(Uuid::new_v4()), 5, 1_000).await;
    let unstamped = ready(&pool, None, 3, 1_000).await;

    // No ANALYZE since: the plans still take the table for empty.
    let before = table_reads(&pool).await;
    let started = Instant::now();
    let found = scheduler.find_ready_retries().await.expect("sweep");
    let took = started.elapsed();
    let after = table_reads(&pool).await;
    let ids: Vec<Uuid> = found.iter().map(|t| t.id.as_uuid()).collect();
    assert_eq!(ids.len(), 100);
    for id in theirs.iter().chain(&unstamped) {
        assert!(ids.contains(id), "{id} waits behind the backlog");
    }
    assert_eq!(after.0, before.0, "no sequential scan of task_executions");
    assert!(
        after.1 - before.1 < 5_000,
        "the sweep read {} index entries",
        after.1 - before.1
    );
    assert!(took < Duration::from_millis(500), "the sweep took {took:?}");
    sqlx::query("DELETE FROM task_executions WHERE task_queue = 'sweep-turns'")
        .execute(&pool)
        .await
        .unwrap();
}

/// With more organizations than one sweep lists, the next sweep lists the
/// ones after, so every organization's retries are reached.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn organizations_past_one_sweeps_list_are_reached_by_the_next() {
    let pool = pool().await;
    let scheduler = TaskRetryScheduler::new(pool.clone());
    let mut all = Vec::new();
    for _ in 0..150 {
        all.extend(ready(&pool, Some(Uuid::new_v4()), 1, 1_000).await);
    }
    let first = scheduler.find_ready_retries().await.expect("sweep");
    let second = scheduler.find_ready_retries().await.expect("sweep");
    let mut seen: Vec<Uuid> = first
        .iter()
        .chain(&second)
        .map(|t| t.id.as_uuid())
        .collect();
    assert_eq!(first.len(), 100);
    seen.sort();
    seen.dedup();
    all.sort();
    assert_eq!(seen, all, "two sweeps reach all 150 organizations");
    sqlx::query("DELETE FROM task_executions WHERE task_queue = 'sweep-turns'")
        .execute(&pool)
        .await
        .unwrap();
}

/// With many organizations whose retries are not due yet, a retry that is
/// ready is found by the next sweep, not after the sweep has listed them
/// all: while fewer than the budget are ready, the sweep takes them as they
/// come.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_ready_retry_among_many_organizations_not_due_is_found_at_once() {
    let pool = pool().await;
    let scheduler = TaskRetryScheduler::new(pool.clone());
    sqlx::query(
        "INSERT INTO task_executions (id, task_id, task_type, workflow_id, execution_id, \
         task_queue, namespace, attempt_number, status, scheduled_at, organization_id) \
         SELECT gen_random_uuid(), 'step', 'Echo', gen_random_uuid(), gen_random_uuid(), \
                'sweep-turns', 'default', 2, 'scheduled', NOW() + interval '1 hour', \
                gen_random_uuid() \
         FROM generate_series(1, 3000)",
    )
    .execute(&pool)
    .await
    .expect("retries due in an hour");
    let one = ready(&pool, Some(Uuid::from_u128(u128::MAX - 1)), 1, 1_000).await;
    let found = scheduler.find_ready_retries().await.expect("sweep");
    assert_eq!(
        found.iter().map(|t| t.id.as_uuid()).collect::<Vec<_>>(),
        one
    );
    sqlx::query("DELETE FROM task_executions WHERE task_queue = 'sweep-turns'")
        .execute(&pool)
        .await
        .unwrap();
}

/// Once more are ready than the budget, every sweep still hands out the
/// whole budget, whatever the list of organizations holds: organizations
/// with nothing ready, exactly as many busy ones as a list takes, or more.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn every_sweep_hands_out_the_budget_while_more_are_ready() {
    for (case, not_due, busy) in [
        ("1 busy, 3,000 not due", 3_000, 1usize),
        ("exactly 100 busy", 0, 100),
        ("200 busy", 0, 200),
    ] {
        let pool = pool().await;
        let scheduler = TaskRetryScheduler::new(pool.clone());
        sqlx::query(
            "INSERT INTO task_executions (id, task_id, task_type, workflow_id, execution_id, \
             task_queue, namespace, attempt_number, status, scheduled_at, organization_id) \
             SELECT gen_random_uuid(), 'step', 'Echo', gen_random_uuid(), gen_random_uuid(), \
                    'sweep-turns', 'default', 2, 'scheduled', NOW() + interval '1 hour', \
                    gen_random_uuid() \
             FROM generate_series(1, $1::int4)",
        )
        .bind(not_due)
        .execute(&pool)
        .await
        .expect("retries due in an hour");
        for _ in 0..busy {
            ready(&pool, Some(Uuid::new_v4()), 10_000 / busy, 60_000).await;
        }
        let mut handed = Vec::new();
        for _ in 0..40 {
            let found = scheduler.find_ready_retries().await.expect("sweep");
            handed.push(found.len());
            let ids: Vec<Uuid> = found.iter().map(|t| t.id.as_uuid()).collect();
            sqlx::query("DELETE FROM task_executions WHERE id = ANY($1)")
                .bind(&ids)
                .execute(&pool)
                .await
                .unwrap();
        }
        assert!(handed.iter().all(|n| *n == 100), "{case}: {handed:?}");
        sqlx::query("DELETE FROM task_executions WHERE task_queue = 'sweep-turns'")
            .execute(&pool)
            .await
            .unwrap();
    }
}
