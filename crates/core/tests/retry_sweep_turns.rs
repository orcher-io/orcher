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

/// Another organization's few retries, due after a large backlog of one
/// organization's, are in the first sweep all the same, and so are the
/// retries of rows stamped with no organization.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn one_organizations_backlog_does_not_hold_back_anothers_retries() {
    let pool = pool().await;
    let scheduler = TaskRetryScheduler::new(pool.clone());
    // Planned while there is nothing to find.
    assert!(scheduler
        .find_ready_retries()
        .await
        .expect("sweep")
        .is_empty());

    let busy = Some(Uuid::new_v4());
    ready(&pool, busy, 20_000, 60_000).await;
    let theirs = ready(&pool, Some(Uuid::new_v4()), 5, 1_000).await;
    let unstamped = ready(&pool, None, 3, 1_000).await;

    let started = Instant::now();
    let found = scheduler.find_ready_retries().await.expect("sweep");
    let took = started.elapsed();
    let ids: Vec<Uuid> = found.iter().map(|t| t.id.as_uuid()).collect();
    assert_eq!(ids.len(), 100);
    for id in theirs.iter().chain(&unstamped) {
        assert!(ids.contains(id), "{id} waits behind the backlog");
    }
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
