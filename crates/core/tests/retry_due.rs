//! Retries an engine scheduled are handed out when they come due, each read
//! from its own workflow's database.

use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use orcher_cluster::MultiPoolRouter;
use orcher_core::retries::TaskRetryScheduler;
use orcher_storage::sharding::database_health;
use orcher_storage::sharding::ShardPoolResolver;
use sqlx::postgres::PgConnectOptions;
use sqlx::PgPool;
use uuid::Uuid;

async fn pool() -> PgPool {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL");
    PgPool::connect(&url).await.expect("connect")
}

/// With one of two databases down, a due retry on the other is still read
/// at once: the down one is passed over when it is known to be down, and
/// its failure does not keep the other's retry back before it is.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_due_retry_is_read_while_another_database_is_down() {
    let pool = pool().await;
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL");
    let down_options = PgConnectOptions::from_str(&url)
        .expect("TEST_DATABASE_URL")
        .database("orcher_retry_due_down");
    let down = database_health::nowhere_pool(down_options);
    let router = Arc::new(MultiPoolRouter::with_vshards(
        vec![pool.clone(), down.clone()],
        16,
    ));
    // A workflow id whose runs the router places on the database `name`.
    let on = |name: &str| loop {
        let id = Uuid::new_v4();
        if router
            .pool_for_workflow(None, id)
            .connect_options()
            .get_database()
            == Some(name)
        {
            break id;
        }
    };
    let here_name = pool
        .connect_options()
        .get_database()
        .unwrap_or_default()
        .to_string();
    let (here, there) = (on(&here_name), on("orcher_retry_due_down"));
    let scheduler = TaskRetryScheduler::new(pool.clone());
    scheduler.set_shard_resolver(router.clone());

    let retry = Uuid::new_v4();
    let execution_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO task_executions (id, task_id, task_type, workflow_id, execution_id, \
         task_queue, namespace, attempt_number, status, scheduled_at) \
         VALUES ($1, 'due', 'Echo', $2, $3, 'retry-due', 'default', 2, 'scheduled', \
                 NOW() - interval '1 second')",
    )
    .bind(retry)
    .bind(here)
    .bind(execution_id)
    .execute(&pool)
    .await
    .expect("a due retry");
    let elsewhere = Uuid::new_v4();
    let due = [(elsewhere, there), (retry, here)];

    // Not yet known to be down: its request fails at once, and is passed.
    let started = Instant::now();
    let before = scheduler.find_due_retries(&due).await;
    let before_took = started.elapsed();

    // Known to be down: not asked at all.
    let options = down.connect_options();
    let place_of_down = format!(
        "{}:{}/{}",
        options.get_host(),
        options.get_port(),
        options.get_database().unwrap_or_default()
    );
    database_health::mark_down_for_test(&place_of_down);
    let started = Instant::now();
    let while_down = scheduler.find_due_retries(&due).await;
    let down_took = started.elapsed();
    database_health::mark_up_for_test(&place_of_down);

    sqlx::query("DELETE FROM task_executions WHERE id = $1")
        .bind(retry)
        .execute(&pool)
        .await
        .unwrap();
    for (found, took) in [(before, before_took), (while_down, down_took)] {
        assert_eq!(
            found.iter().map(|t| t.id.as_uuid()).collect::<Vec<_>>(),
            vec![retry]
        );
        assert!(took < Duration::from_secs(1), "{took:?}");
    }
}
