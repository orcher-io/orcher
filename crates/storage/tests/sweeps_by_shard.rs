//! Engines that share a database split its sweeps by shard: each sweeps the
//! rows of runs on its own shards. Rows that carry no shard of their own (a
//! task, a matching row) go by their workflow's.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-storage --test sweeps_by_shard -- --ignored --test-threads=1
//! ```

use std::sync::Arc;
use std::time::Duration;

use orcher_storage::repositories::domains::matching::{MatchTask, MatchingStore, PgMatchingStore};
use orcher_storage::repositories::domains::task_execution::TaskExecutionRepository;
use orcher_storage::sharding::{ClaimBounds, ClaimScope};
use sqlx::PgPool;
use uuid::Uuid;

const NAMESPACE: &str = "default";

/// The engine owning the lower half of the shard space.
#[derive(Debug)]
struct LowerHalf;

impl ClaimScope for LowerHalf {
    fn owned_ranges(&self) -> Vec<(i32, i32)> {
        vec![(0, 2047)]
    }
}

async fn pool() -> PgPool {
    let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
        "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
    });
    let pool = PgPool::connect(&url).await.expect("test database");
    orcher_storage::setup::run_migrations(&pool)
        .await
        .expect("apply migrations");
    pool
}

/// A run on `task_queue`, on `shard`, in `status`.
async fn run(pool: &PgPool, task_queue: &str, shard: i32, status: &str) -> Uuid {
    let id = Uuid::new_v4();
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_version, namespace,
            task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps, shard_id
        )
        VALUES ($1, $2, $1, 'swept', '1.0.0', $3, $4, $5,
                '{}', '{}', '{}', '{}', 0, 0, 0, 0, $6)
        "#,
    )
    .bind(id)
    .bind(Uuid::new_v4().to_string())
    .bind(NAMESPACE)
    .bind(task_queue)
    .bind(status)
    .bind(shard)
    .execute(pool)
    .await
    .expect("insert a run");
    id
}

/// A task of `workflow`, scheduled.
async fn scheduled_task(pool: &PgPool, task_queue: &str, workflow: Uuid) -> Uuid {
    let id = Uuid::new_v4();
    sqlx::query(
        r#"
        INSERT INTO task_executions (
            id, task_id, task_type, workflow_id, execution_id, task_queue, namespace,
            attempt_number, status, scheduled_at, task_token
        )
        VALUES ($1, 'step_0', 'Step', $2, $3, $4, $5, 1, 'scheduled', NOW(), $6)
        "#,
    )
    .bind(id)
    .bind(workflow)
    .bind(Uuid::new_v4())
    .bind(task_queue)
    .bind(NAMESPACE)
    .bind(Uuid::new_v4().to_string())
    .execute(pool)
    .await
    .expect("insert a task");
    id
}

async fn task_status(pool: &PgPool, id: Uuid) -> String {
    sqlx::query_scalar("SELECT status::text FROM task_executions WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn clean(pool: &PgPool, task_queue: &str) {
    for sql in [
        "DELETE FROM matching_partitions WHERE task_queue = $1",
        "DELETE FROM task_executions WHERE task_queue = $1",
        "DELETE FROM workflow_executions WHERE task_queue = $1",
    ] {
        sqlx::query(sql)
            .bind(task_queue)
            .execute(pool)
            .await
            .unwrap();
    }
}

fn queue() -> String {
    format!("swept-{}", Uuid::new_v4().simple())
}

/// The tasks left scheduled by ended runs are ended by the engine owning
/// the run's shard, and only by it.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn the_tasks_of_ended_runs_are_ended_by_their_owner() {
    let pool = pool().await;
    let task_queue = queue();
    let mine = scheduled_task(
        &pool,
        &task_queue,
        run(&pool, &task_queue, 10, "completed").await,
    )
    .await;
    let theirs = scheduled_task(
        &pool,
        &task_queue,
        run(&pool, &task_queue, 3000, "completed").await,
    )
    .await;

    let scope: Arc<dyn ClaimScope> = Arc::new(LowerHalf);
    let lower = ClaimBounds::params(ClaimBounds::for_owned(Some(&scope)).as_ref());
    TaskExecutionRepository::cancel_scheduled_of_ended_runs_on(&pool, 100_000, &lower)
        .await
        .expect("sweep");
    assert_eq!(task_status(&pool, mine).await, "cancelled");
    assert_eq!(task_status(&pool, theirs).await, "scheduled");

    // With no filter, every one.
    TaskExecutionRepository::cancel_scheduled_of_ended_runs_on(
        &pool,
        100_000,
        &(None, None, None, None),
    )
    .await
    .expect("sweep");
    assert_eq!(task_status(&pool, theirs).await, "cancelled");
    clean(&pool, &task_queue).await;
}

/// A lapsed matching lease is returned by the engine owning the run's shard;
/// a task whose workflow is not there to read is returned by any engine.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn lapsed_leases_are_returned_by_their_owner() {
    let pool = pool().await;
    let task_queue = queue();
    let store = PgMatchingStore::new(pool.clone());
    let mine = run(&pool, &task_queue, 10, "running").await;
    let theirs = run(&pool, &task_queue, 3000, "running").await;
    let nobodys = Uuid::new_v4();
    for workflow_id in [mine, theirs, nobodys] {
        store
            .enqueue(&MatchTask {
                task_id: Uuid::new_v4(),
                namespace: NAMESPACE.to_string(),
                task_queue: task_queue.clone(),
                workflow_id,
                payload: serde_json::json!({}),
                organization_id: None,
            })
            .await
            .unwrap();
    }
    for _ in 0..3 {
        store
            .claim(NAMESPACE, &task_queue, "w", Duration::ZERO, None)
            .await
            .unwrap()
            .expect("a task");
    }
    tokio::time::sleep(Duration::from_millis(50)).await;

    let lower = PgMatchingStore::new(pool.clone());
    lower.set_claim_scope(Arc::new(LowerHalf));
    lower.reclaim_expired(100_000).await.unwrap();

    let ready: Vec<Uuid> = sqlx::query_scalar(
        "SELECT workflow_id FROM matching_partitions WHERE task_queue = $1 AND status = 'ready' \
         ORDER BY workflow_id",
    )
    .bind(&task_queue)
    .fetch_all(&pool)
    .await
    .unwrap();
    let mut expected = vec![mine, nobodys];
    expected.sort();
    assert_eq!(
        ready, expected,
        "another engine's lease is its own to return"
    );
    clean(&pool, &task_queue).await;
}

/// Two engines sweep the same rows while ownership is unknown, and claims
/// take those rows meanwhile. A sweep skips a lapsed lease another statement
/// holds rather than waiting on it, so no two statements wait on each
/// other's rows; the next sweep returns it.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_lapsed_lease_another_statement_holds_is_left_to_the_next_sweep() {
    let pool = pool().await;
    let task_queue = queue();
    let store = PgMatchingStore::new(pool.clone());
    for _ in 0..2 {
        store
            .enqueue(&MatchTask {
                task_id: Uuid::new_v4(),
                namespace: NAMESPACE.to_string(),
                task_queue: task_queue.clone(),
                workflow_id: Uuid::new_v4(),
                payload: serde_json::json!({}),
                organization_id: None,
            })
            .await
            .unwrap();
    }
    for _ in 0..2 {
        store
            .claim(NAMESPACE, &task_queue, "w", Duration::ZERO, None)
            .await
            .unwrap()
            .expect("a task");
    }
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut holder = pool.begin().await.unwrap();
    sqlx::query(
        "SELECT 1 FROM matching_partitions WHERE task_id = \
         (SELECT task_id FROM matching_partitions WHERE task_queue = $1 LIMIT 1) FOR UPDATE",
    )
    .bind(&task_queue)
    .execute(&mut *holder)
    .await
    .unwrap();

    let first = tokio::time::timeout(Duration::from_secs(5), store.reclaim_expired(100_000))
        .await
        .expect("the sweep waited for the held row")
        .unwrap();
    holder.rollback().await.unwrap();
    let second = store.reclaim_expired(100_000).await.unwrap();

    let ready: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM matching_partitions WHERE task_queue = $1 AND status = 'ready'",
    )
    .bind(&task_queue)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(ready, 2, "both leases are returned in the end");
    assert!(first >= 1, "the free lease is returned by the first sweep");
    assert!(second >= 1, "the held one by the next");
    clean(&pool, &task_queue).await;
}
