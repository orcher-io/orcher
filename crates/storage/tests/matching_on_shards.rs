//! The matching store over several shard databases: a task waits on its
//! workflow's database, and claims, acks and sweeps reach every database.
//! In a cluster an engine claims from its own shards' databases first and
//! sweeps only those.
//!
//! Requires PostgreSQL. A second database beside the test one is created
//! and migrated on first use. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-storage --test matching_on_shards -- --ignored --test-threads=1
//! ```

use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use orcher_storage::repositories::domains::matching::{MatchTask, MatchingStore, PgMatchingStore};
use orcher_storage::sharding::{ClaimScope, ShardPoolResolver};
use sqlx::postgres::PgConnectOptions;
use sqlx::PgPool;
use uuid::Uuid;

const NAMESPACE: &str = "default";

/// Two shard databases; a workflow's is chosen by its id's first byte.
#[derive(Debug)]
struct TwoDatabases([PgPool; 2]);

impl TwoDatabases {
    fn index_of(workflow_id: Uuid) -> usize {
        (workflow_id.as_bytes()[0] % 2) as usize
    }
}

impl ShardPoolResolver for TwoDatabases {
    fn pool_for_workflow(&self, _: Option<Uuid>, workflow_id: Uuid) -> &PgPool {
        &self.0[Self::index_of(workflow_id)]
    }
    fn all_pools(&self) -> Vec<&PgPool> {
        self.0.iter().collect()
    }
    fn shard_of(&self, workflow_id: Uuid) -> i32 {
        Self::index_of(workflow_id) as i32
    }
    fn pools_for_shard(&self, shard_id: i32) -> Vec<&PgPool> {
        vec![&self.0[shard_id as usize]]
    }
}

/// The test database and a second one beside it, both migrated.
async fn databases() -> [PgPool; 2] {
    let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
        "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
    });
    let first = PgPool::connect(&url).await.expect("test database");
    let options = PgConnectOptions::from_str(&url).expect("TEST_DATABASE_URL");
    let second_name = format!(
        "{}_matching_shard",
        options.get_database().unwrap_or("orcher_test")
    );
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = $1)")
            .bind(&second_name)
            .fetch_one(&first)
            .await
            .unwrap();
    if !exists {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE DATABASE \"{second_name}\""
        )))
        .execute(&first)
        .await
        .expect("create the second database");
    }
    let second = PgPool::connect_with(options.database(&second_name))
        .await
        .expect("second database");
    for pool in [&first, &second] {
        orcher_storage::setup::run_migrations(pool)
            .await
            .expect("apply migrations");
    }
    [first, second]
}

/// A store over both databases.
fn store(databases: &[PgPool; 2]) -> PgMatchingStore {
    let store = PgMatchingStore::new(databases[0].clone());
    store.set_shard_resolver(Arc::new(TwoDatabases(databases.clone())));
    store
}

/// A workflow id whose tasks wait on database `index`.
fn workflow_on(index: usize) -> Uuid {
    loop {
        let id = Uuid::new_v4();
        if TwoDatabases::index_of(id) == index {
            return id;
        }
    }
}

fn task(task_queue: &str, workflow_id: Uuid, priority: i32) -> MatchTask {
    MatchTask {
        task_id: Uuid::new_v4(),
        namespace: NAMESPACE.to_string(),
        task_queue: task_queue.to_string(),
        workflow_id,
        payload: serde_json::json!({ "priority": priority }),
        organization_id: None,
    }
}

async fn rows(pool: &PgPool, task_queue: &str) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM matching_partitions WHERE task_queue = $1")
        .bind(task_queue)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn cleanup(databases: &[PgPool; 2], task_queue: &str) {
    for pool in databases {
        sqlx::query("DELETE FROM matching_partitions WHERE task_queue = $1")
            .bind(task_queue)
            .execute(pool)
            .await
            .unwrap();
    }
}

/// A task is held on its workflow's database alone, and is claimed and
/// acked there.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_task_waits_on_its_workflows_database() {
    let databases = databases().await;
    let store = store(&databases);
    for index in [0, 1] {
        let task_queue = format!("on-shard-{}", Uuid::new_v4().simple());
        let task = task(&task_queue, workflow_on(index), 0);
        store.enqueue(&task).await.expect("enqueue");
        assert_eq!(rows(&databases[index], &task_queue).await, 1);
        assert_eq!(rows(&databases[1 - index], &task_queue).await, 0);

        for _ in 0..2 {
            // Whichever database the claim starts from.
            let claimed = store
                .claim(NAMESPACE, &task_queue, "w", Duration::from_secs(30), None)
                .await
                .expect("claim");
            if let Some(claimed) = claimed {
                assert_eq!(claimed.task_id, task.task_id);
                store.ack(claimed.task_id).await.expect("ack");
            }
        }
        assert_eq!(rows(&databases[index], &task_queue).await, 0, "acked");
        cleanup(&databases, &task_queue).await;
    }
}

/// A claim takes the queue's next task by priority, then age, whichever
/// database it waits on: an older, lower-priority task on another database
/// does not go first.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_claim_takes_the_next_task_from_any_database() {
    let databases = databases().await;
    for (low_on, high_on) in [(0, 1), (1, 0)] {
        let store = store(&databases);
        let task_queue = format!("across-{}", Uuid::new_v4().simple());
        let low = task(&task_queue, workflow_on(low_on), 0);
        let high = task(&task_queue, workflow_on(high_on), 10);
        store.enqueue(&low).await.unwrap();
        store.enqueue(&high).await.unwrap();

        let mut order = Vec::new();
        for _ in 0..2 {
            let claimed = store
                .claim(NAMESPACE, &task_queue, "w", Duration::from_secs(30), None)
                .await
                .unwrap()
                .expect("a task");
            order.push(claimed.task_id);
        }
        assert_eq!(order, vec![high.task_id, low.task_id]);
        cleanup(&databases, &task_queue).await;
    }
}

/// A lapsed claim on either database is returned to the queue.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn lapsed_claims_return_on_every_database() {
    let databases = databases().await;
    let store = store(&databases);
    let task_queue = format!("lapsed-{}", Uuid::new_v4().simple());
    for index in [0, 1] {
        store
            .enqueue(&task(&task_queue, workflow_on(index), 0))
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
    store.reclaim_expired(1_000).await.unwrap();
    for pool in &databases {
        let ready: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM matching_partitions WHERE task_queue = $1 AND status = 'ready'",
        )
        .bind(&task_queue)
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(ready, 1);
    }
    cleanup(&databases, &task_queue).await;
}

/// An engine that owns the shards on one database.
#[derive(Debug)]
struct Owns(i32);

impl ClaimScope for Owns {
    fn owned_ranges(&self) -> Vec<(i32, i32)> {
        vec![(self.0, self.0)]
    }
}

/// A store for an engine owning database `index`'s shard.
fn owner_of(databases: &[PgPool; 2], index: i32) -> PgMatchingStore {
    let store = store(databases);
    store.set_claim_scope(Arc::new(Owns(index)));
    store
}

/// An engine takes its own database's task before another's, even one that
/// comes first by priority, and takes the other's once its own is empty.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn an_engine_claims_from_its_own_database_first() {
    let databases = databases().await;
    for owned in [0, 1] {
        let store = owner_of(&databases, owned as i32);
        let task_queue = format!("owned-{}", Uuid::new_v4().simple());
        let elsewhere = task(&task_queue, workflow_on(1 - owned), 10);
        let own = task(&task_queue, workflow_on(owned), 0);
        store.enqueue(&elsewhere).await.unwrap();
        store.enqueue(&own).await.unwrap();

        let mut order = Vec::new();
        for _ in 0..2 {
            let claimed = store
                .claim(NAMESPACE, &task_queue, "w", Duration::from_secs(30), None)
                .await
                .unwrap()
                .expect("a task");
            order.push(claimed.task_id);
        }
        assert_eq!(order, vec![own.task_id, elsewhere.task_id]);
        cleanup(&databases, &task_queue).await;
    }
}

/// An engine returns lapsed claims on its own database only: the other
/// database's are its owner's to return.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn an_engine_sweeps_only_its_own_database() {
    let databases = databases().await;
    let task_queue = format!("swept-{}", Uuid::new_v4().simple());
    let every = store(&databases);
    for index in [0, 1] {
        every
            .enqueue(&task(&task_queue, workflow_on(index), 0))
            .await
            .unwrap();
    }
    for _ in 0..2 {
        every
            .claim(NAMESPACE, &task_queue, "w", Duration::ZERO, None)
            .await
            .unwrap()
            .expect("a task");
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    owner_of(&databases, 1)
        .reclaim_expired(1_000)
        .await
        .unwrap();
    let mut ready = Vec::new();
    for pool in &databases {
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM matching_partitions WHERE task_queue = $1 AND status = 'ready'",
        )
        .bind(&task_queue)
        .fetch_one(pool)
        .await
        .unwrap();
        ready.push(count);
    }
    assert_eq!(ready, vec![0, 1], "only the owned database is swept");
    cleanup(&databases, &task_queue).await;
}

/// Past MAX_KEYS organizations with tasks waiting across two databases,
/// each read of the queue's keys starts after the earliest place a database
/// stopped listing, so that no organization is passed over: all 700 are
/// listed within a few reads.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn organizations_on_two_databases_are_all_listed_in_turn() {
    let databases = databases().await;
    let store = store(&databases);
    let task_queue = format!("many-organizations-{}", Uuid::new_v4());
    let organization = |i: u128| Uuid::from_u128((i << 96) | 1);
    for (index, from, n) in [(0, 1, 400), (1, 1000, 300)] {
        for i in 0..n {
            let mut task = task(&task_queue, workflow_on(index), 0);
            task.organization_id = Some(organization(from + i));
            store.enqueue(&task).await.expect("enqueue");
        }
    }

    let mut listed = std::collections::HashSet::new();
    let mut reads = 0;
    while listed.len() < 700 && reads < 10 {
        let keys = store
            .ready_keys(NAMESPACE, &task_queue, None)
            .await
            .expect("read keys");
        listed.extend(keys.into_iter().map(|(_, _, organization)| organization));
        reads += 1;
    }
    assert_eq!(listed.len(), 700);
    assert!(
        reads <= 4,
        "every organization listed only after {reads} reads"
    );
    cleanup(&databases, &task_queue).await;
}
