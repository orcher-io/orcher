//! In a cluster an engine claims runs only from the shards it owns, and reads
//! only the databases holding them: the batch claim that fills its prefetch
//! buffer as much as the single claim.
//!
//! Requires PostgreSQL. A second database beside the test one is created and
//! migrated on first use. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-storage --test owner_shard_claims -- --ignored --test-threads=1
//! ```

use std::str::FromStr;
use std::sync::Arc;

use orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository;
use orcher_storage::sharding::{ClaimScope, ShardPoolResolver};
use sqlx::postgres::PgConnectOptions;
use sqlx::PgPool;
use uuid::Uuid;

const NAMESPACE: &str = "default";

/// Two databases: shard 0 on the first, shard 1 on the second.
#[derive(Debug)]
struct TwoDatabases([PgPool; 2]);

impl ShardPoolResolver for TwoDatabases {
    fn pool_for_workflow(&self, _: Option<Uuid>, workflow_id: Uuid) -> &PgPool {
        &self.0[(workflow_id.as_bytes()[0] % 2) as usize]
    }
    fn all_pools(&self) -> Vec<&PgPool> {
        self.0.iter().collect()
    }
    fn shard_of(&self, workflow_id: Uuid) -> i32 {
        (workflow_id.as_bytes()[0] % 2) as i32
    }
    fn pools_for_shard(&self, shard_id: i32) -> Vec<&PgPool> {
        vec![&self.0[shard_id as usize]]
    }
}

/// An engine owning one shard, that never sweeps.
#[derive(Debug)]
struct Owns(i32);

impl ClaimScope for Owns {
    fn owned_ranges(&self) -> Vec<(i32, i32)> {
        vec![(self.0, self.0)]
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

/// A claimable run on `task_queue`, on shard `shard` in its database.
async fn run(databases: &[PgPool; 2], task_queue: &str, shard: i32) -> Uuid {
    let id = Uuid::new_v4();
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_version, namespace,
            task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps, priority,
            submitted_at, shard_id
        )
        VALUES ($1, $2, $1, 'owned', '1.0.0', $3, $4, 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0, 0, NOW(), $5)
        "#,
    )
    .bind(id)
    .bind(Uuid::new_v4().to_string())
    .bind(NAMESPACE)
    .bind(task_queue)
    .bind(shard)
    .execute(&databases[shard as usize])
    .await
    .expect("insert a run");
    id
}

async fn clean(databases: &[PgPool; 2], task_queue: &str) {
    for pool in databases {
        sqlx::query("DELETE FROM workflow_executions WHERE task_queue = $1")
            .bind(task_queue)
            .execute(pool)
            .await
            .unwrap();
    }
}

/// A repository over both databases, for an engine owning `shard` (every
/// shard when `None`).
fn repository(databases: &[PgPool; 2], shard: Option<i32>) -> WorkflowExecutionRepository {
    let repo = WorkflowExecutionRepository::new(databases[0].clone());
    repo.set_shard_resolver(Arc::new(TwoDatabases(databases.clone())));
    if let Some(shard) = shard {
        repo.set_claim_scope(Arc::new(Owns(shard)));
    }
    repo
}

fn queue() -> String {
    format!("owned-{}", Uuid::new_v4().simple())
}

/// The batch claim takes only the runs on this engine's shards. It used to
/// take any, and the engine's writes for another's run were then refused.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_batch_claim_takes_only_runs_on_owned_shards() {
    let databases = databases().await;
    for owned in [0, 1] {
        let task_queue = queue();
        let mine = run(&databases, &task_queue, owned).await;
        run(&databases, &task_queue, 1 - owned).await;

        let claimed = repository(&databases, Some(owned))
            .claim_batch(&task_queue, NAMESPACE, "w", 30, 10, None, None)
            .await
            .expect("batch claim");
        let claimed: Vec<Uuid> = claimed.iter().map(|r| r.id.as_uuid()).collect();
        assert_eq!(claimed, vec![mine], "owning shard {owned}");
        clean(&databases, &task_queue).await;
    }
}

/// The single claim likewise: the other shard's run stays for its owner.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_claim_takes_only_runs_on_owned_shards() {
    let databases = databases().await;
    for owned in [0, 1] {
        let task_queue = queue();
        let mine = run(&databases, &task_queue, owned).await;
        run(&databases, &task_queue, 1 - owned).await;

        let repo = repository(&databases, Some(owned));
        let first = repo
            .claim_next_from(
                &task_queue,
                NAMESPACE,
                "w",
                30,
                None,
                None,
                None,
                &[],
                false,
            )
            .await
            .expect("claim")
            .expect("its own run");
        assert_eq!(first.id.as_uuid(), mine);
        let second = repo
            .claim_next_from(
                &task_queue,
                NAMESPACE,
                "w",
                30,
                None,
                None,
                None,
                &[],
                false,
            )
            .await
            .expect("claim");
        assert!(second.is_none(), "the other shard's run is its owner's");
        clean(&databases, &task_queue).await;
    }
}

/// Without a scope, every database's runs are claimed, as before.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn without_a_scope_every_database_is_claimed_from() {
    let databases = databases().await;
    let task_queue = queue();
    run(&databases, &task_queue, 0).await;
    run(&databases, &task_queue, 1).await;

    let claimed = repository(&databases, None)
        .claim_batch(&task_queue, NAMESPACE, "w", 30, 10, None, None)
        .await
        .expect("batch claim");
    assert_eq!(claimed.len(), 2);
    clean(&databases, &task_queue).await;
}
