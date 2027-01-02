//! Keeping a waiting worker session's tasks alive reaches every database
//! that answers: one that is down does not let the tasks on the others
//! time out.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-storage --test keep_alive_every_database -- --ignored --test-threads=1
//! ```

use std::sync::Arc;
use std::time::Duration;

use orcher_common::types::identifiers::TaskExecutionId;
use orcher_storage::repositories::domains::task_execution::TaskExecutionRepository;
use orcher_storage::sharding::ShardPoolResolver;
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use uuid::Uuid;

/// A database that is down, listed first, and the test database.
#[derive(Debug)]
struct OneDown([PgPool; 2]);

impl ShardPoolResolver for OneDown {
    fn pool_for_workflow(&self, _: Option<Uuid>, _: Uuid) -> &PgPool {
        &self.0[0]
    }
    fn all_pools(&self) -> Vec<&PgPool> {
        self.0.iter().collect()
    }
    fn shard_of(&self, _: Uuid) -> i32 {
        0
    }
    fn pools_for_shard(&self, shard_id: i32) -> Vec<&PgPool> {
        vec![&self.0[shard_id as usize]]
    }
}

async fn test_pool() -> PgPool {
    let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
        "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
    });
    PgPool::connect(&url).await.expect("test database")
}

fn down_pool() -> PgPool {
    PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(500))
        .connect_lazy("postgresql://postgres@127.0.0.1:1/down")
        .expect("a pool that never connects")
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn tasks_are_kept_alive_on_the_databases_that_answer() {
    let up = test_pool().await;
    let (id, workflow_id, token) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4().to_string());
    sqlx::query(
        "INSERT INTO task_executions
           (id, task_id, task_type, workflow_id, execution_id, task_queue, status,
            scheduled_at, started_at, task_token, last_heartbeat_at)
         VALUES ($1, 'step', 'step', $2, $2, 'keep-alive', 'started',
                 now(), now(), $3, now() - interval '1 hour')",
    )
    .bind(id)
    .bind(workflow_id)
    .bind(&token)
    .execute(&up)
    .await
    .expect("a started task");

    let repository = TaskExecutionRepository::new(up.clone());
    repository.set_shard_resolver(Arc::new(OneDown([down_pool(), up.clone()])));

    let (found, failed) = repository
        .find_reachable_by_task_tokens_of(&[(token.clone(), workflow_id.to_string())])
        .await;
    assert!(failed.is_some(), "the database that is down is reported");
    assert_eq!(found.len(), 1, "the task on the one that answers is found");

    let kept = repository
        .keep_alive(&[TaskExecutionId::from_uuid(id)])
        .await;
    assert!(kept.is_err(), "the database that is down is reported");
    let beat: bool = sqlx::query_scalar(
        "SELECT last_heartbeat_at > now() - interval '1 minute' FROM task_executions WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&up)
    .await
    .unwrap();
    assert!(beat, "the task on the database that answers is kept alive");

    sqlx::query("DELETE FROM task_executions WHERE id = $1")
        .bind(id)
        .execute(&up)
        .await
        .unwrap();
}
