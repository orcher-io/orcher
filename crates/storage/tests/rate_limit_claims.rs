//! A task claim passes over the tasks of a rate-limit key the gate holds
//! back, and tells the gate what each task it hands out costs.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-storage --test rate_limit_claims -- --ignored --test-threads=1
//! ```

use orcher_storage::repositories::domains::matching::{MatchTask, MatchingStore, PgMatchingStore};
use orcher_storage::repositories::handout_gate::HandoutGate;
use sqlx::PgPool;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use uuid::Uuid;

const NAMESPACE: &str = "default";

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

/// A gate that holds back the rate-limit keys it is given and records what
/// each handout costs.
#[derive(Debug, Default)]
struct LimitGate {
    limited: Vec<String>,
    handed_out: Mutex<Vec<(String, u64)>>,
}

impl HandoutGate for LimitGate {
    fn blocked(&self, _organization_id: Option<Uuid>, _namespace: &str) -> Vec<String> {
        Vec::new()
    }
    fn blocked_anywhere(&self, _organization_id: Option<Uuid>) -> Vec<(String, String)> {
        Vec::new()
    }
    fn handed_out(&self, _organization_id: Option<Uuid>, _ns: &str, _key: &str, _weight: f32) {}
    fn blocked_rate_limits(&self, _organization_id: Option<Uuid>, _namespace: &str) -> Vec<String> {
        self.limited.clone()
    }
    fn rate_limit_handed_out(
        &self,
        _organization_id: Option<Uuid>,
        _namespace: &str,
        key: &str,
        cost: u64,
    ) {
        self.handed_out
            .lock()
            .unwrap()
            .push((key.to_string(), cost));
    }
}

async fn enqueue(store: &PgMatchingStore, task_queue: &str, key: Option<&str>, cost: u64) -> Uuid {
    let task_id = Uuid::new_v4();
    store
        .enqueue(&MatchTask {
            task_id,
            namespace: NAMESPACE.to_string(),
            task_queue: task_queue.to_string(),
            workflow_id: Uuid::new_v4(),
            payload: serde_json::json!({ "rate_limit_key": key, "rate_limit_cost": cost }),
            organization_id: None,
        })
        .await
        .expect("enqueue");
    task_id
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_task_claim_passes_over_a_held_back_rate_limit() {
    let pool = pool().await;
    let task_queue = format!("limit-{}", Uuid::new_v4());
    let store = PgMatchingStore::new(pool.clone());
    let gate = Arc::new(LimitGate {
        limited: vec!["openai/gpt-4o".to_string()],
        ..Default::default()
    });
    store.set_handout_gate(gate.clone());

    enqueue(&store, &task_queue, Some("openai/gpt-4o"), 900).await;
    // Let the held-back task be the older one.
    tokio::time::sleep(Duration::from_millis(20)).await;
    let open = enqueue(&store, &task_queue, Some("anthropic/claude"), 300).await;
    let unlimited = enqueue(&store, &task_queue, None, 0).await;

    let mut claimed = Vec::new();
    while let Some(task) = store
        .claim(NAMESPACE, &task_queue, "w", Duration::from_secs(30), None)
        .await
        .expect("claim")
    {
        claimed.push(task.task_id);
    }
    claimed.sort();
    let mut expected = vec![open, unlimited];
    expected.sort();
    assert_eq!(claimed, expected, "the held-back key's task waits");
    assert_eq!(
        *gate.handed_out.lock().unwrap(),
        vec![("anthropic/claude".to_string(), 300)],
        "only a task with a key is counted"
    );

    // Once the key opens, its task is claimed.
    let store = PgMatchingStore::new(pool.clone());
    assert!(store
        .claim(NAMESPACE, &task_queue, "w", Duration::from_secs(30), None)
        .await
        .expect("claim")
        .is_some());

    let _ = sqlx::query("DELETE FROM matching_partitions WHERE task_queue = $1")
        .bind(&task_queue)
        .execute(&pool)
        .await;
}
