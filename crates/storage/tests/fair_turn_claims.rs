//! Claims take turns between fairness keys on a queue with a backlog (#12,
//! fairness step 3): a key whose work arrived after another key's burst is
//! served alongside it rather than after it, in proportion to the keys'
//! weights.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-storage --test fair_turn_claims -- --ignored --test-threads=1
//! ```

#![allow(dead_code)]

use orcher_storage::repositories::domains::matching::{MatchTask, MatchingStore, PgMatchingStore};
use orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository;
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
    // What an earlier run left, should it have failed before cleaning up:
    // the in-flight counts are read across every queue.
    for q in [
        "DELETE FROM matching_partitions WHERE task_queue LIKE 'fair-%'",
        "DELETE FROM task_executions WHERE task_queue LIKE 'fair-%'",
        "DELETE FROM workflow_executions WHERE task_queue LIKE 'fair-%'",
    ] {
        let _ = sqlx::query(q).execute(&pool).await;
    }
    pool
}

/// A handout as the gate is told of it: organization, namespace, key, weight.
type Handout = (Option<Uuid>, String, String, f32);

/// A gate that blocks the keys it is given and records every handout.
#[derive(Debug, Default)]
struct TestGate {
    blocked: Vec<String>,
    handed_out: Mutex<Vec<Handout>>,
}

impl HandoutGate for TestGate {
    fn blocked(&self, _organization_id: Option<Uuid>, _namespace: &str) -> Vec<String> {
        self.blocked.clone()
    }
    fn blocked_anywhere(&self, _organization_id: Option<Uuid>) -> Vec<(String, String)> {
        self.blocked
            .iter()
            .map(|key| (NAMESPACE.to_string(), key.clone()))
            .collect()
    }
    fn handed_out(&self, organization_id: Option<Uuid>, namespace: &str, key: &str, weight: f32) {
        self.handed_out.lock().unwrap().push((
            organization_id,
            namespace.to_string(),
            key.to_string(),
            weight,
        ));
    }
}

fn gate(blocked: &[&str]) -> Arc<TestGate> {
    Arc::new(TestGate {
        blocked: blocked.iter().map(|k| k.to_string()).collect(),
        ..Default::default()
    })
}

/// A run on `task_queue` of `key` (`None` for its organization's), submitted
/// `age_secs` ago, claimable.
async fn run(
    pool: &PgPool,
    task_queue: &str,
    key: Option<&str>,
    weight: Option<f32>,
    age_secs: f64,
) -> (Uuid, String) {
    let id = Uuid::new_v4();
    let execution_id = Uuid::new_v4().to_string();
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_version, namespace,
            task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps, priority, submitted_at,
            fairness_key, fairness_weight
        )
        VALUES ($1, $2, $1, 'fair', '1.0.0', $3, $4, 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0, 0,
                NOW() - make_interval(secs => $5), $6, $7)
        "#,
    )
    .bind(id)
    .bind(&execution_id)
    .bind(NAMESPACE)
    .bind(task_queue)
    .bind(age_secs)
    .bind(key)
    .bind(weight)
    .execute(pool)
    .await
    .expect("insert a run");
    (id, execution_id)
}

async fn clean(pool: &PgPool, task_queue: &str) {
    for q in [
        "DELETE FROM matching_partitions WHERE task_queue = $1",
        "DELETE FROM task_executions WHERE task_queue = $1",
        "DELETE FROM workflow_executions WHERE task_queue = $1",
    ] {
        let _ = sqlx::query(q).bind(task_queue).execute(pool).await;
    }
}

fn queue(name: &str) -> String {
    format!("fair-{name}-{}", Uuid::new_v4())
}

/// Who got the first `n` claims of the queue.
async fn claimed_runs(
    repo: &WorkflowExecutionRepository,
    task_queue: &str,
    n: usize,
) -> Vec<String> {
    let mut keys = Vec::new();
    for _ in 0..n {
        let run = repo
            .claim_and_get_next(task_queue, NAMESPACE, "w", 30, None, None)
            .await
            .expect("claim")
            .expect("a run to claim");
        keys.push(run.fairness_key.unwrap_or_default());
    }
    keys
}

/// A key whose runs came after another key's burst is served in turn with
/// it, not after the whole burst.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_quiet_key_is_not_left_behind_a_burst() {
    let pool = pool().await;
    let task_queue = queue("turns");
    for i in 0..100 {
        run(
            &pool,
            &task_queue,
            Some("busy"),
            None,
            1000.0 - f64::from(i),
        )
        .await;
    }
    for i in 0..10 {
        run(&pool, &task_queue, Some("quiet"), None, 10.0 - f64::from(i)).await;
    }
    let repo = WorkflowExecutionRepository::new(pool.clone());

    let keys = claimed_runs(&repo, &task_queue, 20).await;
    let quiet = keys.iter().filter(|k| *k == "quiet").count();
    // One claim in N takes the oldest run (the starvation guard), which is
    // busy's; every other claim alternates.
    assert!(
        quiet >= 8,
        "quiet got {quiet} of the first 20 claims: {keys:?}"
    );
    clean(&pool, &task_queue).await;
}

/// Over a backlog each key is served in proportion to its weight.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn keys_are_served_by_weight() {
    let pool = pool().await;
    let task_queue = queue("weights");
    for i in 0..100 {
        run(
            &pool,
            &task_queue,
            Some("heavy"),
            Some(3.0),
            1000.0 - f64::from(i),
        )
        .await;
        run(
            &pool,
            &task_queue,
            Some("light"),
            None,
            999.5 - f64::from(i),
        )
        .await;
    }
    let repo = WorkflowExecutionRepository::new(pool.clone());

    let keys = claimed_runs(&repo, &task_queue, 40).await;
    let heavy = keys.iter().filter(|k| *k == "heavy").count();
    assert!(
        (27..=33).contains(&heavy),
        "heavy got {heavy} of 40: {keys:?}"
    );
    clean(&pool, &task_queue).await;
}

/// The keys with ready runs on a queue are listed once each, with the
/// highest priority each has ready; claimed and other queues' runs are not.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_queues_ready_keys_are_listed_once_each() {
    let pool = pool().await;
    let task_queue = queue("keys");
    for i in 0..5 {
        run(&pool, &task_queue, Some("a"), None, f64::from(i)).await;
    }
    let (b, _) = run(&pool, &task_queue, Some("b"), None, 1.0).await;
    sqlx::query("UPDATE workflow_executions SET priority = 7 WHERE id = $1")
        .bind(b)
        .execute(&pool)
        .await
        .unwrap();
    let (c, _) = run(&pool, &task_queue, Some("c"), None, 1.0).await;
    sqlx::query(
        "UPDATE workflow_executions SET claimed_at = NOW(), claimed_by = 'w' WHERE id = $1",
    )
    .bind(c)
    .execute(&pool)
    .await
    .unwrap();
    run(&pool, &queue("elsewhere"), Some("d"), None, 1.0).await;
    let repo = WorkflowExecutionRepository::new(pool.clone());

    let keys = repo
        .ready_keys(&task_queue, NAMESPACE, None)
        .await
        .expect("read keys");
    assert_eq!(
        keys,
        vec![("a".to_string(), 0, None), ("b".to_string(), 7, None)]
    );
    clean(&pool, &task_queue).await;
}

/// Task claims take turns between keys too.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn task_claims_take_turns_between_keys() {
    let pool = pool().await;
    let task_queue = queue("tasks");
    let store = PgMatchingStore::new(pool.clone());
    let enqueue = |key: &'static str| {
        let store = &store;
        let task_queue = task_queue.clone();
        async move {
            store
                .enqueue(&MatchTask {
                    task_id: Uuid::new_v4(),
                    namespace: NAMESPACE.to_string(),
                    task_queue,
                    workflow_id: Uuid::new_v4(),
                    payload: serde_json::json!({ "fairness_key": key }),
                    organization_id: None,
                })
                .await
                .expect("enqueue");
        }
    };
    for _ in 0..50 {
        enqueue("busy").await;
    }
    for _ in 0..5 {
        enqueue("quiet").await;
    }

    let mut quiet = 0;
    for _ in 0..12 {
        let task = store
            .claim(NAMESPACE, &task_queue, "w", Duration::from_secs(30), None)
            .await
            .expect("claim")
            .expect("a task to claim");
        quiet += usize::from(task.payload["fairness_key"] == "quiet");
    }
    assert_eq!(quiet, 5, "every quiet task within the first 12 claims");
    clean(&pool, &task_queue).await;
}

/// A run of `organization` at `priority`, with no fairness key of its own:
/// its key is its organization.
async fn run_of(pool: &PgPool, task_queue: &str, organization: Uuid, priority: i32, age_secs: f64) {
    let id = Uuid::new_v4();
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_version, namespace,
            task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps, priority, submitted_at,
            organization_id
        )
        VALUES ($1, $2, $1, 'fair', '1.0.0', $3, $4, 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0, $5,
                NOW() - make_interval(secs => $6), $7)
        "#,
    )
    .bind(id)
    .bind(Uuid::new_v4().to_string())
    .bind(NAMESPACE)
    .bind(task_queue)
    .bind(priority)
    .bind(age_secs)
    .bind(organization)
    .execute(pool)
    .await
    .expect("insert a run");
}

/// Organizations take turns whatever the priority of their runs: one
/// organization's higher priority does not put its runs ahead of another's.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn organizations_take_turns_whatever_the_priority_of_their_runs() {
    let pool = pool().await;
    let task_queue = queue("organizations");
    let (high, low) = (Uuid::new_v4(), Uuid::new_v4());
    for i in 0..40 {
        run_of(&pool, &task_queue, high, 9, 100.0 + f64::from(i)).await;
    }
    for i in 0..5 {
        run_of(&pool, &task_queue, low, 0, f64::from(i)).await;
    }
    let repo = WorkflowExecutionRepository::new(pool.clone());

    let mut of_low = 0;
    for _ in 0..12 {
        let run = repo
            .claim_and_get_next(&task_queue, NAMESPACE, "w", 30, None, None)
            .await
            .expect("claim")
            .expect("a run to claim");
        of_low += usize::from(run.organization_id == Some(low));
    }
    assert_eq!(
        of_low, 5,
        "every run of the lower priority within 12 claims"
    );
    clean(&pool, &task_queue).await;
}

/// Within one organization, priority still goes first: its higher-priority
/// runs are claimed before its other key's.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn priority_orders_the_runs_of_one_organization() {
    let pool = pool().await;
    let task_queue = queue("one-organization");
    let organization = Uuid::new_v4();
    for i in 0..5 {
        run_of(&pool, &task_queue, organization, 9, f64::from(i)).await;
    }
    run(&pool, &task_queue, Some("older"), None, 100.0).await;
    sqlx::query("UPDATE workflow_executions SET organization_id = $1 WHERE task_queue = $2")
        .bind(organization)
        .bind(&task_queue)
        .execute(&pool)
        .await
        .expect("one organization");
    let repo = WorkflowExecutionRepository::new(pool.clone());

    let keys = claimed_runs(&repo, &task_queue, 6).await;
    assert_eq!(keys.last().map(String::as_str), Some("older"), "{keys:?}");
    clean(&pool, &task_queue).await;
}

/// Task claims take turns between organizations whatever the priority of
/// their tasks.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn task_claims_take_turns_between_organizations_whatever_the_priority() {
    let pool = pool().await;
    let task_queue = queue("task-organizations");
    let store = PgMatchingStore::new(pool.clone());
    let (high, low) = (Uuid::new_v4(), Uuid::new_v4());
    for (organization, priority, n) in [(high, 9, 40), (low, 0, 5)] {
        for _ in 0..n {
            store
                .enqueue(&MatchTask {
                    task_id: Uuid::new_v4(),
                    namespace: NAMESPACE.to_string(),
                    task_queue: task_queue.clone(),
                    workflow_id: Uuid::new_v4(),
                    payload: serde_json::json!({ "priority": priority }),
                    organization_id: Some(organization),
                })
                .await
                .expect("enqueue");
        }
    }

    let mut of_low = 0;
    for _ in 0..12 {
        let task = store
            .claim(NAMESPACE, &task_queue, "w", Duration::from_secs(30), None)
            .await
            .expect("claim")
            .expect("a task to claim");
        of_low += usize::from(task.organization_id == Some(low));
    }
    assert_eq!(
        of_low, 5,
        "every task of the lower priority within 12 claims"
    );
    clean(&pool, &task_queue).await;
}
