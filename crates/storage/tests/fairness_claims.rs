//! Every claim asks the fairness gate (#12): a run or task of a key the gate
//! blocks waits on its queue, every handout is counted under its key, a task
//! takes its workflow's key, and what each key has out is read back by key.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-storage --test fairness_claims -- --ignored --test-threads=1
//! ```

use orcher_common::types::identifiers::{ExecutionId, WorkflowId};
use orcher_storage::repositories::domains::matching::{MatchTask, MatchingStore, PgMatchingStore};
use orcher_storage::repositories::domains::task_execution::TaskExecutionRepository;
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

/// A workflow claim passes over the runs of a blocked key, even older ones,
/// and counts what it hands out under the run's key and weight.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_workflow_claim_passes_over_a_blocked_key() {
    let pool = pool().await;
    let task_queue = queue("runs");
    run(&pool, &task_queue, Some("busy"), None, 60.0).await;
    let (_, quiet) = run(&pool, &task_queue, Some("quiet"), Some(2.0), 10.0).await;

    let repo = WorkflowExecutionRepository::new(pool.clone());
    let gate = gate(&["busy"]);
    repo.set_handout_gate(gate.clone());

    let claimed = repo
        .claim_and_get_next(&task_queue, NAMESPACE, "w", 30, None, None)
        .await
        .expect("claim")
        .expect("a run to claim");
    assert_eq!(claimed.execution_id, quiet);
    assert_eq!(
        *gate.handed_out.lock().unwrap(),
        vec![(None, NAMESPACE.to_string(), "quiet".to_string(), 2.0)]
    );
    // Nothing else may be claimed: the one left is the blocked key's.
    assert!(repo
        .claim_and_get_next(&task_queue, NAMESPACE, "w", 30, None, None)
        .await
        .expect("claim")
        .is_none());

    // With nothing blocked, it is claimed.
    let open = WorkflowExecutionRepository::new(pool.clone());
    assert!(open
        .claim_and_get_next(&task_queue, NAMESPACE, "w", 30, None, None)
        .await
        .expect("claim")
        .is_some());

    clean(&pool, &task_queue).await;
}

/// A batch claim passes over a blocked key too, and a run with no key of its
/// own is counted under its organization.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_batch_claim_passes_over_a_blocked_key_and_counts_the_organizations() {
    let pool = pool().await;
    let task_queue = queue("batch");
    run(&pool, &task_queue, Some("busy"), None, 60.0).await;
    run(&pool, &task_queue, Some("busy"), None, 50.0).await;
    run(&pool, &task_queue, None, None, 10.0).await;

    let repo = WorkflowExecutionRepository::new(pool.clone());
    let gate = gate(&["busy"]);
    repo.set_handout_gate(gate.clone());
    let claimed = repo
        .claim_batch(&task_queue, NAMESPACE, "w", 30, 10, None, None)
        .await
        .expect("batch claim");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].fairness_key, None);
    // No organization: the empty key.
    assert_eq!(
        *gate.handed_out.lock().unwrap(),
        vec![(None, NAMESPACE.to_string(), String::new(), 1.0)]
    );

    clean(&pool, &task_queue).await;
}

/// A claim by id refuses a run of a blocked key; it stays on its queue.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_claim_by_id_refuses_a_blocked_key() {
    let pool = pool().await;
    let task_queue = queue("by-id");
    let (_, busy) = run(&pool, &task_queue, Some("busy"), None, 1.0).await;
    let (_, quiet) = run(&pool, &task_queue, Some("quiet"), None, 1.0).await;

    let repo = WorkflowExecutionRepository::new(pool.clone());
    repo.set_handout_gate(gate(&["busy"]));
    assert!(repo
        .claim_execution_by_id(&busy, "w", 30, None, None)
        .await
        .expect("claim by id")
        .is_none());
    assert!(repo
        .claim_execution_by_id(&quiet, "w", 30, None, None)
        .await
        .expect("claim by id")
        .is_some());

    clean(&pool, &task_queue).await;
}

/// A task takes its workflow's key and weight; its dispatch carries them, a
/// task claim passes over a blocked key's, and what is out is read by key.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_task_takes_its_workflows_key_and_claims_pass_over_a_blocked_one() {
    let pool = pool().await;
    let task_queue = queue("tasks");
    let (busy_id, busy_execution) = run(&pool, &task_queue, Some("busy"), Some(3.0), 1.0).await;
    let (quiet_id, quiet_execution) = run(&pool, &task_queue, Some("quiet"), None, 1.0).await;

    let tasks = TaskExecutionRepository::new(pool.clone());
    let schedule = |workflow: Uuid, execution: &str| {
        let tasks = tasks.clone();
        let task_queue = task_queue.clone();
        let execution = Uuid::parse_str(execution).unwrap_or(workflow);
        async move {
            tasks
                .create_scheduled_once(
                    format!("t-{}", Uuid::new_v4()),
                    "Work".to_string(),
                    WorkflowId::from_uuid(workflow),
                    ExecutionId::from_uuid(execution),
                    task_queue,
                    NAMESPACE.to_string(),
                    1,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    0,
                )
                .await
                .expect("schedule")
                .expect("scheduled once")
        }
    };
    let busy_task = schedule(busy_id, &busy_execution).await;
    assert_eq!(busy_task.fairness_key.as_deref(), Some("busy"));
    assert_eq!(busy_task.fairness_weight, Some(3.0));
    let quiet_task = schedule(quiet_id, &quiet_execution).await;
    assert_eq!(quiet_task.fairness_key.as_deref(), Some("quiet"));

    let store = PgMatchingStore::new(pool.clone());
    let gate = gate(&["busy"]);
    store.set_handout_gate(gate.clone());
    for (task, workflow) in [(&busy_task, busy_id), (&quiet_task, quiet_id)] {
        store
            .enqueue(&MatchTask {
                task_id: task.id.as_uuid(),
                namespace: NAMESPACE.to_string(),
                task_queue: task_queue.clone(),
                workflow_id: workflow,
                payload: serde_json::json!({
                    "fairness_key": task.fairness_key,
                    "fairness_weight": task.fairness_weight,
                }),
                organization_id: None,
            })
            .await
            .expect("enqueue");
    }
    let claimed = store
        .claim(NAMESPACE, &task_queue, "w", Duration::from_secs(30), None)
        .await
        .expect("claim")
        .expect("a task to claim");
    assert_eq!(claimed.task_id, quiet_task.id.as_uuid());
    assert!(store
        .claim(NAMESPACE, &task_queue, "w", Duration::from_secs(30), None)
        .await
        .expect("claim")
        .is_none());
    assert_eq!(
        *gate.handed_out.lock().unwrap(),
        vec![(None, NAMESPACE.to_string(), "quiet".to_string(), 1.0)]
    );

    // What is out, by key: a claimed run, and a started task.
    sqlx::query(
        "UPDATE workflow_executions SET claimed_by = 'w', claimed_at = NOW(), \
         activation_seq = activation_seq + 1 WHERE execution_id = $1",
    )
    .bind(&busy_execution)
    .execute(&pool)
    .await
    .expect("claim a run");
    sqlx::query("UPDATE task_executions SET status = 'started', started_at = NOW() WHERE id = $1")
        .bind(busy_task.id.as_uuid())
        .execute(&pool)
        .await
        .expect("start a task");
    let runs = WorkflowExecutionRepository::new(pool.clone())
        .in_flight_by_key()
        .await
        .expect("runs in flight");
    assert!(runs.contains(&(None, NAMESPACE.to_string(), "busy".to_string(), 1)));
    let started = tasks.in_flight_by_key().await.expect("tasks in flight");
    assert!(started.contains(&(None, NAMESPACE.to_string(), "busy".to_string(), 1)));

    clean(&pool, &task_queue).await;
}
