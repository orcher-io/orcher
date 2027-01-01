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
    fn blocked_anywhere(
        &self,
        _organization_id: Option<Uuid>,
    ) -> Vec<(Option<Uuid>, String, String)> {
        self.blocked
            .iter()
            .map(|key| (None, NAMESPACE.to_string(), key.clone()))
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

/// A gate whose namespace caps its keys' work in flight, with room for
/// `room` pieces of the key `full`. Its blocked keys are always none, as a
/// list read before another claim took the last place says.
#[derive(Debug)]
struct PlacesGate {
    room: Mutex<u64>,
}

impl PlacesGate {
    fn with_room(room: u64) -> Arc<Self> {
        Arc::new(Self {
            room: Mutex::new(room),
        })
    }
}

impl HandoutGate for PlacesGate {
    fn blocked(&self, _organization_id: Option<Uuid>, _namespace: &str) -> Vec<String> {
        Vec::new()
    }
    fn blocked_anywhere(
        &self,
        _organization_id: Option<Uuid>,
    ) -> Vec<(Option<Uuid>, String, String)> {
        Vec::new()
    }
    fn handed_out(&self, _organization_id: Option<Uuid>, _ns: &str, _key: &str, _weight: f32) {
        panic!("a capped namespace's claims admit, never only count");
    }
    fn admit(&self, _organization_id: Option<Uuid>, _ns: &str, key: &str, _weight: f32) -> bool {
        let mut room = self.room.lock().unwrap();
        if key != "full" {
            return true;
        }
        if *room == 0 {
            return false;
        }
        *room -= 1;
        true
    }
    fn take_back(&self, _organization_id: Option<Uuid>, _ns: &str, key: &str) {
        if key == "full" {
            *self.room.lock().unwrap() += 1;
        }
    }
    fn holds_places(&self, _organization_id: Option<Uuid>, _namespace: Option<&str>) -> bool {
        true
    }
}

/// How many runs on `task_queue` are claimed, and how many were ever
/// handed out (a claim undone leaves no activation behind).
async fn runs_claimed(pool: &PgPool, task_queue: &str) -> (i64, i64) {
    sqlx::query_as(
        "SELECT COUNT(*) FILTER (WHERE claimed_by IS NOT NULL), \
                COUNT(*) FILTER (WHERE activation_seq > 0) \
         FROM workflow_executions WHERE task_queue = $1",
    )
    .bind(task_queue)
    .fetch_one(pool)
    .await
    .expect("count claimed runs")
}

/// Polls racing for a key with one place left, each having read it as open,
/// hand out one run between them; the others' claims are undone whole.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn workflow_claims_racing_for_a_keys_last_place_hand_out_one_run() {
    let pool = pool().await;
    let task_queue = queue("race");
    let repo = Arc::new(WorkflowExecutionRepository::new(pool.clone()));
    repo.set_handout_gate(PlacesGate::with_room(1));
    for i in 0..5 {
        run(&pool, &task_queue, Some("full"), None, 10.0 - i as f64).await;
    }

    let polls: Vec<_> = (0..8)
        .map(|i| {
            let repo = repo.clone();
            let task_queue = task_queue.clone();
            tokio::spawn(async move {
                repo.claim_and_get_next(&task_queue, NAMESPACE, &format!("w{i}"), 30, None, None)
                    .await
                    .expect("claim")
            })
        })
        .collect();
    let mut handed_out = 0;
    for poll in polls {
        if poll.await.expect("poll").is_some() {
            handed_out += 1;
        }
    }
    assert_eq!(handed_out, 1, "one place, one run");
    assert_eq!(runs_claimed(&pool, &task_queue).await, (1, 1));

    clean(&pool, &task_queue).await;
}

/// A batch claim holding more of a key's runs than it has places keeps only
/// as many as fit, and the runs of other keys beside them.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_batch_claim_keeps_no_more_of_a_keys_runs_than_its_places() {
    let pool = pool().await;
    let task_queue = queue("batch-places");
    let repo = WorkflowExecutionRepository::new(pool.clone());
    repo.set_handout_gate(PlacesGate::with_room(2));
    for i in 0..5 {
        run(&pool, &task_queue, Some("full"), None, 10.0 - i as f64).await;
    }

    let claimed = repo
        .claim_batch(&task_queue, NAMESPACE, "w", 30, 10, None, None)
        .await
        .expect("batch claim");
    assert_eq!(claimed.len(), 2);
    assert_eq!(runs_claimed(&pool, &task_queue).await, (2, 2));

    clean(&pool, &task_queue).await;
}

/// A run claimed by id, of a key with no place left, is left as it was.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_claim_by_id_of_a_full_key_is_undone() {
    let pool = pool().await;
    let task_queue = queue("by-id-places");
    let repo = WorkflowExecutionRepository::new(pool.clone());
    repo.set_handout_gate(PlacesGate::with_room(0));
    let (_, full) = run(&pool, &task_queue, Some("full"), None, 1.0).await;
    let (_, open) = run(&pool, &task_queue, Some("open"), None, 1.0).await;

    assert!(repo
        .claim_execution_by_id(&full, "w", 30, None, None)
        .await
        .expect("claim by id")
        .is_none());
    assert!(repo
        .claim_execution_by_id(&open, "w", 30, None, None)
        .await
        .expect("claim by id")
        .is_some());
    assert_eq!(runs_claimed(&pool, &task_queue).await, (1, 1));

    clean(&pool, &task_queue).await;
}

/// Task polls racing for a fairness key with one place left hand out one
/// task between them; the others put theirs back.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn task_claims_racing_for_a_keys_last_place_hand_out_one_task() {
    let pool = pool().await;
    let task_queue = queue("task-race");
    let store = Arc::new(PgMatchingStore::new(pool.clone()));
    store.set_handout_gate(PlacesGate::with_room(1));
    for _ in 0..5 {
        store
            .enqueue(&MatchTask {
                task_id: Uuid::new_v4(),
                namespace: NAMESPACE.to_string(),
                task_queue: task_queue.clone(),
                workflow_id: Uuid::new_v4(),
                payload: serde_json::json!({ "fairness_key": "full" }),
                organization_id: None,
            })
            .await
            .expect("enqueue");
    }

    let polls: Vec<_> = (0..8)
        .map(|i| {
            let store = store.clone();
            let task_queue = task_queue.clone();
            tokio::spawn(async move {
                store
                    .claim(
                        NAMESPACE,
                        &task_queue,
                        &format!("w{i}"),
                        Duration::from_secs(30),
                        None,
                    )
                    .await
                    .expect("claim")
            })
        })
        .collect();
    let mut handed_out = 0;
    for poll in polls {
        if poll.await.expect("poll").is_some() {
            handed_out += 1;
        }
    }
    assert_eq!(handed_out, 1, "one place, one task");
    let ready: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM matching_partitions WHERE task_queue = $1 AND status = 'ready'",
    )
    .bind(&task_queue)
    .fetch_one(&pool)
    .await
    .expect("count ready");
    assert_eq!(ready, 4, "the rest are back");

    clean(&pool, &task_queue).await;
}
