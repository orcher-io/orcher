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

/// How one organization's 600 runs or tasks are set up, in
/// [`organizations_take_turns_whatever_their_work_carries`].
#[derive(Clone, Copy, Debug)]
enum Carries {
    Nothing,
    Priority,
    Weight,
    KeyOf,
    ManyKeys,
}

impl Carries {
    const ALL: [Carries; 5] = [
        Carries::Nothing,
        Carries::Priority,
        Carries::Weight,
        Carries::KeyOf,
        Carries::ManyKeys,
    ];

    /// The fairness key, weight and priority of its `i`th piece of work,
    /// `other` being the other organization.
    fn of(self, i: usize, other: Uuid) -> (Option<String>, Option<f32>, i32) {
        match self {
            Carries::Nothing => (None, None, 0),
            Carries::Priority => (None, None, 1),
            Carries::Weight => (None, Some(1000.0), 0),
            Carries::KeyOf => (Some(other.to_string()), None, 1),
            Carries::ManyKeys => (Some(format!("!{:03}", i % 300)), None, 0),
        }
    }
}

/// A run with every setting given.
#[allow(clippy::too_many_arguments)]
async fn run_with(
    pool: &PgPool,
    task_queue: &str,
    organization: Uuid,
    key: Option<&str>,
    weight: Option<f32>,
    priority: i32,
    age_secs: f64,
) {
    let id = Uuid::new_v4();
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_version, namespace,
            task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps, priority, submitted_at,
            organization_id, fairness_key, fairness_weight
        )
        VALUES ($1, $2, $1, 'fair', '1.0.0', $3, $4, 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0, $5,
                NOW() - make_interval(secs => $6), $7, $8, $9)
        "#,
    )
    .bind(id)
    .bind(Uuid::new_v4().to_string())
    .bind(NAMESPACE)
    .bind(task_queue)
    .bind(priority)
    .bind(age_secs)
    .bind(organization)
    .bind(key)
    .bind(weight)
    .execute(pool)
    .await
    .expect("insert a run");
}

/// Organizations take turns whatever keys, weights and priorities their
/// work carries: those order an organization's own work only. Of 60
/// claims, a small organization's 20 runs (or tasks) get their half while
/// another organization has 600 waiting.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn organizations_take_turns_whatever_their_work_carries() {
    let pool = pool().await;
    for carries in Carries::ALL {
        let task_queue = queue("carries");
        let (large, small) = (Uuid::new_v4(), Uuid::new_v4());
        for i in 0..600 {
            let (key, weight, priority) = carries.of(i, small);
            run_with(
                &pool,
                &task_queue,
                large,
                key.as_deref(),
                weight,
                priority,
                10_000.0 - i as f64,
            )
            .await;
        }
        for i in 0..20 {
            run_with(
                &pool,
                &task_queue,
                small,
                None,
                None,
                0,
                20.0 - f64::from(i),
            )
            .await;
        }
        let repo = WorkflowExecutionRepository::new(pool.clone());
        let mut of_small = 0;
        for _ in 0..60 {
            let run = repo
                .claim_and_get_next(&task_queue, NAMESPACE, "w", 30, None, None)
                .await
                .expect("claim")
                .expect("a run to claim");
            of_small += usize::from(run.organization_id == Some(small));
        }
        assert_eq!(of_small, 20, "runs, {carries:?}");
        clean(&pool, &task_queue).await;

        let task_queue = queue("carries-tasks");
        let store = PgMatchingStore::new(pool.clone());
        for (organization, n) in [(large, 600), (small, 20)] {
            for i in 0..n {
                let (key, weight, priority) = if organization == large {
                    carries.of(i, small)
                } else {
                    (None, None, 0)
                };
                let mut payload = serde_json::json!({ "priority": priority });
                if let Some(key) = key {
                    payload["fairness_key"] = key.into();
                }
                if let Some(weight) = weight {
                    payload["fairness_weight"] = weight.into();
                }
                store
                    .enqueue(&MatchTask {
                        task_id: Uuid::new_v4(),
                        namespace: NAMESPACE.to_string(),
                        task_queue: task_queue.clone(),
                        workflow_id: Uuid::new_v4(),
                        payload,
                        organization_id: Some(organization),
                    })
                    .await
                    .expect("enqueue");
            }
        }
        let mut of_small = 0;
        for _ in 0..60 {
            let task = store
                .claim(NAMESPACE, &task_queue, "w", Duration::from_secs(30), None)
                .await
                .expect("claim")
                .expect("a task to claim");
            of_small += usize::from(task.organization_id == Some(small));
        }
        assert_eq!(of_small, 20, "tasks, {carries:?}");
        clean(&pool, &task_queue).await;
    }
}

/// A key that the gate blocks for one organization holds back that
/// organization's runs only, also for a claim by id: another
/// organization's runs under a key of the same name are claimed.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_blocked_key_holds_back_only_its_own_organizations_runs() {
    #[derive(Debug)]
    struct OneBlocked(Uuid);
    impl HandoutGate for OneBlocked {
        fn blocked(&self, _organization_id: Option<Uuid>, _namespace: &str) -> Vec<String> {
            Vec::new()
        }
        fn blocked_anywhere(
            &self,
            _organization_id: Option<Uuid>,
        ) -> Vec<(Option<Uuid>, String, String)> {
            vec![(Some(self.0), NAMESPACE.to_string(), "shared".to_string())]
        }
        fn handed_out(&self, _: Option<Uuid>, _: &str, _: &str, _: f32) {}
        fn admit(&self, _: Option<Uuid>, _: &str, _: &str, _: f32) -> bool {
            true
        }
        fn holds_places(&self, _: Option<Uuid>, _: Option<&str>) -> bool {
            false
        }
        fn take_back(&self, _: Option<Uuid>, _: &str, _: &str) {}
    }
    let pool = pool().await;
    let task_queue = queue("blocked-by-id");
    let (capped, other) = (Uuid::new_v4(), Uuid::new_v4());
    run_with(&pool, &task_queue, capped, Some("shared"), None, 0, 2.0).await;
    run_with(&pool, &task_queue, other, Some("shared"), None, 0, 1.0).await;
    let ids: Vec<String> = sqlx::query_scalar(
        "SELECT execution_id FROM workflow_executions WHERE task_queue = $1 ORDER BY organization_id = $2 DESC",
    )
    .bind(&task_queue)
    .bind(capped)
    .fetch_all(&pool)
    .await
    .expect("ids");
    let repo = WorkflowExecutionRepository::new(pool.clone());
    repo.set_handout_gate(Arc::new(OneBlocked(capped)));

    let capped_run = repo
        .claim_execution_by_id(&ids[0], "w", 30, None, None)
        .await
        .expect("claim");
    assert!(capped_run.is_none(), "the blocked key's run was claimed");
    let other_run = repo
        .claim_execution_by_id(&ids[1], "w", 30, None, None)
        .await
        .expect("claim");
    assert!(
        other_run.is_some(),
        "another organization's run was held back"
    );
    clean(&pool, &task_queue).await;
}

/// Past MAX_KEYS organizations with work waiting, each read of a queue's
/// keys lists the organizations after the last one the read before listed,
/// so that every organization comes to take turns.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn every_organization_is_listed_past_the_most_keys_read() {
    let pool = pool().await;
    let task_queue = queue("many-organizations");
    let store = PgMatchingStore::new(pool.clone());
    let organizations: Vec<Uuid> = (0..300).map(|_| Uuid::new_v4()).collect();
    for (i, organization) in organizations.iter().enumerate() {
        run_with(&pool, &task_queue, *organization, None, None, 0, i as f64).await;
        store
            .enqueue(&MatchTask {
                task_id: Uuid::new_v4(),
                namespace: NAMESPACE.to_string(),
                task_queue: task_queue.clone(),
                workflow_id: Uuid::new_v4(),
                payload: serde_json::json!({}),
                organization_id: Some(*organization),
            })
            .await
            .expect("enqueue");
    }
    let repo = WorkflowExecutionRepository::new(pool.clone());

    let mut runs = std::collections::HashSet::new();
    let mut tasks = std::collections::HashSet::new();
    for _ in 0..2 {
        let keys = repo
            .ready_keys(&task_queue, NAMESPACE, None)
            .await
            .expect("read keys");
        assert_eq!(keys.len(), 256);
        runs.extend(keys.into_iter().map(|(_, _, organization)| organization));
        let keys = store
            .ready_keys(NAMESPACE, &task_queue, None)
            .await
            .expect("read keys");
        assert_eq!(keys.len(), 256);
        tasks.extend(keys.into_iter().map(|(_, _, organization)| organization));
    }
    assert_eq!(runs.len(), 300, "runs");
    assert_eq!(tasks.len(), 300, "tasks");
    clean(&pool, &task_queue).await;
}
