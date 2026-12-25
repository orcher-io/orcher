//! When a run became ready for the activation it is handed out for, which
//! `orcher_schedule_to_start_seconds` measures from (V122).
//!
//! It used to measure from the run's submission, so every activation after
//! the first counted the run's whole age: a workflow that slept a day
//! reported a day's wait at its next activation. A run is ready from its last
//! release, or from when a wake-up was deferred to its activation in flight;
//! never released, from when its delayed start came due or it was submitted.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-storage --test run_ready_since -- --include-ignored --test-threads=1
//! ```

use orcher_common::types::time::Timestamptz;
use orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository;
use sqlx::PgPool;
use uuid::Uuid;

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

/// A running run on `task_queue` submitted `age_secs` ago, claimed if
/// `claimed`: its execution id.
async fn run(pool: &PgPool, task_queue: &str, age_secs: i64, claimed: bool) -> String {
    let id = Uuid::new_v4();
    let execution_id = Uuid::new_v4().to_string();
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_version, namespace,
            task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps, submitted_at,
            claimed_by, claimed_at, claim_timeout_at
        )
        VALUES ($1, $2, $1, 'ready', '1.0.0', 'default', $3, 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0, NOW() - make_interval(secs => $4),
                CASE WHEN $5 THEN 'worker' END, CASE WHEN $5 THEN NOW() END,
                CASE WHEN $5 THEN NOW() + INTERVAL '1 minute' END)
        "#,
    )
    .bind(id)
    .bind(&execution_id)
    .bind(task_queue)
    .bind(age_secs as f64)
    .bind(claimed)
    .execute(pool)
    .await
    .expect("insert a run");
    execution_id
}

/// Seconds between `at` and now.
fn secs_ago(at: Timestamptz) -> f64 {
    Timestamptz::now().signed_duration_since(at).as_secs_f64()
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_run_is_ready_from_its_last_release_or_its_deferred_wake_up() {
    let pool = pool().await;
    let repo = WorkflowExecutionRepository::new(pool.clone());
    let task_queue = format!("ready-{}", Uuid::new_v4().simple());

    // Never released: ready since it was submitted, an hour ago.
    let fresh = run(&pool, &task_queue, 3600, false).await;
    let found = repo.find_by_execution_id(&fresh).await.unwrap().unwrap();
    assert_eq!(found.ready_at, None);
    assert_eq!(found.ready_since(), found.submitted_at);
    // A release of a run that holds no claim, as a wake-up of one waiting to
    // be handed out makes, leaves it ready since then.
    repo.release_claim(&fresh).await.unwrap();
    let found = repo.find_by_execution_id(&fresh).await.unwrap().unwrap();
    assert_eq!(found.ready_since(), found.submitted_at);

    // Released after a day: ready from the release, not the submission.
    let released = run(&pool, &task_queue, 86_400, true).await;
    repo.release_claim(&released).await.unwrap();
    let found = repo.find_by_execution_id(&released).await.unwrap().unwrap();
    assert!(
        secs_ago(found.ready_since()) < 5.0,
        "ready {} s ago",
        secs_ago(found.ready_since())
    );

    // A wake-up deferred five minutes ago to the activation in flight: ready
    // since then, once that activation's claim is released.
    let deferred = run(&pool, &task_queue, 86_400, true).await;
    sqlx::query(
        "UPDATE workflow_executions SET pending_requeue = TRUE, \
         pending_requeue_at = NOW() - INTERVAL '300 seconds' WHERE execution_id = $1",
    )
    .bind(&deferred)
    .execute(&pool)
    .await
    .unwrap();
    repo.release_claim_and_check_requeue(&deferred)
        .await
        .unwrap();
    let found = repo.find_by_execution_id(&deferred).await.unwrap().unwrap();
    let waited = secs_ago(found.ready_since());
    assert!((295.0..310.0).contains(&waited), "ready {waited} s ago");

    // A delayed start never released: ready since it came due.
    let delayed = run(&pool, &task_queue, 3600, false).await;
    sqlx::query(
        "UPDATE workflow_executions SET start_after = NOW() - INTERVAL '60 seconds' \
         WHERE execution_id = $1",
    )
    .bind(&delayed)
    .execute(&pool)
    .await
    .unwrap();
    let found = repo.find_by_execution_id(&delayed).await.unwrap().unwrap();
    let waited = secs_ago(found.ready_since());
    assert!((55.0..70.0).contains(&waited), "ready {waited} s ago");

    sqlx::query("DELETE FROM workflow_executions WHERE task_queue = $1")
        .bind(&task_queue)
        .execute(&pool)
        .await
        .unwrap();
}

/// Every statement that releases a run's claim says when the run became
/// ready: one that did not would leave the time of an earlier release, and
/// the next activation would report the wait since then.
#[test]
fn every_release_of_a_runs_claim_sets_ready_at() {
    let source = include_str!("../src/repositories/domains/workflow_execution/repository.rs");
    let mut releases = 0;
    for (at, _) in source.match_indices("claimed_at = NULL") {
        let statement = &source[source[..at].rfind("UPDATE ").expect("an UPDATE")..];
        if !statement.starts_with("UPDATE workflow_executions") {
            continue;
        }
        let end = statement
            .find("RETURNING")
            .into_iter()
            .chain(statement.find("WHERE "))
            .min();
        let set = &statement[..end.expect("a WHERE")];
        assert!(
            set.contains("ready_at ="),
            "a release of a run's claim leaves ready_at as it was: {}",
            &set[..set.len().min(400)]
        );
        releases += 1;
    }
    let resume = source
        .find("claimed_at = CASE WHEN {in_flight} THEN claimed_at ELSE NULL END")
        .expect("the release to resume");
    assert!(source[resume..resume + 400].contains("ready_at = CASE"));
    assert!(releases >= 10, "found {releases} releases");
}
