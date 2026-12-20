//! The fairness gate reads the caps a namespace sets and what each key has
//! out from the database, and blocks a key at its cap until work finishes
//! (#12).
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test fairness_gate -- --ignored --test-threads=1
//! ```

use orcher_core::fairness::refresh::{refresh_caps, refresh_counts, GateSources};
use orcher_core::fairness::FairnessGate;
use orcher_storage::repositories::domains::task_execution::TaskExecutionRepository;
use orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository;
use orcher_storage::repositories::handout_gate::HandoutGate;
use sqlx::PgPool;
use std::sync::Arc;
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

/// A namespace of its own organization, capping each key at `cap` in
/// flight.
async fn capped_namespace(pool: &PgPool, cap: u32) -> (Uuid, String) {
    let organization = Uuid::new_v4();
    let name = format!("fair-{}", &Uuid::new_v4().to_string()[..8]);
    sqlx::query(
        "INSERT INTO namespaces (name, organization_id, data) VALUES ($1, $2, \
         jsonb_build_object('fairness.max_in_flight_per_key', $3::text))",
    )
    .bind(&name)
    .bind(organization)
    .bind(cap.to_string())
    .execute(pool)
    .await
    .expect("create a namespace");
    (organization, name)
}

/// A run of `key` in `namespace`, claimed and not yet answered.
async fn run_in_flight(pool: &PgPool, organization: Uuid, namespace: &str, key: &str) -> String {
    let id = Uuid::new_v4();
    let execution_id = id.to_string();
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_version, namespace,
            task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps, priority,
            organization_id, fairness_key, claimed_by, claimed_at, activation_seq
        )
        VALUES ($1, $2, $1, 'fair', '1.0.0', $3, 'fair-q', 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0, 0, $4, $5, 'w', NOW(), 1)
        "#,
    )
    .bind(id)
    .bind(&execution_id)
    .bind(namespace)
    .bind(organization)
    .bind(key)
    .execute(pool)
    .await
    .expect("insert a run in flight");
    execution_id
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_key_at_its_cap_is_blocked_until_its_work_is_answered() {
    let pool = pool().await;
    let (organization, namespace) = capped_namespace(&pool, 2).await;
    let gate = Arc::new(FairnessGate::new());
    let sources = GateSources {
        pool: pool.clone(),
        executions: Arc::new(WorkflowExecutionRepository::new(pool.clone())),
        tasks: Arc::new(TaskExecutionRepository::new(pool.clone())),
        live_engines: Arc::new(|| 1),
    };

    refresh_caps(&gate, &sources).await;
    assert!(gate.is_capping());

    let first = run_in_flight(&pool, organization, &namespace, "tenant-a").await;
    run_in_flight(&pool, organization, &namespace, "tenant-a").await;
    run_in_flight(&pool, organization, &namespace, "tenant-b").await;
    refresh_counts(&gate, &sources).await;
    assert_eq!(
        gate.blocked(Some(organization), &namespace),
        vec!["tenant-a".to_string()]
    );
    assert!(!gate.try_admit(Some(organization), &namespace, "tenant-a", 1.0));
    assert!(gate.try_admit(Some(organization), &namespace, "tenant-b", 1.0));
    // Another organization's namespace of the same name is not capped.
    assert!(gate.try_admit(Some(Uuid::new_v4()), &namespace, "tenant-a", 1.0));

    // One of tenant-a's activations is answered.
    sqlx::query("UPDATE workflow_executions SET completed_activation = 1 WHERE execution_id = $1")
        .bind(&first)
        .execute(&pool)
        .await
        .expect("answer an activation");
    refresh_counts(&gate, &sources).await;
    assert!(gate.blocked(Some(organization), &namespace).is_empty());
    assert!(gate.try_admit(Some(organization), &namespace, "tenant-a", 1.0));
    assert!(!gate.try_admit(Some(organization), &namespace, "tenant-a", 1.0));

    // The cap taken off: nothing is gated.
    sqlx::query("UPDATE namespaces SET data = '{}' WHERE organization_id = $1")
        .bind(organization)
        .execute(&pool)
        .await
        .expect("remove the cap");
    refresh_caps(&gate, &sources).await;
    assert!(gate.try_admit(Some(organization), &namespace, "tenant-a", 1.0));

    sqlx::query("DELETE FROM workflow_executions WHERE organization_id = $1")
        .bind(organization)
        .execute(&pool)
        .await
        .expect("clean runs");
    sqlx::query("DELETE FROM namespaces WHERE organization_id = $1")
        .bind(organization)
        .execute(&pool)
        .await
        .expect("clean namespace");
}
