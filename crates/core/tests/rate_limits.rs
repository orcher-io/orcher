//! The rate-limit gate reads the limits a namespace sets on its keys, what
//! each key has running, and the keys a provider refusal paused, and holds a
//! key back while any of them says so.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test rate_limits -- --ignored --test-threads=1
//! ```

use orcher_core::fairness::refresh::{refresh_caps, refresh_rate_limits, GateSources};
use orcher_core::fairness::FairnessGate;
use orcher_storage::repositories::domains::task_execution::TaskExecutionRepository;
use orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository;
use orcher_storage::repositories::handout_gate::HandoutGate;
use orcher_storage::repositories::rate_limits;
use sqlx::PgPool;
use std::sync::Arc;
use std::time::Duration;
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

/// A namespace of its own organization with `settings`.
async fn namespace(pool: &PgPool, settings: serde_json::Value) -> (Uuid, String) {
    let organization = Uuid::new_v4();
    let name = format!("limit-{}", &Uuid::new_v4().to_string()[..8]);
    sqlx::query("INSERT INTO namespaces (name, organization_id, data) VALUES ($1, $2, $3)")
        .bind(&name)
        .bind(organization)
        .bind(settings)
        .execute(pool)
        .await
        .expect("create a namespace");
    (organization, name)
}

/// A task of `key` running in `namespace`.
async fn task_running(pool: &PgPool, organization: Uuid, namespace: &str, key: &str) {
    sqlx::query(
        "INSERT INTO task_executions (id, task_id, task_type, workflow_id, execution_id, \
         task_queue, namespace, organization_id, attempt_number, status, scheduled_at, \
         started_at, rate_limit_key, rate_limit_cost) \
         VALUES ($1, 't', 'Model', $2, $2, 'limit-q', $3, $4, 1, 'started', NOW(), NOW(), $5, 0)",
    )
    .bind(Uuid::new_v4())
    .bind(Uuid::new_v4())
    .bind(namespace)
    .bind(organization)
    .bind(key)
    .execute(pool)
    .await
    .expect("insert a running task");
}

async fn clean(pool: &PgPool, organization: Uuid) {
    for q in [
        "DELETE FROM task_executions WHERE organization_id = $1",
        "DELETE FROM matching_partitions WHERE organization_id = $1",
        "DELETE FROM rate_limit_pauses WHERE organization_id = $1",
        "DELETE FROM namespaces WHERE organization_id = $1",
    ] {
        let _ = sqlx::query(q).bind(organization).execute(pool).await;
    }
}

fn sources(pool: &PgPool) -> GateSources {
    GateSources {
        pool: pool.clone(),
        executions: Arc::new(WorkflowExecutionRepository::new(pool.clone())),
        tasks: Arc::new(TaskExecutionRepository::new(pool.clone())),
        live_engines: Arc::new(|| 1),
    }
}

/// A task of `key` claimed by a poll in `namespace`, not yet started.
async fn task_claimed(pool: &PgPool, organization: Uuid, namespace: &str, key: &str) {
    sqlx::query(
        "INSERT INTO matching_partitions (task_id, namespace, task_queue, workflow_id, payload, \
         status, lease_owner, lease_expires_at, organization_id) \
         VALUES ($1, $2, 'limit-q', $3, $4, 'claimed', 'w', NOW() + interval '1 minute', $5)",
    )
    .bind(Uuid::new_v4())
    .bind(namespace)
    .bind(Uuid::new_v4())
    .bind(serde_json::json!({ "rate_limit_key": key }))
    .bind(organization)
    .execute(pool)
    .await
    .expect("insert a claimed task");
}

/// A task claimed and on its way to a worker holds its key's place, as a
/// started one does: another engine reading the count hands out no more
/// than the room left.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_claimed_task_and_one_handed_out_during_a_count_hold_their_places() {
    let pool = pool().await;
    let (organization, ns) = namespace(
        &pool,
        serde_json::json!({ "rate_limit.m.max_in_flight": "2" }),
    )
    .await;
    task_claimed(&pool, organization, &ns, "m").await;
    let gate = FairnessGate::new();
    let sources = sources(&pool);
    refresh_caps(&gate, &sources).await;
    refresh_rate_limits(&gate, &sources).await;
    let limits = gate.rate_limits();
    assert!(
        limits.try_admit(Some(organization), &ns, "m", 0),
        "one place left"
    );
    assert!(!limits.try_admit(Some(organization), &ns, "m", 0), "taken");

    // The task handed out is claimed, not started yet, when the count is
    // read again: its place stays taken.
    task_claimed(&pool, organization, &ns, "m").await;
    refresh_rate_limits(&gate, &sources).await;
    assert!(
        !limits.try_admit(Some(organization), &ns, "m", 0),
        "still taken"
    );

    clean(&pool, organization).await;
}

/// A key at its tasks-in-flight limit is held back until one finishes; the
/// limit of another key, or of the same key in another organization, does
/// not hold it back.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_key_at_its_in_flight_limit_is_held_back() {
    let pool = pool().await;
    let (organization, ns) = namespace(
        &pool,
        serde_json::json!({
            "rate_limit.openai/gpt-4.1.max_in_flight": "2",
            "rate_limit.openai/gpt-4.1.requests_per_minute": "1000",
        }),
    )
    .await;
    let gate = FairnessGate::new();
    let sources = sources(&pool);

    refresh_caps(&gate, &sources).await;
    assert!(gate.rate_limits().is_limiting());
    refresh_rate_limits(&gate, &sources).await;
    assert!(gate.blocked_rate_limits(Some(organization), &ns).is_empty());

    task_running(&pool, organization, &ns, "openai/gpt-4.1").await;
    task_running(&pool, organization, &ns, "openai/gpt-4.1").await;
    task_running(&pool, organization, &ns, "other").await;
    refresh_rate_limits(&gate, &sources).await;
    assert_eq!(
        gate.blocked_rate_limits(Some(organization), &ns),
        vec!["openai/gpt-4.1".to_string()]
    );
    assert!(!gate
        .rate_limits()
        .try_admit(Some(organization), &ns, "openai/gpt-4.1", 0));
    assert!(gate
        .rate_limits()
        .try_admit(Some(organization), &ns, "other", 0));
    assert!(gate
        .rate_limits()
        .try_admit(Some(Uuid::new_v4()), &ns, "openai/gpt-4.1", 0));

    sqlx::query(
        "UPDATE task_executions SET status = 'completed', completed_at = NOW() WHERE id = \
         (SELECT id FROM task_executions WHERE organization_id = $1 \
          AND rate_limit_key = 'openai/gpt-4.1' LIMIT 1)",
    )
    .bind(organization)
    .execute(&pool)
    .await
    .expect("finish a task");
    refresh_rate_limits(&gate, &sources).await;
    assert!(gate.blocked_rate_limits(Some(organization), &ns).is_empty());

    clean(&pool, organization).await;
}

/// A key's requests a minute run out with what this engine hands out, and
/// tokens a minute with the costs the tasks report using.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_key_runs_out_of_its_requests_and_tokens_a_minute() {
    let pool = pool().await;
    let (organization, ns) = namespace(
        &pool,
        serde_json::json!({
            "rate_limit.req.requests_per_minute": "2",
            "rate_limit.tok.tokens_per_minute": "1000",
        }),
    )
    .await;
    let gate = FairnessGate::new();
    let sources = sources(&pool);
    refresh_caps(&gate, &sources).await;
    let limits = gate.rate_limits();

    assert!(gate.rate_limit_admit(Some(organization), &ns, "req", 0));
    assert!(limits.try_admit(Some(organization), &ns, "req", 0));
    assert!(!limits.try_admit(Some(organization), &ns, "req", 0));

    // Expected to cost 100, it used 1500: the minute's tokens are spent,
    // and then some.
    assert!(limits.try_admit(Some(organization), &ns, "tok", 100));
    limits.used(Some(organization), &ns, "tok", 100, 1500);
    let mut blocked = gate.blocked_rate_limits(Some(organization), &ns);
    blocked.sort();
    assert_eq!(blocked, vec!["req".to_string(), "tok".to_string()]);

    clean(&pool, organization).await;
}

/// A refusal pauses its key on every engine, even a key no setting limits:
/// the pause is kept in the database and read back, and a later, shorter
/// pause does not cut it short.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_refusal_pauses_its_key_on_every_engine() {
    let pool = pool().await;
    let (organization, ns) = namespace(
        &pool,
        serde_json::json!({ "rate_limit.limited.max_in_flight": "5" }),
    )
    .await;

    rate_limits::pause(
        &pool,
        Some(organization),
        &ns,
        "refused",
        Duration::from_secs(60),
    )
    .await
    .expect("pause");
    rate_limits::pause(
        &pool,
        Some(organization),
        &ns,
        "refused",
        Duration::from_secs(1),
    )
    .await
    .expect("pause again, shorter");
    let paused: Vec<_> = rate_limits::paused_keys(&pool)
        .await
        .expect("paused keys")
        .into_iter()
        .filter(|((o, _, _), _)| *o == Some(organization))
        .collect();
    assert_eq!(paused.len(), 1);
    let ((_, namespace, key), left) = &paused[0];
    assert_eq!((namespace.as_str(), key.as_str()), (ns.as_str(), "refused"));
    assert!(*left > Duration::from_secs(50), "the longer pause stands");

    // Another engine reads it.
    let other_engine = FairnessGate::new();
    let sources = sources(&pool);
    refresh_caps(&other_engine, &sources).await;
    refresh_rate_limits(&other_engine, &sources).await;
    assert_eq!(
        other_engine.blocked_rate_limits(Some(organization), &ns),
        vec!["refused".to_string()]
    );
    assert!(!other_engine
        .rate_limits()
        .try_admit(Some(organization), &ns, "refused", 0));

    // Once it ends, the key opens.
    sqlx::query("UPDATE rate_limit_pauses SET paused_until = NOW() WHERE organization_id = $1")
        .bind(organization)
        .execute(&pool)
        .await
        .expect("end the pause");
    refresh_rate_limits(&other_engine, &sources).await;
    assert!(other_engine
        .blocked_rate_limits(Some(organization), &ns)
        .is_empty());

    clean(&pool, organization).await;
}
