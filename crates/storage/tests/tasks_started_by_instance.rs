//! The task attempts a worker process was handed before a time and still
//! runs, read for a resuming worker session to hand back those the worker
//! no longer holds.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-storage --test tasks_started_by_instance -- --ignored --test-threads=1
//! ```

use orcher_common::types::time::Timestamptz;
use orcher_storage::repositories::domains::task_execution::TaskExecutionRepository;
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

/// A task attempt of a new workflow, in `status`, started `seconds_ago` by
/// `instance` of `organization` under `token`.
async fn attempt(
    pool: &PgPool,
    organization: Uuid,
    instance: &str,
    status: &str,
    seconds_ago: i32,
    token: &str,
) -> Uuid {
    let id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO task_executions (id, organization_id, task_id, task_type, workflow_id, \
             execution_id, task_queue, status, scheduled_at, started_at, attempt_number, \
             task_token, worker_instance_id) \
         VALUES ($1, $2, 'charge', 'charge', $3, $3, 'started-by-instance', $4, NOW(), \
             NOW() - make_interval(secs => $5), 1, $6, $7)",
    )
    .bind(Uuid::new_v4())
    .bind(organization)
    .bind(id)
    .bind(status)
    .bind(seconds_ago)
    .bind(token)
    .bind(instance)
    .execute(pool)
    .await
    .expect("insert the task");
    id
}

/// Only the process's own attempts, of its organization, started before the
/// time and still started, are read.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn only_the_processs_earlier_started_attempts_are_read() {
    let pool = pool().await;
    let repository = TaskExecutionRepository::new(pool.clone());
    let organization = Uuid::new_v4();
    let instance = format!("instance-{}", Uuid::new_v4());
    let other = format!("instance-{}", Uuid::new_v4());
    let tag = Uuid::new_v4();
    let token = |name: &str| format!("{name}-{tag}");

    let mut runs = vec![
        attempt(
            &pool,
            organization,
            &instance,
            "started",
            60,
            &token("earlier"),
        )
        .await,
        attempt(
            &pool,
            organization,
            &instance,
            "started",
            -60,
            &token("later"),
        )
        .await,
        attempt(
            &pool,
            organization,
            &instance,
            "scheduled",
            60,
            &token("not-started"),
        )
        .await,
        attempt(
            &pool,
            organization,
            &other,
            "started",
            60,
            &token("other-process"),
        )
        .await,
    ];
    runs.push(
        attempt(
            &pool,
            Uuid::new_v4(),
            &instance,
            "started",
            60,
            &token("other-organization"),
        )
        .await,
    );

    let read = repository
        .started_by_instance_before(Some(organization), &instance, Timestamptz::now())
        .await
        .expect("read the process's tasks");
    let tokens: Vec<&str> = read.iter().map(|(token, _)| token.as_str()).collect();
    assert_eq!(tokens, vec![token("earlier").as_str()]);
    assert_eq!(read[0].1, runs[0].to_string(), "the routing id of its run");

    for id in runs.drain(..) {
        let _ = sqlx::query("DELETE FROM task_executions WHERE workflow_id = $1")
            .bind(id)
            .execute(&pool)
            .await;
    }
}

/// A task handed out with a workflow's completion is recorded as the
/// completing process's, so it is read for that process like a polled one.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn an_eagerly_started_task_is_the_completing_processs() {
    let pool = pool().await;
    let repository = TaskExecutionRepository::new(pool.clone());
    let organization = Uuid::new_v4();
    let instance = format!("instance-{}", Uuid::new_v4());
    let token = format!("eager-{}", Uuid::new_v4());
    let run = attempt(&pool, organization, "", "scheduled", 0, "").await;
    let id: Uuid = sqlx::query_scalar("SELECT id FROM task_executions WHERE workflow_id = $1")
        .bind(run)
        .fetch_one(&pool)
        .await
        .expect("read the task");

    let started_at = Timestamptz::now() - std::time::Duration::from_secs(5);
    let mut conn = pool.acquire().await.expect("a connection");
    let started = TaskExecutionRepository::mark_started_eager_on(
        &mut conn,
        orcher_common::types::identifiers::TaskExecutionId::from_uuid(id),
        "worker@host",
        &token,
        started_at,
        started_at + std::time::Duration::from_secs(10),
        None,
        Some(&instance),
        None,
    )
    .await
    .expect("start the task eagerly");
    assert!(started.is_some(), "the task was not started");
    drop(conn);

    let read = repository
        .started_by_instance_before(Some(organization), &instance, Timestamptz::now())
        .await
        .expect("read the process's tasks");
    assert_eq!(read, vec![(token, run.to_string())]);

    let _ = sqlx::query("DELETE FROM task_executions WHERE workflow_id = $1")
        .bind(run)
        .execute(&pool)
        .await;
}

/// A run of `organization` claimed by `holder` for the process `instance`,
/// with one scheduled task; returns the run's and the task's ids.
async fn claimed_run_with_a_task(
    pool: &PgPool,
    organization: Uuid,
    holder: &str,
    instance: &str,
) -> (Uuid, Uuid) {
    let run = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO workflow_executions (id, execution_id, workflow_id, workflow_name, \
             workflow_version, namespace, task_queue, status, parameters, context, environment, \
             progress, total_steps, completed_steps, failed_steps, retried_steps, \
             organization_id, claimed_by, claimed_at, claimed_by_instance) \
         VALUES ($1, $2, $1, 'started-by-instance', '1.0.0', 'default', 'started-by-instance', \
             'running', '{}', '{}', '{}', '{}', 0, 0, 0, 0, $3, $4, NOW(), $5)",
    )
    .bind(run)
    .bind(run.to_string())
    .bind(organization)
    .bind(holder)
    .bind(instance)
    .execute(pool)
    .await
    .expect("insert the run");
    let task = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO task_executions (id, organization_id, task_id, task_type, workflow_id, \
             execution_id, task_queue, status, scheduled_at, attempt_number) \
         VALUES ($1, $2, 'charge', 'charge', $3, $4, 'started-by-instance', 'scheduled', NOW(), 1)",
    )
    .bind(task)
    .bind(organization)
    .bind(run)
    .bind(run)
    .execute(pool)
    .await
    .expect("insert the task");
    (run, task)
}

/// Starts `task` eagerly, as a completion naming `instance` (or none) and
/// admitted against the claim of `claim_holder`, and returns the process the
/// task was recorded against.
async fn started_for(
    pool: &PgPool,
    task: Uuid,
    instance: Option<&str>,
    claim_holder: Option<&str>,
) -> Option<String> {
    let started_at = Timestamptz::now();
    let mut tx = pool.begin().await.expect("a transaction");
    let started = TaskExecutionRepository::mark_started_eager_on(
        &mut tx,
        orcher_common::types::identifiers::TaskExecutionId::from_uuid(task),
        "worker@host",
        &format!("eager-{}", Uuid::new_v4()),
        started_at,
        started_at + std::time::Duration::from_secs(10),
        None,
        instance,
        claim_holder,
    )
    .await
    .expect("start the task eagerly");
    assert!(started.is_some(), "the task was not started");
    tx.commit().await.expect("commit");
    sqlx::query_scalar("SELECT worker_instance_id FROM task_executions WHERE id = $1")
        .bind(task)
        .fetch_one(pool)
        .await
        .expect("read the task's process")
}

async fn forget_run(pool: &PgPool, run: Uuid) {
    let _ = sqlx::query("DELETE FROM task_executions WHERE workflow_id = $1")
        .bind(run)
        .execute(pool)
        .await;
    let _ = sqlx::query("DELETE FROM workflow_executions WHERE id = $1")
        .bind(run)
        .execute(pool)
        .await;
}

/// A completion from a worker that names no process (an SDK before
/// sdk-core 0.29) still has its eager tasks recorded against the process
/// holding the run's claim, so they are released with that process. A claim
/// that has moved to another holder since the completion was admitted
/// records none, and a completion that names its process keeps its own.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn an_eager_task_of_a_completion_naming_no_process_goes_to_the_claims_process() {
    let pool = pool().await;
    let organization = Uuid::new_v4();
    let holder = format!("worker-{}-wf-driver-poller-0", Uuid::new_v4().simple());
    let instance = format!("instance-{}", Uuid::new_v4());

    let (run, task) = claimed_run_with_a_task(&pool, organization, &holder, &instance).await;
    assert_eq!(
        started_for(&pool, task, None, Some(&holder))
            .await
            .as_deref(),
        Some(instance.as_str()),
        "the task goes to the process holding the run's claim"
    );
    forget_run(&pool, run).await;

    let (run, task) = claimed_run_with_a_task(&pool, organization, &holder, &instance).await;
    assert_eq!(
        started_for(&pool, task, None, Some("another-holder")).await,
        None,
        "a claim held by someone else than the one admitted against gives no process"
    );
    forget_run(&pool, run).await;

    let (run, task) = claimed_run_with_a_task(&pool, organization, &holder, &instance).await;
    assert_eq!(
        started_for(&pool, task, None, None).await,
        None,
        "no holder given: no process, as before"
    );
    forget_run(&pool, run).await;

    let (run, task) = claimed_run_with_a_task(&pool, organization, &holder, &instance).await;
    assert_eq!(
        started_for(&pool, task, Some("named-process"), Some(&holder))
            .await
            .as_deref(),
        Some("named-process"),
        "a completion that names its process keeps it"
    );
    forget_run(&pool, run).await;
}

/// On an engine without authentication, attempts carry no organization, and
/// a process's are read as no organization's.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn without_authentication_the_attempts_of_no_organization_are_read() {
    let pool = pool().await;
    let repository = TaskExecutionRepository::new(pool.clone());
    let instance = format!("instance-{}", Uuid::new_v4());
    let token = format!("no-organization-{}", Uuid::new_v4());
    let run = attempt(&pool, Uuid::nil(), &instance, "started", 60, &token).await;
    sqlx::query("UPDATE task_executions SET organization_id = NULL WHERE workflow_id = $1")
        .bind(run)
        .execute(&pool)
        .await
        .expect("clear the organization");

    let read = repository
        .started_by_instance_before(None, &instance, Timestamptz::now())
        .await
        .expect("read the process's tasks");
    assert_eq!(read, vec![(token, run.to_string())]);
    let other = repository
        .started_by_instance_before(Some(Uuid::new_v4()), &instance, Timestamptz::now())
        .await
        .expect("read another organization's");
    assert!(
        other.is_empty(),
        "read an attempt of no organization for one"
    );

    let _ = sqlx::query("DELETE FROM task_executions WHERE workflow_id = $1")
        .bind(run)
        .execute(&pool)
        .await;
}
