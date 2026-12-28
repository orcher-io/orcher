//! Retention deletes a run's journal only once the run has ended, long ago.
//!
//! A run replays from its journal. Retention used to delete every journal
//! entry older than its period whatever the run's state, so a run that slept,
//! waited on an event or ran longer than the period lost the start of its
//! history, and its next activation failed as non-deterministic or did the
//! work again (orcher-io/orcher#44). Every journal here is older than the
//! period; what decides is the run it belongs to.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test retention_keeps_open_journals -- --ignored --test-threads=1
//! ```

use orcher_core::jobs::{data_retention, RetentionDays};
use orcher_storage::schema::types::Namespace;
use sqlx::PgPool;
use uuid::Uuid;

fn database_url() -> String {
    std::env::var("TEST_DATABASE_URL")
        .unwrap_or_else(|_| "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string())
}

/// Days ago, as an interval Postgres subtracts from `NOW()`.
fn days_ago(days: i32) -> String {
    format!("{days} days")
}

/// A run in `status` that started 400 days ago, ended `ended_days_ago` days
/// ago if given, with a retry scheduled if `retry_scheduled`.
async fn run(
    pool: &PgPool,
    status: &str,
    ended_days_ago: Option<i32>,
    retry_scheduled: bool,
) -> String {
    run_in(pool, "default", status, ended_days_ago, retry_scheduled).await
}

/// [`run`] in `namespace`.
async fn run_in(
    pool: &PgPool,
    namespace: &str,
    status: &str,
    ended_days_ago: Option<i32>,
    retry_scheduled: bool,
) -> String {
    let id = Uuid::new_v4();
    // A UUID, as the engine makes them: a task names its run by it.
    let execution_id = id.to_string();
    sqlx::query(
        r#"INSERT INTO workflow_executions
             (id, execution_id, workflow_id, workflow_name, workflow_type, workflow_version,
              namespace, task_queue, status, trigger_type, submitted_at, created_at, updated_at,
              completed_at, retry_count, max_retries, next_retry_at)
           VALUES ($1, $2, $1, 'retention', 'retention', '1.0.0', $7, 'retention-q',
                   $3, 'api', NOW() - INTERVAL '400 days', NOW() - INTERVAL '400 days', NOW(),
                   NOW() - $4::interval, 0, $5,
                   CASE WHEN $6 THEN NOW() + INTERVAL '1 hour' END)"#,
    )
    .bind(id)
    .bind(&execution_id)
    .bind(status)
    .bind(ended_days_ago.map(days_ago))
    .bind(if retry_scheduled { 3 } else { 0 })
    .bind(retry_scheduled)
    .bind(namespace)
    .execute(pool)
    .await
    .expect("seed a run");
    journal(pool, &id.to_string(), &execution_id).await;
    execution_id
}

/// Three journal entries, written 400, 399 and 398 days ago.
async fn journal(pool: &PgPool, workflow_id: &str, execution_id: &str) {
    sqlx::query(
        r#"INSERT INTO workflow_execution_journal
             (workflow_id, execution_id, event_id, event_type, payload, timestamp, created_at)
           SELECT $1, $2, n, 'retention_test', '{}'::jsonb,
                  NOW() - make_interval(days => 401 - n), NOW() - make_interval(days => 401 - n)
           FROM generate_series(1, 3) AS n"#,
    )
    .bind(workflow_id)
    .bind(execution_id)
    .execute(pool)
    .await
    .expect("seed a journal");
}

async fn entries(pool: &PgPool, execution_id: &str) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM workflow_execution_journal WHERE execution_id = $1")
        .bind(execution_id)
        .fetch_one(pool)
        .await
        .expect("count journal entries")
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn retention_keeps_the_journal_of_a_run_that_has_not_ended_long_ago() {
    let pool = PgPool::connect(&database_url())
        .await
        .expect("connect to the test database");
    orcher_storage::setup::run_migrations(&pool)
        .await
        .expect("apply migrations");
    let period = RetentionDays::default().journal_entries;
    assert!(
        period < 200,
        "the ages below assume a period under 200 days"
    );

    let running = run(&pool, "running", None, false).await;
    let sleeping = run(&pool, "waiting", None, false).await;
    let retrying = run(&pool, "failed", Some(250), true).await;
    let ended_lately = run(&pool, "completed", Some(period - 10), false).await;
    let completed = run(&pool, "completed", Some(250), false).await;
    let terminated = run(&pool, "terminated", Some(250), false).await;
    let failed = run(&pool, "failed", Some(250), false).await;
    let orphan = format!("retention-orphan-{}", Uuid::new_v4());
    journal(&pool, &Uuid::new_v4().to_string(), &orphan).await;

    data_retention::run(&pool, &RetentionDays::default())
        .await
        .expect("run retention");

    for (name, execution_id) in [
        ("a running run", &running),
        ("a run waiting on an event or a timer", &sleeping),
        ("a failed run with a retry scheduled", &retrying),
        ("a run that ended within the period", &ended_lately),
    ] {
        assert_eq!(
            entries(&pool, execution_id).await,
            3,
            "retention deleted the journal of {name}, which it replays from"
        );
    }
    let retry_kept: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM workflow_executions WHERE execution_id = $1)",
    )
    .bind(&retrying)
    .fetch_one(&pool)
    .await
    .expect("look for the retrying run");
    assert!(
        retry_kept,
        "retention deleted a failed run whose retry is scheduled"
    );
    for (name, execution_id) in [
        ("a run completed before the period", &completed),
        ("a run terminated before the period", &terminated),
        ("a run that failed for good before the period", &failed),
        ("a run that no longer exists", &orphan),
    ] {
        assert_eq!(
            entries(&pool, execution_id).await,
            0,
            "retention kept the journal of {name}"
        );
    }

    for execution_id in [
        &running,
        &sleeping,
        &retrying,
        &ended_lately,
        &completed,
        &terminated,
        &failed,
        &orphan,
    ] {
        sqlx::query("DELETE FROM workflow_execution_journal WHERE execution_id = $1")
            .bind(execution_id)
            .execute(&pool)
            .await
            .expect("clean up the journal");
        sqlx::query("DELETE FROM workflow_executions WHERE execution_id = $1")
            .bind(execution_id)
            .execute(&pool)
            .await
            .expect("clean up the run");
    }
}

async fn exists(pool: &PgPool, execution_id: &str) -> bool {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM workflow_executions WHERE execution_id = $1)")
        .bind(execution_id)
        .fetch_one(pool)
        .await
        .expect("look for the run")
}

/// A run that ended before the period is deleted whichever way it ended.
/// Only completed, failed and cancelled runs were, so terminated, timed-out,
/// reset and restarted runs, and their journals, were kept for ever.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn retention_deletes_runs_that_ended_long_ago_in_every_ended_status() {
    let pool = PgPool::connect(&database_url())
        .await
        .expect("connect to the test database");
    orcher_storage::setup::run_migrations(&pool)
        .await
        .expect("apply migrations");

    let mut ended = Vec::new();
    for status in [
        "completed",
        "failed",
        "cancelled",
        "terminated",
        "timed_out",
        "restarted_fresh",
        "reset",
    ] {
        ended.push((status, run(&pool, status, Some(250), false).await));
    }
    // A restarted run whose successor is not known to exist yet is the
    // stranded-retry sweep's to finish, however old.
    let restarting = run(&pool, "restarted_fresh", Some(250), true).await;

    data_retention::run(&pool, &RetentionDays::default())
        .await
        .expect("run retention");

    for (status, execution_id) in &ended {
        assert!(
            !exists(&pool, execution_id).await,
            "retention kept a run {status} before the period"
        );
        assert_eq!(
            entries(&pool, execution_id).await,
            0,
            "retention kept the journal of a run {status} before the period"
        );
    }
    assert!(
        exists(&pool, &restarting).await,
        "retention deleted a restarted run whose successor may not exist yet"
    );

    for execution_id in ended.iter().map(|(_, id)| id).chain([&restarting]) {
        for table in ["workflow_execution_journal", "workflow_executions"] {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DELETE FROM {table} WHERE execution_id = $1"
            )))
            .bind(execution_id)
            .execute(&pool)
            .await
            .expect("clean up");
        }
    }
}

/// A namespace that sets its own period keeps its ended runs that long,
/// longer or shorter than the engine's; one left at the period every
/// namespace was given (7 days) and never set keeps them for the engine's.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn retention_keeps_ended_runs_for_their_namespaces_own_period_where_set() {
    let pool = PgPool::connect(&database_url())
        .await
        .expect("connect to the test database");
    orcher_storage::setup::run_migrations(&pool)
        .await
        .expect("apply migrations");
    let period = RetentionDays::default().workflow_executions;
    assert!(period > 30 && period < 250, "the ages below assume it");

    let suffix = Uuid::new_v4().simple().to_string();
    let (long, short, unset) = (
        format!("ret-long-{suffix}"),
        format!("ret-short-{suffix}"),
        format!("ret-unset-{suffix}"),
    );
    for (name, days, applies) in [(&long, 400, true), (&short, 10, true), (&unset, 7, false)] {
        sqlx::query(
            "INSERT INTO namespaces (id, name, retention_period_days, retention_applies) \
             VALUES ($1, $2, $3, $4)",
        )
        .bind(Uuid::new_v4())
        .bind(name)
        .bind(days)
        .bind(applies)
        .execute(&pool)
        .await
        .expect("seed a namespace");
    }

    let kept_long = run_in(&pool, &long, "completed", Some(250), false).await;
    let gone_short = run_in(&pool, &short, "completed", Some(20), false).await;
    let kept_short = run_in(&pool, &short, "completed", Some(5), false).await;
    let kept_unset = run_in(&pool, &unset, "completed", Some(20), false).await;
    let gone_unset = run_in(&pool, &unset, "completed", Some(250), false).await;

    data_retention::run(&pool, &RetentionDays::default())
        .await
        .expect("run retention");

    for (name, execution_id, kept) in [
        (
            "ended 250 days ago, in a namespace keeping 400",
            &kept_long,
            true,
        ),
        (
            "ended 20 days ago, in a namespace keeping 10",
            &gone_short,
            false,
        ),
        (
            "ended 5 days ago, in a namespace keeping 10",
            &kept_short,
            true,
        ),
        (
            "ended 20 days ago, in a namespace that set no period",
            &kept_unset,
            true,
        ),
        (
            "ended 250 days ago, in a namespace that set no period",
            &gone_unset,
            false,
        ),
    ] {
        assert_eq!(exists(&pool, execution_id).await, kept, "a run {name}");
        assert_eq!(
            entries(&pool, execution_id).await,
            if kept { 3 } else { 0 },
            "the journal of a run {name}"
        );
    }

    for execution_id in [
        &kept_long,
        &gone_short,
        &kept_short,
        &kept_unset,
        &gone_unset,
    ] {
        for table in ["workflow_execution_journal", "workflow_executions"] {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DELETE FROM {table} WHERE execution_id = $1"
            )))
            .bind(execution_id)
            .execute(&pool)
            .await
            .expect("clean up");
        }
    }
    sqlx::query("DELETE FROM namespaces WHERE name = ANY($1)")
        .bind(vec![long, short, unset])
        .execute(&pool)
        .await
        .expect("clean up the namespaces");
}

/// Only `retention_days` sets a namespace's own period. Released CLIs and the
/// UI send `retention_period_days` with a default (7) nobody chose, so a
/// namespace created with only that follows the engine's period; an update
/// with `retention_days: 0` returns a namespace to it.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_namespace_sets_its_own_retention_only_through_retention_days() {
    use orcher_core::grpc::services::NamespaceServiceImpl;
    use orcher_proto::orcher::v1::namespace_service_server::NamespaceService;
    use orcher_proto::orcher::v1::{
        CreateNamespaceRequest, GetNamespaceRequest, UpdateNamespaceRequest,
    };
    use std::sync::Arc;
    use tonic::Request;

    let pool = PgPool::connect(&database_url())
        .await
        .expect("connect to test database");
    orcher_storage::setup::run_migrations(&pool)
        .await
        .expect("apply migrations");
    let service = NamespaceServiceImpl::new(Arc::new(
        orcher_storage::repositories::domains::NamespaceRepository::new(pool.clone()),
    ));
    let suffix = &Uuid::new_v4().simple().to_string()[..12];
    let name = |what: &str| format!("ret-{what}-{suffix}");
    let create = |name: String, old: i32, days: Option<i32>| CreateNamespaceRequest {
        name,
        retention_period_days: old,
        retention_days: days,
        ..Default::default()
    };
    let info = |name: String| {
        let service = &service;
        async move {
            service
                .get_namespace(Request::new(GetNamespaceRequest { name }))
                .await
                .unwrap()
                .into_inner()
                .namespace
                .unwrap()
        }
    };

    // The older field alone, as released clients send it: stored, not applied.
    service
        .create_namespace(Request::new(create(name("old"), 7, None)))
        .await
        .unwrap();
    let ns = info(name("old")).await;
    assert_eq!(ns.retention_days, None);
    assert_eq!(ns.retention_period_days, 7);

    // retention_days applies.
    service
        .create_namespace(Request::new(create(name("own"), 7, Some(30))))
        .await
        .unwrap();
    assert_eq!(info(name("own")).await.retention_days, Some(30));

    // 0 or less on create is refused: leave it unset instead.
    let refused = service
        .create_namespace(Request::new(create(name("zero"), 7, Some(0))))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);

    // An update sets a period, then 0 returns to the engine's, keeping the
    // stored number.
    let update = |days: Option<i32>, old: i32| UpdateNamespaceRequest {
        name: name("old"),
        retention_period_days: old,
        retention_days: days,
        ..Default::default()
    };
    service
        .update_namespace(Request::new(update(Some(14), 0)))
        .await
        .unwrap();
    assert_eq!(info(name("old")).await.retention_days, Some(14));
    service
        .update_namespace(Request::new(update(Some(0), 0)))
        .await
        .unwrap();
    let ns = info(name("old")).await;
    assert_eq!(ns.retention_days, None);
    assert_eq!(ns.retention_period_days, 14);

    // An update naming the older field on purpose still applies it.
    service
        .update_namespace(Request::new(update(None, 21)))
        .await
        .unwrap();
    assert_eq!(info(name("old")).await.retention_days, Some(21));

    // A period past the longest allowed is refused in either field, on
    // create and on update; the longest itself is taken.
    let max = Namespace::MAX_RETENTION_DAYS;
    for request in [
        create(name("long"), 7, Some(max + 1)),
        create(name("long"), max + 1, None),
    ] {
        let refused = service
            .create_namespace(Request::new(request))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    }
    for (days, old) in [(Some(max + 1), 0), (None, max + 1), (Some(i32::MAX), 0)] {
        let refused = service
            .update_namespace(Request::new(update(days, old)))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    }
    assert_eq!(info(name("old")).await.retention_days, Some(21));
    service
        .update_namespace(Request::new(update(Some(max), 0)))
        .await
        .unwrap();
    assert_eq!(info(name("old")).await.retention_days, Some(max));
}

/// A period stored past the longest allowed, as before the API refused one,
/// is read as the longest: the cleanup still runs for every other namespace.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn retention_reads_a_stored_period_as_at_most_the_longest_allowed() {
    let pool = PgPool::connect(&database_url())
        .await
        .expect("connect to the test database");
    orcher_storage::setup::run_migrations(&pool)
        .await
        .expect("apply migrations");

    let suffix = Uuid::new_v4().simple().to_string();
    let (huge, short) = (format!("ret-huge-{suffix}"), format!("ret-ten-{suffix}"));
    for (name, days) in [(&huge, i32::MAX), (&short, 10)] {
        sqlx::query(
            "INSERT INTO namespaces (id, name, retention_period_days, retention_applies) \
             VALUES ($1, $2, $3, true)",
        )
        .bind(Uuid::new_v4())
        .bind(name)
        .bind(days)
        .execute(&pool)
        .await
        .expect("seed a namespace");
    }

    let kept_huge = run_in(&pool, &huge, "completed", Some(250), false).await;
    let gone_short = run_in(&pool, &short, "completed", Some(20), false).await;
    let gone_default = run(&pool, "completed", Some(250), false).await;

    data_retention::run(&pool, &RetentionDays::default())
        .await
        .expect("run retention");

    assert!(
        exists(&pool, &kept_huge).await,
        "the huge period's run stays"
    );
    for execution_id in [&gone_short, &gone_default] {
        assert!(
            !exists(&pool, execution_id).await,
            "a run past its period goes"
        );
        assert_eq!(entries(&pool, execution_id).await, 0, "and its journal");
    }

    for execution_id in [&kept_huge, &gone_short, &gone_default] {
        for table in ["workflow_execution_journal", "workflow_executions"] {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DELETE FROM {table} WHERE execution_id = $1"
            )))
            .bind(execution_id)
            .execute(&pool)
            .await
            .expect("clean up");
        }
    }
    sqlx::query("DELETE FROM namespaces WHERE name = ANY($1)")
        .bind(vec![huge, short])
        .execute(&pool)
        .await
        .expect("clean up the namespaces");
}

/// A task of the run `execution_id` that ended `ended_days_ago` days ago.
async fn task(pool: &PgPool, namespace: &str, execution_id: &str, ended_days_ago: i32) {
    sqlx::query(
        "INSERT INTO task_executions (id, task_id, task_type, workflow_id, execution_id, \
         task_queue, namespace, attempt_number, status, scheduled_at, started_at, completed_at) \
         VALUES ($1, 't', 'Echo', $2::uuid, $2::uuid, 'retention-q', $3, 1, 'completed', \
                 NOW() - $4::interval, NOW() - $4::interval, NOW() - $4::interval)",
    )
    .bind(Uuid::new_v4())
    .bind(execution_id)
    .bind(namespace)
    .bind(days_ago(ended_days_ago))
    .execute(pool)
    .await
    .expect("seed a task");
}

async fn tasks(pool: &PgPool, execution_id: &str) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM task_executions WHERE execution_id = $1::uuid")
        .bind(execution_id)
        .fetch_one(pool)
        .await
        .expect("count tasks")
}

/// A namespace's own period holds for the whole run: its journal and tasks,
/// which carry its inputs and results, go with it when the period is
/// shorter than the engine's, and stay with it when it is longer. A run in a
/// namespace without one leaves them to the engine's periods.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_namespaces_own_period_holds_for_a_runs_journal_and_tasks() {
    let pool = PgPool::connect(&database_url())
        .await
        .expect("connect to the test database");
    orcher_storage::setup::run_migrations(&pool)
        .await
        .expect("apply migrations");
    let defaults = RetentionDays::default();
    assert!(defaults.task_executions < 250 && defaults.workflow_executions > 10);

    let suffix = Uuid::new_v4().simple().to_string();
    let (short, long) = (format!("ret-3-{suffix}"), format!("ret-400-{suffix}"));
    for (name, days) in [(&short, 3), (&long, 400)] {
        sqlx::query(
            "INSERT INTO namespaces (id, name, retention_period_days, retention_applies) \
             VALUES ($1, $2, $3, true)",
        )
        .bind(Uuid::new_v4())
        .bind(name)
        .bind(days)
        .execute(&pool)
        .await
        .expect("seed a namespace");
    }

    let gone_short = run_in(&pool, &short, "completed", Some(10), false).await;
    task(&pool, &short, &gone_short, 10).await;
    let kept_long = run_in(&pool, &long, "completed", Some(250), false).await;
    task(&pool, &long, &kept_long, 250).await;
    // In a namespace without its own period: the engine's periods, as
    // before. Its journal is older than the engine's journal period, so the
    // run being kept is what keeps it; its task is not.
    let kept_default = run(&pool, "completed", Some(10), false).await;
    task(&pool, "default", &kept_default, 10).await;

    data_retention::run(&pool, &defaults)
        .await
        .expect("run retention");

    for (what, execution_id, kept, kept_tasks) in [
        (
            "ended 10 days ago, in a namespace keeping 3",
            &gone_short,
            false,
            0,
        ),
        (
            "ended 250 days ago, in a namespace keeping 400",
            &kept_long,
            true,
            1,
        ),
        (
            "ended 10 days ago, in a namespace without a period",
            &kept_default,
            true,
            1,
        ),
    ] {
        assert_eq!(exists(&pool, execution_id).await, kept, "a run {what}");
        assert_eq!(
            entries(&pool, execution_id).await,
            if kept { 3 } else { 0 },
            "the journal of a run {what}"
        );
        assert_eq!(
            tasks(&pool, execution_id).await,
            kept_tasks,
            "the tasks of a run {what}"
        );
    }

    for execution_id in [&gone_short, &kept_long, &kept_default] {
        sqlx::query("DELETE FROM task_executions WHERE execution_id = $1::uuid")
            .bind(execution_id)
            .execute(&pool)
            .await
            .expect("clean up");
        for table in ["workflow_execution_journal", "workflow_executions"] {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DELETE FROM {table} WHERE execution_id = $1"
            )))
            .bind(execution_id)
            .execute(&pool)
            .await
            .expect("clean up");
        }
    }
    sqlx::query("DELETE FROM namespaces WHERE name = ANY($1)")
        .bind(vec![short, long])
        .execute(&pool)
        .await
        .expect("clean up the namespaces");
}

/// Two step rows (`execution_log`) of the run `id`, with an input and
/// result, written `days_old` days ago.
async fn step_rows(pool: &PgPool, id: Uuid, days_old: i32) {
    sqlx::query(
        r#"INSERT INTO execution_log (workflow_id, step_name, status, input, result,
                                      created_at, started_at, completed_at)
           SELECT $1, 'step-' || n, 'completed', '{"card":"secret"}', '"done"',
                  NOW() - make_interval(days => $2), NOW() - make_interval(days => $2),
                  NOW() - make_interval(days => $2)
           FROM generate_series(1, 2) AS n"#,
    )
    .bind(id)
    .bind(days_old)
    .execute(pool)
    .await
    .expect("seed step rows");
}

async fn step_rows_of(pool: &PgPool, id: Uuid) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM execution_log WHERE workflow_id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .expect("count step rows")
}

async fn run_id(pool: &PgPool, execution_id: &str) -> Uuid {
    sqlx::query_scalar("SELECT id FROM workflow_executions WHERE execution_id = $1")
        .bind(execution_id)
        .fetch_one(pool)
        .await
        .expect("find the run")
}

/// A run's step rows hold every task's input and result: they go with the
/// run when retention deletes it, and rows a run left before that are swept.
/// The rows of a run that is kept stay.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn retention_deletes_a_runs_step_rows_with_it() {
    let pool = PgPool::connect(&database_url())
        .await
        .expect("connect to the test database");
    orcher_storage::setup::run_migrations(&pool)
        .await
        .expect("apply migrations");

    let kept = run_id(&pool, &run(&pool, "running", None, false).await).await;
    let completed = run(&pool, "completed", Some(250), false).await;
    let deleted = run_id(&pool, &completed).await;
    let left_over = Uuid::new_v4();
    // A run this engine can't see, as on a database not in its
    // configuration yet: too recent to be taken for gone.
    let unseen = Uuid::new_v4();
    // Older than any period a namespace can set, whatever other tests left
    // in the database.
    let old = Namespace::MAX_RETENTION_DAYS + 1;
    for id in [kept, deleted, left_over] {
        step_rows(&pool, id, old).await;
    }
    step_rows(&pool, unseen, 1).await;

    data_retention::run(&pool, &RetentionDays::default())
        .await
        .expect("run retention");
    assert_eq!(
        step_rows_of(&pool, deleted).await,
        0,
        "the deleted run's step rows stayed"
    );
    assert_eq!(step_rows_of(&pool, kept).await, 2);
    assert_eq!(
        step_rows_of(&pool, left_over).await,
        2,
        "retention alone sweeps nothing"
    );

    data_retention::sweep_all_step_rows(
        &pool,
        &[&pool],
        RetentionDays::default().workflow_executions,
    )
    .await
    .expect("sweep step rows");
    assert_eq!(
        step_rows_of(&pool, left_over).await,
        0,
        "left-over step rows stayed"
    );
    assert_eq!(
        step_rows_of(&pool, kept).await,
        2,
        "a kept run lost its step rows"
    );
    assert_eq!(
        step_rows_of(&pool, unseen).await,
        2,
        "a recent run's step rows were swept"
    );
    sqlx::query("DELETE FROM execution_log WHERE workflow_id = $1")
        .bind(unseen)
        .execute(&pool)
        .await
        .expect("clean up");
}
