//! ListWorkflows reads every filter a request gives it, pages in the order it
//! asks for, and DescribeWorkflowExecution reports how a run was started.
//!
//! A listing was always newest first, ignored `start_time_begin` and
//! `start_time_end`, and kept only the first status of `status_filter`;
//! Describe sent no `execution_config`. Found by the Go SDK.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test list_workflows_filters -- --ignored --test-threads=1
//! ```

use orcher_core::grpc::services::QueryService;
use orcher_proto::orcher::v1::query_service_server::QueryService as QueryServiceTrait;
use orcher_proto::orcher::v1::{
    DescribeWorkflowExecutionRequest, ListWorkflowsRequest, ListWorkflowsSortOrder,
    WorkflowExecutionStatus,
};
use orcher_storage::repositories::domains::{
    coordination::CoordinationRepository,
    journal::JournalRepository,
    schedule::ScheduleRepository,
    task_execution::TaskExecutionRepository,
    workflow_execution::{WorkflowExecutionLogsRepository, WorkflowExecutionRepository},
};
use sqlx::PgPool;
use std::sync::Arc;
use tonic::{Code, Request};
use uuid::Uuid;

async fn pool() -> PgPool {
    let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
        "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
    });
    PgPool::connect(&url)
        .await
        .expect("connect to the test database")
}

fn query_service(pool: &PgPool) -> QueryService {
    QueryService::new(
        Arc::new(WorkflowExecutionRepository::new(pool.clone())),
        Arc::new(JournalRepository::new(pool.clone())),
        Arc::new(WorkflowExecutionLogsRepository::new(pool.clone())),
        Arc::new(TaskExecutionRepository::new(pool.clone())),
        Arc::new(CoordinationRepository::new(Arc::new(pool.clone()))),
    )
    .with_schedule_repository(Arc::new(ScheduleRepository::new(pool.clone())))
}

/// A run seeded in `namespace`, submitted `submitted` seconds after the
/// epoch of the test, closed `closed` seconds after it (none: still open).
async fn seed(
    pool: &PgPool,
    namespace: &str,
    name: &str,
    status: &str,
    submitted: i64,
    closed: Option<i64>,
) -> (Uuid, String) {
    let id = Uuid::new_v4();
    let execution_id = format!("{name}-{}", id.simple());
    sqlx::query(
        r#"INSERT INTO workflow_executions
             (id, execution_id, workflow_id, workflow_name, workflow_type, workflow_version,
              namespace, task_queue, status, trigger_type,
              submitted_at, completed_at, created_at, updated_at)
           VALUES ($1, $2, $3, 'orders', 'orders', '1.0.0', $4, 'q', $5, 'api',
                   TIMESTAMPTZ '2026-01-01 00:00:00+00' + make_interval(secs => $6),
                   TIMESTAMPTZ '2026-01-01 00:00:00+00' + make_interval(secs => $7),
                   NOW(), NOW())"#,
    )
    .bind(id)
    .bind(&execution_id)
    .bind(name)
    .bind(namespace)
    .bind(status)
    .bind(submitted as f64)
    .bind(closed.map(|c| c as f64))
    .execute(pool)
    .await
    .expect("seed run");
    (id, execution_id)
}

async fn forget(pool: &PgPool, namespace: &str) {
    for q in [
        "DELETE FROM schedule_executions WHERE workflow_execution_id IN \
         (SELECT id FROM workflow_executions WHERE namespace = $1)",
        "DELETE FROM schedules WHERE name = $1",
        "DELETE FROM workflow_executions WHERE namespace = $1",
    ] {
        let _ = sqlx::query(q).bind(namespace).execute(pool).await;
    }
}

fn at(secs: i64) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: 1_767_225_600 + secs, // 2026-01-01T00:00:00Z
        nanos: 0,
    }
}

/// Every page of a listing, in order, as workflow ids.
async fn list_all(query: &QueryService, request: ListWorkflowsRequest) -> Vec<String> {
    let mut names = Vec::new();
    let mut token = Vec::new();
    loop {
        let page = query
            .list_workflows(Request::new(ListWorkflowsRequest {
                next_page_token: token,
                ..request.clone()
            }))
            .await
            .expect("list")
            .into_inner();
        names.extend(page.executions.into_iter().map(|e| e.workflow_id));
        if page.next_page_token.is_empty() {
            return names;
        }
        token = page.next_page_token;
    }
}

fn request(namespace: &str) -> ListWorkflowsRequest {
    ListWorkflowsRequest {
        namespace: namespace.to_string(),
        page_size: 2,
        ..Default::default()
    }
}

/// Five runs: a, b and c closed (b before c before a), d and e still open.
async fn five_runs(pool: &PgPool, namespace: &str) {
    seed(pool, namespace, "a", "completed", 10, Some(500)).await;
    seed(pool, namespace, "b", "failed", 20, Some(100)).await;
    seed(pool, namespace, "c", "timed_out", 30, Some(300)).await;
    seed(pool, namespace, "d", "running", 40, None).await;
    seed(pool, namespace, "e", "queued", 50, None).await;
}

/// Each sort order, read a page of two at a time.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_listing_pages_in_the_order_it_asks_for() {
    let pool = pool().await;
    let query = query_service(&pool);
    let namespace = format!("list-order-{}", Uuid::new_v4().simple());
    five_runs(&pool, &namespace).await;

    let in_order = |order: ListWorkflowsSortOrder| ListWorkflowsRequest {
        sort_order: order as i32,
        ..request(&namespace)
    };
    assert_eq!(
        list_all(&query, request(&namespace)).await,
        ["e", "d", "c", "b", "a"],
        "unspecified is newest first"
    );
    assert_eq!(
        list_all(&query, in_order(ListWorkflowsSortOrder::StartTimeAsc)).await,
        ["a", "b", "c", "d", "e"]
    );
    assert_eq!(
        list_all(&query, in_order(ListWorkflowsSortOrder::StartTimeDesc)).await,
        ["e", "d", "c", "b", "a"]
    );
    // Open runs have no close time, and come last either way; the page
    // boundary falls between the two of them.
    let open_last_asc = list_all(&query, in_order(ListWorkflowsSortOrder::CloseTimeAsc)).await;
    assert_eq!(open_last_asc[..3], ["b", "c", "a"]);
    let open_last_desc = list_all(&query, in_order(ListWorkflowsSortOrder::CloseTimeDesc)).await;
    assert_eq!(open_last_desc[..3], ["a", "c", "b"]);
    for listed in [open_last_asc, open_last_desc] {
        let mut open = listed[3..].to_vec();
        open.sort();
        assert_eq!(open, ["d", "e"], "every open run is listed once");
    }

    // A token is refused in another order rather than misread.
    let first = query
        .list_workflows(Request::new(request(&namespace)))
        .await
        .unwrap()
        .into_inner();
    let refused = query
        .list_workflows(Request::new(ListWorkflowsRequest {
            next_page_token: first.next_page_token,
            ..in_order(ListWorkflowsSortOrder::StartTimeAsc)
        }))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);

    forget(&pool, &namespace).await;
}

/// A start-time window and several statuses are each applied.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_listing_keeps_its_window_and_every_status() {
    let pool = pool().await;
    let query = query_service(&pool);
    let namespace = format!("list-filter-{}", Uuid::new_v4().simple());
    five_runs(&pool, &namespace).await;

    let window = ListWorkflowsRequest {
        start_time_begin: Some(at(20)),
        start_time_end: Some(at(50)),
        ..request(&namespace)
    };
    assert_eq!(
        list_all(&query, window).await,
        ["d", "c", "b"],
        "begin is inclusive and end exclusive"
    );

    let statuses = ListWorkflowsRequest {
        status_filter: vec![
            WorkflowExecutionStatus::Failed as i32,
            WorkflowExecutionStatus::TimedOut as i32,
            WorkflowExecutionStatus::Running as i32,
        ],
        ..request(&namespace)
    };
    assert_eq!(
        list_all(&query, statuses).await,
        ["e", "d", "c", "b"],
        "every status counts, and running includes queued"
    );

    forget(&pool, &namespace).await;
}

/// Describe reports a run's queue, time limits, retry policy and the cron
/// expression of the schedule that started it.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn describe_reports_how_a_run_was_started() {
    let pool = pool().await;
    let query = query_service(&pool);
    let namespace = format!("describe-config-{}", Uuid::new_v4().simple());

    let (id, execution_id) = seed(&pool, &namespace, "scheduled", "running", 0, None).await;
    sqlx::query(
        "UPDATE workflow_executions SET timeout_secs = 3600, run_timeout_secs = 600, \
         task_timeout_secs = 10, max_retries = 2, \
         retry_policy = '{\"initial_backoff_secs\": 1.5, \"backoff_multiplier\": 2.0, \
                          \"max_backoff_secs\": 60, \"non_retryable_error_types\": [\"Fatal\"]}' \
         WHERE id = $1",
    )
    .bind(id)
    .execute(&pool)
    .await
    .expect("set the run's settings");
    let schedule = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO schedules (id, name, cron_expression, task_template) \
         VALUES ($1, $2, '*/5 * * * *', '{}')",
    )
    .bind(schedule)
    .bind(&namespace)
    .execute(&pool)
    .await
    .expect("seed schedule");
    sqlx::query(
        "INSERT INTO schedule_executions \
             (schedule_id, execution_number, scheduled_at, workflow_execution_id) \
         VALUES ($1, 1, NOW(), $2)",
    )
    .bind(schedule)
    .bind(id)
    .execute(&pool)
    .await
    .expect("seed the fire");
    let (_, unscheduled) = seed(&pool, &namespace, "plain", "running", 0, None).await;

    let describe = |execution_id: String| {
        let query = &query;
        let namespace = namespace.clone();
        async move {
            query
                .describe_workflow_execution(Request::new(DescribeWorkflowExecutionRequest {
                    namespace,
                    execution_id,
                    ..Default::default()
                }))
                .await
                .expect("describe")
                .into_inner()
                .execution_config
                .expect("an execution config")
        }
    };

    let config = describe(execution_id).await;
    assert_eq!(config.task_queue, "q");
    assert_eq!(config.execution_timeout.unwrap().seconds, 3600);
    assert_eq!(config.run_timeout.unwrap().seconds, 600);
    assert_eq!(config.default_task_timeout.unwrap().seconds, 10);
    assert_eq!(config.cron_schedule, "*/5 * * * *");
    let retry = config.retry_policy.expect("a retry policy");
    assert_eq!(retry.maximum_attempts, 3, "two retries is three attempts");
    assert_eq!(retry.initial_interval.unwrap().nanos, 500_000_000);
    assert_eq!(retry.maximum_interval.unwrap().seconds, 60);
    assert_eq!(retry.non_retryable_error_types, ["Fatal"]);

    let plain = describe(unscheduled).await;
    assert_eq!(plain.cron_schedule, "");
    assert_eq!(plain.retry_policy, None, "a run started without a policy");
    assert_eq!(plain.execution_timeout, None);

    forget(&pool, &namespace).await;
}
