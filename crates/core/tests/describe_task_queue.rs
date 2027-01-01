//! `DescribeTaskQueue` tells a client who polls a queue, so that it can warn
//! when a run is started on a queue no worker polls. It reads the poller
//! records every engine keeps, for the caller's organization only.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test describe_task_queue -- --ignored
//! ```

use orcher_core::engine::queues::outbox::OutboxQueue;
use orcher_core::events::EventBus;
use orcher_core::grpc::services::workflow::TaskQueueDirectory;
use orcher_core::grpc::services::WorkflowService;
use orcher_core::grpc::tenant::ORGANIZATION_METADATA_KEY;
use orcher_core::workflows::{JournalService, WorkflowExecutionService};
use orcher_events::bus::EventBusConfig;
use orcher_proto::orcher::v1::workflow_service_server::WorkflowService as WorkflowServiceTrait;
use orcher_proto::orcher::v1::{DescribeTaskQueueRequest, TaskQueuePollerKind};
use orcher_storage::repositories::domains::worker::{
    PollKind, SeenPoller, WorkerInstanceRepository,
};
use orcher_storage::repositories::domains::{
    coordination::OutboxRepository, journal::JournalRepository,
    workflow_execution::WorkflowExecutionRepository,
};
use sqlx::PgPool;
use std::sync::Arc;
use tonic::{Code, Request};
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

fn bare_service(pool: &PgPool) -> WorkflowService {
    let journal_repo = Arc::new(JournalRepository::new(pool.clone()));
    let exec_repo = Arc::new(WorkflowExecutionRepository::new(pool.clone()));
    let outbox_queue = Arc::new(OutboxQueue::new(Arc::new(OutboxRepository::new(Arc::new(
        pool.clone(),
    )))));
    let execution_service = Arc::new(WorkflowExecutionService::new(
        exec_repo.clone(),
        Arc::new(JournalService::new(journal_repo)),
        outbox_queue,
        EventBus::new(EventBusConfig::default()),
        pool.clone(),
    ));
    WorkflowService::new(execution_service, exec_repo)
}

fn service(pool: &PgPool) -> WorkflowService {
    bare_service(pool).with_task_queue_directory(TaskQueueDirectory {
        pollers: WorkerInstanceRepository::new(pool.clone()),
    })
}

/// A queue name no other test uses.
fn queue(name: &str) -> String {
    format!("describe-{name}-{}", Uuid::new_v4().simple())
}

fn seen(
    organization: Uuid,
    namespace: &str,
    queue: &str,
    kind: PollKind,
    process: &str,
) -> SeenPoller {
    SeenPoller {
        organization_id: organization,
        namespace: namespace.into(),
        task_queue: queue.into(),
        kind,
        worker_instance_id: process.into(),
        identity: format!("{process}-identity"),
    }
}

fn asked_by(organization: Uuid, namespace: &str, queue: &str) -> Request<DescribeTaskQueueRequest> {
    let mut request = Request::new(DescribeTaskQueueRequest {
        namespace: namespace.into(),
        task_queue: queue.into(),
    });
    request.metadata_mut().insert(
        ORGANIZATION_METADATA_KEY,
        organization.to_string().parse().unwrap(),
    );
    request
}

/// A caller sees the pollers of its own organization's queue, never another
/// organization's under the same queue name, and an empty namespace means
/// the default one.
#[tokio::test]
#[ignore]
async fn a_caller_sees_only_its_own_organizations_pollers() {
    let pool = pool().await;
    let repository = WorkerInstanceRepository::new(pool.clone());
    let (mine, theirs) = (Uuid::new_v4(), Uuid::new_v4());
    let queue = queue("tenancy");
    repository
        .record_pollers(&[
            seen(mine, "default", &queue, PollKind::Workflow, "mine-1"),
            seen(theirs, "default", &queue, PollKind::Workflow, "theirs-1"),
            seen(theirs, "default", &queue, PollKind::Task, "theirs-2"),
        ])
        .await
        .unwrap();
    let service = service(&pool);

    let answer = service
        .describe_task_queue(asked_by(mine, "", &queue))
        .await
        .unwrap()
        .into_inner();
    let processes: Vec<_> = answer
        .pollers
        .iter()
        .map(|p| p.worker_instance_id.as_str())
        .collect();
    assert_eq!(processes, ["mine-1"]);
    assert_eq!(answer.pollers[0].kind, TaskQueuePollerKind::Workflow as i32);
    assert_eq!(answer.pollers[0].identity, "mine-1-identity");
    assert!(answer.workflow_last_polled_at.is_some());
    assert!(
        answer.task_last_polled_at.is_none(),
        "another organization's task poller is not this caller's"
    );
    assert_eq!(answer.pollers_seen_within.unwrap().seconds, 60);
    assert!(!answer.scaled_on_demand);

    // Another namespace of the same organization has its own pollers.
    let elsewhere = service
        .describe_task_queue(asked_by(mine, "payments", &queue))
        .await
        .unwrap()
        .into_inner();
    assert!(elsewhere.pollers.is_empty());
    assert!(elsewhere.workflow_last_polled_at.is_none());
}

/// A poller last seen before the window is no longer listed, but the answer
/// still says when the queue was last polled, so a client can tell "never"
/// from "not lately".
#[tokio::test]
#[ignore]
async fn a_poller_seen_before_the_window_is_only_a_last_poll() {
    let pool = pool().await;
    let repository = WorkerInstanceRepository::new(pool.clone());
    let organization = Uuid::new_v4();
    let queue = queue("window");
    repository
        .record_pollers(&[seen(
            organization,
            "default",
            &queue,
            PollKind::Workflow,
            "gone-quiet",
        )])
        .await
        .unwrap();
    sqlx::query(
        "UPDATE task_queue_pollers SET last_seen = NOW() - INTERVAL '3 minutes' \
         WHERE task_queue = $1",
    )
    .bind(&queue)
    .execute(&pool)
    .await
    .unwrap();

    let answer = service(&pool)
        .describe_task_queue(asked_by(organization, "default", &queue))
        .await
        .unwrap()
        .into_inner();
    assert!(answer.pollers.is_empty());
    let last = answer
        .workflow_last_polled_at
        .expect("the last poll is kept");
    let age = chrono::Utc::now().timestamp() - last.seconds;
    assert!((170..=200).contains(&age), "last polled {age} s ago");
}

/// A queue nobody polled reads as empty, and a request without a queue name
/// is refused.
#[tokio::test]
#[ignore]
async fn an_unpolled_queue_reads_as_empty() {
    let pool = pool().await;
    let service = service(&pool);
    let answer = service
        .describe_task_queue(asked_by(Uuid::new_v4(), "default", &queue("none")))
        .await
        .unwrap()
        .into_inner();
    assert!(answer.pollers.is_empty());
    assert!(answer.workflow_last_polled_at.is_none());
    assert!(answer.task_last_polled_at.is_none());

    let refused = service
        .describe_task_queue(asked_by(Uuid::new_v4(), "default", ""))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);

    // Nor is a name longer than a queue name may be.
    let refused = service
        .describe_task_queue(asked_by(Uuid::new_v4(), "default", &"q".repeat(1_025)))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);
}

/// An engine built without the poller records says the call is not served,
/// which clients take as an older engine and stop asking.
#[tokio::test]
#[ignore]
async fn without_the_records_the_call_is_unimplemented() {
    let pool = pool().await;
    let refused = bare_service(&pool)
        .describe_task_queue(asked_by(Uuid::new_v4(), "default", &queue("bare")))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::Unimplemented);
}

/// A worker that names no organization serves every organization's runs, so
/// a caller with an organization is told of it, but without its identity or
/// process id, which are the operator's.
#[tokio::test]
#[ignore]
async fn a_worker_serving_every_organization_counts_without_its_name() {
    let pool = pool().await;
    let repository = WorkerInstanceRepository::new(pool.clone());
    let caller = Uuid::new_v4();
    let queue = queue("shared");
    repository
        .record_pollers(&[seen(
            Uuid::nil(),
            "default",
            &queue,
            PollKind::Task,
            "operator-worker",
        )])
        .await
        .unwrap();

    let answer = service(&pool)
        .describe_task_queue(asked_by(caller, "default", &queue))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(answer.pollers.len(), 1);
    let poller = &answer.pollers[0];
    assert_eq!(poller.kind, TaskQueuePollerKind::Task as i32);
    assert!(poller.identity.is_empty(), "{poller:?}");
    assert!(poller.worker_instance_id.is_empty(), "{poller:?}");
    assert!(answer.task_last_polled_at.is_some());
    assert!(answer.workflow_last_polled_at.is_none());
}

/// A caller held to one namespace or to some queues reads only those, as its
/// polls would.
#[tokio::test]
#[ignore]
async fn a_caller_held_to_a_namespace_reads_only_it() {
    use orcher_core::grpc::service_auth::{ServiceIdentity, ServicePermissions};
    let pool = pool().await;
    let queue = queue("held");
    let mut request = asked_by(Uuid::new_v4(), "payments", &queue);
    request.extensions_mut().insert(ServiceIdentity::new(
        "svc".into(),
        "billing".into(),
        Vec::new(),
        ServicePermissions::default(),
    ));
    let refused = service(&pool)
        .describe_task_queue(request)
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);
}

/// A caller held to some queues is refused another's, in its own namespace.
#[tokio::test]
#[ignore]
async fn a_caller_held_to_some_queues_reads_only_those() {
    use orcher_core::grpc::service_auth::{ServiceIdentity, ServicePermissions};
    let pool = pool().await;
    let theirs = queue("held-queue");
    let mut request = asked_by(Uuid::new_v4(), "billing", &theirs);
    request.extensions_mut().insert(ServiceIdentity::new(
        "svc".into(),
        "billing".into(),
        vec![queue("another")],
        ServicePermissions::default(),
    ));
    let refused = service(&pool)
        .describe_task_queue(request)
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);
}
