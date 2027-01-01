//! A worker process that dies holding an activation has it handed to another
//! worker within seconds, not after the claim timeout.
//!
//! A worker killed while it held an activation — just after it reported a
//! task's result, say, and the engine handed it the workflow's next step —
//! left the workflow claimed by the dead process for the whole claim timeout,
//! five minutes in production. Every engine now counts the polls open on it
//! by the process that sent them, records the processes it sees every refresh,
//! and releases what a process nobody has seen for a few refreshes held: its
//! unanswered activations, voided so that a late completion from it is not
//! applied, and its running task attempts once their heartbeats have stopped
//! too. A process is judged within the organization and namespace it polls.
//!
//! Requires PostgreSQL. The schema is created by the engine's own migration
//! runner. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test lapsed_worker_claims -- --ignored --test-threads=1
//! ```

use std::sync::Arc;
use std::time::{Duration, Instant};

use orcher_common::types::identifiers::{ExecutionId, WorkflowId};
use orcher_core::engine::dispatch::{
    LapsedWorkerClaims, LivenessSettings, PollingManager, TaskPollingManager,
};
use orcher_core::engine::queues::outbox::OutboxQueue;
use orcher_core::engine::WorkflowCoordinator;
use orcher_core::events::EventBus;
use orcher_core::grpc::services::ExecutionService;
use orcher_core::grpc::tenant::ORGANIZATION_METADATA_KEY;
use orcher_core::retries::{TimeoutWatcher, TimeoutWatcherConfig};
use orcher_core::workflows::{
    ChildWorkflowManager, CommandProcessor, JournalService, WorkflowExecutionService,
};
use orcher_events::bus::EventBusConfig;
use orcher_proto::orcher::v1::execution_service_server::ExecutionService as ExecutionServiceTrait;
use orcher_proto::orcher::v1::{
    command, Command, CommandType, CompleteWorkflowCommandAttributes,
    CompleteWorkflowExecutionRequest, PollTaskExecutionRequest, PollTaskExecutionResponse,
    PollWorkflowExecutionRequest, PollWorkflowExecutionResponse, RecordTaskHeartbeatRequest,
    ScheduleTaskCommandAttributes, StartTimerCommandAttributes, TaskCapabilities,
};
use orcher_storage::repositories::domains::matching::{MatchTask, MatchingStore, PgMatchingStore};
use orcher_storage::repositories::domains::worker::WorkerInstanceRepository;
use orcher_storage::repositories::domains::{
    child_workflow::ChildWorkflowRepository, coordination::OutboxRepository,
    journal::JournalRepository, task_execution::TaskExecutionRepository,
    workflow_execution::WorkflowExecutionRepository,
};
use orcher_storage::repositories::{ExecutionLogRepository, PostgresExecutionLogRepository};
use sqlx::PgPool;
use tonic::Request;
use uuid::Uuid;

const NAMESPACE: &str = "default";
/// What the claim timeout is in production, and here: nothing in these tests
/// waits for it, and no reclaimer runs.
const CLAIM_TIMEOUT_SECS: i64 = 300;
/// Each engine records what it sees every second here, and a process unseen
/// for three of those has lapsed.
const REFRESH: Duration = Duration::from_secs(1);
const MISSED_REFRESHES: u32 = 3;
/// The engine's default heartbeat timeout in the task test: long enough that
/// the heartbeat timeout itself could not be what times the attempt out first.
const DEFAULT_HEARTBEAT_SECS: u64 = 8;

async fn pool() -> PgPool {
    let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
        "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
    });
    let pool = PgPool::connect(&url)
        .await
        .expect("connect to the test database");
    static MIGRATED: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();
    MIGRATED
        .get_or_init(|| async {
            orcher_storage::setup::run_migrations(&pool)
                .await
                .expect("apply migrations");
        })
        .await;
    pool
}

fn lapse() -> Duration {
    REFRESH * MISSED_REFRESHES
}

/// One engine: its polls and completions, and its release of what lapsed
/// worker processes held, running as `main` runs it. The release stops when
/// this is dropped.
struct Engine {
    service: Arc<ExecutionService>,
    started: Instant,
    _stop: tokio::sync::oneshot::Sender<()>,
    _heartbeat: Option<Heartbeat>,
}

/// An engine's heartbeat in `cluster_members`, kept until this is dropped.
struct Heartbeat(tokio::task::JoinHandle<()>);

impl Drop for Heartbeat {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// How recent a heartbeat must be for an engine to count as running, here.
const LIVE_WITHIN: Duration = Duration::from_secs(3);

/// Record the engine `node_id` alive in `cluster_members` every half second.
fn heartbeat(pool: &PgPool, node_id: &str) -> Heartbeat {
    let pool = pool.clone();
    let node_id = node_id.to_string();
    Heartbeat(tokio::spawn(async move {
        loop {
            let _ = sqlx::query(
                "INSERT INTO cluster_members (node_id, address, status, heartbeat_at) \
                 VALUES ($1, 'test', 'active', now()) \
                 ON CONFLICT (node_id) DO UPDATE SET heartbeat_at = now()",
            )
            .bind(&node_id)
            .execute(&pool)
            .await;
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }))
}

impl Engine {
    /// Wait until the release has watched long enough to judge anyone, so a
    /// test measures the release and not the warm-up.
    async fn warmed_up(&self) {
        let ready = lapse() + REFRESH * 2;
        let elapsed = self.started.elapsed();
        if elapsed < ready {
            tokio::time::sleep(ready - elapsed).await;
        }
    }
}

async fn engine(pool: &PgPool, shards: Option<Vec<PgPool>>) -> Engine {
    engine_with(pool, shards, None, false, None).await
}

/// `prefetch`: polls claim in batches and hand the rest out from a buffer, as
/// the engine does by default.
async fn engine_with(
    pool: &PgPool,
    shards: Option<Vec<PgPool>>,
    matching: Option<Arc<PgMatchingStore>>,
    prefetch: bool,
    disconnect_grace: Option<Duration>,
) -> Engine {
    engine_as(
        pool,
        shards,
        matching,
        prefetch,
        disconnect_grace,
        REFRESH,
        None,
    )
    .await
}

/// As [`engine_with`], recording its sightings every `refresh`, and, as the
/// engine `node`, which processes are connected to it, with its heartbeat
/// kept.
async fn engine_as(
    pool: &PgPool,
    shards: Option<Vec<PgPool>>,
    matching: Option<Arc<PgMatchingStore>>,
    prefetch: bool,
    disconnect_grace: Option<Duration>,
    refresh: Duration,
    node: Option<&str>,
) -> Engine {
    let journal_repo = Arc::new(JournalRepository::new(pool.clone()));
    let journal_service = Arc::new(JournalService::new(journal_repo.clone()));
    let exec_repo = Arc::new(WorkflowExecutionRepository::new(pool.clone()));
    let task_execution_repo = Arc::new(TaskExecutionRepository::new(pool.clone()));
    if let Some(pools) = shards {
        let router = Arc::new(orcher_cluster::MultiPoolRouter::with_vshards(pools, 16));
        exec_repo.set_shard_resolver(router.clone());
        task_execution_repo.set_shard_resolver(router.clone());
        journal_repo.set_shard_resolver(router);
    }
    let outbox_queue = Arc::new(OutboxQueue::new(Arc::new(OutboxRepository::new(Arc::new(
        pool.clone(),
    )))));
    let event_bus = EventBus::new(EventBusConfig::default());
    let execution_log_repo = Arc::new(PostgresExecutionLogRepository::new(pool.clone()));
    let child_workflow_manager = Arc::new(ChildWorkflowManager::new(
        Arc::new(ChildWorkflowRepository::new(pool.clone())),
        journal_service.clone(),
        Arc::new(WorkflowExecutionService::new(
            exec_repo.clone(),
            journal_service.clone(),
            outbox_queue.clone(),
            event_bus.clone(),
            pool.clone(),
        )),
    ));
    let polling_manager =
        PollingManager::new(exec_repo.clone(), journal_repo.clone(), CLAIM_TIMEOUT_SECS);
    let polling_manager = Arc::new(if prefetch {
        polling_manager.with_prefetch(orcher_dispatch::polling::PrefetchConfig::default())
    } else {
        polling_manager
    });
    let coordinator = Arc::new(
        WorkflowCoordinator::new(
            Arc::new(pool.clone()),
            orcher_core::engine::CoordinatorConfig::default(),
        )
        .await
        .expect("create coordinator"),
    );
    let command_processor = CommandProcessor::new(
        journal_service,
        child_workflow_manager,
        event_bus,
        execution_log_repo.clone(),
        task_execution_repo.clone(),
        exec_repo.clone(),
        Arc::new(pool.clone()),
    )
    .with_coordinator(coordinator)
    .with_polling_manager(polling_manager.clone());
    let task_polling_manager = Arc::new(TaskPollingManager::new(outbox_queue));
    if let Some(store) = matching.clone() {
        task_polling_manager.set_matching_store(store as Arc<dyn MatchingStore>);
    }
    let task_side = matching.map(|store| {
        (
            store,
            task_execution_repo.clone(),
            task_polling_manager.clone(),
        )
    });
    let service = Arc::new(
        ExecutionService::new(
            Arc::new(command_processor),
            polling_manager.clone(),
            execution_log_repo as Arc<dyn ExecutionLogRepository>,
            journal_repo,
            exec_repo.clone(),
            task_execution_repo,
            pool.clone(),
        )
        .with_task_polling_manager(task_polling_manager)
        .with_default_heartbeat_timeout(Some(Duration::from_secs(DEFAULT_HEARTBEAT_SECS))),
    );

    // As `main` wires it: the release records what this engine's polls see,
    // and times out tasks through the timeout watcher, whose own loop is not
    // running here.
    let mut release = LapsedWorkerClaims::new(
        service.worker_liveness(),
        WorkerInstanceRepository::new(pool.clone()),
        exec_repo,
        polling_manager,
        LivenessSettings {
            refresh,
            missed_refreshes: MISSED_REFRESHES,
            claim_timeout_secs: CLAIM_TIMEOUT_SECS,
        },
    )
    .with_tasks(TimeoutWatcher::new(
        pool.clone(),
        TimeoutWatcherConfig {
            grace_period_secs: 0,
            ..TimeoutWatcherConfig::default()
        },
    ));
    if let Some(grace) = disconnect_grace {
        release = release.release_on_disconnect(grace);
    }
    if let Some(node) = node {
        release = release.with_engine(node, LIVE_WITHIN);
    }
    let heartbeat = node.map(|node| heartbeat(pool, node));
    if let Some((store, tasks, polling)) = task_side {
        release = release.with_matching(store, tasks, polling);
    }
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(Arc::new(release).run(async move {
        let _ = stopped.await;
    }));
    Engine {
        service,
        started: Instant::now(),
        _stop: stop,
        _heartbeat: heartbeat,
    }
}

/// A running workflow, unclaimed, on `task_queue` in `db`, owned by
/// `organization`.
async fn workflow(
    db: &PgPool,
    id: Uuid,
    task_queue: &str,
    organization: Option<Uuid>,
) -> (Uuid, String) {
    let execution_id = Uuid::new_v4().to_string();
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_version, namespace,
            task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps, organization_id
        )
        VALUES ($1, $2, $1, 'lapsed-worker-claims', '1.0.0', $3, $4, 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0, $5)
        "#,
    )
    .bind(id)
    .bind(&execution_id)
    .bind(NAMESPACE)
    .bind(task_queue)
    .bind(organization)
    .execute(db)
    .await
    .expect("insert workflow");
    (id, execution_id)
}

fn queue() -> String {
    format!("lapsed-{}", Uuid::new_v4().simple())
}

/// A worker process: the identity its workflow poller sends, and the id its
/// polls name it by.
#[derive(Clone)]
struct Process {
    poller: String,
    instance: String,
    organization: Option<Uuid>,
    /// The peer address its polls come over, as the server reports a TCP
    /// connection's; none for polls over no connection the engine watches.
    connection: Option<std::net::SocketAddr>,
    /// The engine that relayed its polls, for polls another engine relayed.
    relayed_by: Option<&'static str>,
}

fn process(organization: Option<Uuid>) -> Process {
    let identity = format!("worker-{}", Uuid::new_v4().simple());
    Process {
        poller: format!("{identity}-wf-driver-poller-0"),
        instance: Uuid::new_v4().to_string(),
        organization,
        connection: None,
        relayed_by: None,
    }
}

/// `request`, sent for `organization` when there is one, as the auth layer
/// leaves it once it has established who the caller acts for.
fn acting_for<T>(organization: Option<Uuid>, mut request: Request<T>) -> Request<T> {
    if let Some(organization) = organization {
        request.metadata_mut().insert(
            ORGANIZATION_METADATA_KEY,
            organization.to_string().parse().unwrap(),
        );
    }
    request
}

/// A workflow poll from `process` that waits up to `timeout_secs`.
async fn poll(
    service: &ExecutionService,
    task_queue: &str,
    process: &Process,
    timeout_secs: i64,
) -> PollWorkflowExecutionResponse {
    let mut request = Request::new(PollWorkflowExecutionRequest {
        task_queue: task_queue.to_string(),
        namespace: NAMESPACE.to_string(),
        identity: process.poller.clone(),
        poll_timeout: Some(orcher_proto::prost_types::Duration {
            seconds: timeout_secs,
            nanos: 0,
        }),
        worker_instance_id: process.instance.clone(),
        ..Default::default()
    });
    if let Some(node) = process.relayed_by {
        request.metadata_mut().insert(
            orcher_core::grpc::forward::FORWARDED_BY_HEADER,
            node.parse().unwrap(),
        );
    }
    if let Some(peer) = process.connection {
        request
            .extensions_mut()
            .insert(tonic::transport::server::TcpConnectInfo {
                local_addr: None,
                remote_addr: Some(peer),
            });
    }
    service
        .poll_workflow_execution(acting_for(process.organization, request))
        .await
        .expect("poll")
        .into_inner()
}

/// The process's other pollers, idle on `task_queue`, polling for as long as
/// the process lives. Aborting the handle is the process dying: its polls end
/// with it, as a killed worker's connections do.
fn keep_polling(
    service: Arc<ExecutionService>,
    task_queue: String,
    process: Process,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let got = poll(&service, &task_queue, &process, 2).await;
            assert!(
                got.execution_id.is_empty(),
                "an idle poller of a live process was handed work"
            );
        }
    })
}

/// A completion of the activation `token` names that ends the workflow with
/// `result`.
fn finish(
    process: &Process,
    id: Uuid,
    execution_id: &str,
    token: &str,
    result: &str,
) -> Request<CompleteWorkflowExecutionRequest> {
    acting_for(
        process.organization,
        Request::new(CompleteWorkflowExecutionRequest {
            workflow_id: id.to_string(),
            execution_id: execution_id.to_string(),
            namespace: NAMESPACE.to_string(),
            identity: process.poller.clone(),
            stream_entry_id: token.to_string(),
            commands: vec![Command {
                command_type: CommandType::CompleteWorkflow as i32,
                attributes: Some(command::Attributes::CompleteWorkflow(
                    CompleteWorkflowCommandAttributes {
                        result: result.as_bytes().to_vec(),
                    },
                )),
            }],
            ..Default::default()
        }),
    )
}

/// A completion of the activation `token` names that parks the workflow on a
/// timer, which keeps its claim until the timer fires.
fn park_on_a_timer(
    process: &Process,
    id: Uuid,
    execution_id: &str,
    token: &str,
) -> Request<CompleteWorkflowExecutionRequest> {
    acting_for(
        process.organization,
        Request::new(CompleteWorkflowExecutionRequest {
            workflow_id: id.to_string(),
            execution_id: execution_id.to_string(),
            namespace: NAMESPACE.to_string(),
            identity: process.poller.clone(),
            stream_entry_id: token.to_string(),
            commands: vec![Command {
                command_type: CommandType::StartTimer as i32,
                attributes: Some(command::Attributes::StartTimer(
                    StartTimerCommandAttributes {
                        timer_id: "an-hour".to_string(),
                        start_to_fire_timeout: Some(orcher_proto::prost_types::Duration {
                            seconds: 3600,
                            nanos: 0,
                        }),
                    },
                )),
            }],
            ..Default::default()
        }),
    )
}

/// Who holds the claim, which process it is recorded against, and which
/// activation is current.
async fn claim_of(db: &PgPool, id: Uuid) -> (Option<String>, Option<String>, i64) {
    sqlx::query_as(
        "SELECT claimed_by, claimed_by_instance, activation_seq FROM workflow_executions \
         WHERE id = $1",
    )
    .bind(id)
    .fetch_one(db)
    .await
    .expect("read the claim")
}

async fn status_and_result(db: &PgPool, id: Uuid) -> (String, Option<String>) {
    sqlx::query_as("SELECT status, result::text FROM workflow_executions WHERE id = $1")
        .bind(id)
        .fetch_one(db)
        .await
        .expect("read the status")
}

/// How many times the workflow's journal records it completing.
async fn completions_journaled(db: &PgPool, execution_id: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT COUNT(*) FROM workflow_execution_journal \
         WHERE execution_id = $1 AND event_type = 'WorkflowExecutionCompleted'",
    )
    .bind(execution_id)
    .fetch_one(db)
    .await
    .expect("count completions")
}

/// Wait up to `within` for the claim on `id` to be released.
async fn released_within(db: &PgPool, id: Uuid, within: Duration) -> bool {
    let deadline = Instant::now() + within;
    while Instant::now() < deadline {
        if claim_of(db, id).await.0.is_none() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

/// A new organization, and the user that owns it.
async fn organization(pool: &PgPool) -> Uuid {
    let owner = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO users (id, email, password_hash, hash_algorithm, password_changed_at) \
         VALUES ($1, $2, 'x', 'argon2', NOW())",
    )
    .bind(owner)
    .bind(format!("owner-{owner}@lapsed-worker-claims.test"))
    .execute(pool)
    .await
    .expect("seed user");
    let organization = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO organizations (id, name, display_name, slug, owner_id) \
         VALUES ($1, $2, $2, $2, $3)",
    )
    .bind(organization)
    .bind(format!("org-{organization}"))
    .bind(owner)
    .execute(pool)
    .await
    .expect("seed organization");
    organization
}

async fn forget_organization(pool: &PgPool, organization: Uuid) {
    let owner: Option<Uuid> =
        sqlx::query_scalar("SELECT owner_id FROM organizations WHERE id = $1")
            .bind(organization)
            .fetch_optional(pool)
            .await
            .ok()
            .flatten();
    let _ = sqlx::query("DELETE FROM organizations WHERE id = $1")
        .bind(organization)
        .execute(pool)
        .await;
    if let Some(owner) = owner {
        let _ = sqlx::query("DELETE FROM users WHERE id = $1")
            .bind(owner)
            .execute(pool)
            .await;
    }
}

async fn cleanup(db: &PgPool, ids: &[Uuid], processes: &[&Process]) {
    for id in ids {
        for q in [
            "DELETE FROM timer_queue WHERE workflow_id = $1",
            "DELETE FROM task_executions WHERE workflow_id = $1",
            "DELETE FROM matching_partitions WHERE workflow_id = $1",
            "DELETE FROM outbox_queue WHERE workflow_id = $1",
            "DELETE FROM workflow_execution_journal WHERE execution_id IN \
             (SELECT execution_id FROM workflow_executions WHERE id = $1)",
            "DELETE FROM workflow_execution_logs WHERE execution_id IN \
             (SELECT execution_id FROM workflow_executions WHERE id = $1)",
            "DELETE FROM workflow_executions WHERE id = $1",
        ] {
            let _ = sqlx::query(q).bind(id).execute(db).await;
        }
    }
    for process in processes {
        let _ = sqlx::query("DELETE FROM worker_instances WHERE worker_instance_id = $1")
            .bind(&process.instance)
            .execute(db)
            .await;
    }
}

/// The issue itself. A worker gets the workflow's next activation and dies
/// with it — its process killed, its other pollers gone with it. Another
/// worker is handed the activation within a few refreshes, finishes the
/// workflow, and the workflow finishes once. A second workflow the dead
/// worker had already parked on a timer keeps its claim: nothing waits on the
/// dead worker for it.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_dead_workers_activation_goes_to_another_worker_within_seconds() {
    let pool = pool().await;
    let engine = engine(&pool, None).await;
    let task_queue = queue();
    let (id, execution_id) = workflow(&pool, Uuid::new_v4(), &task_queue, None).await;
    let (parked, parked_execution) = workflow(&pool, Uuid::new_v4(), &task_queue, None).await;
    let a = process(None);

    // The first worker parks one workflow and takes the other's activation.
    let first = poll(&engine.service, &task_queue, &a, 5).await;
    let second = poll(&engine.service, &task_queue, &a, 5).await;
    let (to_park, held) = if first.execution_id == parked_execution {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(held.execution_id, execution_id);
    engine
        .service
        .complete_workflow_execution(park_on_a_timer(
            &a,
            parked,
            &parked_execution,
            &to_park.stream_entry_id,
        ))
        .await
        .expect("park the other workflow");
    let pollers = keep_polling(engine.service.clone(), task_queue.clone(), a.clone());
    engine.warmed_up().await;
    // Alive, the worker keeps both.
    assert_eq!(
        claim_of(&pool, id).await.1.as_deref(),
        Some(a.instance.as_str())
    );

    // Killed: its polls end and it never polls again.
    pollers.abort();
    let killed = Instant::now();

    let b = process(None);
    let handed = poll(&engine.service, &task_queue, &b, 30).await;
    let waited = killed.elapsed();
    eprintln!("the dead worker's activation reached another worker {waited:?} after it died");
    assert_eq!(
        handed.execution_id, execution_id,
        "the second worker was not handed the dead worker's activation within 30s"
    );
    // The lapse, plus a refresh for the last sighting to be recorded, one for
    // a sweep to come round, and one to spare — not the claim timeout.
    let bound = lapse() + REFRESH * 3;
    assert!(
        waited <= bound,
        "the activation reached the second worker {waited:?} after the first died; \
         expected within {bound:?}"
    );

    engine
        .service
        .complete_workflow_execution(finish(
            &b,
            id,
            &execution_id,
            &handed.stream_entry_id,
            r#"{"by":"b"}"#,
        ))
        .await
        .expect("the second worker finishes the workflow");
    let (status, result) = status_and_result(&pool, id).await;
    assert_eq!(status, "completed");
    assert_eq!(result.as_deref(), Some(r#"{"by": "b"}"#));
    assert_eq!(completions_journaled(&pool, &execution_id).await, 1);

    // The parked workflow was not released: its activation was answered.
    assert_eq!(
        claim_of(&pool, parked).await.0.as_deref(),
        Some(a.poller.as_str())
    );

    cleanup(&pool, &[id, parked], &[&a, &b]).await;
}

/// As the engine runs by default, with polls claiming in batches: the
/// activation a batch claim hands straight to the poll that claimed it is
/// recorded against that poll's process, as one handed out of the buffer is,
/// and goes to another worker within seconds when that process dies.
/// Delivered straight from the batch, it named no process, and waited for the
/// claim timeout.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn the_first_activation_of_a_batch_is_released_when_its_worker_dies() {
    let pool = pool().await;
    let engine = engine_with(&pool, None, None, true, None).await;
    let task_queue = queue();
    let (id, execution_id) = workflow(&pool, Uuid::new_v4(), &task_queue, None).await;
    let a = process(None);

    let held = poll(&engine.service, &task_queue, &a, 5).await;
    assert_eq!(held.execution_id, execution_id);
    assert_eq!(
        claim_of(&pool, id).await.1.as_deref(),
        Some(a.instance.as_str()),
        "the batch's first activation names the process it went to"
    );
    let pollers = keep_polling(engine.service.clone(), task_queue.clone(), a.clone());
    engine.warmed_up().await;
    pollers.abort();
    let killed = Instant::now();

    let b = process(None);
    let handed = poll(&engine.service, &task_queue, &b, 30).await;
    let waited = killed.elapsed();
    assert_eq!(
        handed.execution_id, execution_id,
        "the second worker was not handed the dead worker's activation within 30s"
    );
    let bound = lapse() + REFRESH * 3;
    assert!(
        waited <= bound,
        "the activation reached the second worker {waited:?} after the first died; \
         expected within {bound:?}"
    );

    cleanup(&pool, &[id], &[&a, &b]).await;
}

/// The dead worker was only cut off, and answers after all. Its activation
/// was voided when it was released, so its completion is acknowledged and not
/// applied — before the activation is handed out again, and after — and the
/// workflow finishes once, as the worker that took over finished it.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_late_completion_from_the_presumed_dead_worker_is_not_applied() {
    let pool = pool().await;
    let engine = engine(&pool, None).await;
    let task_queue = queue();
    let (id, execution_id) = workflow(&pool, Uuid::new_v4(), &task_queue, None).await;
    let a = process(None);

    let held = poll(&engine.service, &task_queue, &a, 5).await;
    assert_eq!(held.execution_id, execution_id);
    let (_, _, activation) = claim_of(&pool, id).await;
    // Unseen from here on: no poll of its own is open.
    engine.warmed_up().await;
    assert!(
        released_within(&pool, id, lapse() + REFRESH * 3).await,
        "the claim of a process nobody sees was not released"
    );
    let (_, instance, voided) = claim_of(&pool, id).await;
    assert_eq!(instance, None);
    assert!(
        voided > activation,
        "the released activation was not voided"
    );

    // Late, with nobody holding the workflow yet.
    engine
        .service
        .complete_workflow_execution(finish(
            &a,
            id,
            &execution_id,
            &held.stream_entry_id,
            r#"{"by":"a"}"#,
        ))
        .await
        .expect("a stale completion is acknowledged");
    assert_eq!(
        status_and_result(&pool, id).await,
        ("running".to_string(), None)
    );
    assert_eq!(completions_journaled(&pool, &execution_id).await, 0);

    let b = process(None);
    let handed = poll(&engine.service, &task_queue, &b, 5).await;
    assert_eq!(handed.execution_id, execution_id);
    engine
        .service
        .complete_workflow_execution(finish(
            &b,
            id,
            &execution_id,
            &handed.stream_entry_id,
            r#"{"by":"b"}"#,
        ))
        .await
        .expect("the second worker finishes the workflow");

    // And late again, after the workflow finished.
    engine
        .service
        .complete_workflow_execution(finish(
            &a,
            id,
            &execution_id,
            &held.stream_entry_id,
            r#"{"by":"a"}"#,
        ))
        .await
        .expect("a stale completion is acknowledged");
    assert_eq!(
        status_and_result(&pool, id).await,
        ("completed".to_string(), Some(r#"{"by": "b"}"#.to_string()))
    );
    assert_eq!(completions_journaled(&pool, &execution_id).await, 1);

    cleanup(&pool, &[id], &[&a, &b]).await;
}

/// A worker that is still polling keeps what it holds, however long the
/// activation takes: only a process nobody sees is judged.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_live_worker_keeps_its_activation() {
    let pool = pool().await;
    let engine = engine(&pool, None).await;
    let task_queue = queue();
    let (id, execution_id) = workflow(&pool, Uuid::new_v4(), &task_queue, None).await;
    let a = process(None);

    let held = poll(&engine.service, &task_queue, &a, 5).await;
    assert_eq!(held.execution_id, execution_id);
    let claim = claim_of(&pool, id).await;
    // Its other pollers on a queue of their own, so that a claim released
    // under it could not be taken straight back by it and pass unnoticed.
    let pollers = keep_polling(engine.service.clone(), queue(), a.clone());
    engine.warmed_up().await;
    tokio::time::sleep(lapse() + REFRESH * 3).await;
    assert_eq!(
        claim_of(&pool, id).await,
        claim,
        "a live worker's activation was released or handed out again"
    );

    engine
        .service
        .complete_workflow_execution(finish(
            &a,
            id,
            &execution_id,
            &held.stream_entry_id,
            r#"{"by":"a"}"#,
        ))
        .await
        .expect("complete");
    pollers.abort();
    assert_eq!(
        status_and_result(&pool, id).await,
        ("completed".to_string(), Some(r#"{"by": "a"}"#.to_string()))
    );

    cleanup(&pool, &[id], &[&a]).await;
}

/// A process is known within the organization its polls were made for. Two
/// tenants' workers that send the same instance id are two processes: one
/// that keeps polling does not keep the other's claims alive, and the one
/// that dies has only its own organization's claims released.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_worker_is_judged_within_its_own_organization() {
    let pool = pool().await;
    let engine = engine(&pool, None).await;
    let (x, y) = (organization(&pool).await, organization(&pool).await);
    let task_queue = queue();
    let (in_x, execution_x) = workflow(&pool, Uuid::new_v4(), &task_queue, Some(x)).await;
    let (in_y, execution_y) = workflow(&pool, Uuid::new_v4(), &task_queue, Some(y)).await;
    let shared = Uuid::new_v4().to_string();
    let of_x = Process {
        instance: shared.clone(),
        ..process(Some(x))
    };
    let of_y = Process {
        instance: shared,
        ..process(Some(y))
    };

    assert_eq!(
        poll(&engine.service, &task_queue, &of_x, 5)
            .await
            .execution_id,
        execution_x
    );
    assert_eq!(
        poll(&engine.service, &task_queue, &of_y, 5)
            .await
            .execution_id,
        execution_y
    );
    let claim_y = claim_of(&pool, in_y).await;
    // The worker of y lives on, its other pollers on a queue of their own so
    // that a claim released under it could not be taken straight back; the
    // worker of x dies.
    let pollers = keep_polling(engine.service.clone(), queue(), of_y.clone());
    engine.warmed_up().await;

    assert!(
        released_within(&pool, in_x, lapse() + REFRESH * 3).await,
        "the dead worker's claim was kept alive by another tenant's process with its id"
    );
    tokio::time::sleep(REFRESH * 2).await;
    assert_eq!(
        claim_of(&pool, in_y).await,
        claim_y,
        "a live worker's claim was released for another tenant's dead process"
    );

    pollers.abort();
    cleanup(&pool, &[in_x, in_y], &[&of_x, &of_y]).await;
    forget_organization(&pool, x).await;
    forget_organization(&pool, y).await;
}

/// A peer address no other test uses.
fn connection() -> Option<std::net::SocketAddr> {
    let port = 1024 + (Uuid::new_v4().as_u128() % 60_000) as u16;
    Some(std::net::SocketAddr::from(([10, 9, 8, 7], port)))
}

const DISCONNECT_GRACE: Duration = Duration::from_secs(1);

/// A killed worker's connection closes at once. The engine sees that, and
/// hands its activation to another worker within the grace and a moment,
/// not a whole lapse later.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_worker_that_drops_its_connection_has_its_activation_released_within_the_grace() {
    let pool = pool().await;
    let engine = engine_with(&pool, None, None, false, Some(DISCONNECT_GRACE)).await;
    let task_queue = queue();
    let (id, execution_id) = workflow(&pool, Uuid::new_v4(), &task_queue, None).await;
    let mut a = process(None);
    a.connection = connection();

    let held = poll(&engine.service, &task_queue, &a, 5).await;
    assert_eq!(held.execution_id, execution_id);
    let pollers = keep_polling(engine.service.clone(), task_queue.clone(), a.clone());
    engine.warmed_up().await;
    assert_eq!(
        claim_of(&pool, id).await.1.as_deref(),
        Some(a.instance.as_str())
    );

    // Killed: its polls end and its connection closes.
    pollers.abort();
    let _ = pollers.await;
    engine
        .service
        .worker_liveness()
        .connection_closed(a.connection.unwrap());
    let killed = Instant::now();

    let b = process(None);
    let handed = poll(&engine.service, &task_queue, &b, 30).await;
    let waited = killed.elapsed();
    eprintln!(
        "the disconnected worker's activation reached another worker {waited:?} after it died"
    );
    assert_eq!(handed.execution_id, execution_id);
    let bound = DISCONNECT_GRACE + Duration::from_secs(1);
    assert!(
        waited <= bound && waited < lapse(),
        "the activation reached the second worker {waited:?} after the first dropped its \
         connection; expected within {bound:?}, well before the {:?} lapse",
        lapse()
    );

    engine
        .service
        .complete_workflow_execution(finish(
            &b,
            id,
            &execution_id,
            &handed.stream_entry_id,
            r#"{"by":"b"}"#,
        ))
        .await
        .expect("the second worker finishes the workflow");
    assert_eq!(status_and_result(&pool, id).await.0, "completed");
    cleanup(&pool, &[id], &[&a, &b]).await;
}

/// As the engine runs by default, with polls claiming in batches: a worker's
/// poll claims a batch, is handed the first run, and the rest wait in the
/// buffer for the next poll. The worker is killed and none comes back for the
/// queue. Every run of the batch is released within the grace and a moment,
/// not only the one it was handed: the buffered ones named no process, so the
/// release never found them, and they stayed claimed for the claim timeout.
/// A worker that comes for the queue later is handed each of them once.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_dead_workers_buffered_batch_is_released_when_no_worker_comes_back() {
    let pool = pool().await;
    let engine = engine_with(&pool, None, None, true, Some(DISCONNECT_GRACE)).await;
    let task_queue = queue();
    let mut runs = Vec::new();
    for _ in 0..4 {
        runs.push(workflow(&pool, Uuid::new_v4(), &task_queue, None).await);
    }
    let ids: Vec<Uuid> = runs.iter().map(|(id, _)| *id).collect();
    let mut a = process(None);
    a.connection = connection();

    let held = poll(&engine.service, &task_queue, &a, 5).await;
    assert!(runs.iter().any(|(_, e)| *e == held.execution_id));
    for id in &ids {
        let (claimed_by, instance, _) = claim_of(&pool, *id).await;
        assert!(claimed_by.is_some(), "the batch did not claim every run");
        assert_eq!(
            instance.as_deref(),
            Some(a.instance.as_str()),
            "a run of the batch does not name the process whose poll claimed it"
        );
    }
    // Alive meanwhile, polling another queue, so that only its death
    // releases anything.
    let pollers = keep_polling(engine.service.clone(), queue(), a.clone());
    engine.warmed_up().await;
    for id in &ids {
        assert!(
            claim_of(&pool, *id).await.0.is_some(),
            "released while alive"
        );
    }

    // Killed: its polls end and its connection closes. Nobody else polls.
    pollers.abort();
    let _ = pollers.await;
    engine
        .service
        .worker_liveness()
        .connection_closed(a.connection.unwrap());
    let bound = DISCONNECT_GRACE + Duration::from_secs(1);
    for id in &ids {
        assert!(
            released_within(&pool, *id, bound).await,
            "a run of the dead worker's batch was still claimed {bound:?} after it died"
        );
    }

    // A worker that comes later is handed each run once, none of them left
    // stale in the buffer.
    let b = process(None);
    let mut handed = Vec::new();
    for _ in 0..runs.len() {
        handed.push(poll(&engine.service, &task_queue, &b, 5).await.execution_id);
    }
    handed.sort();
    let mut expected: Vec<String> = runs.iter().map(|(_, e)| e.clone()).collect();
    expected.sort();
    assert_eq!(handed, expected);

    cleanup(&pool, &ids, &[&a, &b]).await;
}

/// A worker whose connection to one engine breaks and that polls another
/// instead is alive: the engine it dropped off finds it recorded by the other
/// since, and releases nothing.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_worker_that_moves_to_another_engine_keeps_its_activation() {
    let pool = pool().await;
    let first = engine_with(&pool, None, None, false, Some(DISCONNECT_GRACE)).await;
    let second = engine_with(&pool, None, None, false, Some(DISCONNECT_GRACE)).await;
    let task_queue = queue();
    let (id, execution_id) = workflow(&pool, Uuid::new_v4(), &task_queue, None).await;
    let mut a = process(None);
    a.connection = connection();

    let held = poll(&first.service, &task_queue, &a, 5).await;
    assert_eq!(held.execution_id, execution_id);
    let pollers = keep_polling(first.service.clone(), task_queue.clone(), a.clone());
    first.warmed_up().await;
    second.warmed_up().await;
    let before = claim_of(&pool, id).await;

    // Its polls to the first engine stop, long enough for that engine's
    // records of it to be older than what follows. Then its connection
    // there closes, and it polls the second engine at once, which records it
    // then rather than at its next refresh.
    pollers.abort();
    let _ = pollers.await;
    tokio::time::sleep(REFRESH * 2).await;
    first
        .service
        .worker_liveness()
        .connection_closed(a.connection.unwrap());
    let mut moved = a.clone();
    moved.connection = connection();
    let pollers = keep_polling(second.service.clone(), task_queue.clone(), moved);

    tokio::time::sleep(DISCONNECT_GRACE * 2).await;
    // Still claimed for it, and not released and claimed again: the
    // activation it holds is the one it was handed.
    assert_eq!(
        claim_of(&pool, id).await,
        before,
        "a worker that moved to another engine lost its activation"
    );

    pollers.abort();
    cleanup(&pool, &[id], &[&a]).await;
}

/// Live workers connected to two engines, whose connection to one closes (a
/// balancer recycling it) while they keep polling the other, which writes
/// its sightings only every few seconds, as every engine does. The closings
/// are spread over that engine's refresh, so some come just before it writes. None is taken for
/// dead: the other engine records, as it happens, that each is connected.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore] // Requires PostgreSQL
async fn a_worker_still_connected_to_another_engine_keeps_its_activation() {
    let pool = pool().await;
    let slow = Duration::from_secs(5);
    let a_node = format!("a-{}", Uuid::new_v4().simple());
    let b_node = format!("b-{}", Uuid::new_v4().simple());
    let a = engine_as(
        &pool,
        None,
        None,
        false,
        Some(DISCONNECT_GRACE),
        slow,
        Some(&a_node),
    )
    .await;
    let b = engine_as(
        &pool,
        None,
        None,
        false,
        Some(DISCONNECT_GRACE),
        slow,
        Some(&b_node),
    )
    .await;
    a.warmed_up().await;

    let n = 10u32;
    let mut held = Vec::new();
    for _ in 0..n {
        let task_queue = queue();
        let (id, execution_id) = workflow(&pool, Uuid::new_v4(), &task_queue, None).await;
        let mut on_a = process(None);
        on_a.connection = connection();
        let mut on_b = on_a.clone();
        on_b.connection = connection();
        let got = poll(&b.service, &task_queue, &on_b, 5).await;
        assert_eq!(got.execution_id, execution_id);
        let pollers = keep_polling(b.service.clone(), task_queue, on_b);
        // Seen on the first engine too, as a claim renewal there would be.
        a.service
            .worker_liveness()
            .sighted(None, NAMESPACE, &on_a.instance, "w", on_a.connection);
        held.push((id, on_a, pollers, claim_of(&pool, id).await));
    }

    for (_, on_a, _, _) in &held {
        tokio::time::sleep(slow / n).await;
        a.service
            .worker_liveness()
            .connection_closed(on_a.connection.unwrap());
    }
    tokio::time::sleep(DISCONNECT_GRACE * 3).await;

    let mut lost = 0;
    for (id, _, _, before) in &held {
        if claim_of(&pool, *id).await != *before {
            lost += 1;
        }
    }
    assert_eq!(
        lost, 0,
        "{lost} of {n} live workers had their activation released"
    );

    let ids: Vec<Uuid> = held.iter().map(|h| h.0).collect();
    let processes: Vec<&Process> = held.iter().map(|h| &h.1).collect();
    for (_, _, pollers, _) in &held {
        pollers.abort();
    }
    cleanup(&pool, &ids, &processes).await;
    for node in [&a_node, &b_node] {
        let _ = sqlx::query("DELETE FROM worker_connections WHERE node_id = $1")
            .bind(node)
            .execute(&pool)
            .await;
        let _ = sqlx::query("DELETE FROM cluster_members WHERE node_id = $1")
            .bind(node)
            .execute(&pool)
            .await;
    }
}

/// The records of an engine that runs on are removed: by the first engine
/// back after a database outage long enough to take it for stopped, or lost
/// in a failover. It writes them again at its next refresh, so the live
/// workers connected to it are not taken for gone elsewhere from then on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore] // Requires PostgreSQL
async fn connections_removed_while_their_engine_runs_are_written_again() {
    let pool = pool().await;
    let slow = Duration::from_secs(5);
    let a_node = format!("a-{}", Uuid::new_v4().simple());
    let b_node = format!("b-{}", Uuid::new_v4().simple());
    let a = engine_as(
        &pool,
        None,
        None,
        false,
        Some(DISCONNECT_GRACE),
        slow,
        Some(&a_node),
    )
    .await;
    let b = engine_as(
        &pool,
        None,
        None,
        false,
        Some(DISCONNECT_GRACE),
        slow,
        Some(&b_node),
    )
    .await;
    a.warmed_up().await;

    let n = 10u32;
    let mut held = Vec::new();
    for _ in 0..n {
        let task_queue = queue();
        let (id, execution_id) = workflow(&pool, Uuid::new_v4(), &task_queue, None).await;
        let mut on_a = process(None);
        on_a.connection = connection();
        let mut on_b = on_a.clone();
        on_b.connection = connection();
        let got = poll(&b.service, &task_queue, &on_b, 5).await;
        assert_eq!(got.execution_id, execution_id);
        let pollers = keep_polling(b.service.clone(), task_queue, on_b);
        // Seen on the first engine too, as a claim renewal there would be.
        a.service
            .worker_liveness()
            .sighted(None, NAMESPACE, &on_a.instance, "w", on_a.connection);
        held.push((id, on_a, pollers, claim_of(&pool, id).await));
    }

    // A database outage of 10 minutes: no engine could write a heartbeat, and
    // the first to run again removes every other engine's records.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("UPDATE cluster_members SET heartbeat_at = now() - interval '11 minutes' WHERE node_id = $1")
        .bind(&b_node).execute(&mut *tx).await.unwrap();
    let removed = sqlx::query(
        "DELETE FROM worker_connections p WHERE p.node_id = $1 AND NOT EXISTS (SELECT 1 FROM cluster_members m \
         WHERE m.node_id = p.node_id AND m.heartbeat_at >= now() - interval '10 minutes')")
        .bind(&b_node).execute(&mut *tx).await.unwrap().rows_affected();
    tx.commit().await.unwrap();
    // Longer than two refreshes, with heartbeats back.
    tokio::time::sleep(slow * 2 + Duration::from_secs(1)).await;
    let back: i64 =
        sqlx::query_scalar("SELECT count(*) FROM worker_connections WHERE node_id = $1")
            .bind(&b_node)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(removed, u64::from(n));
    assert_eq!(
        back,
        i64::from(n),
        "the removed records were not written again"
    );

    for (_, on_a, _, _) in &held {
        tokio::time::sleep(slow / n).await;
        a.service
            .worker_liveness()
            .connection_closed(on_a.connection.unwrap());
    }
    tokio::time::sleep(DISCONNECT_GRACE * 3).await;

    let mut lost = 0;
    for (id, _, _, before) in &held {
        if claim_of(&pool, *id).await != *before {
            lost += 1;
        }
    }
    assert_eq!(
        lost, 0,
        "{lost} of {n} live workers had their activation released"
    );

    let ids: Vec<Uuid> = held.iter().map(|h| h.0).collect();
    let processes: Vec<&Process> = held.iter().map(|h| &h.1).collect();
    for (_, _, pollers, _) in &held {
        pollers.abort();
    }
    cleanup(&pool, &ids, &processes).await;
    for node in [&a_node, &b_node] {
        let _ = sqlx::query("DELETE FROM worker_connections WHERE node_id = $1")
            .bind(node)
            .execute(&pool)
            .await;
        let _ = sqlx::query("DELETE FROM cluster_members WHERE node_id = $1")
            .bind(node)
            .execute(&pool)
            .await;
    }
}

/// An engine that stops without removing the connections it recorded holds
/// no process up: once its heartbeat is stale, a worker killed while it was
/// connected to it is released as if it never had been.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn connections_recorded_by_a_stopped_engine_do_not_keep_a_dead_worker() {
    let pool = pool().await;
    let a_node = format!("a-{}", Uuid::new_v4().simple());
    let stopped = format!("stopped-{}", Uuid::new_v4().simple());
    let a = engine_as(
        &pool,
        None,
        None,
        false,
        Some(DISCONNECT_GRACE),
        REFRESH,
        Some(&a_node),
    )
    .await;
    let task_queue = queue();
    let (id, execution_id) = workflow(&pool, Uuid::new_v4(), &task_queue, None).await;
    let mut p = process(None);
    p.connection = connection();
    // The stopped engine's last heartbeat is long past, and its record of
    // the process was left behind.
    sqlx::query(
        "INSERT INTO cluster_members (node_id, address, status, heartbeat_at) \
         VALUES ($1, 'test', 'active', now() - interval '1 minute')",
    )
    .bind(&stopped)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO worker_connections (namespace, worker_instance_id, node_id) \
         VALUES ($1, $2, $3)",
    )
    .bind(NAMESPACE)
    .bind(&p.instance)
    .bind(&stopped)
    .execute(&pool)
    .await
    .unwrap();

    let got = poll(&a.service, &task_queue, &p, 5).await;
    assert_eq!(got.execution_id, execution_id);
    a.warmed_up().await;
    a.service
        .worker_liveness()
        .connection_closed(p.connection.unwrap());
    assert!(
        released_within(&pool, id, DISCONNECT_GRACE * 4).await,
        "a dead worker was kept by a stopped engine's record"
    );

    cleanup(&pool, &[id], &[&p]).await;
    let _ = sqlx::query("DELETE FROM worker_connections WHERE node_id = ANY($1)")
        .bind(vec![a_node.clone(), stopped.clone()])
        .execute(&pool)
        .await;
    let _ = sqlx::query("DELETE FROM cluster_members WHERE node_id = ANY($1)")
        .bind(vec![a_node, stopped])
        .execute(&pool)
        .await;
}

/// A killed worker that also had polls open on another engine, relayed there
/// by the engine it was connected to: those polls end only once that engine
/// lets them go, after the worker went. Their ending is not a sighting, so
/// the activation is still released within the grace, not a lapse later.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_killed_worker_whose_relayed_polls_end_later_is_released_within_the_grace() {
    let pool = pool().await;
    let first = engine_with(&pool, None, None, false, Some(DISCONNECT_GRACE)).await;
    let second = engine_with(&pool, None, None, false, Some(DISCONNECT_GRACE)).await;
    let task_queue = queue();
    let (id, execution_id) = workflow(&pool, Uuid::new_v4(), &task_queue, None).await;
    let mut a = process(None);
    a.connection = connection();

    let held = poll(&first.service, &task_queue, &a, 5).await;
    assert_eq!(held.execution_id, execution_id);
    let pollers = keep_polling(first.service.clone(), task_queue.clone(), a.clone());
    // Its relayed polls reach the second engine over that engine's
    // connection, not its own.
    let mut relayed = a.clone();
    relayed.connection = None;
    relayed.relayed_by = Some("node-a");
    let relays = keep_polling(second.service.clone(), task_queue.clone(), relayed);
    first.warmed_up().await;
    second.warmed_up().await;
    // Both engines have recorded it, with its polls open.
    tokio::time::sleep(REFRESH * 2).await;

    // Killed: its polls end and its connection closes. The relayed polls
    // end a moment later, when the first engine drops them.
    pollers.abort();
    let _ = pollers.await;
    first
        .service
        .worker_liveness()
        .connection_closed(a.connection.unwrap());
    let killed = Instant::now();
    tokio::time::sleep(Duration::from_millis(300)).await;
    relays.abort();
    let _ = relays.await;

    let b = process(None);
    let handed = poll(&first.service, &task_queue, &b, 30).await;
    let waited = killed.elapsed();
    eprintln!("the activation reached another worker {waited:?} after the first died");
    assert_eq!(handed.execution_id, execution_id);
    let bound = DISCONNECT_GRACE + REFRESH + Duration::from_secs(1);
    assert!(
        waited <= bound && waited < lapse(),
        "the activation reached the second worker {waited:?} after the first died; expected \
         within {bound:?}, well before the {:?} lapse",
        lapse()
    );

    engine_finish(&first, &b, id, &execution_id, &handed.stream_entry_id).await;
    cleanup(&pool, &[id], &[&a, &b]).await;
}

async fn engine_finish(
    engine: &Engine,
    worker: &Process,
    id: Uuid,
    execution_id: &str,
    stream_entry_id: &str,
) {
    engine
        .service
        .complete_workflow_execution(finish(
            worker,
            id,
            execution_id,
            stream_entry_id,
            r#"{"by":"b"}"#,
        ))
        .await
        .expect("the second worker finishes the workflow");
}

/// A poll relayed to another engine for a worker that has just been killed
/// can still be out there, and hand out work there after the worker went.
/// That is not a sighting of the worker: the engine it was connected to sees
/// it, not the one relays reach. What it held, and what the relayed poll
/// claimed for it, is released within the grace, not a lapse later.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn work_a_relayed_poll_hands_out_after_the_worker_died_keeps_it_no_longer() {
    let pool = pool().await;
    let first = engine_with(&pool, None, None, false, Some(DISCONNECT_GRACE)).await;
    let second = engine_with(&pool, None, None, false, Some(DISCONNECT_GRACE)).await;
    let task_queue = queue();
    let (id, execution_id) = workflow(&pool, Uuid::new_v4(), &task_queue, None).await;
    let mut a = process(None);
    a.connection = connection();

    let held = poll(&first.service, &task_queue, &a, 5).await;
    assert_eq!(held.execution_id, execution_id);
    let pollers = keep_polling(first.service.clone(), task_queue.clone(), a.clone());
    first.warmed_up().await;
    second.warmed_up().await;
    tokio::time::sleep(REFRESH * 2).await;

    // Killed: its polls end and its connection closes.
    pollers.abort();
    let _ = pollers.await;
    first
        .service
        .worker_liveness()
        .connection_closed(a.connection.unwrap());
    let killed = Instant::now();
    // A poll the first engine had relayed for it is still out on the second,
    // and is handed a run that became ready.
    let (late, late_execution_id) = workflow(&pool, Uuid::new_v4(), &task_queue, None).await;
    let mut relayed = a.clone();
    relayed.connection = None;
    relayed.relayed_by = Some("node-a");
    let claimed = poll(&second.service, &task_queue, &relayed, 5).await;
    assert_eq!(claimed.execution_id, late_execution_id);
    assert!(
        second.service.worker_liveness().is_empty(),
        "a relayed poll counted its process as seen"
    );

    // Both runs reach another worker within the grace.
    let b = process(None);
    let mut handed = Vec::new();
    while handed.len() < 2 {
        let got = poll(&first.service, &task_queue, &b, 30).await;
        assert!(!got.execution_id.is_empty(), "nothing was handed out");
        handed.push(got);
    }
    let waited = killed.elapsed();
    eprintln!("both runs reached another worker {waited:?} after the first died");
    let bound = DISCONNECT_GRACE + REFRESH + Duration::from_secs(1);
    assert!(
        waited <= bound && waited < lapse(),
        "the runs reached the second worker {waited:?} after the first died; expected \
         within {bound:?}, well before the {:?} lapse",
        lapse()
    );
    let mut ids: Vec<&str> = handed.iter().map(|h| h.execution_id.as_str()).collect();
    ids.sort();
    let mut expected = vec![execution_id.as_str(), late_execution_id.as_str()];
    expected.sort();
    assert_eq!(ids, expected);

    for h in &handed {
        let run = if h.execution_id == execution_id {
            id
        } else {
            late
        };
        engine_finish(&first, &b, run, &h.execution_id, &h.stream_entry_id).await;
    }
    cleanup(&pool, &[id, late], &[&a, &b]).await;
}

/// A live worker whose connection breaks polls again over another one: it
/// keeps its activation.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_worker_that_reconnects_within_the_grace_keeps_its_activation() {
    let pool = pool().await;
    let engine = engine_with(&pool, None, None, false, Some(DISCONNECT_GRACE)).await;
    let task_queue = queue();
    let (id, execution_id) = workflow(&pool, Uuid::new_v4(), &task_queue, None).await;
    let mut a = process(None);
    a.connection = connection();

    let held = poll(&engine.service, &task_queue, &a, 5).await;
    assert_eq!(held.execution_id, execution_id);
    let pollers = keep_polling(engine.service.clone(), task_queue.clone(), a.clone());
    engine.warmed_up().await;
    let before = claim_of(&pool, id).await;

    // The connection breaks; the process polls again over a new one.
    pollers.abort();
    let _ = pollers.await;
    engine
        .service
        .worker_liveness()
        .connection_closed(a.connection.unwrap());
    let mut reconnected = a.clone();
    reconnected.connection = connection();
    let pollers = keep_polling(engine.service.clone(), task_queue.clone(), reconnected);

    tokio::time::sleep(DISCONNECT_GRACE * 2).await;
    // Still claimed for it, and not released and claimed again: the
    // activation it holds is the one it was handed.
    assert_eq!(
        claim_of(&pool, id).await,
        before,
        "a worker that reconnected lost its activation"
    );

    pollers.abort();
    cleanup(&pool, &[id], &[&a]).await;
}

/// The test database, and a second one beside it for shards routed away from
/// the first, created and migrated on first use.
async fn shard_database(pool: &PgPool) -> PgPool {
    use sqlx::postgres::PgConnectOptions;
    use std::str::FromStr;

    let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
        "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
    });
    let options = PgConnectOptions::from_str(&url).expect("TEST_DATABASE_URL");
    let name = format!(
        "{}_lapsed_shard",
        options.get_database().unwrap_or("orcher_test")
    );
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = $1)")
            .bind(&name)
            .fetch_one(pool)
            .await
            .expect("look for the shard database");
    if !exists {
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE \"{name}\"")))
            .execute(pool)
            .await
            .expect("create the shard database");
    }
    let shard = PgPool::connect_with(options.database(&name))
        .await
        .expect("connect to the shard database");
    orcher_storage::setup::run_migrations(&shard)
        .await
        .expect("migrate the shard database");
    shard
}

/// With shard databases, a dead worker's claims are released on whichever
/// database they live; when it was last seen is read from the first.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_dead_workers_claim_on_a_shard_database_is_released() {
    use orcher_cluster::{MultiPoolRouter, ShardRouter};

    let pool = pool().await;
    let shard_db = shard_database(&pool).await;
    let pools = vec![pool.clone(), shard_db.clone()];
    let engine = engine(&pool, Some(pools.clone())).await;
    let router = MultiPoolRouter::with_vshards(pools, 16);
    let on_shard = std::iter::repeat_with(Uuid::new_v4)
        .find(|id| {
            std::ptr::eq(
                ShardRouter::pool_for_workflow(&router, &id.to_string()),
                ShardRouter::all_pools(&router)[1],
            )
        })
        .unwrap();
    let task_queue = queue();
    let (id, execution_id) = workflow(&shard_db, on_shard, &task_queue, None).await;
    let a = process(None);
    assert_eq!(
        poll(&engine.service, &task_queue, &a, 5).await.execution_id,
        execution_id
    );
    assert_eq!(
        claim_of(&shard_db, id).await.1.as_deref(),
        Some(a.instance.as_str())
    );
    engine.warmed_up().await;

    assert!(
        released_within(&shard_db, id, lapse() + REFRESH * 3).await,
        "the dead worker's claim on the shard database was not released"
    );
    let b = process(None);
    assert_eq!(
        poll(&engine.service, &task_queue, &b, 5).await.execution_id,
        execution_id
    );

    cleanup(&shard_db, &[id], &[]).await;
    cleanup(&pool, &[], &[&a, &b]).await;
}

/// A task poll from `process`, as a worker that heartbeats every task on its
/// own.
async fn take_task(
    service: &ExecutionService,
    task_queue: &str,
    process: &Process,
) -> PollTaskExecutionResponse {
    let response = service
        .poll_task_execution(Request::new(PollTaskExecutionRequest {
            task_queue: task_queue.to_string(),
            namespace: NAMESPACE.to_string(),
            identity: format!("{}-task", process.poller),
            poll_timeout: Some(orcher_proto::prost_types::Duration {
                seconds: 5,
                nanos: 0,
            }),
            task_capabilities: Some(TaskCapabilities {
                auto_heartbeat: true,
            }),
            worker_instance_id: process.instance.clone(),
            ..Default::default()
        }))
        .await
        .expect("poll for a task")
        .into_inner();
    assert!(!response.task_id.is_empty(), "the poll was handed no task");
    response
}

/// A task of the workflow `id`, scheduled and offered to its queue's pollers.
async fn offered_task(
    pool: &PgPool,
    store: &PgMatchingStore,
    id: Uuid,
    execution_id: &str,
    task_queue: &str,
    task_id: &str,
) {
    let task = TaskExecutionRepository::new(pool.clone())
        .create_scheduled(
            task_id.to_string(),
            "Charge".to_string(),
            WorkflowId::from_uuid(id),
            ExecutionId::from_uuid(Uuid::parse_str(execution_id).unwrap()),
            task_queue.to_string(),
            NAMESPACE.to_string(),
            1,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("schedule the task");
    store
        .enqueue(&MatchTask {
            task_id: Uuid::new_v4(),
            namespace: NAMESPACE.to_string(),
            task_queue: task.task_queue.clone(),
            workflow_id: task.workflow_id.as_uuid(),
            payload: serde_json::json!({
                "workflow_id": id.to_string(),
                "execution_id": execution_id,
                "task_id": task.task_id,
                "task_type": task.task_type,
                "task_queue": task.task_queue,
                "namespace": NAMESPACE,
                "task_execution_id": task.id.to_string(),
            }),
            organization_id: None,
        })
        .await
        .expect("offer the task");
}

/// Each attempt of `task_id`, in order: `(attempt, status, error_type)`.
async fn attempts(pool: &PgPool, id: Uuid, task_id: &str) -> Vec<(i32, String, Option<String>)> {
    sqlx::query_as(
        "SELECT attempt_number, status, error_type FROM task_executions \
         WHERE workflow_id = $1 AND task_id = $2 ORDER BY attempt_number",
    )
    .bind(id)
    .bind(task_id)
    .fetch_all(pool)
    .await
    .expect("read the attempts")
}

/// A task attempt the dead worker was running is timed out and retried once
/// its heartbeats stop too, well before its heartbeat timeout would have done
/// it. One whose worker stopped polling only because it is busy, and which it
/// keeps heartbeating, is left running: a second copy of a task is not
/// harmless the way a second activation is.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_dead_workers_task_is_retried_and_a_busy_ones_is_not() {
    let pool = pool().await;
    let store = Arc::new(PgMatchingStore::new(pool.clone()));
    let engine = engine_with(&pool, None, Some(store.clone()), false, None).await;
    let task_queue = queue();
    let (id, execution_id) = workflow(&pool, Uuid::new_v4(), &task_queue, None).await;
    let (dead, busy) = (process(None), process(None));

    offered_task(&pool, &store, id, &execution_id, &task_queue, "charge_0").await;
    let taken = take_task(&engine.service, &task_queue, &dead).await;
    assert_eq!(taken.task_id, "charge_0");
    offered_task(&pool, &store, id, &execution_id, &task_queue, "charge_1").await;
    let running = take_task(&engine.service, &task_queue, &busy).await;
    assert_eq!(running.task_id, "charge_1");

    // Neither polls again. The busy one heartbeats its task.
    let heartbeats = {
        let service = engine.service.clone();
        let token = running.task_token.clone();
        tokio::spawn(async move {
            loop {
                service
                    .record_task_heartbeat(Request::new(RecordTaskHeartbeatRequest {
                        task_token: token.clone(),
                        namespace: NAMESPACE.to_string(),
                        ..Default::default()
                    }))
                    .await
                    .expect("heartbeat");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        })
    };
    let started = Instant::now();
    engine.warmed_up().await;

    let deadline = started + Duration::from_secs(DEFAULT_HEARTBEAT_SECS) - REFRESH;
    loop {
        let charged = attempts(&pool, id, "charge_0").await;
        if charged.len() == 2 {
            assert_eq!(charged[0].1, "timed_out");
            assert_eq!(charged[1].0, 2, "the timed-out attempt was not retried");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the dead worker's task was not timed out before its heartbeat timeout: {charged:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Long enough after for the busy one to have been timed out too, were
    // its heartbeats not evidence of its own.
    tokio::time::sleep(REFRESH * 2).await;
    heartbeats.abort();
    let busy_attempts = attempts(&pool, id, "charge_1").await;
    assert_eq!(busy_attempts.len(), 1);
    assert_eq!(busy_attempts[0].1, "started");

    cleanup(&pool, &[id], &[&dead, &busy]).await;
}

/// A worker killed while its task poll was being answered — after the poll
/// claimed the task, before it marked it started — left the task claimed by
/// nobody alive for the five-minute lease. The engine sees its connection
/// close, returns the claim within the grace and a moment, and the task goes
/// to another worker, once.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_task_claimed_by_a_worker_that_died_before_starting_it_goes_to_another_worker() {
    let pool = pool().await;
    let store = Arc::new(PgMatchingStore::new(pool.clone()));
    let engine = engine_with(
        &pool,
        None,
        Some(store.clone()),
        false,
        Some(DISCONNECT_GRACE),
    )
    .await;
    let task_queue = queue();
    let (id, execution_id) = workflow(&pool, Uuid::new_v4(), &task_queue, None).await;
    let mut dead = process(None);
    dead.connection = connection();
    let pollers = keep_polling(engine.service.clone(), queue(), dead.clone());
    engine.warmed_up().await;

    // Its poll claimed the task in its name and got no further.
    offered_task(&pool, &store, id, &execution_id, &task_queue, "charge_0").await;
    store
        .claim(
            NAMESPACE,
            &task_queue,
            &dead.instance,
            Duration::from_secs(CLAIM_TIMEOUT_SECS as u64),
            None,
        )
        .await
        .expect("claim")
        .expect("the offered task is claimed");

    // Killed: its polls end and its connection closes.
    pollers.abort();
    let _ = pollers.await;
    engine
        .service
        .worker_liveness()
        .connection_closed(dead.connection.unwrap());
    let killed = Instant::now();

    let other = process(None);
    let taken = take_task(&engine.service, &task_queue, &other).await;
    let waited = killed.elapsed();
    eprintln!("the dead worker's unstarted task reached another worker {waited:?} after it died");
    assert_eq!(taken.task_id, "charge_0");
    let bound = DISCONNECT_GRACE + Duration::from_secs(1);
    assert!(
        waited <= bound,
        "the task reached the second worker {waited:?} after the first dropped its \
         connection; expected within {bound:?}"
    );
    assert_eq!(
        attempts(&pool, id, "charge_0").await,
        vec![(1, "started".to_string(), None)],
        "the task was handed out more than once"
    );
    cleanup(&pool, &[id], &[&dead, &other]).await;
}

/// A worker killed just after its task poll marked the task started, before
/// the poll removed the task's matching row. The engine sees its connection
/// close and times the attempt out, to be retried under a row of its own; the
/// old row is removed with it. Left, it stayed claimed for its five-minute
/// lease, then went back to `ready` for a poll that could only refuse it.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn the_matching_row_of_a_task_a_dead_worker_started_is_removed() {
    let pool = pool().await;
    let store = Arc::new(PgMatchingStore::new(pool.clone()));
    let engine = engine_with(
        &pool,
        None,
        Some(store.clone()),
        false,
        Some(DISCONNECT_GRACE),
    )
    .await;
    let task_queue = queue();
    let (id, execution_id) = workflow(&pool, Uuid::new_v4(), &task_queue, None).await;
    let mut dead = process(None);
    dead.connection = connection();
    let pollers = keep_polling(engine.service.clone(), queue(), dead.clone());
    engine.warmed_up().await;

    // Its poll claimed the task in its name and marked it started, and got
    // no further.
    offered_task(&pool, &store, id, &execution_id, &task_queue, "charge_0").await;
    let row = store
        .claim(
            NAMESPACE,
            &task_queue,
            &dead.instance,
            Duration::from_secs(CLAIM_TIMEOUT_SECS as u64),
            None,
        )
        .await
        .expect("claim")
        .expect("the offered task is claimed");
    sqlx::query(
        "UPDATE task_executions SET status = 'started', worker_instance_id = $2, \
         auto_heartbeat_timeout_secs = 30, started_at = NOW() - INTERVAL '10 seconds' \
         WHERE workflow_id = $1",
    )
    .bind(id)
    .bind(&dead.instance)
    .execute(&pool)
    .await
    .expect("start the task");

    // Killed: its polls end and its connection closes.
    pollers.abort();
    let _ = pollers.await;
    engine
        .service
        .worker_liveness()
        .connection_closed(dead.connection.unwrap());

    let deadline = Instant::now() + DISCONNECT_GRACE + Duration::from_secs(2);
    loop {
        let left: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM matching_partitions WHERE task_id = $1")
                .bind(row.task_id)
                .fetch_one(&pool)
                .await
                .expect("read the matching row");
        if left == 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the matching row of the dead worker's started task was not removed"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        attempts(&pool, id, "charge_0").await[0].1,
        "timed_out",
        "the started attempt was not timed out"
    );

    cleanup(&pool, &[id], &[&dead]).await;
}

/// `count` tasks of the workflow `id`, each started by `process` `started_secs_ago`,
/// under the default heartbeat timeout of a worker that heartbeats on its own,
/// and not heartbeated since.
async fn running_tasks(
    pool: &PgPool,
    id: Uuid,
    execution_id: &str,
    task_queue: &str,
    process: &Process,
    count: usize,
    started_secs_ago: f64,
) {
    let repo = TaskExecutionRepository::new(pool.clone());
    for i in 0..count {
        let task = repo
            .create_scheduled(
                format!("step_{i}"),
                "Step".to_string(),
                WorkflowId::from_uuid(id),
                ExecutionId::from_uuid(Uuid::parse_str(execution_id).unwrap()),
                task_queue.to_string(),
                NAMESPACE.to_string(),
                1,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .expect("schedule the task");
        sqlx::query(
            "UPDATE task_executions SET status = 'started', worker_instance_id = $2, \
             auto_heartbeat_timeout_secs = 30, \
             started_at = NOW() - make_interval(secs => $3) WHERE id = $1",
        )
        .bind(task.id.as_uuid())
        .bind(&process.instance)
        .bind(started_secs_ago)
        .execute(pool)
        .await
        .expect("start the task");
    }
}

async fn still_running(pool: &PgPool, id: Uuid) -> i64 {
    sqlx::query_scalar(
        "SELECT COUNT(*) FROM task_executions WHERE workflow_id = $1 AND status = 'started'",
    )
    .bind(id)
    .fetch_one(pool)
    .await
    .expect("count running attempts")
}

/// A dead worker that was running more task attempts than one sweep's batch
/// holds has every one of them timed out at once, whether it was found by its
/// dropped connection or by its lapse. The sweep that finds a process gone
/// does not look at it again, so an attempt left over waited out its own
/// heartbeat or start-to-close timeout: under a burst, a killed worker's
/// 101st running step resumed some 18 seconds later instead of 5.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn every_task_a_dead_worker_was_running_is_timed_out_not_just_one_batch() {
    use orcher_common::types::time::Timestamptz;
    use orcher_storage::repositories::domains::worker::LapsedInstance;

    let pool = pool().await;
    let watcher = TimeoutWatcher::new(
        pool.clone(),
        TimeoutWatcherConfig {
            grace_period_secs: 0,
            batch_size: 2,
            ..TimeoutWatcherConfig::default()
        },
    );
    let gone = |p: &Process| LapsedInstance {
        organization_id: Uuid::nil(),
        namespace: NAMESPACE.to_string(),
        worker_instance_id: p.instance.clone(),
        last_seen: Timestamptz::now(),
    };

    // Found by its dropped connection, two seconds ago.
    let task_queue = queue();
    let (id, execution_id) = workflow(&pool, Uuid::new_v4(), &task_queue, None).await;
    let disconnected = process(None);
    running_tasks(&pool, id, &execution_id, &task_queue, &disconnected, 5, 5.0).await;
    let timed_out = watcher
        .time_out_tasks_of_disconnected_workers(&[(gone(&disconnected), 2.0)])
        .await
        .expect("time out the disconnected worker's tasks");
    assert_eq!(timed_out, 5);
    assert_eq!(still_running(&pool, id).await, 0);

    // Found by its lapse: past the lapse and half the heartbeat timeout.
    let task_queue = queue();
    let (lapsed_id, execution_id) = workflow(&pool, Uuid::new_v4(), &task_queue, None).await;
    let lapsed = process(None);
    running_tasks(
        &pool,
        lapsed_id,
        &execution_id,
        &task_queue,
        &lapsed,
        5,
        20.0,
    )
    .await;
    let timed_out = watcher
        .time_out_tasks_of_lapsed_workers(&[gone(&lapsed)], 3)
        .await
        .expect("time out the lapsed worker's tasks");
    assert_eq!(timed_out, 5);
    assert_eq!(still_running(&pool, lapsed_id).await, 0);

    cleanup(&pool, &[id, lapsed_id], &[&disconnected, &lapsed]).await;
}

/// A task attempt started here is timed out when its start-to-close deadline
/// passes, not at the timeout watcher's next sweep and grace: with a sweep an
/// hour off, a one-second timeout still ends the attempt, and it is retried,
/// within moments of the second.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_task_started_here_is_timed_out_at_its_deadline_not_at_the_next_sweep() {
    let pool = pool().await;
    let store = Arc::new(PgMatchingStore::new(pool.clone()));
    let engine = engine_with(&pool, None, Some(store.clone()), false, None).await;
    let watcher = TimeoutWatcher::new(
        pool.clone(),
        TimeoutWatcherConfig {
            poll_interval_secs: 3600,
            ..TimeoutWatcherConfig::default()
        },
    );
    let watching = watcher.start();
    // The first sweep runs at once; the next is an hour off.
    tokio::time::sleep(Duration::from_millis(500)).await;

    let task_queue = queue();
    let (id, execution_id) = workflow(&pool, Uuid::new_v4(), &task_queue, None).await;
    let worker = process(None);
    offered_task(&pool, &store, id, &execution_id, &task_queue, "charge").await;
    sqlx::query(
        "UPDATE task_executions SET start_to_close_timeout_secs = 1 \
         WHERE workflow_id = $1 AND task_id = 'charge'",
    )
    .bind(id)
    .execute(&pool)
    .await
    .expect("give the task a one-second timeout");
    let taken = take_task(&engine.service, &task_queue, &worker).await;
    assert_eq!(taken.task_id, "charge");
    let started = Instant::now();

    loop {
        let charged = attempts(&pool, id, "charge").await;
        if charged.len() == 2 {
            assert_eq!(charged[0].1, "timed_out");
            assert_eq!(charged[0].2.as_deref(), Some("TimeoutError"));
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "the task was not timed out within moments of its deadline: {charged:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let waited = started.elapsed();
    eprintln!("timed out {waited:?} after it started, under a one-second timeout");
    assert!(
        waited >= Duration::from_secs(1),
        "timed out before its deadline"
    );

    watcher.stop().await;
    let _ = watching.await;
    cleanup(&pool, &[id], &[&worker]).await;
}

/// A task attempt handed back and started again keeps its row, and may be
/// started the second time under another engine's clock, a little behind
/// this one's. The start-to-close deadline kept from the first start does
/// not time out the second: that start is left to the sweep, with its grace.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_deadline_kept_for_one_start_does_not_time_out_a_later_start() {
    let pool = pool().await;
    let store = Arc::new(PgMatchingStore::new(pool.clone()));
    let engine = engine_with(&pool, None, Some(store.clone()), false, None).await;
    let watcher = TimeoutWatcher::new(
        pool.clone(),
        TimeoutWatcherConfig {
            poll_interval_secs: 3600,
            ..TimeoutWatcherConfig::default()
        },
    );
    let watching = watcher.start();
    tokio::time::sleep(Duration::from_millis(500)).await;

    let task_queue = queue();
    let (id, execution_id) = workflow(&pool, Uuid::new_v4(), &task_queue, None).await;
    let worker = process(None);
    offered_task(&pool, &store, id, &execution_id, &task_queue, "charge").await;
    sqlx::query(
        "UPDATE task_executions SET start_to_close_timeout_secs = 2 \
         WHERE workflow_id = $1 AND task_id = 'charge'",
    )
    .bind(id)
    .execute(&pool)
    .await
    .expect("give the task a two-second timeout");
    let taken = take_task(&engine.service, &task_queue, &worker).await;
    assert_eq!(taken.task_id, "charge");

    // Handed back and started again at once elsewhere, by a clock running
    // a second behind: its start reads a second before the first one's.
    sqlx::query(
        "UPDATE task_executions SET started_at = started_at - INTERVAL '1 second' \
         WHERE workflow_id = $1 AND task_id = 'charge'",
    )
    .bind(id)
    .execute(&pool)
    .await
    .expect("start the attempt again");

    // Past the first start's deadline, by more than the second's lead.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let charged = attempts(&pool, id, "charge").await;
    assert_eq!(
        charged,
        vec![(1, "started".to_string(), None)],
        "the later start was timed out by the deadline of the first"
    );

    watcher.stop().await;
    let _ = watching.await;
    cleanup(&pool, &[id], &[&worker]).await;
}

/// A worker on an SDK before sdk-core 0.29 names its process on its polls but
/// not on its completions. The task handed back with such a completion is
/// still recorded against the process holding the run's claim, so it is timed
/// out as soon as that process drops its connection, not at its own timeout.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_task_handed_back_to_a_worker_naming_no_process_goes_to_the_claims_process() {
    use orcher_common::types::time::Timestamptz;
    use orcher_storage::repositories::domains::worker::LapsedInstance;

    let pool = pool().await;
    let engine = engine(&pool, None).await;
    let task_queue = queue();
    let (id, execution_id) = workflow(&pool, Uuid::new_v4(), &task_queue, None).await;
    let a = process(None);

    let activation = poll(&engine.service, &task_queue, &a, 5).await;
    assert_eq!(activation.execution_id, execution_id);
    // The SDK completes under its worker identity, without the poller's
    // suffix, and names no process.
    let identity = a
        .poller
        .strip_suffix("-wf-driver-poller-0")
        .expect("a poller identity")
        .to_string();
    let handed = engine
        .service
        .complete_workflow_execution(Request::new(CompleteWorkflowExecutionRequest {
            workflow_id: id.to_string(),
            execution_id: execution_id.clone(),
            namespace: NAMESPACE.to_string(),
            identity,
            stream_entry_id: activation.stream_entry_id.clone(),
            commands: vec![Command {
                command_type: CommandType::ScheduleTask as i32,
                attributes: Some(command::Attributes::ScheduleTask(
                    ScheduleTaskCommandAttributes {
                        task_id: "charge".to_string(),
                        task_type: "Charge".to_string(),
                        task_queue: task_queue.clone(),
                        input: b"null".to_vec(),
                        ..Default::default()
                    },
                )),
            }],
            eager_task_slots: 1,
            ..Default::default()
        }))
        .await
        .expect("answer the activation")
        .into_inner()
        .eager_tasks;
    assert_eq!(handed.len(), 1, "the task did not go back with the answer");

    let recorded: Option<String> =
        sqlx::query_scalar("SELECT worker_instance_id FROM task_executions WHERE workflow_id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .expect("read the task's process");
    assert_eq!(recorded.as_deref(), Some(a.instance.as_str()));

    let watcher = TimeoutWatcher::new(
        pool.clone(),
        TimeoutWatcherConfig {
            grace_period_secs: 0,
            ..TimeoutWatcherConfig::default()
        },
    );
    let gone = LapsedInstance {
        organization_id: Uuid::nil(),
        namespace: NAMESPACE.to_string(),
        worker_instance_id: a.instance.clone(),
        last_seen: Timestamptz::now(),
    };
    let timed_out = watcher
        .time_out_tasks_of_disconnected_workers(&[(gone, 0.0)])
        .await
        .expect("time out the disconnected worker's tasks");
    assert_eq!(timed_out, 1, "the task was not timed out with its process");

    cleanup(&pool, &[id], &[&a]).await;
}
