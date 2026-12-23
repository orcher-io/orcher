//! A workflow poll waiting on an engine that cannot claim a ready run is
//! relayed to the engine that can (orcher-io/orcher#283).
//!
//! An engine claims only the runs on the shards it owns, and a worker's poll
//! reaches whichever engine its balancer picked. A run made ready on another
//! engine's shards waited until a poll happened to land on that engine, while
//! polls elsewhere sat until they timed out. Now the engine that makes a run
//! ready announces it with its shard. An engine with a poll waiting that does
//! not own the shard relays that poll to the owner, with the worker's own
//! credentials, and the owner hands out the run.
//!
//! Two engines share one database here, as two pods do. Each claims only its
//! own shards and hears the other through the database's notifications. The
//! owner is a real gRPC server on a local port.
//!
//! Requires PostgreSQL. The schema is created by the engine's own migration
//! runner. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test polls_relayed_to_run_owner -- --ignored --test-threads=1
//! ```

// Helpers return `tonic::Status`, the error the engine's gRPC services answer with.
#![allow(clippy::result_large_err)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use orcher_cluster::{
    Membership, NodeId, PeerDirectory, ShardId, ShardMap, SinglePoolRouter, StaticCluster,
};
use orcher_core::engine::dispatch::PollingManager;
use orcher_core::engine::queues::outbox::OutboxQueue;
use orcher_core::events::EventBus;
use orcher_core::grpc::forward::{ForwardConfig, OwnerForwarder};
use orcher_core::grpc::services::ExecutionService;
use orcher_core::workflows::{
    ChildWorkflowManager, CommandProcessor, JournalService, WorkflowExecutionService,
};
use orcher_events::bus::EventBusConfig;
use orcher_proto::orcher::v1::execution_service_server::{
    ExecutionService as ExecutionServiceTrait, ExecutionServiceServer,
};
use orcher_proto::orcher::v1::PollWorkflowExecutionRequest;
use orcher_proto::prost_types;
use orcher_storage::repositories::domains::{
    child_workflow::ChildWorkflowRepository, coordination::OutboxRepository,
    journal::JournalRepository, task_execution::TaskExecutionRepository,
    workflow_execution::WorkflowExecutionRepository,
};
use orcher_storage::repositories::{ExecutionLogRepository, PostgresExecutionLogRepository};
use orcher_storage::sharding::work_signals::WorkSignals;
use orcher_storage::sharding::ClaimScope;
use sqlx::PgPool;
use tonic::Request;
use uuid::Uuid;

const NAMESPACE: &str = "default";
const WORKER: &str = "relayed-poll-worker";
/// A poll that is not relayed finds nothing in this long: the run is on
/// shards its engine may not claim.
const POLL_WAIT: Duration = Duration::from_secs(10);
/// Well inside the poll's wait, and far beyond a relay.
const HANDED_OUT_WITHIN: Duration = Duration::from_secs(3);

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

/// Two engines, `a` and `b`, splitting the shards by range, as `this` sees
/// them, with `b` reachable at whatever address its test server bound.
struct TwoEngines {
    view: StaticCluster,
    b_address: Option<String>,
}

impl Membership for TwoEngines {
    fn this_node(&self) -> &NodeId {
        self.view.this_node()
    }
    fn live_nodes(&self) -> Vec<NodeId> {
        self.view.live_nodes()
    }
}
impl ShardMap for TwoEngines {
    fn shard_of(&self, workflow_id: &str) -> ShardId {
        self.view.shard_of(workflow_id)
    }
    fn owner_of(&self, shard: ShardId) -> Option<NodeId> {
        self.view.owner_of(shard)
    }
    fn owns(&self, shard: ShardId) -> bool {
        self.view.owns(shard)
    }
}
impl PeerDirectory for TwoEngines {
    fn address_of(&self, node: &NodeId) -> Option<String> {
        if node.as_str().ends_with("-b") {
            self.b_address.clone()
        } else {
            None
        }
    }
}

/// The shards an engine claims: its range of the two.
#[derive(Debug)]
struct Owns(Vec<(i32, i32)>);

impl ClaimScope for Owns {
    fn owned_ranges(&self) -> Vec<(i32, i32)> {
        self.0.clone()
    }
}

/// Node names unique to one test.
struct Names {
    a: NodeId,
    b: NodeId,
}

impl Names {
    fn new() -> Self {
        let run = Uuid::new_v4().simple().to_string();
        Names {
            a: NodeId::new(format!("relay-{run}-a")),
            b: NodeId::new(format!("relay-{run}-b")),
        }
    }

    fn view(&self, this: &NodeId, b_address: Option<String>) -> Arc<TwoEngines> {
        Arc::new(TwoEngines {
            view: StaticCluster::new(
                this.clone(),
                vec![self.a.clone(), self.b.clone()],
                orcher_cluster::DEFAULT_VSHARDS,
            ),
            b_address,
        })
    }
}

/// One engine: its workflow polls, claiming only `this`'s shards, and its
/// work signals, wired as the orchestrator wires them.
struct Engine {
    polling: Arc<PollingManager>,
    service: ExecutionService,
}

fn engine(pool: &PgPool, names: &Names, view: Arc<TwoEngines>) -> Engine {
    let this = Membership::this_node(view.as_ref()).clone();
    let ranges = orcher_cluster::owned_ranges(
        &this,
        &[names.a.clone(), names.b.clone()],
        orcher_cluster::DEFAULT_VSHARDS,
        1,
    )
    .into_iter()
    .map(|r| (r.lo as i32, r.hi as i32))
    .collect();
    let scope: Arc<dyn ClaimScope> = Arc::new(Owns(ranges));

    let journal_repo = Arc::new(JournalRepository::new(pool.clone()));
    let journal_service = Arc::new(JournalService::new(journal_repo.clone()));
    let exec_repo = Arc::new(WorkflowExecutionRepository::new(pool.clone()));
    let resolver = Arc::new(SinglePoolRouter::new(pool.clone()));
    exec_repo.set_shard_resolver(resolver.clone());
    exec_repo.set_claim_scope(scope.clone());
    let signals = Arc::new(WorkSignals::new(resolver, Duration::from_secs(60)));
    signals.set_claim_scope(scope);
    exec_repo.set_work_signals(signals.clone());

    let outbox_queue = Arc::new(OutboxQueue::new(Arc::new(OutboxRepository::new(Arc::new(
        pool.clone(),
    )))));
    let event_bus = EventBus::new(EventBusConfig::default());
    let execution_log_repo = Arc::new(PostgresExecutionLogRepository::new(pool.clone()));
    let task_execution_repo = Arc::new(TaskExecutionRepository::new(pool.clone()));
    let polling = Arc::new(PollingManager::new(
        exec_repo.clone(),
        journal_repo.clone(),
        300,
    ));
    let workflow_execution_service = Arc::new(WorkflowExecutionService::new(
        exec_repo.clone(),
        journal_service.clone(),
        outbox_queue,
        event_bus.clone(),
        pool.clone(),
    ));
    let command_processor = CommandProcessor::new(
        journal_service.clone(),
        Arc::new(ChildWorkflowManager::new(
            Arc::new(ChildWorkflowRepository::new(pool.clone())),
            journal_service,
            workflow_execution_service,
        )),
        event_bus,
        execution_log_repo.clone(),
        task_execution_repo.clone(),
        exec_repo.clone(),
        Arc::new(pool.clone()),
    )
    .with_polling_manager(polling.clone());
    let service = ExecutionService::new(
        Arc::new(command_processor),
        polling.clone(),
        execution_log_repo as Arc<dyn ExecutionLogRepository>,
        journal_repo,
        exec_repo,
        task_execution_repo,
        pool.clone(),
    )
    .with_owner_forwarder(Arc::new(OwnerForwarder::new(
        view.clone(),
        ForwardConfig::default(),
    )));

    // As the orchestrator does: a run ready on a shard another engine owns
    // sends one poll waiting here to that engine.
    {
        let polling = polling.clone();
        signals.on_runs_elsewhere(Arc::new(
            move |namespace, task_queue, shard, organization| {
                let shard = ShardId(shard as u32);
                if let (Some(owner), false) = (view.owner_of(shard), view.owns(shard)) {
                    polling.relay_a_waiting_poll(
                        organization,
                        task_queue,
                        namespace,
                        owner.as_str(),
                    );
                }
            },
        ));
    }
    signals.start();
    Engine { polling, service }
}

/// Serve `service` on a local port. Returns the address it listens on.
async fn serve(service: ExecutionService) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a local port");
    let address = listener.local_addr().unwrap().to_string();
    let incoming = tonic::transport::server::TcpIncoming::from_listener(listener, true, None)
        .expect("incoming");
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(ExecutionServiceServer::new(service))
            .serve_with_incoming(incoming)
            .await
            .expect("engine server");
    });
    address
}

/// A run ready to be claimed on `task_queue`, on a shard `owner` owns.
async fn ready_run_owned_by(
    pool: &PgPool,
    view: &TwoEngines,
    owner: &NodeId,
    task_queue: &str,
) -> String {
    let id = loop {
        let id = Uuid::new_v4();
        if view.owner_of(view.shard_of(&id.to_string())).as_ref() == Some(owner) {
            break id;
        }
    };
    let shard = view.shard_of(&id.to_string()).0 as i32;
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_version, namespace,
            task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps, priority,
            submitted_at, shard_id
        )
        VALUES ($1, $2, $1, 'relayed-poll', '1.0.0', $3, $4, 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0, 0, NOW(), $5)
        "#,
    )
    .bind(id)
    .bind(id.to_string())
    .bind(NAMESPACE)
    .bind(task_queue)
    .bind(shard)
    .execute(pool)
    .await
    .expect("insert a ready run");
    id.to_string()
}

async fn cleanup(pool: &PgPool, task_queue: &str) {
    for q in [
        "DELETE FROM workflow_execution_journal WHERE execution_id IN \
         (SELECT execution_id FROM workflow_executions WHERE task_queue = $1)",
        "DELETE FROM workflow_executions WHERE task_queue = $1",
    ] {
        let _ = sqlx::query(q).bind(task_queue).execute(pool).await;
    }
}

fn poll_request(task_queue: &str) -> PollWorkflowExecutionRequest {
    PollWorkflowExecutionRequest {
        task_queue: task_queue.to_string(),
        namespace: NAMESPACE.to_string(),
        identity: WORKER.to_string(),
        poll_timeout: Some(prost_types::Duration {
            seconds: POLL_WAIT.as_secs() as i64,
            nanos: 0,
        }),
        ..Default::default()
    }
}

/// Until a poll of `task_queue` waits on `polling`'s engine.
async fn until_waiting(polling: &PollingManager, task_queue: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !polling.poll_waits_for_a_run(None, task_queue, NAMESPACE) {
        assert!(Instant::now() < deadline, "the poll never came to wait");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The run is on b's shards and made ready on b, which has no poll waiting.
/// The worker's poll waits on a: a hears of the run and relays the poll to
/// b, which hands the run out through it.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_poll_waiting_on_an_engine_that_cannot_claim_the_run_is_relayed_to_its_owner() {
    let pool = pool().await;
    let names = Names::new();
    let task_queue = format!("relayed-{}", Uuid::new_v4().simple());

    let b = engine(&pool, &names, names.view(&names.b, None));
    let b_polling = b.polling.clone();
    let b_address = serve(b.service).await;
    let a_view = names.view(&names.a, Some(b_address));
    let a = engine(&pool, &names, a_view.clone());
    // Both engines listening before anything is announced.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let execution_id = ready_run_owned_by(&pool, &a_view, &names.b, &task_queue).await;
    let poll = {
        let service = a.service;
        let request = poll_request(&task_queue);
        tokio::spawn(async move {
            service
                .poll_workflow_execution(Request::new(request))
                .await
                .map(|r| r.into_inner())
        })
    };
    until_waiting(&a.polling, &task_queue).await;

    let ready = Instant::now();
    b_polling
        .notify_run_ready(None, &task_queue, NAMESPACE, &execution_id)
        .await;
    let activation = tokio::time::timeout(POLL_WAIT, poll)
        .await
        .expect("the poll never answered")
        .expect("the poll task")
        .expect("the poll");
    let took = ready.elapsed();
    cleanup(&pool, &task_queue).await;

    assert_eq!(
        activation.execution_id, execution_id,
        "the poll on the engine that cannot claim the run was not handed it"
    );
    assert!(
        took < HANDED_OUT_WITHIN,
        "the run was handed out {took:?} after it was made ready"
    );
}

/// Without the announcement's shard there is nowhere to relay to: a poll on
/// an engine that cannot claim the run finds nothing, so the test above is
/// the relay at work and not the claim.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_poll_on_an_engine_that_cannot_claim_the_run_is_not_handed_it_by_itself() {
    let pool = pool().await;
    let names = Names::new();
    let task_queue = format!("relayed-{}", Uuid::new_v4().simple());
    let a_view = names.view(&names.a, None);
    let a = engine(&pool, &names, a_view.clone());
    tokio::time::sleep(Duration::from_millis(300)).await;

    let execution_id = ready_run_owned_by(&pool, &a_view, &names.b, &task_queue).await;
    a.polling
        .notify_run_ready(None, &task_queue, NAMESPACE, &execution_id)
        .await;
    let mut request = poll_request(&task_queue);
    request.poll_timeout = Some(prost_types::Duration {
        seconds: 1,
        nanos: 0,
    });
    let activation = a
        .service
        .poll_workflow_execution(Request::new(request))
        .await
        .expect("the poll")
        .into_inner();
    cleanup(&pool, &task_queue).await;
    assert!(
        activation.execution_id.is_empty(),
        "an engine claimed a run on another engine's shard"
    );
}
