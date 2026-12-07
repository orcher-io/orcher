//! An actor operation invoked on one engine of a cluster is run by a worker
//! polling any engine, and its result reaches the invoker.
//!
//! The engine an invoke reaches admits the operation and waits for its
//! result. Admitted operations waited in that engine's memory, so a worker
//! polling another engine behind the same balancer was never handed them, and
//! a completion reaching another engine was answered "not found"
//! (orcher-io/orcher#51). Here two engines share one database, each serving
//! its actor service over gRPC on a local port, as two pods do.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test actor_operations_across_engines -- --ignored --test-threads=1
//! ```

use std::sync::Arc;
use std::time::Duration;

use orcher_cluster::{Membership, NodeId, PeerDirectory, ShardId, ShardMap, StaticCluster};
use orcher_core::actor::{
    ActorRouter, ActorStateStorage, DbHandlerDirectory, DbReadyOperations, ReadyOperations,
};
use orcher_core::grpc::forward::{ForwardConfig, OwnerForwarder};
use orcher_core::grpc::services::ActorServiceImpl;
use orcher_proto::orcher::v1::actor_service_server::ActorService;
use orcher_proto::orcher::v1::{
    ActorHandler, ActorOperation, CompleteActorOperationRequest, CompleteActorOperationResponse,
    ExecutionStatus, InvokeOperationRequest, InvokeOperationResponse, OperationMode,
    PollActorOperationRequest, RegisterHandlersRequest,
};
use orcher_storage::repositories::domains::actor::{
    ActorReadyOperationRepository, ReadyOperationRow,
};
use sqlx::PgPool;
use tonic::Request;
use uuid::Uuid;

const OPERATION: &str = "post";
const COMPLETION_TIMEOUT: Duration = Duration::from_secs(10);

async fn pool() -> PgPool {
    let database_url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
        "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
    });
    let pool = PgPool::connect(&database_url)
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

/// Two live nodes, each reachable at the address its test server bound.
struct View {
    cluster: StaticCluster,
    addresses: Vec<(NodeId, String)>,
}

impl Membership for View {
    fn this_node(&self) -> &NodeId {
        self.cluster.this_node()
    }
    fn live_nodes(&self) -> Vec<NodeId> {
        self.cluster.live_nodes()
    }
}
impl ShardMap for View {
    fn shard_of(&self, key: &str) -> ShardId {
        self.cluster.shard_of(key)
    }
    fn owner_of(&self, shard: ShardId) -> Option<NodeId> {
        self.cluster.owner_of(shard)
    }
    fn owns(&self, shard: ShardId) -> bool {
        self.cluster.owns(shard)
    }
}
impl PeerDirectory for View {
    fn address_of(&self, node: &NodeId) -> Option<String> {
        self.addresses
            .iter()
            .find(|(n, _)| n == node)
            .map(|(_, address)| address.clone())
    }
}

/// One engine of the pair.
struct Engine {
    node: NodeId,
    service: ActorServiceImpl,
    ready: Arc<DbReadyOperations>,
}

/// Two engines sharing the database, and the rows of one test's
/// organization and actor, removed when it ends.
struct Pair {
    pool: PgPool,
    a: Engine,
    b: Engine,
    organization: Uuid,
    actor: String,
}

impl Pair {
    async fn new() -> Self {
        Self::with_completion_timeout(COMPLETION_TIMEOUT).await
    }

    async fn with_completion_timeout(completion_timeout: Duration) -> Self {
        let pool = pool().await;
        let run = Uuid::new_v4().simple().to_string();
        let names = [
            NodeId::new(format!("actors-{run}-a")),
            NodeId::new(format!("actors-{run}-b")),
        ];
        let mut listeners = Vec::new();
        let mut addresses = Vec::new();
        for name in &names {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind a local port");
            addresses.push((name.clone(), listener.local_addr().unwrap().to_string()));
            listeners.push(listener);
        }
        let mut engines = Vec::new();
        for (name, listener) in names.iter().zip(listeners) {
            let view = Arc::new(View {
                cluster: StaticCluster::new(
                    name.clone(),
                    names.to_vec(),
                    orcher_cluster::DEFAULT_VSHARDS,
                ),
                addresses: addresses.clone(),
            });
            let ready = DbReadyOperations::start(pool.clone(), view.clone())
                .await
                .expect("start the shared queue");
            let service = ActorServiceImpl::new(
                Arc::new(
                    ActorRouter::new()
                        .with_completion_timeout(completion_timeout)
                        .with_ready_operations(ready.clone()),
                ),
                Arc::new(ActorStateStorage::new(pool.clone())),
                Arc::new(DbHandlerDirectory::new(pool.clone())),
            )
            .with_owner_forwarder(Arc::new(OwnerForwarder::new(
                view,
                ForwardConfig::default(),
            )));
            let incoming =
                tonic::transport::server::TcpIncoming::from_listener(listener, true, None)
                    .expect("incoming");
            let server = service.clone().into_server();
            tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .add_service(server)
                    .serve_with_incoming(incoming)
                    .await
                    .expect("serve");
            });
            engines.push(Engine {
                node: name.clone(),
                service,
                ready,
            });
        }
        let b = engines.pop().unwrap();
        let a = engines.pop().unwrap();
        Pair {
            pool,
            a,
            b,
            organization: Uuid::new_v4(),
            actor: format!("Ledger{run}"),
        }
    }

    fn request<T>(&self, message: T) -> Request<T> {
        self.request_as(self.organization, message)
    }

    fn request_as<T>(&self, organization: Uuid, message: T) -> Request<T> {
        let mut request = Request::new(message);
        orcher_core::grpc::tenant::set_organization(&mut request, &organization);
        request
    }

    async fn register(&self, engine: &Engine, service_id: &str) {
        self.register_as(self.organization, engine, service_id)
            .await;
    }

    async fn register_as(&self, organization: Uuid, engine: &Engine, service_id: &str) {
        let registered = engine
            .service
            .register_handlers(self.request_as(
                organization,
                RegisterHandlersRequest {
                    service_id: service_id.to_string(),
                    handlers: vec![ActorHandler {
                        actor_name: self.actor.clone(),
                        operation: OPERATION.to_string(),
                        mode: OperationMode::Exclusive as i32,
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            ))
            .await
            .expect("register handlers")
            .into_inner();
        assert!(registered.success, "{}", registered.error_message);
    }

    /// Invoke the operation on `engine` in the background.
    fn invoke(
        &self,
        engine: &Engine,
        key: &str,
    ) -> tokio::task::JoinHandle<InvokeOperationResponse> {
        let service = engine.service.clone();
        let request = self.request(InvokeOperationRequest {
            actor_name: self.actor.clone(),
            key: key.to_string(),
            operation: OPERATION.to_string(),
            payload: b"credit 10".to_vec(),
            ..Default::default()
        });
        tokio::spawn(async move {
            service
                .invoke_operation(request)
                .await
                .expect("invoke")
                .into_inner()
        })
    }

    async fn poll(&self, engine: &Engine, service_id: &str, wait: Duration) -> Vec<ActorOperation> {
        self.poll_as(self.organization, engine, service_id, wait)
            .await
    }

    async fn poll_as(
        &self,
        organization: Uuid,
        engine: &Engine,
        service_id: &str,
        wait: Duration,
    ) -> Vec<ActorOperation> {
        engine
            .service
            .poll_actor_operation(self.request_as(
                organization,
                PollActorOperationRequest {
                    service_id: service_id.to_string(),
                    max_operations: 10,
                    timeout_ms: wait.as_millis() as u64,
                },
            ))
            .await
            .expect("poll")
            .into_inner()
            .operations
    }

    async fn complete(
        &self,
        engine: &Engine,
        operation_id: &str,
        result: &[u8],
    ) -> CompleteActorOperationResponse {
        engine
            .service
            .complete_actor_operation(self.request(CompleteActorOperationRequest {
                operation_id: operation_id.to_string(),
                status: ExecutionStatus::Success as i32,
                result: result.to_vec(),
                ..Default::default()
            }))
            .await
            .expect("complete")
            .into_inner()
    }

    async fn waiting_rows(&self) -> i64 {
        sqlx::query_scalar("SELECT COUNT(*) FROM actor_ready_operations WHERE actor_name = $1")
            .bind(&self.actor)
            .fetch_one(&self.pool)
            .await
            .expect("count waiting operations")
    }

    async fn cleanup(&self) {
        let _ = sqlx::query("DELETE FROM actor_ready_operations WHERE actor_name = $1")
            .bind(&self.actor)
            .execute(&self.pool)
            .await;
        let _ = sqlx::query(
            "DELETE FROM actor_services WHERE service_id IN \
             (SELECT service_id FROM actor_service_handlers WHERE actor_name = $1)",
        )
        .bind(&self.actor)
        .execute(&self.pool)
        .await;
    }
}

/// Poll `engine` until something is handed out, for up to five seconds.
async fn poll_until_handed(pair: &Pair, engine: &Engine, service_id: &str) -> Vec<ActorOperation> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let operations = pair
            .poll(engine, service_id, Duration::from_millis(500))
            .await;
        if !operations.is_empty() || tokio::time::Instant::now() >= deadline {
            return operations;
        }
    }
}

/// The core of the issue: invoked on one engine, run by a worker on the
/// other, answered there, and the result reaches the invoker.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn an_operation_invoked_on_one_engine_is_run_by_a_worker_polling_another() {
    let pair = Pair::new().await;
    pair.register(&pair.b, "worker-on-b").await;

    let invoked = pair.invoke(&pair.a, "account-1");
    let operations = poll_until_handed(&pair, &pair.b, "worker-on-b").await;
    assert_eq!(
        operations.len(),
        1,
        "the worker polling the other engine must be handed the operation"
    );
    let operation = &operations[0];
    assert_eq!(operation.payload, b"credit 10");
    assert!(
        operation
            .operation_id
            .starts_with(&format!("{}.", pair.a.node.as_str())),
        "the operation id names the engine waiting for it: {}",
        operation.operation_id
    );

    let completed = pair
        .complete(&pair.b, &operation.operation_id, b"balance 10")
        .await;
    assert!(
        completed.success,
        "the completion must reach the invoker's engine: {}",
        completed.error_message
    );
    let answer = tokio::time::timeout(Duration::from_secs(5), invoked)
        .await
        .expect("the invoke must be answered")
        .expect("invoke task");
    assert_eq!(answer.status, ExecutionStatus::Success as i32, "{answer:?}");
    assert_eq!(answer.result, b"balance 10");
    assert_eq!(
        pair.waiting_rows().await,
        0,
        "claimed operations leave the table"
    );

    pair.cleanup().await;
}

/// Polls on both engines at once: the operation is handed to one of them.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn an_operation_is_handed_to_one_worker_only() {
    let pair = Pair::new().await;
    pair.register(&pair.a, "worker-1").await;
    pair.register(&pair.b, "worker-2").await;

    let invoked = pair.invoke(&pair.a, "account-1");
    let wait = Duration::from_secs(2);
    let (on_a, on_b) = tokio::join!(
        pair.poll(&pair.a, "worker-1", wait),
        pair.poll(&pair.b, "worker-2", wait)
    );
    assert_eq!(
        on_a.len() + on_b.len(),
        1,
        "handed out exactly once: {} on a, {} on b",
        on_a.len(),
        on_b.len()
    );
    let operation = on_a.into_iter().chain(on_b).next().unwrap();
    assert!(
        pair.complete(&pair.a, &operation.operation_id, b"ok")
            .await
            .success
    );
    invoked.await.expect("invoke task");

    pair.cleanup().await;
}

/// Each instance's operations are still admitted one after another by the
/// engine they were invoked on: the second waits for the first's completion,
/// wherever that completion is sent.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn an_exclusive_operation_waits_for_the_one_before_it() {
    let pair = Pair::new().await;
    pair.register(&pair.b, "worker-on-b").await;

    let first = pair.invoke(&pair.a, "account-1");
    let handed = poll_until_handed(&pair, &pair.b, "worker-on-b").await;
    assert_eq!(handed.len(), 1);
    let second = pair.invoke(&pair.a, "account-1");
    assert!(
        pair.poll(&pair.b, "worker-on-b", Duration::from_millis(700))
            .await
            .is_empty(),
        "the second operation on the instance must wait for the first"
    );

    assert!(
        pair.complete(&pair.b, &handed[0].operation_id, b"1")
            .await
            .success
    );
    first.await.expect("first invoke");
    let handed = poll_until_handed(&pair, &pair.b, "worker-on-b").await;
    assert_eq!(handed.len(), 1, "then the second is handed out");
    assert!(
        pair.complete(&pair.b, &handed[0].operation_id, b"2")
            .await
            .success
    );
    second.await.expect("second invoke");

    pair.cleanup().await;
}

/// An operation no worker took before its invoker gave up is taken back, so
/// a worker coming later does not run what nobody waits for.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn an_operation_nobody_took_is_withdrawn_when_its_invoker_gives_up() {
    let pair = Pair::with_completion_timeout(Duration::from_millis(500)).await;
    pair.register(&pair.b, "worker-on-b").await;

    let answer = pair
        .invoke(&pair.a, "account-1")
        .await
        .expect("invoke task");
    assert_eq!(answer.status, ExecutionStatus::Error as i32, "{answer:?}");
    assert_eq!(
        pair.waiting_rows().await,
        0,
        "the timed-out operation must not stay on offer"
    );
    assert!(pair
        .poll(&pair.b, "worker-on-b", Duration::from_millis(300))
        .await
        .is_empty());

    pair.cleanup().await;
}

/// A worker is handed only its own organization's operations, whichever
/// engine they were invoked on.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn another_organizations_worker_is_not_handed_the_operation() {
    let pair = Pair::new().await;
    let other = Uuid::new_v4();
    pair.register_as(other, &pair.b, "other-worker").await;
    pair.register(&pair.b, "own-worker").await;

    let invoked = pair.invoke(&pair.a, "account-1");
    // Give the invoke time to be admitted.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        pair.poll_as(other, &pair.b, "other-worker", Duration::from_millis(500))
            .await
            .is_empty(),
        "another organization's worker must be handed nothing"
    );
    let handed = poll_until_handed(&pair, &pair.b, "own-worker").await;
    assert_eq!(handed.len(), 1);
    assert!(
        pair.complete(&pair.b, &handed[0].operation_id, b"ok")
            .await
            .success
    );
    invoked.await.expect("invoke task");

    pair.cleanup().await;
}

/// The operations of an engine that left the cluster are not handed out —
/// nobody waits for their result — and are deleted by the next clean-up.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn operations_of_an_engine_that_left_are_not_handed_out() {
    let pair = Pair::new().await;
    pair.register(&pair.b, "worker-on-b").await;
    let gone = format!("{}-gone", pair.a.node.as_str());
    ActorReadyOperationRepository::new(pair.pool.clone())
        .offer(&ReadyOperationRow {
            operation_id: format!("{gone}.{}", Uuid::new_v4()),
            owner_node: gone,
            organization_id: Some(pair.organization),
            actor_name: pair.actor.clone(),
            operation: OPERATION.to_string(),
            key: "account-1".to_string(),
            payload: Vec::new(),
            mode: OperationMode::Exclusive as i32,
            execution_id: Uuid::new_v4().to_string(),
            metadata: Default::default(),
        })
        .await
        .expect("offer");

    assert!(
        pair.poll(&pair.b, "worker-on-b", Duration::from_millis(500))
            .await
            .is_empty(),
        "an operation whose engine left must not be handed out"
    );
    assert!(pair.b.ready.forget_gone_owners().await.expect("forget") >= 1);
    assert_eq!(pair.waiting_rows().await, 0);

    pair.cleanup().await;
}

/// An engine that restarts deletes what it offered before: the invokers
/// that waited for those operations were in the process that stopped.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn an_engine_forgets_its_own_operations_when_it_starts() {
    let pair = Pair::new().await;
    pair.a
        .ready
        .offer(
            Some(pair.organization),
            ActorOperation {
                operation_id: pair.a.ready.new_operation_id(),
                actor_name: pair.actor.clone(),
                key: "account-1".to_string(),
                operation: OPERATION.to_string(),
                mode: OperationMode::Exclusive as i32,
                ..Default::default()
            },
        )
        .await
        .expect("offer");
    assert_eq!(pair.waiting_rows().await, 1);

    let restarted = Arc::new(View {
        cluster: StaticCluster::new(
            pair.a.node.clone(),
            vec![pair.a.node.clone(), pair.b.node.clone()],
            orcher_cluster::DEFAULT_VSHARDS,
        ),
        addresses: Vec::new(),
    });
    DbReadyOperations::start(pair.pool.clone(), restarted)
        .await
        .expect("restart");
    assert_eq!(pair.waiting_rows().await, 0);

    pair.cleanup().await;
}
