//! Actor handler registrations are seen by every engine of a cluster.
//!
//! A worker's register, heartbeat and poll may each reach a different engine
//! behind a balancer, and an invoke for its operations yet another. Each
//! engine kept registrations in memory, so a worker that registered on one
//! engine and polled another was handed nothing, its heartbeats there were
//! answered "register again", and an invoke there was refused as having no
//! handler (orcher-io/orcher#51). Here two actor services stand for two
//! engines: each has its own router, and they share the database.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test actor_handlers_across_engines -- --ignored
//! ```

use jiff::SignedDuration;
use orcher_core::actor::{ActorRouter, ActorStateStorage, DbHandlerDirectory, HandlerDirectory};
use orcher_core::grpc::services::ActorServiceImpl;
use orcher_proto::orcher::v1::actor_service_server::ActorService;
use orcher_proto::orcher::v1::{
    ActorHandler, ActorOperation, CompleteActorOperationRequest, ExecutionStatus, HeartbeatRequest,
    InvokeOperationRequest, InvokeOperationResponse, OperationMode, PollActorOperationRequest,
    RegisterHandlersRequest, RegisterHandlersResponse, WorkerStatus,
};
use sqlx::PgPool;
use std::sync::Arc;
use std::time::Duration;
use tonic::Request;
use uuid::Uuid;

const ACTOR: &str = "Ledger";
const OPERATION: &str = "post";
const HEARTBEAT_TIMEOUT: SignedDuration = SignedDuration::from_secs(30);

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

/// One engine: its own router, the shared database's registrations.
fn engine(pool: &PgPool) -> ActorServiceImpl {
    ActorServiceImpl::new(
        Arc::new(ActorRouter::new().with_completion_timeout(Duration::from_secs(10))),
        Arc::new(ActorStateStorage::new(pool.clone())),
        Arc::new(DbHandlerDirectory::with_heartbeat_timeout(
            pool.clone(),
            HEARTBEAT_TIMEOUT,
        )),
    )
}

/// The rows of one test's organization, removed when it ends.
struct Tenant {
    pool: PgPool,
    organization: Uuid,
}

impl Tenant {
    async fn new() -> Self {
        Self {
            pool: pool().await,
            organization: Uuid::new_v4(),
        }
    }

    fn request<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        orcher_core::grpc::tenant::set_organization(&mut request, &self.organization);
        request
    }

    async fn register(&self, engine: &ActorServiceImpl, service_id: &str, mode: OperationMode) {
        self.register_operations(engine, service_id, &[(OPERATION, mode)])
            .await;
    }

    async fn register_operations(
        &self,
        engine: &ActorServiceImpl,
        service_id: &str,
        operations: &[(&str, OperationMode)],
    ) {
        let registered = self
            .try_register_operations(engine, service_id, operations)
            .await
            .expect("register handlers");
        assert!(registered.success, "{}", registered.error_message);
    }

    /// Register `operations` of the actor for `service_id`, as the engine
    /// answers it.
    #[allow(clippy::result_large_err)] // tonic's own Status, as the call returns it.
    async fn try_register_operations(
        &self,
        engine: &ActorServiceImpl,
        service_id: &str,
        operations: &[(&str, OperationMode)],
    ) -> Result<RegisterHandlersResponse, tonic::Status> {
        engine
            .register_handlers(
                self.request(RegisterHandlersRequest {
                    service_id: service_id.to_string(),
                    handlers: operations
                        .iter()
                        .map(|(operation, mode)| ActorHandler {
                            actor_name: ACTOR.to_string(),
                            operation: operation.to_string(),
                            mode: *mode as i32,
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                }),
            )
            .await
            .map(tonic::Response::into_inner)
    }

    /// Invoke `operation` on `engine` in the background.
    fn invoke(
        &self,
        engine: &ActorServiceImpl,
        operation: &str,
    ) -> tokio::task::JoinHandle<InvokeOperationResponse> {
        let engine = engine.clone();
        let request = self.request(InvokeOperationRequest {
            actor_name: ACTOR.to_string(),
            key: "account-1".to_string(),
            operation: operation.to_string(),
            payload: b"credit 10".to_vec(),
            ..Default::default()
        });
        tokio::spawn(async move {
            engine
                .invoke_operation(request)
                .await
                .expect("invoke")
                .into_inner()
        })
    }

    async fn poll(&self, engine: &ActorServiceImpl, service_id: &str) -> Vec<ActorOperation> {
        engine
            .poll_actor_operation(self.request(PollActorOperationRequest {
                service_id: service_id.to_string(),
                max_operations: 10,
                timeout_ms: 2_000,
                ..Default::default()
            }))
            .await
            .expect("poll")
            .into_inner()
            .operations
    }

    async fn complete(&self, engine: &ActorServiceImpl, operation_id: &str, result: &[u8]) {
        let completed = engine
            .complete_actor_operation(self.request(CompleteActorOperationRequest {
                service_id: "worker".to_string(),
                operation_id: operation_id.to_string(),
                result: result.to_vec(),
                status: ExecutionStatus::Success as i32,
                ..Default::default()
            }))
            .await
            .expect("complete")
            .into_inner();
        assert!(completed.success, "{}", completed.error_message);
    }

    /// Make every worker of this organization last heard from `ago`.
    async fn last_heard(&self, ago: Duration) {
        sqlx::query(
            "UPDATE actor_services SET last_heartbeat = NOW() - make_interval(secs => $2) \
             WHERE organization_id = $1",
        )
        .bind(self.organization)
        .bind(ago.as_secs_f64())
        .execute(&self.pool)
        .await
        .expect("age the registrations");
    }

    async fn cleanup(self) {
        let _ = sqlx::query("DELETE FROM actor_services WHERE organization_id = $1")
            .bind(self.organization)
            .execute(&self.pool)
            .await;
    }
}

/// A worker that registered on one engine and polls another is handed what
/// is invoked there, and its answer reaches the invoker.
#[tokio::test]
#[ignore = "requires a live database"]
async fn a_worker_registered_on_one_engine_is_served_by_another() {
    let tenant = Tenant::new().await;
    let (a, b) = (engine(&tenant.pool), engine(&tenant.pool));
    tenant
        .register(&b, "worker", OperationMode::Exclusive)
        .await;

    let invocation = tenant.invoke(&a, OPERATION);
    let taken = tenant.poll(&a, "worker").await;
    assert_eq!(
        taken.len(),
        1,
        "the engine the worker did not register with hands it the operation"
    );
    tenant.complete(&a, &taken[0].operation_id, b"posted").await;

    let response = invocation.await.expect("invocation task");
    assert_eq!(response.error_code, "", "{}", response.error_message);
    assert_eq!(response.result, b"posted");
    tenant.cleanup().await;
}

/// A heartbeat reaching another engine than the registration did keeps the
/// registration, rather than asking the worker to register again.
#[tokio::test]
#[ignore = "requires a live database"]
async fn a_heartbeat_on_another_engine_keeps_the_registration() {
    let tenant = Tenant::new().await;
    let (a, b) = (engine(&tenant.pool), engine(&tenant.pool));
    tenant
        .register(&b, "worker", OperationMode::Exclusive)
        .await;
    tenant.last_heard(Duration::from_secs(45)).await;

    let answer = a
        .heartbeat(tenant.request(HeartbeatRequest {
            service_id: "worker".to_string(),
            status: WorkerStatus::Healthy as i32,
            ..Default::default()
        }))
        .await
        .expect("heartbeat")
        .into_inner();
    assert!(answer.success);
    assert!(!answer.re_register, "the registration is known here");

    // The heartbeat counted: a worker heard from 45 seconds ago would no
    // longer vote on an operation's mode, nor make another mode's
    // registration a conflict.
    let directory =
        DbHandlerDirectory::with_heartbeat_timeout(tenant.pool.clone(), HEARTBEAT_TIMEOUT);
    let refused = tenant
        .try_register_operations(&a, "other-worker", &[(OPERATION, OperationMode::Shared)])
        .await
        .expect_err("the live worker's mode stands");
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        directory
            .operation_mode(Some(tenant.organization), "default", ACTOR, OPERATION)
            .await
            .expect("mode"),
        Some(OperationMode::Exclusive),
        "the worker that heartbeated still votes exclusive"
    );

    let unknown = a
        .heartbeat(tenant.request(HeartbeatRequest {
            service_id: "never-registered".to_string(),
            status: WorkerStatus::Healthy as i32,
            ..Default::default()
        }))
        .await
        .expect("heartbeat")
        .into_inner();
    assert!(
        unknown.re_register,
        "an unknown worker is asked to register"
    );
    tenant.cleanup().await;
}

/// An operation registered with another mode than a live registration on
/// any engine gives it is refused, naming the other service: an actor name is
/// one actor across the namespace, and mixed modes would break exclusive
/// access. Once the other is gone, the new mode is accepted.
#[tokio::test]
#[ignore = "requires a live database"]
async fn an_operation_registered_with_another_mode_is_refused_while_the_other_lives() {
    let tenant = Tenant::new().await;
    let (a, b) = (engine(&tenant.pool), engine(&tenant.pool));
    tenant
        .register(&b, "old-worker", OperationMode::Exclusive)
        .await;
    let refused = tenant
        .try_register_operations(&a, "new-worker", &[(OPERATION, OperationMode::Shared)])
        .await
        .expect_err("refused");
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused}");
    assert!(refused.message().contains("old-worker"), "{refused}");
    // The same service registering again is not its own conflict.
    tenant
        .register(&b, "old-worker", OperationMode::Shared)
        .await;
    tenant
        .register(&a, "new-worker", OperationMode::Shared)
        .await;

    // Once the other is gone, another mode is accepted again.
    sqlx::query(
        "UPDATE actor_services SET last_heartbeat = NOW() - interval '1 hour' \
         WHERE organization_id = $1",
    )
    .bind(tenant.organization)
    .execute(&tenant.pool)
    .await
    .expect("age the workers");
    tenant
        .register(&a, "newer-worker", OperationMode::Exclusive)
        .await;
    tenant.cleanup().await;
}

/// A service serving an actor that another live service serves with none of
/// the same operations is registered, with a warning that names the other;
/// one that shares an operation, as a rolling deploy that adds one does, is
/// not warned about. Another organization's services are not compared.
#[tokio::test]
#[ignore = "requires a live database"]
async fn a_service_sharing_no_operation_of_an_actor_is_warned_about() {
    let tenant = Tenant::new().await;
    let (a, b) = (engine(&tenant.pool), engine(&tenant.pool));
    tenant
        .register_operations(&b, "java", &[("credit", OperationMode::Exclusive)])
        .await;
    let warned = tenant
        .try_register_operations(&a, "rust", &[("deposit", OperationMode::Exclusive)])
        .await
        .expect("registered");
    assert!(warned.success);
    assert_eq!(warned.warnings.len(), 1, "{:?}", warned.warnings);
    assert_eq!(warned.warnings[0].code, "ACTOR_NAME_SHARED");
    assert_eq!(warned.warnings[0].actor_name, ACTOR);
    assert_eq!(warned.warnings[0].other_service_id, "java");

    let deploy = tenant
        .try_register_operations(
            &a,
            "java-v2",
            &[
                ("credit", OperationMode::Exclusive),
                ("debit", OperationMode::Exclusive),
            ],
        )
        .await
        .expect("registered");
    assert!(
        deploy.warnings.iter().all(|w| w.other_service_id != "java"),
        "a deploy that adds an operation was warned about: {:?}",
        deploy.warnings
    );

    let elsewhere = Tenant::new().await;
    let other = elsewhere
        .try_register_operations(&a, "another", &[("transfer", OperationMode::Shared)])
        .await
        .expect("registered");
    assert!(other.warnings.is_empty(), "{:?}", other.warnings);
    elsewhere.cleanup().await;
    tenant.cleanup().await;
}

/// A registration of `operations` of `actor` for `service_id`, of
/// `organization` or, with none, of the operator.
fn registration(
    organization: Option<Uuid>,
    actor: &str,
    service_id: &str,
    operations: &[(&str, OperationMode)],
) -> Request<RegisterHandlersRequest> {
    let mut request = Request::new(RegisterHandlersRequest {
        service_id: service_id.to_string(),
        handlers: operations
            .iter()
            .map(|(operation, mode)| ActorHandler {
                actor_name: actor.to_string(),
                operation: operation.to_string(),
                mode: *mode as i32,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    });
    if let Some(organization) = organization {
        orcher_core::grpc::tenant::set_organization(&mut request, &organization);
    }
    request
}

/// A conflict is found however many operations of the actor the other
/// service declares, agreeing or not shared, and wherever it sorts.
#[tokio::test]
#[ignore = "requires a live database"]
async fn a_conflict_behind_many_agreeing_operations_is_refused() {
    let tenant = Tenant::new().await;
    let (a, b) = (engine(&tenant.pool), engine(&tenant.pool));
    let names: Vec<String> = (0..600).map(|i| format!("op{i:03}")).collect();
    let mut theirs: Vec<(&str, OperationMode)> = names
        .iter()
        .map(|o| (o.as_str(), OperationMode::Exclusive))
        .collect();
    theirs.push(("unshared", OperationMode::Shared));
    theirs.push(("zzz-last", OperationMode::Exclusive));
    tenant.register_operations(&b, "big", &theirs).await;

    let mut mine: Vec<(&str, OperationMode)> = names
        .iter()
        .take(550)
        .map(|o| (o.as_str(), OperationMode::Exclusive))
        .collect();
    mine.push(("zzz-last", OperationMode::Shared));
    let refused = tenant
        .try_register_operations(&a, "mine", &mine)
        .await
        .expect_err("refused");
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert!(
        refused.message().contains("zzz-last"),
        "{}",
        refused.message()
    );
    assert_eq!(
        refused
            .metadata()
            .get("x-orcher-refused")
            .and_then(|v| v.to_str().ok()),
        Some("actor-handlers"),
        "a worker is told not to retry"
    );
    tenant.cleanup().await;
}

/// However many replicas of another program serve an actor, a registration
/// is warned once about them, in a short message.
#[tokio::test]
#[ignore = "requires a live database"]
async fn many_replicas_of_another_program_give_one_warning() {
    let tenant = Tenant::new().await;
    let (a, b) = (engine(&tenant.pool), engine(&tenant.pool));
    let operations: Vec<String> = (0..12).map(|i| format!("credit{i:02}")).collect();
    let operations: Vec<(&str, OperationMode)> = operations
        .iter()
        .map(|o| (o.as_str(), OperationMode::Exclusive))
        .collect();
    for replica in 0..200 {
        tenant
            .register_operations(&b, &format!("java-{replica:03}"), &operations)
            .await;
    }
    let warned = tenant
        .try_register_operations(&a, "rust", &[("deposit", OperationMode::Exclusive)])
        .await
        .expect("registered");
    assert!(warned.success);
    assert_eq!(warned.warnings.len(), 1, "{:?}", warned.warnings);
    let w = &warned.warnings[0];
    assert_eq!(w.other_service_id, "java-000");
    assert!(w.message.contains("200 live services"), "{}", w.message);
    assert!(w.message.contains("and 7 more"), "{}", w.message);
    assert!(
        w.message.len() < 600,
        "{} bytes: {}",
        w.message.len(),
        w.message
    );
    tenant.cleanup().await;
}

/// The operator's services, which name no organization, are checked against
/// but not named to an organization's caller.
#[tokio::test]
#[ignore = "requires a live database"]
async fn an_organizations_caller_is_not_told_the_operators_services() {
    let tenant = Tenant::new().await;
    let a = engine(&tenant.pool);
    let actor = format!("Operators{}", Uuid::new_v4().simple());
    a.register_handlers(registration(
        None,
        &actor,
        "platform-billing",
        &[("settle", OperationMode::Exclusive)],
    ))
    .await
    .expect("the operator's service registered");

    let refused = a
        .register_handlers(registration(
            Some(tenant.organization),
            &actor,
            "tenant-app",
            &[("settle", OperationMode::Shared)],
        ))
        .await
        .expect_err("refused");
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert!(
        refused.message().contains("a service of the operator"),
        "{}",
        refused.message()
    );
    assert!(
        !refused.message().contains("platform-billing"),
        "{}",
        refused.message()
    );

    let warned = a
        .register_handlers(registration(
            Some(tenant.organization),
            &actor,
            "tenant-app",
            &[("refund", OperationMode::Exclusive)],
        ))
        .await
        .expect("registered")
        .into_inner();
    assert_eq!(warned.warnings.len(), 1, "{:?}", warned.warnings);
    assert!(warned.warnings[0].other_service_id.is_empty());
    assert!(!warned.warnings[0].message.contains("platform-billing"));
    assert!(!warned.warnings[0].message.contains("settle"));

    let _ =
        sqlx::query("DELETE FROM actor_services WHERE organization_id = $1 AND service_id = $2")
            .bind(Uuid::nil())
            .bind("platform-billing")
            .execute(&tenant.pool)
            .await;
    tenant.cleanup().await;
}

/// A worker gone twice the heartbeat timeout without a heartbeat no longer
/// counts, on any engine, and is forgotten by the cleanup.
#[tokio::test]
#[ignore = "requires a live database"]
async fn a_worker_gone_silent_stops_counting_and_is_forgotten() {
    let tenant = Tenant::new().await;
    let (a, b) = (engine(&tenant.pool), engine(&tenant.pool));
    tenant
        .register(&b, "worker", OperationMode::Exclusive)
        .await;
    tenant.last_heard(Duration::from_secs(61)).await;

    let response = tokio::time::timeout(Duration::from_secs(2), tenant.invoke(&a, OPERATION))
        .await
        .expect("answered at once")
        .expect("invocation task");
    assert_eq!(response.error_code, "NO_HANDLER");

    let directory =
        DbHandlerDirectory::with_heartbeat_timeout(tenant.pool.clone(), HEARTBEAT_TIMEOUT);
    assert!(directory.forget_gone().await.expect("forget") >= 1);
    let left: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM actor_service_handlers WHERE organization_id = $1",
    )
    .bind(tenant.organization)
    .fetch_one(&tenant.pool)
    .await
    .expect("count");
    assert_eq!(left, 0, "its operations are forgotten with it");
    tenant.cleanup().await;
}

/// Registering again replaces the operations registered before, whichever
/// engine each registration reached.
#[tokio::test]
#[ignore = "requires a live database"]
async fn registering_again_replaces_the_operations() {
    let tenant = Tenant::new().await;
    let (a, b) = (engine(&tenant.pool), engine(&tenant.pool));
    tenant
        .register_operations(&a, "worker", &[(OPERATION, OperationMode::Exclusive)])
        .await;
    tenant
        .register_operations(&b, "worker", &[("refund", OperationMode::Exclusive)])
        .await;

    let directory =
        DbHandlerDirectory::with_heartbeat_timeout(tenant.pool.clone(), HEARTBEAT_TIMEOUT);
    let org = Some(tenant.organization);
    assert_eq!(
        directory
            .operation_mode(org, "default", ACTOR, OPERATION)
            .await
            .expect("mode"),
        None,
        "the operation dropped from the registration is not handled"
    );
    assert_eq!(
        directory
            .operations_of(org, "default", "worker")
            .await
            .expect("operations"),
        [(ACTOR.to_string(), "refund".to_string())]
    );
    tenant.cleanup().await;
}

/// Registrations are the organization's: another organization's worker, even
/// under the same service id, neither counts for an invoke nor is replaced.
#[tokio::test]
#[ignore = "requires a live database"]
async fn registrations_belong_to_their_organization() {
    let ours = Tenant::new().await;
    let theirs = Tenant::new().await;
    let (a, b) = (engine(&ours.pool), engine(&ours.pool));
    theirs
        .register(&b, "worker", OperationMode::Exclusive)
        .await;

    let refused = tokio::time::timeout(Duration::from_secs(2), ours.invoke(&a, OPERATION))
        .await
        .expect("answered at once")
        .expect("invocation task");
    assert_eq!(
        refused.error_code, "NO_HANDLER",
        "another organization's worker would never be handed it"
    );

    ours.register_operations(&a, "worker", &[("refund", OperationMode::Exclusive)])
        .await;
    let directory =
        DbHandlerDirectory::with_heartbeat_timeout(ours.pool.clone(), HEARTBEAT_TIMEOUT);
    assert_eq!(
        directory
            .operations_of(Some(theirs.organization), "default", "worker")
            .await
            .expect("operations"),
        [(ACTOR.to_string(), OPERATION.to_string())],
        "their worker's registration is untouched by ours"
    );
    ours.cleanup().await;
    theirs.cleanup().await;
}
