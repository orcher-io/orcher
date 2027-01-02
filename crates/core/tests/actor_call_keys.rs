//! An actor call made with an idempotency key runs once.
//!
//! The engine never read the key: a caller that called again after a
//! timeout or a dropped connection ran the operation a second time, and
//! could not tell a lost call from one that never ran. Now a repeat joins
//! the first call while it runs and gets its answer once it has ended, a
//! call that never reached a worker lets its key go, and one lost with its
//! engine is refused when repeated, as it may have run in part.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test actor_call_keys -- --include-ignored --test-threads=1
//! ```

use std::sync::Arc;
use std::time::Duration;

use orcher_core::actor::call_keys::{Claim, LiveNodes, Waited};
use orcher_core::actor::{ActorRouter, ActorStateStorage, CallKeys, ServiceRegistry};
use orcher_core::grpc::services::actor::{KEY_REUSED, OUTCOME_UNKNOWN, REFUSED_MARKER};
use orcher_core::grpc::services::ActorServiceImpl;
use orcher_proto::orcher::v1::actor_service_server::ActorService;
use orcher_proto::orcher::v1::{
    ActorHandler, ActorOperation, CompleteActorOperationRequest, ExecutionStatus,
    InvokeOperationRequest, InvokeOperationResponse, OperationMode, PollActorOperationRequest,
    RegisterHandlersRequest,
};
use orcher_storage::repositories::domains::actor::CallKey;
use sqlx::PgPool;
use tonic::{Code, Request, Status};
use uuid::Uuid;

const OPERATION: &str = "deposit";
const INSTANCE: &str = "account-1";

async fn pool() -> PgPool {
    let database_url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
        "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
    });
    let pool = PgPool::connect(&database_url)
        .await
        .expect("connect to the test database");
    orcher_storage::setup::run_migrations(&pool)
        .await
        .expect("apply migrations");
    pool
}

fn nobody_else() -> LiveNodes {
    Arc::new(Vec::new)
}

/// One engine, with a worker registered for the test's own actor.
struct Engine {
    pool: PgPool,
    /// Its own node id, so that what one test leaves running is not
    /// another's to settle.
    node: String,
    keys: Arc<CallKeys>,
    service: Arc<ActorServiceImpl>,
    actor: String,
    organization: Uuid,
    registration_id: String,
}

impl Engine {
    async fn new() -> Self {
        Self::with_window(orcher_core::actor::call_keys::DEFAULT_WINDOW).await
    }

    async fn with_window(window: Duration) -> Self {
        Self::build(window, ActorRouter::new()).await
    }

    async fn build(window: Duration, router: ActorRouter) -> Self {
        let pool = pool().await;
        let registry = Arc::new(ServiceRegistry::new());
        let node = format!("engine-{}", Uuid::new_v4().simple());
        let keys =
            Arc::new(CallKeys::new(pool.clone(), node.clone(), nobody_else()).with_window(window));
        let service = ActorServiceImpl::new(
            Arc::new(router),
            Arc::new(ActorStateStorage::new(pool.clone())),
            registry,
        )
        .with_call_keys(keys.clone());
        let mut engine = Self {
            pool,
            node,
            keys,
            service: Arc::new(service),
            actor: format!("Account{}", Uuid::new_v4().simple()),
            organization: Uuid::new_v4(),
            registration_id: String::new(),
        };
        engine.registration_id = engine.register(engine.organization).await;
        engine
    }

    fn request<T>(&self, message: T, organization: Uuid) -> Request<T> {
        let mut request = Request::new(message);
        orcher_core::grpc::tenant::set_organization(&mut request, &organization);
        request
    }

    async fn register(&self, organization: Uuid) -> String {
        let registered = self
            .service
            .register_handlers(self.request(
                RegisterHandlersRequest {
                    service_id: "bank".to_string(),
                    handlers: vec![ActorHandler {
                        actor_name: self.actor.clone(),
                        operation: OPERATION.to_string(),
                        mode: OperationMode::Exclusive as i32,
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                organization,
            ))
            .await
            .expect("register handlers")
            .into_inner();
        assert!(registered.success, "{}", registered.error_message);
        registered.registration_id
    }

    /// Invoke the operation in the background, as `organization`, with
    /// `key` and `payload`.
    fn invoke(
        &self,
        organization: Uuid,
        key: &str,
        payload: &[u8],
        timeout_ms: u64,
    ) -> tokio::task::JoinHandle<Result<InvokeOperationResponse, Status>> {
        self.invoke_on(INSTANCE, organization, key, payload, timeout_ms)
    }

    /// As [`Engine::invoke`], on the instance `instance`.
    fn invoke_on(
        &self,
        instance: &str,
        organization: Uuid,
        key: &str,
        payload: &[u8],
        timeout_ms: u64,
    ) -> tokio::task::JoinHandle<Result<InvokeOperationResponse, Status>> {
        let service = self.service.clone();
        let request = self.request(
            InvokeOperationRequest {
                actor_name: self.actor.clone(),
                key: instance.to_string(),
                operation: OPERATION.to_string(),
                payload: payload.to_vec(),
                idempotency_key: key.to_string(),
                timeout_ms,
                ..Default::default()
            },
            organization,
        );
        tokio::spawn(async move {
            service
                .invoke_operation(request)
                .await
                .map(|r| r.into_inner())
        })
    }

    /// The operations a worker of `organization` is handed within `wait`.
    async fn poll(&self, organization: Uuid, wait: Duration) -> Vec<ActorOperation> {
        self.service
            .poll_actor_operation(self.request(
                PollActorOperationRequest {
                    service_id: "bank".to_string(),
                    max_operations: 10,
                    timeout_ms: wait.as_millis() as u64,
                    registration_id: self.registration_id.clone(),
                    ..Default::default()
                },
                organization,
            ))
            .await
            .expect("poll")
            .into_inner()
            .operations
    }

    async fn complete(&self, organization: Uuid, operation_id: &str, outcome: Result<&[u8], &str>) {
        let (status, result, error_message) = match outcome {
            Ok(result) => (ExecutionStatus::Success, result.to_vec(), String::new()),
            Err(message) => (ExecutionStatus::Error, Vec::new(), message.to_string()),
        };
        let completed = self
            .service
            .complete_actor_operation(self.request(
                CompleteActorOperationRequest {
                    operation_id: operation_id.to_string(),
                    status: status as i32,
                    result,
                    error_message,
                    error_code: "INSUFFICIENT_FUNDS".to_string(),
                    ..Default::default()
                },
                organization,
            ))
            .await
            .expect("complete")
            .into_inner();
        assert!(completed.success, "{}", completed.error_message);
    }

    async fn rows(&self) -> i64 {
        sqlx::query_scalar("SELECT COUNT(*) FROM actor_call_keys WHERE actor_name = $1")
            .bind(&self.actor)
            .fetch_one(&self.pool)
            .await
            .expect("count the records")
    }

    async fn clean(&self) {
        sqlx::query("DELETE FROM actor_call_keys WHERE actor_name = $1")
            .bind(&self.actor)
            .execute(&self.pool)
            .await
            .expect("remove the records");
    }
}

fn marker(status: &Status) -> Option<String> {
    status
        .metadata()
        .get(REFUSED_MARKER)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
}

/// A repeat made while the first call runs waits for it, and both callers
/// get its one answer: the worker is handed the operation once.
#[tokio::test]
#[ignore]
async fn a_repeat_while_the_first_runs_joins_it_and_the_call_runs_once() {
    let engine = Engine::new().await;
    let org = engine.organization;
    let first = engine.invoke(org, "deposit-1", b"100", 0);
    let taken = engine.poll(org, Duration::from_secs(5)).await;
    assert_eq!(taken.len(), 1);
    let repeat = engine.invoke(org, "deposit-1", b"100", 0);
    assert!(
        engine
            .poll(org, Duration::from_millis(300))
            .await
            .is_empty(),
        "the repeat was handed to a worker too"
    );
    engine
        .complete(org, &taken[0].operation_id, Ok(b"balance 100"))
        .await;

    let first = first.await.unwrap().expect("first");
    let repeat = repeat.await.unwrap().expect("repeat");
    assert_eq!(first.status, ExecutionStatus::Success as i32);
    assert_eq!(first.result, b"balance 100");
    assert_eq!(repeat.result, first.result);
    assert_eq!(repeat.status, first.status);
    assert_eq!(repeat.execution_id, first.execution_id);
    engine.clean().await;
}

/// A repeat after the first call ended gets its answer, a handler's error
/// as well as a result, and runs nothing.
#[tokio::test]
#[ignore]
async fn a_repeat_after_the_first_ended_gets_its_answer_also_an_error() {
    let engine = Engine::new().await;
    let org = engine.organization;
    let first = engine.invoke(org, "withdraw-1", b"500", 0);
    let taken = engine.poll(org, Duration::from_secs(5)).await;
    engine
        .complete(org, &taken[0].operation_id, Err("not enough money"))
        .await;
    let first = first.await.unwrap().expect("first");
    assert_eq!(first.status, ExecutionStatus::Error as i32);

    let repeat = engine
        .invoke(org, "withdraw-1", b"500", 0)
        .await
        .unwrap()
        .expect("repeat");
    assert_eq!(repeat.status, first.status);
    assert_eq!(repeat.error_message, first.error_message);
    assert_eq!(repeat.error_code, first.error_code);
    assert_eq!(repeat.execution_id, first.execution_id);
    assert!(engine
        .poll(org, Duration::from_millis(300))
        .await
        .is_empty());
    engine.clean().await;
}

/// A key used again for another payload is refused, marked, and the
/// refusal shows nothing of the first call's answer.
#[tokio::test]
#[ignore]
async fn a_key_used_again_for_another_payload_is_refused() {
    let engine = Engine::new().await;
    let org = engine.organization;
    let first = engine.invoke(org, "deposit-2", b"100", 0);
    let taken = engine.poll(org, Duration::from_secs(5)).await;
    engine
        .complete(org, &taken[0].operation_id, Ok(b"secret balance"))
        .await;
    first.await.unwrap().expect("first");

    let refused = engine
        .invoke(org, "deposit-2", b"999", 0)
        .await
        .unwrap()
        .expect_err("a repeat with another payload");
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert_eq!(marker(&refused).as_deref(), Some(KEY_REUSED));
    assert!(!refused.message().contains("secret"));
    engine.clean().await;
}

/// Keys of another organization, or of another instance, never meet: the
/// same key there is a call of its own.
#[tokio::test]
#[ignore]
async fn the_same_key_in_another_organization_is_its_own_call() {
    let engine = Engine::new().await;
    let org = engine.organization;
    let first = engine.invoke(org, "shared-name", b"1", 0);
    let taken = engine.poll(org, Duration::from_secs(5)).await;
    engine
        .complete(org, &taken[0].operation_id, Ok(b"first"))
        .await;
    first.await.unwrap().expect("first");

    let other = Uuid::new_v4();
    let mut theirs = Engine::new().await;
    theirs.actor = engine.actor.clone();
    theirs.registration_id = theirs.register(other).await;
    let call = theirs.invoke(other, "shared-name", b"1", 0);
    let taken = theirs.poll(other, Duration::from_secs(5)).await;
    assert_eq!(taken.len(), 1, "the other organization's call did not run");
    theirs
        .complete(other, &taken[0].operation_id, Ok(b"theirs"))
        .await;
    assert_eq!(call.await.unwrap().expect("theirs").result, b"theirs");
    engine.clean().await;
}

/// A call that no worker took before its caller stopped waiting never ran:
/// it lets its key go, and a repeat runs.
#[tokio::test]
#[ignore]
async fn a_call_that_never_reached_a_worker_lets_its_key_go() {
    let engine = Engine::new().await;
    let org = engine.organization;
    let first = engine
        .invoke(org, "deposit-3", b"100", 200)
        .await
        .unwrap()
        .expect("first");
    assert_eq!(first.status, ExecutionStatus::Timeout as i32);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(engine.rows().await, 0, "the key was kept");

    let repeat = engine.invoke(org, "deposit-3", b"100", 0);
    let taken = engine.poll(org, Duration::from_secs(5)).await;
    assert_eq!(taken.len(), 1, "the repeat did not run");
    engine
        .complete(org, &taken[0].operation_id, Ok(b"done"))
        .await;
    assert_eq!(repeat.await.unwrap().expect("repeat").result, b"done");
    engine.clean().await;
}

/// A repeat that gives up waiting leaves the first call and its other
/// callers alone: they get the answer, and so does a later repeat.
#[tokio::test]
#[ignore]
async fn a_repeat_that_stops_waiting_leaves_the_others_their_answer() {
    let engine = Engine::new().await;
    let org = engine.organization;
    let first = engine.invoke(org, "deposit-4", b"100", 0);
    let taken = engine.poll(org, Duration::from_secs(5)).await;
    let impatient = engine
        .invoke(org, "deposit-4", b"100", 200)
        .await
        .unwrap()
        .expect("impatient");
    assert_eq!(impatient.status, ExecutionStatus::Timeout as i32);
    engine
        .complete(org, &taken[0].operation_id, Ok(b"kept"))
        .await;
    assert_eq!(first.await.unwrap().expect("first").result, b"kept");
    let later = engine
        .invoke(org, "deposit-4", b"100", 0)
        .await
        .unwrap()
        .expect("later");
    assert_eq!(later.result, b"kept");
    engine.clean().await;
}

/// A call whose admitting engine is gone may have run in part: a repeat is
/// refused as unknown at once, and never waits for an answer that cannot
/// come.
#[tokio::test]
#[ignore]
async fn a_repeat_of_a_call_whose_engine_is_gone_is_refused_as_unknown() {
    let engine = Engine::new().await;
    let org = engine.organization;
    let hash = orcher_core::actor::call_keys::request_hash(OPERATION, b"100");
    sqlx::query(
        "INSERT INTO actor_call_keys (organization_id, namespace, actor_name, instance_key, \
         idempotency_key, request_hash, operation_id, execution_id, admitted_by, \
         admitted_start) \
         VALUES ($1, 'default', $2, $3, 'deposit-5', $4, 'gone.1', 'e1', 'engine-gone', 's1')",
    )
    .bind(org)
    .bind(&engine.actor)
    .bind(INSTANCE)
    .bind(&hash)
    .execute(&engine.pool)
    .await
    .expect("a call admitted by an engine that is gone");

    let started = std::time::Instant::now();
    let refused = engine
        .invoke(org, "deposit-5", b"100", 0)
        .await
        .unwrap()
        .expect_err("a repeat of a lost call");
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert_eq!(marker(&refused).as_deref(), Some(OUTCOME_UNKNOWN));
    assert!(engine
        .poll(org, Duration::from_millis(200))
        .await
        .is_empty());
    engine.clean().await;
}

/// A key longer than 256 bytes, or with a NUL character, is refused.
#[tokio::test]
#[ignore]
async fn a_key_too_long_or_with_a_nul_is_refused() {
    let engine = Engine::new().await;
    let org = engine.organization;
    for key in ["k".repeat(257), "a\0b".to_string()] {
        let refused = engine
            .invoke(org, &key, b"1", 0)
            .await
            .unwrap()
            .expect_err("a bad key");
        assert_eq!(refused.code(), Code::InvalidArgument);
    }
    assert_eq!(engine.rows().await, 0);
}

/// Two engines claiming one key at the same moment: one call has it, and
/// the other waits for it.
#[tokio::test]
#[ignore]
async fn two_engines_claiming_one_key_at_once_run_one_call() {
    let pool = pool().await;
    let both: LiveNodes = Arc::new(|| vec!["node-a".to_string(), "node-b".to_string()]);
    let a = Arc::new(CallKeys::new(pool.clone(), "node-a", both.clone()));
    let b = Arc::new(CallKeys::new(pool.clone(), "node-b", both));
    let actor = format!("Account{}", Uuid::new_v4().simple());
    let key = CallKey {
        organization_id: Some(Uuid::new_v4()),
        namespace: "default".to_string(),
        actor_name: actor.clone(),
        instance_key: INSTANCE.to_string(),
        idempotency_key: "k".to_string(),
    };
    let hash = orcher_core::actor::call_keys::request_hash(OPERATION, b"1");
    for _ in 0..20 {
        let (on_a, on_b) = (
            format!("a.{}", Uuid::new_v4()),
            format!("b.{}", Uuid::new_v4()),
        );
        let (x, y) = tokio::join!(
            a.claim(key.clone(), &hash, &on_a, "ea"),
            b.claim(key.clone(), &hash, &on_b, "eb"),
        );
        let (x, y) = (x.expect("claim on a"), y.expect("claim on b"));
        let new = [&x, &y]
            .iter()
            .filter(|claim| matches!(claim, Claim::New(_)))
            .count();
        assert_eq!(new, 1, "{x:?} and {y:?}");
        let waiting = match (&x, &y) {
            (Claim::Same(row), _) | (_, Claim::Same(row)) => row.clone(),
            _ => unreachable!(),
        };
        // The one that runs is alive, so the other waits for it.
        assert_eq!(
            a.wait(&key, waiting, Duration::from_millis(100)).await,
            Waited::TimedOut
        );
        drop((x, y));
        // Let go, as a call that never ran.
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    sqlx::query("DELETE FROM actor_call_keys WHERE actor_name = $1")
        .bind(&actor)
        .execute(&pool)
        .await
        .unwrap();
}

/// An answer kept past the window is swept, and the key then runs a new
/// call.
#[tokio::test]
#[ignore]
async fn an_answer_past_the_window_is_swept_and_the_key_runs_again() {
    let engine = Engine::with_window(Duration::from_secs(1)).await;
    let org = engine.organization;
    let first = engine.invoke(org, "deposit-6", b"100", 0);
    let taken = engine.poll(org, Duration::from_secs(5)).await;
    engine
        .complete(org, &taken[0].operation_id, Ok(b"once"))
        .await;
    first.await.unwrap().expect("first");
    tokio::time::sleep(Duration::from_millis(1_200)).await;

    assert!(engine.keys.sweep().await.expect("sweep") >= 1);
    assert_eq!(engine.rows().await, 0);
    let again = engine.invoke(org, "deposit-6", b"100", 0);
    let taken = engine.poll(org, Duration::from_secs(5)).await;
    assert_eq!(taken.len(), 1, "the key's new call did not run");
    engine
        .complete(org, &taken[0].operation_id, Ok(b"twice"))
        .await;
    assert_eq!(again.await.unwrap().expect("again").result, b"twice");
    engine.clean().await;
}

/// A call that runs past the window is still the key's: its record expires
/// only once it has ended, so a repeat made then joins it.
#[tokio::test]
#[ignore]
async fn a_call_running_past_the_window_keeps_its_key() {
    let engine = Engine::with_window(Duration::from_secs(1)).await;
    let org = engine.organization;
    let first = engine.invoke(org, "deposit-7", b"100", 0);
    let taken = engine.poll(org, Duration::from_secs(5)).await;
    assert_eq!(taken.len(), 1);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    engine.keys.sweep().await.expect("sweep");
    let repeat = engine.invoke(org, "deposit-7", b"100", 0);
    assert!(
        engine
            .poll(org, Duration::from_millis(500))
            .await
            .is_empty(),
        "the repeat was handed out while the first ran"
    );
    engine
        .complete(org, &taken[0].operation_id, Ok(b"once"))
        .await;
    assert_eq!(first.await.unwrap().expect("first").result, b"once");
    assert_eq!(repeat.await.unwrap().expect("repeat").result, b"once");
    engine.clean().await;
}

/// An engine restarted under the same node id ends the calls its earlier
/// start left running as unknown, so a repeat is refused at once rather
/// than waiting for an answer that cannot come.
#[tokio::test]
#[ignore]
async fn a_restart_under_the_same_node_id_ends_what_the_earlier_start_left() {
    let engine = Engine::new().await;
    let org = engine.organization;
    let hash = orcher_core::actor::call_keys::request_hash(OPERATION, b"100");
    sqlx::query(
        "INSERT INTO actor_call_keys (organization_id, namespace, actor_name, instance_key, \
         idempotency_key, request_hash, operation_id, execution_id, admitted_by, \
         admitted_start) \
         VALUES ($1, 'default', $2, $3, 'deposit-8', $4, 'old.1', 'e1', $5, 'before')",
    )
    .bind(org)
    .bind(&engine.actor)
    .bind(INSTANCE)
    .bind(&hash)
    .bind(&engine.node)
    .execute(&engine.pool)
    .await
    .expect("a call an earlier start of this engine admitted");

    // A repeat served by this start, before it settled, is refused at once.
    let started = std::time::Instant::now();
    let refused = engine
        .invoke(org, "deposit-8", b"100", 0)
        .await
        .unwrap()
        .expect_err("a repeat of a call of an earlier start");
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(marker(&refused).as_deref(), Some(OUTCOME_UNKNOWN));

    // Settling ends such calls too, whoever waits.
    sqlx::query(
        "UPDATE actor_call_keys SET state = 'running', ended_at = NULL, expires_at = NULL \
         WHERE actor_name = $1",
    )
    .bind(&engine.actor)
    .execute(&engine.pool)
    .await
    .unwrap();
    assert!(engine.keys.settle().await.expect("settle") >= 1);
    let state: String =
        sqlx::query_scalar("SELECT state FROM actor_call_keys WHERE actor_name = $1")
            .bind(&engine.actor)
            .fetch_one(&engine.pool)
            .await
            .unwrap();
    assert_eq!(state, "unknown");
    engine.clean().await;
}

/// A running call of this start whose record it no longer holds, as when
/// its end could not be written, is ended as unknown by the settle; one it
/// holds is left alone.
#[tokio::test]
#[ignore]
async fn a_call_whose_end_was_not_written_is_settled_as_unknown() {
    let engine = Engine::new().await;
    let org = engine.organization;
    let running = engine.invoke(org, "deposit-9", b"100", 0);
    let taken = engine.poll(org, Duration::from_secs(5)).await;
    assert_eq!(taken.len(), 1);
    // Held and running, though admitted long ago: left alone.
    sqlx::query(
        "UPDATE actor_call_keys SET created_at = NOW() - INTERVAL '1 minute' \
         WHERE actor_name = $1",
    )
    .bind(&engine.actor)
    .execute(&engine.pool)
    .await
    .unwrap();
    assert_eq!(engine.keys.settle().await.expect("settle"), 0);
    engine
        .complete(org, &taken[0].operation_id, Ok(b"once"))
        .await;
    running.await.unwrap().expect("first");

    // A record of this start that it does not hold.
    let hash = orcher_core::actor::call_keys::request_hash(OPERATION, b"100");
    let start: String =
        sqlx::query_scalar("SELECT admitted_start FROM actor_call_keys WHERE actor_name = $1")
            .bind(&engine.actor)
            .fetch_one(&engine.pool)
            .await
            .unwrap();
    sqlx::query(
        "INSERT INTO actor_call_keys (organization_id, namespace, actor_name, instance_key, \
         idempotency_key, request_hash, operation_id, execution_id, admitted_by, \
         admitted_start, created_at) \
         VALUES ($1, 'default', $2, $3, 'deposit-10', $4, 'unheld.1', 'e1', $6, $5, \
                 NOW() - INTERVAL '1 minute')",
    )
    .bind(org)
    .bind(&engine.actor)
    .bind(INSTANCE)
    .bind(&hash)
    .bind(&start)
    .bind(&engine.node)
    .execute(&engine.pool)
    .await
    .unwrap();
    assert_eq!(engine.keys.settle().await.expect("settle"), 1);
    let refused = engine
        .invoke(org, "deposit-10", b"100", 0)
        .await
        .unwrap()
        .expect_err("a repeat of a call whose end was lost");
    assert_eq!(marker(&refused).as_deref(), Some(OUTCOME_UNKNOWN));
    engine.clean().await;
}

/// A call another engine took for lost while it ran still gets its answer
/// kept when it ends: repeats get what happened.
#[tokio::test]
#[ignore]
async fn the_answer_of_a_call_taken_for_lost_is_kept() {
    let engine = Engine::new().await;
    let org = engine.organization;
    let first = engine.invoke(org, "deposit-11", b"100", 0);
    let taken = engine.poll(org, Duration::from_secs(5)).await;
    assert_eq!(taken.len(), 1);
    sqlx::query("UPDATE actor_call_keys SET state = 'unknown' WHERE actor_name = $1")
        .bind(&engine.actor)
        .execute(&engine.pool)
        .await
        .unwrap();
    engine
        .complete(org, &taken[0].operation_id, Ok(b"once"))
        .await;
    assert_eq!(first.await.unwrap().expect("first").result, b"once");
    let repeat = engine
        .invoke(org, "deposit-11", b"100", 0)
        .await
        .unwrap()
        .expect("the kept answer");
    assert_eq!(repeat.result, b"once");
    engine.clean().await;
}

/// Repeats waiting for a call each hold a place in the organization's
/// allowance: past it they are refused, as calls would be.
#[tokio::test]
#[ignore]
async fn waiting_repeats_count_toward_the_organizations_limit() {
    let engine = Engine::build(
        orcher_core::actor::call_keys::DEFAULT_WINDOW,
        ActorRouter::new().with_operation_limits(5, 1 << 20),
    )
    .await;
    let org = engine.organization;
    let first = engine.invoke(org, "deposit-12", b"100", 0);
    let taken = engine.poll(org, Duration::from_secs(5)).await;
    assert_eq!(taken.len(), 1);
    let waiting: Vec<_> = (0..4)
        .map(|_| engine.invoke(org, "deposit-12", b"100", 0))
        .collect();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let refused = engine
        .invoke(org, "deposit-12", b"100", 0)
        .await
        .unwrap()
        .expect_err("a repeat past the limit");
    assert_eq!(refused.code(), Code::ResourceExhausted);
    engine
        .complete(org, &taken[0].operation_id, Ok(b"once"))
        .await;
    first.await.unwrap().expect("first");
    for repeat in waiting {
        assert_eq!(repeat.await.unwrap().expect("repeat").result, b"once");
    }
    engine.clean().await;
}

/// A handler's error with a NUL character is kept, as text Postgres can
/// keep, and a NUL in the instance key is refused before anything is
/// recorded.
#[tokio::test]
#[ignore]
async fn nul_characters_in_an_error_or_an_instance_key() {
    let engine = Engine::new().await;
    let org = engine.organization;
    let first = engine.invoke(org, "deposit-13", b"100", 0);
    let taken = engine.poll(org, Duration::from_secs(5)).await;
    engine
        .complete(org, &taken[0].operation_id, Err("no\0funds"))
        .await;
    first.await.unwrap().expect("first");
    let repeat = engine
        .invoke(org, "deposit-13", b"100", 0)
        .await
        .unwrap()
        .expect("the kept error");
    assert_eq!(repeat.status, ExecutionStatus::Error as i32);
    assert!(
        repeat.error_message.contains("no\u{FFFD}funds"),
        "{}",
        repeat.error_message
    );

    let refused = engine
        .invoke_on("account\0x", org, "deposit-14", b"100", 0)
        .await
        .unwrap()
        .expect_err("a NUL in the instance key");
    assert_eq!(refused.code(), Code::InvalidArgument);
    engine.clean().await;
}

/// A call no worker took by the completion timeout is withdrawn, never ran,
/// and lets its key go; one a worker took and never answered is unknown.
#[tokio::test]
#[ignore]
async fn at_the_completion_timeout_a_withdrawn_call_lets_its_key_go() {
    let engine = Engine::build(
        orcher_core::actor::call_keys::DEFAULT_WINDOW,
        ActorRouter::new().with_completion_timeout(Duration::from_millis(500)),
    )
    .await;
    let org = engine.organization;
    let untaken = engine.invoke(org, "deposit-15", b"100", 0);
    let _ = untaken.await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(engine.rows().await, 0, "a call that never ran kept its key");

    let taken_call = engine.invoke(org, "deposit-16", b"100", 0);
    let taken = engine.poll(org, Duration::from_secs(5)).await;
    assert_eq!(taken.len(), 1);
    let _ = taken_call.await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let refused = engine
        .invoke(org, "deposit-16", b"100", 0)
        .await
        .unwrap()
        .expect_err("a repeat of a call taken and never answered");
    assert_eq!(marker(&refused).as_deref(), Some(OUTCOME_UNKNOWN));
    engine.clean().await;
}

/// A sweep deletes every expired record, not only a batch.
#[tokio::test]
#[ignore]
async fn a_sweep_deletes_every_expired_record() {
    let engine = Engine::new().await;
    sqlx::query(
        "INSERT INTO actor_call_keys (organization_id, namespace, actor_name, instance_key, \
         idempotency_key, request_hash, operation_id, execution_id, admitted_by, \
         admitted_start, state, ended_at, expires_at) \
         SELECT $1, 'default', $2, 'i', 'k' || n, '\\x00', 'o' || n, 'e', 'x', 's', \
                'answered', NOW(), NOW() - INTERVAL '1 second' \
         FROM generate_series(1, 2500) AS n",
    )
    .bind(engine.organization)
    .bind(&engine.actor)
    .execute(&engine.pool)
    .await
    .unwrap();
    assert!(engine.keys.sweep().await.expect("sweep") >= 2500);
    assert_eq!(engine.rows().await, 0);
}

/// A worker's completion cut off while the answer is being written: the
/// answer is still kept and the first caller still gets it.
#[tokio::test]
#[ignore]
async fn a_completion_cut_off_while_the_answer_is_written_still_answers() {
    let engine = Engine::new().await;
    let org = engine.organization;
    let first = engine.invoke(org, "deposit-17", b"100", 0);
    let taken = engine.poll(org, Duration::from_secs(5)).await;
    assert_eq!(taken.len(), 1);

    // The table is locked, so the answer waits on the database.
    let mut lock = engine.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE actor_call_keys IN EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await
        .unwrap();
    let completing = {
        let service = engine.service.clone();
        let request = engine.request(
            CompleteActorOperationRequest {
                operation_id: taken[0].operation_id.clone(),
                status: ExecutionStatus::Success as i32,
                result: b"once".to_vec(),
                ..Default::default()
            },
            org,
        );
        tokio::spawn(async move { service.complete_actor_operation(request).await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    completing.abort();
    let _ = completing.await;
    lock.commit().await.unwrap();

    let answer = tokio::time::timeout(Duration::from_secs(5), first)
        .await
        .expect("the first caller got no answer")
        .unwrap()
        .expect("first");
    assert_eq!(answer.result, b"once");
    let repeat = engine
        .invoke(org, "deposit-17", b"100", 2_000)
        .await
        .unwrap()
        .expect("the kept answer");
    assert_eq!(repeat.result, b"once");
    engine.clean().await;
}

/// A caller that hangs up while its key is being recorded leaves the key
/// free: a repeat runs.
#[tokio::test]
#[ignore]
async fn a_caller_hanging_up_while_its_key_is_recorded_leaves_it_free() {
    let engine = Engine::new().await;
    let org = engine.organization;
    let mut lock = engine.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE actor_call_keys IN EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await
        .unwrap();
    let hung_up = engine.invoke(org, "deposit-18", b"100", 0);
    tokio::time::sleep(Duration::from_millis(300)).await;
    hung_up.abort();
    let _ = hung_up.await;
    lock.commit().await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        engine.rows().await,
        0,
        "the key of a call that never ran stayed"
    );

    let again = engine.invoke(org, "deposit-18", b"100", 0);
    let taken = engine.poll(org, Duration::from_secs(5)).await;
    assert_eq!(taken.len(), 1, "the repeat did not run");
    engine
        .complete(org, &taken[0].operation_id, Ok(b"once"))
        .await;
    assert_eq!(again.await.unwrap().expect("again").result, b"once");
    // Nothing of the hung-up call is left held: settling ends nothing.
    assert_eq!(engine.keys.settle().await.expect("settle"), 0);
    engine.clean().await;
}
