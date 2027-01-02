//! Actor operation routing and dispatch.
//!
//! Implements fair readers–writer scheduling per actor key:
//!
//! - **Exclusive** operations (the default) run strictly one at a time per
//!   actor key — single-writer semantics.
//! - **Shared** operations may run concurrently with other shared operations
//!   on the same key, up to [`MAX_SHARED_IN_FLIGHT`].
//! - An exclusive operation acts as a **barrier**: when one arrives, admission
//!   to the current shared batch closes, the batch drains, the exclusive
//!   operation runs alone, and only then does the queue continue. Shared
//!   operations that arrive while an exclusive is waiting queue *behind* it,
//!   so a continuous stream of reads can never starve a write.
//! - Operations on *different* keys are always independent.
//!
//! The effective mode of an operation is resolved from worker handler
//! registrations (`ServiceRegistry::resolve_operation_mode`) — callers cannot
//! request a mode.

use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use orcher_common::OrcherResult;
use orcher_proto::orcher::v1::{ActorOperation, ExecutionStatus, OperationMode};
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, Mutex};

use orcher_storage::repositories::domains::actor::DEFAULT_NAMESPACE;

use super::allowance::{operation_bytes, OperationAllowance, Place};
use super::poll_connections::ActorPollConnections;
use super::ready_operations::{Handlers, InMemoryReadyOperations, Poll, ReadyOperations, Taken};
use tokio::task::JoinSet;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use crate::actor::call_keys::KeyedCall;
use orcher_storage::repositories::domains::actor::StoredAnswer;

/// How long the dispatcher waits for a polled operation to be completed by a
/// worker before failing it and unblocking the key. Without this backstop, a
/// worker that polls an operation and then dies would wedge its actor key
/// forever.
const DEFAULT_COMPLETION_TIMEOUT: Duration = Duration::from_secs(300);

/// How long a per-key dispatcher lingers idle before shutting down and
/// removing its queue.
const IDLE_QUEUE_TTL: Duration = Duration::from_secs(60);

/// How many key queues an organization may keep open while they are empty,
/// for the next call to its keys. Past this its queues end as soon as they
/// empty.
const LINGERING_QUEUES_PER_ORGANIZATION: usize = 1_000;

/// The longest actor name, key or operation name a call may give, in bytes.
pub const MAX_NAME_BYTES: usize = 1024;

/// Maximum shared operations in flight concurrently for a single actor key.
/// Acts as backpressure so one hot key cannot flood the work queue.
const MAX_SHARED_IN_FLIGHT: usize = 32;

/// Attempts to enqueue an operation before giving up. An attempt can fail
/// only when it races a dispatcher shutting down its queue, in which case the
/// stale queue is dropped and the send is retried against a fresh one.
const ENQUEUE_ATTEMPTS: usize = 3;

/// Pending operation in the per-key queue
#[derive(Debug)]
struct PendingOperation {
    /// Unique operation ID
    operation_id: String,

    /// Actor type name
    actor_name: String,

    /// Actor instance key
    key: String,

    /// Operation name
    operation: String,

    /// Serialized payload
    payload: Vec<u8>,

    /// Operation mode
    mode: OperationMode,

    /// Execution ID for tracing
    execution_id: String,

    /// Request metadata
    metadata: HashMap<String, String>,

    /// The organization that invoked the operation, if the caller declared one
    organization_id: Option<Uuid>,

    /// The namespace the actor instance is in
    namespace: String,

    /// Its dispatch priority; higher first
    priority: u32,

    /// Channel to send result back to client
    response_tx: Responder,
}

/// Where an operation's answer goes, with the operation's place in its
/// organization's allowance: the place is given back when this is dropped,
/// which is when the answer is sent or nobody can send it any more.
///
/// A call made with an idempotency key has its record ended with the
/// answer: kept with it, recorded as unknown, or let go if the call never
/// ran. Dropped unanswered, the record is let go if the call was never
/// offered to workers, and ended as unknown if it was.
#[derive(Debug)]
struct Responder {
    tx: oneshot::Sender<OrcherResult<Vec<u8>>>,
    _place: Place,
    keyed: Option<KeyedCall>,
}

impl Responder {
    /// Answer with the operation's own outcome, a worker's result or its
    /// handler's error, which a repeat of a keyed call gets too. Whether
    /// the caller still waited.
    async fn answer(self, answer: OrcherResult<Vec<u8>>) -> bool {
        self.end(Ending::Answered, Some(answer)).await
    }

    /// Answer a call that never reached a worker: a repeat runs it.
    async fn not_run(self, answer: OrcherResult<Vec<u8>>) -> bool {
        self.end(Ending::NotRun, Some(answer)).await
    }

    /// Answer a call that may have run, in part or whole, and whose answer
    /// is lost: a repeat of a keyed call is refused.
    async fn unknown(self, answer: OrcherResult<Vec<u8>>) -> bool {
        self.end(Ending::Unknown, Some(answer)).await
    }

    /// End the call as `ending`, its record first, then answering its
    /// caller with `answer`, if any. Done on a task of its own, which only
    /// is waited for here: whoever waits for this (a worker's completion, a
    /// caller giving up) may stop waiting at any moment, and the record
    /// and the answer must not be lost with it. Whether the caller still
    /// waited.
    async fn end(mut self, ending: Ending, answer: Option<OrcherResult<Vec<u8>>>) -> bool {
        let Some(keyed) = self.keyed.take() else {
            return match answer {
                Some(answer) => self.tx.send(answer).is_ok(),
                None => false,
            };
        };
        let ended = tokio::spawn(async move {
            match (ending, &answer) {
                (Ending::Answered, Some(outcome)) => keyed.answered(stored_answer(outcome)).await,
                (Ending::NotRun, _) => keyed.not_run().await,
                _ => keyed.unknown().await,
            }
            match answer {
                Some(answer) => self.tx.send(answer).is_ok(),
                None => false,
            }
        });
        ended.await.unwrap_or(false)
    }

    /// The call is about to be offered to workers: from now on it may run.
    fn offered(&mut self) {
        if let Some(keyed) = &mut self.keyed {
            keyed.offered();
        }
    }

    /// The call never ran, and its caller no longer waits: a repeat runs
    /// it.
    async fn not_run_unanswered(self) {
        self.end(Ending::NotRun, None).await;
    }

    /// Answer a call withdrawn from the workers, which never ran if
    /// `withdrawn`, and may have otherwise.
    async fn withdrawn(self, withdrawn: bool, answer: OrcherResult<Vec<u8>>) -> bool {
        if withdrawn {
            self.not_run(answer).await
        } else {
            self.unknown(answer).await
        }
    }

    fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }
}

/// How a call whose [`Responder`] answers it ended.
#[derive(Debug, Clone, Copy)]
enum Ending {
    /// With its own outcome.
    Answered,
    /// Without running.
    NotRun,
    /// Perhaps having run, with its answer lost.
    Unknown,
}

/// `answer` as the response a caller gets for it, and a repeat of a keyed
/// call with it: see the actor service's `invoke_operation`.
fn stored_answer(answer: &OrcherResult<Vec<u8>>) -> StoredAnswer {
    match answer {
        Ok(result) => StoredAnswer {
            status: ExecutionStatus::Success as i32,
            result: result.clone(),
            error_message: String::new(),
            error_code: String::new(),
        },
        Err(e) => StoredAnswer {
            status: ExecutionStatus::Error as i32,
            result: Vec::new(),
            error_message: e.to_string(),
            error_code: EXECUTION_ERROR.to_string(),
        },
    }
}

/// The code of a response whose operation's handler failed.
pub const EXECUTION_ERROR: &str = "EXECUTION_ERROR";

/// Completed operation result
pub struct OperationResult {
    /// Serialized result
    pub result: Vec<u8>,

    /// Execution status
    pub status: ExecutionStatus,

    /// Error message (if failed)
    pub error_message: String,

    /// Error code (if failed)
    pub error_code: String,

    /// Execution duration
    pub duration_ms: u64,
}

/// Bookkeeping for an operation that has been dispatched to the work queue
/// and not yet completed.
///
/// `done_tx` is dropped (or fired) exactly when this entry leaves
/// `pending_results`, so the dispatcher can treat *any* resolution of the
/// paired receiver as "this operation finished".
#[derive(Debug)]
struct PendingEntry {
    /// Channel that answers the waiting client.
    response_tx: Responder,

    /// Completion signal for the per-key dispatcher.
    done_tx: oneshot::Sender<()>,

    /// The organization that invoked the operation. Only a caller from it may
    /// answer the operation.
    organization_id: Option<Uuid>,

    /// The namespace the instance is in.
    namespace: String,

    /// The actor type the operation runs on.
    actor_name: String,

    /// The instance's key.
    key: String,

    /// Whether the operation holds its instance alone. Only such an operation
    /// may append to the instance's streams.
    exclusive: bool,

    /// What its stream appends and its end take turns on.
    gate: Arc<OperationGate>,

    /// The operation as it was offered, to offer it again when its worker
    /// hands it back.
    operation: ActorOperation,

    /// Whether its worker has begun on it, which a hand-back must not undo;
    /// see [`Handout`].
    handout: Arc<AtomicU8>,
}

/// Why a state write to an actor instance is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateWriteRefusal {
    /// Shared operations are running on the instance, and the write names no
    /// operation.
    SharedWindow,
    /// The write names a shared operation, which only reads.
    SharedOperation,
    /// The write names an operation this engine is not running on the
    /// instance: one admitted by another engine (one that owned the instance
    /// before it moved here), one that has finished, or one of another
    /// instance.
    NotAdmitted,
}

/// Where an operation handed to a worker is, as [`PendingEntry::handout`]
/// holds it: handed out and not begun on, begun on (it has read or written
/// its instance's state, or appended to its streams), or being handed back.
struct Handout;

impl Handout {
    const HANDED: u8 = 0;
    const BEGUN: u8 = 1;
    const HANDING_BACK: u8 = 2;
}

/// Why an operation could not be handed back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandBackRefusal {
    /// This engine has no running operation by that id for the caller: it
    /// has ended, or another engine admitted it, or it never existed.
    NotRunning,
    /// Its worker has begun on it: it read or wrote its instance's state, or
    /// appended to its streams. It is to be completed instead.
    Begun,
}

/// What an operation's stream appends and its end take turns on, so that once
/// the operation has ended no append of it is still being stored: an append
/// holds the gate open while it stores its chunks, and ending the operation
/// waits for those appends and then shuts the gate.
#[derive(Debug)]
pub struct OperationGate {
    open: tokio::sync::RwLock<bool>,
    ended: tokio::sync::Notify,
}

impl OperationGate {
    fn new() -> Self {
        Self {
            open: tokio::sync::RwLock::new(true),
            ended: tokio::sync::Notify::new(),
        }
    }

    /// Hold the gate open while an append is stored. None once the operation
    /// has ended.
    pub async fn hold(&self) -> Option<tokio::sync::RwLockReadGuard<'_, bool>> {
        let open = self.open.read().await;
        (*open).then_some(open)
    }

    /// Whether the operation has ended. Once it has, every append it made is
    /// committed.
    pub async fn has_ended(&self) -> bool {
        !*self.open.read().await
    }

    /// Wakes once the operation ends. Enable it before
    /// [`has_ended`](Self::has_ended), so an end in between still wakes it.
    pub fn ended(&self) -> tokio::sync::futures::Notified<'_> {
        self.ended.notified()
    }

    /// End the operation: wait for its appends being stored, then refuse any
    /// more.
    async fn end(&self) {
        *self.open.write().await = false;
        self.ended.notify_waiters();
    }
}

/// The instance an operation that may append to its streams runs on.
#[derive(Debug, Clone)]
pub struct StreamWriterGrant {
    /// The instance's organization.
    pub organization_id: Option<Uuid>,
    /// The instance's namespace.
    pub namespace: String,
    /// The actor type.
    pub actor_name: String,
    /// The instance's key.
    pub key: String,
    /// The operation's gate: hold it while storing the append.
    pub gate: Arc<OperationGate>,
}

/// Why an operation may not append to its instance's streams.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamWriterRefusal {
    /// This engine has no running operation by that id for the caller: it
    /// has ended, or another engine admitted it, or it never existed.
    NotRunning,
    /// The operation is shared: it runs alongside others on its instance, and
    /// only one that holds the instance alone may write to its streams.
    Shared,
}

/// Per-key queue handle
#[derive(Debug, Clone)]
struct KeyQueue {
    /// Channel for sending operations to the key dispatcher
    tx: mpsc::UnboundedSender<PendingOperation>,

    /// Number of operations currently queued or in flight for this key
    in_flight: Arc<Mutex<usize>>,

    /// Queue generation id, distinguishing successive queues for the same key
    /// so a dispatcher shutting down never removes its successor's entry.
    queue_id: u64,
}

/// The resource an operation failed for as its engine stopped
/// ([`ActorRouter::drain`]).
const STOPPING_ENGINE: &str = "stopping engine";

/// Refuse a namespace, actor name, key or operation name longer than
/// [`MAX_NAME_BYTES`]: each is kept in memory, and the key in a queue's map,
/// for as long as the operation lives.
/// One with a NUL character is refused too.
pub fn check_names(
    namespace: &str,
    actor_name: &str,
    key: &str,
    operation: &str,
) -> OrcherResult<()> {
    for (field, value) in [
        ("namespace", namespace),
        ("actor_name", actor_name),
        ("key", key),
        ("operation", operation),
    ] {
        if value.len() > MAX_NAME_BYTES {
            return Err(orcher_common::error::OrcherError::Validation {
                field: field.to_string(),
                message: format!("is {} bytes; at most {MAX_NAME_BYTES}", value.len()),
                rule: Some("max_length".to_string()),
            });
        }
        // Kept in text columns, which hold no NUL.
        if value.contains('\0') {
            return Err(orcher_common::error::OrcherError::Validation {
                field: field.to_string(),
                message: "may not contain a NUL character".to_string(),
                rule: Some("no_nul".to_string()),
            });
        }
    }
    Ok(())
}

/// What became of an operation its caller gave up: see
/// [`ActorRouter::give_up`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GivenUp {
    /// It never runs.
    NotRun,
    /// A worker has it and runs it to its end.
    Running,
    /// It had already ended, or was never here; its answer, if it has one,
    /// is on its way to the caller.
    Ended,
}

/// The error of an operation its engine stopped before it finished.
fn engine_stopped(operation_id: &str) -> orcher_common::error::OrcherError {
    orcher_common::error::OrcherError::ResourceExhausted {
        resource: STOPPING_ENGINE.to_string(),
        message: format!(
            "this engine stopped before actor operation {operation_id} finished; call again"
        ),
    }
}

/// Whether `error` is an operation failing because its engine stopped before
/// it finished: it may not have run, and may be called again elsewhere.
pub fn is_engine_stopping(error: &orcher_common::error::OrcherError) -> bool {
    matches!(
        error,
        orcher_common::error::OrcherError::ResourceExhausted { resource, .. }
            if resource == STOPPING_ENGINE
    )
}

/// Actor router: fair readers–writer scheduling per actor key, with a
/// polling dispatch model.
#[derive(Clone)]
pub struct ActorRouter {
    /// Per-key queues
    key_queues: Arc<DashMap<String, KeyQueue>>,

    /// How many key queues each organization has open.
    queues_of: Arc<DashMap<Option<Uuid>, usize>>,

    /// Where admitted operations wait for a worker
    ready: Arc<dyn ReadyOperations>,

    /// Dispatched-but-not-completed operations (operation_id -> entry)
    pending_results: Arc<DashMap<String, PendingEntry>>,
    /// Operations in a key's queue that its dispatcher has not reached yet.
    /// A dispatcher takes an operation out of here, under the entry's lock,
    /// only once it is in `pending_results` or will never run, so that
    /// [`give_up`](ActorRouter::give_up) always finds it in one of the two.
    undispatched: Arc<DashMap<String, ()>>,

    /// Count of shared operations currently in flight per actor key.
    /// Non-zero means the key is in a shared (read-only) window and state
    /// writes are rejected — see [`ActorRouter::state_writes_blocked`].
    shared_in_flight: Arc<DashMap<String, usize>>,

    /// Monotonic source for queue generation ids.
    queue_seq: Arc<AtomicU64>,

    /// How long to wait for a dispatched operation's completion.
    completion_timeout: Duration,

    /// The operation each running operation's execution id names, as the
    /// state calls name it.
    by_execution: Arc<DashMap<String, String>>,

    /// Set once this engine has begun to stop: it admits no operation, and
    /// waits only for those it already did.
    stopping: Arc<AtomicBool>,

    /// The operations each organization may have here at once.
    allowance: Arc<OperationAllowance>,
    /// The connections workers' polls come over, to tell when a worker that
    /// took operations here has gone.
    poll_connections: Arc<ActorPollConnections>,
    /// Held while which workers are connected here is written, so that two
    /// writes of one worker's changes never land out of order.
    connection_writes: Arc<tokio::sync::Mutex<()>>,
}

/// Takes an operation back out of `undispatched` unless it reached its key's
/// queue: an operation that was not queued is never dispatched, so nothing
/// else would.
struct NotQueued {
    undispatched: Arc<DashMap<String, ()>>,
    operation_id: Option<String>,
}

impl Drop for NotQueued {
    fn drop(&mut self) {
        if let Some(operation_id) = self.operation_id.take() {
            self.undispatched.remove(&operation_id);
        }
    }
}

impl ActorRouter {
    /// Create a new actor router
    pub fn new() -> Self {
        Self {
            key_queues: Arc::new(DashMap::new()),
            queues_of: Arc::new(DashMap::new()),
            ready: Arc::new(InMemoryReadyOperations::new()),
            pending_results: Arc::new(DashMap::new()),
            undispatched: Arc::new(DashMap::new()),
            shared_in_flight: Arc::new(DashMap::new()),
            queue_seq: Arc::new(AtomicU64::new(0)),
            completion_timeout: DEFAULT_COMPLETION_TIMEOUT,
            by_execution: Arc::new(DashMap::new()),
            stopping: Arc::new(AtomicBool::new(false)),
            allowance: Arc::new(OperationAllowance::default()),
            poll_connections: Arc::new(ActorPollConnections::new()),
            connection_writes: Arc::default(),
        }
    }

    /// Let each organization have at most `max_operations` operations, of
    /// at most `max_bytes` bytes in all, waiting or running here at once.
    pub fn with_operation_limits(mut self, max_operations: usize, max_bytes: usize) -> Self {
        self.allowance = Arc::new(OperationAllowance::new(max_operations, max_bytes));
        self
    }

    /// The operations each organization may have here at once. A call
    /// relayed to another engine holds a place here while it waits.
    pub fn allowance(&self) -> &Arc<OperationAllowance> {
        &self.allowance
    }

    /// The connections workers' actor polls come over. The server reports
    /// each connection closing to it; a poll notes its connection there.
    pub fn poll_connections(&self) -> Arc<ActorPollConnections> {
        self.poll_connections.clone()
    }

    /// Write, for the other engines, which workers' first connection here
    /// opened and whose last closed since the last write; with `all`, also
    /// every worker connected here now, so that a record removed since is
    /// written again. The list is read after the changes are taken: a
    /// connection that closes after this is a change for the next write.
    pub async fn record_poll_connections(&self, all: bool) -> OrcherResult<()> {
        let _writing = self.connection_writes.lock().await;
        let (opened, closed) = self.poll_connections.take_connection_changes();
        let written = if all {
            let mut connected = self.poll_connections.connected();
            connected.extend(opened.iter().cloned());
            connected
        } else {
            opened.clone()
        };
        if !all && written.is_empty() && closed.is_empty() {
            return Ok(());
        }
        if let Err(e) = self.ready.record_connections(&written, &closed).await {
            self.poll_connections
                .restore_connection_changes(opened, closed);
            return Err(e);
        }
        Ok(())
    }

    /// Record as gone each worker whose every connection here closed at
    /// least `grace` ago and has not polled here since: the operations this
    /// engine's polls took for it will get no answer, and the engine waiting
    /// for each fails it at its next [`fail_lost`](Self::fail_lost). Returns
    /// how many operations were so recorded.
    ///
    /// A worker heard from within `quiet` is not recorded: a live worker
    /// whose connection here closed and that went on through another engine
    /// heartbeats there within that time, `quiet` being counted for the
    /// default heartbeat interval and moved for its own
    /// ([`quiet_wait`](crate::actor::service_registry::quiet_wait)). One is
    /// asked about again at every call until it has been disconnected for
    /// the longest such time.
    pub async fn mark_gone_workers(&self, grace: Duration, quiet: Duration) -> u64 {
        let mut marked = 0;
        let longest = crate::actor::service_registry::quiet_wait(
            quiet,
            Some(*crate::actor::service_registry::HEARTBEAT_INTERVALS.end()),
        );
        for (taker, since) in self.poll_connections.gone(grace, longest + grace) {
            marked += self.ready.mark_gone(&taker, since, quiet).await;
        }
        marked
    }

    /// Offer admitted operations to workers through `ready` rather than this
    /// engine's memory.
    pub fn with_ready_operations(mut self, ready: Arc<dyn ReadyOperations>) -> Self {
        self.ready = ready;
        self
    }

    /// Override the completion timeout (primarily for tests).
    pub fn with_completion_timeout(mut self, timeout: Duration) -> Self {
        self.completion_timeout = timeout;
        self
    }

    /// How long a dispatched operation may wait for its completion.
    pub fn completion_timeout(&self) -> Duration {
        self.completion_timeout
    }

    /// The name of an actor instance of one organization and namespace: what
    /// its queue is kept under, and what places it on a node of a cluster.
    pub fn instance_key(
        organization_id: Option<Uuid>,
        namespace: &str,
        actor_name: &str,
        key: &str,
    ) -> String {
        Self::build_tenant_actor_key(organization_id, namespace, actor_name, key)
    }

    /// The queue key for an actor instance of one organization.
    ///
    /// Two organizations may use the same actor name and key; they are
    /// different instances. Sharing a queue made one wait on the other: an
    /// exclusive operation for an organization with no worker online, which
    /// only its own workers may now take, held the key until it timed out.
    ///
    /// Two namespaces are kept apart the same way. The default namespace's
    /// keys are those every instance had before namespaces kept actors apart,
    /// so its instances stay where they were placed.
    fn build_tenant_actor_key(
        organization_id: Option<Uuid>,
        namespace: &str,
        actor_name: &str,
        key: &str,
    ) -> String {
        let organization = organization_id
            .map(|organization_id| format!("{organization_id}/"))
            .unwrap_or_default();
        let namespace = if namespace == DEFAULT_NAMESPACE {
            String::new()
        } else {
            format!("ns:{namespace}/")
        };
        format!("{organization}{namespace}{actor_name}:{key}")
    }

    /// A new operation's id, as [`invoke_operation_for`] would choose it.
    ///
    /// [`invoke_operation_for`]: Self::invoke_operation_for
    pub fn new_operation_id(&self) -> String {
        self.ready.new_operation_id()
    }

    /// Invoke an operation (called by client via InvokeOperation RPC)
    ///
    /// Queues the operation under fair readers–writer scheduling for its key.
    /// The operation will be picked up by a worker via polling.
    pub async fn invoke_operation(
        &self,
        actor_name: String,
        key: String,
        operation: String,
        payload: Vec<u8>,
        mode: OperationMode,
        execution_id: String,
        metadata: HashMap<String, String>,
    ) -> OrcherResult<(String, oneshot::Receiver<OrcherResult<Vec<u8>>>)> {
        self.invoke_operation_for(
            None,
            DEFAULT_NAMESPACE,
            actor_name,
            key,
            operation,
            payload,
            mode,
            execution_id,
            metadata,
            0,
            None,
        )
        .await
    }

    /// [`invoke_operation`](Self::invoke_operation) on behalf of an
    /// organization, on an instance in `namespace`. The operation is then
    /// dispatched only to that organization's workers in that namespace, and
    /// only the organization's may complete it.
    #[allow(clippy::too_many_arguments)]
    pub async fn invoke_operation_for(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        actor_name: String,
        key: String,
        operation: String,
        payload: Vec<u8>,
        mode: OperationMode,
        execution_id: String,
        metadata: HashMap<String, String>,
        priority: u32,
        keyed: Option<KeyedCall>,
    ) -> OrcherResult<(String, oneshot::Receiver<OrcherResult<Vec<u8>>>)> {
        debug!(
            "Invoking operation: actor={}, key={}, operation={}, mode={:?}, execution_id={}",
            actor_name, key, operation, mode, execution_id
        );

        check_names(namespace, &actor_name, &key, &operation)?;
        // Counted before it is stored anywhere, so that an organization at
        // its limit stores nothing.
        let place = self.allowance.take(
            organization_id,
            operation_bytes(
                &payload,
                &metadata,
                &[namespace, &actor_name, &key, &operation],
            ),
        )?;
        // A keyed call was recorded under its operation id before it came.
        let operation_id = match &keyed {
            Some(keyed) => keyed.operation_id().to_string(),
            None => self.ready.new_operation_id(),
        };
        let (tx, response_rx) = oneshot::channel();
        let response_tx = Responder {
            tx,
            _place: place,
            keyed,
        };

        let pending_op = PendingOperation {
            operation_id: operation_id.clone(),
            actor_name,
            key,
            operation,
            payload,
            mode,
            execution_id,
            metadata,
            organization_id,
            namespace: namespace.to_string(),
            priority,
            response_tx,
        };

        // Until the operation is in its key's queue, whose dispatcher then
        // takes it out of `undispatched`, this call does: also when the call
        // ends before that, its operation having been dropped with it.
        self.undispatched.insert(operation_id.clone(), ());
        let mut not_queued = NotQueued {
            undispatched: self.undispatched.clone(),
            operation_id: Some(operation_id.clone()),
        };
        self.enqueue(pending_op).await?;
        not_queued.operation_id = None;

        Ok((operation_id, response_rx))
    }

    /// Enqueue an operation onto its key's queue, retrying if the send races
    /// a dispatcher shutting the queue down.
    async fn enqueue(&self, mut op: PendingOperation) -> OrcherResult<()> {
        let actor_key = Self::build_tenant_actor_key(
            op.organization_id,
            &op.namespace,
            &op.actor_name,
            &op.key,
        );

        for attempt in 0..ENQUEUE_ATTEMPTS {
            let queue = self.get_or_create_queue(&actor_key, op.organization_id);

            // Increment before send so an idle-check never observes a queued
            // operation with a zero in-flight count.
            {
                let mut in_flight = queue.in_flight.lock().await;
                *in_flight += 1;
            }

            match queue.tx.send(op) {
                Ok(()) => {
                    debug!(
                        "Operation queued: actor_key={}, queue_id={}, attempt={}",
                        actor_key, queue.queue_id, attempt
                    );
                    return Ok(());
                }
                Err(mpsc::error::SendError(returned)) => {
                    // The dispatcher for this queue generation is shutting
                    // down. Undo our accounting, drop the stale entry (guarded
                    // by generation id), and retry against a fresh queue.
                    op = returned;
                    {
                        let mut in_flight = queue.in_flight.lock().await;
                        *in_flight = in_flight.saturating_sub(1);
                    }
                    self.key_queues
                        .remove_if(&actor_key, |_, q| q.queue_id == queue.queue_id);
                    debug!(
                        "Queue closed during enqueue, retrying: actor_key={}, queue_id={}",
                        actor_key, queue.queue_id
                    );
                }
            }
        }

        error!(
            "Failed to enqueue operation after {} attempts: actor_key={}",
            ENQUEUE_ATTEMPTS, actor_key
        );
        Err(orcher_common::error::OrcherError::internal(format!(
            "Failed to queue operation for actor key {}",
            actor_key
        )))
    }

    /// Poll for operations to execute (called by worker via PollActorOperation RPC)
    ///
    /// This is a long-poll that blocks until work is available or timeout.
    ///
    /// A worker is handed only operations it registered a handler for,
    /// `handlers`: dispatch is otherwise a single queue, so without the filter
    /// a worker would be handed an operation for an actor it does not
    /// implement and reject it. Operations no polling worker can handle stay
    /// queued (and are failed by the dispatcher's completion timeout if no
    /// capable worker ever appears) rather than being misrouted. Matching
    /// preserves FIFO order.
    pub async fn poll_operations(
        &self,
        service_id: &str,
        max_operations: usize,
        timeout: Duration,
        handlers: &Handlers,
    ) -> OrcherResult<Vec<ActorOperation>> {
        self.poll_operations_for(
            None,
            DEFAULT_NAMESPACE,
            service_id,
            max_operations,
            timeout,
            handlers,
        )
        .await
    }

    /// [`poll_operations`](Self::poll_operations) for a worker of one
    /// organization in `namespace`, which is handed only that organization's
    /// operations invoked in that namespace.
    /// The queue is shared by every tenant, so without this a worker would be
    /// given another organization's payload and the invoker's answer would
    /// then be refused to it at completion.
    pub async fn poll_operations_for(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
        max_operations: usize,
        timeout: Duration,
        handlers: &Handlers,
    ) -> OrcherResult<Vec<ActorOperation>> {
        self.poll_operations_under(
            organization_id,
            namespace,
            service_id,
            max_operations,
            timeout,
            handlers,
            None,
        )
        .await
    }

    /// [`poll_operations_for`](Self::poll_operations_for) for a poll made
    /// under `registration`, which ends, handed nothing, once that is no
    /// longer the worker's current registration.
    ///
    /// The operations are taken apart from the caller, so a poll given up
    /// while they are taken (its client gone, the stream reset) loses none:
    /// what it is not handed goes back for another poll to take.
    #[allow(clippy::too_many_arguments)]
    pub async fn poll_operations_under(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        service_id: &str,
        max_operations: usize,
        timeout: Duration,
        handlers: &Handlers,
        registration: Option<Arc<dyn PollRegistration>>,
    ) -> OrcherResult<Vec<ActorOperation>> {
        debug!(
            "Worker polling for operations: service_id={}, max_operations={}, timeout={:?}",
            service_id, max_operations, timeout
        );
        let mut handoff = Handoff::new(registration, self.stopping.clone());
        handoff.service_id = service_id.to_string();
        let handoff = Arc::new(handoff);
        let _given_up = PutBackIfGivenUp {
            handoff: handoff.clone(),
            ready: self.ready.clone(),
        };
        let ready = self.ready.clone();
        let taker = handoff.clone();
        let handlers = handlers.clone();
        let namespace = namespace.to_string();
        tokio::spawn(async move {
            let taken = ready
                .take(
                    organization_id,
                    &namespace,
                    &handlers,
                    max_operations,
                    timeout,
                    taker.as_ref(),
                )
                .await;
            if let Some(unwanted) = taker.deliver(taken) {
                ready.put_back(unwanted).await;
            }
        });
        let operations: Vec<ActorOperation> = handoff
            .receive()
            .await?
            .into_iter()
            .map(|taken| taken.operation)
            .collect();
        if operations.is_empty() {
            debug!("Poll timeout: service_id={}", service_id);
        } else {
            debug!(
                "Dispatching operations to worker: service_id={}, count={}",
                service_id,
                operations.len()
            );
        }
        Ok(operations)
    }

    /// Wake every waiting poll, so each asks again whether its registration
    /// is current: one has just ended.
    pub async fn wake_polls(&self) {
        self.ready.wake_polls().await;
    }

    /// Complete an operation (called by worker via CompleteActorOperation RPC)
    ///
    /// Delivers the result back to the waiting client and wakes the key's
    /// dispatcher.
    pub async fn complete_operation(
        &self,
        operation_id: String,
        result: OperationResult,
    ) -> OrcherResult<()> {
        self.complete_operation_as(None, operation_id, result).await
    }

    /// [`complete_operation`](Self::complete_operation) by a caller of the
    /// given organization. An operation another organization invoked is
    /// answered exactly as an unknown one is, and stays pending for its own
    /// organization's worker: an operation id is all a caller needs to name
    /// it, and naming it must not be enough to answer it.
    pub async fn complete_operation_as(
        &self,
        caller: Option<Uuid>,
        operation_id: String,
        result: OperationResult,
    ) -> OrcherResult<()> {
        debug!(
            "Completing operation: operation_id={}, status={:?}",
            operation_id, result.status
        );

        // Appends of the operation still being stored finish first, so a read
        // that sees the operation ended has seen everything it wrote.
        let gate = self
            .pending_results
            .get(&operation_id)
            .filter(|entry| crate::grpc::tenant::may_act_on(entry.organization_id, caller))
            .map(|entry| entry.gate.clone());
        if let Some(gate) = gate {
            gate.end().await;
        }
        let entry = match self.pending_results.remove_if(&operation_id, |_, entry| {
            crate::grpc::tenant::may_act_on(entry.organization_id, caller)
        }) {
            Some((_, entry)) => entry,
            None => {
                warn!(
                    "No pending result channel for operation: operation_id={}",
                    operation_id
                );
                return Err(orcher_common::error::OrcherError::not_found(
                    "Operation",
                    &operation_id,
                ));
            }
        };

        let send_result = if result.status == ExecutionStatus::Success {
            Ok(result.result)
        } else {
            Err(orcher_common::error::OrcherError::internal(format!(
                "Operation failed: {} ({})",
                result.error_message, result.error_code
            )))
        };

        if !entry.response_tx.answer(send_result).await {
            warn!(
                "Failed to send operation result, client may have disconnected: operation_id={}",
                operation_id
            );
        }

        // Wake the key dispatcher (dropping the sender would also do this;
        // sending is explicit).
        let _ = entry.done_tx.send(());

        info!(
            "Operation completed: operation_id={}, duration_ms={}",
            operation_id, result.duration_ms
        );

        Ok(())
    }

    /// Record that the worker running the operation `execution_id` names,
    /// on the instance `actor_name`/`key` of `caller`'s organization, has
    /// begun on it: it reads or writes the instance's state. It can then no
    /// longer be handed back. An empty `execution_id` names no one operation,
    /// so every operation running on the instance counts as begun.
    pub fn begun(&self, caller: Option<Uuid>, actor_name: &str, key: &str, execution_id: &str) {
        let of_instance = |entry: &PendingEntry| {
            entry.actor_name == actor_name
                && entry.key == key
                && crate::grpc::tenant::may_act_on(entry.organization_id, caller)
        };
        if execution_id.is_empty() {
            for entry in self.pending_results.iter() {
                if of_instance(entry.value()) {
                    Self::begin(&entry.handout);
                }
            }
            return;
        }
        let Some(operation_id) = self.by_execution.get(execution_id).map(|id| id.clone()) else {
            return;
        };
        if let Some(entry) = self.pending_results.get(&operation_id) {
            if of_instance(entry.value()) {
                Self::begin(&entry.handout);
            }
        }
    }

    fn begin(handout: &AtomicU8) {
        let _ = handout.compare_exchange(
            Handout::HANDED,
            Handout::BEGUN,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    /// Hand back the operation `operation_id`, admitted here for `caller`'s
    /// organization, that its worker was handed and has not begun on, for
    /// another worker to be handed at once. It keeps its place on its
    /// instance, and its invoker goes on waiting for it.
    pub async fn hand_back(
        &self,
        caller: Option<Uuid>,
        operation_id: &str,
    ) -> Result<(), HandBackRefusal> {
        let (organization_id, namespace, operation, handout) = self
            .pending_results
            .get(operation_id)
            .filter(|entry| crate::grpc::tenant::may_act_on(entry.organization_id, caller))
            .map(|entry| {
                (
                    entry.organization_id,
                    entry.namespace.clone(),
                    entry.operation.clone(),
                    entry.handout.clone(),
                )
            })
            .ok_or(HandBackRefusal::NotRunning)?;
        handout
            .compare_exchange(
                Handout::HANDED,
                Handout::HANDING_BACK,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map_err(|_| HandBackRefusal::Begun)?;
        let offered = self
            .ready
            .offer(organization_id, &namespace, operation)
            .await;
        handout.store(Handout::HANDED, Ordering::Release);
        match offered {
            Ok(()) => {
                info!(operation_id, "Actor operation handed back, offered again");
                Ok(())
            }
            Err(e) => {
                // Not offered again, it stays its worker's: one that cannot
                // run it fails it, and otherwise its completion timeout does.
                error!(operation_id, error = %e, "Could not offer a handed-back operation again");
                Err(HandBackRefusal::NotRunning)
            }
        }
    }

    /// The instance `operation_id` runs on, when it may append to that
    /// instance's streams: it was admitted here for `caller`'s organization,
    /// has not ended, and holds its instance alone.
    pub fn stream_writer(
        &self,
        caller: Option<Uuid>,
        operation_id: &str,
    ) -> Result<StreamWriterGrant, StreamWriterRefusal> {
        let entry = self
            .pending_results
            .get(operation_id)
            .filter(|entry| crate::grpc::tenant::may_act_on(entry.organization_id, caller))
            .ok_or(StreamWriterRefusal::NotRunning)?;
        if !entry.exclusive {
            return Err(StreamWriterRefusal::Shared);
        }
        Self::begin(&entry.handout);
        Ok(StreamWriterGrant {
            organization_id: entry.organization_id,
            namespace: entry.namespace.clone(),
            actor_name: entry.actor_name.clone(),
            key: entry.key.clone(),
            gate: entry.gate.clone(),
        })
    }

    /// The gate of `operation_id`, while it runs, admitted here for
    /// `caller`'s organization. None means it has ended, or was never known
    /// here.
    pub fn operation_gate(
        &self,
        caller: Option<Uuid>,
        operation_id: &str,
    ) -> Option<Arc<OperationGate>> {
        self.pending_results
            .get(operation_id)
            .filter(|entry| crate::grpc::tenant::may_act_on(entry.organization_id, caller))
            .map(|entry| entry.gate.clone())
    }

    /// Whether state writes are currently rejected for this actor instance.
    ///
    /// True while shared (read-only) operations are in flight for the key: a
    /// write racing concurrent shared operations would break their isolation,
    /// so `SetState`/`DeleteState` are refused during a shared window.
    ///
    /// A write that names its operation is decided by
    /// [`state_write_refusal_for`](Self::state_write_refusal_for) instead.
    pub fn state_writes_blocked(&self, actor_name: &str, key: &str) -> bool {
        self.state_writes_blocked_for(None, DEFAULT_NAMESPACE, actor_name, key)
    }

    /// Whether a state write to an actor instance is refused, and why.
    ///
    /// A write naming the operation making it (`operation_id`) is accepted
    /// only from an exclusive operation this router admitted on the instance
    /// and has not seen finish. So when the instance has moved to this engine
    /// while an operation the previous owner admitted is still running, that
    /// operation's writes are refused here rather than racing the operation
    /// this engine admitted next. A write naming no operation (one made
    /// outside an operation, or by an SDK that predates the field) is refused
    /// only during a shared window, as
    /// [`state_writes_blocked_for`](Self::state_writes_blocked_for) reports.
    pub fn state_write_refusal_for(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        actor_name: &str,
        key: &str,
        operation_id: &str,
    ) -> Option<StateWriteRefusal> {
        if operation_id.is_empty() {
            return self
                .state_writes_blocked_for(organization_id, namespace, actor_name, key)
                .then_some(StateWriteRefusal::SharedWindow);
        }
        match self.pending_results.get(operation_id) {
            Some(entry)
                if entry.organization_id == organization_id
                    && entry.namespace == namespace
                    && entry.actor_name == actor_name
                    && entry.key == key =>
            {
                (!entry.exclusive).then_some(StateWriteRefusal::SharedOperation)
            }
            _ => Some(StateWriteRefusal::NotAdmitted),
        }
    }

    /// [`state_writes_blocked`](Self::state_writes_blocked) for an actor
    /// instance of one organization and namespace, whose shared window is
    /// its own.
    pub fn state_writes_blocked_for(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        actor_name: &str,
        key: &str,
    ) -> bool {
        let actor_key = Self::build_tenant_actor_key(organization_id, namespace, actor_name, key);
        self.shared_in_flight
            .get(&actor_key)
            .map(|count| *count > 0)
            .unwrap_or(false)
    }

    /// Get or create the queue for an actor key.
    ///
    /// Uses the map's entry API so two concurrent creators cannot both spawn
    /// a dispatcher for the same key.
    ///
    /// Deliberately a sync fn: the dispatcher it spawns calls back into
    /// `enqueue` (which calls this) when forwarding operations at shutdown,
    /// and keeping this function non-async breaks the recursive-async type
    /// cycle that would otherwise prevent the compiler from proving the
    /// futures `Send`.
    fn get_or_create_queue(&self, actor_key: &str, organization_id: Option<Uuid>) -> KeyQueue {
        if let Some(queue) = self.key_queues.get(actor_key) {
            return queue.value().clone();
        }

        let (tx, rx) = mpsc::unbounded_channel();
        let in_flight = Arc::new(Mutex::new(0usize));
        let queue_id = self.queue_seq.fetch_add(1, Ordering::Relaxed);

        let queue = KeyQueue {
            tx,
            in_flight: in_flight.clone(),
            queue_id,
        };

        match self.key_queues.entry(actor_key.to_string()) {
            Entry::Occupied(existing) => {
                // Lost the creation race; use the winner. Our rx drops here,
                // so no dispatcher is spawned for the losing queue.
                existing.get().clone()
            }
            Entry::Vacant(slot) => {
                slot.insert(queue.clone());
                *self.queues_of.entry(organization_id).or_default() += 1;
                debug!(
                    "Created actor key queue: actor_key={}, queue_id={}",
                    actor_key, queue_id
                );

                let router = self.clone();
                let key = actor_key.to_string();
                tokio::spawn(async move {
                    router
                        .run_key_dispatcher(key, organization_id, queue_id, rx, in_flight)
                        .await;
                });

                queue
            }
        }
    }

    /// How long an empty queue of `organization_id` waits for its next
    /// call before it ends: a while, unless the organization already keeps
    /// many queues open.
    fn linger(&self, organization_id: Option<Uuid>) -> Duration {
        let open = self.queues_of.get(&organization_id).map_or(0, |n| *n);
        if open > LINGERING_QUEUES_PER_ORGANIZATION {
            Duration::ZERO
        } else {
            IDLE_QUEUE_TTL
        }
    }

    /// How many key queues are open, for tests.
    #[cfg(test)]
    pub(crate) fn open_queues(&self) -> usize {
        self.key_queues.len()
    }

    /// Per-key dispatcher implementing the fair readers–writer schedule.
    async fn run_key_dispatcher(
        self,
        actor_key: String,
        organization_id: Option<Uuid>,
        queue_id: u64,
        mut rx: mpsc::UnboundedReceiver<PendingOperation>,
        in_flight: Arc<Mutex<usize>>,
    ) {
        debug!(
            "Started key dispatcher: actor_key={}, queue_id={}",
            actor_key, queue_id
        );

        // An exclusive operation received while a shared batch was draining.
        let mut carry: Option<PendingOperation> = None;

        loop {
            let op = match carry.take() {
                Some(op) => op,
                None => match tokio::time::timeout(self.linger(organization_id), rx.recv()).await {
                    Ok(Some(op)) => op,
                    // All senders dropped (our map entry was replaced).
                    Ok(None) => break,
                    Err(_) => {
                        // Idle. Shut down only if truly quiescent: enqueue()
                        // increments in_flight before sending, so a buffered
                        // operation always shows a non-zero count here.
                        if *in_flight.lock().await == 0 {
                            break;
                        }
                        continue;
                    }
                },
            };

            if op.mode == OperationMode::Shared {
                self.run_shared_batch(&actor_key, op, &mut rx, &mut carry, &in_flight)
                    .await;
            } else {
                // Exclusive: dispatch alone and wait for completion before
                // touching the next operation (single-writer-per-key).
                let completion = self.dispatch(&actor_key, op).await;
                completion.await;
                let mut count = in_flight.lock().await;
                *count = count.saturating_sub(1);
            }
        }

        // Shutdown: unpublish this queue generation first, then stop accepting
        // sends, then forward anything that raced in to the key's current
        // queue. The old dispatcher never *dispatches* after unpublishing, so
        // there is never more than one dispatcher scheduling a key.
        self.key_queues
            .remove_if(&actor_key, |_, q| q.queue_id == queue_id);
        self.queues_of.remove_if_mut(&organization_id, |_, open| {
            *open = open.saturating_sub(1);
            *open == 0
        });
        rx.close();
        while let Some(op) = rx.recv().await {
            {
                let mut count = in_flight.lock().await;
                *count = count.saturating_sub(1);
            }
            debug!(
                "Forwarding operation that raced queue shutdown: actor_key={}, operation_id={}",
                actor_key, op.operation_id
            );
            if let Err(e) = self.enqueue(op).await {
                // The response channel inside `op` is dropped with it, which
                // surfaces a channel-closed error to the waiting client.
                error!(
                    "Failed to forward operation after queue shutdown: actor_key={}, error={}",
                    actor_key, e
                );
            }
        }

        debug!(
            "Key dispatcher stopped: actor_key={}, queue_id={}",
            actor_key, queue_id
        );
    }

    /// Run a batch of shared operations concurrently.
    ///
    /// The batch starts with `first` and admits further shared operations as
    /// they arrive, up to [`MAX_SHARED_IN_FLIGHT`]. Admission closes when an
    /// exclusive operation arrives (it becomes `carry`, forming a barrier) or
    /// the channel closes; the batch then drains before returning.
    async fn run_shared_batch(
        &self,
        actor_key: &str,
        first: PendingOperation,
        rx: &mut mpsc::UnboundedReceiver<PendingOperation>,
        carry: &mut Option<PendingOperation>,
        in_flight: &Arc<Mutex<usize>>,
    ) {
        let mut completions: JoinSet<()> = JoinSet::new();
        completions.spawn(self.dispatch(actor_key, first).await);
        let mut admitting = true;

        while !completions.is_empty() {
            if admitting && completions.len() < MAX_SHARED_IN_FLIGHT {
                tokio::select! {
                    next = rx.recv() => match next {
                        Some(op) if op.mode == OperationMode::Shared => {
                            completions.spawn(self.dispatch(actor_key, op).await);
                        }
                        Some(op) => {
                            // Exclusive arrived: close admission. It runs after
                            // the batch drains; shared operations arriving from
                            // now on queue behind it (no writer starvation).
                            *carry = Some(op);
                            admitting = false;
                        }
                        None => {
                            admitting = false;
                        }
                    },
                    Some(_) = completions.join_next() => {
                        let mut count = in_flight.lock().await;
                        *count = count.saturating_sub(1);
                    }
                }
            } else if completions.join_next().await.is_some() {
                let mut count = in_flight.lock().await;
                *count = count.saturating_sub(1);
            }
        }
    }

    /// Dispatch an operation to the work queue and return a future that
    /// resolves when the operation completes — or times out, in which case
    /// the client is failed and the key unblocked.
    async fn dispatch(
        &self,
        actor_key: &str,
        op: PendingOperation,
    ) -> impl Future<Output = ()> + Send + 'static {
        let PendingOperation {
            operation_id,
            actor_name,
            key,
            operation,
            payload,
            mode,
            execution_id,
            metadata,
            organization_id,
            namespace,
            priority,
            response_tx,
        } = op;

        // Held until the operation is in `pending_results` or dropped, so
        // that `give_up` finds it in one place or the other. No await
        // happens while it is held.
        let Entry::Occupied(undispatched) = self.undispatched.entry(operation_id.clone()) else {
            // Given up while it waited behind the instance's earlier
            // operations: it does not run.
            debug!(
                operation_id,
                actor = %actor_name,
                key = %key,
                "Actor operation dropped before it ran: its caller gave it up"
            );
            return futures::future::Either::Left(std::future::ready(()));
        };

        // Queued behind the instance's earlier operations, and its caller
        // stopped waiting meanwhile (it hung up, or its timeout passed): no
        // one would read its answer, so it does not run.
        if response_tx.is_closed() {
            undispatched.remove();
            debug!(
                operation_id,
                actor = %actor_name,
                key = %key,
                "Actor operation dropped before it ran: its caller no longer waits"
            );
            return futures::future::Either::Left(std::future::ready(()));
        }

        // Queued behind the instance's earlier operations when the engine
        // began to stop: it never ran, and its caller may call again.
        if self.is_stopping() {
            undispatched.remove();
            let _ = response_tx
                .not_run(Err(engine_stopped(&operation_id)))
                .await;
            return futures::future::Either::Left(std::future::ready(()));
        }

        let (done_tx, done_rx) = oneshot::channel();
        let is_shared = mode == OperationMode::Shared;
        let operation = ActorOperation {
            operation_id: operation_id.clone(),
            actor_name: actor_name.clone(),
            key: key.clone(),
            operation,
            payload,
            mode: mode as i32,
            execution_id: execution_id.clone(),
            metadata,
            priority,
            attempt: crate::actor::ready_operations::OPERATION_ATTEMPT,
        };

        if !execution_id.is_empty() {
            self.by_execution
                .insert(execution_id.clone(), operation_id.clone());
        }
        // From here the call may run: dropped unanswered, it may have.
        let mut response_tx = response_tx;
        response_tx.offered();
        self.pending_results.insert(
            operation_id.clone(),
            PendingEntry {
                response_tx,
                done_tx,
                organization_id,
                namespace: namespace.clone(),
                actor_name,
                key,
                exclusive: !is_shared,
                gate: Arc::new(OperationGate::new()),
                operation: operation.clone(),
                handout: Arc::new(AtomicU8::new(Handout::HANDED)),
            },
        );
        undispatched.remove();

        if is_shared {
            *self
                .shared_in_flight
                .entry(actor_key.to_string())
                .or_insert(0) += 1;
        }

        let offered = self
            .ready
            .offer(organization_id, &namespace, operation)
            .await;
        if let Err(e) = offered {
            // No worker can be handed it. Failing the invoker drops the
            // entry's completion signal, so the key moves on at once.
            error!(
                "Failed to offer operation to workers: operation_id={}, actor_key={}, error={}",
                operation_id, actor_key, e
            );
            // It may have been stored all the same: it never runs only if
            // it can be withdrawn.
            let withdrawn = self.ready.withdraw(&operation_id).await;
            if let Some((_, entry)) = self.pending_results.remove(&operation_id) {
                entry.gate.end().await;
                let _ = entry.response_tx.withdrawn(withdrawn, Err(e)).await;
            }
        }

        debug!(
            "Operation dispatched to work queue: operation_id={}, actor_key={}, mode={:?}",
            operation_id, actor_key, mode
        );

        let pending_results = self.pending_results.clone();
        let ready = self.ready.clone();
        let shared_in_flight = self.shared_in_flight.clone();
        let by_execution = self.by_execution.clone();
        let completion_timeout = self.completion_timeout;
        let actor_key = actor_key.to_string();
        let forget = ForgetExecution {
            by_execution,
            execution_id,
        };

        futures::future::Either::Right(async move {
            let _forget = forget;
            // done_tx is fired or dropped exactly when the pending entry
            // leaves the map, so any resolution here means "finished".
            if tokio::time::timeout(completion_timeout, done_rx)
                .await
                .is_err()
            {
                // The worker never completed the operation (e.g. it died
                // after polling). Fail the client and unblock the key.
                // A worker may not have taken it at all; none is to now.
                let withdrawn = ready.withdraw(&operation_id).await;
                let gate = pending_results
                    .get(&operation_id)
                    .map(|entry| entry.gate.clone());
                if let Some(gate) = gate {
                    gate.end().await;
                }
                if let Some((_, entry)) = pending_results.remove(&operation_id) {
                    warn!(
                        "Operation timed out awaiting completion: operation_id={}, actor_key={}, timeout={:?}",
                        operation_id, actor_key, completion_timeout
                    );
                    let _ = entry
                        .response_tx
                        .withdrawn(
                            withdrawn,
                            Err(orcher_common::error::OrcherError::timeout(
                                format!("actor operation {}", operation_id),
                                completion_timeout,
                            )),
                        )
                        .await;
                }
            }

            if is_shared {
                if let Some(mut count) = shared_in_flight.get_mut(&actor_key) {
                    *count = count.saturating_sub(1);
                }
                shared_in_flight.remove_if(&actor_key, |_, count| *count == 0);
            }
        })
    }

    /// The caller of `operation_id` no longer waits for it: it hung up, or
    /// the time it asked to wait passed. One still queued behind its
    /// instance's earlier operations is dropped when its turn comes, and
    /// one no worker has taken yet does not run, its instance moving on at
    /// once: [`GivenUp::NotRun`] for both. One a worker has taken runs to
    /// its end, holding its instance as before, since failing it early
    /// would start the instance's next operation beside it; its answer goes
    /// to no one: [`GivenUp::Running`].
    pub async fn give_up(&self, operation_id: &str) -> GivenUp {
        if self.undispatched.remove(operation_id).is_some() {
            return GivenUp::NotRun;
        }
        if !self.pending_results.contains_key(operation_id) {
            return GivenUp::Ended;
        }
        if !self.ready.withdraw(operation_id).await {
            return GivenUp::Running;
        }
        let gate = self
            .pending_results
            .get(operation_id)
            .map(|entry| entry.gate.clone());
        if let Some(gate) = gate {
            gate.end().await;
        }
        let Some((_, entry)) = self.pending_results.remove(operation_id) else {
            return GivenUp::Ended;
        };
        entry.response_tx.not_run_unanswered().await;
        debug!(
            operation_id,
            "Actor operation withdrawn before a worker took it: its caller no longer waits"
        );
        GivenUp::NotRun
    }

    /// Fail each operation admitted here whose answer will not come: the
    /// engine whose poll took it has left the cluster, or the worker it was
    /// for has not been heard from for `worker_gone_after`. Its instance
    /// moves on at once, rather than at the completion timeout. Returns how
    /// many were failed.
    pub async fn fail_lost(&self, worker_gone_after: Duration) -> usize {
        let waiting: Vec<String> = self
            .pending_results
            .iter()
            .map(|entry| entry.key().clone())
            .collect();
        // Also forgets the takers of operations no longer waited for.
        let lost = self.ready.lost(&waiting, worker_gone_after).await;
        let mut failed = 0;
        for operation_id in lost {
            let gate = self
                .pending_results
                .get(&operation_id)
                .map(|entry| entry.gate.clone());
            if let Some(gate) = gate {
                gate.end().await;
            }
            if let Some((_, entry)) = self.pending_results.remove(&operation_id) {
                failed += 1;
                warn!(
                    operation_id,
                    actor = %entry.actor_name,
                    key = %entry.key,
                    "Actor operation failed: the engine or worker it was handed to is gone"
                );
                let _ = entry
                    .response_tx
                    .unknown(Err(orcher_common::error::OrcherError::internal(format!(
                        "actor operation {operation_id} was lost: the engine or worker it was \
                         handed to is gone; call again"
                    ))))
                    .await;
            }
        }
        failed
    }

    /// Operations admitted and not yet ended, on every instance's queue.
    async fn queued(&self) -> usize {
        let counts: Vec<Arc<Mutex<usize>>> = self
            .key_queues
            .iter()
            .map(|queue| queue.value().in_flight.clone())
            .collect();
        let mut queued = 0;
        for count in counts {
            queued += *count.lock().await;
        }
        queued
    }

    /// Whether this engine has begun to stop, and admits no operation.
    pub fn is_stopping(&self) -> bool {
        self.stopping.load(Ordering::Acquire)
    }

    /// Stop admitting operations, and wait, for at most `budget`, for those
    /// already admitted to finish. Their workers answer them on any engine,
    /// and this one is still served, so most finish within a moment. Each
    /// left at the end fails its invoker as one this engine could not wait
    /// for, and is no longer offered; returns how many there were.
    ///
    /// Called before the engine stops serving: until it exits, the others
    /// still send it the calls for the instances it owns, and an operation
    /// admitted here could otherwise neither be answered while the server
    /// drained nor be admitted again elsewhere until it exited.
    pub async fn drain(&self, budget: Duration) -> usize {
        self.stopping.store(true, Ordering::Release);
        // Waiting polls look again, and answer with nothing: the operations
        // go to workers polling other engines.
        self.ready.wake_polls().await;
        let deadline = tokio::time::Instant::now() + budget;
        while (!self.pending_results.is_empty() || self.queued().await > 0)
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let left: Vec<String> = self
            .pending_results
            .iter()
            .map(|entry| entry.key().clone())
            .collect();
        let mut failed = 0;
        for operation_id in left {
            let withdrawn = self.ready.withdraw(&operation_id).await;
            let gate = self
                .pending_results
                .get(&operation_id)
                .map(|entry| entry.gate.clone());
            if let Some(gate) = gate {
                gate.end().await;
            }
            if let Some((_, entry)) = self.pending_results.remove(&operation_id) {
                failed += 1;
                // Taken by a worker, or about to be, unless it could be
                // withdrawn: then it never ran.
                let _ = entry
                    .response_tx
                    .withdrawn(withdrawn, Err(engine_stopped(&operation_id)))
                    .await;
            }
        }
        failed
    }

    /// Get number of active key queues (for monitoring)
    pub fn active_key_queues(&self) -> usize {
        self.key_queues.len()
    }

    /// Get number of pending results (for monitoring)
    pub fn pending_results_count(&self) -> usize {
        self.pending_results.len()
    }
}

impl Default for ActorRouter {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for ActorRouter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActorRouter")
            .field("key_queues_count", &self.key_queues.len())
            .field("pending_results_count", &self.pending_results.len())
            .finish()
    }
}

/// Helper to create operation result
impl OperationResult {
    /// Create a success result
    pub fn success(result: Vec<u8>, duration_ms: u64) -> Self {
        Self {
            result,
            status: ExecutionStatus::Success,
            error_message: String::new(),
            error_code: String::new(),
            duration_ms,
        }
    }

    /// Create an error result
    pub fn error(error_message: String, error_code: String, duration_ms: u64) -> Self {
        Self {
            result: Vec::new(),
            status: ExecutionStatus::Error,
            error_message,
            error_code,
            duration_ms,
        }
    }
}

/// Whether the registration a poll was made under is still its worker's
/// current one.
#[async_trait::async_trait]
pub trait PollRegistration: Send + Sync {
    /// False once the registration has ended, or been replaced.
    async fn is_current(&self) -> bool;

    /// The registration's id.
    fn id(&self) -> &str {
        ""
    }
}

/// Where the operations taken for one poll are passed to it.
struct Handoff {
    state: std::sync::Mutex<HandoffState>,
    /// Woken when the operations are delivered.
    delivered: tokio::sync::Notify,
    /// Woken when the poll is given up.
    given_up: tokio::sync::Notify,
    registration: Option<Arc<dyn PollRegistration>>,
    /// The router's: a stopping engine hands out nothing.
    stopping: Arc<AtomicBool>,
    /// The worker the poll is for.
    service_id: String,
}

enum HandoffState {
    Taking,
    Delivered(OrcherResult<Vec<Taken>>),
    Received,
    GivenUp,
}

impl Handoff {
    fn new(registration: Option<Arc<dyn PollRegistration>>, stopping: Arc<AtomicBool>) -> Self {
        Self {
            service_id: String::new(),
            state: std::sync::Mutex::new(HandoffState::Taking),
            delivered: tokio::sync::Notify::new(),
            given_up: tokio::sync::Notify::new(),
            registration,
            stopping,
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, HandoffState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Pass the poll what was taken for it. Returns it when the poll was
    /// given up, to be put back.
    fn deliver(&self, taken: OrcherResult<Vec<Taken>>) -> Option<Vec<Taken>> {
        let mut state = self.state();
        if matches!(*state, HandoffState::GivenUp) {
            return taken.ok();
        }
        *state = HandoffState::Delivered(taken);
        drop(state);
        // A permit, so a receive that has not started waiting yet sees it.
        self.delivered.notify_one();
        None
    }

    /// What was taken for the poll, once it is.
    async fn receive(&self) -> OrcherResult<Vec<Taken>> {
        loop {
            {
                let mut state = self.state();
                if matches!(*state, HandoffState::Delivered(_)) {
                    if let HandoffState::Delivered(taken) =
                        std::mem::replace(&mut *state, HandoffState::Received)
                    {
                        return taken;
                    }
                }
            }
            self.delivered.notified().await;
        }
    }

    /// Give up the poll. Returns what was delivered to it and not yet
    /// received, to be put back.
    fn give_up(&self) -> Option<Vec<Taken>> {
        let previous = std::mem::replace(&mut *self.state(), HandoffState::GivenUp);
        self.given_up.notify_waiters();
        match previous {
            HandoffState::Delivered(Ok(taken)) => Some(taken),
            _ => None,
        }
    }

    fn is_given_up(&self) -> bool {
        matches!(*self.state(), HandoffState::GivenUp)
    }
}

#[async_trait::async_trait]
impl Poll for Handoff {
    async fn abandoned(&self) {
        loop {
            let given_up = self.given_up.notified();
            tokio::pin!(given_up);
            given_up.as_mut().enable();
            if self.is_given_up() {
                return;
            }
            given_up.await;
        }
    }

    async fn wanted(&self) -> bool {
        if self.is_given_up() || self.stopping.load(Ordering::Acquire) {
            return false;
        }
        match &self.registration {
            Some(registration) => registration.is_current().await,
            None => true,
        }
    }

    fn service_id(&self) -> &str {
        &self.service_id
    }

    fn registration_id(&self) -> &str {
        self.registration
            .as_deref()
            .map(PollRegistration::id)
            .unwrap_or("")
    }
}

/// Forgets which operation its execution id names once the operation has
/// ended, however its completion future ends.
struct ForgetExecution {
    by_execution: Arc<DashMap<String, String>>,
    execution_id: String,
}

impl Drop for ForgetExecution {
    fn drop(&mut self) {
        if !self.execution_id.is_empty() {
            self.by_execution.remove(&self.execution_id);
        }
    }
}

/// Gives up its poll when dropped: once the poll has returned, which leaves
/// nothing to give up, or when the poll itself is dropped because its client
/// has gone. Whatever was taken for it and not received goes back.
struct PutBackIfGivenUp {
    handoff: Arc<Handoff>,
    ready: Arc<dyn ReadyOperations>,
}

impl Drop for PutBackIfGivenUp {
    fn drop(&mut self) {
        if let Some(taken) = self.handoff.give_up() {
            if !taken.is_empty() {
                let ready = self.ready.clone();
                tokio::spawn(async move { ready.put_back(taken).await });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "user-123";
    const ACTOR: &str = "TestActor";

    /// What was taken for a poll goes back when the poll is given up, its
    /// client gone, before it receives it, and when it is given up while
    /// still taking.
    #[tokio::test]
    async fn operations_taken_for_a_poll_given_up_go_back() {
        use crate::actor::ready_operations::UntilTimeout;
        let ready: Arc<dyn ReadyOperations> = Arc::new(InMemoryReadyOperations::new());
        let handlers = handlers(&[(ACTOR, "op")]);
        let offer = |id: &str| {
            let ready = ready.clone();
            let operation = ActorOperation {
                operation_id: id.to_string(),
                actor_name: ACTOR.to_string(),
                operation: "op".to_string(),
                ..Default::default()
            };
            async move { ready.offer(None, "default", operation).await.unwrap() }
        };
        let take = || {
            let ready = ready.clone();
            let handlers = handlers.clone();
            async move {
                ready
                    .take(
                        None,
                        "default",
                        &handlers,
                        10,
                        Duration::from_millis(200),
                        &UntilTimeout,
                    )
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|taken| taken.operation.operation_id)
                    .collect::<Vec<_>>()
            }
        };

        // Delivered, then the poll is dropped before it receives it.
        offer("delivered").await;
        let taken = ready
            .take(
                None,
                "default",
                &handlers,
                10,
                Duration::from_millis(200),
                &UntilTimeout,
            )
            .await
            .unwrap();
        let handoff = Arc::new(Handoff::new(None, Arc::new(AtomicBool::new(false))));
        assert!(handoff.deliver(Ok(taken)).is_none());
        drop(PutBackIfGivenUp {
            handoff,
            ready: ready.clone(),
        });
        tokio::task::yield_now().await;
        assert_eq!(take().await, ["delivered"]);

        // Given up while still taking: what it takes is put back.
        offer("late").await;
        let handoff = Handoff::new(None, Arc::new(AtomicBool::new(false)));
        assert!(handoff.give_up().is_none());
        assert!(!handoff.wanted().await);
        let taken = ready
            .take(
                None,
                "default",
                &handlers,
                10,
                Duration::from_millis(200),
                &UntilTimeout,
            )
            .await
            .unwrap();
        let unwanted = handoff.deliver(Ok(taken)).expect("handed back");
        ready.put_back(unwanted).await;
        assert_eq!(take().await, ["late"]);
    }

    /// A poll dropped while it waits, as when its client goes, takes nothing
    /// offered after.
    #[tokio::test]
    async fn a_poll_dropped_while_waiting_takes_nothing() {
        let router = ActorRouter::new();
        let handlers = handlers(&[(ACTOR, "op")]);
        let waiting = {
            let router = router.clone();
            let handlers = handlers.clone();
            tokio::spawn(async move {
                router
                    .poll_operations("gone", 10, Duration::from_secs(30), &handlers)
                    .await
            })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        waiting.abort();
        let _ = waiting.await;

        router
            .ready
            .offer(
                None,
                "default",
                ActorOperation {
                    operation_id: "op-1".to_string(),
                    actor_name: ACTOR.to_string(),
                    operation: "op".to_string(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let handed = router
            .poll_operations("running", 10, Duration::from_secs(2), &handlers)
            .await
            .unwrap();
        assert_eq!(handed.len(), 1, "the operation went to the live poll");
    }

    /// A worker handling the given operations.
    fn handlers(pairs: &[(&str, &str)]) -> Handlers {
        pairs
            .iter()
            .map(|(actor, operation)| (actor.to_string(), operation.to_string()))
            .collect()
    }

    /// A worker handling every operation these tests invoke.
    fn test_handlers() -> Handlers {
        let operations = [
            "op", "op1", "op2", "read", "read0", "read1", "read2", "read3", "write",
        ];
        operations
            .iter()
            .map(|operation| (ACTOR.to_string(), operation.to_string()))
            .collect()
    }

    async fn invoke(
        router: &ActorRouter,
        operation: &str,
        mode: OperationMode,
    ) -> (String, oneshot::Receiver<OrcherResult<Vec<u8>>>) {
        router
            .invoke_operation(
                ACTOR.to_string(),
                KEY.to_string(),
                operation.to_string(),
                b"payload".to_vec(),
                mode,
                Uuid::new_v4().to_string(),
                HashMap::new(),
            )
            .await
            .expect("invoke failed")
    }

    /// Poll until `n` operations have been collected (or panic after ~3s).
    async fn poll_n(router: &ActorRouter, n: usize) -> Vec<ActorOperation> {
        let mut collected = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while collected.len() < n {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for {} operations (got {})",
                n,
                collected.len()
            );
            let ops = router
                .poll_operations(
                    "test-worker",
                    16,
                    Duration::from_millis(200),
                    &test_handlers(),
                )
                .await
                .unwrap();
            collected.extend(ops);
        }
        collected
    }

    /// A short poll asserting NO work is available.
    async fn assert_no_work(router: &ActorRouter) {
        let ops = router
            .poll_operations(
                "test-worker",
                16,
                Duration::from_millis(150),
                &test_handlers(),
            )
            .await
            .unwrap();
        assert!(
            ops.is_empty(),
            "expected no dispatchable work, got {:?}",
            ops.len()
        );
    }

    async fn complete_ok(router: &ActorRouter, operation_id: &str) {
        router
            .complete_operation(
                operation_id.to_string(),
                OperationResult::success(b"ok".to_vec(), 1),
            )
            .await
            .expect("complete failed");
    }

    #[tokio::test]
    async fn exclusive_operations_serialize_per_key() {
        let router = ActorRouter::new();
        let (_id1, _rx1) = invoke(&router, "op1", OperationMode::Exclusive).await;
        let (_id2, _rx2) = invoke(&router, "op2", OperationMode::Exclusive).await;

        // Only the first exclusive op is dispatchable.
        let first = poll_n(&router, 1).await;
        assert_no_work(&router).await;

        // Completing it releases the second.
        complete_ok(&router, &first[0].operation_id).await;
        let second = poll_n(&router, 1).await;
        assert_ne!(first[0].operation_id, second[0].operation_id);
    }

    #[tokio::test]
    async fn shared_operations_dispatch_concurrently() {
        let router = ActorRouter::new();
        let mut waiting = Vec::new();
        for i in 0..3 {
            waiting.push(invoke(&router, &format!("read{}", i), OperationMode::Shared).await);
        }

        // All three shared ops are dispatchable before ANY completion.
        let ops = poll_n(&router, 3).await;
        assert_eq!(ops.len(), 3);
        for op in &ops {
            assert_eq!(op.mode, OperationMode::Shared as i32);
        }
    }

    #[tokio::test]
    async fn exclusive_is_a_barrier_for_shared_batches() {
        let router = ActorRouter::new();
        let _waiting1 = invoke(&router, "read1", OperationMode::Shared).await;
        let _waiting2 = invoke(&router, "read2", OperationMode::Shared).await;
        // Let the batch open before the barrier arrives.
        let shared = poll_n(&router, 2).await;

        let _waiting3 = invoke(&router, "write", OperationMode::Exclusive).await;
        let _waiting4 = invoke(&router, "read3", OperationMode::Shared).await;

        // The exclusive op is NOT dispatchable while the batch is in flight,
        // and read3 queues behind the exclusive (no starvation).
        assert_no_work(&router).await;

        complete_ok(&router, &shared[0].operation_id).await;
        assert_no_work(&router).await; // batch not fully drained yet
        complete_ok(&router, &shared[1].operation_id).await;

        // Barrier releases: the exclusive runs ALONE.
        let excl = poll_n(&router, 1).await;
        assert_eq!(excl[0].operation, "write");
        assert_no_work(&router).await;

        // After the exclusive completes, the trailing shared op runs.
        complete_ok(&router, &excl[0].operation_id).await;
        let trailing = poll_n(&router, 1).await;
        assert_eq!(trailing[0].operation, "read3");
    }

    /// An operation handed back before its worker began on it goes to the
    /// next poll, keeps its instance (the next operation still waits behind
    /// it), and its invoker is answered by the worker that runs it.
    #[tokio::test]
    async fn an_operation_handed_back_goes_to_the_next_worker() {
        let router = ActorRouter::new();
        let (_id, rx) = invoke(&router, "op", OperationMode::Exclusive).await;
        let (_next, _next_rx) = invoke(&router, "op2", OperationMode::Exclusive).await;
        let first = poll_n(&router, 1).await.remove(0);

        router
            .hand_back(None, &first.operation_id)
            .await
            .expect("hand the operation back");
        let again = poll_n(&router, 1).await.remove(0);
        assert_eq!(again.operation_id, first.operation_id);
        assert_eq!(again.payload, b"payload");
        assert_no_work(&router).await;

        router
            .complete_operation(
                again.operation_id.clone(),
                OperationResult::success(b"ran".to_vec(), 1),
            )
            .await
            .unwrap();
        assert_eq!(rx.await.unwrap().unwrap(), b"ran");
        assert_eq!(poll_n(&router, 1).await[0].operation, "op2");
    }

    /// Once its worker has read or written its instance's state, an
    /// operation is not handed back; nor is one that has ended or that
    /// another organization's caller names.
    #[tokio::test]
    async fn an_operation_begun_on_is_not_handed_back() {
        let router = ActorRouter::new();
        let _waiting5 = invoke(&router, "op", OperationMode::Exclusive).await;
        let op = poll_n(&router, 1).await.remove(0);

        assert_eq!(
            router
                .hand_back(Some(Uuid::new_v4()), &op.operation_id)
                .await,
            Err(HandBackRefusal::NotRunning),
            "another organization handed it back"
        );
        router.begun(None, ACTOR, KEY, "another-execution");
        router.begun(None, "OtherActor", KEY, &op.execution_id);
        router.begun(None, ACTOR, KEY, &op.execution_id);
        assert_eq!(
            router.hand_back(None, &op.operation_id).await,
            Err(HandBackRefusal::Begun)
        );
        complete_ok(&router, &op.operation_id).await;
        assert_eq!(
            router.hand_back(None, &op.operation_id).await,
            Err(HandBackRefusal::NotRunning),
            "an ended operation was handed back"
        );
    }

    /// Another operation's state calls do not count as this one's.
    #[tokio::test]
    async fn only_its_own_state_calls_begin_an_operation() {
        let router = ActorRouter::new();
        let _waiting6 = invoke(&router, "op", OperationMode::Exclusive).await;
        let op = poll_n(&router, 1).await.remove(0);
        router.begun(None, ACTOR, KEY, "another-execution");
        router.begun(None, "OtherActor", KEY, &op.execution_id);
        router
            .hand_back(None, &op.operation_id)
            .await
            .expect("not begun on, so handed back");
        let again = poll_n(&router, 1).await.remove(0);
        router.begun(None, ACTOR, KEY, "");
        assert_eq!(
            router.hand_back(None, &again.operation_id).await,
            Err(HandBackRefusal::Begun),
            "a state call naming no execution did not count"
        );
    }

    #[tokio::test]
    async fn results_round_trip_to_the_client() {
        let router = ActorRouter::new();
        let (_id, rx) = invoke(&router, "op", OperationMode::Exclusive).await;
        let ops = poll_n(&router, 1).await;

        router
            .complete_operation(
                ops[0].operation_id.clone(),
                OperationResult::success(b"hello".to_vec(), 7),
            )
            .await
            .unwrap();

        let result = rx.await.expect("channel closed").expect("operation failed");
        assert_eq!(result, b"hello");
    }

    #[tokio::test]
    async fn failures_round_trip_to_the_client() {
        let router = ActorRouter::new();
        let (_id, rx) = invoke(&router, "op", OperationMode::Exclusive).await;
        let ops = poll_n(&router, 1).await;

        router
            .complete_operation(
                ops[0].operation_id.clone(),
                OperationResult::error("boom".to_string(), "ERR".to_string(), 7),
            )
            .await
            .unwrap();

        let result = rx.await.expect("channel closed");
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn a_drain_waits_for_what_was_admitted_and_fails_what_is_left() {
        let router = ActorRouter::new();
        let (_, finished) = invoke(&router, "op", OperationMode::Exclusive).await;
        let ops = poll_n(&router, 1).await;
        let draining = {
            let router = router.clone();
            tokio::spawn(async move { router.drain(Duration::from_secs(5)).await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(router.is_stopping());
        complete_ok(&router, &ops[0].operation_id).await;
        assert_eq!(draining.await.expect("drain"), 0, "nothing was left");
        assert!(finished.await.expect("answered").is_ok());

        // Admitted before the stop, and never taken: failed at the deadline,
        // as one its caller may call again.
        let router = ActorRouter::new();
        let (_, waiting) = invoke(&router, "op", OperationMode::Exclusive).await;
        while router.pending_results_count() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(router.drain(Duration::from_millis(50)).await, 1);
        let error = waiting.await.expect("answered").expect_err("failed");
        assert!(is_engine_stopping(&error), "{error}");
        assert_eq!(router.pending_results_count(), 0);
    }

    #[tokio::test]
    async fn an_operation_queued_at_the_stop_is_failed_without_running() {
        let router = ActorRouter::new();
        let (_, first) = invoke(&router, "op", OperationMode::Exclusive).await;
        let (_, second) = invoke(&router, "op", OperationMode::Exclusive).await;
        let ops = poll_n(&router, 1).await;
        let draining = {
            let router = router.clone();
            tokio::spawn(async move { router.drain(Duration::from_secs(5)).await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        complete_ok(&router, &ops[0].operation_id).await;
        assert_eq!(draining.await.expect("drain"), 0);
        assert!(first.await.expect("answered").is_ok());
        let error = second.await.expect("answered").expect_err("not run");
        assert!(is_engine_stopping(&error), "{error}");
    }

    #[tokio::test]
    async fn a_stopping_engine_hands_out_nothing() {
        let router = ActorRouter::new();
        let _waiting7 = invoke(&router, "op", OperationMode::Exclusive).await;
        router.stopping.store(true, Ordering::Release);
        let ops = router
            .poll_operations(
                "test-worker",
                16,
                Duration::from_millis(100),
                &test_handlers(),
            )
            .await
            .expect("poll");
        assert!(ops.is_empty(), "handed out {}", ops.len());
    }

    #[tokio::test]
    async fn duplicate_completion_is_rejected() {
        let router = ActorRouter::new();
        let _waiting8 = invoke(&router, "op", OperationMode::Exclusive).await;
        let ops = poll_n(&router, 1).await;

        complete_ok(&router, &ops[0].operation_id).await;
        let second = router
            .complete_operation(
                ops[0].operation_id.clone(),
                OperationResult::success(Vec::new(), 1),
            )
            .await;
        assert!(second.is_err());
    }

    #[tokio::test]
    async fn shared_window_blocks_state_writes() {
        let router = ActorRouter::new();
        assert!(!router.state_writes_blocked(ACTOR, KEY));

        let _waiting9 = invoke(&router, "read", OperationMode::Shared).await;
        let ops = poll_n(&router, 1).await;
        assert!(router.state_writes_blocked(ACTOR, KEY));

        complete_ok(&router, &ops[0].operation_id).await;
        // The window closes asynchronously after completion.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while router.state_writes_blocked(ACTOR, KEY) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "shared window never closed"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn exclusive_operations_do_not_block_state_writes() {
        let router = ActorRouter::new();
        let _waiting10 = invoke(&router, "write", OperationMode::Exclusive).await;
        poll_n(&router, 1).await;
        assert!(!router.state_writes_blocked(ACTOR, KEY));
    }

    /// The refusal, if any, of a write to the test instance naming
    /// `operation_id`.
    fn refusal(router: &ActorRouter, operation_id: &str) -> Option<StateWriteRefusal> {
        router.state_write_refusal_for(None, DEFAULT_NAMESPACE, ACTOR, KEY, operation_id)
    }

    #[tokio::test]
    async fn a_write_from_the_running_exclusive_operation_is_accepted() {
        let router = ActorRouter::new();
        let _answer = invoke(&router, "write", OperationMode::Exclusive).await;
        let ops = poll_n(&router, 1).await;
        assert_eq!(refusal(&router, &ops[0].operation_id), None);
    }

    #[tokio::test]
    async fn a_write_from_a_shared_operation_is_refused() {
        let router = ActorRouter::new();
        let _answer = invoke(&router, "read", OperationMode::Shared).await;
        let ops = poll_n(&router, 1).await;
        assert_eq!(
            refusal(&router, &ops[0].operation_id),
            Some(StateWriteRefusal::SharedOperation)
        );
        assert_eq!(refusal(&router, ""), Some(StateWriteRefusal::SharedWindow));
    }

    #[tokio::test]
    async fn a_write_from_an_operation_not_running_here_is_refused() {
        let router = ActorRouter::new();
        // Admitted elsewhere: this router never saw it.
        assert_eq!(
            refusal(&router, "another-engine.operation"),
            Some(StateWriteRefusal::NotAdmitted)
        );
        // A write naming no operation is not attributed to one.
        assert_eq!(refusal(&router, ""), None);

        let _answer = invoke(&router, "write", OperationMode::Exclusive).await;
        let ops = poll_n(&router, 1).await;
        let operation_id = &ops[0].operation_id;
        // Running, but on another instance than the one written.
        assert_eq!(
            router.state_write_refusal_for(
                None,
                DEFAULT_NAMESPACE,
                ACTOR,
                "another-key",
                operation_id
            ),
            Some(StateWriteRefusal::NotAdmitted)
        );
        // In another namespace.
        assert_eq!(
            router.state_write_refusal_for(None, "payments", ACTOR, KEY, operation_id),
            Some(StateWriteRefusal::NotAdmitted)
        );
        // Of another organization.
        assert_eq!(
            router.state_write_refusal_for(
                Some(Uuid::new_v4()),
                DEFAULT_NAMESPACE,
                ACTOR,
                KEY,
                operation_id
            ),
            Some(StateWriteRefusal::NotAdmitted)
        );
        // Finished.
        complete_ok(&router, operation_id).await;
        assert_eq!(
            refusal(&router, operation_id),
            Some(StateWriteRefusal::NotAdmitted)
        );
    }

    #[tokio::test]
    async fn completion_timeout_fails_client_and_unblocks_key() {
        let router = ActorRouter::new().with_completion_timeout(Duration::from_millis(200));

        let (_id1, rx1) = invoke(&router, "op1", OperationMode::Exclusive).await;
        let (_id2, _rx2) = invoke(&router, "op2", OperationMode::Exclusive).await;

        // op1 is polled by a worker that then "dies" (never completes).
        poll_n(&router, 1).await;

        // The client gets a timeout error...
        let result = tokio::time::timeout(Duration::from_secs(3), rx1)
            .await
            .expect("client never received a result")
            .expect("channel closed");
        assert!(result.is_err(), "expected a timeout error");

        // ...and the key is unblocked: op2 becomes dispatchable.
        let ops = poll_n(&router, 1).await;
        assert_eq!(ops[0].operation, "op2");
    }

    #[tokio::test]
    async fn different_keys_are_independent() {
        let router = ActorRouter::new();
        let _waiting_a = router
            .invoke_operation(
                ACTOR.to_string(),
                "key-a".to_string(),
                "op".to_string(),
                Vec::new(),
                OperationMode::Exclusive,
                Uuid::new_v4().to_string(),
                HashMap::new(),
            )
            .await
            .unwrap();
        let _waiting_b = router
            .invoke_operation(
                ACTOR.to_string(),
                "key-b".to_string(),
                "op".to_string(),
                Vec::new(),
                OperationMode::Exclusive,
                Uuid::new_v4().to_string(),
                HashMap::new(),
            )
            .await
            .unwrap();

        // Both exclusive ops dispatch concurrently — they are on different keys.
        let ops = poll_n(&router, 2).await;
        assert_eq!(ops.len(), 2);
    }

    #[tokio::test]
    async fn poll_only_returns_operations_the_worker_can_handle() {
        let router = ActorRouter::new();

        // Two operations on two different actors, on independent keys so both
        // are dispatchable at once.
        let _waiting_cart = router
            .invoke_operation(
                "CartActor".to_string(),
                "cart-1".to_string(),
                "add_item".to_string(),
                Vec::new(),
                OperationMode::Exclusive,
                Uuid::new_v4().to_string(),
                HashMap::new(),
            )
            .await
            .unwrap();
        let _waiting_order = router
            .invoke_operation(
                "OrderActor".to_string(),
                "order-1".to_string(),
                "place".to_string(),
                Vec::new(),
                OperationMode::Exclusive,
                Uuid::new_v4().to_string(),
                HashMap::new(),
            )
            .await
            .unwrap();

        // A worker that only registered CartActor must receive ONLY the cart
        // operation, even though the order operation is queued and ready.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let mut cart_ops = Vec::new();
        while cart_ops.is_empty() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "cart op never dispatched"
            );
            cart_ops = router
                .poll_operations(
                    "cart-worker",
                    16,
                    Duration::from_millis(200),
                    &handlers(&[("CartActor", "add_item")]),
                )
                .await
                .unwrap();
        }
        assert_eq!(cart_ops.len(), 1);
        assert_eq!(cart_ops[0].actor_name, "CartActor");

        // The order operation was NOT misrouted to the cart worker — it remains
        // queued until a capable worker polls for it.
        let order_ops = router
            .poll_operations(
                "order-worker",
                16,
                Duration::from_millis(200),
                &handlers(&[("OrderActor", "place")]),
            )
            .await
            .unwrap();
        assert_eq!(order_ops.len(), 1);
        assert_eq!(order_ops[0].actor_name, "OrderActor");
    }

    #[test]
    fn test_actor_key_building() {
        let key = ActorRouter::build_tenant_actor_key(None, "default", "ShoppingCart", "user-123");
        assert_eq!(key, "ShoppingCart:user-123");
    }

    #[test]
    fn test_operation_result_success() {
        let result = OperationResult::success(vec![1, 2, 3], 100);
        assert_eq!(result.status, ExecutionStatus::Success);
        assert_eq!(result.result, vec![1, 2, 3]);
        assert_eq!(result.duration_ms, 100);
    }

    #[test]
    fn test_operation_result_error() {
        let result = OperationResult::error(
            "Something went wrong".to_string(),
            "ERR_TEST".to_string(),
            50,
        );
        assert_eq!(result.status, ExecutionStatus::Error);
        assert_eq!(result.error_message, "Something went wrong");
        assert_eq!(result.error_code, "ERR_TEST");
        assert_eq!(result.duration_ms, 50);
    }

    async fn invoke_as(
        router: &ActorRouter,
        organization_id: Option<Uuid>,
        key: &str,
    ) -> OrcherResult<(String, oneshot::Receiver<OrcherResult<Vec<u8>>>)> {
        router
            .invoke_operation_for(
                organization_id,
                DEFAULT_NAMESPACE,
                ACTOR.to_string(),
                key.to_string(),
                "op".to_string(),
                b"payload".to_vec(),
                OperationMode::Exclusive,
                Uuid::new_v4().to_string(),
                HashMap::new(),
                0,
                None,
            )
            .await
    }

    /// Wait until `organization_id` has `n` operations counted here.
    async fn counted(router: &ActorRouter, organization_id: Option<Uuid>, n: usize) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while router.allowance().used(organization_id).0 != n {
            assert!(
                tokio::time::Instant::now() < deadline,
                "counted {:?}, expected {n}",
                router.allowance().used(organization_id)
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// An organization at its limit is refused at once, whatever keys it
    /// names, while another organization's call is still taken; and each
    /// place comes back when its operation ends.
    #[tokio::test]
    async fn an_organization_at_its_limit_is_refused_and_another_is_not() {
        let router = ActorRouter::new().with_operation_limits(3, 1 << 20);
        let at_limit = Some(Uuid::new_v4());
        let other = Some(Uuid::new_v4());
        let mut waiting = Vec::new();
        for n in 0..3 {
            waiting.push(
                invoke_as(&router, at_limit, &format!("key-{n}"))
                    .await
                    .expect("admitted"),
            );
        }
        let refused = invoke_as(&router, at_limit, "yet-another-key")
            .await
            .expect_err("over its limit");
        assert!(
            matches!(refused, orcher_common::error::OrcherError::RateLimit { .. }),
            "{refused}"
        );
        assert!(!is_engine_stopping(&refused));
        let (_, answer) = invoke_as(&router, other, KEY)
            .await
            .expect("another organization");
        let taken = poll_n(&router, 4).await;
        for op in &taken {
            complete_ok(&router, &op.operation_id).await;
        }
        assert!(answer.await.expect("answered").is_ok());
        for (_, rx) in waiting {
            assert!(rx.await.expect("answered").is_ok());
        }
        counted(&router, at_limit, 0).await;
        counted(&router, other, 0).await;
    }

    /// The place is given back on every ending: an operation given up
    /// before a worker took it, one whose caller went while it was queued
    /// behind another, one failed by the completion timeout, and one failed
    /// as the engine stops.
    #[tokio::test]
    async fn every_ending_gives_the_place_back() {
        let org = Some(Uuid::new_v4());

        // Given up before a worker took it.
        let router = ActorRouter::new();
        let (id, _rx) = invoke_as(&router, org, KEY).await.expect("admitted");
        while router.pending_results_count() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        counted(&router, org, 1).await;
        assert_eq!(router.give_up(&id).await, GivenUp::NotRun);
        counted(&router, org, 0).await;

        // Its caller went while it waited behind the key's running
        // operation: dropped when its turn comes, without running.
        let router = ActorRouter::new();
        let (_, _first) = invoke_as(&router, org, KEY).await.expect("admitted");
        let (_, second) = invoke_as(&router, org, KEY).await.expect("admitted");
        let running = poll_n(&router, 1).await;
        counted(&router, org, 2).await;
        drop(second);
        complete_ok(&router, &running[0].operation_id).await;
        counted(&router, org, 0).await;
        assert_no_work(&router).await;

        // Failed by the completion timeout.
        let router = ActorRouter::new().with_completion_timeout(Duration::from_millis(100));
        let (_, rx) = invoke_as(&router, org, KEY).await.expect("admitted");
        poll_n(&router, 1).await;
        assert!(rx.await.expect("answered").is_err());
        counted(&router, org, 0).await;

        // Failed as the engine stops.
        let router = ActorRouter::new();
        let (_, rx) = invoke_as(&router, org, KEY).await.expect("admitted");
        while router.pending_results_count() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        router.drain(Duration::from_millis(50)).await;
        assert!(is_engine_stopping(
            &rx.await.expect("answered").expect_err("failed")
        ));
        counted(&router, org, 0).await;
    }

    /// Bytes count as well as operations.
    #[tokio::test]
    async fn an_organization_over_its_bytes_is_refused() {
        let one = crate::actor::allowance::operation_bytes(
            b"payload",
            &HashMap::new(),
            &[DEFAULT_NAMESPACE, ACTOR, "a", "op"],
        );
        let router = ActorRouter::new().with_operation_limits(100, 2 * one + one / 2);
        let org = Some(Uuid::new_v4());
        let _first = invoke_as(&router, org, "a").await.expect("admitted");
        let _second = invoke_as(&router, org, "b").await.expect("admitted");
        invoke_as(&router, org, "c")
            .await
            .expect_err("over its bytes");
    }

    /// Calls that end while their operation waits to enter its key's queue
    /// leave nothing behind, and the key takes calls after them as before.
    #[tokio::test]
    async fn calls_ended_before_their_operation_is_queued_leave_nothing() {
        let router = ActorRouter::new();
        let org = Some(Uuid::new_v4());
        let queue = router.get_or_create_queue(
            &ActorRouter::build_tenant_actor_key(org, DEFAULT_NAMESPACE, ACTOR, KEY),
            org,
        );
        let held = queue.in_flight.lock().await;
        for _ in 0..200 {
            let ended =
                tokio::time::timeout(Duration::from_millis(1), invoke_as(&router, org, KEY)).await;
            assert!(ended.is_err(), "still waiting to be queued");
        }
        assert_eq!(router.undispatched.len(), 0);
        counted(&router, org, 0).await;
        drop(held);
        assert_eq!(*queue.in_flight.lock().await, 0);
        let (_, answer) = invoke_as(&router, org, KEY).await.expect("admitted");
        let running = poll_n(&router, 1).await;
        complete_ok(&router, &running[0].operation_id).await;
        assert!(answer.await.expect("answered").is_ok());
        assert_eq!(router.undispatched.len(), 0);
        counted(&router, org, 0).await;
    }

    /// A call that ends at any point around its operation's dispatch, as a
    /// caller that hangs up does, leaves nothing behind; one that waits is
    /// answered.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn calls_ending_around_their_dispatch_leave_nothing() {
        let router = Arc::new(ActorRouter::new());
        let org = Some(Uuid::new_v4());
        let worker = {
            let router = router.clone();
            tokio::spawn(async move {
                loop {
                    let ops = router
                        .poll_operations(
                            "test-worker",
                            16,
                            Duration::from_millis(50),
                            &test_handlers(),
                        )
                        .await
                        .unwrap();
                    for op in ops {
                        complete_ok(&router, &op.operation_id).await;
                    }
                }
            })
        };
        let (mut answered, mut ended) = (0, 0);
        for n in 0..400u64 {
            let call = async {
                let (id, answer) = invoke_as(&router, org, KEY).await?;
                let mut waiting = GiveUpOnEnd {
                    router: router.clone(),
                    operation_id: Some(id),
                };
                let result = answer.await;
                waiting.operation_id = None;
                OrcherResult::Ok(result)
            };
            // Ended after a different time each time, with the dispatcher and
            // the worker running beside it, so that some end before their
            // operation is dispatched, some just as it is, and some after a
            // worker took it.
            let mut call = std::pin::pin!(call);
            let end_at = std::time::Instant::now()
                + if n % 4 == 0 {
                    Duration::from_secs(5)
                } else {
                    Duration::from_micros(n % 300)
                };
            loop {
                if let std::task::Poll::Ready(result) = futures::poll!(call.as_mut()) {
                    assert!(result.expect("admitted").expect("answered").is_ok());
                    answered += 1;
                    break;
                }
                if std::time::Instant::now() >= end_at {
                    assert!(
                        n % 4 != 0,
                        "call {n} not answered: {} not dispatched, {} dispatched",
                        router.undispatched.len(),
                        router.pending_results_count()
                    );
                    ended += 1;
                    break;
                }
                tokio::task::yield_now().await;
            }
        }
        assert!(
            answered >= 100 && ended > 0,
            "{answered} answered, {ended} ended"
        );
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while router.undispatched.len() + router.pending_results_count() > 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "{} not dispatched and {} dispatched left",
                router.undispatched.len(),
                router.pending_results_count()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        counted(&router, org, 0).await;
        worker.abort();
    }

    /// Gives up a call's operation when the call ends without its answer,
    /// as the gRPC handler does.
    struct GiveUpOnEnd {
        router: Arc<ActorRouter>,
        operation_id: Option<String>,
    }

    impl Drop for GiveUpOnEnd {
        fn drop(&mut self) {
            if let Some(id) = self.operation_id.take() {
                let router = self.router.clone();
                tokio::spawn(async move {
                    router.give_up(&id).await;
                });
            }
        }
    }

    /// An organization keeps a bounded number of empty queues.
    #[tokio::test]
    async fn new_keys_given_up_leave_a_bounded_number_of_queues() {
        let router = ActorRouter::new();
        let org = Some(Uuid::new_v4());
        let calls = LINGERING_QUEUES_PER_ORGANIZATION + 500;
        for n in 0..calls {
            let (id, rx) = invoke_as(&router, org, &format!("key-{n}"))
                .await
                .expect("admitted");
            // Its caller goes at once: dropped at dispatch, or withdrawn if
            // already dispatched, as the gRPC handler does.
            drop(rx);
            router.give_up(&id).await;
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while router.open_queues() > LINGERING_QUEUES_PER_ORGANIZATION + 1 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "{} queues open after {calls} given-up calls",
                router.open_queues()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        counted(&router, org, 0).await;
    }

    #[tokio::test]
    async fn a_name_too_long_is_refused() {
        let router = ActorRouter::new();
        let long = "k".repeat(MAX_NAME_BYTES + 1);
        let refused = invoke_as(&router, None, &long).await.expect_err("too long");
        assert!(
            matches!(
                refused,
                orcher_common::error::OrcherError::Validation { .. }
            ),
            "{refused}"
        );
        assert_eq!(router.open_queues(), 0);
        assert_eq!(router.allowance().used(None), (0, 0));
        invoke_as(&router, None, &"k".repeat(MAX_NAME_BYTES))
            .await
            .expect("at the limit");
    }
}
