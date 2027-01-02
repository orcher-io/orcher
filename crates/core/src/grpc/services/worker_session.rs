//! Worker sessions: the stream transport for workers (`WorkerSession.Open`).
//!
//! A worker process opens one stream, says who it is (`SessionHello`), and
//! grants credits per kind of work and queue. The engine pushes work against
//! those credits, and the worker sends its outcomes on the same stream.
//!
//! # One delivery path
//!
//! A session does not hand out work by a path of its own. For each kind of
//! work and queue it has credit on, it keeps one request open on the very
//! poll a polling worker would send (`PollWorkflowExecutions`,
//! `PollTaskExecutions`, `PollActorOperation`), asking for as many items as
//! the credit allows, and pushes what comes back. Every outcome is handed to
//! the handler of the call of the same name. Both are made with the stream's
//! own metadata and extensions, so authentication, the tenant, the fairness
//! gate, claims, liveness and forwarding to a run's owner are exactly what
//! they are for a poll, and whatever improves delivery improves it for both
//! transports at once.
//!
//! What the session adds is that a worker holds one connection instead of a
//! poll per queue and kind, that it asks for work only while it has room
//! (credit), so the engine never parks a poll for a worker that cannot take
//! anything, and that there is one request per queue and kind racing for new
//! work per process rather than one per poller.
//!
//! # Liveness
//!
//! A session counts its worker process as polling every queue it has granted
//! credit on, for as long as the stream is open, so a worker with every slot
//! busy is not taken for gone. When the stream ends the counts end with it,
//! and the existing disconnect handling releases what the process held, after
//! the same grace as for a polling worker (reported to the worker as
//! `resume_window`). Claims are the process's, not the stream's: a worker
//! that reconnects within the window, to this engine or another, keeps them,
//! and its hello names the session it resumes. It is told `resumed` true
//! unless they were released after that session opened, which every engine
//! can tell from the process's record (see
//! `WorkerInstanceRepository::open_session`).
//!
//! Served only when the engine is configured to (off by default): an engine
//! that does not serve it answers `Open` with UNIMPLEMENTED, and the worker
//! polls.

use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::{Stream, StreamExt};
use orcher_proto::orcher::v1::{
    actor_service_server::ActorService as _,
    engine_message,
    execution_service_server::ExecutionService as _,
    session_reply, worker_message,
    worker_service_server::WorkerService as _,
    worker_session_server::{WorkerSession, WorkerSessionServer},
    ActorOperation, CancelRequested, DeregisterHandlersRequest, DeregisterWorkerRequest,
    DrainRequested, EngineMessage, HeartbeatRequest, HeldRuns, PollActorOperationRequest,
    PollTaskExecutionRequest, PollTaskExecutionResponse, PollTaskExecutionsRequest,
    PollWorkflowExecutionRequest, PollWorkflowExecutionResponse, PollWorkflowExecutionsRequest,
    Pong, RegisterHandlersRequest, RegisterWorkerRequest, ReleaseTask,
    ReleaseWorkflowExecutionRequest, SessionAccepted, SessionError, SessionHello, SessionReply,
    ShutdownWorkerRequest, WorkKind, WorkerHeartbeatRequest, WorkerLoadMetrics, WorkerMessage,
    WorkerRegistrationStatus, WorkerStatus,
};
use orcher_proto::tonic::{
    self, metadata::MetadataMap, Extensions, Request, Response, Status, Streaming,
};
use orcher_storage::repositories::domains::worker::{PollKind, WorkerInstanceRepository};
use tokio::sync::{mpsc, watch, Notify};
use tokio::task::JoinSet;
use tracing::{debug, info, warn};
use uuid::Uuid;

use super::actor::ActorServiceImpl;
use super::execution::ExecutionService;
use super::worker::WorkerServiceImpl;
use orcher_monitoring::metrics::polling::over_stream;
use orcher_monitoring::metrics::worker_session::{self as session_metrics, HandedBack, SessionEnd};
use orcher_proto::orcher::v1::cancel_requested;

mod cancels;
use crate::grpc::connections::Call;
use crate::grpc::service_auth::{ServiceIdentity, ServiceOperation};
use crate::worker::liveness::PollPresence;
use crate::worker::registry::WorkerTransport;

/// The session protocol version this engine speaks.
pub const SESSION_VERSION: u32 = 1;

/// The most items one request on the poll path asks for, as a poll's own cap.
const MAX_ITEMS_PER_REQUEST: u32 = 16;

/// The most requests on the poll path one ledger keeps open at once, each
/// for its share of the credit: as many as a polling worker keeps polls per
/// kind (sdk-core's default pollers). With one, a ledger under load claimed
/// one batch at a time, where a polling worker claims four at once, and
/// credit granted while that one request waited could not widen it.
const CLAIMS_PER_LEDGER: usize = 4;

/// The most workflow queues of one session that it also asks the other
/// engines for, which bounds the requests a session keeps on each of them.
/// A session's further queues are served by this engine and by relays, as
/// before.
const QUEUES_ASKED_ELSEWHERE: usize = 64;

/// How often a session looks again at which other engines there are, to ask
/// each of them for activations too.
const OTHER_ENGINES_EVERY: Duration = if cfg!(test) {
    Duration::from_millis(50)
} else {
    Duration::from_secs(5)
};

/// The most held runs passed on to the poll path, as `HeldRuns` reads them.
const MAX_HELD_RUNS: usize = 1000;

/// Past this many remembered activation queues, a session forgets those
/// older than [`ACTIVATION_QUEUE_AGE`]: activations the worker never answered
/// on it, whose claims ran out. Forgetting one only means its completion,
/// should one still come, gets no extra task slots.
const MAX_ACTIVATION_QUEUES: usize = 1024;

/// How long a session remembers the queue of an activation it pushed and
/// the worker has not answered; long past any claim's life.
const ACTIVATION_QUEUE_AGE: Duration = Duration::from_secs(600);

/// Messages queued for the worker before the session stops reading more.
const OUTBOUND_BUFFER: usize = 256;

/// How long a stream may stay open before it says hello.
const HELLO_TIMEOUT: Duration = Duration::from_secs(10);

/// The most of a worker's messages a session answers at once. At it, or at
/// [`MAX_ANSWER_BYTES`], the session reads no more from the worker until an
/// answer is done; it still hears the engine stop, cancels and its answers.
const MAX_ANSWERS: usize = 1024;

/// The most bytes of the worker's messages a session holds while it answers
/// them (see [`MAX_ANSWERS`]). One message may take it past.
const MAX_ANSWER_BYTES: usize = 128 << 20;

/// The most task queues, of every kind of work, one session may take work
/// from. Each is served by requests of its own.
const MAX_SESSION_QUEUES: usize = 256;

/// The longest task queue name a session takes, in bytes: 255 characters,
/// as the engine stores them, of up to four bytes each.
const MAX_QUEUE_BYTES: usize = 1024;

/// The most runs a worker may say it holds on one session, and the most
/// tasks or activations one message may say it holds.
const MAX_HELD: usize = 100_000;

/// The longest run or execution id a worker may say it holds, in bytes.
const MAX_HELD_ID_BYTES: usize = 1024;

/// The longest task token a worker may say it holds, in bytes: a signed
/// token carries a task id of up to 255 characters, encoded.
const MAX_HELD_TOKEN_BYTES: usize = 4096;

/// How long a credential check of an open session may take before it counts
/// as one that could not be made.
const CREDENTIAL_CHECK_TIMEOUT: Duration = Duration::from_secs(10);

/// How long after a check that finds a credential refused as revoked still
/// valid it is checked once more, before the session ends with the refusal:
/// time for this engine to hear of the revocation.
const REFUSAL_RECHECK_AFTER: Duration = Duration::from_secs(1);

/// Within how long every session checks its credential once revocations may
/// have been missed.
const EVERYONE_CHECKS_WITHIN: Duration = Duration::from_secs(3);

/// How soon a credential check that could not be made is tried again.
const CREDENTIAL_CHECK_RETRY: Duration = if cfg!(test) {
    Duration::from_millis(100)
} else {
    Duration::from_secs(5)
};

/// How a session is served.
#[derive(Debug, Clone)]
pub struct SessionSettings {
    /// How often the worker should send something when idle.
    pub keepalive: Duration,
    /// How long a dropped session's claims are kept: the engine's disconnect
    /// grace, reported to the worker.
    pub resume_window: Duration,
    /// How long each request on the poll path waits for work before it is
    /// sent again.
    pub poll_wait: Duration,
    /// Where worker processes are recorded, which tells a worker that
    /// reconnects whether its claims are still held, so it resumes its
    /// session. `None`: every session is new, and `resumed` is false.
    pub worker_instances: Option<WorkerInstanceRepository>,
    /// How often a session keeps its actor handler registration alive: well
    /// within the registry's heartbeat timeout (30 seconds by default), past
    /// twice which a registration is removed.
    pub actor_heartbeat: Duration,
    /// How long to wait before asking again after the poll path failed with
    /// an error worth retrying.
    pub retry_after: Duration,
    /// Tells every session when the engine is stopping.
    pub stop: EngineStop,
    /// How long after the engine begins to stop a worker has to leave its
    /// session. A worker that reads the stream leaves it as soon as it reads
    /// the drain request; one still on it then is taken to have stopped
    /// reading (a frozen process, a lost network), and the session is closed,
    /// with its connection when nothing else is served on it.
    pub move_timeout: Duration,
    /// How long, once the session has asked its worker to drain, the worker
    /// has to end the stream. A worker that reads the stream ends it as soon
    /// as it reads the request, a round trip later; one that has not by then
    /// is taken to have stopped reading, and the session is closed without
    /// waiting out the rest of `move_timeout`. Counted from when the session
    /// began to send the request, so a worker whose stream is too full to
    /// take it counts as not reading too. As long as the connections' quiet
    /// time, so that the connection of a worker that has read nothing since
    /// the request is closed as soon as the session is.
    pub drain_answer_timeout: Duration,
    /// The requests all of this engine's sessions keep on the other engines,
    /// bounded per engine and queue.
    pub asked_elsewhere: AskedElsewhere,
    /// How often an open session checks its credential again, as the
    /// worker's next call would (and at its expiry, if it has one).
    pub credential_check: Duration,
}

/// The most requests this engine's sessions keep at once on one other engine
/// for one queue of one tenant, together. More sessions on a queue share
/// them, so what other engines are asked grows with engines and queues, not
/// with sessions.
const REQUESTS_PER_ENGINE_AND_QUEUE: usize = 16;

/// Which queue of which engine a request elsewhere asks: the engine, the
/// tenant, the namespace, the queue and the workers' version.
type AskedQueue = (String, Option<Uuid>, String, String, String);

/// The requests this engine's sessions keep on other engines, by the queue
/// they ask.
#[derive(Debug, Clone, Default)]
pub struct AskedElsewhere(Arc<std::sync::Mutex<Asked>>);

#[derive(Debug, Default)]
struct Asked {
    queues: HashMap<AskedQueue, Arc<tokio::sync::Semaphore>>,
    /// How many queues there were after the last sweep.
    swept_at: usize,
}

impl AskedElsewhere {
    /// The requests that may ask `queue` at once.
    fn requests(&self, queue: AskedQueue) -> Arc<tokio::sync::Semaphore> {
        let mut asked = self.0.lock().unwrap_or_else(|e| e.into_inner());
        // Queues nothing asks any more are forgotten once there are twice as
        // many as after the last sweep.
        if asked.queues.len() >= (2 * asked.swept_at).max(1024) {
            asked
                .queues
                .retain(|_, requests| Arc::strong_count(requests) > 1);
            asked.swept_at = asked.queues.len();
        }
        Arc::clone(asked.queues.entry(queue).or_insert_with(|| {
            Arc::new(tokio::sync::Semaphore::new(REQUESTS_PER_ENGINE_AND_QUEUE))
        }))
    }
}

/// The engine stopping, as its sessions hear of it.
///
/// A gRPC server stops only once every call has ended, and a session's
/// stream never ends by itself. So when the engine stops, each open session
/// stops taking work and asks its worker to drain (`DrainRequested`): the
/// worker ends the stream and opens one through another engine, resuming the
/// session there, so the work it holds stays its own. A session still open at
/// the close-by time is closed by the engine, its claims kept for the resume
/// window as for any dropped stream. New sessions are refused with
/// UNAVAILABLE, which a worker retries elsewhere.
#[derive(Debug, Clone)]
pub struct EngineStop(Arc<watch::Sender<Option<tokio::time::Instant>>>);

impl Default for EngineStop {
    fn default() -> Self {
        Self(Arc::new(watch::channel(None).0))
    }
}

impl EngineStop {
    /// The engine is stopping: every session is to end by `close_by`.
    pub fn stop(&self, close_by: tokio::time::Instant) {
        self.0.send_if_modified(|stopping| {
            let first = stopping.is_none();
            if first {
                *stopping = Some(close_by);
            }
            first
        });
    }

    /// When sessions are to end by, once the engine is stopping.
    fn close_by(&self) -> Option<tokio::time::Instant> {
        *self.0.borrow()
    }

    fn subscribe(&self) -> watch::Receiver<Option<tokio::time::Instant>> {
        self.0.subscribe()
    }
}

impl Default for SessionSettings {
    fn default() -> Self {
        Self {
            keepalive: Duration::from_secs(30),
            resume_window: Duration::from_secs(2),
            poll_wait: Duration::from_secs(30),
            retry_after: Duration::from_secs(1),
            worker_instances: None,
            actor_heartbeat: Duration::from_secs(10),
            stop: EngineStop::default(),
            move_timeout: Duration::from_secs(10),
            drain_answer_timeout: crate::grpc::connections::QUIET,
            asked_elsewhere: AskedElsewhere::default(),
            credential_check: Duration::from_secs(30),
        }
    }
}

/// The stream's caller: its metadata and extensions, given to every request
/// the session makes on its behalf, so each is authenticated, scoped to its
/// tenant and tied to its connection as the worker's own call would be.
#[derive(Clone)]
pub(crate) struct Caller {
    metadata: MetadataMap,
    extensions: Extensions,
}

impl Caller {
    fn request<T>(&self, message: T) -> Request<T> {
        Request::from_parts(self.metadata.clone(), self.extensions.clone(), message)
    }

    /// The caller, for the requests made from one of its messages: holding
    /// the room that message's bytes take in the receive budget, for the
    /// handler to keep while it keeps them.
    fn holding(&self, received: crate::grpc::receive_budget::Received) -> Self {
        let mut extensions = self.extensions.clone();
        extensions.insert(crate::grpc::receive_budget::ReceivedBytes::holding(
            received,
        ));
        Self {
            metadata: self.metadata.clone(),
            extensions,
        }
    }

    fn organization_id(&self) -> Option<Uuid> {
        crate::grpc::tenant::organization_from_metadata(&self.metadata)
    }
}

/// What a session asks of the engine: the poll path, the outcome handlers
/// and the registries. [`Engine`] is the real one; tests use their own.
#[async_trait]
pub(crate) trait Delivery: Send + Sync + 'static {
    /// Up to `max` workflow activations, as `PollWorkflowExecutions`.
    async fn activations(
        &self,
        caller: &Caller,
        poll: PollWorkflowExecutionRequest,
        max: u32,
    ) -> Result<Vec<PollWorkflowExecutionResponse>, Status>;

    /// The other engines of the cluster, by node id, which claim the runs
    /// on their own shards.
    fn other_engines(&self) -> Vec<String> {
        Vec::new()
    }

    /// One workflow activation claimed by the engine `node` from its own
    /// shards, as `PollWorkflowExecution` sent there. `None` when it cannot
    /// be asked now.
    async fn activation_on(
        &self,
        _caller: &Caller,
        _node: &str,
        _poll: PollWorkflowExecutionRequest,
    ) -> Option<Result<PollWorkflowExecutionResponse, Status>> {
        None
    }

    /// Up to `max` tasks, as `PollTaskExecutions`.
    async fn tasks(
        &self,
        caller: &Caller,
        poll: PollTaskExecutionRequest,
        max: u32,
    ) -> Result<Vec<PollTaskExecutionResponse>, Status>;

    /// Actor operations, as `PollActorOperation`.
    async fn actor_operations(
        &self,
        caller: &Caller,
        poll: PollActorOperationRequest,
    ) -> Result<Vec<ActorOperation>, Status>;

    /// Handle one outcome or state call, as the call of the same name, and
    /// return its answer. Never given hello, credits, held, ping, drain or
    /// load.
    async fn handle(
        &self,
        caller: &Caller,
        message: worker_message::Message,
    ) -> Result<Option<session_reply::Answer>, Status>;

    /// Count the running tasks of `tokens` as heard from, as their
    /// heartbeats would: while the session's next message, with the
    /// heartbeats behind it, waits for room in the receive budget.
    async fn keep_tasks_alive(&self, _caller: &Caller, _tokens: Vec<Vec<u8>>) {}

    /// Register the worker's actor handlers, if it declared any.
    async fn register_handlers(
        &self,
        caller: &Caller,
        hello: &SessionHello,
    ) -> Result<Option<String>, Status>;

    /// Keep the actor handler registration `registration_id` alive, as a
    /// polling worker's heartbeat does. False when it is no longer
    /// registered (it lapsed, or was ended), and is to be made again.
    async fn heartbeat_handlers(
        &self,
        caller: &Caller,
        hello: &SessionHello,
        registration_id: &str,
    ) -> bool;

    /// End the actor handler registration `registration_id`: its polls end
    /// at once, handed nothing.
    async fn deregister_handlers(
        &self,
        caller: &Caller,
        hello: &SessionHello,
        registration_id: &str,
    );

    /// Watch the task `token` names, sending the token to `to` once a
    /// cancellation stops it, until the returned guard is dropped.
    fn watch_cancel(
        &self,
        token: &[u8],
        to: mpsc::UnboundedSender<Vec<u8>>,
    ) -> Option<cancels::Watching>;

    /// Open the session `hello` asks for: its id, and whether it resumes
    /// the earlier session `hello.resume_session_id` names, whose claims are
    /// then still held for the worker. See [`session_id`].
    async fn open_session(&self, caller: &Caller, hello: &SessionHello) -> (String, bool);

    /// Register the worker as serving `task_queue` (empty for a worker that
    /// serves only actors). Returns the registration's id, if it was
    /// registered.
    async fn register(
        &self,
        caller: &Caller,
        hello: &SessionHello,
        task_queue: &str,
    ) -> Result<Option<String>, Status>;

    /// Report the worker's load against its registration.
    async fn load(
        &self,
        caller: &Caller,
        hello: &SessionHello,
        registration_id: &str,
        load: WorkerLoadMetrics,
        draining: bool,
    );

    /// The worker is shutting down: no more work to its polls.
    async fn drain(&self, caller: &Caller, hello: &SessionHello);

    /// The session ended: end the worker's registration.
    async fn deregister(&self, caller: &Caller, hello: &SessionHello, registration_id: &str);

    /// The task attempts the worker's process was handed before
    /// `started_before` (microseconds since the epoch, by the database's
    /// clock) and that are still started, as their task tokens.
    async fn tasks_started_before(
        &self,
        caller: &Caller,
        hello: &SessionHello,
        started_before: i64,
    ) -> Result<Vec<Vec<u8>>, Status>;

    /// Hand back a started task attempt, uncounted, for another worker.
    async fn release_task(&self, caller: &Caller, task_token: Vec<u8>, reason: &str);

    /// Hand out again, uncounted, the activations the worker's process was
    /// handed before `claimed_before` (microseconds since the epoch, by the
    /// database's clock) and has not answered, but for those of the runs in
    /// `held`. How many were.
    async fn release_unheld_activations(
        &self,
        caller: &Caller,
        hello: &SessionHello,
        claimed_before: i64,
        held: &[String],
    ) -> Result<usize, Status>;

    /// Count the worker process as polling `queue` (a task queue, and what
    /// for) until the returned presence is dropped; with no queue, as polling
    /// none, for a session that serves actor operations.
    fn presence(
        &self,
        caller: &Caller,
        hello: &SessionHello,
        queue: Option<(&str, PollKind)>,
    ) -> Option<PollPresence>;

    /// The session was ended because its credential no longer holds: its
    /// connection counts as closed for the worker process, so, with nothing
    /// else keeping it connected, what it holds is released after the
    /// disconnect grace rather than at its timeouts.
    fn cut_off(&self, _caller: &Caller, _hello: &SessionHello) {}

    /// Another engine claimed work for the session's worker process, which
    /// is handed on to it now: the process is seen now. That engine does not
    /// count what this one relays.
    fn handed_work(&self, _caller: &Caller, _hello: &SessionHello) {}
}

/// The engine's services, as a session uses them.
pub(crate) struct Engine {
    execution: Arc<ExecutionService>,
    actors: Option<ActorServiceImpl>,
    workers: Option<WorkerServiceImpl>,
    cancels: Arc<cancels::CancelWatch>,
    instances: Option<WorkerInstanceRepository>,
}

/// A session's id: a random part, then `@` and when it opened, by the
/// database's clock, in microseconds since the Unix epoch. When the worker
/// resumes it, the engine it reaches, whichever that is, compares that time
/// with when the process's claims were last released. Opaque to the worker.
mod session_id {
    use uuid::Uuid;

    /// A new session's id, for a session opened at `opened_at`.
    pub(super) fn new(opened_at: i64) -> String {
        format!("{}@{opened_at}", Uuid::new_v4().simple())
    }

    /// When the session `id` opened; `None` for an id this engine did not
    /// issue, which then resumes nothing.
    pub(super) fn opened_at(id: &str) -> Option<i64> {
        let (random, opened_at) = id.split_once('@')?;
        Uuid::try_parse(random).ok()?;
        opened_at.parse().ok().filter(|at: &i64| *at > 0)
    }
}

impl Engine {
    fn actors(&self) -> Result<&ActorServiceImpl, Status> {
        self.actors
            .as_ref()
            .ok_or_else(|| Status::unimplemented("this engine does not serve actors"))
    }
}

#[async_trait]
impl Delivery for Engine {
    async fn activations(
        &self,
        caller: &Caller,
        poll: PollWorkflowExecutionRequest,
        max: u32,
    ) -> Result<Vec<PollWorkflowExecutionResponse>, Status> {
        let request = caller.request(PollWorkflowExecutionsRequest {
            poll: Some(poll),
            max_items: max,
        });
        Ok(self
            .execution
            .poll_workflow_executions(request)
            .await?
            .into_inner()
            .executions)
    }

    fn other_engines(&self) -> Vec<String> {
        self.execution.other_engines()
    }

    async fn activation_on(
        &self,
        caller: &Caller,
        node: &str,
        poll: PollWorkflowExecutionRequest,
    ) -> Option<Result<PollWorkflowExecutionResponse, Status>> {
        self.execution
            .poll_workflow_execution_on(node, caller.request(poll))
            .await
            .map(|answer| answer.map(Response::into_inner))
    }

    async fn tasks(
        &self,
        caller: &Caller,
        poll: PollTaskExecutionRequest,
        max: u32,
    ) -> Result<Vec<PollTaskExecutionResponse>, Status> {
        let request = caller.request(PollTaskExecutionsRequest {
            poll: Some(poll),
            max_items: max,
        });
        Ok(self
            .execution
            .poll_task_executions(request)
            .await?
            .into_inner()
            .tasks)
    }

    async fn actor_operations(
        &self,
        caller: &Caller,
        poll: PollActorOperationRequest,
    ) -> Result<Vec<ActorOperation>, Status> {
        Ok(self
            .actors()?
            .poll_actor_operation(caller.request(poll))
            .await?
            .into_inner()
            .operations)
    }

    async fn keep_tasks_alive(&self, caller: &Caller, tokens: Vec<Vec<u8>>) {
        self.execution
            .keep_tasks_alive(caller.request(tokens))
            .await;
    }

    async fn handle(
        &self,
        caller: &Caller,
        message: worker_message::Message,
    ) -> Result<Option<session_reply::Answer>, Status> {
        use session_reply::Answer as A;
        use worker_message::Message as M;
        let exec = &self.execution;
        let answer = match message {
            M::CompleteWorkflow(m) => A::CompleteWorkflow(
                exec.complete_workflow_execution(caller.request(m))
                    .await?
                    .into_inner(),
            ),
            M::FailWorkflow(m) => A::FailWorkflow(
                exec.fail_workflow_execution(caller.request(m))
                    .await?
                    .into_inner(),
            ),
            M::ReleaseWorkflow(m) => A::ReleaseWorkflow(
                exec.release_workflow_execution(caller.request(m))
                    .await?
                    .into_inner(),
            ),
            M::ReadJournal(m) => A::ReadJournal(
                exec.read_activation_journal(caller.request(m))
                    .await?
                    .into_inner(),
            ),
            M::CheckpointWorkflows(m) => A::CheckpointWorkflows(
                exec.checkpoint_workflow_execution(caller.request(m))
                    .await?
                    .into_inner(),
            ),
            M::RespondQuery(m) => A::RespondQuery(
                exec.respond_query_task(caller.request(m))
                    .await?
                    .into_inner(),
            ),
            M::RespondUpdate(m) => A::RespondUpdate(
                exec.respond_update_task(caller.request(m))
                    .await?
                    .into_inner(),
            ),
            M::ReplayVerdict(m) => A::ReplayVerdict(
                exec.record_replay_verdict(caller.request(m))
                    .await?
                    .into_inner(),
            ),
            M::CompleteTask(m) => A::CompleteTask(
                exec.complete_task_execution(caller.request(m))
                    .await?
                    .into_inner(),
            ),
            M::FailTask(m) => A::FailTask(
                exec.fail_task_execution(caller.request(m))
                    .await?
                    .into_inner(),
            ),
            M::CancelTask(m) => A::CancelTask(
                exec.cancel_task_execution(caller.request(m))
                    .await?
                    .into_inner(),
            ),
            M::TaskHeartbeats(m) => A::TaskHeartbeats(
                exec.record_task_heartbeats(caller.request(m))
                    .await?
                    .into_inner(),
            ),
            M::AppendStream(m) => A::AppendStream(
                exec.append_run_stream(caller.request(m))
                    .await?
                    .into_inner(),
            ),
            M::CompleteActorOperation(m) => A::CompleteActorOperation(
                self.actors()?
                    .complete_actor_operation(caller.request(m))
                    .await?
                    .into_inner(),
            ),
            M::GetState(m) => A::GetState(
                self.actors()?
                    .get_state(caller.request(m))
                    .await?
                    .into_inner(),
            ),
            M::SetState(m) => A::SetState(
                self.actors()?
                    .set_state(caller.request(m))
                    .await?
                    .into_inner(),
            ),
            M::DeleteState(m) => A::DeleteState(
                self.actors()?
                    .delete_state(caller.request(m))
                    .await?
                    .into_inner(),
            ),
            M::ListStateKeys(m) => A::ListStateKeys(
                self.actors()?
                    .list_state_keys(caller.request(m))
                    .await?
                    .into_inner(),
            ),
            M::ReleaseTask(m) => {
                exec.release_task_attempt(caller.request(m)).await?;
                return Ok(None);
            }
            M::ReleaseActorOperation(m) => {
                self.actors()?
                    .release_actor_operation(caller.request(m))
                    .await?;
                return Ok(None);
            }
            M::Hello(_) | M::Credits(_) | M::Held(_) | M::Ping(_) | M::Drain(_) | M::Load(_) => {
                return Ok(None)
            }
        };
        Ok(Some(answer))
    }

    async fn register_handlers(
        &self,
        caller: &Caller,
        hello: &SessionHello,
    ) -> Result<Option<String>, Status> {
        if hello.actor_handlers.is_empty() {
            return Ok(None);
        }
        let registered = self
            .actors()?
            .register_handlers(caller.request(RegisterHandlersRequest {
                service_id: hello.worker_instance_id.clone(),
                handlers: hello.actor_handlers.clone(),
                metadata: hello.metadata.clone(),
                namespace: hello.namespace.clone(),
                // A session's hello names none: the engine's own waits.
                heartbeat_interval: None,
            }))
            .await?
            .into_inner();
        Ok(Some(registered.registration_id).filter(|id| registered.success && !id.is_empty()))
    }

    async fn heartbeat_handlers(
        &self,
        caller: &Caller,
        hello: &SessionHello,
        registration_id: &str,
    ) -> bool {
        let Ok(actors) = self.actors() else {
            return false;
        };
        match actors
            .heartbeat(caller.request(HeartbeatRequest {
                service_id: hello.worker_instance_id.clone(),
                registration_id: registration_id.to_string(),
                status: WorkerStatus::Healthy as i32,
                metrics: None,
                namespace: hello.namespace.clone(),
            }))
            .await
        {
            Ok(answer) => answer.into_inner().success,
            Err(e) => {
                // Not known to have lapsed: kept, and tried again.
                debug!(error = %e, "worker session: the actor registration's heartbeat failed");
                true
            }
        }
    }

    async fn deregister_handlers(
        &self,
        caller: &Caller,
        hello: &SessionHello,
        registration_id: &str,
    ) {
        let Ok(actors) = self.actors() else {
            return;
        };
        if let Err(e) = actors
            .deregister_handlers_of_ended_session(caller.request(DeregisterHandlersRequest {
                service_id: hello.worker_instance_id.clone(),
                registration_id: registration_id.to_string(),
                namespace: hello.namespace.clone(),
            }))
            .await
        {
            debug!(error = %e, "worker session: ending the actor registration refused");
        }
    }

    fn watch_cancel(
        &self,
        token: &[u8],
        to: mpsc::UnboundedSender<Vec<u8>>,
    ) -> Option<cancels::Watching> {
        self.cancels.watch(token, to)
    }

    async fn open_session(&self, caller: &Caller, hello: &SessionHello) -> (String, bool) {
        let Some(instances) = &self.instances else {
            return (Uuid::new_v4().to_string(), false);
        };
        let organization = crate::grpc::tenant::organization_from_metadata(&caller.metadata)
            .unwrap_or_else(Uuid::nil);
        let resumes = (!hello.resume_session_id.is_empty())
            .then(|| session_id::opened_at(&hello.resume_session_id))
            .flatten();
        match instances
            .open_session(
                organization,
                &hello.namespace,
                &hello.worker_instance_id,
                &hello.identity,
                resumes,
            )
            .await
        {
            Ok((opened_at, resumed)) => (session_id::new(opened_at), resumed),
            Err(e) => {
                // Not known to be held, so not resumed: the worker drops
                // what it held, and anything still held for it is released
                // or times out as for any worker that went away.
                warn!(error = %e, "worker session: could not record its opening");
                (Uuid::new_v4().to_string(), false)
            }
        }
    }

    async fn register(
        &self,
        caller: &Caller,
        hello: &SessionHello,
        task_queue: &str,
    ) -> Result<Option<String>, Status> {
        let Some(workers) = &self.workers else {
            return Ok(None);
        };
        let registered = workers
            .register_worker_over(
                caller.request(RegisterWorkerRequest {
                    service_id: hello.worker_instance_id.clone(),
                    identity: hello.identity.clone(),
                    task_queue: task_queue.to_string(),
                    namespace: hello.namespace.clone(),
                    capabilities: hello.capabilities.clone(),
                    metadata: hello.metadata.clone(),
                    version_id: hello.version_id.clone(),
                }),
                WorkerTransport::Stream,
            )
            .await?
            .into_inner();
        Ok(Some(registered.registration_id).filter(|id| registered.success && !id.is_empty()))
    }

    async fn load(
        &self,
        caller: &Caller,
        hello: &SessionHello,
        registration_id: &str,
        load: WorkerLoadMetrics,
        draining: bool,
    ) {
        let Some(workers) = &self.workers else {
            return;
        };
        let status = if draining {
            WorkerRegistrationStatus::Draining
        } else {
            WorkerRegistrationStatus::Healthy
        };
        if let Err(e) = workers
            .worker_heartbeat(caller.request(WorkerHeartbeatRequest {
                service_id: hello.worker_instance_id.clone(),
                registration_id: registration_id.to_string(),
                status: status.into(),
                metrics: Some(load),
            }))
            .await
        {
            debug!(error = %e, "worker session: load report refused");
        }
    }

    async fn drain(&self, caller: &Caller, hello: &SessionHello) {
        if let Err(e) = self
            .execution
            .shutdown_worker(caller.request(ShutdownWorkerRequest {
                namespace: hello.namespace.clone(),
                identity: hello.identity.clone(),
                worker_instance_id: hello.worker_instance_id.clone(),
                task_queues: Vec::new(),
            }))
            .await
        {
            warn!(error = %e, "worker session: shutdown refused");
        }
    }

    async fn tasks_started_before(
        &self,
        caller: &Caller,
        hello: &SessionHello,
        started_before: i64,
    ) -> Result<Vec<Vec<u8>>, Status> {
        // No organization on an engine without authentication: its tasks
        // carry none either.
        let organization = caller.organization_id();
        let Some(before) =
            orcher_common::types::time::Timestamptz::from_microsecond(started_before)
        else {
            return Ok(Vec::new());
        };
        let tokens = self
            .execution
            .tasks_started_by_instance(organization, &hello.worker_instance_id, before)
            .await?;
        Ok(tokens.into_iter().map(String::into_bytes).collect())
    }

    async fn release_unheld_activations(
        &self,
        caller: &Caller,
        hello: &SessionHello,
        claimed_before: i64,
        held: &[String],
    ) -> Result<usize, Status> {
        let Some(before) =
            orcher_common::types::time::Timestamptz::from_microsecond(claimed_before)
        else {
            return Ok(0);
        };
        self.execution
            .release_unheld_activations(
                caller.organization_id(),
                &hello.namespace,
                &hello.worker_instance_id,
                before,
                held,
            )
            .await
    }

    async fn release_task(&self, caller: &Caller, task_token: Vec<u8>, reason: &str) {
        if let Err(e) = self
            .execution
            .release_task_attempt(caller.request(ReleaseTask {
                task_token,
                reason: reason.to_string(),
            }))
            .await
        {
            // Left as it is: it times out as for any worker that went away.
            debug!(error = %e, "worker session: could not hand back a task the worker no longer holds");
        }
    }

    async fn deregister(&self, caller: &Caller, hello: &SessionHello, registration_id: &str) {
        let Some(workers) = &self.workers else {
            return;
        };
        if let Err(e) = workers
            .deregister_worker(caller.request(DeregisterWorkerRequest {
                service_id: hello.worker_instance_id.clone(),
                registration_id: registration_id.to_string(),
            }))
            .await
        {
            debug!(error = %e, "worker session: deregistration refused");
        }
    }

    fn presence(
        &self,
        caller: &Caller,
        hello: &SessionHello,
        queue: Option<(&str, PollKind)>,
    ) -> Option<PollPresence> {
        let connection = caller.request(()).remote_addr();
        let liveness = self.execution.worker_liveness();
        match queue {
            Some((task_queue, kind)) => liveness.polling(
                caller.organization_id(),
                &hello.namespace,
                task_queue,
                kind,
                &hello.worker_instance_id,
                &hello.identity,
                connection,
            ),
            None => liveness.present(
                caller.organization_id(),
                &hello.namespace,
                &hello.worker_instance_id,
                &hello.identity,
                connection,
            ),
        }
    }

    fn handed_work(&self, caller: &Caller, hello: &SessionHello) {
        self.execution.worker_liveness().handed_work_to(
            caller.organization_id(),
            &hello.namespace,
            &hello.worker_instance_id,
        );
    }

    fn cut_off(&self, caller: &Caller, hello: &SessionHello) {
        self.execution.worker_liveness().cut_off(
            caller.organization_id(),
            &hello.namespace,
            &hello.worker_instance_id,
            caller.request(()).remote_addr(),
        );
    }
}

/// The `WorkerSession` service.
pub struct WorkerSessionService {
    delivery: Arc<dyn Delivery>,
    settings: SessionSettings,
}

impl WorkerSessionService {
    /// Serve sessions with the engine's own services: `execution` for
    /// workflows and tasks, `actors` for actor operations, `workers` for the
    /// registration the dashboard shows. Without `actors`, actor credits and
    /// calls are refused; without `workers`, the worker is not registered.
    pub fn new(
        execution: Arc<ExecutionService>,
        actors: Option<ActorServiceImpl>,
        workers: Option<WorkerServiceImpl>,
        settings: SessionSettings,
    ) -> Self {
        Self {
            delivery: Arc::new(Engine {
                cancels: cancels::CancelWatch::new(execution.task_executions()),
                instances: settings.worker_instances.clone(),
                execution,
                actors,
                workers,
            }),
            settings,
        }
    }

    /// Serve sessions with another delivery, for tests.
    #[cfg(test)]
    pub(crate) fn with_delivery(delivery: Arc<dyn Delivery>, settings: SessionSettings) -> Self {
        Self { delivery, settings }
    }

    /// Create a gRPC server for this service.
    pub fn into_server(self) -> WorkerSessionServer<Self> {
        WorkerSessionServer::new(self)
    }
}

type Outbound = Pin<Box<dyn Stream<Item = Result<EngineMessage, Status>> + Send + 'static>>;

/// How often the tasks a session holds are counted as heard from while its
/// next message waits for room in the receive budget: well within the
/// shortest heartbeat timeout a task can have.
const KEEP_ALIVE_WHILE_WAITING: Duration = Duration::from_secs(1);

#[async_trait]
impl WorkerSession for WorkerSessionService {
    async fn open(
        &self,
        request: Request<Streaming<WorkerMessage>>,
    ) -> Result<Response<Outbound>, Status> {
        if self.settings.stop.close_by().is_some() {
            return Err(Status::unavailable(
                "this engine is shutting down: open the session through another",
            ));
        }
        // A connection carries only so many sessions: past that, the
        // worker polls for its work instead.
        if let Some(refused) = crate::grpc::receive_budget::session_refused(request.extensions()) {
            session_metrics::record_session_ended(SessionEnd::Refused);
            return Err(refused);
        }
        let (metadata, mut extensions, inbound) = request.into_parts();
        // Its place on the connection is the session's own, let go when the
        // session ends: not kept by what outlives it with its caller, as
        // ending its actor registration after the grace does.
        let place = extensions.remove::<crate::grpc::receive_budget::SessionOnConnection>();
        let caller = Caller {
            metadata,
            extensions,
        };
        let (tx, rx) = mpsc::channel(OUTBOUND_BUFFER);
        let session = Session::open(
            Arc::clone(&self.delivery),
            caller,
            self.settings.clone(),
            inbound,
            tx,
        )
        .await
        .inspect_err(|_| session_metrics::record_session_ended(SessionEnd::Refused))?;
        tokio::spawn(async move {
            session.run().await;
            drop(place);
        });
        Ok(Response::new(Box::pin(receiver_stream(rx))))
    }
}

/// Resolves once the engine is stopping.
async fn engine_stopping(stop: &EngineStop) {
    let mut stopping = stop.subscribe();
    if stopping.wait_for(Option::is_some).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// Resolves once the engine is stopping and the time its sessions are to end
/// by has come.
async fn engine_closed(stop: &EngineStop) {
    let mut stopping = stop.subscribe();
    let close_by = match stopping.wait_for(Option::is_some).await {
        Ok(close_by) => *close_by,
        Err(_) => None,
    };
    match close_by {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// Sleep until `at`, or forever when there is none.
async fn sleep_until_or_never(at: Option<tokio::time::Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

fn receiver_stream<T: Send + 'static>(
    mut rx: mpsc::Receiver<T>,
) -> impl Stream<Item = T> + Send + 'static {
    futures::stream::poll_fn(move |cx| rx.poll_recv(cx))
}

/// Check the hello and fill in its defaults.
#[allow(clippy::result_large_err)]
fn accept_hello(caller: &Caller, mut hello: SessionHello) -> Result<SessionHello, Status> {
    if hello.session_version == 0 || hello.session_version > SESSION_VERSION {
        return Err(Status::failed_precondition(format!(
            "session_version {} is not spoken here: this engine speaks 1 to {SESSION_VERSION}",
            hello.session_version
        )));
    }
    if hello.namespace.is_empty() {
        hello.namespace = "default".to_string();
    }
    if hello.identity.is_empty() {
        return Err(Status::invalid_argument("hello: identity is required"));
    }
    if crate::worker::liveness::tracked_instance(&hello.worker_instance_id).is_none() {
        return Err(Status::invalid_argument(format!(
            "hello: worker_instance_id is required, at most {} bytes",
            crate::worker::liveness::MAX_INSTANCE_ID_BYTES
        )));
    }
    if let Some(identity) = caller.extensions.get::<ServiceIdentity>() {
        crate::grpc::auth::check_operation(identity, ServiceOperation::PollWorkflowSteps).or_else(
            |_| crate::grpc::auth::check_operation(identity, ServiceOperation::PollActivityTasks),
        )?;
        crate::grpc::auth::check_namespace(identity, &hello.namespace)?;
    }
    Ok(hello)
}

/// Fill a message's namespace, identity and process from the session where
/// it leaves them empty, and refuse one that names another.
#[allow(clippy::result_large_err)]
fn fill_from_session(
    hello: &SessionHello,
    message: &mut worker_message::Message,
) -> Result<(), Status> {
    use worker_message::Message as M;
    fn same(field: &mut String, session: &str, name: &str) -> Result<(), Status> {
        if field.is_empty() {
            *field = session.to_string();
            Ok(())
        } else if field == session {
            Ok(())
        } else {
            Err(Status::invalid_argument(format!(
                "{name} {field:?} is not this session's ({session:?})"
            )))
        }
    }
    let ns = hello.namespace.as_str();
    let id = hello.identity.as_str();
    let instance = hello.worker_instance_id.as_str();
    match message {
        M::CompleteWorkflow(m) => {
            same(&mut m.namespace, ns, "namespace")?;
            same(&mut m.identity, id, "identity")?;
            same(&mut m.worker_instance_id, instance, "worker_instance_id")
        }
        M::FailWorkflow(m) => {
            same(&mut m.namespace, ns, "namespace")?;
            same(&mut m.identity, id, "identity")
        }
        M::ReleaseWorkflow(m) => {
            same(&mut m.namespace, ns, "namespace")?;
            same(&mut m.identity, id, "identity")
        }
        M::CheckpointWorkflows(m) => {
            same(&mut m.namespace, ns, "namespace")?;
            same(&mut m.identity, id, "identity")?;
            same(&mut m.worker_instance_id, instance, "worker_instance_id")
        }
        M::RespondQuery(m) => same(&mut m.namespace, ns, "namespace"),
        M::RespondUpdate(m) => same(&mut m.namespace, ns, "namespace"),
        M::ReplayVerdict(m) => {
            same(&mut m.namespace, ns, "namespace")?;
            same(&mut m.identity, id, "identity")
        }
        M::CompleteTask(m) => {
            same(&mut m.namespace, ns, "namespace")?;
            same(&mut m.identity, id, "identity")
        }
        M::FailTask(m) => {
            same(&mut m.namespace, ns, "namespace")?;
            same(&mut m.identity, id, "identity")
        }
        M::CancelTask(m) => {
            same(&mut m.namespace, ns, "namespace")?;
            same(&mut m.identity, id, "identity")
        }
        M::TaskHeartbeats(m) => {
            same(&mut m.namespace, ns, "namespace")?;
            same(&mut m.identity, id, "identity")
        }
        M::AppendStream(m) => {
            same(&mut m.namespace, ns, "namespace")?;
            same(&mut m.identity, id, "identity")?;
            if let Some(actor) = m.actor.as_mut() {
                same(&mut actor.service_id, instance, "service_id")?;
            }
            Ok(())
        }
        M::CompleteActorOperation(m) => same(&mut m.service_id, instance, "service_id"),
        M::GetState(m) => same(&mut m.namespace, ns, "namespace"),
        M::SetState(m) => same(&mut m.namespace, ns, "namespace"),
        M::DeleteState(m) => same(&mut m.namespace, ns, "namespace"),
        M::ListStateKeys(m) => same(&mut m.namespace, ns, "namespace"),
        _ => Ok(()),
    }
}

/// The credit of one kind of work on one queue, and the request that serves
/// it.
#[derive(Default)]
struct Ledger {
    state: Mutex<LedgerState>,
    /// Woken when credit is granted.
    granted: Notify,
    /// How many of the requests now open on other engines are the waiting
    /// one each keeps.
    waiting_elsewhere: std::sync::atomic::AtomicU32,
}

#[derive(Default, Clone, Copy)]
struct LedgerState {
    credit: u32,
    /// Of the credit, how much the requests now open asked for.
    claiming: u32,
    /// Of `claiming`, how much the requests now open on this engine asked
    /// for.
    claiming_here: u32,
    /// The engines of the cluster the ledger's requests go to, this one
    /// included; 0 until known, counted as 1.
    engines: u32,
    held_runs_only: bool,
    or_journal_up_to: u32,
}

/// One of a ledger's credit set aside for a request on another engine,
/// given back when dropped: when the request is answered, and also when the
/// session ends while it waits.
struct ReservedElsewhere<'a> {
    ledger: &'a Ledger,
    waits: bool,
}

impl Drop for ReservedElsewhere<'_> {
    fn drop(&mut self) {
        self.ledger.answered_elsewhere(self.waits);
    }
}

impl LedgerState {
    /// Of `free` credit, how much this engine's requests leave for the
    /// waiting request each other engine keeps that has none open: one
    /// each, as long as one is left for this engine when it has none open.
    fn kept_for_others(&self, free: u32, waiting_elsewhere: u32) -> u32 {
        let others = self.engines.saturating_sub(1);
        let here = if self.claiming_here == 0 {
            free.saturating_sub(1)
        } else {
            free
        };
        others.saturating_sub(waiting_elsewhere).min(here)
    }
}

impl Ledger {
    /// Set aside for one more request as much of the credit no request has
    /// asked for as one may ask for, if any is left; with the state it is
    /// made under.
    ///
    /// With other engines to ask, one of the credit is left for each of
    /// their waiting requests: a request waiting here for runs that are not
    /// here would otherwise hold all the credit, while runs waited on
    /// another engine.
    fn reserve(&self) -> Option<(u32, LedgerState)> {
        let mut state = self.state.lock().expect("ledger lock");
        let waiting_elsewhere = self
            .waiting_elsewhere
            .load(std::sync::atomic::Ordering::Relaxed);
        let free = state.credit.saturating_sub(state.claiming);
        let max = free
            .saturating_sub(state.kept_for_others(free, waiting_elsewhere))
            .min(MAX_ITEMS_PER_REQUEST);
        if max == 0 {
            return None;
        }
        state.claiming += max;
        state.claiming_here += max;
        Some((max, *state))
    }

    /// A request on this engine that asked for `max` has been answered, as
    /// [`answered`](Self::answered).
    fn answered_here(&self, max: u32) {
        {
            let mut state = self.state.lock().expect("ledger lock");
            state.claiming_here = state.claiming_here.saturating_sub(max);
        }
        self.answered(max);
    }

    /// Set aside one of the credit no request has asked for, for a request
    /// on another engine, if any is left; with the state it is made under.
    /// `waiting` for the one request each other engine keeps waiting, which
    /// [`reserve`](Self::reserve) leaves credit for.
    fn reserve_elsewhere(&self, waiting: bool) -> Option<LedgerState> {
        let mut state = self.state.lock().expect("ledger lock");
        if state.credit <= state.claiming {
            return None;
        }
        state.claiming += 1;
        if waiting {
            self.waiting_elsewhere
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        Some(*state)
    }

    /// A request on another engine has been answered, as
    /// [`answered`](Self::answered).
    fn answered_elsewhere(&self, waiting: bool) {
        if waiting {
            self.waiting_elsewhere
                .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        }
        self.answered(1);
    }

    /// The engines the ledger's requests go to are now `engines`, this one
    /// included.
    fn set_engines(&self, engines: u32) {
        let mut state = self.state.lock().expect("ledger lock");
        if state.engines != engines {
            state.engines = engines;
            drop(state);
            self.granted.notify_waiters();
        }
    }

    /// Set aside up to `wanted` of the credit no request has asked for, for
    /// the tasks a workflow completion on this session schedules (see
    /// [`Shared::hand_scheduled_tasks`]). Given back with
    /// [`answered`](Self::answered), as a request's share is.
    fn reserve_up_to(&self, wanted: u32) -> u32 {
        let mut state = self.state.lock().expect("ledger lock");
        let free = state.credit.saturating_sub(state.claiming).min(wanted);
        state.claiming += free;
        free
    }

    /// A request that asked for `max` has been answered (what it was handed
    /// is already taken from the credit). What it did not use is free again,
    /// for whichever request asks next.
    fn answered(&self, max: u32) {
        let free = {
            let mut state = self.state.lock().expect("ledger lock");
            state.claiming = state.claiming.saturating_sub(max);
            state.credit > state.claiming
        };
        if free {
            self.granted.notify_waiters();
        }
    }

    /// Take `n` from the credit: `n` items were pushed.
    fn used(&self, n: usize) {
        let mut state = self.state.lock().expect("ledger lock");
        state.credit = state
            .credit
            .saturating_sub(n.try_into().unwrap_or(u32::MAX));
    }
}

/// Remember the queue of each activation pushed, by run, at `now`; first
/// forgetting, once the map would pass [`MAX_ACTIVATION_QUEUES`], those older
/// than [`ACTIVATION_QUEUE_AGE`].
fn remember_activation_queues(
    queues: &mut HashMap<String, (String, tokio::time::Instant)>,
    pushed: impl ExactSizeIterator<Item = (String, String)>,
    now: tokio::time::Instant,
) {
    if queues.len() + pushed.len() > MAX_ACTIVATION_QUEUES {
        queues.retain(|_, (_, at)| now.duration_since(*at) < ACTIVATION_QUEUE_AGE);
    }
    for (execution_id, queue) in pushed {
        queues.insert(execution_id, (queue, now));
    }
}

/// What a session shares with the tasks that serve its credits.
struct Shared {
    delivery: Arc<dyn Delivery>,
    caller: Caller,
    hello: SessionHello,
    settings: SessionSettings,
    out: mpsc::Sender<Result<EngineMessage, Status>>,
    held_runs: Mutex<HashSet<String>>,
    /// The queue each activation pushed and not yet answered came from, by
    /// run: the queue whose tasks its completion schedules are handed out
    /// with the answer.
    /// Bounded by [`MAX_ACTIVATION_QUEUES`] and [`ACTIVATION_QUEUE_AGE`].
    activation_queues: Mutex<HashMap<String, (String, tokio::time::Instant)>>,
    /// The actor handler registration the session made from its hello, if
    /// it declared handlers: polled under, kept alive while the stream is
    /// open, made again should it lapse, and ended with the session.
    actor_registration: Mutex<Option<String>>,
    /// The tasks pushed and not yet reported, watched for cancellation.
    running_tasks: Mutex<HashMap<Vec<u8>, cancels::Watching>>,
    /// When the session opened, by the database's clock, in microseconds
    /// since the epoch; `None` when the engine keeps no record of sessions.
    opened_at: Option<i64>,
    /// Where the watch sends the token of a task a cancellation stopped.
    stopped_tasks: mpsc::UnboundedSender<Vec<u8>>,
    /// Where a request for work refused for its credential tells the
    /// session, which checks the credential before it ends.
    refused: mpsc::UnboundedSender<Status>,
}

impl Shared {
    /// Hand back, uncounted, every task the worker's process was handed
    /// before this session opened that it no longer holds (`held` lists all
    /// it does): a task pushed on a stream that dropped before the worker
    /// read it, which would otherwise wait for its timeout. Tasks pushed on
    /// this session are not touched, whatever the clocks say.
    async fn release_unheld(self: Arc<Self>, held: Vec<Vec<u8>>) {
        let Some(opened_at) = self.opened_at else {
            return;
        };
        let started = match self
            .delivery
            .tasks_started_before(&self.caller, &self.hello, opened_at)
            .await
        {
            Ok(started) => started,
            Err(e) => {
                debug!(error = %e, "worker session: could not read the tasks the worker was handed");
                return;
            }
        };
        let held: HashSet<Vec<u8>> = held.into_iter().collect();
        let unheld: Vec<Vec<u8>> = {
            let pushed = self.running_tasks.lock().expect("running tasks lock");
            started
                .into_iter()
                .filter(|token| !held.contains(token) && !pushed.contains_key(token))
                .collect()
        };
        if !unheld.is_empty() {
            info!(
                worker_instance_id = %self.hello.worker_instance_id,
                tasks = unheld.len(),
                "worker session: handing back tasks the resuming worker never received"
            );
        }
        session_metrics::record_handed_back(HandedBack::Task, unheld.len());
        for token in unheld {
            self.delivery
                .release_task(&self.caller, token, "not received by the worker")
                .await;
        }
    }

    /// Hand out again, uncounted, every activation the worker's process was
    /// handed before this session opened and has not answered, but for those
    /// of the runs it says it holds one of (`held`): one pushed on a stream
    /// that dropped before the worker read it, which would otherwise wait for
    /// its claim to time out. A run it only caches is not in `held`, and its
    /// claim, with no activation out, is not touched.
    async fn release_unheld_activations(self: Arc<Self>, held: Vec<String>) {
        let Some(opened_at) = self.opened_at else {
            return;
        };
        match self
            .delivery
            .release_unheld_activations(&self.caller, &self.hello, opened_at, &held)
            .await
        {
            Ok(0) => {}
            Ok(released) => {
                session_metrics::record_handed_back(HandedBack::Activation, released);
                info!(
                    worker_instance_id = %self.hello.worker_instance_id,
                    activations = released,
                    "worker session: handing out again activations the resuming worker never received"
                )
            }
            Err(e) => debug!(
                error = %e,
                "worker session: could not hand out again the activations the worker never received"
            ),
        }
    }

    /// Send to the worker. False once the stream has ended.
    async fn send(&self, message: engine_message::Message) -> bool {
        // A worker that stops reading fills the buffer, and the send waits
        // for room: not past the close-by time of a stopping engine, so the
        // session itself ends then. (What is already queued for the worker
        // can still hold its HTTP/2 stream open, under flow control, until
        // the gRPC server's own drain deadline.)
        tokio::select! {
            sent = self.out.send(Ok(EngineMessage {
                message: Some(message),
            })) => sent.is_ok(),
            () = engine_closed(&self.settings.stop) => false,
        }
    }

    fn held_runs(&self, or_journal_up_to: u32) -> HeldRuns {
        let held = self.held_runs.lock().expect("held runs lock");
        HeldRuns {
            execution_ids: held.iter().take(MAX_HELD_RUNS).cloned().collect(),
            or_journal_up_to,
        }
    }

    /// The actor handler registration the session polls under, if any.
    fn actor_registration(&self) -> Option<String> {
        self.actor_registration
            .lock()
            .expect("actor registration lock")
            .clone()
    }

    /// Keep the session's actor handler registration alive, and make it
    /// again if it has lapsed.
    async fn keep_actor_registration(&self) {
        let Some(registration_id) = self.actor_registration() else {
            return;
        };
        if !self
            .delivery
            .heartbeat_handlers(&self.caller, &self.hello, &registration_id)
            .await
        {
            self.renew_actor_registration(Some(&registration_id)).await;
        }
    }

    /// Register the session's actor handlers again, under a new
    /// registration, after the one it polled under ended.
    ///
    /// `ended`, when given, is the registration found ended: only it is
    /// made again, so that several requests that found it ended at once
    /// make it again once, not each.
    async fn renew_actor_registration(&self, ended: Option<&str>) {
        match self.actor_registration() {
            None => return,
            Some(current) if ended.is_some_and(|ended| ended != current) => return,
            Some(_) => {}
        }
        match self
            .delivery
            .register_handlers(&self.caller, &self.hello)
            .await
        {
            Ok(Some(registration_id)) => {
                info!(
                    worker_instance_id = %self.hello.worker_instance_id,
                    "worker session: actor handlers registered again"
                );
                let ended = {
                    let mut slot = self
                        .actor_registration
                        .lock()
                        .expect("actor registration lock");
                    match slot.as_mut() {
                        Some(current) => {
                            *current = registration_id;
                            None
                        }
                        // The session ended it meanwhile: so is this one.
                        None => Some(registration_id),
                    }
                };
                if let Some(registration_id) = ended {
                    self.delivery
                        .deregister_handlers(&self.caller, &self.hello, &registration_id)
                        .await;
                }
            }
            Ok(None) => {}
            Err(e) => {
                warn!(error = %e, "worker session: could not register the actor handlers again");
            }
        }
    }

    /// Serve one ledger until the session ends: while it has credit, keep a
    /// request open on the poll path for as many items as it allows, and
    /// push what comes back.
    async fn serve(self: Arc<Self>, kind: WorkKind, task_queue: String, ledger: Arc<Ledger>) {
        let wait = prost_types::Duration::try_from(self.settings.poll_wait).unwrap_or_default();
        loop {
            let (max, state) = loop {
                let granted = ledger.granted.notified();
                if self.settings.stop.close_by().is_some() {
                    return;
                }
                if let Some(reserved) = ledger.reserve() {
                    break reserved;
                }
                granted.await;
            };
            let pushed = self
                .claim(kind, &task_queue, &ledger, wait, max, state)
                .await;
            ledger.answered_here(max);
            if self.settings.stop.close_by().is_some() {
                // The engine is stopping: what this request was handed is
                // pushed, and none is made again (the poll path would answer
                // at once with nothing, again and again).
                return;
            }
            match pushed {
                Ok(true) => {}
                Ok(false) => return,
                Err(status) if retryable(&status) => {
                    debug!(
                        error = %status,
                        task_queue = %task_queue,
                        "worker session: the poll path failed; asking again"
                    );
                    tokio::time::sleep(self.settings.retry_after).await;
                }
                Err(status)
                    if matches!(
                        status.code(),
                        tonic::Code::Unauthenticated | tonic::Code::PermissionDenied
                    ) =>
                {
                    // Refused for the credential, perhaps by another engine
                    // that heard of a revocation first, perhaps for a queue
                    // it may not poll: the session checks the credential
                    // itself, and ends either for it or with this.
                    let _ = self.refused.send(status);
                    return;
                }
                Err(status) => {
                    // Refused for good (a malformed setting): end the
                    // session with it, as the poll would have answered.
                    tokio::select! {
                        _ = self.out.send(Err(status)) => {}
                        () = engine_closed(&self.settings.stop) => {}
                    }
                    return;
                }
            }
        }
    }

    /// Ask every other engine of the cluster for activations of
    /// `task_queue` too, against the same credit, for as long as the session
    /// lasts.
    ///
    /// An engine claims only the runs on its own shards, and a session is one
    /// stream to one engine. Polls spread over every engine through a
    /// balancer; a session did not, so with fewer workers than engines an
    /// engine no session reached was served only when another engine's
    /// request found nothing of its own and was relayed there (#283). Under
    /// a backlog none ever did, and the runs on that engine, those its
    /// workers already held among them, waited until the rest were done.
    async fn serve_other_engines(self: Arc<Self>, task_queue: String, ledger: Arc<Ledger>) {
        // An engine that leaves the live set is told to stop, not aborted:
        // a request waiting there ends as a poll does, by its wait, and what
        // it claimed is still pushed, its credit given back.
        let mut serving: HashMap<String, tokio::sync::watch::Sender<bool>> = HashMap::new();
        let mut engines = tokio::task::JoinSet::new();
        loop {
            if self.settings.stop.close_by().is_some() {
                // Each engine's requests end as the engine stops.
                while engines.join_next().await.is_some() {}
                return;
            }
            let now: Vec<String> = self.delivery.other_engines();
            ledger.set_engines(1 + now.len() as u32);
            serving.retain(|node, leave| {
                let stays = now.contains(node) && !leave.is_closed();
                if !stays {
                    leave.send_replace(true);
                }
                stays
            });
            for node in now {
                if let std::collections::hash_map::Entry::Vacant(entry) = serving.entry(node) {
                    let (leave, left) = tokio::sync::watch::channel(false);
                    engines.spawn(Arc::clone(&self).serve_engine(
                        entry.key().clone(),
                        task_queue.clone(),
                        Arc::clone(&ledger),
                        left,
                    ));
                    entry.insert(leave);
                }
            }
            while engines.try_join_next().is_some() {}
            tokio::select! {
                () = tokio::time::sleep(OTHER_ENGINES_EVERY) => {}
                () = engine_stopping(&self.settings.stop) => {}
            }
        }
    }

    /// Ask the engine `node` for activations of `task_queue`: one request
    /// always waiting there, as a poll waits, and while it has runs ready,
    /// more that ask without waiting, as many as this engine keeps
    /// ([`CLAIMS_PER_LEDGER`]). A waiting request holds one of the credit,
    /// which [`Ledger::reserve`] leaves it; the others ask only while that
    /// engine has had runs to hand out, so an engine with none holds no more.
    /// Each request stops once `left` says the engine has left the live set.
    async fn serve_engine(
        self: Arc<Self>,
        node: String,
        task_queue: String,
        ledger: Arc<Ledger>,
        left: tokio::sync::watch::Receiver<bool>,
    ) {
        let busy = Arc::new(tokio::sync::watch::channel(false).0);
        let mut requests = tokio::task::JoinSet::new();
        for waits in std::iter::once(true).chain(std::iter::repeat_n(false, CLAIMS_PER_LEDGER - 1))
        {
            requests.spawn(Arc::clone(&self).serve_on(
                node.clone(),
                task_queue.clone(),
                Arc::clone(&ledger),
                waits,
                Arc::clone(&busy),
                left.clone(),
            ));
        }
        while requests.join_next().await.is_some() {}
    }

    /// One request for an activation of `task_queue` on the engine `node`
    /// at a time, while the ledger has credit, pushing what it claims: one
    /// that `waits` there as a poll waits, or, while `busy` says that engine
    /// has runs to hand out, one that asks without waiting.
    async fn serve_on(
        self: Arc<Self>,
        node: String,
        task_queue: String,
        ledger: Arc<Ledger>,
        waits: bool,
        busy: Arc<tokio::sync::watch::Sender<bool>>,
        mut left: tokio::sync::watch::Receiver<bool>,
    ) {
        let wait = if waits {
            prost_types::Duration::try_from(self.settings.poll_wait).unwrap_or_default()
        } else {
            prost_types::Duration::default()
        };
        let mut is_busy = busy.subscribe();
        let requests = self.settings.asked_elsewhere.requests((
            node.clone(),
            self.caller.organization_id(),
            self.hello.namespace.clone(),
            task_queue.clone(),
            self.hello.version_id.clone(),
        ));
        loop {
            if !waits {
                tokio::select! {
                    found = is_busy.wait_for(|busy| *busy) => if found.is_err() { return },
                    _ = left.wait_for(|left| *left) => return,
                    () = engine_stopping(&self.settings.stop) => return,
                }
            }
            // A place among the requests on that engine is held only while a
            // request is out: credit first, then a place, and the credit goes
            // back while waiting for one.
            let mut place = None;
            let (state, reserved, permit) = loop {
                let granted = ledger.granted.notified();
                if self.settings.stop.close_by().is_some() || *left.borrow() {
                    return;
                }
                if let Some(state) = ledger.reserve_elsewhere(waits) {
                    let reserved = ReservedElsewhere {
                        ledger: &ledger,
                        waits,
                    };
                    let free = place
                        .take()
                        .or_else(|| Arc::clone(&requests).try_acquire_owned().ok());
                    if let Some(permit) = free {
                        break (state, reserved, permit);
                    }
                    drop(reserved);
                    tokio::select! {
                        // A place is free: try again for credit and a place.
                        free = Arc::clone(&requests).acquire_owned() => match free {
                            Ok(free) => place = Some(free),
                            Err(_) => return,
                        },
                        _ = left.wait_for(|left| *left) => return,
                        () = engine_stopping(&self.settings.stop) => return,
                    }
                    continue;
                }
                // No credit: the place goes to another session meanwhile.
                drop(place.take());
                tokio::select! {
                    () = granted => {}
                    _ = left.wait_for(|left| *left) => return,
                    () = engine_stopping(&self.settings.stop) => return,
                }
            };
            let poll = self.activation_poll(&task_queue, wait, state);
            // Asked in a task of its own, which holds the place until the
            // request is over and hands back a run that no one is left to
            // take: this engine began to stop (its sessions drain only when
            // nothing is asked for them any more), or the session ended
            // while the request was out. The credit comes back as this
            // returns.
            let (answered, answer) = tokio::sync::oneshot::channel();
            tokio::spawn({
                let shared = Arc::clone(&self);
                let node = node.clone();
                async move {
                    let _place = permit;
                    let found =
                        over_stream(shared.delivery.activation_on(&shared.caller, &node, poll))
                            .await;
                    if let Err(Some(Ok(item))) = answered.send(found) {
                        shared.hand_back_activation(item).await;
                    }
                }
            });
            let answer = tokio::select! {
                answer = answer => answer.ok().flatten(),
                () = engine_stopping(&self.settings.stop) => return,
            };
            let pushed = match answer {
                Some(Ok(item)) if !item.execution_id.is_empty() => {
                    self.delivery.handed_work(&self.caller, &self.hello);
                    busy.send_replace(true);
                    self.push_activations(&ledger, vec![item]).await
                }
                Some(Ok(_)) => {
                    busy.send_replace(false);
                    Ok(true)
                }
                Some(Err(status)) => Err(status),
                // It cannot be asked now (stopping, or not reachable): asked
                // again in a while, as the membership may say otherwise.
                None => Err(Status::unavailable("the engine cannot be asked now")),
            };
            drop(reserved);
            if self.settings.stop.close_by().is_some() || *left.borrow() {
                return;
            }
            match pushed {
                Ok(true) => {}
                Ok(false) => return,
                Err(status) => {
                    busy.send_replace(false);
                    debug!(
                        error = %status,
                        node = %node,
                        task_queue = %task_queue,
                        "worker session: could not ask another engine for activations; asking again"
                    );
                    tokio::select! {
                        () = tokio::time::sleep(self.settings.retry_after.max(Duration::from_secs(1))) => {}
                        () = engine_stopping(&self.settings.stop) => return,
                        _ = left.wait_for(|left| *left) => return,
                    }
                }
            }
        }
    }

    /// Hand back an activation claimed for this session that it will not
    /// push, for the next poll of the engine that claimed it.
    async fn hand_back_activation(&self, item: PollWorkflowExecutionResponse) {
        if item.execution_id.is_empty() {
            return;
        }
        let release = ReleaseWorkflowExecutionRequest {
            workflow_id: item.workflow_id,
            execution_id: item.execution_id,
            namespace: self.hello.namespace.clone(),
            identity: self.hello.identity.clone(),
            task_token: item.stream_entry_id.into_bytes(),
            ..Default::default()
        };
        if let Err(status) = self
            .delivery
            .handle(
                &self.caller,
                worker_message::Message::ReleaseWorkflow(release),
            )
            .await
        {
            debug!(error = %status, "worker session: an activation could not be handed back");
        }
    }

    /// The poll for activations of `task_queue` this session's requests
    /// make, waiting up to `wait`, under the ledger state `state`.
    fn activation_poll(
        &self,
        task_queue: &str,
        wait: prost_types::Duration,
        state: LedgerState,
    ) -> PollWorkflowExecutionRequest {
        let hello = &self.hello;
        PollWorkflowExecutionRequest {
            task_queue: task_queue.to_string(),
            namespace: hello.namespace.clone(),
            identity: hello.identity.clone(),
            poll_timeout: Some(wait),
            version_id: hello.version_id.clone(),
            worker_instance_id: hello.worker_instance_id.clone(),
            supported_step_ids: hello.supported_step_ids.clone(),
            history_cached: hello.history_cached,
            verify_activations: hello.verify_activations,
            only_held_runs: state
                .held_runs_only
                .then(|| self.held_runs(state.or_journal_up_to)),
            renews_claims: hello.renews_claims,
            candidate_activations: hello.candidate_activations,
            reads_journal_parts: hello.reads_journal_parts,
        }
    }

    /// Push the activations a request was handed, remembering their queues.
    async fn push_activations(
        &self,
        ledger: &Ledger,
        items: Vec<PollWorkflowExecutionResponse>,
    ) -> Result<bool, Status> {
        {
            let mut queues = self
                .activation_queues
                .lock()
                .expect("activation queues lock");
            remember_activation_queues(
                &mut queues,
                items
                    .iter()
                    .map(|i| (i.execution_id.clone(), i.task_queue.clone())),
                tokio::time::Instant::now(),
            );
        }
        self.push(ledger, items, engine_message::Message::Activation)
            .await
    }

    /// One request on the poll path for up to `max` items of `kind` on
    /// `task_queue`, and the push of what it was handed. False once the
    /// stream has ended.
    async fn claim(
        &self,
        kind: WorkKind,
        task_queue: &str,
        ledger: &Ledger,
        wait: prost_types::Duration,
        max: u32,
        state: LedgerState,
    ) -> Result<bool, Status> {
        let task_queue = task_queue.to_string();
        {
            let hello = &self.hello;
            let pushed = match kind {
                WorkKind::WorkflowActivation => {
                    let poll = self.activation_poll(&task_queue, wait, state);
                    match over_stream(self.delivery.activations(&self.caller, poll, max)).await {
                        Ok(items) => self.push_activations(ledger, items).await,
                        Err(e) => Err(e),
                    }
                }
                WorkKind::Task => {
                    let poll = PollTaskExecutionRequest {
                        task_queue: task_queue.clone(),
                        namespace: hello.namespace.clone(),
                        identity: hello.identity.clone(),
                        poll_timeout: Some(wait),
                        task_queue_metadata: Default::default(),
                        worker_instance_id: hello.worker_instance_id.clone(),
                        task_capabilities: hello.task_capabilities,
                    };
                    match over_stream(self.delivery.tasks(&self.caller, poll, max)).await {
                        Ok(items) => {
                            self.watch_tasks(&items);
                            self.push(ledger, items, engine_message::Message::Task)
                                .await
                        }
                        Err(e) => Err(e),
                    }
                }
                WorkKind::ActorOperation => {
                    let polled_under = self.actor_registration();
                    let poll = PollActorOperationRequest {
                        service_id: hello.worker_instance_id.clone(),
                        max_operations: max,
                        timeout_ms: self.settings.poll_wait.as_millis() as u64,
                        registration_id: polled_under.clone().unwrap_or_default(),
                        namespace: hello.namespace.clone(),
                    };
                    let asked = tokio::time::Instant::now();
                    match over_stream(self.delivery.actor_operations(&self.caller, poll)).await {
                        Ok(items)
                            if items.is_empty() && self.settings.stop.close_by().is_some() =>
                        {
                            // Answered at once because the engine is
                            // stopping: the session asks no more.
                            Ok(true)
                        }
                        Ok(items)
                            if items.is_empty()
                                && asked.elapsed() < self.settings.poll_wait / 2 =>
                        {
                            // Answered at once with nothing: the registration
                            // it was made under has ended. Made again, and
                            // asked again only after a pause, so a
                            // registration that cannot be made again is
                            // never asked under in a loop.
                            self.renew_actor_registration(polled_under.as_deref()).await;
                            tokio::time::sleep(self.settings.retry_after).await;
                            Ok(true)
                        }
                        Ok(items) => {
                            self.push(ledger, items, engine_message::Message::ActorOperation)
                                .await
                        }
                        Err(e) => Err(e),
                    }
                }
                WorkKind::Unspecified => Ok(false),
            };
            pushed
        }
    }

    /// Hand out, on this session, the tasks a workflow completion scheduled
    /// past the slots the worker offered with it (`offered`): started for
    /// this worker in the completion, as eager tasks are, against the
    /// `reserved` credit of `ledger` that was added to the slots, and pushed
    /// as the ledger's claims are. The worker reserves its slots for eager
    /// tasks from the credits it has not granted, and on a session it grants
    /// all it has free, so without this nearly every task a completion
    /// schedules waits for a claim of its own; when polling, the same slots
    /// are offered with the completion. The answer keeps the tasks the
    /// worker offered slots for.
    async fn hand_scheduled_tasks(
        &self,
        mut answer: Result<Option<session_reply::Answer>, Status>,
        ledger: &Ledger,
        reserved: u32,
        offered: u32,
    ) -> Result<Option<session_reply::Answer>, Status> {
        if let Ok(Some(session_reply::Answer::CompleteWorkflow(done))) = &mut answer {
            let offered = usize::try_from(offered).unwrap_or(usize::MAX);
            if done.eager_tasks.len() > offered {
                let pushed = done.eager_tasks.split_off(offered);
                self.watch_tasks(&pushed);
                // A stream that ended meanwhile: the tasks were started for
                // this worker process, and a resumed session hands back the
                // ones it no longer holds, as it does pushed ones.
                let _ = self
                    .push(ledger, pushed, engine_message::Message::Task)
                    .await;
            }
        }
        ledger.answered(reserved);
        answer
    }

    /// Watch the tasks about to be pushed for cancellation, until the worker
    /// reports them.
    fn watch_tasks(&self, tasks: &[PollTaskExecutionResponse]) {
        let mut running = self.running_tasks.lock().expect("running tasks lock");
        for task in tasks {
            if let Some(watching) = self
                .delivery
                .watch_cancel(&task.task_token, self.stopped_tasks.clone())
            {
                running.insert(task.task_token.clone(), watching);
            }
        }
    }

    /// Push `items` and take them from the credit. False once the stream has
    /// ended.
    async fn push<T>(
        &self,
        ledger: &Ledger,
        items: Vec<T>,
        wrap: fn(T) -> engine_message::Message,
    ) -> Result<bool, Status> {
        ledger.used(items.len());
        for item in items {
            if !self.send(wrap(item)).await {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// Whether the poll path failing with `status` is worth asking again.
fn retryable(status: &Status) -> bool {
    use tonic::Code;
    matches!(
        status.code(),
        Code::Unavailable
            | Code::DeadlineExceeded
            | Code::Aborted
            | Code::ResourceExhausted
            | Code::Internal
            | Code::Unknown
            | Code::Cancelled
    )
}

/// An open session.
struct Session<S> {
    shared: Arc<Shared>,
    inbound: S,
    /// The worker's registration: made at its first credit, under the queue
    /// that credit names, as a polling worker registers under the queue it
    /// polls. `None` until then, or when the engine keeps no registry.
    registration_id: Option<String>,
    /// Whether the worker has been registered (or registering was tried).
    registered: bool,
    ledgers: HashMap<(WorkKind, String), Arc<Ledger>>,
    /// How many of the session's workflow queues it also asks the other
    /// engines for ([`QUEUES_ASKED_ELSEWHERE`] at most).
    asked_elsewhere: usize,
    presences: Vec<PollPresence>,
    serving: JoinSet<()>,
    replies: JoinSet<()>,
    draining: bool,
    /// Tells the session the engine is stopping.
    engine_stop: watch::Receiver<Option<tokio::time::Instant>>,
    /// Once the engine is stopping: when the session is closed if the worker
    /// has not ended it.
    close_by: Option<tokio::time::Instant>,
    /// Whether the worker has been asked to drain (once the requests for
    /// work under way when the engine stopped have ended).
    drain_sent: bool,
    /// The worker's requests being answered when the engine stopped. An
    /// answer may carry work started for the worker (tasks returned with a
    /// completion), so the drain waits for them: once asked to drain, the
    /// worker leaves the stream and would never read it.
    replies_at_stop: JoinSet<()>,
    /// Tokens of the session's tasks a cancellation stopped.
    stopped: mpsc::UnboundedReceiver<Vec<u8>>,
    /// Bytes of the worker's messages being answered (see [`MAX_ANSWER_BYTES`]).
    answering: Arc<std::sync::atomic::AtomicUsize>,
    /// The session's credential, checked again while it is open; `None`
    /// where calls carry none to check.
    credential: Option<Credential>,
    /// Requests for work refused for their credential.
    refused: mpsc::UnboundedReceiver<Status>,
    /// The first such refusal, while a check decides whether the session
    /// ends for its credential or with this status.
    refused_with: Option<Status>,
    /// Whether a refusal as revoked has been checked once more.
    refusal_rechecked: bool,
    /// Moved on when the credential is revoked.
    revoked: Option<watch::Receiver<u64>>,
    /// Moved on when revocations may have been missed.
    everyone: Option<watch::Receiver<u64>>,
    /// Whether the worker's next message waits for room in the receive
    /// budget; `None` where no budget counts the stream.
    room_waiting: Option<watch::Receiver<bool>>,
    /// The running tasks being counted as heard from meanwhile.
    keeping_alive: JoinSet<()>,
}

/// What a credential check gives: who the credential is, and the
/// organisation the session acts for.
type Checked = Result<(crate::auth::Principal, Option<Uuid>), Status>;

/// What the credential a session opened with granted, checked again while
/// the session is open.
struct Credential {
    recheck: crate::grpc::auth_layer::Recheck,
    granted: Granted,
    /// When it is checked next.
    next_check: tokio::time::Instant,
    /// When it stops being valid, if it says.
    valid_until: Option<tokio::time::Instant>,
    /// The check under way, if one is.
    checking: Option<tokio::task::JoinHandle<Checked>>,
    /// Asked to check while a check was under way, whose answer may be from
    /// before: checked once more after it.
    again: bool,
    /// Who the credential is.
    subject: String,
}

/// What a credential grants a session: anything else on a later check ends
/// the session, which the worker opens again under what it grants then.
#[derive(Debug, PartialEq, Eq)]
struct Granted {
    organization_id: Option<Uuid>,
    namespace: Option<String>,
    task_queues: Vec<String>,
    scopes: crate::auth::scope::Scopes,
    can_act_for_any_organization: bool,
}

impl Granted {
    fn of(principal: &crate::auth::Principal, organization_id: Option<Uuid>) -> Self {
        Self {
            organization_id,
            namespace: principal.namespace.clone(),
            task_queues: principal.task_queues.clone(),
            scopes: principal.scopes.clone(),
            can_act_for_any_organization: principal.can_act_for_any_organization,
        }
    }
}

/// `at` on the session's clock.
fn instant_of(at: std::time::SystemTime) -> tokio::time::Instant {
    let now = tokio::time::Instant::now();
    match at.duration_since(std::time::SystemTime::now()) {
        Ok(ahead) => now + ahead,
        Err(_) => now,
    }
}

impl Credential {
    fn of(caller: &Caller, every: Duration) -> Option<Self> {
        let recheck = caller
            .extensions
            .get::<crate::grpc::auth_layer::Recheck>()?;
        let principal = caller.extensions.get::<crate::auth::Principal>()?;
        let organization_id = caller
            .extensions
            .get::<crate::grpc::auth_layer::TenantContext>()
            .and_then(|tenant| tenant.organization_id);
        let valid_until = principal.valid_until.map(instant_of);
        let next_check = tokio::time::Instant::now() + every;
        Some(Self {
            recheck: recheck.clone(),
            granted: Granted::of(principal, organization_id),
            next_check: valid_until.map_or(next_check, |until| until.min(next_check)),
            valid_until,
            checking: None,
            again: false,
            subject: principal.subject.clone(),
        })
    }

    /// Where this credential's session hears to check it again now.
    fn listen(&self) -> Option<crate::auth::signals::CredentialSignal> {
        self.recheck.listen(&self.subject)
    }

    /// Check by `at`, or once more after the check under way.
    fn check_by(&mut self, at: tokio::time::Instant) {
        if self.checking.is_some() {
            self.again = true;
        } else {
            self.next_check = self.next_check.min(at);
        }
    }

    /// Start checking the credential again, beside the session, so that a
    /// slow check holds up nothing else it does. Given up at the credential's
    /// expiry, if that comes first.
    fn start_check(&self) -> tokio::task::JoinHandle<Checked> {
        let recheck = self.recheck.clone();
        let give_up = self.valid_until.map_or(
            tokio::time::Instant::now() + CREDENTIAL_CHECK_TIMEOUT,
            |until| until.min(tokio::time::Instant::now() + CREDENTIAL_CHECK_TIMEOUT),
        );
        tokio::spawn(async move {
            tokio::time::timeout_at(give_up, recheck.authorize())
                .await
                .unwrap_or_else(|_| Err(Status::unavailable("the credential check timed out")))
        })
    }

    /// Take a check's result, as the worker's next call would: an error ends
    /// the session. One that could not be made is tried again soon, until
    /// the credential's expiry.
    #[allow(clippy::result_large_err)]
    fn settle(&mut self, checked: Checked, every: Duration) -> Result<(), Status> {
        let now = tokio::time::Instant::now();
        let expired = || Status::unauthenticated("the session's credential has expired");
        match checked {
            Ok((principal, organization_id)) => {
                if Granted::of(&principal, organization_id) != self.granted {
                    return Err(Status::permission_denied(
                        "what the session's credential grants has changed: open the session \
                         again",
                    ));
                }
                if principal
                    .valid_until
                    .is_some_and(|at| at <= std::time::SystemTime::now())
                {
                    return Err(expired());
                }
                self.valid_until = principal.valid_until.map(instant_of);
                self.next_check = self
                    .valid_until
                    .map_or(now + every, |until| until.min(now + every));
                Ok(())
            }
            Err(status) if status.code() == tonic::Code::Unavailable => {
                if self.valid_until.is_some_and(|until| until <= now) {
                    return Err(expired());
                }
                debug!(error = %status, "worker session: the credential could not be checked; trying again soon");
                self.next_check = self
                    .valid_until
                    .map_or(now + CREDENTIAL_CHECK_RETRY, |until| {
                        until.min(now + CREDENTIAL_CHECK_RETRY)
                    });
                Ok(())
            }
            Err(status) => Err(status),
        }
    }
}

impl<S> Session<S>
where
    S: Stream<Item = Result<WorkerMessage, Status>> + Send + Unpin + 'static,
{
    /// Read the hello, register the worker's actor handlers and send
    /// `accepted`.
    async fn open(
        delivery: Arc<dyn Delivery>,
        caller: Caller,
        settings: SessionSettings,
        mut inbound: S,
        out: mpsc::Sender<Result<EngineMessage, Status>>,
    ) -> Result<Self, Status> {
        // A stream that never says hello holds a call open: not past
        // HELLO_TIMEOUT, nor once the engine is stopping, whose server would
        // otherwise wait for it to its drain deadline.
        let first = tokio::select! {
            first = inbound.next() => first,
            () = tokio::time::sleep(HELLO_TIMEOUT) => {
                return Err(Status::deadline_exceeded(format!(
                    "no hello within {HELLO_TIMEOUT:?} of opening the stream"
                )));
            }
            () = engine_stopping(&settings.stop) => {
                return Err(Status::unavailable(
                    "this engine is shutting down: open the session through another",
                ));
            }
        }
        .ok_or_else(|| Status::invalid_argument("the stream ended before its hello"))??;
        let Some(worker_message::Message::Hello(hello)) = first.message else {
            return Err(Status::invalid_argument(
                "the first message of a session must be its hello",
            ));
        };
        let hello = accept_hello(&caller, hello)?;
        let credential = Credential::of(&caller, settings.credential_check);
        // Told to check the credential again now; none where nothing tells.
        let signal = credential.as_ref().and_then(|c| c.listen());
        let engine_stop = settings.stop.subscribe();
        let actor_registration = delivery.register_handlers(&caller, &hello).await?;
        let (stopped_tasks, stopped) = mpsc::unbounded_channel();
        let (refused_tx, refused) = mpsc::unbounded_channel();
        let (session_id, resumed) = delivery.open_session(&caller, &hello).await;
        let accepted = SessionAccepted {
            session_id,
            resumed,
            resume_window: prost_types::Duration::try_from(settings.resume_window).ok(),
            keepalive_interval: prost_types::Duration::try_from(settings.keepalive).ok(),
            session_version: hello.session_version,
        };
        info!(
            session_id = %accepted.session_id,
            resumed = accepted.resumed,
            namespace = %hello.namespace,
            identity = %hello.identity,
            worker_instance_id = %hello.worker_instance_id,
            "worker session opened"
        );
        let shared = Arc::new(Shared {
            delivery,
            caller,
            hello,
            settings,
            out,
            held_runs: Mutex::new(HashSet::new()),
            activation_queues: Mutex::new(HashMap::new()),
            actor_registration: Mutex::new(actor_registration),
            running_tasks: Mutex::new(HashMap::new()),
            opened_at: session_id::opened_at(&accepted.session_id),
            stopped_tasks,
            refused: refused_tx,
        });
        let resumed = accepted.resumed;
        if !shared
            .send(engine_message::Message::Accepted(accepted))
            .await
        {
            return Err(Status::cancelled("the worker went away"));
        }
        session_metrics::record_session_opened(resumed);
        // A session serving actors polls no queue for them: it counts as
        // present for as long as it is open, so that a live process serving
        // only actors is not taken for gone, and resumes as others do.
        let presences: Vec<PollPresence> = shared
            .actor_registration()
            .and_then(|_| {
                shared
                    .delivery
                    .presence(&shared.caller, &shared.hello, None)
            })
            .into_iter()
            .collect();
        let room_waiting = crate::grpc::receive_budget::waiting(&shared.caller.extensions);
        Ok(Self {
            shared,
            inbound,
            registration_id: None,
            registered: false,
            ledgers: HashMap::new(),
            asked_elsewhere: 0,
            presences,
            serving: JoinSet::new(),
            replies: JoinSet::new(),
            draining: false,
            engine_stop,
            close_by: None,
            drain_sent: false,
            replies_at_stop: JoinSet::new(),
            stopped,
            answering: Arc::default(),
            credential,
            refused,
            refused_with: None,
            refusal_rechecked: false,
            revoked: signal.as_ref().map(|s| s.revoked.clone()),
            everyone: signal.map(|s| s.everyone),
            room_waiting,
            keeping_alive: JoinSet::new(),
        })
    }

    /// The session's actor handler registration, taken to be ended: from
    /// then on it is neither kept alive nor made again.
    fn take_actor_registration(&self) -> Option<String> {
        self.shared
            .actor_registration
            .lock()
            .expect("actor registration lock")
            .take()
    }

    /// Read the worker's messages until the stream ends, then wind down.
    async fn run(mut self) {
        // The stream is the session's liveness: while it is open, its actor
        // handler registration is kept alive here, as a polling worker's
        // heartbeats keep its own.
        let mut actor_heartbeat = tokio::time::interval(self.shared.settings.actor_heartbeat);
        actor_heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        actor_heartbeat.reset();
        // While the next message waits for room, the tasks the session holds
        // are counted as heard from each tick: their own heartbeats wait
        // behind it.
        let mut keep_alive = tokio::time::interval(KEEP_ALIVE_WHILE_WAITING);
        keep_alive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Stopping before the session was open: told at once.
        let stopping = *self.engine_stop.borrow_and_update();
        if let Some(close_by) = stopping {
            self.engine_stopping(close_by).await;
        }
        // Ended because the credential no longer holds.
        let mut cut_off = false;
        let ended = loop {
            let close_by = self.close_by;
            tokio::select! {
                Ok(()) = self.engine_stop.changed(), if close_by.is_none() => {
                    let stopping = *self.engine_stop.borrow_and_update();
                    if let Some(close_by) = stopping {
                        self.engine_stopping(close_by).await;
                    }
                }
                () = sleep_until_or_never(close_by) => {
                    warn!(
                        identity = %self.shared.hello.identity,
                        worker_instance_id = %self.shared.hello.worker_instance_id,
                        "worker session: the worker has not left it as the engine stops; \
                         closing it, and its connection if nothing else is served on it"
                    );
                    // What is queued for a worker that stopped reading holds
                    // the stream open, and the server with it: given up on,
                    // the call no longer keeps its connection open.
                    if let Some(call) = self.shared.caller.extensions.get::<Call>() {
                        call.abandon();
                    }
                    break None;
                }
                _ = actor_heartbeat.tick() => {
                    self.shared.keep_actor_registration().await;
                }
                Some(status) = self.refused.recv() => {
                    match self.credential.as_mut() {
                        // Nothing to check: ended with it, as the poll would.
                        None => break Some(status),
                        Some(credential) => {
                            self.refused_with.get_or_insert(status);
                            credential.check_by(tokio::time::Instant::now());
                        }
                    }
                }
                changed = async {
                    match self.revoked.as_mut() {
                        Some(revoked) => revoked.changed().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if let Some(credential) = self.credential.as_mut() {
                        match changed {
                            // Its credential was revoked: checked now.
                            Ok(()) => credential.check_by(tokio::time::Instant::now()),
                            Err(_) => self.revoked = None,
                        }
                    }
                }
                changed = async {
                    match self.everyone.as_mut() {
                        Some(everyone) => everyone.changed().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if let Some(credential) = self.credential.as_mut() {
                        match changed {
                            // Revocations may have been missed: checked soon,
                            // at a moment of its own so that not every session
                            // asks at once.
                            Ok(()) => {
                                let spread = rand::random::<f64>() * EVERYONE_CHECKS_WITHIN.as_secs_f64();
                                credential.check_by(
                                    tokio::time::Instant::now() + Duration::from_secs_f64(spread),
                                );
                            }
                            Err(_) => self.everyone = None,
                        }
                    }
                }
                () = sleep_until_or_never(
                    self.credential
                        .as_ref()
                        .filter(|c| c.checking.is_none())
                        .map(|c| c.next_check)
                ) => {
                    if let Some(credential) = self.credential.as_mut() {
                        credential.checking = Some(credential.start_check());
                    }
                }
                checked = async {
                    match self.credential.as_mut().and_then(|c| c.checking.as_mut()) {
                        Some(checking) => checking.await,
                        None => std::future::pending().await,
                    }
                } => {
                    let every = self.shared.settings.credential_check;
                    if let Some(credential) = self.credential.as_mut() {
                        credential.checking = None;
                        let checked = checked.unwrap_or_else(|_| {
                            Err(Status::unavailable("the credential check did not finish"))
                        });
                        // Only a check that was answered says the credential
                        // holds; one that could not be made says nothing.
                        let answered = checked.is_ok();
                        if let Err(status) = credential.settle(checked, every) {
                            info!(
                                identity = %self.shared.hello.identity,
                                worker_instance_id = %self.shared.hello.worker_instance_id,
                                error = %status,
                                "worker session: its credential no longer holds; ending it"
                            );
                            cut_off = true;
                            break Some(status);
                        }
                        if std::mem::take(&mut credential.again) {
                            // Its answer may be from before what asked.
                            credential.next_check = tokio::time::Instant::now();
                        } else if answered && self.refused_with.is_some() {
                            let unauthenticated = self
                                .refused_with
                                .as_ref()
                                .is_some_and(|s| s.code() == tonic::Code::Unauthenticated);
                            if unauthenticated && !self.refusal_rechecked {
                                // Refused as revoked where this engine may not
                                // have heard yet, and remembered here as
                                // valid: asked once more, a moment later.
                                self.refusal_rechecked = true;
                                credential.next_check =
                                    tokio::time::Instant::now() + REFUSAL_RECHECK_AFTER;
                            } else if let Some(status) = self.refused_with.take() {
                                // The credential holds: refused for something
                                // else (a queue it may not poll), as the poll
                                // would have answered.
                                break Some(status);
                            }
                        }
                    }
                }
                _ = keep_alive.tick(), if self.waiting_for_room() => {
                    self.keep_tasks_alive();
                }
                // The loop goes round when the next message starts or stops
                // waiting, so that the tick above is heard while it does.
                changed = async {
                    match self.room_waiting.as_mut() {
                        Some(waiting) => waiting.changed().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if changed.is_err() {
                        self.room_waiting = None;
                    } else if self.waiting_for_room() {
                        keep_alive.reset_immediately();
                    }
                }
                message = self.inbound.next(), if self.takes_more() => match message {
                    Some(Ok(message)) => {
                        // The room the message's bytes take, taken before the
                        // next is read, for whatever handles it to keep.
                        let received = crate::grpc::receive_budget::take_received(
                            &self.shared.caller.extensions,
                        );
                        if let Err(status) = self.receive(message, received).await {
                            break Some(status);
                        }
                    }
                    Some(Err(status)) => {
                        debug!(error = %status, "worker session: the stream failed");
                        break None;
                    }
                    None => break None,
                },
                Some(_) = self.serving.join_next(), if !self.serving.is_empty() => {
                    self.drain_when_served().await;
                }
                Some(_) = self.replies.join_next(), if !self.replies.is_empty() => {}
                Some(_) = self.replies_at_stop.join_next(), if !self.replies_at_stop.is_empty() => {
                    self.drain_when_served().await;
                }
                Some(token) = self.stopped.recv() => {
                    self.shared.running_tasks.lock().expect("running tasks lock").remove(&token);
                    tokio::select! {
                        _ = self.shared.send(engine_message::Message::Cancel(CancelRequested {
                            target: Some(cancel_requested::Target::TaskToken(token)),
                            reason: String::new(),
                        })) => {}
                        () = sleep_until_or_never(close_by) => {}
                    }
                }
                () = self.shared.out.closed() => break None,
            }
        };
        // The stream was dropped, not ended by the worker or the engine: the
        // process may be back within the grace, on this engine or another.
        let dropped = ended.is_none() && !self.draining && !cut_off;
        session_metrics::record_session_ended(match (&ended, self.draining) {
            (Some(_), _) => SessionEnd::Error,
            (None, true) => SessionEnd::Shutdown,
            (None, false) => SessionEnd::Disconnected,
        });
        // Nothing more is asked for the worker, even while the status waits
        // for a worker that may not be reading.
        self.serving.abort_all();
        // Its tasks are no longer counted as heard from: the stream is over.
        self.keeping_alive.abort_all();
        if let Some(checking) = self.credential.as_mut().and_then(|c| c.checking.take()) {
            checking.abort();
        }
        // Before the status, which waits for as long as the worker does not
        // read: its polls here are over, whether or not it reads.
        self.presences.clear();
        // Nothing the process sends under that credential counts now, so what
        // it holds need not wait out its timeouts: it is released as a
        // disconnected process's is, unless it is back with a credential that
        // holds within the grace.
        if cut_off {
            self.shared
                .delivery
                .cut_off(&self.shared.caller, &self.shared.hello);
        }
        if let Some(status) = ended {
            tokio::select! {
                _ = self.shared.out.send(Err(status)) => {}
                () = engine_closed(&self.shared.settings.stop) => {}
            }
        }
        self.shared
            .running_tasks
            .lock()
            .expect("running tasks lock")
            .clear();
        if let Some(registration_id) = self.take_actor_registration() {
            let grace = self.shared.settings.resume_window;
            if dropped && !grace.is_zero() {
                // Kept for the grace, as what the process holds is: ended at
                // once, a live worker whose connection was cut is without a
                // registration until it is back, and calls in that time find
                // no handler, or what it is running is taken for lost. If it
                // is back, under a registration of its own, this ends only
                // the old one, which nothing uses any more.
                let shared = Arc::clone(&self.shared);
                tokio::spawn(async move {
                    tokio::time::sleep(grace).await;
                    shared
                        .delivery
                        .deregister_handlers(&shared.caller, &shared.hello, &registration_id)
                        .await;
                });
            } else {
                self.shared
                    .delivery
                    .deregister_handlers(&self.shared.caller, &self.shared.hello, &registration_id)
                    .await;
            }
        }
        if let Some(registration_id) = &self.registration_id {
            self.shared
                .delivery
                .deregister(&self.shared.caller, &self.shared.hello, registration_id)
                .await;
        }
        info!(
            identity = %self.shared.hello.identity,
            worker_instance_id = %self.shared.hello.worker_instance_id,
            "worker session closed"
        );
    }

    /// The engine is stopping: take no more work and ask the worker to end
    /// the stream by `close_by`.
    async fn engine_stopping(&mut self, close_by: tokio::time::Instant) {
        self.close_by =
            Some(close_by.min(tokio::time::Instant::now() + self.shared.settings.move_timeout));
        // Requests from now on are answered with no work started for the
        // worker (the engine is stopping), so only these need waiting for.
        self.replies_at_stop = std::mem::take(&mut self.replies);
        // With no credit, each request on the poll path ends with what it was
        // handed, which is pushed, and none is made again. Not aborted: one
        // that had claimed work would leave it claimed and never pushed.
        for ledger in self.ledgers.values() {
            ledger.state.lock().expect("ledger lock").credit = 0;
            // A request waiting for credit ends now rather than wait.
            ledger.granted.notify_waiters();
        }
        self.drain_when_served().await;
    }

    /// Once the engine is stopping and no request for work is under way any
    /// more, ask the worker to drain. Not before: the worker answers by ending
    /// the stream and resuming the session elsewhere, and a request that ended
    /// after that, having claimed work, would push it to a stream no one reads
    /// and leave it claimed until its timeout.
    async fn drain_when_served(&mut self) {
        let Some(close_by) = self.close_by else {
            return;
        };
        if self.drain_sent || !self.serving.is_empty() || !self.replies_at_stop.is_empty() {
            return;
        }
        self.drain_sent = true;
        // A worker that reads the stream ends it a round trip after reading
        // the request: one still on it after the drain answer time has
        // stopped reading, as has one whose stream cannot take the request.
        let asked_at = tokio::time::Instant::now();
        let close_by = close_by.min(asked_at + self.shared.settings.drain_answer_timeout);
        self.close_by = Some(close_by);
        let deadline = close_by.saturating_duration_since(asked_at);
        tokio::select! {
            _ = self.shared.send(engine_message::Message::Drain(DrainRequested {
                deadline: prost_types::Duration::try_from(deadline).ok(),
                reason: "the engine is shutting down".to_string(),
            })) => {}
            () = tokio::time::sleep_until(close_by) => {}
        }
        debug!(
            identity = %self.shared.hello.identity,
            deadline_ms = deadline.as_millis() as u64,
            "worker session: the engine is stopping; asked the worker to drain"
        );
    }

    /// Whether the session reads another of the worker's messages: not while
    /// it answers [`MAX_ANSWERS`] of them, or holds [`MAX_ANSWER_BYTES`] of
    /// those it answers.
    fn takes_more(&self) -> bool {
        self.replies.len() + self.replies_at_stop.len() < MAX_ANSWERS
            && self.answering.load(std::sync::atomic::Ordering::Relaxed) < MAX_ANSWER_BYTES
    }

    /// Whether the worker's next message waits for room in the receive
    /// budget now.
    fn waiting_for_room(&self) -> bool {
        self.room_waiting.as_ref().is_some_and(|w| *w.borrow())
    }

    /// Count the running tasks the session holds as heard from, unless that
    /// is already under way.
    fn keep_tasks_alive(&mut self) {
        while self.keeping_alive.try_join_next().is_some() {}
        if !self.keeping_alive.is_empty() {
            return;
        }
        let tokens: Vec<Vec<u8>> = self
            .shared
            .running_tasks
            .lock()
            .expect("running tasks lock")
            .keys()
            .cloned()
            .collect();
        if tokens.is_empty() {
            return;
        }
        let shared = Arc::clone(&self.shared);
        self.keeping_alive.spawn(async move {
            shared
                .delivery
                .keep_tasks_alive(&shared.caller, tokens)
                .await;
        });
    }

    /// Handle one message from the worker. An error ends the session.
    async fn receive(
        &mut self,
        message: WorkerMessage,
        received: crate::grpc::receive_budget::Received,
    ) -> Result<(), Status> {
        use worker_message::Message as M;
        let request_id = message.request_id;
        let Some(message) = message.message else {
            return Ok(());
        };
        match message {
            M::Hello(_) => Err(Status::invalid_argument("a session has one hello")),
            M::Credits(grant) => {
                for credit in grant.credits {
                    if !self.registered && credit.grant > 0 {
                        self.registered = true;
                        self.registration_id = self
                            .shared
                            .delivery
                            .register(&self.shared.caller, &self.shared.hello, &credit.task_queue)
                            .await?;
                    }
                    self.credit(credit)?;
                }
                Ok(())
            }
            M::Held(held) => {
                check_held(&held)?;
                {
                    let mut runs = self.shared.held_runs.lock().expect("held runs lock");
                    if held.replace {
                        runs.clear();
                    }
                    for run in held.runs_dropped {
                        runs.remove(&run);
                    }
                    runs.extend(held.runs_held);
                    if runs.len() > MAX_HELD {
                        return Err(Status::resource_exhausted(format!(
                            "a session may hold at most {MAX_HELD} runs"
                        )));
                    }
                }
                if let Some(tasks) = held.tasks_held {
                    let answering =
                        Answering::new(&self.answering, prost::Message::encoded_len(&tasks));
                    let release = Arc::clone(&self.shared).release_unheld(tasks.task_tokens);
                    self.replies.spawn(async move {
                        let _answering = answering;
                        release.await;
                    });
                }
                if let Some(activations) = held.activations_held {
                    let answering =
                        Answering::new(&self.answering, prost::Message::encoded_len(&activations));
                    let release = Arc::clone(&self.shared)
                        .release_unheld_activations(activations.execution_ids);
                    self.replies.spawn(async move {
                        let _answering = answering;
                        release.await;
                    });
                }
                Ok(())
            }
            M::Ping(ping) => {
                self.shared
                    .send(engine_message::Message::Pong(Pong { nonce: ping.nonce }))
                    .await;
                Ok(())
            }
            M::Drain(_) => {
                self.draining = true;
                for ledger in self.ledgers.values() {
                    ledger.state.lock().expect("ledger lock").credit = 0;
                }
                self.serving.abort_all();
                self.shared
                    .delivery
                    .drain(&self.shared.caller, &self.shared.hello)
                    .await;
                if let Some(registration_id) = self.take_actor_registration() {
                    self.shared
                        .delivery
                        .deregister_handlers(
                            &self.shared.caller,
                            &self.shared.hello,
                            &registration_id,
                        )
                        .await;
                }
                reply_to(&self.shared, request_id, Ok(None)).await;
                Ok(())
            }
            M::Load(load) => {
                if let Some(registration_id) = &self.registration_id {
                    self.shared
                        .delivery
                        .load(
                            &self.shared.caller,
                            &self.shared.hello,
                            registration_id,
                            load,
                            self.draining,
                        )
                        .await;
                }
                Ok(())
            }
            mut message => {
                if let Some(token) = reported_task(&message) {
                    self.shared
                        .running_tasks
                        .lock()
                        .expect("running tasks lock")
                        .remove(token);
                }
                let scheduled = self.credit_for_scheduled_tasks(&mut message);
                let shared = Arc::clone(&self.shared);
                let answering = Answering::new(&self.answering, message.encoded_len());
                let caller = shared.caller.holding(received);
                self.replies.spawn(async move {
                    let _answering = answering;
                    let answer = match fill_from_session(&shared.hello, &mut message) {
                        Ok(()) => shared.delivery.handle(&caller, message).await,
                        Err(status) => Err(status),
                    };
                    let answer = match scheduled {
                        Some((ledger, reserved, offered)) => {
                            shared
                                .hand_scheduled_tasks(answer, &ledger, reserved, offered)
                                .await
                        }
                        None => answer,
                    };
                    reply_to(&shared, request_id, answer).await;
                });
                Ok(())
            }
        }
    }

    /// For a workflow completion, set aside the credit of the task ledger of
    /// the queue its activation came from for the tasks it schedules past the
    /// slots the worker offered with it, and offer that credit as slots too:
    /// the ledger, the credit set aside and the slots the worker offered. See
    /// [`Shared::hand_scheduled_tasks`]. None for any other message, or
    /// when there is no such credit to give.
    fn credit_for_scheduled_tasks(
        &self,
        message: &mut worker_message::Message,
    ) -> Option<(Arc<Ledger>, u32, u32)> {
        use worker_message::Message as M;
        let execution_id = match message {
            M::CompleteWorkflow(m) => m.execution_id.clone(),
            M::FailWorkflow(m) => m.execution_id.clone(),
            M::ReleaseWorkflow(m) => m.execution_id.clone(),
            _ => return None,
        };
        let queue = self
            .shared
            .activation_queues
            .lock()
            .expect("activation queues lock")
            .remove(&execution_id)?
            .0;
        let M::CompleteWorkflow(m) = message else {
            return None;
        };
        if self.draining || self.close_by.is_some() {
            return None;
        }
        let scheduled = m
            .commands
            .iter()
            .filter(|c| {
                orcher_proto::orcher::v1::CommandType::try_from(c.command_type)
                    == Ok(orcher_proto::orcher::v1::CommandType::ScheduleTask)
            })
            .count();
        let offered = m.eager_task_slots;
        let wanted = u32::try_from(scheduled)
            .unwrap_or(u32::MAX)
            .saturating_sub(offered);
        if wanted == 0 {
            return None;
        }
        let ledger = Arc::clone(self.ledgers.get(&(WorkKind::Task, queue))?);
        let reserved = ledger.reserve_up_to(wanted);
        if reserved == 0 {
            return None;
        }
        m.eager_task_slots = offered.saturating_add(reserved);
        Some((ledger, reserved, offered))
    }

    /// Apply one credit change, starting the request that serves its ledger
    /// the first time.
    #[allow(clippy::result_large_err)]
    fn credit(&mut self, credit: orcher_proto::orcher::v1::Credit) -> Result<(), Status> {
        let kind = WorkKind::try_from(credit.kind).unwrap_or(WorkKind::Unspecified);
        let task_queue = match kind {
            WorkKind::Unspecified => {
                return Err(Status::invalid_argument("credit: kind is required"))
            }
            WorkKind::ActorOperation => String::new(),
            WorkKind::WorkflowActivation | WorkKind::Task => {
                if credit.task_queue.is_empty() {
                    return Err(Status::invalid_argument("credit: task_queue is required"));
                }
                if credit.task_queue.len() > MAX_QUEUE_BYTES {
                    return Err(Status::invalid_argument(format!(
                        "credit: task_queue is at most {MAX_QUEUE_BYTES} bytes"
                    )));
                }
                credit.task_queue
            }
        };
        if self.close_by.is_some() {
            // The engine is stopping and has asked the worker to drain: credit
            // it granted before it heard is of no use.
            return Ok(());
        }
        if self.draining && credit.grant > 0 {
            return Err(Status::failed_precondition(
                "the session is draining: it takes no more credit",
            ));
        }
        if kind != WorkKind::ActorOperation {
            if let Some(identity) = self.shared.caller.extensions.get::<ServiceIdentity>() {
                crate::grpc::auth::check_task_queue(identity, &task_queue)?;
            }
        }
        let key = (kind, task_queue);
        let ledger = match self.ledgers.get(&key) {
            Some(ledger) => Arc::clone(ledger),
            None if self.ledgers.len() >= MAX_SESSION_QUEUES => {
                return Err(Status::resource_exhausted(format!(
                    "a session takes work from at most {MAX_SESSION_QUEUES} task queues"
                )));
            }
            None => {
                let ledger = Arc::new(Ledger::default());
                let asks_elsewhere = kind == WorkKind::WorkflowActivation
                    && self.asked_elsewhere < QUEUES_ASKED_ELSEWHERE;
                if asks_elsewhere {
                    self.asked_elsewhere += 1;
                    ledger.set_engines(1 + self.shared.delivery.other_engines().len() as u32);
                }
                self.ledgers.insert(key.clone(), Arc::clone(&ledger));
                let poll_kind = match kind {
                    WorkKind::WorkflowActivation => Some(PollKind::Workflow),
                    WorkKind::Task => Some(PollKind::Task),
                    _ => None,
                };
                if let Some(presence) = poll_kind.and_then(|poll_kind| {
                    self.shared.delivery.presence(
                        &self.shared.caller,
                        &self.shared.hello,
                        Some((&key.1, poll_kind)),
                    )
                }) {
                    self.presences.push(presence);
                }
                for _ in 0..CLAIMS_PER_LEDGER {
                    self.serving.spawn(Arc::clone(&self.shared).serve(
                        kind,
                        key.1.clone(),
                        Arc::clone(&ledger),
                    ));
                }
                if asks_elsewhere {
                    self.serving.spawn(
                        Arc::clone(&self.shared)
                            .serve_other_engines(key.1.clone(), Arc::clone(&ledger)),
                    );
                }
                ledger
            }
        };
        {
            let mut state = ledger.state.lock().expect("ledger lock");
            state.credit = state
                .credit
                .saturating_sub(credit.withdraw)
                .saturating_add(credit.grant);
            if kind == WorkKind::WorkflowActivation {
                state.held_runs_only = credit.held_runs_only;
                state.or_journal_up_to = credit.or_journal_up_to;
            }
        }
        if credit.grant > 0 {
            ledger.granted.notify_waiters();
        }
        Ok(())
    }
}

/// Bytes of a worker's message held while the session answers it, given
/// back when the answer is done or given up.
struct Answering {
    total: Arc<std::sync::atomic::AtomicUsize>,
    bytes: usize,
}

impl Answering {
    fn new(total: &Arc<std::sync::atomic::AtomicUsize>, bytes: usize) -> Self {
        total.fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
        Self {
            total: Arc::clone(total),
            bytes,
        }
    }
}

impl Drop for Answering {
    fn drop(&mut self) {
        self.total
            .fetch_sub(self.bytes, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Refuse a held-work message past what a session keeps.
#[allow(clippy::result_large_err)]
fn check_held(held: &orcher_proto::orcher::v1::HeldWork) -> Result<(), Status> {
    let tasks = held
        .tasks_held
        .as_ref()
        .map(|t| &t.task_tokens[..])
        .unwrap_or(&[]);
    let activations = held
        .activations_held
        .as_ref()
        .map(|a| &a.execution_ids[..])
        .unwrap_or(&[]);
    if held.runs_held.len() > MAX_HELD || tasks.len() > MAX_HELD || activations.len() > MAX_HELD {
        return Err(Status::resource_exhausted(format!(
            "held work: at most {MAX_HELD} runs, tasks and activations each"
        )));
    }
    let too_long = held
        .runs_held
        .iter()
        .chain(&held.runs_dropped)
        .chain(activations)
        .any(|id| id.len() > MAX_HELD_ID_BYTES)
        || tasks.iter().any(|token| token.len() > MAX_HELD_TOKEN_BYTES);
    if too_long {
        return Err(Status::invalid_argument(format!(
            "held work: ids are at most {MAX_HELD_ID_BYTES} bytes, task tokens at most \
             {MAX_HELD_TOKEN_BYTES}"
        )));
    }
    Ok(())
}

/// The task an outcome reports the end of, if it reports one.
fn reported_task(message: &worker_message::Message) -> Option<&Vec<u8>> {
    use worker_message::Message as M;
    match message {
        M::CompleteTask(m) => Some(&m.task_token),
        M::FailTask(m) => Some(&m.task_token),
        M::CancelTask(m) => Some(&m.task_token),
        M::ReleaseTask(m) => Some(&m.task_token),
        _ => None,
    }
}

/// Answer `request_id`, if the worker asked for an answer.
async fn reply_to(
    shared: &Shared,
    request_id: u64,
    answer: Result<Option<session_reply::Answer>, Status>,
) {
    if request_id != 0 {
        // Tasks handed out eagerly in the answer run on this session as
        // pushed ones do, and are watched for cancellation as they are.
        match &answer {
            Ok(Some(session_reply::Answer::CompleteWorkflow(done))) => {
                shared.watch_tasks(&done.eager_tasks)
            }
            Ok(Some(session_reply::Answer::CompleteTask(done))) => {
                shared.watch_tasks(&done.eager_tasks)
            }
            _ => {}
        }
        shared
            .send(engine_message::Message::Reply(reply(request_id, answer)))
            .await;
    }
}

fn reply(request_id: u64, answer: Result<Option<session_reply::Answer>, Status>) -> SessionReply {
    match answer {
        Ok(answer) => SessionReply {
            request_id,
            error: None,
            answer,
        },
        Err(status) => SessionReply {
            request_id,
            error: Some(SessionError {
                code: status.code() as u32,
                message: status.message().to_string(),
            }),
            answer: None,
        },
    }
}

#[cfg(test)]
mod tests;
