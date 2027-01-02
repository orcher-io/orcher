//! Sessions served over a real gRPC connection, with a delivery that hands
//! out what the test queues and records what the session asks of it.

use super::*;
use orcher_proto::orcher::v1::{
    worker_session_client::WorkerSessionClient, CompleteTaskExecutionRequest,
    CompleteTaskExecutionResponse, CompleteWorkflowExecutionRequest, Credit, Drain, GrantCredits,
    HeldActivations, HeldTasks, HeldWork, Ping,
};
use std::collections::VecDeque;
use std::time::Instant;

/// The tasks a cancellation has stopped, by task id.
#[derive(Default)]
struct Stopped(Mutex<Vec<String>>);

#[async_trait]
impl cancels::StoppedTasks for Stopped {
    async fn stopped(&self, attempts: &[(String, String)]) -> Vec<usize> {
        let stopped = self.0.lock().unwrap();
        attempts
            .iter()
            .enumerate()
            .filter(|(_, (raw, _))| {
                let task_id = crate::grpc::task_token::decode(raw.as_bytes())
                    .map(|t| t.task_id)
                    .unwrap_or_default();
                stopped.contains(&task_id)
            })
            .map(|(i, _)| i)
            .collect()
    }
}

struct Fake {
    tasks: Mutex<VecDeque<PollTaskExecutionResponse>>,
    activations: Mutex<VecDeque<PollWorkflowExecutionResponse>>,
    ready: Notify,
    /// The `max` of every request on the poll path, in order.
    asked: Mutex<Vec<u32>>,
    /// The transport the metrics of every task request were labelled with.
    transports: Mutex<Vec<orcher_monitoring::metrics::polling::Transport>>,
    /// The held runs of every activation poll that restricted itself to them.
    held_polls: Mutex<Vec<HeldRuns>>,
    handled: Mutex<Vec<worker_message::Message>>,
    drained: Mutex<bool>,
    /// Sessions ended because their credential no longer held.
    cut_off: Mutex<usize>,
    /// How many times work another engine claimed was handed on.
    handed_from_elsewhere: std::sync::atomic::AtomicUsize,
    deregistered: Notify,
    deregistrations: Mutex<Vec<String>>,
    /// The queue of every registration.
    registered_queues: Mutex<Vec<String>>,
    /// Every actor handler registration ended.
    handlers_ended: Mutex<Vec<String>>,
    /// The registration id of every actor poll.
    actor_polls: Mutex<Vec<String>>,
    /// The actor registration still current: polls under any other are
    /// answered at once with nothing, as the engine answers them. Emptied
    /// to have it lapse.
    actor_registration: Mutex<String>,
    /// How many actor registrations were made.
    actor_registrations: std::sync::atomic::AtomicUsize,
    /// The registration id of every actor heartbeat.
    actor_heartbeats: Mutex<Vec<String>>,
    stopped: Arc<Stopped>,
    cancels: Arc<cancels::CancelWatch>,
    /// The tasks the worker's process was handed before its session
    /// opened, as the engine has them started.
    started_before: Mutex<Vec<Vec<u8>>>,
    /// The `started_before` of every read of them.
    started_before_asked: Mutex<Vec<i64>>,
    /// Every task handed back.
    released: Mutex<Vec<Vec<u8>>>,
    /// The `claimed_before` and held runs of every hand-back of activations.
    activations_released: Mutex<Vec<(i64, Vec<String>)>>,
    released_any: Notify,
    /// While set, workflow completions wait for its permits before they are
    /// answered.
    completion_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    /// How many workflow completions reached the gate.
    gated: std::sync::atomic::AtomicUsize,
    /// The activations other engines of the cluster claim, by node id.
    elsewhere: Mutex<std::collections::BTreeMap<String, VecDeque<PollWorkflowExecutionResponse>>>,
    /// How long a request on another engine waits there when it has nothing.
    elsewhere_wait: Mutex<Duration>,
    /// Every queue asked for on another engine.
    queues_asked_elsewhere: Mutex<std::collections::BTreeSet<String>>,
    /// How long a request on another engine takes to answer with a run.
    elsewhere_delay: Mutex<Duration>,
    /// Requests on other engines under way now, and the most there were.
    elsewhere_now: std::sync::atomic::AtomicUsize,
    elsewhere_most: std::sync::atomic::AtomicUsize,
    /// Requests made on other engines, in all.
    elsewhere_asked: std::sync::atomic::AtomicUsize,
    /// Who the session's presences count as polling.
    liveness: Arc<crate::worker::liveness::WorkerLiveness>,
    /// The tokens of every call counting running tasks as heard from.
    kept_alive: Mutex<Vec<Vec<Vec<u8>>>>,
}

/// When the fake's sessions open, in microseconds since the epoch.
const OPENED_AT: i64 = 1_700_000_000_000_000;

impl Default for Fake {
    fn default() -> Self {
        let stopped = Arc::new(Stopped::default());
        Self {
            tasks: Default::default(),
            activations: Default::default(),
            ready: Default::default(),
            asked: Default::default(),
            transports: Default::default(),
            held_polls: Default::default(),
            handled: Default::default(),
            drained: Default::default(),
            cut_off: Default::default(),
            handed_from_elsewhere: Default::default(),
            deregistered: Default::default(),
            deregistrations: Default::default(),
            registered_queues: Default::default(),
            handlers_ended: Default::default(),
            actor_polls: Default::default(),
            actor_registration: Default::default(),
            actor_registrations: Default::default(),
            actor_heartbeats: Default::default(),
            cancels: cancels::CancelWatch::with(stopped.clone(), Duration::from_millis(10)),
            stopped,
            started_before: Default::default(),
            started_before_asked: Default::default(),
            released: Default::default(),
            released_any: Default::default(),
            activations_released: Default::default(),
            completion_gate: Default::default(),
            gated: Default::default(),
            elsewhere: Default::default(),
            elsewhere_wait: Mutex::new(Duration::from_millis(20)),
            queues_asked_elsewhere: Default::default(),
            elsewhere_delay: Mutex::new(Duration::ZERO),
            elsewhere_now: Default::default(),
            elsewhere_most: Default::default(),
            elsewhere_asked: Default::default(),
            liveness: Default::default(),
            kept_alive: Default::default(),
        }
    }
}

impl Fake {
    fn add_tasks(&self, n: usize) {
        let mut tasks = self.tasks.lock().unwrap();
        let first = tasks.len();
        for i in 0..n {
            tasks.push_back(PollTaskExecutionResponse {
                task_token: format!("token-{}", first + i).into_bytes(),
                ..Default::default()
            });
        }
        self.ready.notify_waiters();
    }

    async fn take<T>(&self, from: &Mutex<VecDeque<T>>, max: u32) -> Vec<T> {
        self.asked.lock().unwrap().push(max);
        let deadline = Instant::now() + Duration::from_millis(200);
        loop {
            let ready = self.ready.notified();
            {
                let mut items = from.lock().unwrap();
                if !items.is_empty() {
                    let n = items.len().min(max as usize);
                    return items.drain(..n).collect();
                }
            }
            if tokio::time::timeout_at(deadline.into(), ready)
                .await
                .is_err()
            {
                return Vec::new();
            }
        }
    }
}

#[async_trait]
impl Delivery for Fake {
    async fn activations(
        &self,
        _caller: &Caller,
        poll: PollWorkflowExecutionRequest,
        max: u32,
    ) -> Result<Vec<PollWorkflowExecutionResponse>, Status> {
        if let Some(held) = poll.only_held_runs {
            self.held_polls.lock().unwrap().push(held);
        }
        Ok(self.take(&self.activations, max).await)
    }

    fn other_engines(&self) -> Vec<String> {
        self.elsewhere.lock().unwrap().keys().cloned().collect()
    }

    async fn activation_on(
        &self,
        _caller: &Caller,
        node: &str,
        poll: PollWorkflowExecutionRequest,
    ) -> Option<Result<PollWorkflowExecutionResponse, Status>> {
        self.queues_asked_elsewhere
            .lock()
            .unwrap()
            .insert(poll.task_queue);
        use std::sync::atomic::Ordering::SeqCst;
        self.elsewhere_asked.fetch_add(1, SeqCst);
        let now = self.elsewhere_now.fetch_add(1, SeqCst) + 1;
        self.elsewhere_most.fetch_max(now, SeqCst);
        let delay = *self.elsewhere_delay.lock().unwrap();
        tokio::time::sleep(delay).await;
        let found = self
            .elsewhere
            .lock()
            .unwrap()
            .get_mut(node)
            .and_then(VecDeque::pop_front);
        if found.is_none() {
            let wait = *self.elsewhere_wait.lock().unwrap();
            tokio::time::sleep(wait).await;
        }
        self.elsewhere_now.fetch_sub(1, SeqCst);
        Some(Ok(found.unwrap_or_default()))
    }

    async fn tasks(
        &self,
        _caller: &Caller,
        poll: PollTaskExecutionRequest,
        max: u32,
    ) -> Result<Vec<PollTaskExecutionResponse>, Status> {
        self.transports
            .lock()
            .unwrap()
            .push(orcher_monitoring::metrics::polling::Transport::current());
        if poll.task_queue == "forbidden" {
            return Err(Status::permission_denied("not your queue"));
        }
        if poll.task_queue == "revoked-elsewhere" {
            return Err(Status::unauthenticated("revoked"));
        }
        Ok(self.take(&self.tasks, max).await)
    }

    async fn actor_operations(
        &self,
        _caller: &Caller,
        poll: PollActorOperationRequest,
    ) -> Result<Vec<ActorOperation>, Status> {
        let current = *self.actor_registration.lock().unwrap() == poll.registration_id;
        self.actor_polls.lock().unwrap().push(poll.registration_id);
        if current {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        Ok(Vec::new())
    }

    async fn keep_tasks_alive(&self, _caller: &Caller, tokens: Vec<Vec<u8>>) {
        self.kept_alive.lock().unwrap().push(tokens);
    }

    async fn handle(
        &self,
        _caller: &Caller,
        message: worker_message::Message,
    ) -> Result<Option<session_reply::Answer>, Status> {
        if let worker_message::Message::CompleteWorkflow(m) = &message {
            let gate = self.completion_gate.lock().unwrap().clone();
            self.gated.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if let Some(gate) = gate {
                let _permit = gate.acquire().await.expect("gate open");
            }
            // As many eager tasks as it offers slots for, or one when it
            // offers none (as the engine would when it has tasks).
            let eager_tasks = (0..m.eager_task_slots.max(1))
                .map(|i| PollTaskExecutionResponse {
                    task_token: task_token(&if i == 0 {
                        "eager".to_string()
                    } else {
                        format!("eager-{i}")
                    }),
                    ..Default::default()
                })
                .collect();
            self.handled.lock().unwrap().push(message);
            return Ok(Some(session_reply::Answer::CompleteWorkflow(
                orcher_proto::orcher::v1::CompleteWorkflowExecutionResponse { eager_tasks },
            )));
        }
        self.handled.lock().unwrap().push(message);
        Ok(Some(session_reply::Answer::CompleteTask(
            CompleteTaskExecutionResponse::default(),
        )))
    }

    async fn register_handlers(
        &self,
        _caller: &Caller,
        hello: &SessionHello,
    ) -> Result<Option<String>, Status> {
        if hello.actor_handlers.is_empty() {
            return Ok(None);
        }
        let n = self
            .actor_registrations
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        let id = format!("actors-{n}");
        *self.actor_registration.lock().unwrap() = id.clone();
        Ok(Some(id))
    }

    async fn heartbeat_handlers(
        &self,
        _caller: &Caller,
        _hello: &SessionHello,
        registration_id: &str,
    ) -> bool {
        self.actor_heartbeats
            .lock()
            .unwrap()
            .push(registration_id.to_string());
        *self.actor_registration.lock().unwrap() == registration_id
    }

    async fn deregister_handlers(
        &self,
        _caller: &Caller,
        _hello: &SessionHello,
        registration_id: &str,
    ) {
        self.handlers_ended
            .lock()
            .unwrap()
            .push(registration_id.to_string());
    }

    fn watch_cancel(
        &self,
        token: &[u8],
        to: mpsc::UnboundedSender<Vec<u8>>,
    ) -> Option<cancels::Watching> {
        self.cancels.watch(token, to)
    }

    async fn open_session(&self, _caller: &Caller, hello: &SessionHello) -> (String, bool) {
        (
            session_id::new(OPENED_AT),
            hello.resume_session_id == "still-held",
        )
    }

    async fn register(
        &self,
        _caller: &Caller,
        _hello: &SessionHello,
        task_queue: &str,
    ) -> Result<Option<String>, Status> {
        self.registered_queues
            .lock()
            .unwrap()
            .push(task_queue.to_string());
        Ok(Some("registration-1".into()))
    }

    async fn load(
        &self,
        _caller: &Caller,
        _hello: &SessionHello,
        _registration_id: &str,
        _load: WorkerLoadMetrics,
        _draining: bool,
    ) {
    }

    async fn drain(&self, _caller: &Caller, _hello: &SessionHello) {
        *self.drained.lock().unwrap() = true;
    }

    async fn deregister(&self, _caller: &Caller, _hello: &SessionHello, registration_id: &str) {
        self.deregistrations
            .lock()
            .unwrap()
            .push(registration_id.to_string());
        self.deregistered.notify_waiters();
    }

    fn presence(
        &self,
        _caller: &Caller,
        hello: &SessionHello,
        queue: Option<(&str, PollKind)>,
    ) -> Option<PollPresence> {
        match queue {
            Some((task_queue, kind)) => self.liveness.polling(
                None,
                &hello.namespace,
                task_queue,
                kind,
                &hello.worker_instance_id,
                &hello.identity,
                None,
            ),
            None => self.liveness.present(
                None,
                &hello.namespace,
                &hello.worker_instance_id,
                &hello.identity,
                None,
            ),
        }
    }

    fn cut_off(&self, _caller: &Caller, _hello: &SessionHello) {
        *self.cut_off.lock().unwrap() += 1;
    }

    fn handed_work(&self, _caller: &Caller, _hello: &SessionHello) {
        self.handed_from_elsewhere
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    async fn tasks_started_before(
        &self,
        _caller: &Caller,
        _hello: &SessionHello,
        started_before: i64,
    ) -> Result<Vec<Vec<u8>>, Status> {
        let gate = self.completion_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            self.gated.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let _permit = gate.acquire().await.expect("gate open");
        }
        self.started_before_asked
            .lock()
            .unwrap()
            .push(started_before);
        Ok(self.started_before.lock().unwrap().clone())
    }

    async fn release_unheld_activations(
        &self,
        _caller: &Caller,
        _hello: &SessionHello,
        claimed_before: i64,
        held: &[String],
    ) -> Result<usize, Status> {
        self.activations_released
            .lock()
            .unwrap()
            .push((claimed_before, held.to_vec()));
        Ok(1)
    }

    async fn release_task(&self, _caller: &Caller, task_token: Vec<u8>, _reason: &str) {
        self.released.lock().unwrap().push(task_token);
        self.released_any.notify_waiters();
    }
}

struct Worker {
    send: mpsc::Sender<WorkerMessage>,
    receive: Streaming<EngineMessage>,
}

impl Worker {
    async fn send(&self, request_id: u64, message: worker_message::Message) {
        self.send
            .send(WorkerMessage {
                request_id,
                message: Some(message),
            })
            .await
            .expect("send");
    }

    async fn next(&mut self) -> engine_message::Message {
        tokio::time::timeout(Duration::from_secs(5), self.receive.next())
            .await
            .expect("a message in time")
            .expect("the stream is open")
            .expect("not an error")
            .message
            .expect("a message")
    }

    /// Nothing arrives for a while.
    async fn quiet(&mut self) {
        let next = tokio::time::timeout(Duration::from_millis(300), self.receive.next()).await;
        assert!(next.is_err(), "expected nothing, got {next:?}");
    }

    async fn grant(&self, credits: Vec<Credit>) {
        self.send(
            0,
            worker_message::Message::Credits(GrantCredits { credits }),
        )
        .await;
    }
}

fn hello() -> SessionHello {
    SessionHello {
        session_version: 1,
        identity: "worker@host".into(),
        worker_instance_id: "instance-1".into(),
        ..Default::default()
    }
}

fn tasks(task_queue: &str, grant: u32) -> Credit {
    Credit {
        kind: WorkKind::Task.into(),
        task_queue: task_queue.into(),
        grant,
        ..Default::default()
    }
}

async fn serve(fake: Arc<Fake>) -> WorkerSessionClient<tonic::transport::Channel> {
    serve_until(fake, EngineStop::default()).await
}

/// Serve sessions on an engine that `stop` stops.
async fn serve_until(
    fake: Arc<Fake>,
    stop: EngineStop,
) -> WorkerSessionClient<tonic::transport::Channel> {
    let settings = SessionSettings {
        poll_wait: Duration::from_millis(200),
        actor_heartbeat: Duration::from_millis(50),
        retry_after: Duration::from_millis(10),
        stop,
        ..Default::default()
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let address = listener.local_addr().unwrap();
    let incoming =
        tonic::transport::server::TcpIncoming::from_listener(listener, true, None).unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(WorkerSessionService::with_delivery(fake, settings).into_server())
            .serve_with_incoming(incoming),
    );
    WorkerSessionClient::connect(format!("http://{address}"))
        .await
        .expect("connect")
}

/// Open a session with `hello` and read its acceptance.
async fn open(fake: &Arc<Fake>, hello: SessionHello) -> (Worker, SessionAccepted) {
    open_on(serve(Arc::clone(fake)).await, hello).await
}

/// Open a session with `hello` through `client` and read its acceptance.
async fn open_on(
    mut client: WorkerSessionClient<tonic::transport::Channel>,
    hello: SessionHello,
) -> (Worker, SessionAccepted) {
    let (send, rx) = mpsc::channel(16);
    send.send(WorkerMessage {
        request_id: 0,
        message: Some(worker_message::Message::Hello(hello)),
    })
    .await
    .unwrap();
    let receive = client
        .open(receiver_stream(rx))
        .await
        .expect("open")
        .into_inner();
    let mut worker = Worker { send, receive };
    let engine_message::Message::Accepted(accepted) = worker.next().await else {
        panic!("the first message is not the acceptance");
    };
    (worker, accepted)
}

/// A hello naming an earlier session is told whether it resumed it, as the
/// engine judges from the process's record.
#[tokio::test]
async fn a_hello_resumes_a_session_whose_claims_are_still_held() {
    let fake = Arc::new(Fake::default());
    let resuming = |id: &str| SessionHello {
        resume_session_id: id.into(),
        ..hello()
    };
    let (_worker, accepted) = open(&fake, resuming("still-held")).await;
    assert!(accepted.resumed);
    let (_worker, accepted) = open(&fake, resuming("released")).await;
    assert!(!accepted.resumed);
}

/// A session id carries when it opened; one the engine did not issue
/// carries nothing.
#[test]
fn a_session_id_carries_when_it_opened() {
    let id = super::session_id::new(1_766_000_000_000_000);
    assert_eq!(
        super::session_id::opened_at(&id),
        Some(1_766_000_000_000_000)
    );
    for foreign in [
        "",
        "abc",
        "abc@1",
        &format!("{}@x", Uuid::new_v4()),
        &format!("{}@-1", Uuid::new_v4()),
    ] {
        assert_eq!(super::session_id::opened_at(foreign), None, "{foreign}");
    }
}

/// A hello opens the session, and the acceptance names it.
#[tokio::test]
async fn a_hello_is_accepted() {
    let fake = Arc::new(Fake::default());
    let (_worker, accepted) = open(&fake, hello()).await;
    assert!(!accepted.session_id.is_empty());
    assert!(!accepted.resumed);
    assert_eq!(accepted.session_version, 1);
    assert!(accepted.resume_window.is_some());
}

/// A session that does not start with a hello, or speaks another version,
/// is refused.
#[tokio::test]
async fn a_session_without_a_proper_hello_is_refused() {
    let fake = Arc::new(Fake::default());
    for (first, code) in [
        (
            worker_message::Message::Ping(Ping { nonce: 1 }),
            tonic::Code::InvalidArgument,
        ),
        (
            worker_message::Message::Hello(SessionHello {
                session_version: 99,
                ..hello()
            }),
            tonic::Code::FailedPrecondition,
        ),
        (
            worker_message::Message::Hello(SessionHello {
                worker_instance_id: String::new(),
                ..hello()
            }),
            tonic::Code::InvalidArgument,
        ),
    ] {
        let mut client = serve(Arc::clone(&fake)).await;
        let (send, rx) = mpsc::channel(4);
        send.send(WorkerMessage {
            request_id: 0,
            message: Some(first),
        })
        .await
        .unwrap();
        let refused = client.open(receiver_stream(rx)).await.expect_err("refused");
        assert_eq!(refused.code(), code, "{refused:?}");
    }
}

/// The engine never pushes more than the worker granted, and a grant later
/// lets the rest through.
#[tokio::test]
async fn work_is_pushed_up_to_the_credit_granted() {
    let fake = Arc::new(Fake::default());
    fake.add_tasks(5);
    let (mut worker, _) = open(&fake, hello()).await;

    worker.grant(vec![tasks("orders", 3)]).await;
    for _ in 0..3 {
        assert!(matches!(
            worker.next().await,
            engine_message::Message::Task(_)
        ));
    }
    worker.quiet().await;
    assert_eq!(
        fake.tasks.lock().unwrap().len(),
        2,
        "two tasks still queued"
    );

    worker.grant(vec![tasks("orders", 2)]).await;
    for _ in 0..2 {
        assert!(matches!(
            worker.next().await,
            engine_message::Message::Task(_)
        ));
    }
    assert!(
        fake.asked.lock().unwrap().iter().all(|max| *max <= 3),
        "a request asked for more than the credit: {:?}",
        fake.asked.lock().unwrap()
    );
}

/// Work claimed for a stream is counted as the stream's in the poll and
/// schedule-to-start metrics, which the claim code records.
#[tokio::test]
async fn work_claimed_for_a_stream_is_labelled_stream() {
    use orcher_monitoring::metrics::polling::Transport;
    let fake = Arc::new(Fake::default());
    fake.add_tasks(1);
    let (mut worker, _) = open(&fake, hello()).await;
    worker.grant(vec![tasks("orders", 1)]).await;
    assert!(matches!(
        worker.next().await,
        engine_message::Message::Task(_)
    ));
    let transports = fake.transports.lock().unwrap().clone();
    assert!(!transports.is_empty());
    assert!(
        transports.iter().all(|t| *t == Transport::Stream),
        "{transports:?}"
    );
    assert_eq!(Transport::current(), Transport::Poll, "outside a stream");
}

/// Credit beyond one request's share is asked for by more requests at once,
/// as a polling worker keeps several polls open; credit granted while one
/// waits starts another rather than waiting for it.
#[tokio::test]
async fn credit_is_served_by_several_requests_at_once() {
    let fake = Arc::new(Fake::default());
    let (mut worker, _) = open(&fake, hello()).await;

    worker.grant(vec![tasks("orders", 40)]).await;
    until("three requests open at once", || {
        fake.asked.lock().unwrap().len() >= 3
    })
    .await;
    let mut asked = fake.asked.lock().unwrap().clone();
    asked.sort_unstable();
    assert_eq!(asked, vec![8, 16, 16], "the credit split between requests");

    worker.grant(vec![tasks("orders", 2)]).await;
    until("a fourth request for the new credit", || {
        fake.asked.lock().unwrap().len() >= 4
    })
    .await;
    assert_eq!(fake.asked.lock().unwrap()[3], 2);

    fake.add_tasks(42);
    for _ in 0..42 {
        assert!(matches!(
            worker.next().await,
            engine_message::Message::Task(_)
        ));
    }
    worker.quiet().await;
    assert!(
        fake.tasks.lock().unwrap().is_empty(),
        "every task was pushed"
    );
}

/// Credit taken back is not used.
#[tokio::test]
async fn withdrawn_credit_is_not_used() {
    let fake = Arc::new(Fake::default());
    let (mut worker, _) = open(&fake, hello()).await;
    worker
        .grant(vec![Credit {
            withdraw: 0,
            ..tasks("orders", 0)
        }])
        .await;
    worker.grant(vec![tasks("orders", 2)]).await;
    worker
        .grant(vec![Credit {
            withdraw: 2,
            ..tasks("orders", 0)
        }])
        .await;
    // The request already open may still bring what it finds; wait it out.
    tokio::time::sleep(Duration::from_millis(300)).await;
    fake.add_tasks(2);
    worker.quiet().await;
}

/// An outcome is handed to its handler with the session's namespace and
/// identity filled in, and answered by its request id.
#[tokio::test]
async fn an_outcome_is_handled_and_answered() {
    let fake = Arc::new(Fake::default());
    let (mut worker, _) = open(&fake, hello()).await;
    worker
        .send(
            7,
            worker_message::Message::CompleteTask(CompleteTaskExecutionRequest {
                task_token: b"token".to_vec(),
                ..Default::default()
            }),
        )
        .await;
    let engine_message::Message::Reply(reply) = worker.next().await else {
        panic!("expected a reply");
    };
    assert_eq!(reply.request_id, 7);
    assert!(reply.error.is_none());
    assert!(matches!(
        reply.answer,
        Some(session_reply::Answer::CompleteTask(_))
    ));
    let handled = fake.handled.lock().unwrap();
    let Some(worker_message::Message::CompleteTask(complete)) = handled.first() else {
        panic!("the completion was not handled");
    };
    assert_eq!(complete.namespace, "default");
    assert_eq!(complete.identity, "worker@host");
}

/// An outcome that names another namespace is refused, and the session
/// stays open.
#[tokio::test]
async fn an_outcome_for_another_namespace_is_refused() {
    let fake = Arc::new(Fake::default());
    let (mut worker, _) = open(&fake, hello()).await;
    worker
        .send(
            8,
            worker_message::Message::CompleteTask(CompleteTaskExecutionRequest {
                namespace: "other".into(),
                ..Default::default()
            }),
        )
        .await;
    let engine_message::Message::Reply(reply) = worker.next().await else {
        panic!("expected a reply");
    };
    assert_eq!(reply.request_id, 8);
    assert_eq!(
        reply.error.map(|e| e.code),
        Some(tonic::Code::InvalidArgument as u32)
    );
    assert!(fake.handled.lock().unwrap().is_empty());

    worker
        .send(0, worker_message::Message::Ping(Ping { nonce: 42 }))
        .await;
    assert_eq!(
        worker.next().await,
        engine_message::Message::Pong(Pong { nonce: 42 })
    );
}

/// A credit limited to held runs asks the poll path only for the runs the
/// worker reported holding.
#[tokio::test]
async fn held_runs_reach_the_poll_path() {
    let fake = Arc::new(Fake::default());
    let (worker, _) = open(&fake, hello()).await;
    worker
        .send(
            0,
            worker_message::Message::Held(HeldWork {
                runs_held: vec!["run-1".into(), "run-2".into()],
                ..Default::default()
            }),
        )
        .await;
    worker
        .send(
            0,
            worker_message::Message::Held(HeldWork {
                runs_dropped: vec!["run-2".into()],
                ..Default::default()
            }),
        )
        .await;
    worker
        .grant(vec![Credit {
            kind: WorkKind::WorkflowActivation.into(),
            task_queue: "orders".into(),
            grant: 4,
            held_runs_only: true,
            or_journal_up_to: 50,
            ..Default::default()
        }])
        .await;
    let deadline = Instant::now() + Duration::from_secs(5);
    let held = loop {
        if let Some(held) = fake.held_polls.lock().unwrap().first().cloned() {
            break held;
        }
        assert!(Instant::now() < deadline, "no activation poll was made");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(held.execution_ids, vec!["run-1".to_string()]);
    assert_eq!(held.or_journal_up_to, 50);
}

/// A drain stops the pushing, tells the engine, and is answered.
#[tokio::test]
async fn a_drain_stops_the_work() {
    let fake = Arc::new(Fake::default());
    let (mut worker, _) = open(&fake, hello()).await;
    worker.grant(vec![tasks("orders", 5)]).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    worker
        .send(
            3,
            worker_message::Message::Drain(Drain {
                reason: "deploy".into(),
            }),
        )
        .await;
    let engine_message::Message::Reply(reply) = worker.next().await else {
        panic!("expected the drain's answer");
    };
    assert_eq!(reply.request_id, 3);
    assert!(*fake.drained.lock().unwrap());
    fake.add_tasks(2);
    worker.quiet().await;
}

/// A stopping engine asks each open session to drain, asks the poll path for
/// no more work on its behalf, and closes the stream at the close-by time if
/// the worker has not ended it: a stream never ends by itself, and the gRPC
/// server stops only once every call has.
#[tokio::test]
async fn a_stopping_engine_drains_its_sessions_and_closes_them() {
    let fake = Arc::new(Fake::default());
    let stop = EngineStop::default();
    let client = serve_until(Arc::clone(&fake), stop.clone()).await;
    let (mut worker, _) = open_on(client, hello()).await;
    worker.grant(vec![tasks("orders", 5)]).await;
    until("the poll path is asked", || {
        !fake.asked.lock().unwrap().is_empty()
    })
    .await;

    let close_in = Duration::from_millis(800);
    stop.stop(tokio::time::Instant::now() + close_in);
    let engine_message::Message::Drain(drain) = worker.next().await else {
        panic!("expected the engine to ask for a drain");
    };
    let deadline = Duration::try_from(drain.deadline.expect("a deadline")).unwrap();
    assert!(
        deadline > Duration::ZERO && deadline <= close_in,
        "deadline {deadline:?}"
    );

    // The request open when the engine stopped ends (the poll path answers a
    // stopping engine at once); none is made after it, even with credit
    // granted again and work waiting.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let asked = fake.asked.lock().unwrap().len();
    worker.grant(vec![tasks("orders", 5)]).await;
    fake.add_tasks(3);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(fake.asked.lock().unwrap().len(), asked, "asked again");
    assert_eq!(fake.tasks.lock().unwrap().len(), 3, "work was taken");

    // The worker does not end the stream: the engine does, in time.
    let ended = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match worker.receive.next().await {
                Some(Ok(_)) => continue,
                other => break other,
            }
        }
    })
    .await
    .expect("the stream closed by the close-by time");
    assert!(ended.is_none(), "closed without an error: {ended:?}");
}

/// Work a request had claimed when the engine stopped reaches the worker
/// before the drain does: the worker answers the drain by ending the stream,
/// and work pushed after that would sit claimed until its timeout.
#[tokio::test]
async fn work_claimed_as_the_engine_stops_is_pushed_before_the_drain() {
    let fake = Arc::new(Fake::default());
    let stop = EngineStop::default();
    let client = serve_until(Arc::clone(&fake), stop.clone()).await;
    let (mut worker, _) = open_on(client, hello()).await;
    worker.grant(vec![tasks("orders", 5)]).await;
    until("the poll path is asked", || {
        !fake.asked.lock().unwrap().is_empty()
    })
    .await;

    // The request under way is handed work just after the engine stops.
    stop.stop(tokio::time::Instant::now() + Duration::from_secs(5));
    tokio::time::sleep(Duration::from_millis(20)).await;
    fake.add_tasks(2);

    for _ in 0..2 {
        let message = worker.next().await;
        assert!(
            matches!(message, engine_message::Message::Task(_)),
            "expected the claimed task before the drain, got {message:?}"
        );
    }
    assert!(matches!(
        worker.next().await,
        engine_message::Message::Drain(_)
    ));
}

/// An answer under way when the engine stops reaches the worker before the
/// drain does: it may carry tasks started for the worker, which the worker
/// would never read once it has left the stream.
#[tokio::test]
async fn an_answer_under_way_as_the_engine_stops_comes_before_the_drain() {
    let fake = Arc::new(Fake::default());
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *fake.completion_gate.lock().unwrap() = Some(Arc::clone(&gate));
    let stop = EngineStop::default();
    let client = serve_until(Arc::clone(&fake), stop.clone()).await;
    let (mut worker, _) = open_on(client, hello()).await;
    worker
        .send(
            9,
            worker_message::Message::CompleteWorkflow(CompleteWorkflowExecutionRequest::default()),
        )
        .await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    stop.stop(tokio::time::Instant::now() + Duration::from_secs(5));
    worker.quiet().await;
    gate.add_permits(1);

    let engine_message::Message::Reply(reply) = worker.next().await else {
        panic!("expected the completion's answer before the drain");
    };
    assert_eq!(reply.request_id, 9);
    assert!(matches!(
        worker.next().await,
        engine_message::Message::Drain(_)
    ));
}

/// A stream that has not said hello when the engine stops is ended then,
/// rather than holding the server open to its drain deadline.
#[tokio::test]
async fn a_stream_without_its_hello_ends_when_the_engine_stops() {
    let fake = Arc::new(Fake::default());
    let stop = EngineStop::default();
    let mut client = serve_until(Arc::clone(&fake), stop.clone()).await;
    let (_send, rx) = mpsc::channel::<WorkerMessage>(1);
    let opening = tokio::spawn(async move { client.open(receiver_stream(rx)).await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    stop.stop(tokio::time::Instant::now() + Duration::from_secs(5));
    let refused = tokio::time::timeout(Duration::from_secs(2), opening)
        .await
        .expect("ended in time")
        .unwrap()
        .expect_err("refused");
    assert_eq!(refused.code(), tonic::Code::Unavailable);
}

/// A stopping engine opens no session: the worker is told to try another
/// engine.
#[tokio::test]
async fn a_stopping_engine_refuses_new_sessions() {
    let fake = Arc::new(Fake::default());
    let stop = EngineStop::default();
    let mut client = serve_until(Arc::clone(&fake), stop.clone()).await;
    stop.stop(tokio::time::Instant::now() + Duration::from_secs(5));
    let (send, rx) = mpsc::channel(1);
    send.send(WorkerMessage {
        request_id: 0,
        message: Some(worker_message::Message::Hello(hello())),
    })
    .await
    .unwrap();
    let refused = client.open(receiver_stream(rx)).await.expect_err("refused");
    assert_eq!(refused.code(), tonic::Code::Unavailable);
}

/// A queue the poll path refuses for good ends the session with its refusal.
#[tokio::test]
async fn a_refused_queue_ends_the_session() {
    let fake = Arc::new(Fake::default());
    let (mut worker, _) = open(&fake, hello()).await;
    worker.grant(vec![tasks("forbidden", 1)]).await;
    let ended = tokio::time::timeout(Duration::from_secs(5), worker.receive.next())
        .await
        .expect("in time")
        .expect("an item");
    assert_eq!(
        ended.err().map(|e| e.code()),
        Some(tonic::Code::PermissionDenied)
    );
}

/// A session that ends ends the worker's registration.
#[tokio::test]
async fn a_closed_session_is_deregistered() {
    let fake = Arc::new(Fake::default());
    let (worker, _) = open(&fake, hello()).await;
    worker.grant(vec![tasks("orders", 1)]).await;
    let deadline = Instant::now() + Duration::from_secs(5);
    while fake.registered_queues.lock().unwrap().is_empty() {
        assert!(Instant::now() < deadline, "not registered in time");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let deregistered = fake.deregistered.notified();
    drop(worker);
    tokio::time::timeout(Duration::from_secs(5), deregistered)
        .await
        .expect("deregistered in time");
    assert_eq!(
        *fake.deregistrations.lock().unwrap(),
        vec!["registration-1".to_string()]
    );
}

/// Sessions are counted as they open and end: a drained one as shut down,
/// one whose stream closed without a drain as disconnected, and one that
/// never opened as refused.
#[test]
fn sessions_are_counted_as_they_open_and_end() {
    use orcher_monitoring::metrics::testing::Recorded;
    use orcher_monitoring::metrics::worker_session::names;

    /// Open a session, register it, optionally drain it, and close it.
    async fn session(fake: &Arc<Fake>, drain: bool) {
        let (mut worker, _) = open(fake, hello()).await;
        worker.grant(vec![tasks("orders", 1)]).await;
        let deadline = Instant::now() + Duration::from_secs(5);
        while fake.registered_queues.lock().unwrap().is_empty() {
            assert!(Instant::now() < deadline, "not registered in time");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        if drain {
            worker
                .send(
                    1,
                    worker_message::Message::Drain(Drain {
                        reason: "deploy".into(),
                    }),
                )
                .await;
            let _ = worker.next().await;
        }
        let deregistered = fake.deregistered.notified();
        drop(worker);
        tokio::time::timeout(Duration::from_secs(5), deregistered)
            .await
            .expect("deregistered in time");
    }

    // Its own current-thread runtime, so the sessions' tasks record where
    // the test reads.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let recorded = Recorded::capture(|| {
        runtime.block_on(async {
            session(&Arc::new(Fake::default()), true).await;
            session(&Arc::new(Fake::default()), false).await;
            let (_still_open, _) = open(&Arc::new(Fake::default()), hello()).await;
            let mut client = serve(Arc::new(Fake::default())).await;
            let (send, rx) = mpsc::channel(4);
            send.send(WorkerMessage {
                request_id: 0,
                message: Some(worker_message::Message::Ping(Ping { nonce: 1 })),
            })
            .await
            .unwrap();
            assert!(client.open(receiver_stream(rx)).await.is_err());
        })
    });
    assert_eq!(recorded.counter(names::SESSIONS_OPENED_TOTAL), 3);
    assert_eq!(recorded.gauge(names::SESSIONS_OPEN), Some(1.0));
    for (reason, count) in [
        ("shutdown", 1),
        ("disconnected", 1),
        ("refused", 1),
        ("error", 0),
    ] {
        assert_eq!(
            recorded.counter_with(names::SESSIONS_ENDED_TOTAL, "reason", reason),
            count,
            "{reason}"
        );
    }
}

/// The worker is registered once, at its first credit, under the queue that
/// credit names, as a polling worker registers under the queue it polls.
#[tokio::test]
async fn the_worker_is_registered_under_its_first_credited_queue() {
    let fake = Arc::new(Fake::default());
    let (worker, _) = open(&fake, hello()).await;
    worker
        .send(0, worker_message::Message::Ping(Ping { nonce: 1 }))
        .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        fake.registered_queues.lock().unwrap().is_empty(),
        "registered before any credit"
    );
    worker
        .grant(vec![tasks("orders", 2), tasks("billing", 1)])
        .await;
    worker.grant(vec![tasks("orders", 1)]).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        *fake.registered_queues.lock().unwrap(),
        vec!["orders".to_string()]
    );
}

fn task_token(task_id: &str) -> Vec<u8> {
    crate::grpc::task_token::encode(&crate::grpc::task_token::NewTaskToken {
        workflow_id: &Uuid::new_v4().to_string(),
        execution_id: "exec",
        task_id,
        attempt: 1,
        started_at_ms: 0,
        organization_id: None,
    })
    .into_bytes()
}

/// A task the session pushed is sent a cancel as soon as a cancellation
/// stops it, and a task the worker already reported is not.
#[tokio::test]
async fn a_cancellation_reaches_the_running_task_at_once() {
    let fake = Arc::new(Fake::default());
    {
        let mut tasks = fake.tasks.lock().unwrap();
        for task_id in ["charge", "ship"] {
            tasks.push_back(PollTaskExecutionResponse {
                task_token: task_token(task_id),
                ..Default::default()
            });
        }
    }
    let (mut worker, _) = open(&fake, hello()).await;
    worker.grant(vec![tasks("orders", 2)]).await;
    let mut tokens = Vec::new();
    for _ in 0..2 {
        let engine_message::Message::Task(task) = worker.next().await else {
            panic!("expected a task");
        };
        tokens.push(task.task_token);
    }
    // The worker reports "ship" before anything stops it.
    worker
        .send(
            1,
            worker_message::Message::CompleteTask(CompleteTaskExecutionRequest {
                task_token: tokens[1].clone(),
                ..Default::default()
            }),
        )
        .await;
    assert!(matches!(
        worker.next().await,
        engine_message::Message::Reply(_)
    ));
    fake.stopped
        .0
        .lock()
        .unwrap()
        .extend(["charge".to_string(), "ship".to_string()]);
    let engine_message::Message::Cancel(cancel) = worker.next().await else {
        panic!("expected a cancel");
    };
    assert_eq!(
        cancel.target,
        Some(cancel_requested::Target::TaskToken(tokens[0].clone()))
    );
    worker.quiet().await;
}

/// A worker that declared actor handlers polls under its registration, and
/// the registration ends when the session does.
#[tokio::test]
async fn actors_poll_under_the_sessions_registration() {
    let fake = Arc::new(Fake::default());
    let (worker, _) = open(
        &fake,
        SessionHello {
            actor_handlers: vec![orcher_proto::orcher::v1::ActorHandler {
                actor_name: "Cart".into(),
                operation: "add".into(),
                ..Default::default()
            }],
            ..hello()
        },
    )
    .await;
    worker
        .grant(vec![Credit {
            kind: WorkKind::ActorOperation.into(),
            grant: 1,
            ..Default::default()
        }])
        .await;
    let deadline = Instant::now() + Duration::from_secs(5);
    while fake.actor_polls.lock().unwrap().is_empty() {
        assert!(Instant::now() < deadline, "no actor poll");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(fake.actor_polls.lock().unwrap()[0], "actors-1");
    drop(worker);
    let deadline = Instant::now() + Duration::from_secs(5);
    while fake.handlers_ended.lock().unwrap().is_empty() {
        assert!(Instant::now() < deadline, "the registration was not ended");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        *fake.handlers_ended.lock().unwrap(),
        vec!["actors-1".to_string()]
    );
}

/// A session whose stream is dropped keeps its actor registration for the
/// disconnect grace, as what its process holds is kept: a live worker whose
/// connection was cut has its handlers registered while it comes back.
/// Then the registration ends.
#[tokio::test]
async fn a_dropped_sessions_actor_registration_ends_only_after_the_grace() {
    let fake = Arc::new(Fake::default());
    let (worker, _) = open(&fake, with_actors()).await;
    let dropped = Instant::now();
    drop(worker);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        fake.handlers_ended.lock().unwrap().is_empty(),
        "ended within the grace"
    );
    until("the registration was not ended after the grace", || {
        !fake.handlers_ended.lock().unwrap().is_empty()
    })
    .await;
    assert!(dropped.elapsed() >= Duration::from_secs(2));
    assert_eq!(
        *fake.handlers_ended.lock().unwrap(),
        vec!["actors-1".to_string()]
    );
}

fn with_actors() -> SessionHello {
    SessionHello {
        actor_handlers: vec![orcher_proto::orcher::v1::ActorHandler {
            actor_name: "Cart".into(),
            operation: "add".into(),
            ..Default::default()
        }],
        ..hello()
    }
}

async fn until(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !done() {
        assert!(Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A session serving only actors polls no queue, yet its process counts as
/// seen for as long as it is open, and not after: otherwise a live process
/// serving only actors is taken for gone a lapse after it connects.
#[tokio::test]
async fn a_session_serving_only_actors_counts_as_seen_while_open() {
    let fake = Arc::new(Fake::default());
    let seen_now = |fake: &Fake| {
        let since = Instant::now();
        fake.liveness
            .take_seen(since)
            .iter()
            .any(|s| s.worker_instance_id == "instance-1" && s.seen_ago_ms == 0)
    };
    let (worker, _) = open(&fake, with_actors()).await;
    until("not seen while open", || seen_now(&fake)).await;
    assert!(fake.liveness.take_pollers(Instant::now()).is_empty());
    drop(worker);
    until("still seen once closed", || !seen_now(&fake)).await;

    // A session with no actors is not counted for them.
    let (_worker, _) = open(&fake, hello()).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!seen_now(&fake));
}

/// While the stream is open, the session keeps its actor registration
/// alive, and makes it again once it has lapsed.
#[tokio::test]
async fn the_session_keeps_its_actor_registration_alive() {
    let fake = Arc::new(Fake::default());
    let (_worker, _) = open(&fake, with_actors()).await;
    until("no heartbeat", || {
        fake.actor_heartbeats.lock().unwrap().len() >= 2
    })
    .await;
    assert!(fake
        .actor_heartbeats
        .lock()
        .unwrap()
        .iter()
        .all(|id| id == "actors-1"));

    fake.actor_registration.lock().unwrap().clear();
    until("not registered again", || {
        *fake.actor_registration.lock().unwrap() == "actors-2"
    })
    .await;
}

/// An actor poll answered at once with nothing, its registration having
/// ended, is not asked again in a loop: the session registers again and
/// polls under the new registration.
#[tokio::test]
async fn an_ended_registration_is_made_again_not_polled_in_a_loop() {
    let fake = Arc::new(Fake::default());
    let (worker, _) = open(&fake, with_actors()).await;
    fake.actor_registration.lock().unwrap().clear();
    worker
        .grant(vec![Credit {
            kind: WorkKind::ActorOperation.into(),
            grant: 1,
            ..Default::default()
        }])
        .await;
    until("no poll under a new registration", || {
        fake.actor_polls
            .lock()
            .unwrap()
            .iter()
            .any(|id| id == "actors-2")
    })
    .await;
    let early = fake
        .actor_polls
        .lock()
        .unwrap()
        .iter()
        .filter(|id| *id == "actors-1")
        .count();
    assert!(
        early <= 2,
        "asked {early} times under the ended registration"
    );
}

/// A task handed out eagerly in the answer to a workflow's completion is
/// watched as a pushed one is: its cancellation reaches it at once.
#[tokio::test]
async fn a_cancellation_reaches_an_eagerly_handed_task_at_once() {
    let fake = Arc::new(Fake::default());
    let (mut worker, _) = open(&fake, hello()).await;
    worker
        .send(
            1,
            worker_message::Message::CompleteWorkflow(Default::default()),
        )
        .await;
    let engine_message::Message::Reply(reply) = worker.next().await else {
        panic!("expected the answer");
    };
    let Some(session_reply::Answer::CompleteWorkflow(done)) = reply.answer else {
        panic!("expected the completion's answer");
    };
    fake.stopped.0.lock().unwrap().push("eager".to_string());
    let engine_message::Message::Cancel(cancel) = worker.next().await else {
        panic!("expected a cancel");
    };
    assert_eq!(
        cancel.target,
        Some(cancel_requested::Target::TaskToken(
            done.eager_tasks[0].task_token.clone()
        ))
    );
}

/// A resuming worker that lists the tasks it holds has every other task its
/// process was handed before the session opened handed back at once: one
/// pushed on the stream that dropped, which it never read.
#[tokio::test]
async fn tasks_a_resuming_worker_does_not_hold_are_handed_back() {
    let fake = Arc::new(Fake::default());
    let (lost, running, reported) = (
        task_token("lost"),
        task_token("running"),
        task_token("reported"),
    );
    *fake.started_before.lock().unwrap() = vec![lost.clone(), running.clone(), reported.clone()];
    let (worker, accepted) = open(
        &fake,
        SessionHello {
            resume_session_id: "still-held".into(),
            ..hello()
        },
    )
    .await;
    assert!(accepted.resumed);
    worker
        .send(
            0,
            worker_message::Message::Held(HeldWork {
                replace: true,
                tasks_held: Some(HeldTasks {
                    task_tokens: vec![running, reported],
                }),
                ..Default::default()
            }),
        )
        .await;
    until("the lost task handed back", || {
        !fake.released.lock().unwrap().is_empty()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(*fake.released.lock().unwrap(), vec![lost]);
    assert_eq!(*fake.started_before_asked.lock().unwrap(), vec![OPENED_AT]);
}

/// A worker that says nothing of its tasks, as one on an older sdk-core,
/// has none handed back, however many it was handed.
#[tokio::test]
async fn a_worker_that_lists_no_tasks_keeps_them_all() {
    let fake = Arc::new(Fake::default());
    *fake.started_before.lock().unwrap() = vec![task_token("running")];
    let (worker, _) = open(
        &fake,
        SessionHello {
            resume_session_id: "still-held".into(),
            ..hello()
        },
    )
    .await;
    worker
        .send(
            0,
            worker_message::Message::Held(HeldWork {
                replace: true,
                runs_held: vec!["run-1".into()],
                ..Default::default()
            }),
        )
        .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(fake.released.lock().unwrap().is_empty());
    assert!(fake.started_before_asked.lock().unwrap().is_empty());
    assert!(fake.activations_released.lock().unwrap().is_empty());
}

/// A task pushed on this session is never handed back for not being
/// listed, even if the engine's clock put its start before the session's.
#[tokio::test]
async fn a_task_pushed_on_this_session_is_not_handed_back() {
    let fake = Arc::new(Fake::default());
    let new = task_token("new");
    fake.tasks
        .lock()
        .unwrap()
        .push_back(PollTaskExecutionResponse {
            task_token: new.clone(),
            ..Default::default()
        });
    *fake.started_before.lock().unwrap() = vec![new];
    let (mut worker, _) = open(&fake, hello()).await;
    worker.grant(vec![tasks("orders", 1)]).await;
    assert!(matches!(
        worker.next().await,
        engine_message::Message::Task(_)
    ));
    worker
        .send(
            0,
            worker_message::Message::Held(HeldWork {
                replace: true,
                tasks_held: Some(HeldTasks::default()),
                ..Default::default()
            }),
        )
        .await;
    until("the tasks read", || {
        !fake.started_before_asked.lock().unwrap().is_empty()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(fake.released.lock().unwrap().is_empty());
}

/// A workflow's completion on the stream is filled in with the session's
/// process, so tasks started eagerly by it are known to be that process's.
#[test]
fn a_completion_carries_the_sessions_process() {
    let mut message =
        worker_message::Message::CompleteWorkflow(CompleteWorkflowExecutionRequest::default());
    fill_from_session(&hello(), &mut message).unwrap();
    let worker_message::Message::CompleteWorkflow(m) = message else {
        unreachable!()
    };
    assert_eq!(m.worker_instance_id, "instance-1");

    let mut other = worker_message::Message::CompleteWorkflow(CompleteWorkflowExecutionRequest {
        worker_instance_id: "instance-2".into(),
        ..Default::default()
    });
    assert!(fill_from_session(&hello(), &mut other).is_err());
}

/// A resuming worker that lists the runs whose activation it holds has every
/// other activation its process was handed before the session opened handed
/// out again, and only those.
#[tokio::test]
async fn activations_a_resuming_worker_does_not_hold_are_handed_out_again() {
    let fake = Arc::new(Fake::default());
    let (worker, _) = open(
        &fake,
        SessionHello {
            resume_session_id: "still-held".into(),
            ..hello()
        },
    )
    .await;
    worker
        .send(
            0,
            worker_message::Message::Held(HeldWork {
                runs_held: vec!["cached".into(), "working".into()],
                activations_held: Some(HeldActivations {
                    execution_ids: vec!["working".into()],
                }),
                ..Default::default()
            }),
        )
        .await;
    until("the activations handed out again", || {
        !fake.activations_released.lock().unwrap().is_empty()
    })
    .await;
    assert_eq!(
        *fake.activations_released.lock().unwrap(),
        vec![(OPENED_AT, vec!["working".to_string()])]
    );
}

/// A gRPC server, stopped by `stop` with the drain deadline `drain`, that
/// serves sessions with `settings` and tracks its connections as the engine
/// does. Resolves to whether every call had ended by the drain deadline.
async fn serve_tracked(
    fake: Arc<Fake>,
    settings: SessionSettings,
    stopped: tokio::sync::oneshot::Receiver<()>,
    drain: Duration,
) -> (
    std::net::SocketAddr,
    tokio::task::JoinHandle<Option<Duration>>,
) {
    use crate::grpc::connections::{Connections, ConnectionsLayer};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let address = listener.local_addr().unwrap();
    let connections = Connections::default();
    let tracking = connections.clone();
    let incoming = futures::stream::unfold(listener, move |listener| {
        let tracking = tracking.clone();
        async move {
            let accepted = listener.accept().await.map(|(stream, peer)| {
                stream.set_nodelay(true).ok();
                {
                    let local = stream.local_addr().ok();
                    tracking.track(stream, Some(peer), local)
                }
            });
            Some((accepted, listener))
        }
    });
    let (stopping, stop_serving) = tokio::sync::oneshot::channel::<()>();
    let server = tonic::transport::Server::builder()
        .layer(ConnectionsLayer::new(connections))
        .add_service(WorkerSessionService::with_delivery(fake, settings).into_server())
        .serve_with_incoming_shutdown(incoming, async {
            let _ = stop_serving.await;
        });
    let served = tokio::spawn(async move {
        tokio::pin!(server);
        tokio::select! {
            _ = &mut server => return Some(Duration::ZERO),
            _ = stopped => {}
        }
        let _ = stopping.send(());
        let at = Instant::now();
        tokio::time::timeout(drain, server)
            .await
            .ok()
            .map(|_| at.elapsed())
    });
    (address, served)
}

/// A client on `address` whose windows hold one 64 KiB message at most.
async fn narrow_client(address: std::net::SocketAddr) -> tonic::transport::Channel {
    tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .initial_stream_window_size(65_535)
        .initial_connection_window_size(65_535)
        .connect()
        .await
        .unwrap()
}

/// Queue `n` small tasks.
fn add_tasks(fake: &Fake, n: usize) {
    let mut queued = fake.tasks.lock().unwrap();
    for i in 0..n {
        queued.push_back(PollTaskExecutionResponse {
            task_token: task_token(&format!("small-{i}")),
            ..Default::default()
        });
    }
}

/// Queue `n` tasks of 64 KiB each.
fn add_large_tasks(fake: &Fake, n: usize) {
    let mut queued = fake.tasks.lock().unwrap();
    for i in 0..n {
        let mut token = task_token(&format!("large-{i}"));
        token.extend(vec![b'x'; 64 * 1024]);
        queued.push_back(PollTaskExecutionResponse {
            task_token: token,
            ..Default::default()
        });
    }
}

/// A worker that stops reading (a frozen process) with work queued for it
/// holds its stream open under HTTP/2 flow control. It is let go once the
/// time to move has passed, and its connection, which serves nothing else,
/// is closed: the server stops then, not at its drain deadline.
#[tokio::test]
async fn a_worker_that_stops_reading_does_not_hold_the_engine_stop() {
    let fake = Arc::new(Fake::default());
    add_large_tasks(&fake, 20);
    let stop = EngineStop::default();
    let settings = SessionSettings {
        poll_wait: Duration::from_millis(200),
        stop: stop.clone(),
        move_timeout: Duration::from_secs(1),
        ..Default::default()
    };
    let (stopped, stop_server) = tokio::sync::oneshot::channel();
    let (address, served) = serve_tracked(
        Arc::clone(&fake),
        settings,
        stop_server,
        Duration::from_secs(10),
    )
    .await;
    let channel = narrow_client(address).await;
    let (worker, _) = open_on(WorkerSessionClient::new(channel), hello()).await;
    // Credit for every task, none of which the worker reads.
    worker.grant(vec![tasks("q", 28)]).await;
    until("the tasks are taken", || {
        fake.tasks.lock().unwrap().is_empty()
    })
    .await;

    stop.stop(tokio::time::Instant::now() + Duration::from_secs(30));
    let _ = stopped.send(());
    let took = served
        .await
        .unwrap()
        .expect("the server stopped before its drain deadline");
    assert!(
        took < Duration::from_secs(2) + crate::grpc::connections::QUIET,
        "the server took {took:?}"
    );
    drop(worker);
}

/// A worker that does not end its stream soon after it was asked to drain is
/// taken to have stopped reading: the engine stops without waiting out the
/// whole time to move.
#[tokio::test]
async fn a_worker_that_does_not_answer_the_drain_is_let_go_early() {
    let fake = Arc::new(Fake::default());
    add_large_tasks(&fake, 20);
    let stop = EngineStop::default();
    let settings = SessionSettings {
        poll_wait: Duration::from_millis(200),
        stop: stop.clone(),
        move_timeout: Duration::from_secs(30),
        drain_answer_timeout: Duration::from_secs(1),
        ..Default::default()
    };
    let (stopped, stop_server) = tokio::sync::oneshot::channel();
    let (address, served) = serve_tracked(
        Arc::clone(&fake),
        settings,
        stop_server,
        Duration::from_secs(60),
    )
    .await;
    let channel = narrow_client(address).await;
    let (worker, _) = open_on(WorkerSessionClient::new(channel), hello()).await;
    worker.grant(vec![tasks("q", 28)]).await;
    until("the tasks are taken", || {
        fake.tasks.lock().unwrap().is_empty()
    })
    .await;
    // Nothing read for a while, as a frozen worker reads nothing.
    tokio::time::sleep(crate::grpc::connections::QUIET).await;

    stop.stop(tokio::time::Instant::now() + Duration::from_secs(60));
    let _ = stopped.send(());
    let took = served
        .await
        .unwrap()
        .expect("the server stopped before its drain deadline");
    assert!(
        took < Duration::from_secs(1) + crate::grpc::connections::QUIET,
        "the server took {took:?}: the session waited for its time to move, \
         or its connection for a quiet time after being given up on"
    );
    drop(worker);
}

/// A worker that reads its stream and leaves when asked, on the same
/// connection as one that stopped reading (as behind a proxy that carries
/// many clients on one connection), ends its session cleanly, before the
/// connection is closed for the stalled one.
#[tokio::test]
async fn a_worker_that_moves_beside_a_stalled_one_leaves_cleanly() {
    let fake = Arc::new(Fake::default());
    add_large_tasks(&fake, 20);
    let stop = EngineStop::default();
    let settings = SessionSettings {
        poll_wait: Duration::from_millis(200),
        stop: stop.clone(),
        move_timeout: Duration::from_secs(1),
        ..Default::default()
    };
    let (stopped, stop_server) = tokio::sync::oneshot::channel();
    let (address, served) = serve_tracked(
        Arc::clone(&fake),
        settings,
        stop_server,
        Duration::from_secs(10),
    )
    .await;
    let channel = narrow_client(address).await;
    let (stalled, _) = open_on(WorkerSessionClient::new(channel.clone()), hello()).await;
    stalled.grant(vec![tasks("q", 28)]).await;
    until("the tasks are taken", || {
        fake.tasks.lock().unwrap().is_empty()
    })
    .await;
    let (mut moving, _) = open_on(WorkerSessionClient::new(channel), hello()).await;

    stop.stop(tokio::time::Instant::now() + Duration::from_secs(30));
    let _ = stopped.send(());
    let engine_message::Message::Drain(_) = moving.next().await else {
        panic!("expected a drain request");
    };
    // The worker leaves, as sdk-core does, by ending its side of the stream.
    let Worker { send, mut receive } = moving;
    drop(send);
    let ended = tokio::time::timeout(Duration::from_millis(500), async {
        loop {
            match receive.next().await {
                Some(Ok(_)) => continue,
                other => break other,
            }
        }
    })
    .await
    .expect("the session ended at once");
    assert!(ended.is_none(), "ended without an error: {ended:?}");
    let took = served
        .await
        .unwrap()
        .expect("the server stopped before its drain deadline");
    assert!(
        took < Duration::from_secs(2) + crate::grpc::connections::QUIET,
        "the server took {took:?}"
    );
    drop(stalled);
}

/// The tasks a workflow's completion schedules past the slots the worker
/// offers with it are handed out with it all the same, against the task
/// credit the worker granted for the queue its activation came from: the
/// answer keeps those it offered slots for, and the rest are pushed, using
/// the credit.
#[tokio::test]
async fn tasks_a_completion_schedules_are_handed_out_against_the_sessions_credit() {
    let fake = Arc::new(Fake::default());
    fake.activations
        .lock()
        .unwrap()
        .push_back(PollWorkflowExecutionResponse {
            execution_id: "run-1".into(),
            task_queue: "orders".into(),
            ..Default::default()
        });
    let (mut worker, _) = open(&fake, hello()).await;
    worker
        .grant(vec![
            Credit {
                kind: WorkKind::WorkflowActivation.into(),
                ..tasks("orders", 1)
            },
            // More than the requests the ledger keeps open ask for (four of
            // sixteen): two are left for the completion.
            tasks("orders", 66),
        ])
        .await;
    let engine_message::Message::Activation(activation) = worker.next().await else {
        panic!("expected the activation");
    };
    assert_eq!(activation.execution_id, "run-1");
    let schedule = orcher_proto::orcher::v1::Command {
        command_type: orcher_proto::orcher::v1::CommandType::ScheduleTask.into(),
        ..Default::default()
    };
    worker
        .send(
            1,
            worker_message::Message::CompleteWorkflow(
                orcher_proto::orcher::v1::CompleteWorkflowExecutionRequest {
                    execution_id: "run-1".into(),
                    commands: vec![schedule.clone(), schedule.clone(), schedule],
                    eager_task_slots: 1,
                    ..Default::default()
                },
            ),
        )
        .await;
    let mut pushed = Vec::new();
    let answered = loop {
        match worker.next().await {
            engine_message::Message::Task(task) => pushed.push(task.task_token),
            engine_message::Message::Reply(reply) => break reply,
            other => panic!("unexpected {other:?}"),
        }
    };
    let Some(session_reply::Answer::CompleteWorkflow(done)) = answered.answer else {
        panic!("expected the completion's answer");
    };
    assert_eq!(
        done.eager_tasks.len(),
        1,
        "the answer keeps the slot offered"
    );
    assert_eq!(pushed.len(), 2, "the other two are pushed");
    let offered = match fake.handled.lock().unwrap().last() {
        Some(worker_message::Message::CompleteWorkflow(sent)) => sent.eager_task_slots,
        other => panic!("expected the completion handled, got {other:?}"),
    };
    assert_eq!(offered, 3, "offered with the session's credit");
    // The credit they used is gone: of 70 tasks more, the 64 it leaves are
    // pushed, no more.
    fake.add_tasks(70);
    for _ in 0..64 {
        let engine_message::Message::Task(_) = worker.next().await else {
            panic!("expected a task the credit allows");
        };
    }
    worker.quiet().await;
}

#[test]
fn activations_never_answered_are_forgotten_once_old() {
    let start = tokio::time::Instant::now();
    let mut queues = HashMap::new();
    let old: Vec<_> = (0..MAX_ACTIVATION_QUEUES)
        .map(|i| (format!("old-{i}"), "q".to_string()))
        .collect();
    remember_activation_queues(&mut queues, old.into_iter(), start);
    assert_eq!(queues.len(), MAX_ACTIVATION_QUEUES);

    // Still young: nothing is forgotten, even past the size.
    remember_activation_queues(
        &mut queues,
        std::iter::once(("young".to_string(), "q".to_string())),
        start + Duration::from_secs(60),
    );
    assert_eq!(queues.len(), MAX_ACTIVATION_QUEUES + 1);

    // Once old, the next push forgets them and keeps the young one.
    let later = start + ACTIVATION_QUEUE_AGE + Duration::from_secs(1);
    remember_activation_queues(
        &mut queues,
        std::iter::once(("new".to_string(), "q2".to_string())),
        later,
    );
    let mut left: Vec<_> = queues.keys().cloned().collect();
    left.sort();
    assert_eq!(left, ["new", "young"]);
    assert_eq!(queues["new"].0, "q2");
}

/// A session is one stream to one engine, which claims only from its own
/// shards: it also asks every other engine of the cluster, against the same
/// credit, so the runs on an engine no worker's stream reaches are served
/// too, and not only once the rest are done (#283).
#[tokio::test]
async fn activations_on_an_engine_the_session_is_not_on_reach_it() {
    let fake = Arc::new(Fake::default());
    let on_c = (0..4)
        .map(|i| PollWorkflowExecutionResponse {
            execution_id: format!("node-c-run-{i}"),
            task_queue: "orders".into(),
            ..Default::default()
        })
        .collect();
    {
        let mut elsewhere = fake.elsewhere.lock().unwrap();
        elsewhere.insert("node-b".to_string(), VecDeque::new());
        elsewhere.insert("node-c".to_string(), on_c);
    }
    let (mut worker, _) = open(&fake, hello()).await;
    worker
        .grant(vec![Credit {
            kind: WorkKind::WorkflowActivation.into(),
            task_queue: "orders".into(),
            grant: 6,
            ..Default::default()
        }])
        .await;
    let mut pushed = Vec::new();
    for _ in 0..4 {
        match worker.next().await {
            engine_message::Message::Activation(activation) => pushed.push(activation.execution_id),
            other => panic!("expected an activation, got {other:?}"),
        }
    }
    worker.quiet().await;
    pushed.sort();
    assert_eq!(
        pushed,
        (0..4)
            .map(|i| format!("node-c-run-{i}"))
            .collect::<Vec<_>>()
    );
}

/// A request waiting here leaves one of the credit for the request each
/// other engine keeps waiting, but takes the last one when it has none open.
#[test]
fn requests_here_leave_credit_for_each_other_engine() {
    let ledger = Ledger::default();
    ledger.set_engines(3);
    ledger.state.lock().unwrap().credit = 10;
    assert_eq!(ledger.reserve().map(|(max, _)| max), Some(8));
    assert!(ledger.reserve_elsewhere(true).is_some());
    assert!(ledger.reserve_elsewhere(true).is_some());
    assert!(
        ledger.reserve_elsewhere(true).is_none(),
        "the credit is all asked for"
    );
    ledger.answered_here(8);
    ledger.answered_elsewhere(true);
    // One other engine's waiting request is open: one is kept for the other.
    assert_eq!(ledger.reserve().map(|(max, _)| max), Some(8));

    let scarce = Ledger::default();
    scarce.set_engines(3);
    scarce.state.lock().unwrap().credit = 1;
    assert_eq!(scarce.reserve().map(|(max, _)| max), Some(1));
}

/// An engine that leaves the live set while a request waits there takes
/// none of the session's credit with it: the request ends as a poll does,
/// and the credit it held serves the engines that remain.
#[tokio::test]
async fn credit_comes_back_when_another_engine_leaves() {
    let fake = Arc::new(Fake::default());
    *fake.elsewhere_wait.lock().unwrap() = Duration::from_millis(500);
    fake.elsewhere
        .lock()
        .unwrap()
        .insert("node-b".to_string(), VecDeque::new());
    let (mut worker, _) = open(&fake, hello()).await;
    worker
        .grant(vec![Credit {
            kind: WorkKind::WorkflowActivation.into(),
            task_queue: "orders".into(),
            grant: 2,
            ..Default::default()
        }])
        .await;
    // A request is waiting on node-b, holding one of the two.
    tokio::time::sleep(Duration::from_millis(100)).await;
    fake.elsewhere.lock().unwrap().clear();
    tokio::time::sleep(Duration::from_millis(700)).await;
    for i in 0..2 {
        fake.activations
            .lock()
            .unwrap()
            .push_back(PollWorkflowExecutionResponse {
                execution_id: format!("here-{i}"),
                task_queue: "orders".into(),
                ..Default::default()
            });
    }
    fake.ready.notify_waiters();
    for _ in 0..2 {
        assert!(matches!(
            worker.next().await,
            engine_message::Message::Activation(_)
        ));
    }
}

/// A session asks the other engines for no more than
/// [`QUEUES_ASKED_ELSEWHERE`] of its queues.
#[tokio::test]
async fn a_session_asks_other_engines_for_a_bounded_number_of_queues() {
    let fake = Arc::new(Fake::default());
    fake.elsewhere
        .lock()
        .unwrap()
        .insert("node-b".to_string(), VecDeque::new());
    let (worker, _) = open(&fake, hello()).await;
    let credits = (0..QUEUES_ASKED_ELSEWHERE + 6)
        .map(|i| Credit {
            kind: WorkKind::WorkflowActivation.into(),
            task_queue: format!("queue-{i}"),
            grant: 2,
            ..Default::default()
        })
        .collect();
    worker.grant(credits).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        fake.queues_asked_elsewhere.lock().unwrap().len(),
        QUEUES_ASKED_ELSEWHERE
    );
}

/// A run another engine claims for the session is a sighting of its worker
/// process here, where the session is, as it is handed on: that engine does
/// not count polls relayed to it. Its empty answers are not.
#[tokio::test]
async fn a_run_claimed_elsewhere_is_a_sighting_here() {
    let fake = Arc::new(Fake::default());
    fake.elsewhere.lock().unwrap().insert(
        "node-b".to_string(),
        VecDeque::from([PollWorkflowExecutionResponse {
            execution_id: "there".into(),
            task_queue: "orders".into(),
            ..Default::default()
        }]),
    );
    let client = serve(Arc::clone(&fake)).await;
    let (mut worker, _) = open_on(client, hello()).await;
    worker
        .grant(vec![Credit {
            kind: WorkKind::WorkflowActivation.into(),
            task_queue: "orders".into(),
            grant: 4,
            ..Default::default()
        }])
        .await;
    let pushed = tokio::time::timeout(Duration::from_secs(5), worker.receive.next())
        .await
        .expect("the run is pushed");
    assert!(
        matches!(
            &pushed,
            Some(Ok(EngineMessage {
                message: Some(engine_message::Message::Activation(a)),
                ..
            })) if a.execution_id == "there"
        ),
        "{pushed:?}"
    );
    // Empty answers go on meanwhile, and are not counted.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        fake.handed_from_elsewhere
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
}

/// However many sessions an engine serves for one queue, together they keep
/// at most [`REQUESTS_PER_ENGINE_AND_QUEUE`] requests on another engine.
#[tokio::test]
async fn sessions_together_ask_another_engine_a_bounded_number_of_times() {
    let fake = Arc::new(Fake::default());
    *fake.elsewhere_delay.lock().unwrap() = Duration::from_millis(50);
    fake.elsewhere.lock().unwrap().insert(
        "node-b".to_string(),
        (0..10_000)
            .map(|i| PollWorkflowExecutionResponse {
                execution_id: format!("there-{i}"),
                task_queue: "orders".into(),
                ..Default::default()
            })
            .collect(),
    );
    let client = serve(Arc::clone(&fake)).await;
    let mut workers = Vec::new();
    for i in 0..8 {
        let hello = SessionHello {
            worker_instance_id: format!("instance-{i}"),
            ..hello()
        };
        let (worker, _) = open_on(client.clone(), hello).await;
        worker
            .grant(vec![Credit {
                kind: WorkKind::WorkflowActivation.into(),
                task_queue: "orders".into(),
                grant: 100,
                ..Default::default()
            }])
            .await;
        workers.push(worker);
    }
    tokio::time::sleep(Duration::from_millis(600)).await;
    let most = fake
        .elsewhere_most
        .load(std::sync::atomic::Ordering::SeqCst);
    assert!(most > CLAIMS_PER_LEDGER, "the sessions ask it: {most}");
    assert!(most <= REQUESTS_PER_ENGINE_AND_QUEUE, "{most}");
}

/// Sessions whose workers have no credit hold none of the requests an
/// engine's sessions keep on another engine: a worker with credit still
/// gets the runs there, however many such sessions there are.
#[tokio::test]
async fn sessions_without_credit_leave_the_requests_elsewhere_to_others() {
    let fake = Arc::new(Fake::default());
    *fake.elsewhere_wait.lock().unwrap() = Duration::from_millis(50);
    let grant = |n| {
        vec![Credit {
            kind: WorkKind::WorkflowActivation.into(),
            task_queue: "orders".into(),
            grant: n,
            ..Default::default()
        }]
    };
    let run = |i: usize| PollWorkflowExecutionResponse {
        execution_id: format!("r-{i}"),
        task_queue: "orders".into(),
        ..Default::default()
    };
    let client = serve(Arc::clone(&fake)).await;
    let mut busy = Vec::new();
    for i in 0..REQUESTS_PER_ENGINE_AND_QUEUE + 4 {
        let hello = SessionHello {
            worker_instance_id: format!("busy-{i}"),
            ..hello()
        };
        let (mut worker, _) = open_on(client.clone(), hello).await;
        worker.grant(grant(1)).await;
        fake.activations.lock().unwrap().push_back(run(i));
        fake.ready.notify_waiters();
        let got = tokio::time::timeout(Duration::from_secs(3), worker.receive.next()).await;
        assert!(got.is_ok(), "busy worker {i} has its run");
        busy.push(worker);
    }
    fake.elsewhere
        .lock()
        .unwrap()
        .insert("node-b".into(), VecDeque::new());
    tokio::time::sleep(Duration::from_millis(500)).await;
    let hello = SessionHello {
        worker_instance_id: "free".into(),
        ..hello()
    };
    let (mut free, _) = open_on(client.clone(), hello).await;
    // One more than node-b has: a session's last credit serves this engine.
    free.grant(grant(6)).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    for i in 0..5 {
        fake.elsewhere
            .lock()
            .unwrap()
            .get_mut("node-b")
            .unwrap()
            .push_back(run(100 + i));
    }
    for i in 0..5 {
        let got = tokio::time::timeout(Duration::from_secs(5), free.receive.next()).await;
        assert!(got.is_ok(), "the free worker has run {i} of node-b's 5");
    }
}

/// With more sessions than places, the places are used: a freed place goes
/// to a session that makes a request with it, rather than round the waiters.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn more_sessions_than_places_still_use_every_place() {
    let fake = Arc::new(Fake::default());
    *fake.elsewhere_wait.lock().unwrap() = Duration::from_millis(50);
    fake.elsewhere
        .lock()
        .unwrap()
        .insert("node-b".into(), VecDeque::new());
    let client = serve(Arc::clone(&fake)).await;
    let mut workers = Vec::new();
    for i in 0..REQUESTS_PER_ENGINE_AND_QUEUE + 8 {
        let hello = SessionHello {
            worker_instance_id: format!("instance-{i}"),
            ..hello()
        };
        let (worker, _) = open_on(client.clone(), hello).await;
        worker
            .grant(vec![Credit {
                kind: WorkKind::WorkflowActivation.into(),
                task_queue: "orders".into(),
                grant: 4,
                ..Default::default()
            }])
            .await;
        workers.push(worker);
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let asked = || {
        fake.elsewhere_asked
            .load(std::sync::atomic::Ordering::SeqCst)
    };
    let before = asked();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let made = asked() - before;
    // Every place asks about every 50 ms: about 320 in the second.
    assert!(
        made >= REQUESTS_PER_ENGINE_AND_QUEUE * 10,
        "{made} requests"
    );
}

/// A request waiting on another engine does not hold up this engine's stop:
/// it ends as the engine begins to stop, and the worker is asked to drain.
#[tokio::test]
async fn requests_on_other_engines_end_when_this_engine_stops() {
    let fake = Arc::new(Fake::default());
    *fake.elsewhere_wait.lock().unwrap() = Duration::from_secs(20);
    fake.elsewhere
        .lock()
        .unwrap()
        .insert("node-b".into(), VecDeque::new());
    let stop = EngineStop::default();
    let client = serve_until(Arc::clone(&fake), stop.clone()).await;
    let (mut worker, _) = open_on(client, hello()).await;
    worker
        .grant(vec![Credit {
            kind: WorkKind::WorkflowActivation.into(),
            task_queue: "orders".into(),
            grant: 4,
            ..Default::default()
        }])
        .await;
    until("node-b is asked", || {
        fake.elsewhere_now.load(std::sync::atomic::Ordering::SeqCst) > 0
    })
    .await;

    let asked_at = tokio::time::Instant::now();
    stop.stop(asked_at + Duration::from_secs(30));
    let drain = tokio::time::timeout(Duration::from_secs(2), worker.receive.next()).await;
    assert!(
        matches!(
            drain,
            Ok(Some(Ok(EngineMessage {
                message: Some(engine_message::Message::Drain(_)),
                ..
            })))
        ),
        "asked to drain at once: {drain:?}"
    );
}

/// A request on another engine that brings a run after this engine began to
/// stop does not push it to a session that is draining: the run is handed
/// back for another poll, and the drain does not wait for the request.
#[tokio::test]
async fn a_run_brought_after_the_stop_is_handed_back() {
    let fake = Arc::new(Fake::default());
    *fake.elsewhere_delay.lock().unwrap() = Duration::from_millis(600);
    fake.elsewhere.lock().unwrap().insert(
        "node-b".into(),
        VecDeque::from([PollWorkflowExecutionResponse {
            workflow_id: "late".into(),
            execution_id: "late".into(),
            task_queue: "orders".into(),
            stream_entry_id: "step-1".into(),
            ..Default::default()
        }]),
    );
    let stop = EngineStop::default();
    let client = serve_until(Arc::clone(&fake), stop.clone()).await;
    let (mut worker, _) = open_on(client, hello()).await;
    worker
        .grant(vec![Credit {
            kind: WorkKind::WorkflowActivation.into(),
            task_queue: "orders".into(),
            grant: 4,
            ..Default::default()
        }])
        .await;
    until("node-b is asked", || {
        fake.elsewhere_now.load(std::sync::atomic::Ordering::SeqCst) > 0
    })
    .await;

    stop.stop(tokio::time::Instant::now() + Duration::from_secs(30));
    let drain = tokio::time::timeout(Duration::from_millis(400), worker.receive.next()).await;
    assert!(
        matches!(
            drain,
            Ok(Some(Ok(EngineMessage {
                message: Some(engine_message::Message::Drain(_)),
                ..
            })))
        ),
        "asked to drain before node-b answers: {drain:?}"
    );
    until("the late run is handed back", || {
        fake.handled.lock().unwrap().iter().any(|m| {
            matches!(m, worker_message::Message::ReleaseWorkflow(r)
                if r.execution_id == "late" && r.task_token == b"step-1")
        })
    })
    .await;
}

/// A session that ends while a request is out on another engine, by its
/// worker leaving or draining, leaves no run claimed there: the run the
/// request brings is handed back.
#[tokio::test]
async fn a_session_that_ends_with_a_request_out_leaves_no_run_claimed() {
    for drains in [false, true] {
        let fake = Arc::new(Fake::default());
        *fake.elsewhere_delay.lock().unwrap() = Duration::from_millis(600);
        fake.elsewhere.lock().unwrap().insert(
            "node-b".into(),
            VecDeque::from([PollWorkflowExecutionResponse {
                workflow_id: "late".into(),
                execution_id: "late".into(),
                task_queue: "orders".into(),
                stream_entry_id: "step-1".into(),
                ..Default::default()
            }]),
        );
        let client = serve(Arc::clone(&fake)).await;
        let (worker, _) = open_on(client, hello()).await;
        worker
            .grant(vec![Credit {
                kind: WorkKind::WorkflowActivation.into(),
                task_queue: "orders".into(),
                grant: 4,
                ..Default::default()
            }])
            .await;
        until("node-b is asked", || {
            fake.elsewhere_now.load(std::sync::atomic::Ordering::SeqCst) > 0
        })
        .await;
        let kept = if drains {
            worker
                .send(1, worker_message::Message::Drain(Default::default()))
                .await;
            Some(worker)
        } else {
            drop(worker);
            None
        };
        until("the run node-b brings is handed back", || {
            fake.handled.lock().unwrap().iter().any(|m| {
                matches!(m, worker_message::Message::ReleaseWorkflow(r)
                    if r.execution_id == "late" && r.task_token == b"step-1")
            })
        })
        .await;
        drop(kept);
    }
}

/// A credential the test revokes, changes or makes unreachable while the
/// session is open.
#[derive(Default)]
struct Keys {
    state: Mutex<KeyState>,
    checks: std::sync::atomic::AtomicUsize,
    /// Keys revoked one by one, whatever `state` says.
    revoked: Mutex<HashSet<String>>,
    /// Where sessions hear to check their key again now.
    signals: Arc<crate::auth::signals::CredentialSignals>,
}

impl Keys {
    /// Revoke `key`, and tell its sessions, as the engine does when it hears
    /// of a revocation.
    fn revoke(&self, key: &str) {
        self.revoked.lock().unwrap().insert(key.to_string());
        self.signals.revoked(&format!("key_{key}"));
    }
}

#[derive(Default, Clone)]
enum KeyState {
    #[default]
    Valid,
    /// Valid, holding only these task queues.
    Narrowed(Vec<String>),
    /// Valid until then.
    Until(std::time::SystemTime),
    Revoked,
    Down,
    /// The check never answers.
    Hangs,
}

#[async_trait]
impl crate::auth::Authenticator for Keys {
    fn credential_signals(&self) -> Option<Arc<crate::auth::signals::CredentialSignals>> {
        Some(self.signals.clone())
    }

    async fn authenticate(
        &self,
        credential: crate::auth::Credential<'_>,
    ) -> Result<crate::auth::Principal, crate::auth::AuthError> {
        use crate::auth::AuthError;
        self.checks
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let mut principal = crate::auth::Principal::anonymous();
        if let crate::auth::Credential::Bearer(key) = credential {
            if self.revoked.lock().unwrap().contains(key) {
                return Err(AuthError::Unauthenticated("revoked".into()));
            }
            principal.subject = format!("key_{key}");
        }
        let state = self.state.lock().unwrap().clone();
        match state {
            KeyState::Valid => {}
            KeyState::Narrowed(queues) => principal.task_queues = queues,
            KeyState::Until(at) => principal.valid_until = Some(at),
            KeyState::Revoked => return Err(AuthError::Unauthenticated("revoked".into())),
            KeyState::Down => return Err(AuthError::Unavailable("the key store is down".into())),
            KeyState::Hangs => std::future::pending().await,
        }
        Ok(principal)
    }
}

/// Serve sessions behind the engine's credential check, checking an open
/// session's credential every `every`.
async fn serve_with_keys(
    fake: Arc<Fake>,
    keys: Arc<Keys>,
    stop: EngineStop,
    every: Duration,
) -> WorkerSessionClient<tonic::transport::Channel> {
    serve_with_keys_to(fake, keys, stop, every, false).await
}

/// As [`serve_with_keys`], to a client with small flow-control windows when
/// `narrow`, so a worker that stops reading soon holds up the engine's sends.
async fn serve_with_keys_to(
    fake: Arc<Fake>,
    keys: Arc<Keys>,
    stop: EngineStop,
    every: Duration,
    narrow: bool,
) -> WorkerSessionClient<tonic::transport::Channel> {
    let settings = SessionSettings {
        poll_wait: Duration::from_millis(200),
        actor_heartbeat: Duration::from_millis(50),
        retry_after: Duration::from_millis(10),
        credential_check: every,
        stop,
        ..Default::default()
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let address = listener.local_addr().unwrap();
    let incoming =
        tonic::transport::server::TcpIncoming::from_listener(listener, true, None).unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .layer(crate::grpc::auth_layer::AuthLayer::new(
                keys,
                crate::grpc::auth_layer::AuthMode::ApiKey,
            ))
            .add_service(WorkerSessionService::with_delivery(fake, settings).into_server())
            .serve_with_incoming(incoming),
    );
    if narrow {
        return WorkerSessionClient::new(narrow_client(address).await);
    }
    WorkerSessionClient::connect(format!("http://{address}"))
        .await
        .expect("connect")
}

/// Open a session with a key, and read its acceptance.
async fn open_with_key(client: WorkerSessionClient<tonic::transport::Channel>) -> Worker {
    open_with(client, "key").await
}

/// Open a session with `key`, and read its acceptance.
async fn open_with(
    mut client: WorkerSessionClient<tonic::transport::Channel>,
    key: &str,
) -> Worker {
    let (send, rx) = mpsc::channel(16);
    send.send(WorkerMessage {
        request_id: 0,
        message: Some(worker_message::Message::Hello(hello())),
    })
    .await
    .unwrap();
    let mut request = Request::new(receiver_stream(rx));
    request
        .metadata_mut()
        .insert("authorization", format!("Bearer {key}").parse().unwrap());
    let receive = client.open(request).await.expect("open").into_inner();
    let mut worker = Worker { send, receive };
    assert!(matches!(
        worker.next().await,
        engine_message::Message::Accepted(_)
    ));
    worker
}

/// The status the session ends with, reading past what comes before it.
async fn ended(worker: &mut Worker) -> Status {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match worker.receive.next().await {
                Some(Ok(_)) => continue,
                Some(Err(status)) => return status,
                None => panic!("the stream ended without a status"),
            }
        }
    })
    .await
    .expect("the session ends in time")
}

/// A key revoked while its session is open ends the session at the next
/// check, as it would refuse the worker's next call.
#[tokio::test]
async fn a_revoked_credential_ends_its_session() {
    let fake = Arc::new(Fake::default());
    let keys = Arc::new(Keys::default());
    let client = serve_with_keys(
        Arc::clone(&fake),
        Arc::clone(&keys),
        EngineStop::default(),
        Duration::from_millis(100),
    )
    .await;
    let mut worker = open_with_key(client).await;
    worker.grant(vec![tasks("orders", 2)]).await;
    assert_eq!(*fake.cut_off.lock().unwrap(), 0);
    *keys.state.lock().unwrap() = KeyState::Revoked;
    assert_eq!(
        ended(&mut worker).await.code(),
        tonic::Code::Unauthenticated
    );
    // Its worker process counts as disconnected, so what it holds is
    // released after the grace rather than at its timeouts.
    let deadline = Instant::now() + Duration::from_secs(5);
    while *fake.cut_off.lock().unwrap() == 0 {
        assert!(Instant::now() < deadline, "the process is never cut off");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(*fake.cut_off.lock().unwrap(), 1);
}

/// A worker that stopped reading, its stream full, is cut off all the same
/// once its key is revoked: the status it is not reading does not hold that
/// up.
#[tokio::test]
async fn a_revoked_worker_that_stopped_reading_is_cut_off() {
    let fake = Arc::new(Fake::default());
    // Enough to fill the flow-control windows, then the stream's own buffer.
    add_large_tasks(&fake, 20);
    add_tasks(&fake, OUTBOUND_BUFFER + 50);
    let keys = Arc::new(Keys::default());
    let client = serve_with_keys_to(
        Arc::clone(&fake),
        Arc::clone(&keys),
        EngineStop::default(),
        Duration::from_millis(100),
        true,
    )
    .await;
    let worker = open_with_key(client).await;
    // Credit for every task, none of which the worker reads.
    let all = 20 + OUTBOUND_BUFFER as u32 + 50;
    worker.grant(vec![tasks("q", all)]).await;
    // Taken until the engine can push no more.
    until("the stream fills", || fake.tasks.lock().unwrap().len() < 50).await;
    *keys.state.lock().unwrap() = KeyState::Revoked;
    until("the process is cut off", || {
        *fake.cut_off.lock().unwrap() == 1
    })
    .await;
    drop(worker);
}

/// A revocation the engine hears of ends the key's sessions at once, well
/// before their next check, and cuts their processes off; another key's
/// session goes on.
#[tokio::test]
async fn a_revocation_heard_ends_that_keys_sessions_at_once() {
    let fake = Arc::new(Fake::default());
    let keys = Arc::new(Keys::default());
    let client = serve_with_keys(
        Arc::clone(&fake),
        Arc::clone(&keys),
        EngineStop::default(),
        Duration::from_secs(3600),
    )
    .await;
    let mut revoked = open_with(client.clone(), "a").await;
    let mut other = open_with(client, "b").await;
    let opened = Instant::now();
    keys.revoke("a");
    assert_eq!(
        ended(&mut revoked).await.code(),
        tonic::Code::Unauthenticated
    );
    assert!(opened.elapsed() < Duration::from_secs(2));
    until("the process is cut off", || {
        *fake.cut_off.lock().unwrap() == 1
    })
    .await;

    // The other key's session is still open and served.
    fake.tasks
        .lock()
        .unwrap()
        .push_back(PollTaskExecutionResponse {
            task_token: task_token("after"),
            ..Default::default()
        });
    other.grant(vec![tasks("orders", 1)]).await;
    assert!(matches!(
        other.next().await,
        engine_message::Message::Task(_)
    ));
    assert_eq!(*fake.cut_off.lock().unwrap(), 1);
}

/// When revocations may have been missed, every session checks its key
/// within a few seconds, rather than at its next check.
#[tokio::test]
async fn sessions_check_soon_when_revocations_may_have_been_missed() {
    let fake = Arc::new(Fake::default());
    let keys = Arc::new(Keys::default());
    let client = serve_with_keys(
        Arc::clone(&fake),
        Arc::clone(&keys),
        EngineStop::default(),
        Duration::from_secs(3600),
    )
    .await;
    let mut worker = open_with(client, "a").await;
    // Revoked, and the notice lost.
    keys.revoked.lock().unwrap().insert("a".to_string());
    let lost = Instant::now();
    keys.signals.everyone();
    assert_eq!(
        ended(&mut worker).await.code(),
        tonic::Code::Unauthenticated
    );
    assert!(
        lost.elapsed() < Duration::from_secs(4),
        "{:?}",
        lost.elapsed()
    );
}

/// A request for work refused for its credential, as another engine that
/// heard of the revocation first refuses it, ends the session once its own
/// check agrees, with its process cut off.
#[tokio::test]
async fn a_refusal_for_a_revoked_key_is_checked_and_cuts_the_process_off() {
    let fake = Arc::new(Fake::default());
    let keys = Arc::new(Keys::default());
    let client = serve_with_keys(
        Arc::clone(&fake),
        Arc::clone(&keys),
        EngineStop::default(),
        Duration::from_secs(3600),
    )
    .await;
    let mut worker = open_with(client, "a").await;
    // Revoked where this engine has not heard of it: its check finds out.
    keys.revoked.lock().unwrap().insert("a".to_string());
    let refused = Instant::now();
    worker.grant(vec![tasks("forbidden", 1)]).await;
    assert_eq!(
        ended(&mut worker).await.code(),
        tonic::Code::Unauthenticated
    );
    assert!(refused.elapsed() < Duration::from_secs(2));
    until("the process is cut off", || {
        *fake.cut_off.lock().unwrap() == 1
    })
    .await;
}

/// A refusal as revoked, from an engine that heard first, while this one
/// still takes the key for valid: the key is asked once more a moment later,
/// and the session ends cut off once this engine agrees. A check that cannot
/// be made decides nothing.
#[tokio::test]
async fn a_refusal_as_revoked_is_checked_again_before_it_is_believed_valid() {
    let fake = Arc::new(Fake::default());
    fake.tasks.lock().unwrap().clear();
    let keys = Arc::new(Keys::default());
    let client = serve_with_keys(
        Arc::clone(&fake),
        Arc::clone(&keys),
        EngineStop::default(),
        Duration::from_secs(3600),
    )
    .await;
    let mut worker = open_with(client, "a").await;
    *keys.state.lock().unwrap() = KeyState::Down;
    worker.grant(vec![tasks("revoked-elsewhere", 1)]).await;
    // Unavailable checks do not end it.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(*fake.cut_off.lock().unwrap(), 0);
    // Valid here at first, revoked here a moment later.
    *keys.state.lock().unwrap() = KeyState::Valid;
    let keys_later = Arc::clone(&keys);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        keys_later.revoked.lock().unwrap().insert("a".to_string());
    });
    assert_eq!(
        ended(&mut worker).await.code(),
        tonic::Code::Unauthenticated
    );
    until("the process is cut off", || {
        *fake.cut_off.lock().unwrap() == 1
    })
    .await;
}

/// A queue the key may not poll ends the session with that refusal, as the
/// poll would have answered, but the key still holds: its process is not
/// cut off.
#[tokio::test]
async fn a_queue_refused_to_a_valid_key_does_not_cut_the_process_off() {
    let fake = Arc::new(Fake::default());
    let keys = Arc::new(Keys::default());
    let client = serve_with_keys(
        Arc::clone(&fake),
        Arc::clone(&keys),
        EngineStop::default(),
        Duration::from_secs(3600),
    )
    .await;
    let mut worker = open_with(client, "a").await;
    worker.grant(vec![tasks("forbidden", 1)]).await;
    assert_eq!(
        ended(&mut worker).await.code(),
        tonic::Code::PermissionDenied
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(*fake.cut_off.lock().unwrap(), 0);
}

/// A credential that expires while its session is open ends the session at
/// its expiry, however far off the next regular check is.
#[tokio::test]
async fn an_expired_credential_ends_its_session_when_it_expires() {
    let fake = Arc::new(Fake::default());
    let keys = Arc::new(Keys::default());
    *keys.state.lock().unwrap() =
        KeyState::Until(std::time::SystemTime::now() + Duration::from_millis(300));
    let client = serve_with_keys(
        Arc::clone(&fake),
        Arc::clone(&keys),
        EngineStop::default(),
        Duration::from_secs(3600),
    )
    .await;
    let mut worker = open_with_key(client).await;
    let opened = Instant::now();
    assert_eq!(
        ended(&mut worker).await.code(),
        tonic::Code::Unauthenticated
    );
    assert!(opened.elapsed() < Duration::from_secs(2));
}

/// A credential whose grants changed ends its session: the worker opens it
/// again under what the credential grants now.
#[tokio::test]
async fn a_credential_whose_grants_changed_ends_its_session() {
    let fake = Arc::new(Fake::default());
    let keys = Arc::new(Keys::default());
    let client = serve_with_keys(
        Arc::clone(&fake),
        Arc::clone(&keys),
        EngineStop::default(),
        Duration::from_millis(100),
    )
    .await;
    let mut worker = open_with_key(client).await;
    worker.grant(vec![tasks("orders", 2)]).await;
    *keys.state.lock().unwrap() = KeyState::Narrowed(vec!["refunds".into()]);
    assert_eq!(
        ended(&mut worker).await.code(),
        tonic::Code::PermissionDenied
    );
}

/// A check that can't be made, with the key store down, keeps the session,
/// and is made again soon.
#[tokio::test]
async fn a_session_outlasts_a_credential_check_that_cannot_be_made() {
    let fake = Arc::new(Fake::default());
    let keys = Arc::new(Keys::default());
    let client = serve_with_keys(
        Arc::clone(&fake),
        Arc::clone(&keys),
        EngineStop::default(),
        Duration::from_millis(100),
    )
    .await;
    let mut worker = open_with_key(client).await;
    *keys.state.lock().unwrap() = KeyState::Down;
    let before = keys.checks.load(std::sync::atomic::Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(400)).await;
    worker
        .send(0, worker_message::Message::Ping(Ping { nonce: 7 }))
        .await;
    assert!(matches!(
        worker.next().await,
        engine_message::Message::Pong(Pong { nonce: 7 })
    ));
    assert!(keys.checks.load(std::sync::atomic::Ordering::SeqCst) > before);
    // Revoked once it can be checked again: the session ends.
    *keys.state.lock().unwrap() = KeyState::Revoked;
    assert_eq!(
        ended(&mut worker).await.code(),
        tonic::Code::Unauthenticated
    );
}

/// A worker that sends more than the session answers at once is read no
/// further until answers are done; the engine stopping still reaches it,
/// and every answer is given before the drain.
#[tokio::test]
async fn a_flood_of_messages_waits_for_answers_and_still_drains() {
    let fake = Arc::new(Fake::default());
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *fake.completion_gate.lock().unwrap() = Some(Arc::clone(&gate));
    let stop = EngineStop::default();
    let client = serve_until(Arc::clone(&fake), stop.clone()).await;
    let (mut worker, _) = open_on(client, hello()).await;
    let flood = MAX_ANSWERS + 20;
    let send = worker.send.clone();
    tokio::spawn(async move {
        for i in 0..flood {
            let message = WorkerMessage {
                request_id: i as u64 + 1,
                message: Some(worker_message::Message::CompleteWorkflow(
                    CompleteWorkflowExecutionRequest::default(),
                )),
            };
            if send.send(message).await.is_err() {
                return;
            }
        }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    let gated = || fake.gated.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        gated(),
        MAX_ANSWERS,
        "no more taken than it answers at once"
    );

    stop.stop(tokio::time::Instant::now() + Duration::from_secs(10));
    gate.add_permits(flood);
    let mut answered = 0;
    loop {
        match worker.next().await {
            engine_message::Message::Reply(_) => answered += 1,
            engine_message::Message::Drain(_) => break,
            _ => {}
        }
    }
    assert!(
        answered >= MAX_ANSWERS,
        "every answer taken comes before the drain"
    );
}

/// Large messages are held to what the session keeps in bytes while it
/// answers them.
#[tokio::test]
async fn large_messages_wait_for_answers_past_the_bytes_a_session_holds() {
    let fake = Arc::new(Fake::default());
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *fake.completion_gate.lock().unwrap() = Some(Arc::clone(&gate));
    let (worker, _) = open(&fake, hello()).await;
    let send = worker.send.clone();
    let mib = 1 << 20;
    let sent = MAX_ANSWER_BYTES / mib + 20;
    tokio::spawn(async move {
        for i in 0..sent {
            let message = WorkerMessage {
                request_id: i as u64 + 1,
                message: Some(worker_message::Message::CompleteWorkflow(
                    CompleteWorkflowExecutionRequest {
                        execution_id: "x".repeat(mib),
                        ..Default::default()
                    },
                )),
            };
            if send.send(message).await.is_err() {
                return;
            }
        }
    });
    tokio::time::sleep(Duration::from_secs(2)).await;
    let gated = fake.gated.load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        gated <= MAX_ANSWER_BYTES / mib + 1,
        "{gated} messages of 1 MiB taken"
    );
    gate.add_permits(sent);
}

/// A session takes work from a bounded number of task queues, each with a
/// bounded name.
#[tokio::test]
async fn a_session_refuses_too_many_or_too_long_task_queues() {
    let fake = Arc::new(Fake::default());
    let (mut worker, _) = open(&fake, hello()).await;
    worker
        .grant(
            (0..=MAX_SESSION_QUEUES)
                .map(|q| tasks(&format!("q-{q}"), 1))
                .collect(),
        )
        .await;
    assert_eq!(
        ended(&mut worker).await.code(),
        tonic::Code::ResourceExhausted
    );

    let (mut worker, _) = open(&fake, hello()).await;
    worker
        .grant(vec![tasks(&"q".repeat(MAX_QUEUE_BYTES + 1), 1)])
        .await;
    assert_eq!(
        ended(&mut worker).await.code(),
        tonic::Code::InvalidArgument
    );
}

/// A session keeps a bounded number of the runs a worker says it holds.
#[tokio::test]
async fn a_session_refuses_more_held_runs_than_it_keeps() {
    let fake = Arc::new(Fake::default());
    let (mut worker, _) = open(&fake, hello()).await;
    let half = MAX_HELD / 2 + 1;
    for part in 0..2 {
        worker
            .send(
                0,
                worker_message::Message::Held(HeldWork {
                    runs_held: (0..half).map(|i| format!("run-{part}-{i}")).collect(),
                    ..Default::default()
                }),
            )
            .await;
    }
    assert_eq!(
        ended(&mut worker).await.code(),
        tonic::Code::ResourceExhausted
    );

    let (mut worker, _) = open(&fake, hello()).await;
    worker
        .send(
            0,
            worker_message::Message::Held(HeldWork {
                tasks_held: Some(HeldTasks {
                    task_tokens: vec![vec![1; MAX_HELD_TOKEN_BYTES + 1]],
                }),
                ..Default::default()
            }),
        )
        .await;
    assert_eq!(
        ended(&mut worker).await.code(),
        tonic::Code::InvalidArgument
    );
}

/// A credential check that hangs holds up nothing else the session does: it
/// still answers, and hears the engine stop at once.
#[tokio::test]
async fn a_credential_check_that_hangs_holds_up_nothing_else() {
    let fake = Arc::new(Fake::default());
    let keys = Arc::new(Keys::default());
    let stop = EngineStop::default();
    let client = serve_with_keys(
        Arc::clone(&fake),
        Arc::clone(&keys),
        stop.clone(),
        Duration::from_millis(100),
    )
    .await;
    let mut worker = open_with_key(client).await;
    *keys.state.lock().unwrap() = KeyState::Hangs;
    tokio::time::sleep(Duration::from_millis(300)).await;

    let asked = Instant::now();
    worker
        .send(0, worker_message::Message::Ping(Ping { nonce: 3 }))
        .await;
    assert!(matches!(
        worker.next().await,
        engine_message::Message::Pong(Pong { nonce: 3 })
    ));
    assert!(
        asked.elapsed() < Duration::from_secs(1),
        "answered in {:?}",
        asked.elapsed()
    );

    let stopped = Instant::now();
    stop.stop(tokio::time::Instant::now() + Duration::from_secs(10));
    assert!(matches!(
        worker.next().await,
        engine_message::Message::Drain(_)
    ));
    assert!(
        stopped.elapsed() < Duration::from_secs(1),
        "heard in {:?}",
        stopped.elapsed()
    );
}

/// Held work being handed back counts towards the bytes a session holds.
#[tokio::test]
async fn held_work_waits_past_the_bytes_a_session_holds() {
    let fake = Arc::new(Fake::default());
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *fake.completion_gate.lock().unwrap() = Some(Arc::clone(&gate));
    let (worker, _) = open(&fake, hello()).await;
    let send = worker.send.clone();
    // About 1 MiB of task tokens each.
    let token = vec![7u8; MAX_HELD_TOKEN_BYTES];
    let per_message = (1 << 20) / MAX_HELD_TOKEN_BYTES;
    let sent = MAX_ANSWER_BYTES / (1 << 20) + 20;
    tokio::spawn(async move {
        for _ in 0..sent {
            let message = WorkerMessage {
                request_id: 0,
                message: Some(worker_message::Message::Held(HeldWork {
                    tasks_held: Some(HeldTasks {
                        task_tokens: vec![token.clone(); per_message],
                    }),
                    ..Default::default()
                })),
            };
            if send.send(message).await.is_err() {
                return;
            }
        }
    });
    tokio::time::sleep(Duration::from_secs(2)).await;
    let gated = fake.gated.load(std::sync::atomic::Ordering::SeqCst);
    assert!(gated > 0, "the hand-backs started");
    assert!(
        gated <= MAX_ANSWER_BYTES / (1 << 20) + 1,
        "{gated} hand-backs of 1 MiB held"
    );
    gate.add_permits(sent);
}

/// What polling takes, a session takes: a queue name of 255 characters in
/// any script, and a long signed task token.
#[tokio::test]
async fn a_session_takes_the_longest_names_and_tokens_polling_takes() {
    let fake = Arc::new(Fake::default());
    let (mut worker, _) = open(&fake, hello()).await;
    let name = "\u{9601}".repeat(255);
    assert!(name.len() > 256);
    worker.grant(vec![tasks(&name, 1)]).await;
    worker
        .send(
            0,
            worker_message::Message::Held(HeldWork {
                tasks_held: Some(HeldTasks {
                    task_tokens: vec![vec![b'A'; 1500]],
                }),
                ..Default::default()
            }),
        )
        .await;
    worker
        .send(0, worker_message::Message::Ping(Ping { nonce: 5 }))
        .await;
    loop {
        if let engine_message::Message::Pong(Pong { nonce: 5 }) = worker.next().await {
            break;
        }
    }
}

/// Serve sessions behind a receive budget of `budget`.
async fn serve_gated(
    fake: Arc<Fake>,
    budget: Arc<crate::grpc::receive_budget::ReceiveBudget>,
) -> WorkerSessionClient<tonic::transport::Channel> {
    let settings = SessionSettings {
        poll_wait: Duration::from_millis(200),
        actor_heartbeat: Duration::from_millis(50),
        retry_after: Duration::from_millis(10),
        ..Default::default()
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let address = listener.local_addr().unwrap();
    let incoming =
        tonic::transport::server::TcpIncoming::from_listener(listener, true, None).unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .layer(crate::grpc::receive_budget::ReceiveBudgetLayer::new(
                budget,
                usize::MAX,
            ))
            .add_service(WorkerSessionService::with_delivery(fake, settings).into_server())
            .serve_with_incoming(incoming),
    );
    WorkerSessionClient::connect(format!("http://{address}"))
        .await
        .expect("connect")
}

/// While a session's next message waits for room in the receive budget,
/// the tasks it runs are counted as heard from each second, as their own
/// heartbeats, which wait behind it, would; once it is let in, or the
/// stream ends, they no longer are.
#[tokio::test]
async fn the_tasks_of_a_session_whose_message_waits_for_room_are_kept_alive() {
    use crate::grpc::receive_budget::{Part, ReceiveBudget, Sizes, Wait};
    const MIB: usize = 1024 * 1024;
    let budget = ReceiveBudget::new(Sizes {
        general: MIB,
        answers: 8 * MIB,
        relays: MIB,
        held_back: 2 * MIB,
    });
    let fake = Arc::new(Fake::default());
    add_tasks(&fake, 1);
    let (mut worker, _) = open_on(
        serve_gated(Arc::clone(&fake), Arc::clone(&budget)).await,
        hello(),
    )
    .await;
    worker.grant(vec![tasks("orders", 1)]).await;
    let token = match worker.next().await {
        engine_message::Message::Task(task) => task.task_token,
        other => panic!("a task, not {other:?}"),
    };
    // The session's organization (none) holds its half of both parts it
    // may use: its next large message waits.
    let answers = budget
        .reserve(Part::Answers, None, 4 * MIB, Wait::Stream)
        .await
        .unwrap();
    let general = budget
        .reserve(Part::General, None, MIB, Wait::Stream)
        .await
        .unwrap();
    worker
        .send(
            7,
            worker_message::Message::AppendStream(
                orcher_proto::orcher::v1::AppendRunStreamRequest {
                    task_token: vec![1u8; MIB],
                    ..Default::default()
                },
            ),
        )
        .await;
    tokio::time::sleep(Duration::from_millis(2_600)).await;
    let kept = fake.kept_alive.lock().unwrap().clone();
    assert!(kept.len() >= 2, "kept alive {} times", kept.len());
    assert!(kept.iter().all(|tokens| tokens == &vec![token.clone()]));
    assert!(
        !fake
            .handled
            .lock()
            .unwrap()
            .iter()
            .any(|m| matches!(m, worker_message::Message::AppendStream(_))),
        "the message waits"
    );

    drop((answers, general));
    tokio::time::timeout(Duration::from_secs(2), async {
        while !fake
            .handled
            .lock()
            .unwrap()
            .iter()
            .any(|m| matches!(m, worker_message::Message::AppendStream(_)))
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("let in once there is room");
    let after = fake.kept_alive.lock().unwrap().len();
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(
        fake.kept_alive.lock().unwrap().len(),
        after,
        "no longer waiting"
    );
    // Its room is given back once it has been handled.
    tokio::time::timeout(Duration::from_secs(2), async {
        while budget.held(Part::Answers, None).0 > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("given back");
}

/// Sessions cut off on one connection, as a proxy's are, give their places
/// on it back as they end, not once what they held is let go after the
/// disconnect grace: a worker opening its session again there is let in.
#[tokio::test]
async fn a_cut_sessions_place_on_its_connection_is_free_before_the_grace_ends() {
    use crate::grpc::receive_budget::{ReceiveBudget, Sizes, MAX_SESSIONS_PER_CONNECTION};
    let fake = Arc::new(Fake::default());
    let client = serve_gated(
        Arc::clone(&fake),
        ReceiveBudget::new(Sizes::of_total(1 << 30)),
    )
    .await;
    let try_open = || {
        let mut client = client.clone();
        async move {
            let (send, rx) = mpsc::channel(16);
            send.send(WorkerMessage {
                request_id: 0,
                message: Some(worker_message::Message::Hello(with_actors())),
            })
            .await
            .unwrap();
            client
                .open(receiver_stream(rx))
                .await
                .map(|stream| (send, stream.into_inner()))
                .map_err(|status| status.code())
        }
    };
    let mut workers = Vec::new();
    for _ in 0..MAX_SESSIONS_PER_CONNECTION {
        workers.push(open_on(client.clone(), with_actors()).await.0);
    }
    assert_eq!(
        try_open().await.err(),
        Some(tonic::Code::ResourceExhausted),
        "one more than the connection carries"
    );
    let cut = Instant::now();
    drop(workers);
    let mut opened = None;
    while cut.elapsed() < Duration::from_secs(1) {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if let Ok(session) = try_open().await {
            opened = Some(session);
            break;
        }
    }
    assert!(opened.is_some(), "a place was free within a second");
    assert!(
        fake.handlers_ended.lock().unwrap().is_empty(),
        "before the grace ended"
    );
}
