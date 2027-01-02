//! How many bytes of incoming messages the engine holds at once.
//!
//! A message is held whole while it is decoded and handled, and several
//! times over while it is stored: a task result is decoded, kept on its
//! completion, bound into the statements that store it and read back into
//! its step. With nothing bounding the total, results arriving together
//! take the engine past its memory however small each one is. The budget
//! bounds it: a message is let in only once the memory it will take is free,
//! and until then HTTP/2's flow control makes its sender wait.
//!
//! [`ReceiveBudgetLayer`] reads each gRPC message's five-byte prefix, which
//! names its length, reserves [`MEMORY_PER_BYTE`] times that from the budget
//! in one piece, and only then reads the message. Reserving in one piece
//! means two half-read messages never each hold part of the room the other
//! needs. Messages of at most [`TINY`] bytes are counted but never wait, and
//! those of at most [`SMALL`] do not wait behind larger ones while their
//! organization is within its half and the part has room.
//!
//! The budget has three [`Part`]s, each with its own waiters, so that what
//! one kind of call holds can never keep out what it waits for:
//!
//! - [`Part::Answers`]: what a worker sends back (task and workflow
//!   completions, actor operation and query and update answers, heartbeats),
//!   and every message of a worker session. A call waiting for an answer
//!   never holds this part. Answers use [`Part::General`] too when it has
//!   room.
//!   An answer another engine relays here counts here too: relayed calls
//!   wait for such answers.
//! - [`Part::Relays`]: calls another engine relays here. Two engines each
//!   holding their general part while waiting for the other's relay would
//!   otherwise wait for good.
//! - [`Part::General`]: everything else.
//!
//! One organization holds at most half of each part, and the waiters of a
//! part are served by organization in turn, each organization's in the order
//! they came. A message larger than half the part goes in alone: once no
//! other message that had to ask for room is held there, of its
//! organization or, if it does not fit beside them, of the part. While the
//! oldest waiter of a part is kept out only by the part's size, no later one
//! is let in there. A message longer than the services accept holds nothing:
//! it is passed on for them to refuse.
//!
//! A call's reservation lasts as long as its bytes are held: the layer keeps
//! it until the handler has answered, and a handler that hands the bytes on
//! to work that outlives it (a task completion's batch) takes it along with
//! [`take_received`]. A call that waits longer than [`CALL_WAIT`], or finds
//! [`MAX_WAITING`] calls of its organization already waiting, is refused with
//! `RESOURCE_EXHAUSTED` and the not-delivered marker, which workers retry. A
//! worker session's stream is never refused: it holds back only its own next
//! message, and the session keeps the heartbeats of the tasks it holds going
//! while it waits (see [`waiting`]).
//!
//! Once reserved, a message must arrive within [`BODY_GRACE`] plus its length
//! at [`BODY_RATE`], counting only the time spent waiting for its sender, or
//! the call fails and its reservation is freed: a prefix with nothing behind
//! it holds nothing for long.
//!
//! Waiting for room ends as the caller hangs up: its place in the queue goes
//! with it.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use prost::bytes::{Buf, Bytes, BytesMut};
use tokio::sync::{oneshot, watch};
use tonic::codegen::http;
use tower::{Layer, Service};
use uuid::Uuid;

/// Bytes of memory a message is counted as holding for each byte it is
/// long. Measured for task results of 4 MB arriving together: the engine's
/// heap peaked at about 6.5 times the bytes let in, as a result is decoded,
/// kept on its completion, bound into the statements that store it on the
/// task, in the journal and in the step log, and read as JSON for the last
/// two; rounded up.
pub const MEMORY_PER_BYTE: usize = 7;

/// Messages up to this long are counted, and let in without waiting behind
/// larger ones while their organization holds less than its half and the
/// part has room: most answers and queries.
pub const SMALL: usize = 64 * 1024;

/// Messages up to this long are counted but never wait: polls, heartbeats,
/// a session's acknowledgements. Each can take a part past its size by this
/// much, and none counts against a message that must go in alone.
pub const TINY: usize = 4 * 1024;

/// What the senders of waiting calls can send while they wait, unread until
/// they are let in, is counted in [`Sizes::held_back`], apart from the
/// parts, up to this fraction of a part for one organization (1/8), and
/// twice that for all: past it, a call is refused at once rather than wait.
/// A session's next message is never refused: it holds back at most one
/// stream window, and is counted too. See
/// [`ReceiveBudget::reserve_holding_back`].
pub const HELD_BACK_SHARE: usize = 8;

/// The flow-control window of each gRPC stream the engine serves unless
/// configured: what a sender can send of a message before it is read, and
/// so what a message waiting for room holds back. 1 MiB, hyper's default,
/// keeps a large message fast over a long round trip: at 100 ms, 64 KiB
/// would send 640 KB a second.
pub const STREAM_WINDOW_BYTES: u32 = 1024 * 1024;

/// Each gRPC connection's flow-control window, in stream windows. What
/// waiting calls on one connection hold back is kept two windows below it,
/// so a message held back never stalls another on its connection; and no
/// larger, as a connection's window is also what a caller can make the
/// engine buffer before its key is checked.
pub const CONNECTION_WINDOWS: u32 = 8;

/// The most worker sessions one connection carries at once. Each session's
/// next message, waiting, holds back up to a stream window that cannot be
/// refused, so each open session keeps a window of the connection's for
/// itself, and two stay free for the messages let in. A worker whose session
/// is refused polls for its work instead, and tries the stream again later.
pub const MAX_SESSIONS_PER_CONNECTION: usize = CONNECTION_WINDOWS as usize - 2;

/// What a waiting message's sender can send while it waits: see
/// [`ReceiveBudget::reserve_holding_back`].
#[derive(Debug, Clone, Copy, Default)]
pub struct Sending {
    /// The bytes.
    pub bytes: usize,
    /// The connection they come on, if known.
    pub connection: Option<std::net::SocketAddr>,
    /// The most waiting calls and the sessions open on that connection
    /// may hold back.
    pub connection_limit: usize,
    /// The stream window: what each session open on the connection keeps.
    pub window: usize,
}

impl Sending {
    /// `bytes`, on no connection known.
    pub fn bytes(bytes: usize) -> Self {
        Self {
            bytes,
            ..Self::default()
        }
    }
}

/// The longest a call waits for room before it is refused.
pub const CALL_WAIT: Duration = Duration::from_secs(10);

/// The most calls of one organization that wait for room in one part at
/// once; another is refused at once.
pub const MAX_WAITING: usize = 256;

/// The time every reserved message has to arrive, on top of its length at
/// [`BODY_RATE`].
pub const BODY_GRACE: Duration = Duration::from_secs(30);

/// The slowest a reserved message may arrive at, in bytes a second.
pub const BODY_RATE: usize = 256 * 1024;

/// The environment variable that sets the budget's size in bytes.
pub const BUDGET_BYTES_ENV: &str = "ORCHER_INBOUND_MEMORY_BYTES";

/// The share of the process's memory limit the budget takes when
/// [`BUDGET_BYTES_ENV`] is not set, in percent.
pub const DEFAULT_SHARE_PERCENT: u64 = 50;

/// The gRPC method of a worker session's stream.
pub const SESSION_METHOD: &str = "/orcher.v1.WorkerSession/Open";

/// The part of the budget a message is counted in. See the module's
/// documentation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Part {
    /// Calls that are neither answers nor relays.
    General,
    /// What workers send back, and every message of a worker session.
    Answers,
    /// Calls another engine relays here.
    Relays,
}

impl Part {
    fn index(self) -> usize {
        match self {
            Part::General => 0,
            Part::Answers => 1,
            Part::Relays => 2,
        }
    }

    /// The label the part's metrics carry.
    pub fn as_str(self) -> &'static str {
        match self {
            Part::General => "general",
            Part::Answers => "answers",
            Part::Relays => "relays",
        }
    }
}

/// The methods whose messages are answers: what a worker sends back about
/// work it was given.
const ANSWER_METHODS: &[&str] = &[
    "/orcher.v1.ExecutionService/CompleteTaskExecution",
    "/orcher.v1.ExecutionService/FailTaskExecution",
    "/orcher.v1.ExecutionService/CancelTaskExecution",
    "/orcher.v1.ExecutionService/RecordTaskHeartbeat",
    "/orcher.v1.ExecutionService/RecordTaskHeartbeats",
    "/orcher.v1.ExecutionService/CompleteWorkflowExecution",
    "/orcher.v1.ExecutionService/FailWorkflowExecution",
    "/orcher.v1.ExecutionService/RespondQueryTask",
    "/orcher.v1.ExecutionService/RespondUpdateTask",
    "/orcher.v1.ExecutionService/ReleaseWorkflowExecution",
    "/orcher.v1.ExecutionService/CheckpointWorkflowExecution",
    "/orcher.v1.ExecutionService/AppendRunStream",
    "/orcher.v1.ExecutionService/RecordReplayVerdict",
    "/orcher.v1.ActorService/CompleteActorOperation",
    // A running operation's own state: what it must write to finish.
    "/orcher.v1.ActorService/GetState",
    "/orcher.v1.ActorService/SetState",
    "/orcher.v1.ActorService/DeleteState",
    "/orcher.v1.ActorService/ListStateKeys",
    "/orcher.v1.ActorService/Heartbeat",
    SESSION_METHOD,
];

/// The part a call to `method` is counted in: an answer in
/// [`Part::Answers`] whether it was relayed or not, another call another
/// engine relays (`relayed`) in [`Part::Relays`]. Relayed calls are held
/// there while they wait for their answers, so an answer relayed to the
/// engine that waits for it must never need their room.
pub fn part_of(method: &str, relayed: bool) -> Part {
    if ANSWER_METHODS.contains(&method) {
        Part::Answers
    } else if relayed {
        Part::Relays
    } else {
        Part::General
    }
}

/// The size of each part, in bytes of memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sizes {
    /// [`Part::General`]'s.
    pub general: usize,
    /// [`Part::Answers`]'s.
    pub answers: usize,
    /// [`Part::Relays`]'s.
    pub relays: usize,
    /// Room for what the senders of waiting messages can send while they
    /// wait, apart from the parts: it never decides whether a message
    /// fits. See [`ReceiveBudget::reserve_holding_back`].
    pub held_back: usize,
}

impl Sizes {
    /// `total` split: a fifth for what waiting messages hold back, and the
    /// rest 60% general, 25% answers and 15% relays. Calls are refused
    /// before what they hold back passes a quarter of their part, so the
    /// fifth holds what the parts' calls can hold back.
    pub fn of_total(total: usize) -> Self {
        let held_back = total / 5;
        let rest = total - held_back;
        let answers = rest / 4;
        let relays = rest * 15 / 100;
        Self {
            general: rest.saturating_sub(answers + relays).max(1),
            answers: answers.max(1),
            relays: relays.max(1),
            held_back,
        }
    }

    fn of(&self, part: Part) -> usize {
        match part {
            Part::General => self.general,
            Part::Answers => self.answers,
            Part::Relays => self.relays,
        }
    }

    /// The whole budget.
    pub fn total(&self) -> usize {
        self.general + self.answers + self.relays + self.held_back
    }
}

/// The budget's total from [`BUDGET_BYTES_ENV`], or else
/// [`DEFAULT_SHARE_PERCENT`] of the process's memory limit: its cgroup's, or
/// the machine's memory where it has none.
pub fn total_from_env() -> usize {
    if let Some(bytes) = std::env::var(BUDGET_BYTES_ENV)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|b| *b > 0)
    {
        return usize::try_from(bytes).unwrap_or(usize::MAX);
    }
    let limit = memory_limit().unwrap_or(2 * 1024 * 1024 * 1024);
    usize::try_from(limit.saturating_mul(DEFAULT_SHARE_PERCENT) / 100).unwrap_or(usize::MAX)
}

/// The memory this process may use: its cgroup's limit (v2, then v1), or
/// else the machine's memory.
pub fn memory_limit() -> Option<u64> {
    let read = |path: &str| std::fs::read_to_string(path).ok();
    let cgroup = read("/sys/fs/cgroup/memory.max")
        .or_else(|| read("/sys/fs/cgroup/memory/memory.limit_in_bytes"))
        .and_then(|v| v.trim().parse::<u64>().ok())
        // v1 names "no limit" with a huge number; v2 with "max".
        .filter(|v| *v < (1 << 60));
    let machine = read("/proc/meminfo").and_then(|info| {
        info.lines()
            .find_map(|l| l.strip_prefix("MemTotal:"))
            .and_then(|v| v.trim().trim_end_matches("kB").trim().parse::<u64>().ok())
            .map(|kb| kb * 1024)
    });
    match (cgroup, machine) {
        (Some(c), Some(m)) => Some(c.min(m)),
        (c, m) => c.or(m),
    }
}

type Org = Option<Uuid>;

/// How a message waits for room.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wait {
    /// A call: at most [`CALL_WAIT`], behind at most [`MAX_WAITING`] others
    /// of its organization.
    Call,
    /// A worker session's next message: for as long as it takes.
    Stream,
}

/// Why a message was not let in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refused {
    /// It waited [`CALL_WAIT`].
    Waited,
    /// [`MAX_WAITING`] calls of its organization were waiting already.
    TooManyWaiting,
}

impl Refused {
    /// The status its call is answered with. Its text never says the message
    /// is too large: a worker takes that for a message that can never fit,
    /// and stops retrying.
    pub fn status(self) -> tonic::Status {
        let mut status =
            tonic::Status::resource_exhausted("the engine is busy receiving other messages; retry");
        status.metadata_mut().insert(
            crate::grpc::services::workflow::RETRY_MARKER,
            tonic::metadata::MetadataValue::from_static(
                crate::grpc::services::workflow::NOT_DELIVERED,
            ),
        );
        status
    }
}

/// The bytes of incoming messages the engine holds, by part and
/// organization, and the messages waiting for room.
#[derive(Debug)]
pub struct ReceiveBudget {
    sizes: Sizes,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// Every message's room, by part and by organization.
    held: [usize; 3],
    by_org: HashMap<(Part, Org), usize>,
    /// Of those, the room of messages that had to ask for it: not the ones
    /// let in without waiting, which never keep out one that must go in
    /// alone.
    asked: [usize; 3],
    asked_by_org: HashMap<(Part, Org), usize>,
    /// Apart from all of those, in the held-back room: what waiting
    /// messages' senders can send while they wait, by the part they wait in.
    backs: [usize; 3],
    backs_by_org: HashMap<(Part, Org), usize>,
    backs_by_connection: HashMap<std::net::SocketAddr, usize>,
    /// The worker sessions open on each connection.
    sessions_by_connection: HashMap<std::net::SocketAddr, usize>,
    /// The room of messages let in without asking, each organization's
    /// counted up to its half of the part: what the part's size is checked
    /// against, with `asked`, so that one organization's many small
    /// messages never fill it for the others.
    free_capped: [usize; 3],
    /// The waiter of each part that only the part's size keeps out, as the
    /// last round of grants found it: see `held_up_by_part`.
    held_up: [Option<u64>; 3],
    queues: [Queue; 3],
    next_waiter: u64,
}

#[derive(Debug, Default)]
struct Queue {
    /// The organizations with waiters, in the order they are served.
    turns: VecDeque<Org>,
    waiting: HashMap<Org, VecDeque<Waiter>>,
}

#[derive(Debug)]
struct Waiter {
    id: u64,
    bytes: usize,
    granted: oneshot::Sender<Reservation>,
}

impl ReceiveBudget {
    /// A budget of `sizes`.
    pub fn new(sizes: Sizes) -> Arc<Self> {
        Arc::new(Self {
            sizes,
            state: Mutex::new(State::default()),
        })
    }

    /// A budget of [`total_from_env`].
    pub fn from_env() -> Arc<Self> {
        Self::new(Sizes::of_total(total_from_env()))
    }

    /// The process's budget, which its gRPC server and REST API share:
    /// [`from_env`](Self::from_env), made once.
    pub fn shared() -> &'static Arc<Self> {
        static SHARED: std::sync::OnceLock<Arc<ReceiveBudget>> = std::sync::OnceLock::new();
        SHARED.get_or_init(Self::from_env)
    }

    /// The size of each part.
    pub fn sizes(&self) -> Sizes {
        self.sizes
    }

    /// The bytes held in `part`, and of those, by `organization_id`.
    pub fn held(&self, part: Part, organization_id: Option<Uuid>) -> (usize, usize) {
        let state = self.lock();
        (
            state.held[part.index()],
            state
                .by_org
                .get(&(part, organization_id))
                .copied()
                .unwrap_or(0),
        )
    }

    /// A place for a worker session on `connection`, held while it is open;
    /// None if the connection carries [`MAX_SESSIONS_PER_CONNECTION`].
    pub fn open_session(
        self: &Arc<Self>,
        connection: std::net::SocketAddr,
    ) -> Option<SessionPlace> {
        let mut state = self.lock();
        let open = state.sessions_by_connection.entry(connection).or_default();
        if *open >= MAX_SESSIONS_PER_CONNECTION {
            return None;
        }
        *open += 1;
        Some(SessionPlace {
            budget: Arc::clone(self),
            connection,
        })
    }

    /// What waiting messages of `organization_id` hold back in `part`.
    pub fn held_back(&self, part: Part, organization_id: Option<Uuid>) -> usize {
        let state = self.lock();
        state
            .backs_by_org
            .get(&(part, organization_id))
            .copied()
            .unwrap_or(0)
    }

    /// The messages waiting for room in `part`.
    pub fn waiting(&self, part: Part) -> usize {
        let state = self.lock();
        state.queues[part.index()]
            .waiting
            .values()
            .map(VecDeque::len)
            .sum()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Room for `bytes` of memory in `part` for `organization_id`, once
    /// there is some. See the module's documentation.
    pub async fn reserve(
        self: &Arc<Self>,
        part: Part,
        organization_id: Option<Uuid>,
        bytes: usize,
        wait: Wait,
    ) -> Result<Reservation, Refused> {
        self.reserve_holding_back(part, organization_id, bytes, wait, Sending::default())
            .await
    }

    /// [`reserve`](Self::reserve) for a message whose sender can send
    /// `sending.bytes` of it while it waits, which its connection holds
    /// unread until it is let in: counted in the held-back room while it
    /// waits. A call is refused at once rather than wait when what waiting
    /// messages hold back would take its organization past
    /// [`HELD_BACK_SHARE`] of the part's size, the part past twice that, or
    /// its connection past `sending.connection_limit`: past that, the
    /// connection's window would be full, and every call on it would stall.
    pub async fn reserve_holding_back(
        self: &Arc<Self>,
        part: Part,
        organization_id: Option<Uuid>,
        bytes: usize,
        wait: Wait,
        sending: Sending,
    ) -> Result<Reservation, Refused> {
        let org = organization_id;
        let mut granted = {
            let mut state = self.lock();
            if bytes <= TINY * MEMORY_PER_BYTE
                || (bytes <= SMALL * MEMORY_PER_BYTE && self.within(&state, part, org, bytes))
            {
                return Ok(self.take(&mut state, part, org, bytes, false));
            }
            let queue = &mut state.queues[part.index()];
            let waiting = queue.waiting.entry(org).or_default();
            if wait == Wait::Call && waiting.len() >= MAX_WAITING {
                if waiting.is_empty() {
                    queue.waiting.remove(&org);
                }
                return Err(Refused::TooManyWaiting);
            }
            let (tx, rx) = oneshot::channel();
            let first = waiting.is_empty();
            state.next_waiter += 1;
            let id = state.next_waiter;
            let queue = &mut state.queues[part.index()];
            queue.waiting.entry(org).or_default().push_back(Waiter {
                id,
                bytes,
                granted: tx,
            });
            if first {
                queue.turns.push_back(org);
            }
            // Taken out of the queue however this ends, the caller hanging
            // up included: one left there would keep those behind it out.
            Queued {
                budget: Arc::clone(self),
                part,
                org,
                id,
                rx,
            }
        };
        // Every message that asks goes through the queue, so none passes a
        // waiter that came before it: let in now if it is first and fits.
        self.grant(part);
        if let Ok(reservation) = granted.rx.try_recv() {
            return Ok(reservation);
        }
        // What the sender sends meanwhile, held as long as it waits.
        let _held_back = match self.hold_back(part, org, sending, wait) {
            Ok(held_back) => held_back,
            Err(refused) => {
                metrics::counter!("orcher_inbound_refused_total", "part" => part.as_str())
                    .increment(1);
                return Err(refused);
            }
        };
        metrics::counter!("orcher_inbound_waits_total", "part" => part.as_str()).increment(1);
        let outcome = match wait {
            Wait::Stream => (&mut granted.rx).await.ok(),
            Wait::Call => match tokio::time::timeout(CALL_WAIT, &mut granted.rx).await {
                Ok(outcome) => outcome.ok(),
                // Room may have been granted just as the time ran out: taken
                // then, rather than lost in the channel.
                Err(_) => {
                    granted.rx.close();
                    granted.rx.try_recv().ok()
                }
            },
        };
        match outcome {
            Some(reservation) => Ok(reservation),
            None => {
                metrics::counter!("orcher_inbound_refused_total", "part" => part.as_str())
                    .increment(1);
                Err(Refused::Waited)
            }
        }
    }

    /// Room for the `buffered` bytes a waiting message's sender can send
    /// meanwhile: counted, never waited for. None for nothing.
    fn hold_back(
        self: &Arc<Self>,
        part: Part,
        org: Org,
        sending: Sending,
        wait: Wait,
    ) -> Result<Option<Reservation>, Refused> {
        let buffered = sending.bytes;
        if buffered == 0 {
            return Ok(None);
        }
        let mut state = self.lock();
        let on_connection = sending
            .connection
            .and_then(|c| state.backs_by_connection.get(&c).copied())
            .unwrap_or(0);
        // What else its connection holds back: past its limit, the
        // connection's window would be full. A call has what its sessions
        // do not keep, each a window, for their next messages.
        let sessions = sending
            .connection
            .and_then(|c| state.sessions_by_connection.get(&c).copied())
            .unwrap_or(0);
        let for_calls = sending
            .connection_limit
            .saturating_sub(sessions.saturating_mul(sending.window));
        if wait == Wait::Call
            && (sessions > 0 || on_connection > 0)
            && on_connection.saturating_add(buffered) > for_calls
        {
            return Err(Refused::TooManyWaiting);
        }
        let share = self.sizes.of(part) / HELD_BACK_SHARE;
        let i = part.index();
        let of_org = state.backs_by_org.get(&(part, org)).copied().unwrap_or(0);
        let over = of_org.saturating_add(buffered) > share
            || state.backs[i].saturating_add(buffered) > share.saturating_mul(2);
        // A stream holds back only its own next message.
        if wait == Wait::Call && of_org > 0 && over {
            return Err(Refused::TooManyWaiting);
        }
        // Counted apart from the part: it never decides whether a waiter,
        // its own or another, fits.
        state.backs[i] = state.backs[i].saturating_add(buffered);
        let of_org = state.backs_by_org.entry((part, org)).or_default();
        *of_org = of_org.saturating_add(buffered);
        if let Some(connection) = sending.connection {
            let of_connection = state.backs_by_connection.entry(connection).or_default();
            *of_connection = of_connection.saturating_add(buffered);
        }
        let all: usize = state.backs.iter().sum();
        metrics::gauge!("orcher_inbound_memory_bytes", "part" => "held_back").set(all as f64);
        Ok(Some(Reservation {
            budget: Some(Arc::clone(self)),
            part,
            org,
            bytes: buffered,
            asked: false,
            back: true,
            connection: sending.connection,
        }))
    }

    /// Whether `bytes` more keep `org` within its half of `part` and the
    /// part within its size, counting every message.
    fn within(&self, state: &State, part: Part, org: Org, bytes: usize) -> bool {
        let size = self.sizes.of(part);
        let of_org = state.by_org.get(&(part, org)).copied().unwrap_or(0);
        // Never past a waiter only the part's size keeps out.
        state.held_up[part.index()].is_none()
            && of_org.saturating_add(bytes) <= size / 2
            && Self::counted(state, part).saturating_add(bytes) <= size
    }

    /// What `part`'s size is checked against: the room of messages that
    /// asked for it, and of the others each organization's up to its half.
    fn counted(state: &State, part: Part) -> usize {
        let i = part.index();
        state.asked[i].saturating_add(state.free_capped[i])
    }

    /// `org`'s room in `part` let in without asking, up to its half.
    fn free_capped_of(&self, state: &State, part: Part, org: Org) -> usize {
        let of_org = state.by_org.get(&(part, org)).copied().unwrap_or(0);
        let asked = state.asked_by_org.get(&(part, org)).copied().unwrap_or(0);
        of_org.saturating_sub(asked).min(self.sizes.of(part) / 2)
    }

    /// Whether `bytes` of `org` fit in `part`: (by the organization's half,
    /// by the part's size). A message larger than half the part, which can
    /// never fit beside much, fits both once no other message that asked
    /// for room is there (of its organization, of the part): it goes in
    /// alone, beside only those let in without asking.
    fn fits(&self, state: &State, part: Part, org: Org, bytes: usize) -> (bool, bool) {
        let size = self.sizes.of(part);
        let i = part.index();
        let large = bytes > size / 2;
        let of_org = state.by_org.get(&(part, org)).copied().unwrap_or(0);
        let asked_of_org = state.asked_by_org.get(&(part, org)).copied().unwrap_or(0);
        let org_ok = of_org.saturating_add(bytes) <= size / 2 || (large && asked_of_org == 0);
        let part_ok = Self::counted(state, part).saturating_add(bytes) <= size
            || (large && state.asked[i] == 0);
        (org_ok, part_ok)
    }

    /// The part `bytes` of `organization_id` fit in now, asked for `part`:
    /// that part, or for answers the general part.
    fn room(&self, state: &State, part: Part, org: Org, bytes: usize) -> Option<Part> {
        let fit = |p: Part| {
            let (org_ok, part_ok) = self.fits(state, p, org, bytes);
            org_ok && part_ok
        };
        if fit(part) {
            Some(part)
        } else if part == Part::Answers
            && fit(Part::General)
            && state.queues[Part::General.index()].turns.is_empty()
        {
            Some(Part::General)
        } else {
            None
        }
    }

    fn count(&self, state: &mut State, part: Part, org: Org, bytes: usize, asked: bool) {
        let i = part.index();
        let before = self.free_capped_of(state, part, org);
        state.held[i] = state.held[i].saturating_add(bytes);
        let of_org = state.by_org.entry((part, org)).or_default();
        *of_org = of_org.saturating_add(bytes);
        if asked {
            state.asked[i] = state.asked[i].saturating_add(bytes);
            let of_org = state.asked_by_org.entry((part, org)).or_default();
            *of_org = of_org.saturating_add(bytes);
        }
        let after = self.free_capped_of(state, part, org);
        state.free_capped[i] = (state.free_capped[i] + after).saturating_sub(before);
        metrics::gauge!("orcher_inbound_memory_bytes", "part" => part.as_str())
            .set(state.held[i] as f64);
    }

    fn take(
        self: &Arc<Self>,
        state: &mut State,
        part: Part,
        org: Org,
        bytes: usize,
        asked: bool,
    ) -> Reservation {
        self.count(state, part, org, bytes, asked);
        Reservation {
            budget: Some(Arc::clone(self)),
            part,
            org,
            bytes,
            asked,
            back: false,
            connection: None,
        }
    }

    /// Take a waiter that gave up out of its queue.
    fn forget(self: &Arc<Self>, part: Part, org: Org, id: u64) {
        let mut state = self.lock();
        let queue = &mut state.queues[part.index()];
        if let Some(waiting) = queue.waiting.get_mut(&org) {
            waiting.retain(|w| w.id != id);
            if waiting.is_empty() {
                queue.waiting.remove(&org);
                queue.turns.retain(|o| *o != org);
            }
        }
        drop(state);
        // It may have been what kept those behind it waiting.
        self.grant(part);
    }

    fn give_back(
        self: &Arc<Self>,
        part: Part,
        org: Org,
        bytes: usize,
        asked: bool,
        back: bool,
        connection: Option<std::net::SocketAddr>,
    ) {
        debug_assert!(!(asked && back));
        if back {
            let mut state = self.lock();
            let i = part.index();
            state.backs[i] = state.backs[i].saturating_sub(bytes);
            if let Some(of_org) = state.backs_by_org.get_mut(&(part, org)) {
                *of_org = of_org.saturating_sub(bytes);
                if *of_org == 0 {
                    state.backs_by_org.remove(&(part, org));
                }
            }
            if let Some(c) = connection {
                if let Some(of_connection) = state.backs_by_connection.get_mut(&c) {
                    *of_connection = of_connection.saturating_sub(bytes);
                    if *of_connection == 0 {
                        state.backs_by_connection.remove(&c);
                    }
                }
            }
            let all: usize = state.backs.iter().sum();
            metrics::gauge!("orcher_inbound_memory_bytes", "part" => "held_back").set(all as f64);
            // Nothing waits for this room.
            return;
        }
        {
            let mut state = self.lock();
            let i = part.index();
            let before = self.free_capped_of(&state, part, org);
            state.held[i] = state.held[i].saturating_sub(bytes);
            let now = state.held[i];
            let less = |map: &mut HashMap<(Part, Org), usize>| {
                if let Some(of_org) = map.get_mut(&(part, org)) {
                    *of_org = of_org.saturating_sub(bytes);
                    if *of_org == 0 {
                        map.remove(&(part, org));
                    }
                }
            };
            less(&mut state.by_org);
            if asked {
                state.asked[i] = state.asked[i].saturating_sub(bytes);
                less(&mut state.asked_by_org);
            }
            let after = self.free_capped_of(&state, part, org);
            state.free_capped[i] = (state.free_capped[i] + after).saturating_sub(before);
            metrics::gauge!("orcher_inbound_memory_bytes", "part" => part.as_str()).set(now as f64);
        }
        self.grant(part);
    }

    /// The oldest waiter of `part`, if the part's size is all that keeps it
    /// out: while it waits, no later one is let in there, or later ones
    /// could keep a message that must go in alone out for good.
    ///
    /// Of the organizations' first waiters, the oldest whose organization's
    /// half has room for it: one kept out by its own organization's half
    /// keeps out no one else.
    fn held_up_by_part(&self, state: &State, part: Part) -> Option<u64> {
        let queue = &state.queues[part.index()];
        let (org, waiter) = queue
            .waiting
            .iter()
            .filter_map(|(org, w)| w.front().map(|w| (*org, w)))
            .filter(|(_, w)| !w.granted.is_closed())
            .filter(|(org, w)| self.fits(state, part, *org, w.bytes).0)
            .min_by_key(|(_, w)| w.id)?;
        if self.room(state, part, org, waiter.bytes).is_some() {
            return None;
        }
        Some(waiter.id)
    }

    /// For an answer that may not use its own part now: the general part,
    /// if it fits there.
    fn borrowed_room(&self, state: &State, part: Part, org: Org, bytes: usize) -> Option<Part> {
        let (org_ok, part_ok) = self.fits(state, Part::General, org, bytes);
        (part == Part::Answers
            && org_ok
            && part_ok
            && state.queues[Part::General.index()].turns.is_empty())
        .then_some(Part::General)
    }

    /// Let in the waiters there is room for now, after `changed` did: in
    /// each part whose room that changes, each organization's first waiter
    /// in turn, until a whole round lets in none.
    fn grant(self: &Arc<Self>, changed: Part) {
        // Answers may use the general part's room.
        let parts: &[Part] = match changed {
            Part::General => &[Part::General, Part::Answers],
            Part::Answers => &[Part::Answers],
            Part::Relays => &[Part::Relays],
        };
        let mut granted = Vec::new();
        {
            let mut state = self.lock();
            for &part in parts {
                let i = part.index();
                if state.queues[i].turns.is_empty() {
                    state.held_up[i] = None;
                    continue;
                }
                let mut held_up = self.held_up_by_part(&state, part);
                let mut passed = 0;
                while passed < state.queues[part.index()].turns.len() {
                    let Some(org) = state.queues[part.index()].turns.pop_front() else {
                        break;
                    };
                    let queue = &mut state.queues[part.index()];
                    let waiting = queue.waiting.entry(org).or_default();
                    // Those that gave up without being taken out yet.
                    while waiting.front().is_some_and(|w| w.granted.is_closed()) {
                        waiting.pop_front();
                    }
                    let Some((id, bytes)) = waiting.front().map(|w| (w.id, w.bytes)) else {
                        queue.waiting.remove(&org);
                        continue;
                    };
                    // Behind a waiter only the part's size keeps out, later
                    // ones wait for that part, not for the general one.
                    let room = match held_up {
                        Some(oldest) if oldest != id => {
                            self.borrowed_room(&state, part, org, bytes)
                        }
                        _ => self.room(&state, part, org, bytes),
                    };
                    match room {
                        Some(into) => {
                            let queue = &mut state.queues[part.index()];
                            let waiter = queue
                                .waiting
                                .get_mut(&org)
                                .and_then(VecDeque::pop_front)
                                .expect("the waiter just looked at");
                            if queue.waiting.get(&org).is_some_and(|w| !w.is_empty()) {
                                queue.turns.push_back(org);
                            } else {
                                queue.waiting.remove(&org);
                            }
                            self.count(&mut state, into, org, bytes, true);
                            granted.push((waiter, into, org));
                            passed = 0;
                            held_up = self.held_up_by_part(&state, part);
                        }
                        None => {
                            state.queues[part.index()].turns.push_back(org);
                            passed += 1;
                        }
                    }
                }
                state.held_up[i] = held_up;
            }
        }
        for (waiter, part, org) in granted {
            // One its waiter no longer takes is given back as it drops, here
            // or in the channel.
            let _ = waiter.granted.send(Reservation {
                budget: Some(Arc::clone(self)),
                part,
                org,
                bytes: waiter.bytes,
                asked: true,
                back: false,
                connection: None,
            });
        }
    }
}

/// A worker session's place on its connection: see
/// [`ReceiveBudget::open_session`].
#[derive(Debug)]
pub struct SessionPlace {
    budget: Arc<ReceiveBudget>,
    connection: std::net::SocketAddr,
}

impl Drop for SessionPlace {
    fn drop(&mut self) {
        let mut state = self.budget.lock();
        if let Some(open) = state.sessions_by_connection.get_mut(&self.connection) {
            *open = open.saturating_sub(1);
            if *open == 0 {
                state.sessions_by_connection.remove(&self.connection);
            }
        }
    }
}

/// In a worker session's request: whether it has a place on its
/// connection. See [`session_refused`].
#[derive(Debug, Clone)]
pub enum SessionOnConnection {
    /// It has, held as long as any copy of the request's extensions.
    Placed(Arc<SessionPlace>),
    /// The connection carries as many as it can.
    Full,
}

/// The status a worker session is refused with at open when its connection
/// carries [`MAX_SESSIONS_PER_CONNECTION`] already; None if it may open.
pub fn session_refused(extensions: &tonic::Extensions) -> Option<tonic::Status> {
    matches!(
        extensions.get::<SessionOnConnection>(),
        Some(SessionOnConnection::Full)
    )
    .then(|| {
        tonic::Status::resource_exhausted(format!(
            "this connection carries {MAX_SESSIONS_PER_CONNECTION} worker sessions, the most it \
             can: open the session on a connection of its own, or poll for work"
        ))
    })
}

/// A waiter's place in its queue, taken out when dropped.
struct Queued {
    budget: Arc<ReceiveBudget>,
    part: Part,
    org: Org,
    id: u64,
    rx: oneshot::Receiver<Reservation>,
}

impl Drop for Queued {
    fn drop(&mut self) {
        // Room granted and not taken is given back as the channel drops.
        self.rx.close();
        self.budget.forget(self.part, self.org, self.id);
    }
}

/// Room held in the budget, given back when dropped.
#[derive(Debug)]
pub struct Reservation {
    /// Taken when it is given back.
    budget: Option<Arc<ReceiveBudget>>,
    part: Part,
    org: Org,
    bytes: usize,
    /// Whether it had to ask for its room.
    asked: bool,
    /// Whether it is the room of what a waiting message's sender sends
    /// while it waits, and then the connection it comes on.
    back: bool,
    connection: Option<std::net::SocketAddr>,
}

impl Reservation {
    /// The bytes it holds.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// The part it holds them in.
    pub fn part(&self) -> Part {
        self.part
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if let Some(budget) = self.budget.take() {
            if self.bytes > 0 {
                budget.give_back(
                    self.part,
                    self.org,
                    self.bytes,
                    self.asked,
                    self.back,
                    self.connection,
                );
            }
        }
    }
}

/// The reservations of a call's messages, in its extensions: see
/// [`take_received`].
#[derive(Debug, Clone, Default)]
pub struct ReceivedBytes {
    inner: Arc<ReceivedInner>,
}

#[derive(Debug)]
struct ReceivedInner {
    held: Mutex<Vec<Reservation>>,
    waiting: watch::Sender<bool>,
}

impl Default for ReceivedInner {
    fn default() -> Self {
        Self {
            held: Mutex::new(Vec::new()),
            waiting: watch::Sender::new(false),
        }
    }
}

impl ReceivedBytes {
    /// Holding `received`, for a request made from one message of a stream.
    pub fn holding(received: Received) -> Self {
        let bytes = Self::default();
        bytes
            .inner
            .held
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .extend(received.0);
        bytes
    }

    /// Say whether the next message waits for room, telling the watchers
    /// only when that changes.
    fn set_waiting(&self, waiting: bool) {
        self.inner.waiting.send_if_modified(|now| {
            let changed = *now != waiting;
            *now = waiting;
            changed
        });
    }

    /// Hold `reservation` too, as room a message's bytes take.
    pub fn push(&self, reservation: Reservation) {
        self.inner
            .held
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(reservation);
    }

    fn take(&self) -> Received {
        Received(std::mem::take(
            &mut *self.inner.held.lock().unwrap_or_else(|p| p.into_inner()),
        ))
    }
}

/// The room a message's bytes hold, for whatever holds the bytes to keep:
/// given back when dropped.
#[derive(Debug, Default)]
pub struct Received(Vec<Reservation>);

impl Received {
    /// The bytes held.
    pub fn bytes(&self) -> usize {
        self.0.iter().map(Reservation::bytes).sum()
    }
}

/// Take the room the messages read so far on a call hold, for whatever
/// keeps their bytes past the handler to give back when it lets them go.
/// Nothing if the call came through no [`ReceiveBudgetLayer`].
pub fn take_received(extensions: &tonic::Extensions) -> Received {
    extensions
        .get::<ReceivedBytes>()
        .map(ReceivedBytes::take)
        .unwrap_or_default()
}

/// Whether a stream's next message waits for room now, to watch. None if
/// the call came through no [`ReceiveBudgetLayer`].
pub fn waiting(extensions: &tonic::Extensions) -> Option<watch::Receiver<bool>> {
    extensions
        .get::<ReceivedBytes>()
        .map(|r| r.inner.waiting.subscribe())
}

/// Counts every gRPC message against a [`ReceiveBudget`]. See the module's
/// documentation. Goes inside the authentication layer, whose organization
/// it counts by.
#[derive(Debug, Clone)]
pub struct ReceiveBudgetLayer {
    budget: Arc<ReceiveBudget>,
    max_message: usize,
    stream_window: usize,
}

impl ReceiveBudgetLayer {
    /// Count messages against `budget`, for services that accept messages
    /// of at most `max_message_bytes`. A longer one reserves nothing: it is
    /// passed on for the service to refuse as too large, which a sender
    /// does not retry, rather than refused as busy, which it would.
    pub fn new(budget: Arc<ReceiveBudget>, max_message_bytes: usize) -> Self {
        Self {
            budget,
            max_message: max_message_bytes,
            stream_window: STREAM_WINDOW_BYTES as usize,
        }
    }

    /// For a server whose streams' flow-control window is `bytes`: what a
    /// waiting message's sender can send is counted up to it.
    pub fn with_stream_window(mut self, bytes: u32) -> Self {
        self.stream_window = bytes as usize;
        self
    }
}

impl<S> Layer<S> for ReceiveBudgetLayer {
    type Service = ReceiveBudgetService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        ReceiveBudgetService {
            inner,
            budget: Arc::clone(&self.budget),
            max_message: self.max_message,
            stream_window: self.stream_window,
        }
    }
}

/// See [`ReceiveBudgetLayer`].
#[derive(Debug, Clone)]
pub struct ReceiveBudgetService<S> {
    inner: S,
    budget: Arc<ReceiveBudget>,
    max_message: usize,
    stream_window: usize,
}

impl<S, B, ResBody> Service<http::Request<B>> for ReceiveBudgetService<S>
where
    S: Service<http::Request<tonic::body::BoxBody>, Response = http::Response<ResBody>>,
    S::Future: Send + 'static,
    B: http_body::Body<Data = Bytes> + Send + Unpin + 'static,
    B::Error: std::error::Error + Send + Sync + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let method = request.uri().path();
        let relayed = request
            .headers()
            .contains_key(crate::grpc::forward::FORWARDED_BY_HEADER);
        let part = part_of(method, relayed);
        let wait = if method == SESSION_METHOD {
            Wait::Stream
        } else {
            Wait::Call
        };
        // The organization the authentication layer found: never a header's.
        let org = request
            .extensions()
            .get::<crate::grpc::auth_layer::TenantContext>()
            .and_then(|t| t.organization_id);
        let connection = request
            .extensions()
            .get::<tonic::transport::server::TcpConnectInfo>()
            .or_else(|| {
                request
                    .extensions()
                    .get::<tonic::transport::server::TlsConnectInfo<
                        tonic::transport::server::TcpConnectInfo,
                    >>()
                    .map(|tls| tls.get_ref())
            })
            .and_then(|info| info.remote_addr());
        let received = ReceivedBytes::default();
        let (mut parts, body) = request.into_parts();
        parts.extensions.insert(received.clone());
        if wait == Wait::Stream {
            if let Some(connection) = connection {
                parts
                    .extensions
                    .insert(match self.budget.open_session(connection) {
                        Some(place) => SessionOnConnection::Placed(Arc::new(place)),
                        None => SessionOnConnection::Full,
                    });
            }
        }
        let body = GatedBody {
            body,
            budget: Arc::clone(&self.budget),
            max_message: self.max_message,
            stream_window: self.stream_window,
            connection,
            part,
            org,
            wait,
            received: received.clone(),
            pending: BytesMut::new(),
            phase: Phase::Prefix,
            ended: false,
        };
        // A refusal is the status the body fails with, which tonic answers
        // the call with as it is.
        let answer = self
            .inner
            .call(http::Request::from_parts(parts, tonic::body::boxed(body)));
        Box::pin(async move {
            let response = answer.await;
            // Held until the handler has answered: only a handler that keeps
            // the bytes longer takes its reservation with it.
            drop(received);
            response
        })
    }
}

type Reserving = Pin<Box<dyn Future<Output = Result<Reservation, Refused>> + Send>>;

enum Phase {
    /// Reading a message's prefix.
    Prefix,
    /// Waiting for room for the message whose prefix is in `pending`.
    Reserving { length: usize, waiting: Reserving },
    /// Passing on a reserved message, of which `left` bytes are still to
    /// come, within `allowed` of waiting for its sender.
    Passing {
        left: usize,
        allowed: Duration,
        stalled: Option<Pin<Box<tokio::time::Sleep>>>,
        stalled_since: Option<tokio::time::Instant>,
    },
}

/// A request body whose messages are each let through once there is room
/// for them. See [`ReceiveBudgetLayer`].
pub struct GatedBody<B> {
    body: B,
    budget: Arc<ReceiveBudget>,
    max_message: usize,
    /// The stream's flow-control window: the most of a message its sender
    /// sends before it is read.
    stream_window: usize,
    /// The connection it came on, if known.
    connection: Option<std::net::SocketAddr>,
    part: Part,
    org: Org,
    wait: Wait,
    received: ReceivedBytes,
    /// Bytes read from `body` and not passed on yet.
    pending: BytesMut,
    phase: Phase,
    ended: bool,
}

/// The gRPC prefix: a compression flag and the length, big-endian.
const PREFIX: usize = 5;

impl<B> GatedBody<B>
where
    B: http_body::Body<Data = Bytes> + Unpin,
{
    /// Read more of the body into `pending`. Ready(None) at its end or on
    /// trailers, which are passed on as they come.
    #[allow(clippy::type_complexity)]
    fn fill(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Option<http_body::Frame<Bytes>>, B::Error>>> {
        if self.ended {
            return Poll::Ready(None);
        }
        match Pin::new(&mut self.body).poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
                Ok(mut data) => {
                    while data.has_remaining() {
                        let chunk = data.chunk().len();
                        self.pending.extend_from_slice(data.chunk());
                        data.advance(chunk);
                    }
                    Poll::Ready(Some(Ok(None)))
                }
                Err(frame) => Poll::Ready(Some(Ok(Some(frame)))),
            },
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            Poll::Ready(None) => {
                self.ended = true;
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<B> http_body::Body for GatedBody<B>
where
    B: http_body::Body<Data = Bytes> + Unpin,
    B::Error: std::error::Error + Send + Sync + 'static,
{
    type Data = Bytes;
    type Error = Box<dyn std::error::Error + Send + Sync>;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Bytes>, Self::Error>>> {
        let this = &mut *self;
        loop {
            match &mut this.phase {
                Phase::Prefix => {
                    if this.pending.len() >= PREFIX {
                        let length = u32::from_be_bytes([
                            this.pending[1],
                            this.pending[2],
                            this.pending[3],
                            this.pending[4],
                        ]) as usize;
                        if length > this.max_message {
                            // Passed on as it is: the service refuses it by
                            // its length, before reading it.
                            this.phase = Phase::Passing {
                                left: length.saturating_add(PREFIX),
                                allowed: BODY_GRACE,
                                stalled: None,
                                stalled_since: None,
                            };
                            continue;
                        }
                        let bytes = length
                            .saturating_add(PREFIX)
                            .saturating_mul(MEMORY_PER_BYTE);
                        let budget = Arc::clone(&this.budget);
                        let (part, org, wait) = (this.part, this.org, this.wait);
                        // What is read already is passed on when it is let
                        // in; the sender can send up to its window more.
                        let sending = Sending {
                            bytes: this
                                .pending
                                .len()
                                .saturating_add(this.stream_window)
                                .min(length.saturating_add(PREFIX)),
                            // A session's next message holds back in the
                            // window its place on the connection keeps.
                            connection: match this.wait {
                                Wait::Call => this.connection,
                                Wait::Stream => None,
                            },
                            connection_limit: this
                                .stream_window
                                .saturating_mul((CONNECTION_WINDOWS as usize).saturating_sub(2)),
                            window: this.stream_window,
                        };
                        this.phase = Phase::Reserving {
                            length,
                            waiting: Box::pin(async move {
                                budget
                                    .reserve_holding_back(part, org, bytes, wait, sending)
                                    .await
                            }),
                        };
                        continue;
                    }
                    match this.fill(cx) {
                        Poll::Ready(Some(Ok(None))) => continue,
                        Poll::Ready(Some(Ok(Some(trailers)))) => {
                            return Poll::Ready(Some(Ok(trailers)))
                        }
                        Poll::Ready(Some(Err(e))) => return Poll::Ready(Some(Err(Box::new(e)))),
                        Poll::Ready(None) => {
                            // A piece of a prefix at the end: tonic finds it
                            // cut short.
                            if this.pending.is_empty() {
                                return Poll::Ready(None);
                            }
                            let rest = this.pending.split().freeze();
                            return Poll::Ready(Some(Ok(http_body::Frame::data(rest))));
                        }
                        Poll::Pending => return Poll::Pending,
                    }
                }
                Phase::Reserving { length, waiting } => {
                    let length = *length;
                    this.received.set_waiting(true);
                    match waiting.as_mut().poll(cx) {
                        Poll::Ready(Ok(reservation)) => {
                            this.received.set_waiting(false);
                            this.received.push(reservation);
                            let allowed = BODY_GRACE
                                + Duration::from_secs_f64(length as f64 / BODY_RATE as f64);
                            this.phase = Phase::Passing {
                                left: length + PREFIX,
                                allowed,
                                stalled: None,
                                stalled_since: None,
                            };
                        }
                        Poll::Ready(Err(refused)) => {
                            this.received.set_waiting(false);
                            this.ended = true;
                            return Poll::Ready(Some(Err(Box::new(refused.status()))));
                        }
                        Poll::Pending => return Poll::Pending,
                    }
                }
                Phase::Passing {
                    left,
                    allowed,
                    stalled,
                    stalled_since,
                } => {
                    if *left == 0 {
                        this.phase = Phase::Prefix;
                        continue;
                    }
                    if !this.pending.is_empty() {
                        let n = (*left).min(this.pending.len());
                        *left -= n;
                        let chunk = this.pending.split_to(n).freeze();
                        return Poll::Ready(Some(Ok(http_body::Frame::data(chunk))));
                    }
                    match Pin::new(&mut this.body).poll_frame(cx) {
                        Poll::Ready(frame) => {
                            // The sender moved: the time it took counts.
                            if let Some(since) = stalled_since.take() {
                                *allowed = allowed.saturating_sub(since.elapsed());
                                *stalled = None;
                            }
                            match frame {
                                Some(Ok(frame)) => match frame.into_data() {
                                    Ok(mut data) => {
                                        while data.has_remaining() {
                                            let chunk = data.chunk().len();
                                            this.pending.extend_from_slice(data.chunk());
                                            data.advance(chunk);
                                        }
                                        continue;
                                    }
                                    Err(trailers) => return Poll::Ready(Some(Ok(trailers))),
                                },
                                Some(Err(e)) => return Poll::Ready(Some(Err(Box::new(e)))),
                                None => {
                                    this.ended = true;
                                    return Poll::Ready(None);
                                }
                            }
                        }
                        Poll::Pending => {
                            if stalled_since.is_none() {
                                *stalled_since = Some(tokio::time::Instant::now());
                                *stalled = Some(Box::pin(tokio::time::sleep(*allowed)));
                            }
                            if let Some(sleep) = stalled.as_mut() {
                                if sleep.as_mut().poll(cx).is_ready() {
                                    this.ended = true;
                                    // What it reserved is given back now.
                                    drop(this.received.take());
                                    let status = tonic::Status::resource_exhausted(
                                        "the message did not arrive in the time its length allows",
                                    );
                                    return Poll::Ready(Some(Err(Box::new(status))));
                                }
                            }
                            return Poll::Pending;
                        }
                    }
                }
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.ended && self.pending.is_empty()
    }
}

/// The step in which a body with no declared length reserves its room as
/// it arrives.
pub const RESERVE_STEP: usize = 1024 * 1024;

/// A body, other than a gRPC one, whose bytes are counted against a
/// [`ReceiveBudget`] as they are read, past those reserved for it already
/// (its declared length, say), in steps of at least [`RESERVE_STEP`]. Its
/// room is held until the [`ReceivedBytes`] it was given is dropped. For the REST
/// API, whose requests the engine handles in-process without counting them
/// again.
pub struct ReservingBody<B> {
    body: B,
    budget: Arc<ReceiveBudget>,
    org: Org,
    received: ReceivedBytes,
    /// Bytes read, and bytes there is room for.
    read: usize,
    reserved: usize,
    waiting: Option<(Reserving, usize)>,
    /// A frame read but not passed on until there is room for it.
    held: Option<http_body::Frame<Bytes>>,
    /// The time spent waiting for the sender so far, and since when it has
    /// been waited for now, with the moment that wait runs out: as for a
    /// gRPC message, the body must arrive within [`BODY_GRACE`] plus the
    /// bytes there is room for at [`BODY_RATE`].
    stalled_for: Duration,
    stalled: Option<(tokio::time::Instant, Pin<Box<tokio::time::Sleep>>)>,
}

impl<B> ReservingBody<B> {
    /// `body`, counted against `budget` for `organization_id` into
    /// `received`, past the `reserved` bytes there is room for already.
    pub fn new(
        body: B,
        budget: Arc<ReceiveBudget>,
        organization_id: Option<Uuid>,
        received: ReceivedBytes,
        reserved: usize,
    ) -> Self {
        Self {
            body,
            budget,
            org: organization_id,
            received,
            read: 0,
            reserved,
            waiting: None,
            held: None,
            stalled_for: Duration::ZERO,
            stalled: None,
        }
    }

    fn allowed(&self) -> Duration {
        BODY_GRACE + Duration::from_secs_f64(self.reserved as f64 / BODY_RATE as f64)
    }

    fn start_reserving(&mut self, bytes: usize) {
        let budget = Arc::clone(&self.budget);
        let org = self.org;
        let memory = bytes.saturating_mul(MEMORY_PER_BYTE);
        self.waiting = Some((
            Box::pin(async move { budget.reserve(Part::General, org, memory, Wait::Call).await }),
            bytes,
        ));
    }
}

impl<B> http_body::Body for ReservingBody<B>
where
    B: http_body::Body<Data = Bytes> + Unpin,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    type Data = Bytes;
    type Error = Box<dyn std::error::Error + Send + Sync>;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Bytes>, Self::Error>>> {
        let this = &mut *self;
        loop {
            if let Some((waiting, bytes)) = this.waiting.as_mut() {
                let bytes = *bytes;
                match waiting.as_mut().poll(cx) {
                    Poll::Ready(Ok(reservation)) => {
                        this.received.push(reservation);
                        this.reserved = this.reserved.saturating_add(bytes);
                        this.waiting = None;
                    }
                    Poll::Ready(Err(refused)) => {
                        this.waiting = None;
                        return Poll::Ready(Some(Err(Box::new(refused.status()))));
                    }
                    Poll::Pending => return Poll::Pending,
                }
            }
            if let Some(frame) = this.held.take() {
                let len = frame.data_ref().map_or(0, Bytes::len);
                if this.read.saturating_add(len) > this.reserved && len > 0 {
                    let short = this.read + len - this.reserved;
                    this.held = Some(frame);
                    this.start_reserving(short.max(RESERVE_STEP));
                    continue;
                }
                this.read += len;
                return Poll::Ready(Some(Ok(frame)));
            }
            let polled = Pin::new(&mut this.body).poll_frame(cx);
            if polled.is_ready() {
                // The sender moved: the time it took counts.
                if let Some((since, _)) = this.stalled.take() {
                    this.stalled_for += since.elapsed();
                }
            }
            match polled {
                Poll::Ready(Some(Ok(frame))) => this.held = Some(frame),
                Poll::Ready(Some(Err(e))) => return Poll::Ready(Some(Err(e.into()))),
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => {
                    if this.stalled.is_none() {
                        let left = this.allowed().saturating_sub(this.stalled_for);
                        this.stalled = Some((
                            tokio::time::Instant::now(),
                            Box::pin(tokio::time::sleep(left)),
                        ));
                    }
                    if let Some((_, sleep)) = this.stalled.as_mut() {
                        if sleep.as_mut().poll(cx).is_ready() {
                            // What it reserved is given back now.
                            drop(this.received.take());
                            let status = tonic::Status::resource_exhausted(
                                "the request body did not arrive in the time its length allows",
                            );
                            return Poll::Ready(Some(Err(Box::new(status))));
                        }
                    }
                    return Poll::Pending;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
