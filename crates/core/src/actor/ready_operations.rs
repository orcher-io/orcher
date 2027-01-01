//! Where admitted actor operations wait for a worker.
//!
//! The router admits an actor instance's operations one after another and
//! offers each admitted one here; a worker's poll takes it. One engine alone
//! keeps them in memory ([`InMemoryReadyOperations`]). Behind a balancer,
//! though, a worker polls whichever engine it reaches, which need not be the
//! one that admitted the operation, so with clustering on they wait in the
//! database ([`DbReadyOperations`]), where a poll on any engine claims them.
//!
//! The engine that admitted an operation is the one waiting for its
//! completion, and the operation id says which engine that is
//! ([`owner_of_operation`]), so a completion reaching another engine is
//! relayed there.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use orcher_cluster::{Membership, NodeId};
use orcher_common::OrcherResult;
use orcher_proto::orcher::v1::ActorOperation;
use orcher_storage::repositories::domains::actor::{
    ActorReadyOperationRepository, ReadyOperationRow, TakenBy, ACTOR_READY_CHANNEL,
};
use sqlx::PgPool;
use tokio::sync::{Mutex, Notify};
use tracing::{debug, warn};

use crate::actor::poll_connections::ActorTaker;
use crate::actor::service_registry::ServiceRegistry;
use uuid::Uuid;

/// The `(actor_name, operation)` pairs a worker handles.
pub type Handlers = HashSet<(String, String)>;

/// Where admitted actor operations wait for a worker.
#[async_trait]
pub trait ReadyOperations: Send + Sync {
    /// An id for an operation admitted here.
    fn new_operation_id(&self) -> String;

    /// Offer an admitted operation, invoked by `organization_id` in
    /// `namespace`, to workers.
    async fn offer(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        operation: ActorOperation,
    ) -> OrcherResult<()>;

    /// Take, oldest first, up to `max` operations a worker of
    /// `organization_id` in `namespace` handling `handlers` may be handed,
    /// waiting up to
    /// `timeout` for one to be offered.
    ///
    /// Takes nothing, and stops waiting, once `poll` is abandoned or no
    /// longer wanted. Operations taken just as that happens are put back.
    async fn take(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        handlers: &Handlers,
        max: usize,
        timeout: Duration,
        poll: &dyn Poll,
    ) -> OrcherResult<Vec<Taken>>;

    /// Put back operations taken for a poll that was not handed them, where
    /// they were taken from, for another poll to take.
    async fn put_back(&self, taken: Vec<Taken>);

    /// Wake every waiting poll, on every engine, so each asks again whether
    /// it is still wanted.
    async fn wake_polls(&self);

    /// Take back an operation no worker has taken: its invoker has stopped
    /// waiting. True when it was taken back so, and will not run; false
    /// when a worker took it, or it is not known.
    async fn withdraw(&self, operation_id: &str) -> bool;

    /// Record, for the other engines, that the workers `written` poll over a
    /// connection open to this engine, and that `closed` have none left
    /// here, for [`mark_gone`](Self::mark_gone) on those engines to tell a
    /// worker that went on through this one from one that is gone. Nothing
    /// to do where there are no other engines.
    async fn record_connections(
        &self,
        _written: &[ActorTaker],
        _closed: &[ActorTaker],
    ) -> OrcherResult<()> {
        Ok(())
    }

    /// Record that `taker`, whose every connection to this engine closed
    /// `disconnected` ago, and that has not heartbeated for `quiet` either,
    /// has gone: the operations this engine's polls took for it will get no
    /// answer. Returns how many were recorded.
    async fn mark_gone(
        &self,
        _taker: &ActorTaker,
        _disconnected: Duration,
        _quiet: Duration,
    ) -> u64 {
        0
    }

    /// Of the operations admitted here and still waited for, `waiting`,
    /// those whose answer will not come: the engine whose poll took one has
    /// left the cluster, the worker it was for has not been heard from
    /// for `worker_gone_after`, or that engine saw the worker go
    /// ([`mark_gone`](Self::mark_gone)). Each is reported once.
    async fn lost(&self, _waiting: &[String], _worker_gone_after: Duration) -> Vec<String> {
        Vec::new()
    }
}

/// A poll waiting in [`ReadyOperations::take`].
#[async_trait]
pub trait Poll: Send + Sync {
    /// Resolves once the poll's client has gone; never before.
    async fn abandoned(&self);

    /// Whether the poll may still be handed operations: false once its
    /// client has gone, or the registration it was made under has ended.
    async fn wanted(&self) -> bool;

    /// The worker the poll is for; empty when not known.
    fn service_id(&self) -> &str {
        ""
    }

    /// The registration the poll was made under; empty when not known.
    fn registration_id(&self) -> &str {
        ""
    }
}

/// A poll that is wanted until it times out.
pub struct UntilTimeout;

#[async_trait]
impl Poll for UntilTimeout {
    async fn abandoned(&self) {
        std::future::pending::<()>().await
    }

    async fn wanted(&self) -> bool {
        true
    }
}

/// An operation taken for a poll, with what putting it back takes.
#[derive(Debug, Clone)]
pub struct Taken {
    /// The operation, as the worker is handed it.
    pub operation: ActorOperation,
    /// The organization that invoked it.
    organization_id: Option<Uuid>,
    /// The namespace it was invoked in.
    namespace: String,
    /// Where it was in the database's queue, and the engine that admitted
    /// it; `None` for one kept in memory.
    queued: Option<(i64, String)>,
}

/// The attempt every operation is handed out as. An operation is handed out
/// once: the claim deletes its ready row, and one that is never completed
/// fails its invoker at the completion timeout rather than going out again.
/// A worker passes it on with what it appends to the instance's streams.
pub const OPERATION_ATTEMPT: i32 = 1;

/// The engine that admitted the operation `operation_id`, when the id names
/// one: those [`DbReadyOperations`] gives out, `<node>.<uuid>`.
pub fn owner_of_operation(operation_id: &str) -> Option<NodeId> {
    let (node, id) = operation_id.rsplit_once('.')?;
    (!node.is_empty() && Uuid::parse_str(id).is_ok()).then(|| NodeId::new(node))
}

/// Whether a worker of `organization_id` in `namespace` handling `handlers`
/// may be handed `operation`, invoked by `invoker` in `invoked_in`.
fn may_take(
    (invoker, invoked_in): (Option<Uuid>, &str),
    operation: &ActorOperation,
    (organization_id, namespace): (Option<Uuid>, &str),
    handlers: &Handlers,
) -> bool {
    invoked_in == namespace
        && crate::grpc::tenant::may_act_on(invoker, organization_id)
        && handlers.contains(&(operation.actor_name.clone(), operation.operation.clone()))
}

/// An operation waiting in memory: the organization and namespace it was
/// invoked in, and the operation.
type Queued = (Option<Uuid>, String, ActorOperation);

/// Who a poll of this engine took an operation kept in memory for.
struct TakenFor {
    taker: ActorTaker,
    taken_at: std::time::Instant,
    /// Recorded by [`ReadyOperations::mark_gone`].
    gone: bool,
}

/// Admitted operations kept in this engine's memory.
#[derive(Default)]
pub struct InMemoryReadyOperations {
    /// In the order offered.
    queue: Mutex<Vec<Queued>>,
    offered: Notify,
    /// Which takes hand out the oldest operations whatever their priority.
    guard: orcher_storage::repositories::starvation::StarvationGuard,
    /// Where workers' registrations and heartbeats are kept, to tell when
    /// one that took operations has gone. Without it, taken operations are
    /// never reported lost.
    registry: Option<Arc<ServiceRegistry>>,
    /// The worker each taken operation was handed to, by operation id,
    /// until it is no longer waited for.
    takers: std::sync::Mutex<HashMap<String, TakenFor>>,
}

impl InMemoryReadyOperations {
    /// An empty queue.
    pub fn new() -> Self {
        Self::default()
    }

    /// Tell from `registry`'s heartbeats when a worker that took operations
    /// has gone, as [`DbReadyOperations`] does from the database's.
    pub fn with_registry(mut self, registry: Arc<ServiceRegistry>) -> Self {
        self.registry = Some(registry);
        self
    }

    /// Record that `taken` were handed to the worker `poll` is for.
    fn record_takers(&self, organization_id: Option<Uuid>, taken: &[Taken], poll: &dyn Poll) {
        if self.registry.is_none() || taken.is_empty() || poll.service_id().is_empty() {
            return;
        }
        let taker = ActorTaker {
            organization_id: organization_id.unwrap_or(Uuid::nil()),
            service_id: poll.service_id().to_string(),
            registration_id: poll.registration_id().to_string(),
        };
        let taken_at = std::time::Instant::now();
        let mut takers = self.takers.lock().unwrap_or_else(|e| e.into_inner());
        for taken in taken {
            takers.insert(
                taken.operation.operation_id.clone(),
                TakenFor {
                    taker: taker.clone(),
                    taken_at,
                    gone: false,
                },
            );
        }
    }
}

/// How long a taker missing from the operations waited for is kept: one
/// taken just after the router listed them is not among them yet.
const FORGET_AFTER: Duration = Duration::from_secs(5);

/// The organization an [`ActorTaker`] is of, as the registry keys it.
fn organization_of(taker: &ActorTaker) -> Option<Uuid> {
    (!taker.organization_id.is_nil()).then_some(taker.organization_id)
}

/// A [`Duration`] as the registry measures heartbeats.
fn signed(duration: Duration) -> jiff::SignedDuration {
    jiff::SignedDuration::try_from(duration).unwrap_or(jiff::SignedDuration::MAX)
}

#[async_trait]
impl ReadyOperations for InMemoryReadyOperations {
    fn new_operation_id(&self) -> String {
        Uuid::new_v4().to_string()
    }

    async fn offer(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        operation: ActorOperation,
    ) -> OrcherResult<()> {
        self.queue
            .lock()
            .await
            .push((organization_id, namespace.to_string(), operation));
        // Every waiting poll looks: the first to wake may not handle it.
        self.offered.notify_waiters();
        Ok(())
    }

    async fn take(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        handlers: &Handlers,
        max: usize,
        timeout: Duration,
        poll: &dyn Poll,
    ) -> OrcherResult<Vec<Taken>> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            // Listening before looking, so an offer made in between is not
            // missed.
            let offered = self.offered.notified();
            tokio::pin!(offered);
            offered.as_mut().enable();
            if !poll.wanted().await {
                return Ok(Vec::new());
            }
            let taken = {
                let mut queue = self.queue.lock().await;
                let mut taken = Vec::new();
                // Highest priority first, oldest first within one; one take
                // in N oldest first whatever the priority, so lower
                // priorities are never starved. What this worker does not
                // handle stays for one that does.
                let oldest_first = self.guard.oldest_first();
                while taken.len() < max {
                    let next = queue
                        .iter()
                        .enumerate()
                        .filter(|(_, (invoker, invoked_in, operation))| {
                            may_take(
                                (*invoker, invoked_in),
                                operation,
                                (organization_id, namespace),
                                handlers,
                            )
                        })
                        .min_by_key(|(i, (_, _, operation))| {
                            let rank = if oldest_first { 0 } else { operation.priority };
                            (std::cmp::Reverse(rank), *i)
                        })
                        .map(|(i, _)| i);
                    match next {
                        Some(i) => {
                            let (organization_id, namespace, operation) = queue.remove(i);
                            taken.push(Taken {
                                operation,
                                organization_id,
                                namespace,
                                queued: None,
                            });
                        }
                        None => break,
                    }
                }
                taken
            };
            if let Some(taken) = keep_if_wanted(self, taken, poll).await {
                self.record_takers(organization_id, &taken, poll);
                return Ok(taken);
            }
            tokio::select! {
                _ = &mut offered => {}
                _ = poll.abandoned() => return Ok(Vec::new()),
                _ = tokio::time::sleep_until(deadline) => return Ok(Vec::new()),
            }
        }
    }

    async fn put_back(&self, taken: Vec<Taken>) {
        if taken.is_empty() {
            return;
        }
        {
            let mut takers = self.takers.lock().unwrap_or_else(|e| e.into_inner());
            for taken in &taken {
                takers.remove(&taken.operation.operation_id);
            }
        }
        // They were the first to be taken, so they are the first to go out
        // again.
        self.queue.lock().await.splice(
            0..0,
            taken
                .into_iter()
                .map(|taken| (taken.organization_id, taken.namespace, taken.operation)),
        );
        self.offered.notify_waiters();
    }

    async fn wake_polls(&self) {
        self.offered.notify_waiters();
    }

    async fn withdraw(&self, operation_id: &str) -> bool {
        let mut queue = self.queue.lock().await;
        let before = queue.len();
        queue.retain(|(_, _, operation)| operation.operation_id != operation_id);
        queue.len() < before
    }

    async fn mark_gone(&self, taker: &ActorTaker, disconnected: Duration, quiet: Duration) -> u64 {
        let Some(registry) = &self.registry else {
            return 0;
        };
        if taker.registration_id.is_empty() {
            return 0;
        }
        let organization_id = organization_of(taker);
        // Heard from since, or stopping gracefully and finishing what it
        // holds: its heartbeats, in lost(), say when it went.
        if registry.heard_from_since_closed(
            organization_id,
            &taker.service_id,
            Some(&taker.registration_id),
            disconnected,
            quiet,
        ) || registry.draining_heard_from(
            organization_id,
            &taker.service_id,
            Some(&taker.registration_id),
            None,
        ) {
            return 0;
        }
        let mut takers = self.takers.lock().unwrap_or_else(|e| e.into_inner());
        let mut marked = 0;
        for taken in takers.values_mut() {
            if !taken.gone && &taken.taker == taker && taken.taken_at.elapsed() > disconnected {
                taken.gone = true;
                marked += 1;
            }
        }
        marked
    }

    async fn lost(&self, waiting: &[String], worker_gone_after: Duration) -> Vec<String> {
        let Some(registry) = &self.registry else {
            return Vec::new();
        };
        let waiting: HashSet<&str> = waiting.iter().map(String::as_str).collect();
        let within = signed(worker_gone_after);
        let mut takers = self.takers.lock().unwrap_or_else(|e| e.into_inner());
        // Forget the takers of operations no longer waited for. One taken
        // after `waiting` was read is not in it yet, and is kept.
        takers.retain(|operation_id, taken| {
            waiting.contains(operation_id.as_str()) || taken.taken_at.elapsed() < FORGET_AFTER
        });
        // Asked once per worker, however many operations it holds.
        let mut heard: HashMap<ActorTaker, bool> = HashMap::new();
        let lost: Vec<String> = takers
            .iter()
            .filter(|(operation_id, _)| waiting.contains(operation_id.as_str()))
            .filter(|(_, taken)| {
                taken.gone
                    || !*heard.entry(taken.taker.clone()).or_insert_with(|| {
                        let organization_id = organization_of(&taken.taker);
                        registry.heard_from(organization_id, &taken.taker.service_id, None, within)
                            || registry.draining_heard_from(
                                organization_id,
                                &taken.taker.service_id,
                                Some(&taken.taker.registration_id),
                                Some(within),
                            )
                    })
            })
            .map(|(operation_id, _)| operation_id.clone())
            .collect();
        for operation_id in &lost {
            takers.remove(operation_id);
        }
        lost
    }
}

/// `taken`, if any was taken and `poll` is still wanted. Taken for a poll no
/// longer wanted, they are put back, and the poll is handed nothing.
async fn keep_if_wanted(
    ready: &dyn ReadyOperations,
    taken: Vec<Taken>,
    poll: &dyn Poll,
) -> Option<Vec<Taken>> {
    if taken.is_empty() {
        return None;
    }
    if poll.wanted().await {
        return Some(taken);
    }
    ready.put_back(taken).await;
    Some(Vec::new())
}

/// An operation claimed from the database, as a worker is handed it.
fn taken_from_row(row: ReadyOperationRow) -> Taken {
    Taken {
        queued: row.seq.map(|seq| (seq, row.owner_node.clone())),
        organization_id: row.organization_id,
        namespace: row.namespace,
        operation: ActorOperation {
            operation_id: row.operation_id,
            actor_name: row.actor_name,
            key: row.key,
            operation: row.operation,
            payload: row.payload,
            mode: row.mode,
            execution_id: row.execution_id,
            metadata: row.metadata,
            priority: u32::try_from(row.priority).unwrap_or(0),
            attempt: OPERATION_ATTEMPT,
        },
    }
}

/// How often a waiting poll looks again even without being woken, in case the
/// announcement of an offer was missed.
const LOOK_AGAIN_EVERY: Duration = Duration::from_secs(1);

/// How long the record of the operation an actor instance last took is kept
/// once no live worker holds it: far past the time an operation may run (its
/// completion timeout is 5 minutes), so no earlier operation on the instance
/// is still writing when it goes.
const HOLDERS_KEPT_FOR: Duration = Duration::from_secs(3600);

/// A worker not heard from for this long holds no actor operation, for the
/// sweep of those records: well past the time after which its operations
/// are failed (twice its heartbeat timeout).
const HOLDER_WORKER_SILENT_FOR: Duration = Duration::from_secs(600);

/// Records deleted by one statement of that sweep, and statements per sweep.
const HOLDER_BATCH: i64 = 1000;
const HOLDER_BATCHES_PER_SWEEP: usize = 20;

/// How recently an engine must have written which actor workers poll over
/// its connections to count as keeping those records. Engines write them
/// every two seconds.
const CONNECTIONS_RECORDED_WITHIN: Duration = Duration::from_secs(10);

/// How long an engine goes without a heartbeat before the actor worker
/// connections it recorded are removed. They stop counting as soon as it
/// leaves the live set; this only keeps the table from growing.
const CLEAR_CONNECTIONS_OF_ENGINES_STOPPED_FOR: Duration = Duration::from_secs(600);

/// Admitted operations kept in the database, where a poll on any engine
/// claims them.
pub struct DbReadyOperations {
    repository: ActorReadyOperationRepository,
    membership: Arc<dyn Membership>,
    /// Woken when any engine offers an operation.
    offered: Arc<Notify>,
    /// Whether the connections recorded for this engine before it started
    /// have been removed.
    connections_cleared: std::sync::atomic::AtomicBool,
}

impl DbReadyOperations {
    /// Operations on `pool`, the primary database, admitted by this node of
    /// `membership`.
    ///
    /// Deletes what this node offered before it last stopped, since nobody
    /// waits for those any more, and starts following offers made anywhere.
    pub async fn start(pool: PgPool, membership: Arc<dyn Membership>) -> OrcherResult<Arc<Self>> {
        let repository = ActorReadyOperationRepository::new(pool.clone());
        let forgotten = repository
            .forget_owner(membership.this_node().as_str())
            .await?;
        if forgotten > 0 {
            debug!(
                forgotten,
                "Forgot actor operations this node offered before it restarted"
            );
        }
        let offered = Arc::new(Notify::new());
        tokio::spawn(follow_offers(pool, offered.clone()));
        Ok(Arc::new(Self {
            repository,
            membership,
            offered,
            connections_cleared: std::sync::atomic::AtomicBool::new(false),
        }))
    }

    /// Remove at most a batch of the actor worker connections recorded by
    /// engines stopped a while. Returns how many.
    pub async fn forget_connections_of_stopped_engines(&self) -> OrcherResult<u64> {
        self.repository
            .clear_taker_connections_of_stopped_engines(
                CLEAR_CONNECTIONS_OF_ENGINES_STOPPED_FOR.as_secs_f64(),
            )
            .await
    }

    /// Delete the operations offered by nodes that have left the cluster.
    /// Returns how many were deleted.
    pub async fn forget_gone_owners(&self) -> OrcherResult<u64> {
        self.repository.forget_all_but(&self.live_owners()).await
    }

    /// Forget the records of the operation each actor instance last took
    /// whose holder is gone, in batches: see
    /// `ActorReadyOperationRepository::forget_abandoned_holders`. Returns how
    /// many were forgotten.
    pub async fn forget_abandoned_holders(&self) -> OrcherResult<u64> {
        let mut forgotten = 0;
        for _ in 0..HOLDER_BATCHES_PER_SWEEP {
            let batch = self
                .repository
                .forget_abandoned_holders(
                    HOLDERS_KEPT_FOR.as_secs_f64(),
                    HOLDER_WORKER_SILENT_FOR.as_secs_f64(),
                    HOLDER_BATCH,
                )
                .await?;
            forgotten += batch;
            if batch < HOLDER_BATCH as u64 {
                break;
            }
        }
        Ok(forgotten)
    }

    /// The nodes whose offers may be handed out: the live ones, and this one,
    /// which is waiting on its own whether or not it has been seen yet.
    fn live_owners(&self) -> Vec<String> {
        let this = self.membership.this_node();
        let mut live: Vec<String> = self
            .membership
            .live_nodes()
            .into_iter()
            .map(|node| node.as_str().to_string())
            .collect();
        if !live.iter().any(|node| node == this.as_str()) {
            live.push(this.as_str().to_string());
        }
        live
    }
}

#[async_trait]
impl ReadyOperations for DbReadyOperations {
    fn new_operation_id(&self) -> String {
        format!(
            "{}.{}",
            self.membership.this_node().as_str(),
            Uuid::new_v4()
        )
    }

    async fn offer(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        operation: ActorOperation,
    ) -> OrcherResult<()> {
        self.repository
            .offer(&ReadyOperationRow {
                operation_id: operation.operation_id,
                owner_node: self.membership.this_node().as_str().to_string(),
                organization_id,
                namespace: namespace.to_string(),
                actor_name: operation.actor_name,
                operation: operation.operation,
                key: operation.key,
                payload: operation.payload,
                mode: operation.mode,
                execution_id: operation.execution_id,
                metadata: operation.metadata,
                priority: i32::try_from(operation.priority).unwrap_or(i32::MAX),
                seq: None,
            })
            .await
    }

    async fn take(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        handlers: &Handlers,
        max: usize,
        timeout: Duration,
        poll: &dyn Poll,
    ) -> OrcherResult<Vec<Taken>> {
        let handlers: Vec<(String, String)> = handlers.iter().cloned().collect();
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let offered = self.offered.notified();
            tokio::pin!(offered);
            offered.as_mut().enable();
            if !poll.wanted().await {
                return Ok(Vec::new());
            }
            // A worker that handles nothing can be handed nothing; it waits
            // as a poll does.
            let claimed = if handlers.is_empty() {
                Vec::new()
            } else {
                self.repository
                    .claim_for(
                        organization_id,
                        namespace,
                        &handlers,
                        &self.live_owners(),
                        max as i64,
                        &TakenBy {
                            service_id: poll.service_id().to_string(),
                            node: self.membership.this_node().as_str().to_string(),
                            registration_id: poll.registration_id().to_string(),
                        },
                    )
                    .await?
            };
            let taken = claimed.into_iter().map(taken_from_row).collect();
            if let Some(taken) = keep_if_wanted(self, taken, poll).await {
                return Ok(taken);
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Ok(Vec::new());
            }
            tokio::select! {
                _ = &mut offered => {}
                _ = poll.abandoned() => return Ok(Vec::new()),
                _ = tokio::time::sleep_until(deadline.min(now + LOOK_AGAIN_EVERY)) => {}
            }
        }
    }

    async fn put_back(&self, taken: Vec<Taken>) {
        if taken.is_empty() {
            return;
        }
        let this_node = self.membership.this_node().as_str().to_string();
        let rows: Vec<ReadyOperationRow> = taken
            .into_iter()
            .map(|taken| {
                let (seq, owner_node) = taken
                    .queued
                    .map(|(seq, owner)| (Some(seq), owner))
                    .unwrap_or_else(|| (None, this_node.clone()));
                let operation = taken.operation;
                ReadyOperationRow {
                    operation_id: operation.operation_id,
                    owner_node,
                    organization_id: taken.organization_id,
                    namespace: taken.namespace,
                    actor_name: operation.actor_name,
                    operation: operation.operation,
                    key: operation.key,
                    payload: operation.payload,
                    mode: operation.mode,
                    execution_id: operation.execution_id,
                    metadata: operation.metadata,
                    priority: i32::try_from(operation.priority).unwrap_or(i32::MAX),
                    seq,
                }
            })
            .collect();
        if let Err(e) = self.repository.put_back(&rows).await {
            // Their invokers fail at the completion timeout, as for an
            // operation a worker took and never completed.
            warn!(
                count = rows.len(),
                error = %e,
                "Could not put back actor operations no worker was handed"
            );
        }
    }

    async fn wake_polls(&self) {
        // Every engine's polls, this one's among them, through the feed.
        if let Err(e) = self.repository.wake_polls().await {
            warn!(error = %e, "Could not wake other engines' actor polls");
            self.offered.notify_waiters();
        }
    }

    async fn record_connections(
        &self,
        written: &[ActorTaker],
        closed: &[ActorTaker],
    ) -> OrcherResult<()> {
        use std::sync::atomic::Ordering;
        let key = |t: &ActorTaker| {
            (
                t.organization_id,
                t.service_id.clone(),
                t.registration_id.clone(),
            )
        };
        let written: Vec<_> = written.iter().map(key).collect();
        let closed: Vec<_> = closed.iter().map(key).collect();
        let clear = !self.connections_cleared.load(Ordering::Acquire);
        self.repository
            .record_taker_connections(
                self.membership.this_node().as_str(),
                &written,
                &closed,
                clear,
            )
            .await?;
        if clear {
            self.connections_cleared.store(true, Ordering::Release);
        }
        Ok(())
    }

    async fn mark_gone(&self, taker: &ActorTaker, disconnected: Duration, quiet: Duration) -> u64 {
        match self
            .repository
            .mark_gone(
                self.membership.this_node().as_str(),
                taker.organization_id,
                &taker.service_id,
                &taker.registration_id,
                disconnected.as_secs_f64(),
                quiet.as_secs_f64(),
                &self.live_owners(),
                CONNECTIONS_RECORDED_WITHIN.as_secs_f64(),
            )
            .await
        {
            Ok(marked) => marked,
            Err(e) => {
                warn!(
                    service_id = %taker.service_id,
                    error = %e,
                    "Could not record a gone worker's actor operations; its heartbeats will"
                );
                0
            }
        }
    }

    async fn lost(&self, waiting: &[String], worker_gone_after: Duration) -> Vec<String> {
        let live = self.live_owners();
        match self
            .repository
            .lost(
                self.membership.this_node().as_str(),
                waiting,
                &live,
                worker_gone_after.as_secs_f64(),
            )
            .await
        {
            Ok(lost) => lost,
            Err(e) => {
                warn!(error = %e, "Could not tell which actor operations' takers are gone");
                Vec::new()
            }
        }
    }

    async fn withdraw(&self, operation_id: &str) -> bool {
        match self.repository.withdraw(operation_id).await {
            Ok(withdrawn) => withdrawn,
            Err(e) => {
                // Its owner is this node, so the next restart deletes it;
                // until then a worker that claims it is answered "not found".
                warn!(operation_id, error = %e, "Could not withdraw an actor operation");
                false
            }
        }
    }
}

/// Wake `offered`'s waiters whenever any engine offers an operation. Runs
/// until the process ends, reconnecting if the connection drops; on
/// reconnecting it wakes them anyway, since an offer may have been missed.
async fn follow_offers(pool: PgPool, offered: Arc<Notify>) {
    loop {
        let mut listener = match orcher_storage::notifications::listen_on(&pool).await {
            Ok(listener) => listener,
            Err(e) => {
                warn!(error = %e, "Cannot follow actor operation offers; retrying");
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }
        };
        if let Err(e) = listener.listen(ACTOR_READY_CHANNEL).await {
            warn!(error = %e, "Cannot follow actor operation offers; retrying");
            tokio::time::sleep(Duration::from_secs(5)).await;
            continue;
        }
        offered.notify_waiters();
        loop {
            match listener.recv().await {
                Ok(_) => offered.notify_waiters(),
                Err(e) => {
                    warn!(error = %e, "Lost the actor operation offers feed; reconnecting");
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_operation_id_names_the_node_that_admitted_it() {
        let id = format!("10.0.0.7:50051.{}", Uuid::new_v4());
        assert_eq!(owner_of_operation(&id), Some(NodeId::new("10.0.0.7:50051")));
        assert_eq!(owner_of_operation(&Uuid::new_v4().to_string()), None);
        assert_eq!(owner_of_operation("node.not-a-uuid"), None);
        assert_eq!(owner_of_operation(&format!(".{}", Uuid::new_v4())), None);
    }

    /// A poll for a worker's registration.
    struct PollFor {
        service_id: String,
        registration_id: String,
    }

    #[async_trait]
    impl Poll for PollFor {
        async fn abandoned(&self) {
            std::future::pending::<()>().await
        }

        async fn wanted(&self) -> bool {
            true
        }

        fn service_id(&self) -> &str {
            &self.service_id
        }

        fn registration_id(&self) -> &str {
            &self.registration_id
        }
    }

    /// One engine alone, with `worker` registered and handed `cart.add`
    /// operation `op-1`: the queue, the registry, the worker as a taker.
    async fn one_operation_taken(
        worker: &str,
    ) -> (InMemoryReadyOperations, Arc<ServiceRegistry>, ActorTaker) {
        one_operation_taken_by(worker, None).await
    }

    async fn one_operation_taken_by(
        worker: &str,
        interval: Option<Duration>,
    ) -> (InMemoryReadyOperations, Arc<ServiceRegistry>, ActorTaker) {
        use crate::actor::service_registry::{HandlerInfo, ServiceInfo};
        use orcher_common::types::time::Timestamptz;
        use orcher_proto::orcher::v1::{OperationMode, WorkerStatus};
        let registry = Arc::new(ServiceRegistry::new());
        let registration_id = registry
            .register(ServiceInfo {
                service_id: worker.to_string(),
                organization_id: None,
                namespace: "default".to_string(),
                endpoint: String::new(),
                handlers: vec![HandlerInfo {
                    actor_name: "cart".to_string(),
                    operation: "add".to_string(),
                    mode: OperationMode::Exclusive,
                    metadata: Default::default(),
                }],
                status: WorkerStatus::Healthy as i32,
                registered_at: Timestamptz::now(),
                last_heartbeat: Timestamptz::now(),
                metadata: Default::default(),
                metrics: None,
                heartbeat_interval: interval,
            })
            .await
            .unwrap();
        let ready = InMemoryReadyOperations::new().with_registry(registry.clone());
        ready
            .offer(
                None,
                "default",
                ActorOperation {
                    operation_id: "op-1".to_string(),
                    actor_name: "cart".to_string(),
                    operation: "add".to_string(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let handlers: Handlers = [("cart".to_string(), "add".to_string())].into();
        let poll = PollFor {
            service_id: worker.to_string(),
            registration_id: registration_id.clone(),
        };
        let taken = ready
            .take(None, "default", &handlers, 1, Duration::from_secs(1), &poll)
            .await
            .unwrap();
        assert_eq!(taken.len(), 1);
        let taker = ActorTaker {
            organization_id: Uuid::nil(),
            service_id: worker.to_string(),
            registration_id,
        };
        (ready, registry, taker)
    }

    const QUIET: Duration = Duration::from_millis(50);

    /// One engine alone: an operation handed to a worker whose connections
    /// closed and that has gone quiet is reported lost once, so its key
    /// moves on rather than at the completion timeout.
    #[tokio::test]
    async fn one_engine_reports_a_gone_workers_operation_lost() {
        let (ready, _registry, taker) = one_operation_taken("w1").await;
        let waiting = vec!["op-1".to_string()];
        assert_eq!(
            ready.mark_gone(&taker, Duration::ZERO, QUIET).await,
            0,
            "heard from just now"
        );
        tokio::time::sleep(2 * QUIET).await;
        assert_eq!(ready.mark_gone(&taker, Duration::ZERO, QUIET).await, 1);
        assert_eq!(ready.lost(&waiting, Duration::from_secs(60)).await, waiting);
        assert!(
            ready
                .lost(&waiting, Duration::from_secs(60))
                .await
                .is_empty(),
            "reported once"
        );
    }

    /// One engine alone: an operation whose worker stopped heartbeating is
    /// reported lost; one whose worker heartbeats is not.
    #[tokio::test]
    async fn one_engine_reports_lost_only_what_a_silent_worker_holds() {
        let (ready, registry, _taker) = one_operation_taken("w1").await;
        let waiting = vec!["op-1".to_string()];
        assert!(
            ready.lost(&waiting, QUIET).await.is_empty(),
            "heard from just now"
        );
        tokio::time::sleep(2 * QUIET).await;
        assert!(registry.heartbeat("w1", 1, None).await.unwrap());
        assert!(
            ready.lost(&waiting, QUIET).await.is_empty(),
            "it heartbeated"
        );
        tokio::time::sleep(2 * QUIET).await;
        assert_eq!(ready.lost(&waiting, QUIET).await, waiting);
    }

    /// One engine alone: a worker that ended its registration to stop is
    /// still heard from while it finishes what it holds, and what it holds
    /// is not lost until it goes quiet.
    #[tokio::test]
    async fn one_engine_waits_for_a_stopping_worker_to_finish() {
        let (ready, registry, taker) = one_operation_taken("w1").await;
        let waiting = vec!["op-1".to_string()];
        assert!(registry
            .end_registration(None, "default", "w1", &taker.registration_id, true)
            .await
            .unwrap());
        tokio::time::sleep(2 * QUIET).await;
        assert!(
            registry.heartbeat("w1", 1, None).await.unwrap(),
            "a stopping worker is not asked to register again"
        );
        assert_eq!(
            ready.mark_gone(&taker, Duration::ZERO, QUIET).await,
            0,
            "it is stopping"
        );
        assert!(
            ready.lost(&waiting, QUIET).await.is_empty(),
            "it heartbeated"
        );
        tokio::time::sleep(2 * QUIET).await;
        assert_eq!(ready.lost(&waiting, QUIET).await, waiting);
    }

    /// One engine alone: who took an operation missing from what the router
    /// waits for is kept for a while, since it may have been taken after the
    /// router listed them.
    #[tokio::test]
    async fn one_engine_keeps_a_just_taken_operation_missing_from_the_list() {
        let (ready, _registry, _taker) = one_operation_taken("w1").await;
        tokio::time::sleep(2 * QUIET).await;
        assert!(ready.lost(&[], QUIET).await.is_empty(), "not waited for");
        assert_eq!(
            ready.lost(&["op-1".to_string()], QUIET).await,
            vec!["op-1".to_string()],
            "kept, and lost once its worker went quiet"
        );
    }

    /// One engine alone: a taker missing from what the router waits for, and
    /// old enough to have been in that list, is forgotten.
    #[tokio::test]
    async fn one_engine_forgets_an_old_taker_no_longer_waited_for() {
        let (ready, _registry, _taker) = one_operation_taken("w1").await;
        tokio::time::sleep(2 * QUIET).await;
        for taken in ready
            .takers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values_mut()
        {
            taken.taken_at = std::time::Instant::now() - 2 * FORGET_AFTER;
        }
        assert!(ready.lost(&[], QUIET).await.is_empty());
        assert!(
            ready.lost(&["op-1".to_string()], QUIET).await.is_empty(),
            "forgotten"
        );
    }

    /// Operations kept in memory are taken highest priority first, oldest
    /// first within one, and one take in N takes the oldest whatever its
    /// priority.
    #[tokio::test]
    async fn in_memory_operations_are_taken_by_priority_with_a_guard() {
        use orcher_storage::repositories::starvation::OLDEST_FIRST_EVERY;
        let ready = InMemoryReadyOperations::new();
        let handlers: Handlers = [("cart".to_string(), "add".to_string())].into();
        let operation = |id: &str, priority: u32| ActorOperation {
            operation_id: id.to_string(),
            actor_name: "cart".to_string(),
            operation: "add".to_string(),
            priority,
            ..Default::default()
        };
        ready
            .offer(None, "default", operation("low", 0))
            .await
            .unwrap();
        for i in 0..2 * OLDEST_FIRST_EVERY {
            ready
                .offer(None, "default", operation(&format!("high-{i}"), 5))
                .await
                .unwrap();
        }
        let mut taken = Vec::new();
        for _ in 0..OLDEST_FIRST_EVERY {
            let [operation] = ready
                .take(
                    None,
                    "default",
                    &handlers,
                    1,
                    Duration::from_millis(10),
                    &UntilTimeout,
                )
                .await
                .unwrap()
                .try_into()
                .expect("one operation");
            taken.push(operation.operation.operation_id);
        }
        assert_eq!(taken[0], "high-0", "not the highest, oldest first");
        assert_eq!(taken[1], "high-1");
        assert_eq!(taken[OLDEST_FIRST_EVERY as usize - 1], "low");
    }

    /// A worker whose connections closed stays listed until the quiet time
    /// of the slowest interval a worker may name has passed, since one with
    /// a long interval is asked about for that long; a quick one is marked
    /// gone once its own, shorter, quiet time has passed.
    #[tokio::test]
    async fn a_disconnected_worker_is_asked_about_for_its_own_quiet_time() {
        let (ready, _registry, taker) =
            one_operation_taken_by("w", Some(Duration::from_secs(60))).await;
        let router = crate::actor::ActorRouter::new().with_ready_operations(Arc::new(ready));
        let polls = router.poll_connections();
        polls.enable();
        let peer = std::net::SocketAddr::from(([127, 0, 0, 1], 4000));
        polls.seen(peer, &taker);
        polls.connection_closed(peer);
        tokio::time::sleep(4 * QUIET).await;
        assert_eq!(
            router
                .mark_gone_workers(Duration::from_millis(4), QUIET)
                .await,
            0,
            "heard from within its own quiet time"
        );
        assert!(
            polls
                .gone(Duration::ZERO, Duration::MAX)
                .iter()
                .any(|(listed, _)| listed == &taker),
            "still listed, to be asked about again"
        );
    }

    /// A live worker heartbeating every second, whose connection closed and
    /// whose next heartbeats need 3 s to get through elsewhere (real times).
    #[tokio::test]
    async fn a_quick_worker_reconnecting_within_seconds_is_not_marked_gone() {
        for secs in [None, Some(1)] {
            let (ready, _registry, taker) =
                one_operation_taken_by("w", secs.map(Duration::from_secs)).await;
            tokio::time::sleep(Duration::from_secs(3)).await;
            let marked = ready
                .mark_gone(&taker, Duration::from_secs(2), Duration::from_secs(25))
                .await;
            assert_eq!(marked, 0, "interval {secs:?}");
        }
    }
}
