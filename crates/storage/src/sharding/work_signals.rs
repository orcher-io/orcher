//! Which databases have new work, so a poll reads only those (#251).
//!
//! A poll for a queue reads every database it claims from, and before this it
//! did so on every look: when woken by new work, and every 200 ms while idle.
//! New work is on one database, so the other reads found nothing, and with
//! four databases most of a poll's statements were empty. And a wake reached
//! only the polls of the engine that made the work ready: work another engine
//! wrote was found by the next timed look.
//!
//! Here each engine keeps, for each queue, which databases may have work for
//! it. A database is marked when work is made ready there, and cleared only by
//! a read of it that found nothing; a poll reads only the marked databases.
//! Every database is marked when a queue is first polled, and every
//! [`WorkSignals::full_look_every`] a poll reads them all anyway, so a mark
//! that never came costs that long at most, never a stall.
//!
//! # Between engines
//!
//! Work an engine makes ready on a database it claims from is marked in its
//! own memory: its own polls are the ones that claim it. Work made ready on a
//! database another engine claims from is announced on that database with
//! `NOTIFY` on [`WORK_CHANNEL`], and every engine `LISTEN`s on each database.
//!
//! A transaction that notifies takes a lock held across the whole database
//! when it commits, so notifying commits run one at a time. So the
//! announcement is never part of the work's own transaction: announcements
//! are gathered for a few milliseconds ([`COALESCE`]) and sent in one short
//! statement per database, each queue named once. Their number is capped per
//! engine by the queues it signals, whatever the commit rate.
//!
//! An announcement is a hint. One that is lost, or sent while a listener was
//! reconnecting, is covered by the full look; a listener that connects marks
//! every database it listens on, for the announcements it may have missed.

use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::sync::Notify;
use tracing::{debug, warn};
use uuid::Uuid;

use super::claim_scope::ClaimScope;
use super::pool_routing::ShardPoolResolver;

/// The channel work is announced on, on each database.
pub const WORK_CHANNEL: &str = "orcher_work";

/// How long announcements are gathered before they are sent.
pub const COALESCE: Duration = Duration::from_millis(5);

/// How often a poll reads every database it claims from, marked or not.
pub const DEFAULT_FULL_LOOK_EVERY: Duration = Duration::from_secs(1);

/// The databases a mask can tell apart. With more, every database counts as
/// marked: polls read them all, as before.
pub const MAX_DATABASES: usize = 64;

/// How long a listener waits before connecting again after losing its
/// connection.
const RECONNECT_PAUSE: Duration = Duration::from_secs(1);

/// What kind of work, and for whom.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum WorkKey {
    /// Runs ready to be claimed from a workflow queue.
    Runs {
        /// The queue's namespace.
        namespace: String,
        /// The queue.
        task_queue: String,
    },
    /// Rows ready to be claimed from a database's outbox.
    Outbox,
    /// The run `execution_id` has ended for good: a client waiting on its
    /// result on another engine is answered now, not at its next look
    /// (#280). Heard through [`WorkSignals::on_run_ended`], not as a mark.
    RunEnded {
        /// The run that ended.
        execution_id: String,
    },
    /// Activation `activation` of the run `execution_id` was completed on an
    /// engine that held no permit for it: the engine that handed it out, and
    /// holds the worker's permit, returns it now. Heard through
    /// [`WorkSignals::on_permit_returned`], not as a mark.
    PermitReturned {
        /// The run whose activation was completed.
        execution_id: String,
        /// Which of its activations.
        activation: i64,
    },
}

impl WorkKey {
    /// Runs ready on `task_queue` in `namespace`.
    pub fn runs(namespace: &str, task_queue: &str) -> Self {
        Self::Runs {
            namespace: namespace.to_string(),
            task_queue: task_queue.to_string(),
        }
    }
}

/// An announcement as it is sent: the engine that sent it, so that engine
/// skips its own, and the work.
#[derive(Serialize, Deserialize)]
struct Announcement {
    from: Uuid,
    key: WorkKey,
    /// The shard of the runs made ready, when the announcement is for one
    /// run: an engine that does not own it relays a waiting poll to the one
    /// that does (#283). Left out of announcements of no one run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    shard: Option<i32>,
    /// The organization of the runs made ready, when the announcement is for
    /// one run: `Some(None)` for a run of no organization. Only a poll of
    /// that organization is relayed for it, whose claim can take the run.
    /// Left out (`None`) where it is not known, by older engines among them:
    /// a poll of any organization may be relayed.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    organization: Option<Option<Uuid>>,
}

/// A field that is present, its value `null` or not: `Some`. Absent, serde's
/// default leaves it `None`.
fn present<'de, D>(deserializer: D) -> Result<Option<Option<Uuid>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<Uuid>::deserialize(deserializer).map(Some)
}

/// An announcement waiting to be sent: the work, and for one run its shard
/// and organization (see [`Announcement`]).
type OutgoingKey = (WorkKey, Option<i32>, Option<Option<Uuid>>);

/// What an engine does when it hears that runs are ready for a queue on a
/// shard it does not own: see [`WorkSignals::on_runs_elsewhere`]. Called
/// with the queue's namespace, the queue, the shard and the runs'
/// organization (`Some(None)` for none; `None` when not known).
pub type RunsElsewhereHook = Arc<dyn Fn(&str, &str, i32, Option<Option<Uuid>>) + Send + Sync>;

/// One queue's marks, and the polls waiting on it.
///
/// Marks are kept per kind of poll ([`PollClass`]): polls of one queue can
/// differ in which runs they may take (their organization, release, step-id
/// scheme, the worker process holding a run for itself), so one finding
/// nothing on a database does not show it has nothing for another.
#[derive(Debug)]
pub struct Waiting {
    classes: Mutex<HashMap<PollClass, ClassMarks>>,
    notify: Notify,
}

#[derive(Debug)]
struct ClassMarks {
    marked: u64,
    last_full_look: Instant,
    last_read: Instant,
}

/// Which runs a poll may take, as a key: polls with the same class read and
/// clear the same marks. See [`PollClass::of`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PollClass(u64);

impl PollClass {
    /// The class of a poll whose eligibility is `parts`.
    pub fn of(parts: &impl Hash) -> Self {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        parts.hash(&mut hasher);
        Self(hasher.finish())
    }
}

/// How long a class nobody reads is kept: its worker process has gone.
const CLASS_IDLE: Duration = Duration::from_secs(300);

impl Waiting {
    fn new() -> Self {
        Self {
            classes: Mutex::new(HashMap::new()),
            notify: Notify::new(),
        }
    }

    fn mark(&self, mask: u64) {
        for marks in self.classes.lock().expect("work signals lock").values_mut() {
            marks.marked |= mask;
        }
        self.notify.notify_waiters();
    }

    fn mark_class(&self, class: PollClass, mask: u64) {
        if let Some(marks) = self
            .classes
            .lock()
            .expect("work signals lock")
            .get_mut(&class)
        {
            marks.marked |= mask;
        }
        self.notify.notify_waiters();
    }

    /// Resolves when a database is marked for this queue. Like
    /// [`Notify::notified`], it hears only marks made after it is enabled.
    pub fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
    }

    /// Take the marks a poll of `class` reads now: those of `wanted` that are
    /// marked, or all of `wanted` when a full look is due.
    fn take(&self, class: PollClass, wanted: u64, full_look_every: Duration) -> u64 {
        let now = Instant::now();
        let mut classes = self.classes.lock().expect("work signals lock");
        classes.retain(|c, marks| *c == class || now.duration_since(marks.last_read) < CLASS_IDLE);
        // Nothing is known of a class first seen: every database may have
        // work for it.
        let marks = classes.entry(class).or_insert(ClassMarks {
            marked: u64::MAX,
            last_full_look: now,
            last_read: now,
        });
        marks.last_read = now;
        let taken = if now.duration_since(marks.last_full_look) >= full_look_every {
            marks.last_full_look = now;
            wanted
        } else {
            marks.marked & wanted
        };
        marks.marked &= !taken;
        taken
    }
}

fn bit(database: usize) -> u64 {
    if database >= MAX_DATABASES {
        u64::MAX
    } else {
        1u64 << database
    }
}

/// Announcements waiting to be sent to one database.
#[derive(Default)]
struct Outgoing {
    keys: Mutex<HashSet<OutgoingKey>>,
    ready: Notify,
}

/// Which databases have new work, for each queue this engine polls, and the
/// announcements to and from the other engines. See the module docs.
pub struct WorkSignals {
    instance: Uuid,
    /// Every database, in the resolver's order, which is the order their
    /// marks are kept in.
    resolver: Option<Arc<dyn ShardPoolResolver>>,
    single: Option<PgPool>,
    scope: OnceLock<Arc<dyn ClaimScope>>,
    queues: DashMap<WorkKey, Arc<Waiting>>,
    outgoing: Vec<Outgoing>,
    full_look_every: Duration,
    runs_elsewhere: OnceLock<RunsElsewhereHook>,
    run_ended: OnceLock<RunEndedHook>,
    permit_returned: OnceLock<PermitReturnedHook>,
}

/// What an engine does when it hears that an activation it may have handed
/// out was completed elsewhere: see [`WorkSignals::on_permit_returned`].
pub type PermitReturnedHook = Arc<dyn Fn(&str, i64) + Send + Sync>;

/// What an engine does when it hears that a run another engine ended has
/// ended: see [`WorkSignals::on_run_ended`].
pub type RunEndedHook = Arc<dyn Fn(&str) + Send + Sync>;

impl std::fmt::Debug for WorkSignals {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkSignals")
            .field("instance", &self.instance)
            .field("databases", &self.database_count())
            .field("queues", &self.queues.len())
            .finish()
    }
}

impl WorkSignals {
    /// Marks for the databases `resolver` routes to, in its order.
    pub fn new(resolver: Arc<dyn ShardPoolResolver>, full_look_every: Duration) -> Self {
        let count = resolver.all_pools().len();
        Self::build(Some(resolver), None, count, full_look_every)
    }

    /// Marks for a deployment with one database.
    pub fn single(pool: PgPool, full_look_every: Duration) -> Self {
        Self::build(None, Some(pool), 1, full_look_every)
    }

    fn build(
        resolver: Option<Arc<dyn ShardPoolResolver>>,
        single: Option<PgPool>,
        count: usize,
        full_look_every: Duration,
    ) -> Self {
        Self {
            instance: Uuid::new_v4(),
            resolver,
            single,
            scope: OnceLock::new(),
            queues: DashMap::new(),
            outgoing: (0..count).map(|_| Outgoing::default()).collect(),
            full_look_every,
            runs_elsewhere: OnceLock::new(),
            run_ended: OnceLock::new(),
            permit_returned: OnceLock::new(),
        }
    }

    /// The shards this engine claims from, so work on a database it claims
    /// from is marked here and work elsewhere is announced. Without it every
    /// database counts as one this engine claims from, as in a single-engine
    /// deployment, and nothing is announced.
    pub fn set_claim_scope(&self, scope: Arc<dyn ClaimScope>) {
        let _ = self.scope.set(scope);
    }

    /// How often a poll reads every database, marked or not.
    pub fn full_look_every(&self) -> Duration {
        self.full_look_every
    }

    fn pools(&self) -> Vec<&PgPool> {
        match (&self.resolver, &self.single) {
            (Some(resolver), _) => resolver.all_pools(),
            (None, Some(pool)) => vec![pool],
            (None, None) => Vec::new(),
        }
    }

    /// How many databases the marks are kept for.
    pub fn database_count(&self) -> usize {
        self.outgoing.len()
    }

    /// The position of `pool` among the databases, if it is one of them.
    pub fn database_of(&self, pool: &PgPool) -> Option<usize> {
        if self.resolver.is_none() {
            return Some(0);
        }
        self.pools().iter().position(|p| std::ptr::eq(*p, pool))
    }

    /// The database a run is on, by its routing id.
    pub fn database_of_run(&self, routing_id: Uuid) -> usize {
        match &self.resolver {
            Some(resolver) => {
                let pool = resolver.pool_for_workflow(None, routing_id);
                self.database_of(pool).unwrap_or(0)
            }
            None => 0,
        }
    }

    /// The databases this engine claims from, as a mask; every one when that
    /// is not known.
    fn claimed_here(&self) -> u64 {
        let (Some(scope), Some(resolver)) = (self.scope.get(), &self.resolver) else {
            return u64::MAX;
        };
        let ranges = scope.owned_ranges();
        if ranges.is_empty() {
            return u64::MAX;
        }
        let all = resolver.all_pools();
        resolver
            .pools_for_ranges(&ranges)
            .into_iter()
            .filter_map(|pool| all.iter().position(|p| std::ptr::eq(*p, pool)))
            .fold(0, |mask, i| mask | bit(i))
    }

    /// One queue's marks.
    pub fn waiting(&self, key: &WorkKey) -> Arc<Waiting> {
        if let Some(waiting) = self.queues.get(key) {
            return waiting.clone();
        }
        self.queues
            .entry(key.clone())
            .or_insert_with(|| Arc::new(Waiting::new()))
            .clone()
    }

    /// Work for `key` is ready on `database`: mark it here, and announce it
    /// to the other engines unless this engine claims from that database.
    pub fn signal(&self, database: usize, key: WorkKey) {
        if let Some(waiting) = self.queues.get(&key) {
            waiting.mark(bit(database));
        }
        if self.claimed_here() & bit(database) != 0 {
            return;
        }
        if let Some(outgoing) = self.outgoing.get(database) {
            outgoing
                .keys
                .lock()
                .expect("work signals lock")
                .insert((key, None, None));
            outgoing.ready.notify_one();
        }
    }

    /// The run routed by `routing_id`, of `organization_id`, is ready for
    /// `key`'s queue: mark its database here, and announce it, with its shard
    /// and organization, unless this engine claims from its database, owns
    /// its shard and has a poll of the queue for that organization waiting
    /// (`polled_here`). An engine that hears of it on a shard it does
    /// not own relays a waiting poll to the owner
    /// ([`Self::on_runs_elsewhere`], #283).
    pub fn run_ready(
        &self,
        routing_id: Uuid,
        key: WorkKey,
        organization_id: Option<Uuid>,
        polled_here: bool,
    ) {
        self.run_ready_of(routing_id, key, Some(organization_id), polled_here);
    }

    /// As [`Self::run_ready`], for a run whose organization may not be known
    /// (`None`): announced without one, as [`Self::signal`] announces.
    pub fn run_ready_of(
        &self,
        routing_id: Uuid,
        key: WorkKey,
        organization: Option<Option<Uuid>>,
        polled_here: bool,
    ) {
        let database = self.database_of_run(routing_id);
        let shard = self.resolver.as_ref().map(|r| r.shard_of(routing_id));
        if let Some(waiting) = self.queues.get(&key) {
            waiting.mark(bit(database));
        }
        let owned_here = self.claimed_here() & bit(database) != 0
            && shard.is_none_or(|shard| self.owns_shard(shard) != Some(false));
        if owned_here && polled_here {
            return;
        }
        if let Some(outgoing) = self.outgoing.get(database) {
            outgoing
                .keys
                .lock()
                .expect("work signals lock")
                .insert((key, shard, organization));
            outgoing.ready.notify_one();
        }
    }

    /// Whether this engine owns `shard`; `None` when that is not known.
    fn owns_shard(&self, shard: i32) -> Option<bool> {
        let ranges = self.scope.get()?.owned_ranges();
        if ranges.is_empty() {
            return None;
        }
        Some(ranges.iter().any(|(lo, hi)| (*lo..=*hi).contains(&shard)))
    }

    /// Call `hook` with the queue and the shard each time another engine
    /// says runs are ready on a shard this one does not own. Set once; a
    /// second hook is ignored.
    pub fn on_runs_elsewhere(&self, hook: RunsElsewhereHook) {
        let _ = self.runs_elsewhere.set(hook);
    }

    /// The run `execution_id`, routed by `routing_id` when it has one, has
    /// ended for good: tell the other engines, whose clients may be waiting
    /// on its result (#280). Announced on the run's database, which every
    /// engine listens on, whichever databases this one claims from; a client
    /// here is answered by the caller.
    pub fn run_ended(&self, routing_id: Option<Uuid>, execution_id: &str) {
        let database = routing_id.map_or(0, |id| self.database_of_run(id));
        if let Some(outgoing) = self.outgoing.get(database) {
            outgoing.keys.lock().expect("work signals lock").insert((
                WorkKey::RunEnded {
                    execution_id: execution_id.to_string(),
                },
                None,
                None,
            ));
            outgoing.ready.notify_one();
        }
    }

    /// Call `hook` with the execution id of each run another engine says has
    /// ended ([`Self::run_ended`]). Set once; a second hook is ignored.
    pub fn on_run_ended(&self, hook: RunEndedHook) {
        let _ = self.run_ended.set(hook);
    }

    /// Activation `activation` of the run `execution_id`, routed by
    /// `routing_id` when it has one, was completed here, and this engine
    /// holds no permit for it: tell the other engines, one of which handed it
    /// out and holds the worker's permit. Whichever path claimed the run, the
    /// permit goes back to the engine that took it, as soon as the activation
    /// is completed rather than when its claim expires.
    pub fn permit_returned(&self, routing_id: Option<Uuid>, execution_id: &str, activation: i64) {
        let database = routing_id.map_or(0, |id| self.database_of_run(id));
        if let Some(outgoing) = self.outgoing.get(database) {
            outgoing.keys.lock().expect("work signals lock").insert((
                WorkKey::PermitReturned {
                    execution_id: execution_id.to_string(),
                    activation,
                },
                None,
                None,
            ));
            outgoing.ready.notify_one();
        }
    }

    /// Call `hook` with the run and activation of each permit another engine
    /// says to return ([`Self::permit_returned`]). Set once; a second hook is
    /// ignored.
    pub fn on_permit_returned(&self, hook: PermitReturnedHook) {
        let _ = self.permit_returned.set(hook);
    }

    /// Work for `key` may be ready on any database: mark them all here, and
    /// announce it on every database another engine claims from. For a
    /// signal that does not say where the work is.
    pub fn signal_anywhere(&self, key: WorkKey) {
        self.mark_all(&key);
        let claimed_here = self.claimed_here();
        for (database, outgoing) in self.outgoing.iter().enumerate() {
            if claimed_here & bit(database) == 0 {
                outgoing
                    .keys
                    .lock()
                    .expect("work signals lock")
                    .insert((key.clone(), None, None));
                outgoing.ready.notify_one();
            }
        }
    }

    /// Work for `key` may be ready on any database: mark them all here. For
    /// a wake that does not say where the work is.
    pub fn mark_all(&self, key: &WorkKey) {
        if let Some(waiting) = self.queues.get(key) {
            waiting.mark(u64::MAX);
        }
    }

    fn mark_database_everywhere(&self, database: usize) {
        for waiting in self.queues.iter() {
            waiting.mark(bit(database));
        }
    }

    /// The databases among `pools` a poll of `class` for `key` reads now:
    /// the marked ones, or all of them on a full look. Their marks are taken
    /// off; hand each read's outcome to the [`Read`], which puts back the
    /// mark of any database not found empty.
    pub fn read<'p>(&self, key: &WorkKey, class: PollClass, pools: Vec<&'p PgPool>) -> Read<'p> {
        let waiting = self.waiting(key);
        // A database another engine claims from is read only by a sweep,
        // which is there for when that engine has stopped claiming: it is
        // read whenever a sweep reads it, marked or not.
        let claimed_here = self.claimed_here();
        let indexed: Vec<(&'p PgPool, Option<usize>)> = pools
            .into_iter()
            .map(|pool| {
                let database = self
                    .database_of(pool)
                    .filter(|d| *d < MAX_DATABASES && claimed_here & bit(*d) != 0);
                (pool, database)
            })
            .collect();
        let wanted = indexed
            .iter()
            .filter_map(|(_, database)| database.map(bit))
            .fold(0, |mask, b| mask | b);
        let taken = waiting.take(class, wanted, self.full_look_every);
        let chosen = indexed
            .into_iter()
            // One whose marks are not kept here is always read.
            .filter(|(_, database)| database.is_none_or(|d| taken & bit(d) != 0))
            .collect();
        Read {
            waiting: Some((waiting, class)),
            pools: chosen,
            empty: 0,
            taken,
        }
    }

    /// Whether a reader of `class` reads `database` for `key` now: when it
    /// is marked, or on a full look. Its mark is taken off; the returned
    /// [`DatabaseRead`] puts it back unless told the read found nothing. For
    /// a reader of one database, such as that database's outbox processor.
    pub fn read_database(&self, key: &WorkKey, class: PollClass, database: usize) -> DatabaseRead {
        let waiting = self.waiting(key);
        // As in [`Self::read`]: a database another engine claims from is
        // read only by a sweep, whenever the sweep reads it.
        if database >= MAX_DATABASES || self.claimed_here() & bit(database) == 0 {
            // Its marks are not kept here: always read.
            return DatabaseRead {
                waiting,
                class,
                taken: 0,
                due: true,
                empty: false,
            };
        }
        let taken = waiting.take(class, bit(database), self.full_look_every);
        DatabaseRead {
            waiting,
            class,
            taken,
            due: taken != 0,
            empty: false,
        }
    }

    /// Start sending announcements and listening for the other engines'.
    /// Runs until the process ends.
    pub fn start(self: &Arc<Self>) {
        for (database, pool) in self.pools().into_iter().enumerate() {
            let pool = pool.clone();
            let this = self.clone();
            tokio::spawn({
                let pool = pool.clone();
                let this = this.clone();
                async move { this.send_loop(database, pool).await }
            });
            tokio::spawn(async move { this.listen_loop(database, pool).await });
        }
    }

    async fn send_loop(self: Arc<Self>, database: usize, pool: PgPool) {
        let Some(outgoing) = self.outgoing.get(database) else {
            return;
        };
        loop {
            outgoing.ready.notified().await;
            tokio::time::sleep(COALESCE).await;
            let keys: Vec<OutgoingKey> = outgoing
                .keys
                .lock()
                .expect("work signals lock")
                .drain()
                .collect();
            if keys.is_empty() {
                continue;
            }
            let payloads: Vec<String> = keys
                .into_iter()
                .filter_map(|(key, shard, organization)| {
                    serde_json::to_string(&Announcement {
                        from: self.instance,
                        key,
                        shard,
                        organization,
                    })
                    .ok()
                })
                .collect();
            if let Err(e) =
                sqlx::query("SELECT pg_notify($1, payload) FROM unnest($2::text[]) AS payload")
                    .bind(WORK_CHANNEL)
                    .bind(&payloads)
                    .execute(&pool)
                    .await
            {
                // A hint: the other engines' full looks find the work.
                warn!(database, error = %e, "could not announce new work to other engines");
            }
        }
    }

    async fn listen_loop(self: Arc<Self>, database: usize, pool: PgPool) {
        loop {
            match crate::notifications::listen_on(&pool).await {
                Ok(mut listener) => match listener.listen(WORK_CHANNEL).await {
                    Ok(()) => {
                        // Anything announced while not listening was missed.
                        self.mark_database_everywhere(database);
                        loop {
                            match listener.recv().await {
                                Ok(notification) => self.heard(database, notification.payload()),
                                Err(e) => {
                                    warn!(database, error = %e, "work listener lost its connection");
                                    break;
                                }
                            }
                        }
                    }
                    Err(e) => warn!(database, error = %e, "could not listen for new work"),
                },
                Err(e) => warn!(database, error = %e, "could not connect a work listener"),
            }
            self.mark_database_everywhere(database);
            tokio::time::sleep(RECONNECT_PAUSE).await;
        }
    }

    fn heard(&self, database: usize, payload: &str) {
        match serde_json::from_str::<Announcement>(payload) {
            Ok(announcement) if announcement.from == self.instance => {}
            Ok(Announcement {
                key: WorkKey::RunEnded { execution_id },
                ..
            }) => {
                if let Some(hook) = self.run_ended.get() {
                    hook(&execution_id);
                }
            }
            Ok(Announcement {
                key:
                    WorkKey::PermitReturned {
                        execution_id,
                        activation,
                    },
                ..
            }) => {
                if let Some(hook) = self.permit_returned.get() {
                    hook(&execution_id, activation);
                }
            }
            Ok(announcement) => {
                if let Some(waiting) = self.queues.get(&announcement.key) {
                    waiting.mark(bit(database));
                }
                if let (
                    WorkKey::Runs {
                        namespace,
                        task_queue,
                    },
                    Some(shard),
                    Some(hook),
                ) = (
                    &announcement.key,
                    announcement.shard,
                    self.runs_elsewhere.get(),
                ) {
                    if self.owns_shard(shard) == Some(false) {
                        hook(namespace, task_queue, shard, announcement.organization);
                    }
                }
            }
            Err(e) => debug!(database, error = %e, "ignored an announcement it could not read"),
        }
    }
}

/// The databases one poll reads, and what it found there. Dropped, it puts
/// back the mark of every database it took one from that was not reported
/// empty: one that had work may have more, and one that was not read, or
/// whose read failed, was not shown to be empty.
pub struct Read<'p> {
    waiting: Option<(Arc<Waiting>, PollClass)>,
    pools: Vec<(&'p PgPool, Option<usize>)>,
    empty: u64,
    taken: u64,
}

impl<'p> Read<'p> {
    /// Every one of `pools`, with no marks: for a repository without work
    /// signals, whose polls read every database as before.
    pub fn every(pools: Vec<&'p PgPool>) -> Self {
        Self {
            waiting: None,
            pools: pools.into_iter().map(|pool| (pool, None)).collect(),
            empty: 0,
            taken: 0,
        }
    }

    /// The databases to read, in order.
    pub fn pools(&self) -> Vec<&'p PgPool> {
        self.pools.iter().map(|(pool, _)| *pool).collect()
    }

    /// Whether there is nothing to read.
    pub fn is_empty(&self) -> bool {
        self.pools.is_empty()
    }

    /// A read of `pool` found nothing.
    pub fn found_nothing(&mut self, pool: &PgPool) {
        if let Some((_, Some(database))) = self.pools.iter().find(|(p, _)| std::ptr::eq(*p, pool)) {
            self.empty |= bit(*database);
        }
    }
}

/// One reader's read of one database, from [`WorkSignals::read_database`].
/// Dropped, it puts the database's mark back unless the read found nothing.
pub struct DatabaseRead {
    waiting: Arc<Waiting>,
    class: PollClass,
    taken: u64,
    due: bool,
    empty: bool,
}

impl DatabaseRead {
    /// Whether the database is to be read now.
    pub fn is_due(&self) -> bool {
        self.due
    }

    /// The read found nothing.
    pub fn found_nothing(&mut self) {
        self.empty = true;
    }
}

impl Drop for DatabaseRead {
    fn drop(&mut self) {
        if self.taken != 0 && !self.empty {
            self.waiting.mark_class(self.class, self.taken);
        }
    }
}

impl Drop for Read<'_> {
    fn drop(&mut self) {
        let back = self.taken & !self.empty;
        if let (Some((waiting, class)), true) = (&self.waiting, back != 0) {
            waiting.mark_class(*class, back);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Four databases, 0-3, with shards `0..16` in blocks of four.
    #[derive(Debug)]
    struct Four(Vec<PgPool>);

    impl ShardPoolResolver for Four {
        fn pool_for_workflow(&self, _: Option<Uuid>, id: Uuid) -> &PgPool {
            &self.0[(id.as_u128() % 4) as usize]
        }
        fn all_pools(&self) -> Vec<&PgPool> {
            self.0.iter().collect()
        }
        fn shard_of(&self, id: Uuid) -> i32 {
            // The first shard of the run's database.
            (id.as_u128() % 4) as i32 * 4
        }
        fn pools_for_shard(&self, shard: i32) -> Vec<&PgPool> {
            vec![&self.0[(shard / 4) as usize]]
        }
    }

    #[derive(Debug)]
    struct Owns(Vec<(i32, i32)>);

    impl ClaimScope for Owns {
        fn owned_ranges(&self) -> Vec<(i32, i32)> {
            self.0.clone()
        }
    }

    const NEVER: Duration = Duration::from_secs(3600);

    fn signals(full_look_every: Duration) -> (Arc<Four>, WorkSignals) {
        // Lazy pools never connect: these tests only compare which pool.
        let pool = || PgPool::connect_lazy("postgres://localhost/none").unwrap();
        let four = Arc::new(Four(vec![pool(), pool(), pool(), pool()]));
        let signals = WorkSignals::new(four.clone(), full_look_every);
        (four, signals)
    }

    fn key() -> WorkKey {
        WorkKey::runs("ns", "queue")
    }

    fn class(n: u8) -> PollClass {
        PollClass::of(&n)
    }

    /// The databases a read of `class` picks, finding each of them empty.
    fn read_empty(four: &Four, signals: &WorkSignals, class: PollClass) -> Vec<usize> {
        let mut read = signals.read(&key(), class, four.all_pools());
        let picked = read.pools();
        for pool in &picked {
            read.found_nothing(pool);
        }
        indexes(four, &picked)
    }

    fn indexes(four: &Four, pools: &[&PgPool]) -> Vec<usize> {
        pools
            .iter()
            .map(|p| four.0.iter().position(|d| std::ptr::eq(d, *p)).unwrap())
            .collect()
    }

    fn outgoing(signals: &WorkSignals, database: usize) -> usize {
        signals.outgoing[database].keys.lock().unwrap().len()
    }

    #[tokio::test]
    async fn a_poll_reads_every_database_first_then_none_until_one_is_marked() {
        let (four, signals) = signals(NEVER);
        assert_eq!(read_empty(&four, &signals, class(1)), vec![0, 1, 2, 3]);
        assert_eq!(read_empty(&four, &signals, class(1)), Vec::<usize>::new());
        signals.signal(2, key());
        assert_eq!(read_empty(&four, &signals, class(1)), vec![2]);
        assert_eq!(read_empty(&four, &signals, class(1)), Vec::<usize>::new());
    }

    #[tokio::test]
    async fn a_database_not_found_empty_is_read_again() {
        let (four, signals) = signals(NEVER);
        read_empty(&four, &signals, class(1));
        signals.signal(1, key());
        signals.signal(3, key());
        {
            // Took work from 1 and never read 3: both may have more.
            let read = signals.read(&key(), class(1), four.all_pools());
            assert_eq!(indexes(&four, &read.pools()), vec![1, 3]);
        }
        assert_eq!(read_empty(&four, &signals, class(1)), vec![1, 3]);
        assert_eq!(read_empty(&four, &signals, class(1)), Vec::<usize>::new());
    }

    #[tokio::test]
    async fn each_kind_of_poll_keeps_its_own_marks() {
        let (four, signals) = signals(NEVER);
        read_empty(&four, &signals, class(1));
        read_empty(&four, &signals, class(2));
        signals.signal(0, key());
        // A poll that may take other runs finding none on 0 does not show
        // 0 has none for this one.
        assert_eq!(read_empty(&four, &signals, class(1)), vec![0]);
        assert_eq!(read_empty(&four, &signals, class(2)), vec![0]);
    }

    #[tokio::test]
    async fn a_wake_that_does_not_say_where_marks_every_database() {
        let (four, signals) = signals(NEVER);
        read_empty(&four, &signals, class(1));
        signals.mark_all(&key());
        assert_eq!(read_empty(&four, &signals, class(1)), vec![0, 1, 2, 3]);
    }

    #[tokio::test]
    async fn a_full_look_reads_every_database_marked_or_not() {
        let (four, signals) = signals(Duration::from_millis(20));
        read_empty(&four, &signals, class(1));
        assert_eq!(read_empty(&four, &signals, class(1)), Vec::<usize>::new());
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(read_empty(&four, &signals, class(1)), vec![0, 1, 2, 3]);
    }

    #[tokio::test]
    async fn work_is_announced_only_on_databases_another_engine_claims_from() {
        let (four, signals) = signals(NEVER);
        // Shards 4-11: databases 1 and 2.
        signals.set_claim_scope(Arc::new(Owns(vec![(4, 11)])));
        signals.signal(1, key());
        signals.signal(3, key());
        assert_eq!(
            (0..4).map(|d| outgoing(&signals, d)).collect::<Vec<_>>(),
            vec![0, 0, 0, 1]
        );
        signals.signal_anywhere(WorkKey::runs("ns", "other"));
        assert_eq!(
            (0..4).map(|d| outgoing(&signals, d)).collect::<Vec<_>>(),
            vec![1, 0, 0, 2]
        );
        // And a sweep's read of another engine's database is never skipped.
        read_empty(&four, &signals, class(1));
        assert_eq!(read_empty(&four, &signals, class(1)), vec![0, 3]);
    }

    #[tokio::test]
    async fn an_announcement_marks_its_database_unless_this_engine_sent_it() {
        let (four, signals) = signals(NEVER);
        read_empty(&four, &signals, class(1));
        let own = serde_json::to_string(&Announcement {
            from: signals.instance,
            key: key(),
            shard: None,
            organization: None,
        })
        .unwrap();
        signals.heard(1, &own);
        assert_eq!(read_empty(&four, &signals, class(1)), Vec::<usize>::new());
        let other = serde_json::to_string(&Announcement {
            from: Uuid::new_v4(),
            key: key(),
            shard: None,
            organization: None,
        })
        .unwrap();
        signals.heard(1, &other);
        assert_eq!(read_empty(&four, &signals, class(1)), vec![1]);
    }

    /// A run id on `database`, of the four.
    fn run_on(database: u128) -> Uuid {
        loop {
            let id = Uuid::new_v4();
            if id.as_u128() % 4 == database {
                return id;
            }
        }
    }

    #[tokio::test]
    async fn a_run_on_a_shard_another_engine_owns_is_announced_with_its_shard() {
        let (four, signals) = signals(NEVER);
        // Shards 4-5: half of database 1, whose other half another engine owns.
        signals.set_claim_scope(Arc::new(Owns(vec![(4, 5)])));
        read_empty(&four, &signals, class(1));
        // On a shard owned here: marked, not announced.
        let mut mine = run_on(1);
        while four.shard_of(mine) != 4 {
            mine = run_on(1);
        }
        // The databases this engine does not claim from are always read.
        assert_eq!(read_empty(&four, &signals, class(1)), vec![0, 2, 3]);
        signals.run_ready(mine, key(), None, true);
        assert_eq!(outgoing(&signals, 1), 0);
        assert_eq!(read_empty(&four, &signals, class(1)), vec![0, 1, 2, 3]);
        // With no poll of the queue waiting here, announced for another's.
        signals.run_ready(mine, key(), None, false);
        let announced: Vec<_> = signals.outgoing[1]
            .keys
            .lock()
            .unwrap()
            .iter()
            .cloned()
            .collect();
        assert_eq!(announced, vec![(key(), Some(4), Some(None))]);
        // On another engine's database: announced with its shard.
        signals.run_ready(run_on(3), key(), None, true);
        let announced: Vec<_> = signals.outgoing[3]
            .keys
            .lock()
            .unwrap()
            .iter()
            .cloned()
            .collect();
        assert_eq!(announced, vec![(key(), Some(12), Some(None))]);
    }

    #[tokio::test]
    async fn a_run_whose_organization_is_not_known_marks_its_database_alone() {
        let (four, signals) = signals(NEVER);
        // Shards 4-5 of database 1 are owned here, the rest elsewhere.
        signals.set_claim_scope(Arc::new(Owns(vec![(4, 5)])));
        read_empty(&four, &signals, class(1));
        read_empty(&four, &signals, class(2));
        let mut mine = run_on(1);
        while four.shard_of(mine) != 4 {
            mine = run_on(1);
        }
        signals.run_ready_of(mine, key(), None, false);
        // Each kind of poll reads that database, and no other one it
        // keeps marks for; a second poll of a kind finds nothing to read.
        assert_eq!(read_empty(&four, &signals, class(1)), vec![0, 1, 2, 3]);
        assert_eq!(read_empty(&four, &signals, class(1)), vec![0, 2, 3]);
        assert_eq!(read_empty(&four, &signals, class(2)), vec![0, 1, 2, 3]);
        // Announced as a wake whose organization is not known.
        let announced: Vec<_> = signals.outgoing[1]
            .keys
            .lock()
            .unwrap()
            .iter()
            .cloned()
            .collect();
        assert_eq!(announced, vec![(key(), Some(4), None)]);
    }

    #[tokio::test]
    async fn runs_ready_on_a_shard_owned_elsewhere_are_handed_to_the_hook() {
        let (_four, signals) = signals(NEVER);
        signals.set_claim_scope(Arc::new(Owns(vec![(4, 7)])));
        let heard = Arc::new(Mutex::new(Vec::new()));
        signals.on_runs_elsewhere({
            let heard = heard.clone();
            Arc::new(
                move |namespace: &str,
                      task_queue: &str,
                      shard: i32,
                      organization: Option<Option<Uuid>>| {
                    heard.lock().unwrap().push((
                        namespace.to_string(),
                        task_queue.to_string(),
                        shard,
                        organization,
                    ))
                },
            )
        });
        let organization = Uuid::new_v4();
        let ready = |shard: Option<i32>, organization: Option<Option<Uuid>>| {
            serde_json::to_string(&Announcement {
                from: Uuid::new_v4(),
                key: key(),
                shard,
                organization,
            })
            .unwrap()
        };
        signals.heard(1, &ready(Some(5), None));
        signals.heard(1, &ready(None, None));
        signals.heard(3, &ready(Some(12), Some(Some(organization))));
        signals.heard(3, &ready(Some(13), Some(None)));
        signals.heard(3, &ready(Some(14), None));
        let queue =
            |shard, organization| ("ns".to_string(), "queue".to_string(), shard, organization);
        assert_eq!(
            *heard.lock().unwrap(),
            vec![
                queue(12, Some(Some(organization))),
                queue(13, Some(None)),
                queue(14, None),
            ]
        );
    }

    #[tokio::test]
    async fn an_announcement_from_an_older_engine_without_a_shard_is_still_read() {
        let (four, signals) = signals(NEVER);
        read_empty(&four, &signals, class(1));
        let older = format!(
            r#"{{"from":"{}","key":{}}}"#,
            Uuid::new_v4(),
            serde_json::to_string(&key()).unwrap()
        );
        signals.heard(2, &older);
        assert_eq!(read_empty(&four, &signals, class(1)), vec![2]);
    }

    #[tokio::test]
    async fn a_run_end_is_announced_on_its_database_whatever_this_engine_claims() {
        let (four, signals) = signals(NEVER);
        // Shards 4-11: databases 1 and 2, the one this run is on among them.
        signals.set_claim_scope(Arc::new(Owns(vec![(4, 11)])));
        let run = Uuid::new_v4();
        let database = four
            .0
            .iter()
            .position(|p| std::ptr::eq(p, four.pool_for_workflow(None, run)))
            .unwrap();
        signals.run_ended(Some(run), &run.to_string());
        assert_eq!(
            (0..4).map(|d| outgoing(&signals, d)).collect::<Vec<_>>(),
            (0..4)
                .map(|d| usize::from(d == database))
                .collect::<Vec<_>>()
        );
        // One without a routing id, on the first.
        signals.run_ended(None, "legacy-run");
        assert_eq!(outgoing(&signals, 0), 1 + usize::from(database == 0));
    }

    #[tokio::test]
    async fn a_run_end_another_engine_announced_is_handed_to_the_hook() {
        let (four, signals) = signals(NEVER);
        let heard = Arc::new(Mutex::new(Vec::new()));
        signals.on_run_ended({
            let heard = heard.clone();
            Arc::new(move |execution_id: &str| heard.lock().unwrap().push(execution_id.to_string()))
        });
        let ended = |from: Uuid, execution_id: &str| {
            serde_json::to_string(&Announcement {
                from,
                key: WorkKey::RunEnded {
                    execution_id: execution_id.to_string(),
                },
                shard: None,
                organization: None,
            })
            .unwrap()
        };
        signals.heard(2, &ended(signals.instance, "own-run"));
        signals.heard(2, &ended(Uuid::new_v4(), "their-run"));
        assert_eq!(*heard.lock().unwrap(), vec!["their-run".to_string()]);
        // And it marks nothing: no poll reads for it.
        read_empty(&four, &signals, class(1));
        assert_eq!(read_empty(&four, &signals, class(1)), Vec::<usize>::new());
    }

    #[tokio::test]
    async fn a_permit_another_engine_returns_is_handed_to_the_hook() {
        let (four, signals) = signals(NEVER);
        let heard = Arc::new(Mutex::new(Vec::new()));
        signals.on_permit_returned({
            let heard = heard.clone();
            Arc::new(move |execution_id: &str, activation: i64| {
                heard
                    .lock()
                    .unwrap()
                    .push((execution_id.to_string(), activation))
            })
        });
        let returned = |from: Uuid, execution_id: &str, activation: i64| {
            serde_json::to_string(&Announcement {
                from,
                key: WorkKey::PermitReturned {
                    execution_id: execution_id.to_string(),
                    activation,
                },
                shard: None,
                organization: None,
            })
            .unwrap()
        };
        signals.heard(1, &returned(signals.instance, "own-run", 1));
        signals.heard(1, &returned(Uuid::new_v4(), "their-run", 3));
        assert_eq!(*heard.lock().unwrap(), vec![("their-run".to_string(), 3)]);
        // And it marks nothing: no poll reads for it.
        read_empty(&four, &signals, class(1));
        assert_eq!(read_empty(&four, &signals, class(1)), Vec::<usize>::new());
        // Two activations of one run are two announcements, not one.
        signals.permit_returned(None, "run", 1);
        signals.permit_returned(None, "run", 2);
        signals.permit_returned(None, "run", 2);
        assert_eq!(outgoing(&signals, 0), 2);
    }

    #[tokio::test]
    async fn a_mark_wakes_the_polls_waiting_on_the_queue() {
        let (_four, signals) = signals(NEVER);
        let waiting = signals.waiting(&key());
        let notified = waiting.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        signals.signal(1, key());
        tokio::time::timeout(Duration::from_secs(1), notified)
            .await
            .expect("woken by the mark");
    }

    #[tokio::test]
    async fn a_reader_of_one_database_reads_it_only_when_marked() {
        let (_four, signals) = signals(NEVER);
        let reader = class(9);
        let mut first = signals.read_database(&WorkKey::Outbox, reader, 2);
        assert!(first.is_due(), "nothing is known yet: read it");
        first.found_nothing();
        drop(first);
        assert!(!signals.read_database(&WorkKey::Outbox, reader, 2).is_due());
        // Another database's work does not mark this one.
        signals.signal(1, WorkKey::Outbox);
        assert!(!signals.read_database(&WorkKey::Outbox, reader, 2).is_due());
        signals.signal(2, WorkKey::Outbox);
        {
            // Took a row: there may be more.
            let read = signals.read_database(&WorkKey::Outbox, reader, 2);
            assert!(read.is_due());
        }
        let mut again = signals.read_database(&WorkKey::Outbox, reader, 2);
        assert!(again.is_due());
        again.found_nothing();
        drop(again);
        assert!(!signals.read_database(&WorkKey::Outbox, reader, 2).is_due());
    }

    #[tokio::test]
    async fn a_reader_of_a_database_claimed_elsewhere_is_left_to_its_sweep() {
        let (_four, signals) = signals(NEVER);
        // Shards 4..11 are on databases 1 and 2.
        signals.set_claim_scope(Arc::new(Owns(vec![(4, 11)])));
        let reader = class(9);
        let mut claimed = signals.read_database(&WorkKey::Outbox, reader, 1);
        claimed.found_nothing();
        drop(claimed);
        assert!(!signals.read_database(&WorkKey::Outbox, reader, 1).is_due());
        for _ in 0..2 {
            let mut elsewhere = signals.read_database(&WorkKey::Outbox, reader, 3);
            assert!(elsewhere.is_due(), "its sweep decides when it is read");
            elsewhere.found_nothing();
        }
    }
}
