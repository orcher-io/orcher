//! Which worker processes this engine sees polling.
//!
//! A worker process that dies while it holds an activation never answers it,
//! and the workflow used to wait for the claim to time out — five minutes in
//! production — before anyone else could carry it on. The engine is the one
//! party that sees, without being told, whether a worker process is still
//! there: a live worker keeps a poll open on it, workflow or task, nearly all
//! the time, and every poll from a current SDK names its process
//! (`worker_instance_id`). A process that is killed drops its connections,
//! and the polls it had open end with them.
//!
//! So every poll is counted here, under its organization, namespace and
//! process, for as long as it is open, and the engine writes the processes it
//! has seen to the database every few seconds; see
//! [`LapsedWorkerClaims`](crate::engine::dispatch::LapsedWorkerClaims), which
//! also releases what a process held once nobody has seen it for long enough.
//!
//! The registration heartbeat (`WorkerService`) is not used for this. It names
//! a service, which the SDKs fill in with the worker's identity, and an
//! identity is often reused by the next process (a fixed `service@hostname`
//! restarted in the same pod), so a heartbeat cannot tell the dead process
//! from its successor; and not every SDK sends one. A poll names the process.
//!
//! # A dropped connection
//!
//! A process that is killed drops its connections at once, and the engine
//! sees each one close. With [`watch_connections`](WorkerLiveness::watch_connections)
//! on, every poll and sighting also notes the connection it came over (the
//! peer's address), and a process whose every connection here has closed,
//! with no poll left open, is [`disconnected`](WorkerLiveness::disconnected)
//! from that moment. A process that reconnects, here or anywhere, polls again
//! within moments; one that does not within a short grace is gone, and
//! [`LapsedWorkerClaims`](crate::engine::dispatch::LapsedWorkerClaims)
//! releases what it held then rather than a whole lapse later. A process seen
//! on a connection new to it asks for an immediate record
//! ([`reconnected`](WorkerLiveness::reconnected)), so that the engine it
//! dropped off can tell from the database that it is alive elsewhere.
//!
//! Counting a poll is a map entry under a short lock, on the hottest path in
//! the engine, so nothing here touches the database. A poll that names no
//! process, or names one longer than [`MAX_INSTANCE_ID_BYTES`], is not
//! counted, and neither is what it claims: such a claim is never released on
//! its process's account and waits for its claim timeout, as every claim did.

use dashmap::DashMap;
use orcher_storage::repositories::domains::worker::{
    ConnectedInstance, PollKind, SeenInstance, SeenPoller,
};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use uuid::Uuid;

/// The longest process id that is tracked, in bytes, as for shutdowns.
pub const MAX_INSTANCE_ID_BYTES: usize = crate::worker::shutdowns::MAX_FIELD_BYTES;

/// The process a poll names, if it names one this engine tracks.
pub fn tracked_instance(worker_instance_id: &str) -> Option<&str> {
    Some(worker_instance_id).filter(|id| !id.is_empty() && id.len() <= MAX_INSTANCE_ID_BYTES)
}

/// A worker process, as polls name it: its organization (the nil UUID for
/// none), namespace and instance id.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Key {
    organization_id: Uuid,
    namespace: String,
    instance: String,
}

/// A process polling one queue for one kind of work.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct QueueKey {
    process: Key,
    task_queue: String,
    kind: PollKind,
}

/// A process's polls of one queue.
#[derive(Debug)]
struct QueueSighting {
    /// Its polls of the queue open on this engine now.
    open: usize,
    /// When one of them last began or ended here.
    last: Instant,
    /// The identity it last polled the queue under.
    identity: String,
}

#[derive(Debug)]
struct Sighting {
    /// Polls from the process open on this engine now.
    open: usize,
    /// When it was last seen here: when one of its polls began or handed it
    /// work, or when a record found one open. Not when one merely ended: a
    /// poll ends when the process hangs up too, and one relayed by another
    /// engine ends when that engine lets it go, after the process may have
    /// gone.
    last: Instant,
    /// The identity it last polled under.
    identity: String,
    /// The connections it has been seen over that are still open, when
    /// connections are watched.
    connections: HashSet<SocketAddr>,
    /// When its last open connection here closed with no poll left open, if
    /// it has not been seen since.
    disconnected_at: Option<Instant>,
}

impl Sighting {
    fn new() -> Self {
        Self {
            open: 0,
            last: Instant::now(),
            identity: String::new(),
            connections: HashSet::new(),
            disconnected_at: None,
        }
    }
}

/// A process whose connections here have all closed: what
/// [`WorkerLiveness::disconnected`] returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Disconnected {
    /// The organization its polls were made for; the nil UUID for none.
    pub organization_id: Uuid,
    /// The namespace they polled.
    pub namespace: String,
    /// The process.
    pub worker_instance_id: String,
    /// How long ago its last connection closed.
    pub since: Duration,
}

/// The worker processes polling this engine, and when each was last seen.
#[derive(Debug, Default)]
pub struct WorkerLiveness {
    seen: DashMap<Key, Sighting>,
    /// The queues each process polls here, for the task queue endpoint.
    queues: DashMap<QueueKey, QueueSighting>,
    /// The processes seen over each open connection, when connections are
    /// watched.
    connections: DashMap<SocketAddr, HashSet<Key>>,
    watching_connections: AtomicBool,
    /// Woken when a process's last connection closes.
    disconnects: Notify,
    /// Woken when a process is seen on a connection new to it.
    reconnects: Notify,
    /// Also told of each connection that closes.
    also_closed: CloseListeners,
    /// The processes whose first connection here opened (true) or whose last
    /// closed (false) since other engines were last told, when connections
    /// are watched and [`tell_connections`](Self::tell_connections) is on:
    /// the latest of each.
    connection_changes: std::sync::Mutex<HashMap<Key, bool>>,
    telling_connections: AtomicBool,
}

/// Told of each connection that closes.
#[derive(Default)]
struct CloseListeners(std::sync::RwLock<Vec<Arc<dyn Fn(SocketAddr) + Send + Sync>>>);

impl std::fmt::Debug for CloseListeners {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CloseListeners")
    }
}

/// A poll being counted. The process counts as seen for as long as this
/// lives, and once more when it is dropped — however the poll ends, the
/// worker hanging up included, which drops the poll's future without running
/// anything after the await it was parked on.
#[derive(Debug)]
pub struct PollPresence {
    liveness: Arc<WorkerLiveness>,
    key: Key,
    /// The queue polled; none for a presence that polls no queue.
    queue: Option<QueueKey>,
}

impl PollPresence {
    /// The poll handed out work: the process was seen now, as it claimed it.
    /// What it claims until it is next recorded is judged by this.
    pub fn handed_work(&self) {
        if let Some(mut sighting) = self.liveness.seen.get_mut(&self.key) {
            sighting.last = Instant::now();
        }
    }
}

impl Drop for PollPresence {
    fn drop(&mut self) {
        if let Some(mut sighting) = self.liveness.seen.get_mut(&self.key) {
            sighting.open = sighting.open.saturating_sub(1);
        }
        if let Some(queue) = &self.queue {
            if let Some(mut sighting) = self.liveness.queues.get_mut(queue) {
                sighting.open = sighting.open.saturating_sub(1);
                sighting.last = Instant::now();
            }
        }
    }
}

impl WorkerLiveness {
    /// Nobody seen yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// Count a poll from `worker_instance_id`, made for `organization_id` in
    /// `namespace` under `identity`, of `task_queue` for `kind` of work, until
    /// the returned presence is dropped. `None` for a poll that names no
    /// process this engine tracks.
    ///
    /// `connection` is the peer address the poll came over, if it came over a
    /// connection the server watches.
    pub fn polling(
        self: &Arc<Self>,
        organization_id: Option<Uuid>,
        namespace: &str,
        task_queue: &str,
        kind: PollKind,
        worker_instance_id: &str,
        identity: &str,
        connection: Option<SocketAddr>,
    ) -> Option<PollPresence> {
        let instance = tracked_instance(worker_instance_id)?;
        let key = Key {
            organization_id: organization_id.unwrap_or_else(Uuid::nil),
            namespace: namespace.to_string(),
            instance: instance.to_string(),
        };
        self.see(&key, identity, connection, true);
        let queue = QueueKey {
            process: key.clone(),
            task_queue: task_queue.to_string(),
            kind,
        };
        {
            let mut sighting = self
                .queues
                .entry(queue.clone())
                .or_insert_with(|| QueueSighting {
                    open: 0,
                    last: Instant::now(),
                    identity: String::new(),
                });
            sighting.open += 1;
            sighting.last = Instant::now();
            if sighting.identity != identity {
                sighting.identity = identity.to_string();
            }
        }
        Some(PollPresence {
            liveness: Arc::clone(self),
            key,
            queue: Some(queue),
        })
    }

    /// Count `worker_instance_id` as polling, as [`polling`](Self::polling)
    /// does, but of no task queue, until the returned presence is dropped: a
    /// worker session that serves actor operations, which it is handed over
    /// its stream without polling a queue. Without this, a process serving
    /// only actors is never seen, and is taken for gone a lapse after it
    /// connects, however alive it is. `None` for a process this engine does
    /// not track.
    pub fn present(
        self: &Arc<Self>,
        organization_id: Option<Uuid>,
        namespace: &str,
        worker_instance_id: &str,
        identity: &str,
        connection: Option<SocketAddr>,
    ) -> Option<PollPresence> {
        let instance = tracked_instance(worker_instance_id)?;
        let key = Key {
            organization_id: organization_id.unwrap_or_else(Uuid::nil),
            namespace: namespace.to_string(),
            instance: instance.to_string(),
        };
        self.see(&key, identity, connection, true);
        Some(PollPresence {
            liveness: Arc::clone(self),
            key,
            queue: None,
        })
    }

    /// Note `key` as seen now, with one more poll open if `poll`, over
    /// `connection`.
    fn see(&self, key: &Key, identity: &str, connection: Option<SocketAddr>, poll: bool) {
        let watched = connection.filter(|_| self.watching_connections.load(Ordering::Relaxed));
        let new_connection = {
            let mut sighting = self.seen.entry(key.clone()).or_insert_with(Sighting::new);
            if poll {
                sighting.open += 1;
            }
            sighting.last = Instant::now();
            if sighting.identity != identity {
                sighting.identity = identity.to_string();
            }
            match watched {
                Some(addr) => {
                    sighting.disconnected_at = None;
                    let new = sighting.connections.insert(addr);
                    if new && sighting.connections.len() == 1 {
                        self.connection_changed(key, true);
                    }
                    new
                }
                None => false,
            }
        };
        if let Some(addr) = watched {
            if new_connection {
                self.connections
                    .entry(addr)
                    .or_default()
                    .insert(key.clone());
                self.reconnects.notify_one();
            }
        }
    }

    /// Count `worker_instance_id` as seen now, without a poll: it renewed the
    /// claim of an activation it is running (`CheckpointWorkflowExecution`).
    /// A worker whose every slot is busy running activations has no poll
    /// open, and without this would be taken for dead after a lapse and have
    /// the activations it is running released under it. Ignored for a process
    /// this engine does not track, as a poll naming it would be.
    pub fn sighted(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        worker_instance_id: &str,
        identity: &str,
        connection: Option<SocketAddr>,
    ) {
        let Some(instance) = tracked_instance(worker_instance_id) else {
            return;
        };
        let key = Key {
            organization_id: organization_id.unwrap_or_else(Uuid::nil),
            namespace: namespace.to_string(),
            instance: instance.to_string(),
        };
        self.see(&key, identity, connection, false);
    }

    /// Note which connection each poll and sighting comes over, and which
    /// processes are left with none when one closes. Off unless turned on:
    /// only a server that reports its connections closing
    /// ([`connection_closed`](Self::connection_closed)) may turn it on.
    pub fn watch_connections(&self) {
        self.watching_connections.store(true, Ordering::Relaxed);
    }

    /// The connection from `peer` has closed. Every process seen over it that
    /// has no other connection open here, and no poll open, is disconnected
    /// from now.
    pub fn connection_closed(&self, peer: SocketAddr) {
        for tell in self
            .also_closed
            .0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
        {
            tell(peer);
        }
        let Some((_, keys)) = self.connections.remove(&peer) else {
            return;
        };
        let now = Instant::now();
        let mut any = false;
        for key in keys {
            if let Some(mut sighting) = self.seen.get_mut(&key) {
                sighting.connections.remove(&peer);
                if sighting.connections.is_empty() {
                    // Its polls over the connection end with it, a moment
                    // later; `disconnected` asks for none to be open.
                    sighting.disconnected_at = Some(now);
                    self.connection_changed(&key, false);
                    any = true;
                }
            }
        }
        if any {
            self.disconnects.notify_one();
        }
    }

    /// As [`PollPresence::handed_work`], for work another engine claimed for
    /// the process, as it is handed on here: what this engine relays is not
    /// counted there, so what the process claims there is judged by this.
    pub fn handed_work_to(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        worker_instance_id: &str,
    ) {
        let Some(instance) = tracked_instance(worker_instance_id) else {
            return;
        };
        let key = Key {
            organization_id: organization_id.unwrap_or_else(Uuid::nil),
            namespace: namespace.to_string(),
            instance: instance.to_string(),
        };
        if let Some(mut sighting) = self.seen.get_mut(&key) {
            sighting.last = Instant::now();
        }
    }

    /// `worker_instance_id`, polling for `organization_id` in `namespace`, was
    /// cut off over the connection from `peer`, which stays open: the
    /// credential it used there no longer holds, so nothing it sends there
    /// counts any more. That connection counts as closed for it, as in
    /// [`connection_closed`](Self::connection_closed): with no other
    /// connection and no poll open here, it is disconnected from now, and
    /// what it held is released once the grace is up unless it polls again
    /// first, as a worker given a new credential does. Anything else, a
    /// connection left or a poll open, keeps it connected, and it is judged
    /// by its lapse as before. Ignored for a process not seen over `peer`, and
    /// with no `peer`.
    pub fn cut_off(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        worker_instance_id: &str,
        peer: Option<SocketAddr>,
    ) {
        let Some(peer) = peer.filter(|_| self.watching_connections.load(Ordering::Relaxed)) else {
            return;
        };
        let Some(instance) = tracked_instance(worker_instance_id) else {
            return;
        };
        let key = Key {
            organization_id: organization_id.unwrap_or_else(Uuid::nil),
            namespace: namespace.to_string(),
            instance: instance.to_string(),
        };
        let disconnected = {
            let Some(mut sighting) = self.seen.get_mut(&key) else {
                return;
            };
            if sighting.open > 0 || !sighting.connections.remove(&peer) {
                return;
            }
            let disconnected = sighting.connections.is_empty();
            if disconnected {
                sighting.disconnected_at = Some(Instant::now());
                self.connection_changed(&key, false);
            }
            disconnected
        };
        if let Some(mut keys) = self.connections.get_mut(&peer) {
            keys.remove(&key);
        }
        if disconnected {
            self.disconnects.notify_one();
        }
    }

    /// Also tell `listener` of each connection that closes, whether or not
    /// connections are watched here: what else tracks connections (actor
    /// polls) hears of them through the server's one report.
    pub fn on_connection_closed(&self, listener: Arc<dyn Fn(SocketAddr) + Send + Sync>) {
        self.also_closed
            .0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(listener);
    }

    /// Resolves once a process's last connection has closed since the last
    /// call (or one closes now).
    pub async fn disconnects(&self) {
        self.disconnects.notified().await;
    }

    /// Resolves once a process has been seen on a connection new to it since
    /// the last call (or is seen now).
    pub async fn reconnected(&self) {
        self.reconnects.notified().await;
    }

    /// Note that `key`'s first connection here opened (`open`) or its last
    /// closed, for the next [`take_connection_changes`](Self::take_connection_changes).
    fn connection_changed(&self, key: &Key, open: bool) {
        if !self.telling_connections.load(Ordering::Relaxed) {
            return;
        }
        self.connection_changes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key.clone(), open);
    }

    /// Note which processes' first connection here opens and whose last
    /// closes, for [`take_connection_changes`](Self::take_connection_changes).
    /// Off unless turned on: only an engine that writes them, and so takes
    /// them, may turn it on.
    pub fn tell_connections(&self) {
        self.telling_connections.store(true, Ordering::Relaxed);
    }

    /// The processes with a connection open here now.
    pub fn connected(&self) -> Vec<ConnectedInstance> {
        self.seen
            .iter()
            .filter(|entry| !entry.value().connections.is_empty())
            .map(|entry| ConnectedInstance {
                organization_id: entry.key().organization_id,
                namespace: entry.key().namespace.clone(),
                worker_instance_id: entry.key().instance.clone(),
            })
            .collect()
    }

    /// The processes whose first connection here opened, and those whose
    /// last closed, since the last call: for other engines to read that a
    /// process is connected here, and so alive, whenever they last read its
    /// sightings. Each process is in one list, by its latest change.
    pub fn take_connection_changes(&self) -> (Vec<ConnectedInstance>, Vec<ConnectedInstance>) {
        let changes = std::mem::take(
            &mut *self
                .connection_changes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        let mut opened = Vec::new();
        let mut closed = Vec::new();
        for (key, open) in changes {
            let process = ConnectedInstance {
                organization_id: key.organization_id,
                namespace: key.namespace,
                worker_instance_id: key.instance,
            };
            if open {
                opened.push(process);
            } else {
                closed.push(process);
            }
        }
        (opened, closed)
    }

    /// Put back what [`take_connection_changes`](Self::take_connection_changes)
    /// returned and could not be written, unless the process changed again
    /// since.
    pub fn restore_connection_changes(
        &self,
        opened: Vec<ConnectedInstance>,
        closed: Vec<ConnectedInstance>,
    ) {
        let mut changes = self
            .connection_changes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (list, open) in [(opened, true), (closed, false)] {
            for process in list {
                let key = Key {
                    organization_id: process.organization_id,
                    namespace: process.namespace,
                    instance: process.worker_instance_id,
                };
                changes.entry(key).or_insert(open);
            }
        }
    }

    /// The processes disconnected at least `grace` ago, with no poll open and
    /// not seen since.
    pub fn disconnected(&self, grace: Duration) -> Vec<Disconnected> {
        self.seen
            .iter()
            .filter_map(|entry| {
                let sighting = entry.value();
                let since = sighting.disconnected_at?.elapsed();
                (since >= grace && sighting.open == 0 && sighting.connections.is_empty()).then(
                    || Disconnected {
                        organization_id: entry.key().organization_id,
                        namespace: entry.key().namespace.clone(),
                        worker_instance_id: entry.key().instance.clone(),
                        since,
                    },
                )
            })
            .collect()
    }

    /// Forget `process`, once what it held has been released: it is not
    /// reported seen again unless it polls again.
    pub fn forget(&self, process: &Disconnected) {
        let key = Key {
            organization_id: process.organization_id,
            namespace: process.namespace.clone(),
            instance: process.worker_instance_id.clone(),
        };
        self.seen
            .remove_if(&key, |_, sighting| sighting.disconnected_at.is_some());
    }

    /// The processes seen since `since`, each with how long ago: with a poll
    /// open now (seen now), or with one that began since. A process seen only
    /// before `since` was reported by the call that took it then, and is
    /// forgotten here.
    pub fn take_seen(&self, since: Instant) -> Vec<SeenInstance> {
        let mut seen = Vec::new();
        let now = Instant::now();
        self.seen.retain(|key, sighting| {
            // A process whose connections have all closed was last seen when
            // the last one closed, not now: it is kept, for `disconnected`,
            // but not reported, so that the database shows only engines that
            // see it after that.
            if sighting.disconnected_at.is_some() && sighting.open == 0 {
                return true;
            }
            if sighting.open > 0 {
                sighting.last = now;
            }
            let current = sighting.last >= since;
            // Kept while a connection it was seen over is open, unreported
            // unless current, so that the connection closing is noticed.
            let connected = !sighting.connections.is_empty();
            if current {
                seen.push(SeenInstance {
                    organization_id: key.organization_id,
                    namespace: key.namespace.clone(),
                    worker_instance_id: key.instance.clone(),
                    identity: sighting.identity.clone(),
                    seen_ago_ms: now
                        .saturating_duration_since(sighting.last)
                        .as_millis()
                        .try_into()
                        .unwrap_or(i64::MAX),
                });
            }
            current || connected
        });
        seen
    }

    /// The queues processes were seen polling since `since`: with a poll of
    /// it open now, or with one that began or ended since. As in
    /// [`take_seen`](Self::take_seen), one seen only before `since` was
    /// reported then, and is forgotten here.
    pub fn take_pollers(&self, since: Instant) -> Vec<SeenPoller> {
        let mut seen = Vec::new();
        self.queues.retain(|key, sighting| {
            let current = sighting.open > 0 || sighting.last >= since;
            if current {
                seen.push(SeenPoller {
                    organization_id: key.process.organization_id,
                    namespace: key.process.namespace.clone(),
                    task_queue: key.task_queue.clone(),
                    kind: key.kind,
                    worker_instance_id: key.process.instance.clone(),
                    identity: sighting.identity.clone(),
                });
            }
            current
        });
        seen
    }

    /// How many processes are tracked, for tests and metrics.
    pub fn len(&self) -> usize {
        self.seen.len()
    }

    /// Whether no process is tracked.
    pub fn is_empty(&self) -> bool {
        self.seen.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A poll that hands out work is a sighting when it does; one that is
    /// dropped or ends empty is not, since a poll ends when its process hangs
    /// up too.
    #[test]
    fn a_poll_that_hands_out_work_is_a_sighting_and_one_that_ends_is_not() {
        let liveness = Arc::new(WorkerLiveness::new());
        let handing = liveness.polling(None, "default", "q", PollKind::Task, "p", "w", None);
        let ending = liveness.polling(None, "default", "q", PollKind::Task, "e", "w", None);
        // Recorded with their polls open: seen now.
        let seen = liveness.take_seen(Instant::now());
        assert_eq!(seen.len(), 2);
        assert!(seen.iter().all(|s| s.seen_ago_ms == 0));

        std::thread::sleep(Duration::from_millis(60));
        let recorded = Instant::now();
        std::thread::sleep(Duration::from_millis(60));
        handing.as_ref().expect("tracked").handed_work();
        drop(handing);
        drop(ending);
        std::thread::sleep(Duration::from_millis(60));

        // Only the one that handed out work was seen since the record, and
        // then, not when its poll ended or now.
        let seen = liveness.take_seen(recorded);
        assert_eq!(seen.len(), 1, "{seen:?}");
        assert_eq!(seen[0].worker_instance_id, "p");
        assert!(
            (50..1_000).contains(&seen[0].seen_ago_ms),
            "seen {} ms before the record",
            seen[0].seen_ago_ms
        );
    }

    #[test]
    fn a_queue_is_reported_with_its_poller_while_polled_and_once_after() {
        let liveness = Arc::new(WorkerLiveness::new());
        let start = Instant::now();
        let workflow = liveness.polling(None, "default", "e2e", PollKind::Workflow, "p", "w", None);
        let _task = liveness.polling(None, "default", "e2e", PollKind::Task, "p", "w", None);
        let mut seen = liveness.take_pollers(start);
        seen.sort();
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0].task_queue, "e2e");
        assert_eq!(seen[0].kind, PollKind::Workflow);
        assert_eq!(seen[1].kind, PollKind::Task);

        // The workflow poll ends: reported once more, then forgotten; the
        // task poll is still open, so it stays.
        drop(workflow);
        let after = Instant::now();
        assert_eq!(liveness.take_pollers(start).len(), 2);
        let later = liveness.take_pollers(after + Duration::from_secs(1));
        assert_eq!(later.len(), 1);
        assert_eq!(later[0].kind, PollKind::Task);
    }

    #[test]
    fn a_poll_counts_while_open_and_once_after() {
        let liveness = Arc::new(WorkerLiveness::new());
        let start = Instant::now();
        let presence = liveness
            .polling(
                None,
                "default",
                "q",
                PollKind::Workflow,
                "process-a",
                "worker-a",
                None,
            )
            .expect("a named process is tracked");
        let later = Instant::now();
        // Open, so seen whatever the window.
        assert_eq!(liveness.take_seen(later).len(), 1);
        drop(presence);
        // Ended inside the window: seen once more.
        assert_eq!(liveness.take_seen(start).len(), 1);
        // Ended before the window: forgotten.
        let after = Instant::now() + std::time::Duration::from_millis(1);
        assert!(liveness.take_seen(after).is_empty());
        assert!(liveness.is_empty());
    }

    #[test]
    fn processes_are_told_apart_by_organization_and_namespace() {
        let liveness = Arc::new(WorkerLiveness::new());
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let _p1 = liveness.polling(
            Some(a),
            "default",
            "q",
            PollKind::Workflow,
            "same",
            "w",
            None,
        );
        let _p2 = liveness.polling(
            Some(b),
            "default",
            "q",
            PollKind::Workflow,
            "same",
            "w",
            None,
        );
        let _p3 = liveness.polling(Some(a), "other", "q", PollKind::Workflow, "same", "w", None);
        let _p4 = liveness.polling(
            Some(a),
            "default",
            "q",
            PollKind::Workflow,
            "same",
            "w",
            None,
        );
        let mut seen = liveness.take_seen(Instant::now());
        seen.sort();
        assert_eq!(seen.len(), 3);
    }

    #[test]
    fn a_poll_naming_no_process_or_an_oversized_one_is_not_tracked() {
        let liveness = Arc::new(WorkerLiveness::new());
        assert!(liveness
            .polling(None, "default", "q", PollKind::Workflow, "", "w", None)
            .is_none());
        let long = "x".repeat(MAX_INSTANCE_ID_BYTES + 1);
        assert!(liveness
            .polling(None, "default", "q", PollKind::Workflow, &long, "w", None)
            .is_none());
        assert!(liveness.is_empty());
    }

    #[test]
    fn a_renewal_counts_as_a_sighting_with_no_poll_open() {
        let liveness = Arc::new(WorkerLiveness::new());
        let before = Instant::now();
        liveness.sighted(None, "default", "process-a", "worker-a", None);
        let seen = liveness.take_seen(before);
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].worker_instance_id, "process-a");
        assert_eq!(seen[0].identity, "worker-a");
        // Not open: once the window passes the sighting, it is forgotten.
        let after = Instant::now() + std::time::Duration::from_millis(1);
        assert!(liveness.take_seen(after).is_empty());
        // And one naming no process is not tracked.
        liveness.sighted(None, "default", "", "w", None);
        assert!(liveness.is_empty());
    }

    fn peer(port: u16) -> Option<SocketAddr> {
        Some(SocketAddr::from(([10, 0, 0, 1], port)))
    }

    #[test]
    fn a_process_whose_last_connection_closes_is_disconnected() {
        let liveness = Arc::new(WorkerLiveness::new());
        liveness.watch_connections();
        let poll = liveness.polling(
            None,
            "default",
            "q",
            PollKind::Workflow,
            "process-a",
            "worker-a",
            peer(1),
        );
        liveness.sighted(None, "default", "process-a", "worker-a", peer(2));
        assert!(liveness.disconnected(Duration::ZERO).is_empty());

        // One connection of two closing leaves it connected.
        liveness.connection_closed(peer(2).unwrap());
        assert!(liveness.disconnected(Duration::ZERO).is_empty());

        // The last one closing, its poll ending with it, disconnects it.
        liveness.connection_closed(peer(1).unwrap());
        assert!(
            liveness.disconnected(Duration::ZERO).is_empty(),
            "not while its poll is still open"
        );
        drop(poll);
        let gone = liveness.disconnected(Duration::ZERO);
        assert_eq!(gone.len(), 1);
        assert_eq!(gone[0].worker_instance_id, "process-a");
        assert!(liveness.disconnected(Duration::from_secs(60)).is_empty());

        // Not reported seen from then on, but kept until forgotten.
        assert!(liveness.take_seen(Instant::now()).is_empty());
        assert_eq!(liveness.len(), 1);
        liveness.forget(&gone[0]);
        assert!(liveness.is_empty());
    }

    #[test]
    fn a_process_is_reported_connected_at_its_first_connection_and_not_at_its_last() {
        let liveness = Arc::new(WorkerLiveness::new());
        let names = |list: &[ConnectedInstance]| {
            list.iter()
                .map(|p| p.worker_instance_id.clone())
                .collect::<Vec<_>>()
        };
        // Not watched: nothing to report.
        liveness.sighted(None, "default", "process-a", "worker-a", peer(1));
        assert_eq!(liveness.take_connection_changes(), (vec![], vec![]));

        // Watched, but nobody takes them: nothing is kept.
        liveness.watch_connections();
        liveness.sighted(None, "default", "process-z", "worker-z", peer(9));
        liveness.connection_closed(peer(9).unwrap());
        assert_eq!(liveness.take_connection_changes(), (vec![], vec![]));

        liveness.tell_connections();
        liveness.sighted(None, "default", "process-a", "worker-a", peer(1));
        liveness.sighted(None, "default", "process-a", "worker-a", peer(2));
        let (opened, closed) = liveness.take_connection_changes();
        assert_eq!(names(&opened), vec!["process-a"]);
        assert!(closed.is_empty());
        assert_eq!(liveness.take_connection_changes(), (vec![], vec![]));
        assert_eq!(names(&liveness.connected()), vec!["process-a"]);

        // One of two closing changes nothing; the last one does.
        liveness.connection_closed(peer(1).unwrap());
        assert_eq!(liveness.take_connection_changes(), (vec![], vec![]));
        liveness.connection_closed(peer(2).unwrap());
        let (opened, closed) = liveness.take_connection_changes();
        assert!(opened.is_empty());
        assert_eq!(names(&closed), vec!["process-a"]);

        // Put back after a failed write, unless it changed again since.
        liveness.restore_connection_changes(vec![], closed);
        liveness.sighted(None, "default", "process-b", "worker-b", peer(3));
        liveness.connection_closed(peer(3).unwrap());
        liveness.sighted(None, "default", "process-b", "worker-b", peer(4));
        liveness.restore_connection_changes(
            vec![],
            vec![ConnectedInstance {
                organization_id: Uuid::nil(),
                namespace: "default".into(),
                worker_instance_id: "process-b".into(),
            }],
        );
        let (mut opened, closed) = liveness.take_connection_changes();
        opened.sort();
        assert_eq!(names(&opened), vec!["process-b"]);
        assert_eq!(names(&closed), vec!["process-a"]);

        // A session cut off on its last connection is no longer connected.
        liveness.cut_off(None, "default", "process-b", peer(4));
        let (opened, closed) = liveness.take_connection_changes();
        assert!(opened.is_empty());
        assert_eq!(names(&closed), vec!["process-b"]);
    }

    #[test]
    fn a_presence_of_no_queue_counts_while_it_lives_and_lists_no_queue() {
        let liveness = Arc::new(WorkerLiveness::new());
        let before = Instant::now();
        let presence = liveness
            .present(None, "default", "process-a", "worker-a", None)
            .expect("tracked");
        std::thread::sleep(Duration::from_millis(5));
        let seen = liveness.take_seen(before);
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].worker_instance_id, "process-a");
        assert_eq!(seen[0].seen_ago_ms, 0, "seen now while it lives");
        assert!(
            liveness.take_pollers(before).is_empty(),
            "no queue is polled"
        );
        drop(presence);
        let after = Instant::now();
        std::thread::sleep(Duration::from_millis(5));
        assert!(liveness.take_seen(after).is_empty());
        assert!(liveness
            .present(None, "default", "", "worker-a", None)
            .is_none());
    }

    #[test]
    fn a_process_seen_again_is_not_disconnected() {
        let liveness = Arc::new(WorkerLiveness::new());
        liveness.watch_connections();
        drop(liveness.polling(
            None,
            "default",
            "q",
            PollKind::Workflow,
            "process-a",
            "worker-a",
            peer(1),
        ));
        liveness.connection_closed(peer(1).unwrap());
        assert_eq!(liveness.disconnected(Duration::ZERO).len(), 1);

        let _poll = liveness.polling(
            None,
            "default",
            "q",
            PollKind::Workflow,
            "process-a",
            "worker-a",
            peer(3),
        );
        assert!(liveness.disconnected(Duration::ZERO).is_empty());
        assert_eq!(liveness.take_seen(Instant::now()).len(), 1);
    }

    /// A process cut off over a connection that stays open is disconnected
    /// all the same; a poll over that connection, as with a new credential,
    /// brings it back. Another organization's process of the same id is not
    /// touched.
    #[test]
    fn a_process_cut_off_is_disconnected_until_it_polls_again() {
        let liveness = Arc::new(WorkerLiveness::new());
        liveness.watch_connections();
        let org = Some(Uuid::new_v4());
        for organization in [org, None] {
            drop(liveness.polling(
                organization,
                "default",
                "q",
                PollKind::Workflow,
                "process-a",
                "worker-a",
                peer(1),
            ));
        }
        assert!(liveness.disconnected(Duration::ZERO).is_empty());

        // Not over a connection it was seen on, or with none: nothing.
        liveness.cut_off(org, "default", "process-a", peer(9));
        liveness.cut_off(org, "default", "process-a", None);
        liveness.cut_off(org, "default", "not-seen", peer(1));
        assert!(liveness.disconnected(Duration::ZERO).is_empty());

        liveness.cut_off(org, "default", "process-a", peer(1));
        let gone = liveness.disconnected(Duration::ZERO);
        assert_eq!(gone.len(), 1);
        assert_eq!(Some(gone[0].organization_id), org);

        let _poll = liveness.polling(
            org,
            "default",
            "q",
            PollKind::Workflow,
            "process-a",
            "worker-a",
            peer(1),
        );
        assert!(liveness.disconnected(Duration::ZERO).is_empty());
    }

    /// A process with another connection open, or a poll open, stays
    /// connected when it is cut off over one connection: another session of
    /// the same id, under another key, cannot have its work released.
    #[test]
    fn a_process_cut_off_with_a_connection_or_a_poll_left_stays_connected() {
        let liveness = Arc::new(WorkerLiveness::new());
        liveness.watch_connections();
        drop(liveness.polling(
            None,
            "default",
            "q",
            PollKind::Workflow,
            "process-a",
            "worker-a",
            peer(1),
        ));
        liveness.sighted(None, "default", "process-a", "worker-a", peer(2));
        liveness.cut_off(None, "default", "process-a", peer(1));
        assert!(liveness.disconnected(Duration::ZERO).is_empty());
        // Its other connection closing then disconnects it.
        liveness.connection_closed(peer(2).unwrap());
        assert_eq!(liveness.disconnected(Duration::ZERO).len(), 1);

        let liveness = Arc::new(WorkerLiveness::new());
        liveness.watch_connections();
        let _open = liveness.polling(
            None,
            "default",
            "q",
            PollKind::Workflow,
            "process-b",
            "worker-b",
            peer(1),
        );
        liveness.cut_off(None, "default", "process-b", peer(1));
        assert!(liveness.disconnected(Duration::ZERO).is_empty());
    }

    #[test]
    fn connections_are_ignored_unless_watched() {
        let liveness = Arc::new(WorkerLiveness::new());
        drop(liveness.polling(
            None,
            "default",
            "q",
            PollKind::Workflow,
            "process-a",
            "worker-a",
            peer(1),
        ));
        liveness.connection_closed(peer(1).unwrap());
        assert!(liveness.disconnected(Duration::ZERO).is_empty());
    }

    #[test]
    fn a_process_of_another_tenant_on_the_same_connection_is_its_own() {
        let liveness = Arc::new(WorkerLiveness::new());
        liveness.watch_connections();
        let a = Uuid::new_v4();
        drop(liveness.polling(
            Some(a),
            "default",
            "q",
            PollKind::Workflow,
            "same",
            "w",
            peer(1),
        ));
        drop(liveness.polling(
            None,
            "default",
            "q",
            PollKind::Workflow,
            "same",
            "w",
            peer(2),
        ));
        liveness.connection_closed(peer(1).unwrap());
        let gone = liveness.disconnected(Duration::ZERO);
        assert_eq!(gone.len(), 1);
        assert_eq!(gone[0].organization_id, a);
    }
}
