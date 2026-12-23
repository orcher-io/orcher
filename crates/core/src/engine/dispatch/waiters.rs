//! Task polls waiting for work, so that new work wakes one of them.
//!
//! A task poll that finds nothing to claim registers here and waits to be
//! woken, or for its retry interval. New work wakes one waiting poll of its
//! queue, which then claims from PostgreSQL: the wake hands nothing over, so
//! delivery stays exactly the claim's.
//!
//! Polls are kept per organization as well as per queue and namespace.
//! Namespace names are unique only within an organization, so two
//! organizations can poll queues of the same names. Kept together, one's new
//! work could wake the other's poll, whose claim, scoped to its own
//! organization, finds nothing, and one organization's polls could fill the
//! queue's limit for both.
//!
//! A wake follows the claim. A poll acting for no organization claims any
//! organization's work, so an organization's work with none of its own polls
//! waiting wakes one of those instead. A wake that does not know its work's
//! organization wakes one poll of every organization waiting on those names.
//!
//! A queue's entry, its polls and the notifier they wait on, is removed once
//! its last poll leaves, so queue names that callers make up do not pile up.

use dashmap::DashMap;
use orcher_monitoring::metrics::sync_match as prom;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use tracing::{debug, trace, warn};
use uuid::Uuid;

/// A task queue as one organization polls it: (organization, namespace,
/// task queue).
type WaitKey = (Option<Uuid>, String, String);

fn wait_key(organization_id: Option<Uuid>, namespace: &str, task_queue: &str) -> WaitKey {
    (
        organization_id,
        namespace.to_string(),
        task_queue.to_string(),
    )
}

/// A poll registered as waiting for work.
#[derive(Debug)]
struct Waiter {
    wait_id: Uuid,
    registered_at: Instant,
    timeout_at: Instant,
}

impl Waiter {
    fn is_expired(&self) -> bool {
        Instant::now() >= self.timeout_at
    }
}

/// The polls of one organization's queue, oldest first, and the notifier
/// they wait on.
#[derive(Debug)]
struct Queue {
    waiters: VecDeque<Waiter>,
    notify: Arc<Notify>,
}

impl Queue {
    fn new() -> Self {
        Self {
            waiters: VecDeque::new(),
            notify: Arc::new(Notify::new()),
        }
    }
}

/// Counts of what the registry did, beside the Prometheus metrics.
#[derive(Debug, Default)]
pub struct WaitersMetrics {
    /// Polls registered.
    pub registered: AtomicU64,
    /// Wakes that reached a waiting poll.
    pub served: AtomicU64,
    /// Polls whose wait ran out while still registered.
    pub expired: AtomicU64,
    /// Registrations refused because the queue was full.
    pub rejected: AtomicU64,
    /// Polls that left.
    pub unregistered: AtomicU64,
}

impl WaitersMetrics {
    fn record_registered(&self, namespace: &str, task_queue: &str) {
        self.registered.fetch_add(1, Ordering::Relaxed);
        prom::track_waiter_registered(task_queue, namespace);
    }

    fn record_served(&self, namespace: &str, task_queue: &str, waited: Duration) {
        self.served.fetch_add(1, Ordering::Relaxed);
        prom::track_waiter_served(task_queue, namespace, waited);
    }

    fn record_expired(&self, namespace: &str, task_queue: &str, waited: Duration) {
        self.expired.fetch_add(1, Ordering::Relaxed);
        prom::track_waiter_expired(task_queue, namespace, waited);
    }

    fn record_rejected(&self, namespace: &str, task_queue: &str) {
        self.rejected.fetch_add(1, Ordering::Relaxed);
        prom::track_waiter_rejected(task_queue, namespace);
    }

    fn record_unregistered(&self) {
        self.unregistered.fetch_add(1, Ordering::Relaxed);
    }
}

/// The task polls waiting for work, per organization's queue.
///
/// Each organization's queue holds at most `max_waiters_per_queue` polls; a
/// poll refused because it is full waits on the generic notifier instead.
pub struct WaitersRegistry {
    queues: DashMap<WaitKey, Queue>,
    max_waiters_per_queue: usize,
    metrics: WaitersMetrics,
    wake_count: AtomicU64,
}

impl WaitersRegistry {
    /// An empty registry holding at most `max_waiters_per_queue` polls of
    /// each organization's queue.
    pub fn new(max_waiters_per_queue: usize) -> Self {
        Self {
            queues: DashMap::new(),
            max_waiters_per_queue,
            metrics: WaitersMetrics::default(),
            wake_count: AtomicU64::new(0),
        }
    }

    /// Register a poll of `organization_id`'s `task_queue` in `namespace`,
    /// made by `worker_id`, as waiting for at most `timeout`. Returns its
    /// wait id, to [`unregister`](Self::unregister) it by when its wait
    /// ends, and the notifier a wake for its queue arrives on; `None` when
    /// the queue is full.
    ///
    /// A wake that arrives between this call and the poll's wait on the
    /// notifier is kept by the notifier, so it is not lost.
    pub fn register_with_wake(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        task_queue: &str,
        worker_id: &str,
        timeout: Duration,
    ) -> Option<(Uuid, Arc<Notify>)> {
        let now = Instant::now();
        let wait_id = Uuid::new_v4();
        let mut queue = self
            .queues
            .entry(wait_key(organization_id, namespace, task_queue))
            .or_insert_with(Queue::new);

        // Counting only polls still waiting: one whose wait ran out without
        // leaving leaves room.
        if queue.waiters.len() >= self.max_waiters_per_queue {
            queue.waiters.retain(|w| {
                if w.is_expired() {
                    self.metrics
                        .record_expired(namespace, task_queue, w.registered_at.elapsed());
                    false
                } else {
                    true
                }
            });
        }
        if queue.waiters.len() >= self.max_waiters_per_queue {
            self.metrics.record_rejected(namespace, task_queue);
            warn!(
                namespace = %namespace,
                task_queue = %task_queue,
                worker_id = %worker_id,
                queue_size = queue.waiters.len(),
                max = self.max_waiters_per_queue,
                "Waiter registration rejected: queue full"
            );
            return None;
        }

        queue.waiters.push_back(Waiter {
            wait_id,
            registered_at: now,
            timeout_at: now + timeout,
        });
        prom::update_waiter_queue_depth(task_queue, namespace, queue.waiters.len());
        self.metrics.record_registered(namespace, task_queue);
        trace!(
            namespace = %namespace,
            task_queue = %task_queue,
            worker_id = %worker_id,
            wait_id = %wait_id,
            queue_size = queue.waiters.len(),
            "Waiter registered"
        );
        Some((wait_id, queue.notify.clone()))
    }

    /// Take the poll `wait_id` of `organization_id`'s `task_queue` in
    /// `namespace` out, as its wait ends. The queue's entry goes with its
    /// last poll.
    pub fn unregister(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        task_queue: &str,
        wait_id: Uuid,
    ) {
        let key = wait_key(organization_id, namespace, task_queue);
        if let Some(mut queue) = self.queues.get_mut(&key) {
            let before = queue.waiters.len();
            queue.waiters.retain(|w| w.wait_id != wait_id);
            if queue.waiters.len() < before {
                self.metrics.record_unregistered();
                prom::update_waiter_queue_depth(task_queue, namespace, queue.waiters.len());
            }
        }
        // Only while still empty: a poll registering meanwhile holds the
        // entry's lock while it pushes, so it is never removed under it.
        self.queues
            .remove_if(&key, |_, queue| queue.waiters.is_empty());
    }

    /// Wake a poll waiting for work on `task_queue` in `namespace` whose
    /// claim can take the new work. For `Some(Some(organization))`, one of
    /// that organization's polls, or, with none waiting, one acting for no
    /// organization, which claims any organization's work. For `Some(None)`,
    /// one acting for no organization. When the work's organization is not
    /// known (`None`), one of each organization waiting on those names.
    /// Returns how many were woken.
    pub fn wake_waiters(
        &self,
        organization: Option<Option<Uuid>>,
        namespace: &str,
        task_queue: &str,
    ) -> usize {
        let keys: Vec<WaitKey> = match organization {
            Some(Some(organization_id)) => {
                let own = wait_key(Some(organization_id), namespace, task_queue);
                if self.has_waiters(&own) {
                    vec![own]
                } else {
                    vec![wait_key(None, namespace, task_queue)]
                }
            }
            Some(None) => vec![wait_key(None, namespace, task_queue)],
            None => self
                .queues
                .iter()
                .filter(|entry| entry.key().1 == namespace && entry.key().2 == task_queue)
                .map(|entry| entry.key().clone())
                .collect(),
        };
        let mut woken = 0;
        for key in keys {
            let Some(queue) = self.queues.get(&key) else {
                continue;
            };
            let Some(first) = queue.waiters.front() else {
                continue;
            };
            // One poll, not all: every poll woken would race to claim the
            // same work.
            queue.notify.notify_one();
            self.metrics
                .record_served(namespace, task_queue, first.registered_at.elapsed());
            woken += 1;
        }
        if woken > 0 {
            self.wake_count.fetch_add(woken as u64, Ordering::Relaxed);
            debug!(
                namespace = %namespace,
                task_queue = %task_queue,
                woken,
                "Woke waiting task polls to claim"
            );
        }
        woken
    }

    fn has_waiters(&self, key: &WaitKey) -> bool {
        self.queues
            .get(key)
            .is_some_and(|queue| !queue.waiters.is_empty())
    }

    /// How many wakes reached a waiting poll.
    pub fn wake_count(&self) -> u64 {
        self.wake_count.load(Ordering::Relaxed)
    }

    /// How many polls of `organization_id`'s `task_queue` in `namespace`
    /// are registered.
    pub fn waiter_count(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        task_queue: &str,
    ) -> usize {
        self.queues
            .get(&wait_key(organization_id, namespace, task_queue))
            .map_or(0, |queue| queue.waiters.len())
    }

    /// How many polls are registered, over every queue.
    pub fn total_waiter_count(&self) -> usize {
        self.queues.iter().map(|queue| queue.waiters.len()).sum()
    }

    /// How many organizations' queues have an entry.
    pub fn queue_count(&self) -> usize {
        self.queues.len()
    }

    /// What the registry counted.
    pub fn metrics(&self) -> &WaitersMetrics {
        &self.metrics
    }

    /// The most polls one organization's queue holds.
    pub fn max_waiters_per_queue(&self) -> usize {
        self.max_waiters_per_queue
    }
}

impl std::fmt::Debug for WaitersRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WaitersRegistry")
            .field("queue_count", &self.queues.len())
            .field("total_waiters", &self.total_waiter_count())
            .field("max_waiters_per_queue", &self.max_waiters_per_queue)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WAIT: Duration = Duration::from_secs(30);

    /// Registering, waking, refusing and leaving are what the waiter metrics
    /// count, per queue.
    #[test]
    fn the_registry_records_its_waiters_in_the_metrics() {
        use orcher_monitoring::metrics::sync_match::names;
        use orcher_monitoring::metrics::testing::Recorded;

        let recorded = Recorded::capture(|| {
            let registry = WaitersRegistry::new(2);
            let (_a, _) = registry
                .register_with_wake(None, "ns", "q", "worker-a", WAIT)
                .unwrap();
            let (b, _) = registry
                .register_with_wake(None, "ns", "q", "worker-b", WAIT)
                .unwrap();
            assert!(registry
                .register_with_wake(None, "ns", "q", "worker-c", WAIT)
                .is_none());
            assert_eq!(registry.wake_waiters(Some(None), "ns", "q"), 1);
            registry.unregister(None, "ns", "q", b);
        });
        assert_eq!(recorded.counter(names::WAITER_REGISTERED_TOTAL), 2);
        assert_eq!(recorded.counter(names::WAITER_REJECTED_TOTAL), 1);
        assert_eq!(recorded.counter(names::WAITER_SERVED_TOTAL), 1);
        assert_eq!(recorded.gauge(names::WAITER_QUEUE_DEPTH), Some(1.0));
        assert_eq!(
            recorded.label(names::WAITER_QUEUE_DEPTH, "namespace"),
            Some("ns".into())
        );
    }

    /// Two organizations poll queues of the same names. One filling its
    /// queue leaves the other's room, and one's new work wakes its own poll,
    /// not the other's.
    #[tokio::test]
    async fn organizations_with_the_same_names_wait_apart() {
        let registry = WaitersRegistry::new(1);
        let (a, b) = (Some(Uuid::new_v4()), Some(Uuid::new_v4()));
        let (_, a_notify) = registry
            .register_with_wake(a, "ns", "q", "worker-1", WAIT)
            .expect("a has room");
        assert!(registry
            .register_with_wake(a, "ns", "q", "worker-2", WAIT)
            .is_none());
        let (_, b_notify) = registry
            .register_with_wake(b, "ns", "q", "worker-1", WAIT)
            .expect("a's full queue leaves b room");

        assert_eq!(registry.wake_waiters(Some(a), "ns", "q"), 1);
        tokio::time::timeout(Duration::from_secs(1), a_notify.notified())
            .await
            .expect("a's poll is woken");
        assert!(
            tokio::time::timeout(Duration::from_millis(50), b_notify.notified())
                .await
                .is_err(),
            "b's poll was woken for a's work"
        );
        assert_eq!(registry.wake_waiters(Some(None), "ns", "q"), 0);
    }

    /// A poll acting for no organization claims any organization's work, so
    /// it is woken for an organization's work none of whose polls wait, and
    /// only then.
    #[tokio::test]
    async fn work_with_no_poll_of_its_own_wakes_a_poll_of_no_organization() {
        let registry = WaitersRegistry::new(10);
        let (a, b) = (Some(Uuid::new_v4()), Some(Uuid::new_v4()));
        let (_, any_notify) = registry
            .register_with_wake(None, "ns", "q", "worker-any", WAIT)
            .unwrap();
        let (_, a_notify) = registry
            .register_with_wake(a, "ns", "q", "worker-a", WAIT)
            .unwrap();

        assert_eq!(registry.wake_waiters(Some(a), "ns", "q"), 1);
        tokio::time::timeout(Duration::from_secs(1), a_notify.notified())
            .await
            .expect("a's own poll is woken");
        assert!(
            tokio::time::timeout(Duration::from_millis(50), any_notify.notified())
                .await
                .is_err(),
            "the poll of no organization was woken though a's own waits"
        );

        assert_eq!(registry.wake_waiters(Some(b), "ns", "q"), 1);
        tokio::time::timeout(Duration::from_secs(1), any_notify.notified())
            .await
            .expect("b's work, with no poll of b waiting, wakes the poll of no organization");
    }

    /// A wake that does not know its work's organization reaches a poll of
    /// each organization waiting on the names.
    #[tokio::test]
    async fn a_wake_of_no_known_organization_reaches_each() {
        let registry = WaitersRegistry::new(10);
        let (a, b) = (Some(Uuid::new_v4()), None);
        let (_, a_notify) = registry
            .register_with_wake(a, "ns", "q", "worker-a", WAIT)
            .unwrap();
        let (_, b_notify) = registry
            .register_with_wake(b, "ns", "q", "worker-b", WAIT)
            .unwrap();
        let _elsewhere = registry
            .register_with_wake(a, "ns", "other", "worker-c", WAIT)
            .unwrap();

        assert_eq!(registry.wake_waiters(None, "ns", "q"), 2);
        for notify in [a_notify, b_notify] {
            tokio::time::timeout(Duration::from_secs(1), notify.notified())
                .await
                .expect("woken");
        }
    }

    /// A wake that comes after a poll registered, before it waits, is kept
    /// for it.
    #[tokio::test]
    async fn a_wake_before_the_wait_is_not_lost() {
        let registry = WaitersRegistry::new(10);
        let (_, notify) = registry
            .register_with_wake(None, "ns", "q", "worker", WAIT)
            .unwrap();
        registry.wake_waiters(Some(None), "ns", "q");
        tokio::time::timeout(Duration::from_secs(1), notify.notified())
            .await
            .expect("the wake was kept");
    }

    /// A queue's entry, its notifier with it, goes once its last poll
    /// leaves.
    #[test]
    fn a_queue_with_no_polls_left_is_removed() {
        let registry = WaitersRegistry::new(10);
        let organization = Some(Uuid::new_v4());
        let (first, _) = registry
            .register_with_wake(organization, "ns", "q", "worker-1", WAIT)
            .unwrap();
        let (second, _) = registry
            .register_with_wake(organization, "ns", "q", "worker-2", WAIT)
            .unwrap();
        registry.unregister(organization, "ns", "q", first);
        assert_eq!(registry.queue_count(), 1);
        registry.unregister(organization, "ns", "q", second);
        assert_eq!(registry.queue_count(), 0);
        assert_eq!(registry.total_waiter_count(), 0);
        // Leaving twice, or a queue never seen, changes nothing.
        registry.unregister(organization, "ns", "q", second);
        registry.unregister(None, "ns", "never", Uuid::new_v4());
        assert_eq!(registry.queue_count(), 0);
    }

    /// A poll whose wait ran out without leaving makes room in a full queue.
    #[test]
    fn an_expired_poll_makes_room() {
        let registry = WaitersRegistry::new(1);
        registry
            .register_with_wake(None, "ns", "q", "worker-1", Duration::ZERO)
            .unwrap();
        assert!(registry
            .register_with_wake(None, "ns", "q", "worker-2", WAIT)
            .is_some());
        assert_eq!(registry.waiter_count(None, "ns", "q"), 1);
    }
}
