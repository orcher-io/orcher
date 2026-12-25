//! Polls waiting for a run of their queue, so a woken run goes to one of
//! them (orcher-io/orcher#276).
//!
//! Waking a parked run released its claim and then told the queue's polls:
//! one claimed it by id from the continuation queue, and every poll scanning
//! a database marked for the queue could claim it first. Most often one did,
//! and the claim by id found nothing. Here a poll that found nothing
//! registers before it waits, with what it may claim. A run woken on this
//! engine while one waits is released and claimed for that poll in one
//! transaction, so no other claim sees it released, and the poll answers
//! with it. With no poll waiting, the wake goes on as before.
//!
//! A poll that leaves (its deadline, a wake, its caller gone) takes its entry
//! out. One already picked waits for the outcome of the claim made for it
//! and answers with the run, so a run claimed for a poll is never dropped. A
//! poll whose caller has gone cannot answer: the claim made for it is then
//! given back by the waker, which wakes the run as before.
//!
//! A poll may also be sent on (#283). A worker's poll reaches whichever
//! engine its balancer picked, and an engine claims only the runs on its own
//! shards. When this engine hears that runs are ready on another engine's
//! shards, one poll waiting here that may be relayed is told which engine,
//! and relays itself there for the rest of its wait.
//!
//! An announcement that finds no such poll waiting is owed: the next poll of
//! the queue that may be relayed and would otherwise wait here is sent there
//! instead. Every poll of an engine reached by all of a queue's workers can be
//! busy when an announcement comes, and dropped, it left those runs to the
//! occasional sweep: with every worker on one of two engines, two thirds of a
//! batch's runs waited half a minute (orcher-io/orcher#283). And a relayed
//! poll that comes back with a run leaves one owed to the same engine, which
//! may have more: an announcement can stand for several runs.
//!
//! Polls are kept per organization as well as per queue. Namespace names are
//! unique only within an organization, so two organizations can poll queues
//! of the same names; a run is handed, and a relay offered, only to a poll of
//! the run's own organization, whose claim can take it.

use orcher_common::types::dispatch::polling::PollExecutionRequest;
use orcher_storage::repositories::domains::workflow_execution::ClaimFor;
use orcher_storage::schema::types::execution::WorkflowExecution;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

/// What a poll may claim, owned, as its claim of one run takes it.
#[derive(Debug, Clone)]
pub struct PollClaim {
    identity: String,
    version_id: Option<String>,
    organization_id: Option<uuid::Uuid>,
    worker_instance_id: Option<String>,
    step_ids: Vec<i16>,
    claim_term_secs: Option<i64>,
}

impl PollClaim {
    /// What `request` may claim, for the worker process `worker_instance_id`
    /// as the poll's claims name it.
    pub fn of(request: &PollExecutionRequest, worker_instance_id: Option<&str>) -> Self {
        Self {
            identity: request.identity.clone(),
            version_id: request.version_id.clone(),
            organization_id: request.organization_id,
            worker_instance_id: worker_instance_id.map(str::to_string),
            step_ids: request.step_ids.clone(),
            claim_term_secs: request.claim_term_secs,
        }
    }

    /// The claim's term the poll asked for, if any.
    pub fn claim_term_secs(&self) -> Option<i64> {
        self.claim_term_secs
    }

    /// The organization the poll was made for, if any.
    pub fn organization_id(&self) -> Option<uuid::Uuid> {
        self.organization_id
    }

    /// The worker process polling, if it is tracked.
    pub fn worker_instance_id(&self) -> Option<&str> {
        self.worker_instance_id.as_deref()
    }

    /// As the repository takes it, for a claim lasting `claim_timeout_secs`.
    pub fn as_claim(&self, claim_timeout_secs: i64) -> ClaimFor<'_> {
        ClaimFor {
            identity: &self.identity,
            claim_timeout_secs,
            version_id: self.version_id.as_deref(),
            organization_id: self.organization_id,
            worker_instance_id: self.worker_instance_id.as_deref(),
            step_ids: &self.step_ids,
        }
    }
}

/// The outcome of a claim made for a picked poll: the run, or nothing when
/// it could not be claimed for the poll.
pub type Outcome = Option<WorkflowExecution>;

/// What a picked poll is told.
#[derive(Debug)]
pub enum Handed {
    /// The outcome of the claim made for it.
    Claimed(Option<Box<WorkflowExecution>>),
    /// Ready runs are on the shards of the engine named, which this one may
    /// not claim: relay the poll there.
    RelayTo(String),
}

impl Handed {
    /// The run claimed for the poll, if one was.
    pub fn run(self) -> Outcome {
        match self {
            Handed::Claimed(outcome) => outcome.map(|run| *run),
            Handed::RelayTo(_) => None,
        }
    }
}

struct Entry {
    id: u64,
    claim: PollClaim,
    relayable: bool,
    answer: oneshot::Sender<Handed>,
}

/// A poll picked to be handed a run: claim it with [`claim`](Self::claim),
/// then [`answer`](Self::answer).
pub struct Picked {
    claim: PollClaim,
    answer: oneshot::Sender<Handed>,
}

impl Picked {
    /// What the poll may claim.
    pub fn claim(&self) -> &PollClaim {
        &self.claim
    }

    /// Hand the poll the outcome of the claim made for it. `Err` with the
    /// run when the poll has gone and cannot answer with it: the caller
    /// gives the claim back.
    pub fn answer(self, outcome: Outcome) -> Result<(), WorkflowExecution> {
        match self.answer.send(Handed::Claimed(outcome.map(Box::new))) {
            Ok(()) => Ok(()),
            Err(Handed::Claimed(Some(run))) => Err(*run),
            Err(_) => Ok(()),
        }
    }
}

/// A queue as one organization polls it: (organization, task queue,
/// namespace).
type QueueKey = (Option<uuid::Uuid>, String, String);

fn queue_key(organization_id: Option<uuid::Uuid>, task_queue: &str, namespace: &str) -> QueueKey {
    (
        organization_id,
        task_queue.to_string(),
        namespace.to_string(),
    )
}

/// How long a relay is owed. Past it, the engine's own looks and the sweep
/// have had their chance at the runs, and a poll sent there would mostly
/// find nothing.
pub const OWED_FOR: Duration = Duration::from_secs(30);

/// The most relays owed for one queue. More announcements than that while no
/// poll could be sent are more than the queue's workers could take anyway.
pub const MAX_OWED: usize = 256;

/// The most relays owed for all queues together. Queues are named by
/// clients, so announcements can name more of them than any engine polls;
/// past this the oldest owed go first.
pub const MAX_OWED_TOTAL: usize = 16_384;

/// The queue a relay is owed for: (organization `Some`, or any organization
/// `None` when the announcement did not say; task queue; namespace).
type OwedKey = (Option<Option<uuid::Uuid>>, String, String);

/// A relay owed for a queue, to `node`.
struct Owed {
    node: String,
    since: Instant,
}

/// The relays owed, per queue and oldest first, and every one in the order
/// owed, so the expired and the oldest past [`MAX_OWED_TOTAL`] go without
/// waiting for a poll of their own queue.
#[derive(Default)]
struct OwedBook {
    by_queue: HashMap<OwedKey, VecDeque<Owed>>,
    /// May still name relays already taken; those are passed over.
    order: VecDeque<(OwedKey, Instant)>,
}

impl OwedBook {
    /// Let go of relays owed longer than [`OWED_FOR`], and the oldest past
    /// [`MAX_OWED_TOTAL`].
    fn expire(&mut self) {
        while let Some((_, since)) = self.order.front() {
            if since.elapsed() < OWED_FOR && self.order.len() <= MAX_OWED_TOTAL {
                break;
            }
            let (key, since) = self.order.pop_front().expect("a front");
            if let Some(queue) = self.by_queue.get_mut(&key) {
                if queue.front().is_some_and(|relay| relay.since == since) {
                    queue.pop_front();
                }
                if queue.is_empty() {
                    self.by_queue.remove(&key);
                }
            }
        }
    }
}

/// The polls of each queue waiting for a run, oldest first, per
/// organization; and the relays owed for each queue (task queue, namespace),
/// oldest first.
#[derive(Default)]
pub struct Handoffs {
    queues: Mutex<HashMap<QueueKey, Vec<Entry>>>,
    owed: Mutex<OwedBook>,
    next_id: AtomicU64,
}

impl Handoffs {
    /// An empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<QueueKey, Vec<Entry>>> {
        self.queues.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Register a poll of `task_queue` in `namespace` that may claim as
    /// `claim`, for `claim`'s organization, as waiting. It waits until the returned [`Waiting`] is
    /// dropped or [`left`](Waiting::left).
    /// A `relayable` poll may be told to relay itself to another engine
    /// ([`relay_one`](Self::relay_one)).
    pub fn wait(
        self: &Arc<Self>,
        task_queue: &str,
        namespace: &str,
        claim: PollClaim,
        relayable: bool,
    ) -> Waiting {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (answer, outcome) = oneshot::channel();
        let key = queue_key(claim.organization_id, task_queue, namespace);
        // A relay owed for the queue sends this poll on at once.
        if relayable {
            if let Some(node) = self.take_owed(claim.organization_id, task_queue, namespace) {
                let _ = answer.send(Handed::RelayTo(node));
                return Waiting {
                    handoffs: self.clone(),
                    key,
                    id,
                    outcome: Some(outcome),
                };
            }
        }
        self.lock().entry(key.clone()).or_default().push(Entry {
            id,
            claim,
            relayable,
            answer,
        });
        Waiting {
            handoffs: self.clone(),
            key,
            id,
            outcome: Some(outcome),
        }
    }

    /// Take a waiting poll of `organization_id`'s `task_queue` in `namespace`
    /// to hand a run of that organization to:
    /// the longest waiting of the worker process `held_for`, which keeps the
    /// run's journal, when one of its polls waits, and otherwise the longest
    /// waiting. `None` when no poll waits.
    pub fn pick(
        &self,
        organization_id: Option<uuid::Uuid>,
        task_queue: &str,
        namespace: &str,
        held_for: Option<&str>,
    ) -> Option<Picked> {
        let mut queues = self.lock();
        let key = queue_key(organization_id, task_queue, namespace);
        let entries = queues.get_mut(&key)?;
        entries.retain(|entry| !entry.answer.is_closed());
        let at = held_for
            .and_then(|holder| {
                entries
                    .iter()
                    .position(|entry| entry.claim.worker_instance_id() == Some(holder))
            })
            .or(if entries.is_empty() { None } else { Some(0) })?;
        let entry = entries.remove(at);
        if entries.is_empty() {
            queues.remove(&key);
        }
        Some(Picked {
            claim: entry.claim,
            answer: entry.answer,
        })
    }

    /// Tell the longest waiting poll of `task_queue` in `namespace` that may
    /// be relayed, of `organization` (`Some`) or of any organization
    /// (`None`, when the runs' organization is not known), to relay itself
    /// to the engine `node`. `false` when no such poll waits.
    pub fn relay_one(
        &self,
        organization: Option<Option<uuid::Uuid>>,
        task_queue: &str,
        namespace: &str,
        node: &str,
    ) -> bool {
        let mut queues = self.lock();
        let keys: Vec<QueueKey> = match organization {
            Some(organization_id) => vec![queue_key(organization_id, task_queue, namespace)],
            None => queues
                .keys()
                .filter(|(_, queue, ns)| queue == task_queue && ns == namespace)
                .cloned()
                .collect(),
        };
        for key in keys {
            let Some(entries) = queues.get_mut(&key) else {
                continue;
            };
            entries.retain(|entry| !entry.answer.is_closed());
            let mut relayed = false;
            while let Some(at) = entries.iter().position(|entry| entry.relayable) {
                let entry = entries.remove(at);
                if entry.answer.send(Handed::RelayTo(node.to_string())).is_ok() {
                    relayed = true;
                    break;
                }
            }
            if entries.is_empty() {
                queues.remove(&key);
            }
            if relayed {
                return true;
            }
        }
        false
    }

    /// [`relay_one`](Self::relay_one), and when no poll may be relayed now,
    /// owe the relay to the next that would wait here ([`OWED_FOR`]).
    pub fn relay_or_owe(
        &self,
        organization: Option<Option<uuid::Uuid>>,
        task_queue: &str,
        namespace: &str,
        node: &str,
    ) {
        if !self.relay_one(organization, task_queue, namespace, node) {
            self.owe(organization, task_queue, namespace, node);
        }
    }

    /// Owe a relay to `node` for a poll of `task_queue` in `namespace`, of
    /// `organization` (`Some`) or of any (`None`): the next such poll that may
    /// be relayed, and would wait here, is sent there instead.
    pub fn owe(
        &self,
        organization: Option<Option<uuid::Uuid>>,
        task_queue: &str,
        namespace: &str,
        node: &str,
    ) {
        let mut owed = self.owed.lock().unwrap_or_else(|e| e.into_inner());
        owed.expire();
        let key: OwedKey = (organization, task_queue.to_string(), namespace.to_string());
        let since = Instant::now();
        let queue = owed.by_queue.entry(key.clone()).or_default();
        while queue.len() >= MAX_OWED {
            queue.pop_front();
        }
        queue.push_back(Owed {
            node: node.to_string(),
            since,
        });
        owed.order.push_back((key, since));
        owed.expire();
    }

    /// The engine the oldest relay owed for a poll of `organization_id`'s
    /// `task_queue` in `namespace` goes to, taken; `None` when none is owed.
    fn take_owed(
        &self,
        organization_id: Option<uuid::Uuid>,
        task_queue: &str,
        namespace: &str,
    ) -> Option<String> {
        let mut owed = self.owed.lock().unwrap_or_else(|e| e.into_inner());
        owed.expire();
        // Owed for this organization's queue, else for the queue of any.
        for organization in [Some(organization_id), None] {
            let key: OwedKey = (organization, task_queue.to_string(), namespace.to_string());
            let Some(queue) = owed.by_queue.get_mut(&key) else {
                continue;
            };
            let taken = queue.pop_front().map(|relay| relay.node);
            if queue.is_empty() {
                owed.by_queue.remove(&key);
            }
            if taken.is_some() {
                return taken;
            }
        }
        None
    }

    /// The queues with a poll waiting here that may be relayed, as
    /// (organization, task queue, namespace).
    pub fn relayable_queues(&self) -> Vec<(Option<uuid::Uuid>, String, String)> {
        self.lock()
            .iter()
            .filter(|(_, entries)| {
                entries
                    .iter()
                    .any(|entry| entry.relayable && !entry.answer.is_closed())
            })
            .map(|(key, _)| key.clone())
            .collect()
    }

    /// Whether a poll of `organization_id`'s `task_queue` in `namespace`
    /// waits here.
    pub fn has_waiting(
        &self,
        organization_id: Option<uuid::Uuid>,
        task_queue: &str,
        namespace: &str,
    ) -> bool {
        self.lock()
            .get(&queue_key(organization_id, task_queue, namespace))
            .is_some_and(|entries| entries.iter().any(|entry| !entry.answer.is_closed()))
    }

    /// Take the poll `id` out; `false` when it was picked already.
    fn leave(&self, key: &QueueKey, id: u64) -> bool {
        let mut queues = self.lock();
        let Some(entries) = queues.get_mut(key) else {
            return false;
        };
        let Some(at) = entries.iter().position(|entry| entry.id == id) else {
            return false;
        };
        entries.remove(at);
        if entries.is_empty() {
            queues.remove(key);
        }
        true
    }
}

/// A poll registered as waiting; see [`Handoffs::wait`].
pub struct Waiting {
    handoffs: Arc<Handoffs>,
    key: QueueKey,
    id: u64,
    outcome: Option<oneshot::Receiver<Handed>>,
}

impl Waiting {
    /// Resolves with what this poll is told once it has been picked: the
    /// outcome of a claim made for it, or where to relay itself. Pending
    /// until then.
    pub async fn handed(&mut self) -> Handed {
        match self.outcome.as_mut() {
            Some(outcome) => {
                let handed = outcome.await.unwrap_or(Handed::Claimed(None));
                self.outcome = None;
                handed
            }
            None => std::future::pending().await,
        }
    }

    /// Stop waiting. When the poll was picked already, wait for what it is
    /// told: the run claimed for it, which the poll answers with, or where
    /// to relay itself.
    pub async fn left(mut self) -> Handed {
        if self.handoffs.leave(&self.key, self.id) {
            return Handed::Claimed(None);
        }
        match self.outcome.take() {
            Some(outcome) => outcome.await.unwrap_or(Handed::Claimed(None)),
            None => Handed::Claimed(None),
        }
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        // Left without asking (the poll's caller gone): out of the registry.
        // Picked already, the dropped receiver tells the waker, which gives
        // the claim back.
        self.handoffs.leave(&self.key, self.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn claim(instance: &str) -> PollClaim {
        claim_of(None, instance)
    }

    fn claim_of(organization_id: Option<uuid::Uuid>, instance: &str) -> PollClaim {
        PollClaim {
            identity: format!("worker-{instance}"),
            version_id: None,
            organization_id,
            worker_instance_id: Some(instance.to_string()),
            step_ids: vec![],
            claim_term_secs: None,
        }
    }

    /// An announcement no poll could take is owed to the next poll that may
    /// be relayed, of its organization, and only once.
    #[tokio::test]
    async fn a_relay_no_poll_could_take_goes_to_the_next_that_waits() {
        let handoffs = Arc::new(Handoffs::new());
        let org = Some(uuid::Uuid::new_v4());
        handoffs.relay_or_owe(Some(org), "q", "ns", "node-b");

        // Not to a poll that may not be relayed, nor of another organization.
        let mut local = handoffs.wait("q", "ns", claim_of(org, "a"), false);
        let mut other = handoffs.wait("q", "ns", claim_of(None, "b"), true);
        let unanswered = tokio::time::timeout(Duration::from_millis(20), async {
            tokio::select! {
                _ = local.handed() => {}
                _ = other.handed() => {}
            }
        });
        assert!(unanswered.await.is_err(), "neither poll was owed the relay");

        let mut sent = handoffs.wait("q", "ns", claim_of(org, "c"), true);
        match sent.handed().await {
            Handed::RelayTo(node) => assert_eq!(node, "node-b"),
            other => panic!("the poll was told {other:?}"),
        }
        // Paid: the next poll waits.
        let mut next = handoffs.wait("q", "ns", claim_of(org, "d"), true);
        let waited = tokio::time::timeout(Duration::from_millis(20), next.handed());
        assert!(waited.await.is_err(), "the relay was owed once, not twice");
    }

    #[tokio::test]
    async fn only_queues_with_a_poll_that_may_be_relayed_are_listed() {
        let handoffs = Arc::new(Handoffs::new());
        let _local = handoffs.wait("local", "ns", claim("a"), false);
        let _sent = handoffs.wait("sent", "ns", claim("b"), true);
        assert_eq!(
            handoffs.relayable_queues(),
            vec![(None, "sent".to_string(), "ns".to_string())]
        );
    }

    /// One taken by a waiting poll is not owed as well.
    #[tokio::test]
    async fn a_relay_a_waiting_poll_took_is_not_owed() {
        let handoffs = Arc::new(Handoffs::new());
        let mut waiting = handoffs.wait("q", "ns", claim("a"), true);
        handoffs.relay_or_owe(None, "q", "ns", "node-b");
        assert!(matches!(waiting.handed().await, Handed::RelayTo(_)));
        assert!(handoffs.take_owed(None, "q", "ns").is_none());
    }

    #[tokio::test]
    async fn the_process_holding_the_run_is_picked_first_then_the_longest_waiting() {
        let handoffs = Arc::new(Handoffs::new());
        let _a = handoffs.wait("q", "ns", claim("a"), false);
        let _b = handoffs.wait("q", "ns", claim("b"), false);
        let _c = handoffs.wait("q", "ns", claim("c"), false);
        let picked = handoffs.pick(None, "q", "ns", Some("b")).expect("a poll");
        assert_eq!(picked.claim().worker_instance_id(), Some("b"));
        let picked = handoffs
            .pick(None, "q", "ns", Some("nobody"))
            .expect("a poll");
        assert_eq!(picked.claim().worker_instance_id(), Some("a"));
        assert!(handoffs.pick(None, "other", "ns", None).is_none());
    }

    #[tokio::test]
    async fn a_poll_that_leaves_is_not_picked() {
        let handoffs = Arc::new(Handoffs::new());
        let waiting = handoffs.wait("q", "ns", claim("a"), false);
        assert!(handoffs.has_waiting(None, "q", "ns"));
        assert!(waiting.left().await.run().is_none());
        assert!(!handoffs.has_waiting(None, "q", "ns"));
        assert!(handoffs.pick(None, "q", "ns", None).is_none());
        {
            let _dropped = handoffs.wait("q", "ns", claim("b"), false);
        }
        assert!(handoffs.pick(None, "q", "ns", None).is_none());
    }

    #[tokio::test]
    async fn a_poll_picked_as_it_leaves_still_gets_its_answer() {
        let handoffs = Arc::new(Handoffs::new());
        let waiting = handoffs.wait("q", "ns", claim("a"), false);
        let picked = handoffs.pick(None, "q", "ns", None).expect("a poll");
        let leaving = tokio::spawn(waiting.left());
        tokio::task::yield_now().await;
        picked.answer(None).expect("the poll is there");
        assert!(leaving.await.expect("left").run().is_none());
    }

    #[tokio::test]
    async fn a_poll_gone_before_its_answer_hands_the_answer_back() {
        let handoffs = Arc::new(Handoffs::new());
        let waiting = handoffs.wait("q", "ns", claim("a"), false);
        let picked = handoffs.pick(None, "q", "ns", None).expect("a poll");
        drop(waiting);
        // No run to give back: a missed claim is answered with nothing.
        assert!(picked.answer(None).is_ok());
    }

    #[tokio::test]
    async fn only_a_poll_that_may_be_relayed_is_told_where_to_go() {
        let handoffs = Arc::new(Handoffs::new());
        let _fixed = handoffs.wait("q", "ns", claim("a"), false);
        let mut relayable = handoffs.wait("q", "ns", claim("b"), true);
        assert!(handoffs.relay_one(Some(None), "q", "ns", "node-2"));
        match relayable.handed().await {
            Handed::RelayTo(node) => assert_eq!(node, "node-2"),
            other => panic!("told {other:?}"),
        }
        // None left that may be relayed; the other still waits for a run.
        assert!(!handoffs.relay_one(Some(None), "q", "ns", "node-2"));
        assert!(handoffs.has_waiting(None, "q", "ns"));
    }

    /// Two organizations poll queues of the same names. A run is handed only
    /// to a poll of its own organization, and a relay for one organization's
    /// runs moves only that organization's poll; one for runs of an
    /// organization not known may move either.
    #[tokio::test]
    async fn polls_are_kept_apart_by_organization() {
        let handoffs = Arc::new(Handoffs::new());
        let (a, b) = (Some(uuid::Uuid::new_v4()), Some(uuid::Uuid::new_v4()));
        let mut of_a = handoffs.wait("q", "ns", claim_of(a, "a"), true);
        let _of_b = handoffs.wait("q", "ns", claim_of(b, "b"), true);

        assert!(handoffs.has_waiting(a, "q", "ns"));
        assert!(!handoffs.has_waiting(None, "q", "ns"));
        assert!(handoffs.pick(None, "q", "ns", None).is_none());
        let picked = handoffs.pick(b, "q", "ns", Some("a")).expect("b's poll");
        assert_eq!(picked.claim().organization_id(), b);
        drop(picked);

        assert!(!handoffs.relay_one(Some(b), "q", "ns", "node-2"));
        assert!(handoffs.relay_one(Some(a), "q", "ns", "node-2"));
        assert!(matches!(of_a.handed().await, Handed::RelayTo(_)));

        let _again = handoffs.wait("q", "ns", claim_of(b, "b2"), true);
        assert!(handoffs.relay_one(None, "q", "ns", "node-3"));
    }

    /// Relays owed for queues nobody polls here go once they expire, and no
    /// more than [`MAX_OWED_TOTAL`] are held at once, whatever queues the
    /// announcements name.
    #[tokio::test]
    async fn relays_owed_for_queues_never_polled_are_bounded_and_expire() {
        let handoffs = Handoffs::new();
        let org = Some(Some(uuid::Uuid::from_u128(7)));
        for i in 0..MAX_OWED_TOTAL * 2 {
            handoffs.relay_or_owe(org, &format!("queue-{i}"), "default", "orcher-0");
        }
        {
            let owed = handoffs.owed.lock().unwrap();
            assert_eq!(owed.by_queue.len(), MAX_OWED_TOTAL);
            assert!(owed.order.len() <= MAX_OWED_TOTAL);
            // The newest are kept.
            assert!(!owed.by_queue.contains_key(&(
                org,
                "queue-0".to_string(),
                "default".to_string()
            )));
        }
        // As if they were owed longer ago than OWED_FOR.
        {
            let mut owed = handoffs.owed.lock().unwrap();
            let past = |t: Instant| t.checked_sub(OWED_FOR + Duration::from_secs(1)).unwrap();
            for queue in owed.by_queue.values_mut() {
                for relay in queue.iter_mut() {
                    relay.since = past(relay.since);
                }
            }
            for (_, since) in owed.order.iter_mut() {
                *since = past(*since);
            }
        }
        // Any owe or take lets the expired go, not only one of their queue.
        handoffs.owe(org, "other", "default", "orcher-0");
        let owed = handoffs.owed.lock().unwrap();
        assert_eq!(owed.by_queue.len(), 1);
        assert_eq!(owed.order.len(), 1);
    }

    /// Relays owed for one organization's queue are not pushed out by
    /// another's announcements for the same names, nor taken by its polls.
    #[tokio::test]
    async fn one_organizations_announcements_leave_anothers_relays_owed() {
        let handoffs = Handoffs::new();
        let (a, b) = (Some(uuid::Uuid::new_v4()), Some(uuid::Uuid::new_v4()));
        handoffs.relay_or_owe(Some(a), "default", "default", "orcher-a");
        for _ in 0..MAX_OWED * 2 {
            handoffs.relay_or_owe(Some(b), "default", "default", "orcher-b");
        }
        assert_eq!(
            handoffs.take_owed(a, "default", "default").as_deref(),
            Some("orcher-a")
        );
        assert!(handoffs.take_owed(a, "default", "default").is_none());
        assert_eq!(
            handoffs.take_owed(b, "default", "default").as_deref(),
            Some("orcher-b")
        );
    }

    /// A relay owed for a poll of any organization goes to the first that
    /// comes, after that organization's own.
    #[tokio::test]
    async fn a_relay_owed_for_any_organization_goes_to_the_first_poll() {
        let handoffs = Handoffs::new();
        let (a, b) = (Some(uuid::Uuid::new_v4()), Some(uuid::Uuid::new_v4()));
        handoffs.owe(None, "q", "ns", "orcher-any");
        handoffs.owe(Some(a), "q", "ns", "orcher-a");
        assert_eq!(
            handoffs.take_owed(a, "q", "ns").as_deref(),
            Some("orcher-a")
        );
        assert_eq!(
            handoffs.take_owed(b, "q", "ns").as_deref(),
            Some("orcher-any")
        );
        assert!(handoffs.take_owed(a, "q", "ns").is_none());
    }
}
