//! Weighted turns on a queue with a backlog (#12, fairness step 3): between
//! the organizations with work waiting, and between each one's fairness
//! keys.
//!
//! A claim used to take a queue's ready work highest priority first, then
//! oldest first, so one key's burst was served whole before a key that
//! arrived after it. With turns, a claim on a queue where several keys have
//! ready work takes the key whose turn it is, then that key's oldest work of
//! its highest priority, through an index that leads with the key: no claim
//! reads past another key's rows.
//!
//! A turn is a key of one organization: two organizations naming their keys
//! alike take their turns apart. A claim for a worker serving every
//! organization takes the organization whose turn it is first, and only then
//! one of that organization's keys. Priority and weight order work within an
//! organization: its keys whose highest ready priority is higher go first,
//! and its keys share its turns by their weights. Neither orders work across
//! organizations, which take their turns one piece of work at a time. A
//! claim for one organization, or on a queue whose work is all of one, takes
//! turns between keys alone, priority first, as before.
//!
//! Whose turn it is follows virtual time, as in weighted fair queueing: each
//! handout moves its key's clock on by `1 / weight`, and its organization's
//! by 1, and the lowest clock goes next. A key or an organization that has
//! had no ready work restarts at the lowest clock among those that have, so
//! it can't bank credit while idle.
//!
//! The clocks are kept by each engine for its own claims, and the keys with
//! ready work on a queue are read from the database at most every
//! [`KEYS_EVERY`] per queue. Shares are therefore approximate across
//! engines, and a key that starts having work is seen within that interval;
//! until then the claim falls back to the queue's plain order, so its work
//! is never stranded.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use uuid::Uuid;

/// How long a queue's list of keys with ready work is trusted.
pub const KEYS_EVERY: Duration = Duration::from_millis(250);

/// The most keys a claim tries, in turn order, before it falls back to the
/// queue's plain order. Each try is one indexed read of one key.
pub const MAX_TRIES: usize = 4;

/// The most keys read for one queue. Each organization with ready work is
/// read first, up to this many; then each one's keys, up to its even part
/// of this many (at least one). An organization with more keys than its
/// part takes turns among its first ones, by key order, and serves the
/// rest in its plain order. Where more organizations than this have ready
/// work, each read starts after the last one the read before listed, so
/// that all of them take turns, a list at a time.
pub const MAX_KEYS: i64 = 256;

/// How many keys of each organization a queue's list holds, with
/// `organizations` organizations in it.
pub fn keys_per_organization(organizations: usize) -> i64 {
    (MAX_KEYS / i64::try_from(organizations.max(1)).unwrap_or(MAX_KEYS)).max(1)
}

/// How long the turns of a queue no claim reads are kept: past this, its
/// workers are gone, and a queue's turns start afresh, at level clocks, when
/// one comes back.
pub const QUEUE_IDLE: Duration = Duration::from_secs(300);

/// How often queues idle past [`QUEUE_IDLE`] are looked for.
const SWEEP_EVERY: Duration = Duration::from_secs(60);

/// A key with ready work: its name, the highest priority it has ready, and
/// the organization it belongs to (`None` for work of none).
pub type ReadyKey = (String, i32, Option<Uuid>);

/// A key as a read of a queue's keys returns it: its name, highest ready
/// priority and organization; then the read's round (0 for organizations
/// after where the last read stopped, 1 for those from the first), the
/// organization as text, and how many organizations the read listed.
pub type ListedKey = (String, Option<i32>, Option<Uuid>, i32, String, i64);

/// A turn: a key of one organization.
pub type Turn = (Option<Uuid>, String);

/// A queue's keys with ready work.
#[derive(Debug, Default)]
struct Queue {
    keys: Vec<ReadyKey>,
    read_at: Option<Instant>,
    /// The organization, as text, after which the next read starts listing
    /// organizations: empty to start at the first.
    organizations_from: String,
}

/// Each turn's and each organization's virtual clock on one queue.
#[derive(Debug, Default)]
struct Clocks {
    by_key: HashMap<Turn, f64>,
    by_organization: HashMap<Option<Uuid>, f64>,
}

/// The lowest of `clocks` for `names`, or 0 with none.
fn floor<K: Eq + std::hash::Hash>(clocks: &HashMap<K, f64>, names: impl Iterator<Item = K>) -> f64 {
    names
        .filter_map(|name| clocks.get(&name).copied())
        .reduce(f64::min)
        .unwrap_or(0.0)
}

/// Turns between keys, per `(organization scope, namespace, task queue)`.
#[derive(Debug, Default)]
pub struct FairTurns {
    queues: Mutex<HashMap<QueueId, (Queue, Clocks)>>,
    /// When queues idle past [`QUEUE_IDLE`] were last forgotten.
    swept: Mutex<Option<Instant>>,
}

/// A queue as a claim sees it: the organization the poll is scoped to
/// (`None` for any), its namespace and its name.
type QueueId = (Option<Uuid>, String, String);

/// A turn as turns are chosen: its key, ready priority, organization, and
/// the key's and organization's clocks.
#[derive(Clone)]
struct Candidate {
    key: String,
    priority: i32,
    organization: Option<Uuid>,
    clock: f64,
    organization_clock: f64,
}

impl Candidate {
    fn turn(&self) -> Turn {
        (self.organization, self.key.clone())
    }
}

/// The candidates in turn order. With one organization among them, highest
/// priority first, then lowest clock, then by name so that engines agree on
/// ties. With several, the organizations take turns by their clocks, each
/// offering its own keys in that order: its first key, then the next
/// organization's first, and so on.
fn in_turn_order(mut keys: Vec<Candidate>) -> Vec<Candidate> {
    keys.sort_by(|a, b| {
        b.priority
            .cmp(&a.priority)
            .then(a.clock.total_cmp(&b.clock))
            .then_with(|| a.key.cmp(&b.key))
    });
    let mut organizations: Vec<(Option<Uuid>, f64)> = Vec::new();
    for key in &keys {
        if !organizations.iter().any(|(o, _)| *o == key.organization) {
            organizations.push((key.organization, key.organization_clock));
        }
    }
    if organizations.len() < 2 {
        return keys;
    }
    organizations.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    let mut by_organization: Vec<VecDeque<Candidate>> = organizations
        .iter()
        .map(|(o, _)| {
            keys.iter()
                .filter(|k| k.organization == *o)
                .cloned()
                .collect()
        })
        .collect();
    let mut ordered = Vec::with_capacity(keys.len());
    while ordered.len() < keys.len() {
        for queue in &mut by_organization {
            if let Some(key) = queue.pop_front() {
                ordered.push(key);
            }
        }
    }
    ordered
}

impl FairTurns {
    /// Whether the keys with ready work on this queue should be read again
    /// before the next claim.
    pub fn stale(&self, organization_id: Option<Uuid>, namespace: &str, task_queue: &str) -> bool {
        let queues = self.queues.lock().unwrap_or_else(|p| p.into_inner());
        match queues.get(&(
            organization_id,
            namespace.to_string(),
            task_queue.to_string(),
        )) {
            Some((queue, _)) => queue.read_at.is_none_or(|at| at.elapsed() >= KEYS_EVERY),
            None => true,
        }
    }

    /// The keys with ready work on this queue, as just read, with the
    /// highest priority each has ready, all of one organization (or of
    /// none): see [`set_ready_keys`](Self::set_ready_keys).
    pub fn set_keys(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        task_queue: &str,
        keys: Vec<(String, i32)>,
    ) {
        self.set_ready_keys(
            organization_id,
            namespace,
            task_queue,
            keys.into_iter()
                .map(|(k, p)| (k, p, organization_id))
                .collect(),
        );
    }

    /// The keys with ready work on this queue, as just read, each with the
    /// highest priority it has ready and its organization. A turn or an
    /// organization new to the list starts at the lowest clock among those
    /// in it; one no longer in it is forgotten.
    pub fn set_ready_keys(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        task_queue: &str,
        keys: Vec<ReadyKey>,
    ) {
        let sweep = {
            let mut swept = self.swept.lock().unwrap_or_else(|p| p.into_inner());
            let due = swept.is_none_or(|at| at.elapsed() >= SWEEP_EVERY);
            if due {
                *swept = Some(Instant::now());
            }
            due
        };
        let mut queues = self.queues.lock().unwrap_or_else(|p| p.into_inner());
        if sweep {
            queues
                .retain(|_, (queue, _)| queue.read_at.is_some_and(|at| at.elapsed() < QUEUE_IDLE));
        }
        let (queue, clocks) = queues
            .entry((
                organization_id,
                namespace.to_string(),
                task_queue.to_string(),
            ))
            .or_default();
        let turns: Vec<Turn> = keys.iter().map(|(k, _, o)| (*o, k.clone())).collect();
        // A new key starts at the lowest clock of its own organization's
        // keys, which are the only ones it takes turns with.
        let mut key_floors: HashMap<Option<Uuid>, f64> = HashMap::new();
        for turn in &turns {
            if let Some(clock) = clocks.by_key.get(turn) {
                key_floors
                    .entry(turn.0)
                    .and_modify(|f| *f = f.min(*clock))
                    .or_insert(*clock);
            }
        }
        let organization_floor = floor(&clocks.by_organization, keys.iter().map(|(_, _, o)| *o));
        clocks.by_key.retain(|turn, _| turns.contains(turn));
        clocks
            .by_organization
            .retain(|organization, _| keys.iter().any(|(_, _, o)| o == organization));
        for turn in turns {
            clocks
                .by_organization
                .entry(turn.0)
                .or_insert(organization_floor);
            let key_floor = key_floors.get(&turn.0).copied().unwrap_or(0.0);
            clocks.by_key.entry(turn).or_insert(key_floor);
        }
        queue.keys = keys;
        queue.read_at = Some(Instant::now());
    }

    /// Where the next read of this queue's keys starts listing
    /// organizations: after this one, as text; empty for the first.
    pub fn organizations_from(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        task_queue: &str,
    ) -> String {
        let queues = self.queues.lock().unwrap_or_else(|p| p.into_inner());
        queues
            .get(&(
                organization_id,
                namespace.to_string(),
                task_queue.to_string(),
            ))
            .map(|(queue, _)| queue.organizations_from.clone())
            .unwrap_or_default()
    }

    /// The read just made listed as many organizations as it may, the last
    /// being `last`: the next starts after it. `None` where it listed every
    /// one: the next starts at the first.
    pub fn set_organizations_from(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        task_queue: &str,
        last: Option<String>,
    ) {
        let mut queues = self.queues.lock().unwrap_or_else(|p| p.into_inner());
        let (queue, _) = queues
            .entry((
                organization_id,
                namespace.to_string(),
                task_queue.to_string(),
            ))
            .or_default();
        queue.organizations_from = last.unwrap_or_default();
    }

    /// The candidates of this queue, leaving out `blocked`, in no order;
    /// `None` when fewer than two keys have ready work.
    fn candidates(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        task_queue: &str,
        blocked: &[Turn],
    ) -> Option<Vec<Candidate>> {
        let queues = self.queues.lock().unwrap_or_else(|p| p.into_inner());
        let (queue, clocks) = queues.get(&(
            organization_id,
            namespace.to_string(),
            task_queue.to_string(),
        ))?;
        if queue.keys.len() < 2 {
            return None;
        }
        Some(
            queue
                .keys
                .iter()
                .filter(|(key, _, organization)| {
                    !blocked.iter().any(|(o, k)| o == organization && k == key)
                })
                .map(|(key, priority, organization)| Candidate {
                    key: key.clone(),
                    priority: *priority,
                    organization: *organization,
                    clock: clocks
                        .by_key
                        .get(&(*organization, key.clone()))
                        .copied()
                        .unwrap_or(0.0),
                    organization_clock: clocks
                        .by_organization
                        .get(organization)
                        .copied()
                        .unwrap_or(0.0),
                })
                .collect(),
        )
    }

    /// The turns to try, in turn order, leaving out `blocked`: the
    /// organization whose turn it is first, and within an organization its
    /// highest ready priority first, then lowest clock, then by name so that
    /// engines agree on ties. `None` when fewer than two keys have ready
    /// work, where turns change nothing and the queue's plain order serves.
    pub fn order(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        task_queue: &str,
        blocked: &[Turn],
    ) -> Option<Vec<Turn>> {
        let keys = self.candidates(organization_id, namespace, task_queue, blocked)?;
        Some(
            in_turn_order(keys)
                .iter()
                .take(MAX_TRIES)
                .map(Candidate::turn)
                .collect(),
        )
    }

    /// How a claim of up to `n` pieces at once splits them between the
    /// turns, as `n` claims of one piece each would take them: each piece
    /// goes to the turn [`order`](Self::order) would name first, whose clock
    /// and organization's clock then move on by 1. A turn given no piece is
    /// left out; at most [`MAX_TRIES`] are given any.
    ///
    /// Each comes with the lowest priority it should take: the priority that
    /// won it its turns where it took them from other keys of its own
    /// organization, so that its lower-priority work does not ride on that
    /// turn, and none (`i32::MIN`) where it took them from another
    /// organization's, whose turns priority has no part in. `None` where
    /// `order` gives none. Nothing is moved on here: that is for
    /// [`served`](Self::served), with what was taken.
    pub fn shares(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        task_queue: &str,
        blocked: &[Turn],
        n: usize,
    ) -> Option<Vec<(Turn, usize, i32)>> {
        let start = self.candidates(organization_id, namespace, task_queue, blocked)?;
        let mut keys = start.clone();
        let mut given: HashMap<Turn, usize> = HashMap::new();
        for _ in 0..n {
            let ordered = in_turn_order(keys.clone());
            let Some(next) = ordered.first() else {
                break;
            };
            let turn = next.turn();
            if !given.contains_key(&turn) && given.len() >= MAX_TRIES {
                break;
            }
            *given.entry(turn.clone()).or_default() += 1;
            for candidate in &mut keys {
                if candidate.turn() == turn {
                    candidate.clock += 1.0;
                }
                if candidate.organization == turn.0 {
                    candidate.organization_clock += 1.0;
                }
            }
        }
        let mut organizations: Vec<Option<Uuid>> = Vec::new();
        for key in &keys {
            if !organizations.contains(&key.organization) {
                organizations.push(key.organization);
            }
        }
        let mut shares = Vec::new();
        for key in in_turn_order(start) {
            let turn = key.turn();
            if let Some(n) = given.get(&turn) {
                let own_keys = keys
                    .iter()
                    .filter(|k| k.organization == key.organization)
                    .count();
                let lowest = if organizations.len() > 1 && own_keys == 1 {
                    i32::MIN
                } else {
                    key.priority
                };
                shares.push((turn, *n, lowest));
            }
        }
        Some(shares)
    }

    /// One piece of `key`'s work of `organization`, at `weight`, was handed
    /// out from this queue: the turn's clock moves on by `1 / weight`, and
    /// the organization's by 1, since weight orders only an organization's
    /// own keys. A turn whose last ready piece this was keeps its place
    /// until the list is read again.
    pub fn served(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        task_queue: &str,
        organization: Option<Uuid>,
        key: &str,
        weight: Option<f32>,
    ) {
        let weight = f64::from(weight.filter(|w| *w > 0.0).unwrap_or(1.0));
        let mut queues = self.queues.lock().unwrap_or_else(|p| p.into_inner());
        if let Some((_, clocks)) = queues.get_mut(&(
            organization_id,
            namespace.to_string(),
            task_queue.to_string(),
        )) {
            if let Some(clock) = clocks.by_key.get_mut(&(organization, key.to_string())) {
                *clock += 1.0 / weight;
            }
            if let Some(clock) = clocks.by_organization.get_mut(&organization) {
                *clock += 1.0;
            }
        }
    }

    /// A claim through a turn found nothing: its work is gone, claimed
    /// elsewhere, or not yet due. It is dropped from the list until the list
    /// is read again, so the next claims don't try it first.
    pub fn found_none(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        task_queue: &str,
        turn: &Turn,
    ) {
        let mut queues = self.queues.lock().unwrap_or_else(|p| p.into_inner());
        if let Some((queue, _)) = queues.get_mut(&(
            organization_id,
            namespace.to_string(),
            task_queue.to_string(),
        )) {
            queue
                .keys
                .retain(|(k, _, o)| !(*o == turn.0 && *k == turn.1));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys(names: &[&str]) -> Vec<(String, i32)> {
        names.iter().map(|k| (k.to_string(), 0)).collect()
    }

    /// A turn of no organization's.
    fn t(key: &str) -> Turn {
        (None, key.to_string())
    }

    /// A turn of organization `o`.
    fn of(o: u128, key: &str) -> Turn {
        (Some(Uuid::from_u128(o)), key.to_string())
    }

    fn owned(keys: &[(&str, i32, u128)]) -> Vec<ReadyKey> {
        keys.iter()
            .map(|(k, p, o)| (k.to_string(), *p, Some(Uuid::from_u128(*o))))
            .collect()
    }

    fn serve(turns: &FairTurns, turn: &Turn, weight: Option<f32>) {
        turns.served(None, "ns", "q", turn.0, &turn.1, weight);
    }

    /// Takes the next turn, as a claim of one piece would.
    fn take(turns: &FairTurns) -> Turn {
        let next = turns.order(None, "ns", "q", &[]).unwrap()[0].clone();
        serve(turns, &next, None);
        next
    }

    #[test]
    fn one_key_takes_no_turns() {
        let turns = FairTurns::default();
        turns.set_keys(None, "ns", "q", keys(&["a"]));
        assert_eq!(turns.order(None, "ns", "q", &[]), None);
    }

    #[test]
    fn a_claim_of_several_splits_them_as_that_many_turns_would() {
        let turns = FairTurns::default();
        turns.set_keys(None, "ns", "q", keys(&["a", "b"]));
        assert_eq!(
            turns.shares(None, "ns", "q", &[], 5),
            Some(vec![(t("a"), 3, 0), (t("b"), 2, 0)])
        );
        // b was served less: it catches up first.
        serve(&turns, &t("a"), None);
        serve(&turns, &t("a"), None);
        assert_eq!(
            turns.shares(None, "ns", "q", &[], 2),
            Some(vec![(t("b"), 2, 0)])
        );
        // A blocked key is given none.
        assert_eq!(
            turns.shares(None, "ns", "q", &[t("b")], 2),
            Some(vec![(t("a"), 2, 0)])
        );
    }

    #[test]
    fn a_claim_of_several_gives_the_higher_priority_all_it_can() {
        let turns = FairTurns::default();
        turns.set_keys(
            None,
            "ns",
            "q",
            vec![("low".to_string(), 0), ("high".to_string(), 5)],
        );
        assert_eq!(
            turns.shares(None, "ns", "q", &[], 4),
            Some(vec![(t("high"), 4, 5)])
        );
    }

    #[test]
    fn keys_alternate_at_equal_weight() {
        let turns = FairTurns::default();
        turns.set_keys(None, "ns", "q", keys(&["a", "b"]));
        let served: Vec<Turn> = (0..6).map(|_| take(&turns)).collect();
        assert_eq!(served, [t("a"), t("b"), t("a"), t("b"), t("a"), t("b")]);
    }

    #[test]
    fn a_key_is_served_in_proportion_to_its_weight() {
        let turns = FairTurns::default();
        turns.set_keys(None, "ns", "q", keys(&["heavy", "light"]));
        let mut heavy = 0;
        for _ in 0..300 {
            let next = turns.order(None, "ns", "q", &[]).unwrap()[0].clone();
            let weight = if next == t("heavy") { 2.0 } else { 1.0 };
            serve(&turns, &next, Some(weight));
            heavy += usize::from(next == t("heavy"));
        }
        assert_eq!(heavy, 200);
    }

    #[test]
    fn a_key_that_arrives_late_starts_level_and_banks_nothing() {
        let turns = FairTurns::default();
        turns.set_keys(None, "ns", "q", keys(&["a", "b"]));
        for _ in 0..100 {
            take(&turns);
        }
        turns.set_keys(None, "ns", "q", keys(&["a", "b", "c"]));
        let served: Vec<Turn> = (0..6).map(|_| take(&turns)).collect();
        // c joins at the others' clock: one turn each, not 100 in a row.
        assert_eq!(served.iter().filter(|k| **k == t("c")).count(), 2);
    }

    #[test]
    fn higher_priority_goes_first_whatever_the_clocks() {
        let turns = FairTurns::default();
        turns.set_keys(
            None,
            "ns",
            "q",
            vec![("low".to_string(), 0), ("high".to_string(), 5)],
        );
        for _ in 0..3 {
            serve(&turns, &t("high"), None);
        }
        assert_eq!(turns.order(None, "ns", "q", &[]).unwrap()[0], t("high"));
    }

    #[test]
    fn blocked_keys_and_keys_found_empty_are_skipped() {
        let turns = FairTurns::default();
        turns.set_keys(None, "ns", "q", keys(&["a", "b", "c"]));
        assert_eq!(
            turns.order(None, "ns", "q", &[t("a")]).unwrap(),
            [t("b"), t("c")]
        );
        turns.found_none(None, "ns", "q", &t("b"));
        assert_eq!(turns.order(None, "ns", "q", &[]).unwrap(), [t("a"), t("c")]);
    }

    #[test]
    fn a_queue_is_read_again_once_its_list_is_old() {
        let turns = FairTurns::default();
        assert!(turns.stale(None, "ns", "q"));
        turns.set_keys(None, "ns", "q", keys(&["a", "b"]));
        assert!(!turns.stale(None, "ns", "q"));
        assert!(turns.stale(None, "ns", "other"));
    }

    #[test]
    fn organizations_take_turns_whatever_their_priority() {
        let turns = FairTurns::default();
        turns.set_ready_keys(None, "ns", "q", owned(&[("a", 9, 1), ("b", 0, 2)]));
        assert_eq!(
            turns.order(None, "ns", "q", &[]).unwrap(),
            [of(1, "a"), of(2, "b")]
        );
        serve(&turns, &of(1, "a"), None);
        assert_eq!(turns.order(None, "ns", "q", &[]).unwrap()[0], of(2, "b"));
        // Shares between organizations take any priority of theirs.
        assert_eq!(
            turns.shares(None, "ns", "q", &[], 3),
            Some(vec![(of(2, "b"), 2, i32::MIN), (of(1, "a"), 1, i32::MIN)])
        );
    }

    #[test]
    fn organizations_take_turns_whatever_their_weight() {
        let turns = FairTurns::default();
        turns.set_ready_keys(None, "ns", "q", owned(&[("a", 0, 1), ("b", 0, 2)]));
        let mut of_b = 0;
        for _ in 0..10 {
            let next = turns.order(None, "ns", "q", &[]).unwrap()[0].clone();
            let weight = if next == of(1, "a") { 1000.0 } else { 1.0 };
            serve(&turns, &next, Some(weight));
            of_b += usize::from(next == of(2, "b"));
        }
        assert_eq!(of_b, 5);
    }

    #[test]
    fn priority_orders_the_keys_of_one_organization() {
        let turns = FairTurns::default();
        turns.set_ready_keys(
            None,
            "ns",
            "q",
            owned(&[("low", 0, 1), ("high", 5, 1), ("other", 0, 2)]),
        );
        assert_eq!(
            turns.order(None, "ns", "q", &[]).unwrap(),
            [of(1, "high"), of(2, "other"), of(1, "low")]
        );
        // Its turns go to its highest priority, at that priority.
        assert_eq!(
            turns.shares(None, "ns", "q", &[], 4),
            Some(vec![(of(1, "high"), 2, 5), (of(2, "other"), 2, i32::MIN)])
        );
    }

    #[test]
    fn an_organization_with_many_keys_gets_one_turn_of_its_own() {
        let turns = FairTurns::default();
        turns.set_ready_keys(
            None,
            "ns",
            "q",
            owned(&[("a1", 0, 1), ("a2", 0, 1), ("a3", 0, 1), ("b", 0, 2)]),
        );
        let of_b = (0..8).filter(|_| take(&turns) == of(2, "b")).count();
        assert_eq!(of_b, 4);
    }

    #[test]
    fn keys_two_organizations_name_alike_are_turns_apart() {
        let turns = FairTurns::default();
        turns.set_ready_keys(
            None,
            "ns",
            "q",
            owned(&[("shared", 0, 1), ("shared", 0, 2)]),
        );
        assert_eq!(
            turns.order(None, "ns", "q", &[of(1, "shared")]).unwrap(),
            [of(2, "shared")]
        );
        let served: Vec<Turn> = (0..4).map(|_| take(&turns)).collect();
        assert_eq!(
            served,
            [
                of(1, "shared"),
                of(2, "shared"),
                of(1, "shared"),
                of(2, "shared")
            ]
        );
    }

    #[test]
    fn each_organization_gets_its_part_of_the_keys_read() {
        assert_eq!(keys_per_organization(0), MAX_KEYS);
        assert_eq!(keys_per_organization(1), MAX_KEYS);
        assert_eq!(keys_per_organization(2), MAX_KEYS / 2);
        assert_eq!(keys_per_organization(1000), 1);
    }

    #[test]
    fn a_new_key_starts_level_with_its_own_organizations_keys() {
        let turns = FairTurns::default();
        turns.set_ready_keys(None, "ns", "q", owned(&[("a", 0, 1), ("b", 0, 2)]));
        // Both organizations served alike; organization 2's key by a heavy
        // weight, so its clock is far behind organization 1's key's.
        for _ in 0..50 {
            serve(&turns, &of(1, "a"), None);
            serve(&turns, &of(2, "b"), Some(1000.0));
        }
        turns.set_ready_keys(
            None,
            "ns",
            "q",
            owned(&[("a", 0, 1), ("b", 0, 2), ("new", 0, 1)]),
        );
        // Of organization 1's next turns, the new key takes every other one,
        // not the next 50.
        let mut of_new = 0;
        for _ in 0..8 {
            let next = take(&turns);
            of_new += usize::from(next == of(1, "new"));
        }
        assert_eq!(of_new, 2);
    }

    #[test]
    fn organizations_are_listed_on_from_where_the_last_read_stopped() {
        let turns = FairTurns::default();
        assert_eq!(turns.organizations_from(None, "ns", "q"), "");
        turns.set_ready_keys(None, "ns", "q", owned(&[("a", 0, 1), ("b", 0, 2)]));
        turns.set_organizations_from(None, "ns", "q", Some("x".to_string()));
        assert_eq!(turns.organizations_from(None, "ns", "q"), "x");
        turns.set_organizations_from(None, "ns", "q", None);
        assert_eq!(turns.organizations_from(None, "ns", "q"), "");
    }
}
