//! Weighted turns between fairness keys on a queue with a backlog (#12,
//! fairness step 3), and between the organizations they belong to.
//!
//! A claim used to take a queue's ready work highest priority first, then
//! oldest first, so one key's burst was served whole before a key that
//! arrived after it. With turns, a claim on a queue where several keys have
//! ready work takes the key whose turn it is, then that key's oldest work of
//! its highest priority, through an index that leads with the key: no claim
//! reads past another key's rows.
//!
//! Whose turn it is follows virtual time, as in weighted fair queueing: each
//! handout moves its key's clock on by `1 / weight`, and the key with the
//! lowest clock goes next, so over a backlog each key is served in proportion
//! to its weight. A key that has had no ready work restarts at the lowest
//! clock among the keys that have, so it can't bank credit while idle.
//!
//! Keys belong to organizations. A claim for a worker serving every
//! organization takes turns between the organizations first, by a clock of
//! each organization's own moved on the same way (#403), and only then
//! between that organization's keys. Priority orders work within an
//! organization: its keys whose highest ready priority is higher go before
//! its keys whose is lower. It never orders work across organizations, so
//! no tenant's choice of priority puts its work ahead of another tenant's.
//! A claim for one organization, or on a queue whose keys all belong to one,
//! takes turns between keys alone, priority first, as before.
//!
//! The clocks are kept by each engine for its own claims, and the keys with
//! ready work on a queue are read from the database at most every
//! [`KEYS_EVERY`] per queue. Shares are therefore approximate across
//! engines, and a key that starts having work is seen within that interval;
//! until then the claim falls back to the queue's plain order, so its work
//! is never stranded.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use uuid::Uuid;

/// How long a queue's list of keys with ready work is trusted.
pub const KEYS_EVERY: Duration = Duration::from_millis(250);

/// The most keys a claim tries, in turn order, before it falls back to the
/// queue's plain order. Each try is one indexed read of one key.
pub const MAX_TRIES: usize = 4;

/// The most keys read for one queue. A queue with more keys than this
/// takes turns among the first ones, by key order, and serves the rest in
/// its plain order.
pub const MAX_KEYS: i64 = 256;

/// How long the turns of a queue no claim reads are kept: past this, its
/// workers are gone, and a queue's turns start afresh, at level clocks, when
/// one comes back.
pub const QUEUE_IDLE: Duration = Duration::from_secs(300);

/// A key with ready work: its name, the highest priority it has ready, and
/// the organization it belongs to (`None` for work of none).
pub type ReadyKey = (String, i32, Option<Uuid>);

/// A queue's keys with ready work.
#[derive(Debug, Default)]
struct Queue {
    keys: Vec<ReadyKey>,
    read_at: Option<Instant>,
}

/// Each key's and each organization's virtual clock on one queue.
#[derive(Debug, Default)]
struct Clocks {
    by_key: HashMap<String, f64>,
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

/// How often queues idle past [`QUEUE_IDLE`] are looked for.
const SWEEP_EVERY: Duration = Duration::from_secs(60);

/// A queue as a claim sees it: the organization the poll is scoped to
/// (`None` for any), its namespace and its name.
type QueueId = (Option<Uuid>, String, String);

/// A key as turns are chosen: its name, ready priority, organization, and
/// the key's and organization's clocks.
#[derive(Clone)]
struct Candidate {
    key: String,
    priority: i32,
    organization: Option<Uuid>,
    clock: f64,
    organization_clock: f64,
}

/// The candidates in turn order. With one organization among them, highest
/// priority first, then lowest clock, then by name so that engines agree on
/// ties. With several, the organizations take turns by their clocks, each
/// offering its own keys in that order: its first key, then the next
/// organization's first, and so on.
fn in_turn_order(mut keys: Vec<Candidate>) -> Vec<Candidate> {
    let within = |a: &Candidate, b: &Candidate| {
        b.priority
            .cmp(&a.priority)
            .then(a.clock.total_cmp(&b.clock))
            .then_with(|| a.key.cmp(&b.key))
    };
    keys.sort_by(within);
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
    let mut by_organization: Vec<std::collections::VecDeque<Candidate>> = organizations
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
    /// highest priority it has ready and its organization. A key or an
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
        let key_floor = floor(&clocks.by_key, keys.iter().map(|(k, _, _)| k.clone()));
        let organization_floor = floor(&clocks.by_organization, keys.iter().map(|(_, _, o)| *o));
        clocks
            .by_key
            .retain(|key, _| keys.iter().any(|(k, _, _)| k == key));
        clocks
            .by_organization
            .retain(|organization, _| keys.iter().any(|(_, _, o)| o == organization));
        for (key, _, organization) in &keys {
            clocks.by_key.entry(key.clone()).or_insert(key_floor);
            clocks
                .by_organization
                .entry(*organization)
                .or_insert(organization_floor);
        }
        queue.keys = keys;
        queue.read_at = Some(Instant::now());
    }

    /// The candidates of this queue, leaving out `blocked`, in no order;
    /// `None` when fewer than two keys have ready work.
    fn candidates(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        task_queue: &str,
        blocked: &[String],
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
                .filter(|(key, _, _)| !blocked.contains(key))
                .map(|(key, priority, organization)| Candidate {
                    key: key.clone(),
                    priority: *priority,
                    organization: *organization,
                    clock: clocks.by_key.get(key).copied().unwrap_or(0.0),
                    organization_clock: clocks
                        .by_organization
                        .get(organization)
                        .copied()
                        .unwrap_or(0.0),
                })
                .collect(),
        )
    }

    /// The keys to try, in turn order, leaving out `blocked`: the
    /// organization whose turn it is first, and within an organization its
    /// highest ready priority first, then lowest clock, then by name so that
    /// engines agree on ties. `None` when fewer than two keys have ready
    /// work, where turns change nothing and the queue's plain order serves.
    pub fn order(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        task_queue: &str,
        blocked: &[String],
    ) -> Option<Vec<String>> {
        let keys = self.candidates(organization_id, namespace, task_queue, blocked)?;
        Some(
            in_turn_order(keys)
                .into_iter()
                .take(MAX_TRIES)
                .map(|key| key.key)
                .collect(),
        )
    }

    /// How a claim of up to `n` pieces at once splits them between the keys,
    /// as `n` claims of one piece each would take their turns: each piece
    /// goes to the key [`order`](Self::order) would name first, whose clock
    /// and organization's clock then move on by 1, at weight 1. A key given
    /// no piece is left out; at most [`MAX_TRIES`] are given any.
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
        blocked: &[String],
        n: usize,
    ) -> Option<Vec<(String, usize, i32)>> {
        let mut keys = self.candidates(organization_id, namespace, task_queue, blocked)?;
        let mut given: HashMap<String, usize> = HashMap::new();
        for _ in 0..n {
            let ordered = in_turn_order(keys.clone());
            let Some(next) = ordered.first() else {
                break;
            };
            if !given.contains_key(&next.key) && given.len() >= MAX_TRIES {
                break;
            }
            *given.entry(next.key.clone()).or_default() += 1;
            let (key, organization) = (next.key.clone(), next.organization);
            for candidate in &mut keys {
                if candidate.key == key {
                    candidate.clock += 1.0;
                }
                if candidate.organization == organization {
                    candidate.organization_clock += 1.0;
                }
            }
        }
        let organizations = {
            let mut seen: Vec<Option<Uuid>> = Vec::new();
            for key in &keys {
                if !seen.contains(&key.organization) {
                    seen.push(key.organization);
                }
            }
            seen.len()
        };
        let mut shares: Vec<(String, usize, i32)> = Vec::new();
        for key in
            in_turn_order(self.candidates(organization_id, namespace, task_queue, blocked)?)
        {
            if let Some(n) = given.get(&key.key) {
                let own_keys = keys
                    .iter()
                    .filter(|k| k.organization == key.organization)
                    .count();
                let lowest = if organizations > 1 && own_keys == 1 {
                    i32::MIN
                } else {
                    key.priority
                };
                shares.push((key.key, *n, lowest));
            }
        }
        Some(shares)
    }

    /// One piece of `key`'s work, at `weight`, was handed out from this
    /// queue: its clock, and the clock of the organization it belongs to,
    /// move on by `1 / weight`. A key whose last ready piece this was keeps
    /// its place until the list is read again.
    pub fn served(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        task_queue: &str,
        key: &str,
        weight: Option<f32>,
    ) {
        self.served_of(organization_id, namespace, task_queue, key, None, weight);
    }

    /// [`served`](Self::served), for a piece of work of `organization`: two
    /// organizations may name their work's keys alike, and the turn is of
    /// the one whose work was taken. `None` for the organization the list
    /// gave the key.
    pub fn served_of(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        task_queue: &str,
        key: &str,
        organization: Option<Option<Uuid>>,
        weight: Option<f32>,
    ) {
        let weight = f64::from(weight.filter(|w| *w > 0.0).unwrap_or(1.0));
        let mut queues = self.queues.lock().unwrap_or_else(|p| p.into_inner());
        if let Some((queue, clocks)) = queues.get_mut(&(
            organization_id,
            namespace.to_string(),
            task_queue.to_string(),
        )) {
            if let Some(clock) = clocks.by_key.get_mut(key) {
                *clock += 1.0 / weight;
            }
            let organization = organization.or_else(|| {
                queue
                    .keys
                    .iter()
                    .find(|(k, _, _)| k == key)
                    .map(|(_, _, o)| *o)
            });
            if let Some(clock) = organization.and_then(|o| clocks.by_organization.get_mut(&o)) {
                *clock += 1.0 / weight;
            }
        }
    }

    /// A claim through `key` found nothing: its work is gone, claimed
    /// elsewhere, or not yet due. It is dropped from the list until the list
    /// is read again, so the next claims don't try it first.
    pub fn found_none(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        task_queue: &str,
        key: &str,
    ) {
        let mut queues = self.queues.lock().unwrap_or_else(|p| p.into_inner());
        if let Some((queue, _)) = queues.get_mut(&(
            organization_id,
            namespace.to_string(),
            task_queue.to_string(),
        )) {
            queue.keys.retain(|(k, _, _)| k != key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys(names: &[&str]) -> Vec<(String, i32)> {
        names.iter().map(|k| (k.to_string(), 0)).collect()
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
            Some(vec![("a".to_string(), 3, 0), ("b".to_string(), 2, 0)])
        );
        // b was served less: it catches up first.
        turns.served(None, "ns", "q", "a", None);
        turns.served(None, "ns", "q", "a", None);
        assert_eq!(
            turns.shares(None, "ns", "q", &[], 2),
            Some(vec![("b".to_string(), 2, 0)])
        );
        // A blocked key is given none.
        assert_eq!(
            turns.shares(None, "ns", "q", &["b".to_string()], 2),
            Some(vec![("a".to_string(), 2, 0)])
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
            Some(vec![("high".to_string(), 4, 5)])
        );
    }

    #[test]
    fn keys_alternate_at_equal_weight() {
        let turns = FairTurns::default();
        turns.set_keys(None, "ns", "q", keys(&["a", "b"]));
        let mut served = Vec::new();
        for _ in 0..6 {
            let next = turns.order(None, "ns", "q", &[]).unwrap()[0].clone();
            turns.served(None, "ns", "q", &next, None);
            served.push(next);
        }
        assert_eq!(served, ["a", "b", "a", "b", "a", "b"]);
    }

    #[test]
    fn a_key_is_served_in_proportion_to_its_weight() {
        let turns = FairTurns::default();
        turns.set_keys(None, "ns", "q", keys(&["heavy", "light"]));
        let mut heavy = 0;
        for _ in 0..300 {
            let next = turns.order(None, "ns", "q", &[]).unwrap()[0].clone();
            let weight = if next == "heavy" { 2.0 } else { 1.0 };
            turns.served(None, "ns", "q", &next, Some(weight));
            heavy += usize::from(next == "heavy");
        }
        assert_eq!(heavy, 200);
    }

    #[test]
    fn a_key_that_arrives_late_starts_level_and_banks_nothing() {
        let turns = FairTurns::default();
        turns.set_keys(None, "ns", "q", keys(&["a", "b"]));
        for _ in 0..100 {
            let next = turns.order(None, "ns", "q", &[]).unwrap()[0].clone();
            turns.served(None, "ns", "q", &next, None);
        }
        turns.set_keys(None, "ns", "q", keys(&["a", "b", "c"]));
        let mut served = Vec::new();
        for _ in 0..6 {
            let next = turns.order(None, "ns", "q", &[]).unwrap()[0].clone();
            turns.served(None, "ns", "q", &next, None);
            served.push(next);
        }
        // c joins at the others' clock: one turn each, not 100 in a row.
        assert_eq!(served.iter().filter(|k| *k == "c").count(), 2);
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
            turns.served(None, "ns", "q", "high", None);
        }
        assert_eq!(turns.order(None, "ns", "q", &[]).unwrap()[0], "high");
    }

    #[test]
    fn blocked_keys_and_keys_found_empty_are_skipped() {
        let turns = FairTurns::default();
        turns.set_keys(None, "ns", "q", keys(&["a", "b", "c"]));
        assert_eq!(
            turns.order(None, "ns", "q", &["a".to_string()]).unwrap(),
            ["b", "c"]
        );
        turns.found_none(None, "ns", "q", "b");
        assert_eq!(turns.order(None, "ns", "q", &[]).unwrap(), ["a", "c"]);
    }

    #[test]
    fn a_queue_is_read_again_once_its_list_is_old() {
        let turns = FairTurns::default();
        assert!(turns.stale(None, "ns", "q"));
        turns.set_keys(None, "ns", "q", keys(&["a", "b"]));
        assert!(!turns.stale(None, "ns", "q"));
        assert!(turns.stale(None, "ns", "other"));
    }

    fn owned(keys: &[(&str, i32, u128)]) -> Vec<ReadyKey> {
        keys.iter()
            .map(|(k, p, o)| (k.to_string(), *p, Some(Uuid::from_u128(*o))))
            .collect()
    }

    #[test]
    fn organizations_take_turns_whatever_their_priority() {
        let turns = FairTurns::default();
        turns.set_ready_keys(None, "ns", "q", owned(&[("a", 9, 1), ("b", 0, 2)]));
        assert_eq!(turns.order(None, "ns", "q", &[]).unwrap(), ["a", "b"]);
        turns.served(None, "ns", "q", "a", None);
        assert_eq!(turns.order(None, "ns", "q", &[]).unwrap()[0], "b");
        // Shares between organizations take any priority of theirs.
        assert_eq!(
            turns.shares(None, "ns", "q", &[], 3),
            Some(vec![
                ("b".to_string(), 2, i32::MIN),
                ("a".to_string(), 1, i32::MIN)
            ])
        );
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
            ["high", "other", "low"]
        );
        // Its turns go to its highest priority, at that priority.
        assert_eq!(
            turns.shares(None, "ns", "q", &[], 4),
            Some(vec![
                ("high".to_string(), 2, 5),
                ("other".to_string(), 2, i32::MIN)
            ])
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
        let mut of_b = 0;
        for _ in 0..8 {
            let next = turns.order(None, "ns", "q", &[]).unwrap()[0].clone();
            of_b += usize::from(next == "b");
            turns.served(None, "ns", "q", &next, None);
        }
        assert_eq!(of_b, 4);
    }

    #[test]
    fn a_key_two_organizations_name_alike_moves_the_one_served() {
        let turns = FairTurns::default();
        turns.set_ready_keys(None, "ns", "q", owned(&[("shared", 0, 1), ("b", 0, 2)]));
        // A piece of organization 2's work under the key organization 1 has.
        turns.served_of(
            None,
            "ns",
            "q",
            "shared",
            Some(Some(Uuid::from_u128(2))),
            None,
        );
        turns.served(None, "ns", "q", "b", None);
        // Organization 1 has had nothing: it goes first.
        assert_eq!(turns.order(None, "ns", "q", &[]).unwrap()[0], "shared");
    }
}
