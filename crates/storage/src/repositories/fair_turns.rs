//! Weighted turns between fairness keys on a queue with a backlog (#12,
//! fairness step 3).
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
//! Priority still comes first: keys whose highest ready priority is higher
//! go before keys whose is lower.
//!
//! The clocks are kept by each engine for its own claims, and the keys with
//! ready work on a queue are read from the database at most every
//! [`KEYS_EVERY`] per queue. Shares are therefore approximate across
//! engines, as in Temporal's fairness, and a key that starts having work is
//! seen within that interval; until then the claim falls back to the queue's
//! plain order, so its work is never stranded.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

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

/// A queue's keys with ready work, with the highest priority each has ready.
#[derive(Debug, Default)]
struct Queue {
    keys: Vec<(String, i32)>,
    read_at: Option<Instant>,
}

/// Each key's virtual clock on one queue.
#[derive(Debug, Default)]
struct Clocks {
    by_key: HashMap<String, f64>,
}

impl Clocks {
    /// The lowest clock among `keys`, or 0 with none.
    fn floor(&self, keys: &[(String, i32)]) -> f64 {
        keys.iter()
            .filter_map(|(key, _)| self.by_key.get(key).copied())
            .reduce(f64::min)
            .unwrap_or(0.0)
    }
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
type QueueId = (Option<uuid::Uuid>, String, String);

impl FairTurns {
    /// Whether the keys with ready work on this queue should be read again
    /// before the next claim.
    pub fn stale(
        &self,
        organization_id: Option<uuid::Uuid>,
        namespace: &str,
        task_queue: &str,
    ) -> bool {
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
    /// highest priority each has ready. A key new to the list starts at the
    /// lowest clock among them; a key no longer in it is forgotten.
    pub fn set_keys(
        &self,
        organization_id: Option<uuid::Uuid>,
        namespace: &str,
        task_queue: &str,
        keys: Vec<(String, i32)>,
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
        let floor = clocks.floor(&keys);
        clocks
            .by_key
            .retain(|key, _| keys.iter().any(|(k, _)| k == key));
        for (key, _) in &keys {
            clocks.by_key.entry(key.clone()).or_insert(floor);
        }
        queue.keys = keys;
        queue.read_at = Some(Instant::now());
    }

    /// The keys to try, in turn order, leaving out `blocked`: highest ready
    /// priority first, then lowest clock, then by name so that engines
    /// agree on ties. `None` when fewer than two keys have ready work, where
    /// turns change nothing and the queue's plain order serves.
    pub fn order(
        &self,
        organization_id: Option<uuid::Uuid>,
        namespace: &str,
        task_queue: &str,
        blocked: &[String],
    ) -> Option<Vec<String>> {
        let queues = self.queues.lock().unwrap_or_else(|p| p.into_inner());
        let (queue, clocks) = queues.get(&(
            organization_id,
            namespace.to_string(),
            task_queue.to_string(),
        ))?;
        if queue.keys.len() < 2 {
            return None;
        }
        let mut keys: Vec<(&str, i32, f64)> = queue
            .keys
            .iter()
            .filter(|(key, _)| !blocked.contains(key))
            .map(|(key, priority)| {
                (
                    key.as_str(),
                    *priority,
                    clocks.by_key.get(key).copied().unwrap_or(0.0),
                )
            })
            .collect();
        keys.sort_by(|a, b| {
            b.1.cmp(&a.1)
                .then(a.2.total_cmp(&b.2))
                .then_with(|| a.0.cmp(b.0))
        });
        Some(
            keys.into_iter()
                .take(MAX_TRIES)
                .map(|(key, _, _)| key.to_string())
                .collect(),
        )
    }

    /// How a claim of up to `n` pieces at once splits them between the keys,
    /// as `n` claims of one piece each would take their turns: each piece
    /// goes to the key [`order`](Self::order) would name first, whose clock
    /// then moves on by `1 / weight`, at weight 1 for each key. The keys are
    /// those `order` gives, in its order; one given no piece is left out.
    /// Each comes with the priority that won the key its turns, the highest
    /// it has ready: a claim should take only that key's work at that
    /// priority, or its lower-priority work would ride on the higher one's
    /// turn. `None` where `order` gives none. Nothing is moved on here: that
    /// is for [`served`](Self::served), with what was taken.
    pub fn shares(
        &self,
        organization_id: Option<uuid::Uuid>,
        namespace: &str,
        task_queue: &str,
        blocked: &[String],
        n: usize,
    ) -> Option<Vec<(String, usize, i32)>> {
        let keys = self.order(organization_id, namespace, task_queue, blocked)?;
        let queues = self.queues.lock().unwrap_or_else(|p| p.into_inner());
        let (queue, clocks) = queues.get(&(
            organization_id,
            namespace.to_string(),
            task_queue.to_string(),
        ))?;
        let mut keys: Vec<(String, i32, f64, usize)> = keys
            .into_iter()
            .map(|key| {
                let priority = queue
                    .keys
                    .iter()
                    .find(|(k, _)| *k == key)
                    .map_or(0, |(_, p)| *p);
                let clock = clocks.by_key.get(&key).copied().unwrap_or(0.0);
                (key, priority, clock, 0)
            })
            .collect();
        for _ in 0..n {
            let Some(next) = keys.iter_mut().min_by(|a, b| {
                b.1.cmp(&a.1)
                    .then(a.2.total_cmp(&b.2))
                    .then_with(|| a.0.cmp(&b.0))
            }) else {
                break;
            };
            next.2 += 1.0;
            next.3 += 1;
        }
        Some(
            keys.into_iter()
                .filter(|(_, _, _, share)| *share > 0)
                .map(|(key, priority, _, share)| (key, share, priority))
                .collect(),
        )
    }

    /// One piece of `key`'s work, at `weight`, was handed out from this
    /// queue: its clock moves on by `1 / weight`. A key whose last ready
    /// piece this was keeps its place until the list is read again.
    pub fn served(
        &self,
        organization_id: Option<uuid::Uuid>,
        namespace: &str,
        task_queue: &str,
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
            if let Some(clock) = clocks.by_key.get_mut(key) {
                *clock += 1.0 / weight;
            }
        }
    }

    /// A claim through `key` found nothing: its work is gone, claimed
    /// elsewhere, or not yet due. It is dropped from the list until the list
    /// is read again, so the next claims don't try it first.
    pub fn found_none(
        &self,
        organization_id: Option<uuid::Uuid>,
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
            queue.keys.retain(|(k, _)| k != key);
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
}
