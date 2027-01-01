//! The one gate every handout path consults (#12).
//!
//! A namespace may cap, for each of its fairness keys, how much work may be
//! out with workers at once and how many pieces may be handed out a second
//! (`fairness.max_in_flight_per_key`, `fairness.max_handouts_per_second_per_key`
//! in its settings). Both are per key at weight 1, scaled by the key's weight.
//! A namespace that sets neither is not gated at all, and costs nothing here.
//!
//! # Counting what is out, across engines
//!
//! Work handed out by one engine is often finished through another (a
//! workflow's completion is applied on the engine that owns it), so no engine
//! can count what is out by itself. Each engine instead reads, a few times a
//! second, how much work every key of a capped namespace has out
//! ([`refresh`](FairnessGate::refresh)): the activations claimed and not yet
//! answered, and the task attempts running, through a partial index over just
//! those rows (V106). Until its next read it may hand out its share of each
//! key's remaining room: the room divided by the live engines. Every engine
//! starts each interval from the same count, so together they stay within the
//! cap, give or take one piece per engine, and nothing is lost when an engine
//! dies or work finishes elsewhere. The count includes tasks claimed and not
//! yet started, and what is handed out while it is read is kept on top of it
//! ([`counting`](FairnessGate::counting)).
//!
//! On one engine the cap holds exactly. A claim in a namespace with an
//! in-flight cap takes its run's or task's place in the same step that finds
//! it free ([`HandoutGate::admit`]): of claims racing for a key's last place,
//! one keeps its claim and the others undo theirs (a run's claim is made in a
//! transaction, a task is put back on its queue), however stale the list of
//! blocked keys each read before it claimed.
//!
//! The rate is a token bucket per key on each engine, refilled at the key's
//! rate divided by the live engines.

use dashmap::DashMap;
use orcher_storage::repositories::handout_gate::{HandoutGate, NamespaceCaps};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::RwLock;
use std::time::Instant;
use uuid::Uuid;

/// A namespace's caps on its keys, as the gate reads them.
pub type FairnessCaps = NamespaceCaps;

/// A namespace of an organization.
type Scope = (Option<Uuid>, String);

#[derive(Debug)]
struct KeyState {
    /// The weight its work was last handed out at.
    weight: f32,
    /// What it had out at the last refresh.
    in_flight: u64,
    /// What this engine has handed out, ever.
    handed_out: u64,
    /// Of `handed_out`, what the last refresh may include: what was handed
    /// out before it began to be read.
    counted: u64,
    /// `handed_out` when the refresh being read now began.
    counting_from: u64,
    /// The rate's tokens, and when they were last refilled.
    tokens: f64,
    refilled: Instant,
}

impl KeyState {
    fn new(weight: f32, caps: &FairnessCaps, engines: usize) -> Self {
        Self {
            weight,
            in_flight: 0,
            handed_out: 0,
            counted: 0,
            counting_from: 0,
            tokens: burst(caps, weight, engines),
            refilled: Instant::now(),
        }
    }
}

/// The most tokens a key's bucket holds on one engine: a second's worth of
/// its share of the rate, and at least one.
fn burst(caps: &FairnessCaps, weight: f32, engines: usize) -> f64 {
    caps.max_per_second
        .map(|rate| (rate * weight as f64 / engines as f64).max(1.0))
        .unwrap_or(f64::INFINITY)
}

/// Whether a key may be handed more work on this engine now, refilling its
/// bucket first.
fn open(state: &mut KeyState, caps: &FairnessCaps, engines: usize) -> bool {
    let weight = state.weight as f64;
    if let Some(cap) = caps.max_in_flight {
        let cap = (cap as f64 * weight).max(1.0);
        let room = (cap - state.in_flight as f64).max(0.0);
        // This engine's share of the room, rounded up, so a key with room
        // left is never shut out everywhere.
        let share = (room / engines as f64).ceil();
        if state.handed_out.saturating_sub(state.counted) as f64 >= share {
            return false;
        }
    }
    if let Some(rate) = caps.max_per_second {
        let rate = rate * weight / engines as f64;
        let now = Instant::now();
        let elapsed = now.duration_since(state.refilled).as_secs_f64();
        state.tokens = (state.tokens + elapsed * rate).min(burst(caps, state.weight, engines));
        state.refilled = now;
        if state.tokens < 1.0 {
            return false;
        }
    }
    true
}

/// The fairness gate: the caps every namespace sets, and what each capped
/// key has out.
#[derive(Debug)]
pub struct FairnessGate {
    caps: RwLock<HashMap<Scope, FairnessCaps>>,
    /// Whether any namespace caps its keys: the whole gate is skipped if not.
    any_caps: AtomicBool,
    /// The engines sharing each key's room and rate; at least one.
    engines: AtomicUsize,
    keys: DashMap<(Option<Uuid>, String, String), KeyState>,
    /// The rate limits tasks count against, which every task claim consults
    /// beside the fairness keys.
    limits: super::RateLimitGate,
}

impl Default for FairnessGate {
    fn default() -> Self {
        Self::new()
    }
}

impl FairnessGate {
    /// A gate with no caps: every key is open.
    pub fn new() -> Self {
        Self {
            caps: RwLock::new(HashMap::new()),
            any_caps: AtomicBool::new(false),
            engines: AtomicUsize::new(1),
            keys: DashMap::new(),
            limits: super::RateLimitGate::new(),
        }
    }

    /// The rate limits tasks count against.
    pub fn rate_limits(&self) -> &super::RateLimitGate {
        &self.limits
    }

    /// The caps every namespace sets now, replacing those before. A key of a
    /// namespace that no longer caps is forgotten.
    pub fn set_caps(&self, caps: Vec<(Option<Uuid>, String, FairnessCaps)>) {
        let caps: HashMap<Scope, FairnessCaps> = caps
            .into_iter()
            .map(|(organization, namespace, caps)| ((organization, namespace), caps))
            .collect();
        self.any_caps.store(!caps.is_empty(), Ordering::Relaxed);
        self.keys.retain(|(organization, namespace, _), _| {
            caps.contains_key(&(*organization, namespace.clone()))
        });
        *self.caps.write().unwrap_or_else(|e| e.into_inner()) = caps;
    }

    /// How many engines share each key's room and rate now.
    pub fn set_engines(&self, engines: usize) {
        self.engines.store(engines.max(1), Ordering::Relaxed);
        self.limits.set_engines(engines);
    }

    /// Whether any namespace caps its keys, so a refresh is worth reading.
    pub fn is_capping(&self) -> bool {
        self.any_caps.load(Ordering::Relaxed)
    }

    fn caps_of(&self, organization_id: Option<Uuid>, namespace: &str) -> Option<FairnessCaps> {
        if !self.is_capping() {
            return None;
        }
        self.caps
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(organization_id, namespace.to_string()))
            .copied()
    }

    /// A refresh is about to be read: the handouts made from now on are kept
    /// on top of it, for it may have been read before their work was.
    pub fn counting(&self) {
        for mut entry in self.keys.iter_mut() {
            entry.counting_from = entry.handed_out;
        }
    }

    /// What every key of a capped namespace has out now, as
    /// `(organization, namespace, key, count)`, read since the last
    /// [`Self::counting`]: each key counts this engine's handouts since then
    /// on top of it. A key not listed has nothing out.
    pub fn refresh(&self, in_flight: Vec<(Option<Uuid>, String, String, i64)>) {
        if !self.is_capping() {
            return;
        }
        let engines = self.engines.load(Ordering::Relaxed);
        let caps = self.caps.read().unwrap_or_else(|e| e.into_inner()).clone();
        let mut counts: HashMap<(Option<Uuid>, String, String), u64> = HashMap::new();
        for (organization, namespace, key, count) in in_flight {
            if caps.contains_key(&(organization, namespace.clone())) {
                *counts.entry((organization, namespace, key)).or_default() += count.max(0) as u64;
            }
        }
        for mut entry in self.keys.iter_mut() {
            entry.in_flight = counts.remove(entry.key()).unwrap_or(0);
            entry.counted = entry.counting_from;
        }
        for (id, count) in counts {
            let scope_caps = caps[&(id.0, id.1.clone())];
            let mut state = KeyState::new(1.0, &scope_caps, engines);
            state.in_flight = count;
            self.keys.insert(id, state);
        }
    }

    /// Hand out one piece of `key`'s work, at `weight`, if the key is open:
    /// for a path that may leave the work on its queue instead, such as
    /// direct handout. Counts it when it says yes.
    pub fn try_admit(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        key: &str,
        weight: f32,
    ) -> bool {
        let Some(caps) = self.caps_of(organization_id, namespace) else {
            return true;
        };
        let engines = self.engines.load(Ordering::Relaxed);
        let mut state = self
            .keys
            .entry((organization_id, namespace.to_string(), key.to_string()))
            .or_insert_with(|| KeyState::new(weight, &caps, engines));
        state.weight = weight;
        if !open(&mut state, &caps, engines) {
            return false;
        }
        state.handed_out += 1;
        state.tokens -= 1.0;
        true
    }
}

impl HandoutGate for FairnessGate {
    fn blocked(&self, organization_id: Option<Uuid>, namespace: &str) -> Vec<String> {
        let Some(caps) = self.caps_of(organization_id, namespace) else {
            return Vec::new();
        };
        let engines = self.engines.load(Ordering::Relaxed);
        let mut blocked = Vec::new();
        for mut entry in self.keys.iter_mut() {
            let (organization, scope, key) = entry.key().clone();
            if organization == organization_id
                && scope == namespace
                && !open(&mut entry, &caps, engines)
            {
                blocked.push(key);
            }
        }
        blocked
    }

    fn blocked_anywhere(
        &self,
        organization_id: Option<Uuid>,
    ) -> Vec<(Option<Uuid>, String, String)> {
        if !self.is_capping() {
            return Vec::new();
        }
        let caps = self.caps.read().unwrap_or_else(|e| e.into_inner()).clone();
        let engines = self.engines.load(Ordering::Relaxed);
        let mut blocked = Vec::new();
        for mut entry in self.keys.iter_mut() {
            let (organization, namespace, key) = entry.key().clone();
            if organization_id.is_some() && organization != organization_id {
                continue;
            }
            let Some(scope_caps) = caps.get(&(organization, namespace.clone())) else {
                continue;
            };
            if !open(&mut entry, scope_caps, engines) {
                blocked.push((organization, namespace, key));
            }
        }
        blocked
    }

    fn handed_out(&self, organization_id: Option<Uuid>, namespace: &str, key: &str, weight: f32) {
        let Some(caps) = self.caps_of(organization_id, namespace) else {
            return;
        };
        let engines = self.engines.load(Ordering::Relaxed);
        let mut state = self
            .keys
            .entry((organization_id, namespace.to_string(), key.to_string()))
            .or_insert_with(|| KeyState::new(weight, &caps, engines));
        state.weight = weight;
        // Refill before spending, so the bucket is as of now.
        let _ = open(&mut state, &caps, engines);
        state.handed_out += 1;
        state.tokens -= 1.0;
    }

    fn admit(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        key: &str,
        weight: f32,
    ) -> bool {
        self.try_admit(organization_id, namespace, key, weight)
    }

    fn holds_places(&self, organization_id: Option<Uuid>, namespace: Option<&str>) -> bool {
        if !self.is_capping() {
            return false;
        }
        let caps = self.caps.read().unwrap_or_else(|e| e.into_inner());
        match namespace {
            Some(namespace) => caps
                .get(&(organization_id, namespace.to_string()))
                .is_some_and(|c| c.max_in_flight.is_some()),
            None => caps.iter().any(|((organization, _), c)| {
                (organization_id.is_none() || *organization == organization_id)
                    && c.max_in_flight.is_some()
            }),
        }
    }

    fn take_back(&self, organization_id: Option<Uuid>, namespace: &str, key: &str) {
        let Some(caps) = self.caps_of(organization_id, namespace) else {
            return;
        };
        if let Some(mut state) =
            self.keys
                .get_mut(&(organization_id, namespace.to_string(), key.to_string()))
        {
            state.handed_out = state.handed_out.saturating_sub(1);
            if caps.max_per_second.is_some() {
                state.tokens += 1.0;
            }
        }
    }

    fn blocked_rate_limits(&self, organization_id: Option<Uuid>, namespace: &str) -> Vec<String> {
        self.limits.blocked(organization_id, namespace)
    }

    fn rate_limit_admit(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        key: &str,
        cost: u64,
    ) -> bool {
        self.limits.try_admit(organization_id, namespace, key, cost)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn capped(in_flight: Option<u32>, per_second: Option<f64>) -> FairnessGate {
        let gate = FairnessGate::new();
        gate.set_caps(vec![(
            None,
            "default".to_string(),
            FairnessCaps {
                max_in_flight: in_flight,
                max_per_second: per_second,
            },
        )]);
        gate
    }

    #[test]
    fn an_uncapped_namespace_is_never_gated() {
        let gate = capped(Some(1), None);
        for _ in 0..10 {
            assert!(gate.try_admit(None, "other", "k", 1.0));
        }
        assert!(gate.blocked(None, "other").is_empty());
        assert!(FairnessGate::new().try_admit(None, "default", "k", 1.0));
    }

    #[test]
    fn a_key_at_its_in_flight_cap_is_blocked_and_others_are_not() {
        let gate = capped(Some(3), None);
        for _ in 0..3 {
            assert!(gate.try_admit(None, "default", "busy", 1.0));
        }
        assert!(!gate.try_admit(None, "default", "busy", 1.0));
        assert_eq!(gate.blocked(None, "default"), vec!["busy".to_string()]);
        assert!(gate.try_admit(None, "default", "quiet", 1.0));

        // The database says two of them finished: room for two more.
        gate.counting();
        gate.refresh(vec![(None, "default".into(), "busy".into(), 1)]);
        assert!(gate.try_admit(None, "default", "busy", 1.0));
        assert!(gate.try_admit(None, "default", "busy", 1.0));
        assert!(!gate.try_admit(None, "default", "busy", 1.0));
    }

    #[test]
    fn the_weight_scales_the_cap() {
        let gate = capped(Some(2), None);
        for _ in 0..4 {
            assert!(gate.try_admit(None, "default", "heavy", 2.0));
        }
        assert!(!gate.try_admit(None, "default", "heavy", 2.0));
    }

    #[test]
    fn engines_share_the_room() {
        let gate = capped(Some(8), None);
        gate.set_engines(4);
        gate.counting();
        gate.refresh(vec![(None, "default".into(), "k".into(), 0)]);
        // A quarter of the room each.
        assert!(gate.try_admit(None, "default", "k", 1.0));
        assert!(gate.try_admit(None, "default", "k", 1.0));
        assert!(!gate.try_admit(None, "default", "k", 1.0));
        // Room for one left, shared by four: each may take it.
        gate.counting();
        gate.refresh(vec![(None, "default".into(), "k".into(), 7)]);
        assert!(gate.try_admit(None, "default", "k", 1.0));
        assert!(!gate.try_admit(None, "default", "k", 1.0));
    }

    #[test]
    fn the_rate_is_a_bucket_per_key() {
        let gate = capped(None, Some(2.0));
        assert!(gate.try_admit(None, "default", "k", 1.0));
        assert!(gate.try_admit(None, "default", "k", 1.0));
        assert!(!gate.try_admit(None, "default", "k", 1.0));
        assert_eq!(gate.blocked(None, "default"), vec!["k".to_string()]);
        std::thread::sleep(std::time::Duration::from_millis(600));
        assert!(gate.try_admit(None, "default", "k", 1.0));
    }

    #[test]
    fn a_claim_by_id_sees_the_blocked_keys_of_every_namespace() {
        let org = Uuid::new_v4();
        let gate = FairnessGate::new();
        let caps = FairnessCaps {
            max_in_flight: Some(1),
            max_per_second: None,
        };
        gate.set_caps(vec![
            (Some(org), "a".into(), caps),
            (Some(org), "b".into(), caps),
        ]);
        gate.handed_out(Some(org), "a", "k", 1.0);
        gate.handed_out(Some(org), "b", "j", 1.0);
        let mut blocked = gate.blocked_anywhere(Some(org));
        blocked.sort();
        assert_eq!(
            blocked,
            vec![
                (Some(org), "a".to_string(), "k".to_string()),
                (Some(org), "b".to_string(), "j".to_string())
            ]
        );
        assert!(gate.blocked_anywhere(Some(Uuid::new_v4())).is_empty());
    }
}
