//! Rate limits that tasks count against, such as a model provider's
//! requests and tokens a minute; see
//! [`orcher_storage::repositories::rate_limits`] for the settings.
//!
//! Each engine keeps, for every limited key, two buckets refilled at its share
//! of the key's rates (the rate divided by the live engines), holding up to a
//! minute of that share, as providers count. A task handed out takes one
//! request and its expected cost in tokens; what it reports using corrects
//! the token bucket by the difference. A key with a limit spent is held back:
//! its tasks wait on their queue. Tasks running at once are counted across
//! engines the way the fairness gate counts a key's work in flight: from a
//! shared count read a few times a second, each engine handing out its share
//! of the room left. A claim takes its task's place in the key's room in the
//! same step that checks there is one ([`RateLimitGate::try_admit`]), so polls
//! racing for the key's last place cannot all have it; and the handouts made
//! while a count is read are kept on top of it, since it may not include them
//! ([`RateLimitGate::counting`]). A key the service behind it refused is held
//! back on every engine until the time it gave.

use dashmap::DashMap;
use orcher_storage::repositories::rate_limits::{KeyLimits, KeyScope};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use uuid::Uuid;

#[derive(Debug)]
struct KeyState {
    limits: KeyLimits,
    /// Running across every engine at the last count.
    in_flight: u64,
    /// Handed out by this engine, ever.
    handed_out: u64,
    /// Of `handed_out`, those the last count may include: the ones made
    /// before it began to be read.
    counted: u64,
    /// `handed_out` when the count being read now began.
    counting_from: u64,
    requests: f64,
    tokens: f64,
    refilled: Instant,
    paused_until: Option<Instant>,
}

impl KeyState {
    fn new(limits: KeyLimits, engines: usize) -> Self {
        Self {
            limits,
            in_flight: 0,
            handed_out: 0,
            counted: 0,
            counting_from: 0,
            requests: burst(limits.requests_per_minute, engines),
            tokens: burst(limits.tokens_per_minute, engines),
            refilled: Instant::now(),
            paused_until: None,
        }
    }

    /// Refills the buckets to now.
    fn refill(&mut self, engines: usize) {
        let now = Instant::now();
        let elapsed = now.duration_since(self.refilled).as_secs_f64();
        self.refilled = now;
        if let Some(rate) = self.limits.requests_per_minute {
            self.requests = (self.requests + elapsed * share(rate, engines) / 60.0)
                .min(burst(Some(rate), engines));
        }
        if let Some(rate) = self.limits.tokens_per_minute {
            self.tokens = (self.tokens + elapsed * share(rate, engines) / 60.0)
                .min(burst(Some(rate), engines));
        }
    }

    /// Whether the key may have another task handed out on this engine now.
    fn open(&mut self, engines: usize) -> bool {
        if self
            .paused_until
            .is_some_and(|until| until > Instant::now())
        {
            return false;
        }
        if let Some(cap) = self.limits.max_in_flight {
            let room = (cap as f64 - self.in_flight as f64).max(0.0);
            // This engine's share of the room, rounded up, so a key with
            // room left is never shut out everywhere.
            let since_count = self.handed_out - self.counted;
            if since_count as f64 >= (room / engines as f64).ceil() {
                return false;
            }
        }
        self.refill(engines);
        if self.limits.requests_per_minute.is_some() && self.requests < 1.0 {
            return false;
        }
        // A task's cost is taken after it is handed out: a key with a token
        // left lets one more through, however large. A whole one, so a
        // bucket spent to nothing does not reopen with the fraction it
        // refills a moment later.
        if self.limits.tokens_per_minute.is_some() && self.tokens < 1.0 {
            return false;
        }
        true
    }

    fn spend(&mut self, cost: u64, engines: usize) {
        self.refill(engines);
        self.handed_out += 1;
        if self.limits.requests_per_minute.is_some() {
            self.requests -= 1.0;
        }
        if self.limits.tokens_per_minute.is_some() {
            self.tokens -= cost as f64;
        }
    }
}

/// This engine's share of a rate.
fn share(rate: f64, engines: usize) -> f64 {
    rate / engines.max(1) as f64
}

/// The most a bucket holds on one engine: a minute of its share, at least one.
fn burst(rate_per_minute: Option<f64>, engines: usize) -> f64 {
    rate_per_minute
        .map(|rate| share(rate, engines).max(1.0))
        .unwrap_or(f64::INFINITY)
}

/// The rate limits every namespace sets, and where each key stands.
#[derive(Debug)]
pub struct RateLimitGate {
    any: AtomicBool,
    engines: AtomicUsize,
    keys: DashMap<KeyScope, KeyState>,
}

impl Default for RateLimitGate {
    fn default() -> Self {
        Self::new()
    }
}

impl RateLimitGate {
    /// A gate with no limits: every key is open.
    pub fn new() -> Self {
        Self {
            any: AtomicBool::new(false),
            engines: AtomicUsize::new(1),
            keys: DashMap::new(),
        }
    }

    /// Whether any key is limited, so the counts are worth reading.
    pub fn is_limiting(&self) -> bool {
        self.any.load(Ordering::Relaxed)
    }

    /// How many engines share each key's rates and room now.
    pub fn set_engines(&self, engines: usize) {
        self.engines.store(engines.max(1), Ordering::Relaxed);
    }

    fn engines(&self) -> usize {
        self.engines.load(Ordering::Relaxed)
    }

    /// The limits every key has now, replacing those before. A key no longer
    /// limited is forgotten; one whose limits changed keeps its buckets.
    pub fn set_limits(&self, limits: Vec<(KeyScope, KeyLimits)>) {
        let engines = self.engines();
        let limits: HashMap<KeyScope, KeyLimits> = limits.into_iter().collect();
        // A key paused by a refusal stays until the pauses are read again.
        self.keys.retain(|scope, state| {
            limits.contains_key(scope)
                || state
                    .paused_until
                    .is_some_and(|until| until > Instant::now())
        });
        for (scope, key_limits) in limits {
            self.keys
                .entry(scope)
                .and_modify(|state| state.limits = key_limits)
                .or_insert_with(|| KeyState::new(key_limits, engines));
        }
        self.any.store(!self.keys.is_empty(), Ordering::Relaxed);
    }

    /// A count of what every key has running is about to be read: the
    /// handouts made from now on are kept on top of it, for it may have been
    /// read before their tasks were.
    pub fn counting(&self) {
        for mut entry in self.keys.iter_mut() {
            entry.counting_from = entry.handed_out;
        }
    }

    /// What every limited key has running now, across engines, as read since
    /// the last [`Self::counting`]: each counts this engine's handouts since
    /// then on top of it.
    pub fn set_in_flight(&self, in_flight: Vec<(Option<Uuid>, String, String, i64)>) {
        let mut counts: HashMap<KeyScope, u64> = in_flight
            .into_iter()
            .map(|(o, n, k, c)| ((o, n, k), c.max(0) as u64))
            .collect();
        for mut entry in self.keys.iter_mut() {
            entry.in_flight = counts.remove(entry.key()).unwrap_or(0);
            entry.counted = entry.counting_from;
        }
    }

    /// The keys paused now and for how much longer; a key not listed is not
    /// paused. A paused key not limited by a setting is held back as well.
    pub fn set_paused(&self, paused: Vec<(KeyScope, Duration)>) {
        let now = Instant::now();
        let engines = self.engines();
        let mut paused: HashMap<KeyScope, Instant> = paused
            .into_iter()
            .map(|(scope, left)| (scope, now + left))
            .collect();
        for mut entry in self.keys.iter_mut() {
            entry.paused_until = paused.remove(entry.key());
        }
        for (scope, until) in paused {
            let mut state = KeyState::new(KeyLimits::default(), engines);
            state.paused_until = Some(until);
            self.keys.insert(scope, state);
        }
        if !self.keys.is_empty() {
            self.any.store(true, Ordering::Relaxed);
        }
    }

    /// Holds `key` back on this engine at once, for a refusal this engine
    /// learned of, before the next read of the pauses tells every engine.
    pub fn pause_here(&self, scope: KeyScope, for_how_long: Duration) {
        let engines = self.engines();
        let until = Instant::now() + for_how_long;
        let mut state = self
            .keys
            .entry(scope)
            .or_insert_with(|| KeyState::new(KeyLimits::default(), engines));
        state.paused_until = Some(state.paused_until.map_or(until, |u| u.max(until)));
        self.any.store(true, Ordering::Relaxed);
    }

    /// The keys of `organization_id`'s `namespace` held back now.
    pub fn blocked(&self, organization_id: Option<Uuid>, namespace: &str) -> Vec<String> {
        if !self.is_limiting() {
            return Vec::new();
        }
        let engines = self.engines();
        let mut blocked = Vec::new();
        for mut entry in self.keys.iter_mut() {
            let (organization, scope, key) = entry.key().clone();
            if organization == organization_id && scope == namespace && !entry.open(engines) {
                blocked.push(key);
            }
        }
        blocked
    }

    /// Hands out a task of `key` at `cost` if the key is open, counting it,
    /// in one step: of two claims checking the key at once, only one can take
    /// its last place. A claim told no leaves the task on its queue.
    pub fn try_admit(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        key: &str,
        cost: u64,
    ) -> bool {
        if !self.is_limiting() {
            return true;
        }
        let engines = self.engines();
        let Some(mut state) =
            self.keys
                .get_mut(&(organization_id, namespace.to_string(), key.to_string()))
        else {
            return true;
        };
        if !state.open(engines) {
            return false;
        }
        state.spend(cost, engines);
        true
    }

    /// A task of `key` handed out expecting `expected` reported using `used`:
    /// the key's tokens are corrected by the difference.
    pub fn used(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        key: &str,
        expected: u64,
        used: u64,
    ) {
        if !self.is_limiting() {
            return;
        }
        let engines = self.engines();
        if let Some(mut state) =
            self.keys
                .get_mut(&(organization_id, namespace.to_string(), key.to_string()))
        {
            if state.limits.tokens_per_minute.is_some() {
                state.refill(engines);
                state.tokens -= used as f64 - expected as f64;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scope(key: &str) -> KeyScope {
        (None, "default".to_string(), key.to_string())
    }

    fn limited(limits: KeyLimits) -> RateLimitGate {
        let gate = RateLimitGate::new();
        gate.set_limits(vec![(scope("m"), limits)]);
        gate
    }

    #[test]
    fn an_unlimited_key_is_always_open() {
        let gate = RateLimitGate::new();
        assert!(gate.try_admit(None, "default", "m", 1_000_000));
        assert!(gate.blocked(None, "default").is_empty());
    }

    #[test]
    fn requests_a_minute_hold_a_key_back_once_spent() {
        let gate = limited(KeyLimits {
            requests_per_minute: Some(2.0),
            ..Default::default()
        });
        assert!(gate.try_admit(None, "default", "m", 0));
        assert!(gate.try_admit(None, "default", "m", 0));
        assert!(!gate.try_admit(None, "default", "m", 0));
        assert_eq!(gate.blocked(None, "default"), ["m"]);
        assert!(gate.blocked(None, "other").is_empty());
    }

    #[test]
    fn tokens_are_taken_as_expected_and_corrected_by_what_was_used() {
        let gate = limited(KeyLimits {
            tokens_per_minute: Some(1000.0),
            ..Default::default()
        });
        // One task expected to use the whole minute's tokens.
        assert!(gate.try_admit(None, "default", "m", 1000));
        assert!(!gate.try_admit(None, "default", "m", 10), "spent");
        // It used only 400: 600 come back.
        gate.used(None, "default", "m", 1000, 400);
        assert!(gate.try_admit(None, "default", "m", 500));
        assert!(
            gate.try_admit(None, "default", "m", 500),
            "100 left lets one more through"
        );
        assert!(!gate.try_admit(None, "default", "m", 1));
    }

    #[test]
    fn tasks_in_flight_are_capped_from_the_shared_count() {
        let gate = limited(KeyLimits {
            max_in_flight: Some(4),
            ..Default::default()
        });
        gate.set_engines(2);
        gate.set_in_flight(vec![(None, "default".into(), "m".into(), 2)]);
        // Room for 2, shared by 2 engines: 1 here.
        assert!(gate.try_admit(None, "default", "m", 0));
        assert!(!gate.try_admit(None, "default", "m", 0));
        gate.set_in_flight(vec![]);
        assert!(gate.try_admit(None, "default", "m", 0));
    }

    #[test]
    fn handouts_made_while_the_count_is_read_are_kept_on_top_of_it() {
        let gate = limited(KeyLimits {
            max_in_flight: Some(2),
            ..Default::default()
        });
        assert!(gate.try_admit(None, "default", "m", 0));
        gate.counting();
        // Handed out after the read began: the count may not have it.
        assert!(gate.try_admit(None, "default", "m", 0));
        gate.set_in_flight(vec![(None, "default".into(), "m".into(), 1)]);
        assert!(
            !gate.try_admit(None, "default", "m", 0),
            "1 counted, 1 kept"
        );
        // The next count has both.
        gate.counting();
        gate.set_in_flight(vec![(None, "default".into(), "m".into(), 2)]);
        assert!(!gate.try_admit(None, "default", "m", 0));
        gate.counting();
        gate.set_in_flight(vec![(None, "default".into(), "m".into(), 1)]);
        assert!(gate.try_admit(None, "default", "m", 0), "one finished");
    }

    #[test]
    fn a_refusal_pauses_a_key_even_without_a_limit() {
        let gate = RateLimitGate::new();
        gate.pause_here(scope("m"), Duration::from_secs(30));
        assert!(gate.is_limiting());
        assert_eq!(gate.blocked(None, "default"), ["m"]);
        // The shared read of the pauses lists it no more: it is open again.
        gate.set_paused(vec![]);
        assert!(gate.blocked(None, "default").is_empty());
        gate.set_paused(vec![(scope("m"), Duration::from_secs(5))]);
        assert!(!gate.try_admit(None, "default", "m", 0));
    }
}
