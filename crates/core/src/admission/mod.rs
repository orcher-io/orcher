//! Quotas at admission (#12, fairness step 4).
//!
//! A namespace may limit how many runs start a second and how many of its
//! runs are open at once (`orcher_storage::repositories::admission`). Every
//! start asks [`AdmissionControl`] before its run is written, whatever path it
//! came by (a start, an event with start, a batch, a child, a schedule):
//!
//! - Over the start rate, the run is given the next free slot as a start
//!   delay, so a namespace's starts are spread at its rate; or, with the
//!   namespace set to refuse, a top-level start is refused with the time to
//!   retry after.
//! - Over the open-run cap, the run is written held: awaiting its start with
//!   no due time, released oldest first as the namespace's open runs make
//!   room ([`refresh`]); or, set to refuse, a top-level start is refused.
//!
//! A child start is never refused, only delayed or held: its parent would
//! fail for a limit it cannot wait out.
//!
//! Each engine keeps its own share of a namespace's rate (the rate over the
//! live engines) and of its room under the cap (what the last count left,
//! over the live engines), as the fairness gate shares a key's room. The
//! limits hold across engines to within that sharing; the release of held
//! runs counts under a lock, so it never takes the namespace over its cap.

pub mod refresh;

use orcher_storage::repositories::admission::NamespaceQuotas;
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use uuid::Uuid;

/// How long a burst of starts may run ahead of a namespace's rate before
/// starts are spread: a second's worth of the rate.
pub const BURST: Duration = Duration::from_secs(1);

/// How long a refused start over the open-run cap is told to wait: about
/// when the next count may show room.
pub const RETRY_OVER_CAP: Duration = Duration::from_secs(1);

/// The longest a namespace's start rate spaces two starts on one engine,
/// however low the rate: a day. A rate is checked when it is set, but one
/// stored earlier, or split over many engines, can be lower.
pub const MAX_INTERVAL: Duration = Duration::from_secs(24 * 3600);

/// The furthest ahead a start over its namespace's rate is given its slot: a
/// year. Slots past it are given this, so the queue of slots is bounded
/// however many starts arrive.
pub const MAX_WAIT: Duration = Duration::from_secs(365 * 24 * 3600);

/// What a start may do now.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Admission {
    /// Start as asked.
    Now,
    /// Start no sooner than this from now: its slot under the rate.
    After(Duration),
    /// Write the run held, to start when the open-run cap has room.
    Hold,
    /// Refuse the start; it may be tried again after this.
    Refuse {
        /// How long until the start may go.
        retry_after: Duration,
        /// Which limit: for the caller's message.
        limit: &'static str,
    },
}

/// One namespace's limits and this engine's state against them.
#[derive(Debug)]
struct Namespace {
    quotas: NamespaceQuotas,
    /// When this engine's next start under the rate is due, if it has made
    /// any (the theoretical arrival time of the generic cell rate algorithm).
    next_slot: Option<Instant>,
    /// Open runs and held runs at the last count, and the runs this engine
    /// has admitted since.
    open: i64,
    held: i64,
    admitted_since_count: i64,
    counted: bool,
}

/// What every start asks; see the module documentation.
#[derive(Debug)]
pub struct AdmissionControl {
    namespaces: Mutex<HashMap<(Option<Uuid>, String), Namespace>>,
    engines: Mutex<usize>,
}

impl Default for AdmissionControl {
    fn default() -> Self {
        Self::new()
    }
}

impl AdmissionControl {
    /// No limits until [`set_quotas`](Self::set_quotas) gives some.
    pub fn new() -> Self {
        Self {
            namespaces: Mutex::new(HashMap::new()),
            engines: Mutex::new(1),
        }
    }

    /// The namespaces that limit their starts, as just read. A namespace no
    /// longer listed is limited no more; one whose limits changed keeps its
    /// counts.
    pub fn set_quotas(&self, quotas: Vec<(Option<Uuid>, String, NamespaceQuotas)>) {
        let mut namespaces = self.namespaces.lock().unwrap_or_else(|p| p.into_inner());
        let mut next = HashMap::with_capacity(quotas.len());
        for (organization, namespace, quotas) in quotas {
            let key = (organization, namespace);
            let state = match namespaces.remove(&key) {
                Some(mut state) => {
                    state.quotas = quotas;
                    state
                }
                None => Namespace {
                    quotas,
                    next_slot: None,
                    open: 0,
                    held: 0,
                    admitted_since_count: 0,
                    counted: false,
                },
            };
            next.insert(key, state);
        }
        *namespaces = next;
    }

    /// How many engines share each namespace's limits now; at least one.
    pub fn set_engines(&self, engines: usize) {
        *self.engines.lock().unwrap_or_else(|p| p.into_inner()) = engines.max(1);
    }

    /// The namespaces with an open-run cap, and the cap: whose open runs
    /// [`refresh`] counts and whose held runs it releases.
    pub fn capped(&self) -> Vec<(Option<Uuid>, String, u32)> {
        self.namespaces
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter_map(|((organization, namespace), state)| {
                state
                    .quotas
                    .max_open_runs
                    .map(|cap| (*organization, namespace.clone(), cap))
            })
            .collect()
    }

    /// The namespace's open and held runs, as just counted.
    pub fn counted(&self, organization_id: Option<Uuid>, namespace: &str, open: i64, held: i64) {
        let mut namespaces = self.namespaces.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(state) = namespaces.get_mut(&(organization_id, namespace.to_string())) {
            state.open = open;
            state.held = held;
            state.admitted_since_count = 0;
            state.counted = true;
        }
    }

    /// Whether a start in `organization_id`'s `namespace` may go now; a
    /// child's start (`child`) is never refused. What it is told is spent:
    /// a start told [`Admission::After`] has its slot, one told
    /// [`Admission::Now`] counts against the namespace's room.
    pub fn admit(&self, organization_id: Option<Uuid>, namespace: &str, child: bool) -> Admission {
        self.admit_at(organization_id, namespace, child, Instant::now())
    }

    fn admit_at(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        child: bool,
        now: Instant,
    ) -> Admission {
        let engines = *self.engines.lock().unwrap_or_else(|p| p.into_inner()) as i64;
        let mut namespaces = self.namespaces.lock().unwrap_or_else(|p| p.into_inner());
        let Some(state) = namespaces.get_mut(&(organization_id, namespace.to_string())) else {
            return Admission::Now;
        };
        let refuse = state.quotas.refuse && !child;

        // The open-run cap first: a run that is held waits for room, and is
        // spread by no rate until then. Runs already held go first, so a new
        // start does not overtake them.
        if let Some(cap) = state.quotas.max_open_runs {
            let cap = i64::from(cap);
            let room = if state.counted {
                // This engine's share of what the last count left.
                let left = (cap - state.open).max(0);
                (left + engines - 1) / engines - state.admitted_since_count
            } else {
                // Not counted yet: admit nothing past the cap's share.
                (cap + engines - 1) / engines - state.admitted_since_count
            };
            if state.held > 0 || room <= 0 {
                return if refuse {
                    Admission::Refuse {
                        retry_after: RETRY_OVER_CAP,
                        limit: "open runs",
                    }
                } else {
                    state.held += 1;
                    Admission::Hold
                };
            }
        }

        let mut admission = Admission::Now;
        if let Some(rate) = state.quotas.max_starts_per_second {
            // This engine's share of the rate, as a cell rate: one start
            // every `interval`, with a burst of a second's worth.
            let rate = rate / engines as f64;
            let interval = Duration::try_from_secs_f64(1.0 / rate)
                .map_or(MAX_INTERVAL, |interval| interval.min(MAX_INTERVAL));
            let tolerance = BURST.saturating_sub(interval);
            let latest = now.checked_add(MAX_WAIT).unwrap_or(now);
            let slot = state
                .next_slot
                .map_or(now, |slot| slot.max(now))
                .min(latest);
            let wait = slot.saturating_duration_since(now + tolerance);
            if !wait.is_zero() {
                if refuse {
                    return Admission::Refuse {
                        retry_after: wait,
                        limit: "starts per second",
                    };
                }
                admission = Admission::After(wait);
            }
            state.next_slot = Some(slot.checked_add(interval).unwrap_or(slot));
        }
        if state.quotas.max_open_runs.is_some() {
            state.admitted_since_count += 1;
        }
        admission
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn control(quotas: NamespaceQuotas) -> AdmissionControl {
        let control = AdmissionControl::new();
        control.set_quotas(vec![(None, "ns".to_string(), quotas)]);
        control
    }

    #[test]
    fn a_namespace_without_limits_starts_at_once() {
        let control = AdmissionControl::new();
        assert_eq!(control.admit(None, "ns", false), Admission::Now);
    }

    #[test]
    fn starts_over_the_rate_are_spread_at_it() {
        let control = control(NamespaceQuotas {
            max_starts_per_second: Some(10.0),
            ..Default::default()
        });
        let now = Instant::now();
        let waits: Vec<Duration> = (0..30)
            .map(|_| match control.admit_at(None, "ns", false, now) {
                Admission::Now => Duration::ZERO,
                Admission::After(wait) => wait,
                other => panic!("{other:?}"),
            })
            .collect();
        // A second's burst at once, then one every 100 ms.
        assert!(waits[..10].iter().all(|w| w.is_zero()), "{waits:?}");
        let last = waits[29].as_secs_f64();
        assert!((1.9..=2.1).contains(&last), "{last}");
    }

    /// However low a namespace's rate, a start is given a slot no further
    /// off than [`MAX_WAIT`], and starts are spaced no further apart than
    /// [`MAX_INTERVAL`]: the engine never panics computing either.
    #[test]
    fn a_tiny_rate_spaces_starts_within_bounds() {
        for rate in [1e-5, 1e-15, 1e-20, f64::MIN_POSITIVE] {
            let control = control(NamespaceQuotas {
                max_starts_per_second: Some(rate),
                ..Default::default()
            });
            let now = Instant::now();
            let waits: Vec<Duration> = (0..400)
                .map(|_| match control.admit_at(None, "ns", false, now) {
                    Admission::Now => Duration::ZERO,
                    Admission::After(wait) => wait,
                    other => panic!("{other:?}"),
                })
                .collect();
            assert!(waits[0].is_zero(), "{rate}: {waits:?}");
            assert_eq!(waits[1], MAX_INTERVAL, "{rate}");
            assert!(waits.iter().all(|w| *w <= MAX_WAIT), "{rate}");
            assert_eq!(*waits.last().unwrap(), MAX_WAIT, "{rate}");
        }
    }

    #[test]
    fn a_refusing_namespace_refuses_over_the_rate_but_never_a_child() {
        let control = control(NamespaceQuotas {
            max_starts_per_second: Some(1.0),
            refuse: true,
            ..Default::default()
        });
        let now = Instant::now();
        assert_eq!(control.admit_at(None, "ns", false, now), Admission::Now);
        assert!(matches!(
            control.admit_at(None, "ns", false, now),
            Admission::Refuse {
                limit: "starts per second",
                ..
            }
        ));
        assert!(matches!(
            control.admit_at(None, "ns", true, now),
            Admission::After(_)
        ));
    }

    #[test]
    fn starts_over_the_open_cap_are_held_and_keep_their_order() {
        let control = control(NamespaceQuotas {
            max_open_runs: Some(3),
            ..Default::default()
        });
        control.counted(None, "ns", 1, 0);
        assert_eq!(control.admit(None, "ns", false), Admission::Now);
        assert_eq!(control.admit(None, "ns", false), Admission::Now);
        assert_eq!(control.admit(None, "ns", false), Admission::Hold);
        // Room again, but a run is held: a new start waits behind it.
        control.counted(None, "ns", 0, 1);
        assert_eq!(control.admit(None, "ns", false), Admission::Hold);
        control.counted(None, "ns", 1, 0);
        assert_eq!(control.admit(None, "ns", false), Admission::Now);
    }

    #[test]
    fn engines_share_the_room_under_the_cap() {
        let control = control(NamespaceQuotas {
            max_open_runs: Some(10),
            ..Default::default()
        });
        control.set_engines(4);
        control.counted(None, "ns", 2, 0);
        let admitted = (0..10)
            .filter(|_| control.admit(None, "ns", false) == Admission::Now)
            .count();
        assert_eq!(admitted, 2);
    }

    #[test]
    fn a_refusing_namespace_refuses_over_the_cap_but_holds_a_child() {
        let control = control(NamespaceQuotas {
            max_open_runs: Some(1),
            refuse: true,
            ..Default::default()
        });
        control.counted(None, "ns", 1, 0);
        assert!(matches!(
            control.admit(None, "ns", false),
            Admission::Refuse {
                limit: "open runs",
                ..
            }
        ));
        assert_eq!(control.admit(None, "ns", true), Admission::Hold);
    }
}
