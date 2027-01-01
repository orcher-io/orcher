//! The deadlines of the task attempts this engine started, so that the
//! timeout watcher times each out when its deadline passes, not at its next
//! sweep, up to a poll interval and a grace period later.
//!
//! An attempt's start-to-close deadline is its start plus its timeout, and the
//! start is written with this engine's clock, so the deadline needs no grace
//! for another clock. Its heartbeat deadline moves with each heartbeat, which
//! any engine may record: it is kept from the start, with the watcher's grace,
//! and an attempt that has heartbeated since is left to the sweep.
//!
//! What is kept here is only a hint. The sweep still finds every attempt that
//! is past its deadline, on every engine: one started elsewhere, one let go
//! because too many were kept, or one this engine kept when it stopped.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use orcher_common::types::time::Timestamptz;
use orcher_storage::schema::types::execution::TaskExecution;
use tokio::sync::Notify;
use tokio::time::Instant;
use uuid::Uuid;

/// How long after a deadline the watcher reads the attempt: the database
/// compares the time with the start this engine wrote, and a deadline met to
/// the millisecond must not be read a moment early.
const DUE_MARGIN: Duration = Duration::from_millis(20);

/// At most how many deadlines are kept. Past that, the nearest are kept, and
/// an attempt let go is found by the sweep, at most a poll interval and the
/// grace late.
pub(crate) const DEADLINES_KEPT: usize = 10_000;

/// At most how many attempts one hand-out reads, as one sweep batch does: the
/// rest wait for the next, after [`DUE_GAP`].
pub(crate) const DUE_PER_HAND_OUT: usize = 100;

/// The least time between the end of one hand-out and the start of the next,
/// so that many deadlines passing close together share one read, and short
/// timeouts never keep the databases busy.
pub(crate) const DUE_GAP: Duration = Duration::from_millis(50);

/// The grace after a heartbeat deadline, in seconds: the timeout watcher's,
/// for another engine's clock. Set by the watcher; 5 s until it is.
static HEARTBEAT_GRACE_SECS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(5);

/// Read heartbeat deadlines `secs` after they pass, as the sweep does.
pub(crate) fn set_heartbeat_grace(secs: u64) {
    HEARTBEAT_GRACE_SECS.store(secs, std::sync::atomic::Ordering::Relaxed);
}

/// An attempt to read when its deadline passes: its row's id, its
/// workflow's, by which its database is found, and the start the database
/// returned when it was started here. A row handed back keeps its id and may
/// be started again, elsewhere, under another engine's clock: its
/// start-to-close deadline kept here holds only while the start is this one.
pub(crate) type Due = (Uuid, Uuid, Timestamptz);

struct Deadlines {
    /// Each deadline's attempts, and how many are kept in all.
    times: Mutex<(BTreeMap<Instant, Vec<Due>>, usize)>,
    /// Wakes the watcher when a deadline nearer than any kept is added.
    wake: Notify,
}

static DEADLINES: Deadlines = Deadlines {
    times: Mutex::new((BTreeMap::new(), 0)),
    wake: Notify::const_new(),
};

fn times() -> MutexGuard<'static, (BTreeMap<Instant, Vec<Due>>, usize)> {
    DEADLINES
        .times
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

/// The instant on this engine's monotonic clock at which `at` passes.
fn instant_of(at: Timestamptz) -> Instant {
    let wait = at
        .signed_duration_since(Timestamptz::now())
        .try_into()
        .unwrap_or(Duration::ZERO);
    Instant::now() + wait + DUE_MARGIN
}

fn keep(due: Instant, attempt: Due) {
    let mut times = times();
    if times.1 >= DEADLINES_KEPT {
        // Full: keep the nearer ones, so far-off deadlines never keep out
        // one that passes soon. The one let go is found by the sweep.
        let Some(mut last) = times.0.last_entry() else {
            return;
        };
        if due >= *last.key() {
            return;
        }
        last.get_mut().pop();
        if last.get().is_empty() {
            last.remove();
        }
        times.1 -= 1;
    }
    let earliest = times
        .0
        .first_key_value()
        .is_none_or(|(known, _)| due < *known);
    times.0.entry(due).or_default().push(attempt);
    times.1 += 1;
    drop(times);
    if earliest {
        DEADLINES.wake.notify_one();
    }
}

/// Keep the deadlines of `task`, an attempt this engine has just started:
/// its start-to-close deadline, and its heartbeat deadline, counted from its
/// start, with the watcher's grace; under `auto_heartbeat_timeout_secs`, the
/// default it was started under, when it sets no heartbeat timeout of its
/// own. An attempt with neither, or not started, keeps none.
pub fn started(task: &TaskExecution, auto_heartbeat_timeout_secs: Option<i32>) {
    let grace =
        Duration::from_secs(HEARTBEAT_GRACE_SECS.load(std::sync::atomic::Ordering::Relaxed));
    let Some(started_at) = task.started_at else {
        return;
    };
    let attempt = (task.id.as_uuid(), task.workflow_id.as_uuid(), started_at);
    if let Some(secs) = task.start_to_close_timeout_secs.filter(|s| *s > 0) {
        keep(
            instant_of(started_at + Duration::from_secs(secs as u64)),
            attempt,
        );
    }
    if let Some(secs) = task
        .heartbeat_timeout_secs
        .or(auto_heartbeat_timeout_secs)
        .filter(|s| *s > 0)
    {
        keep(
            instant_of(started_at + Duration::from_secs(secs as u64) + grace),
            attempt,
        );
    }
}

/// The attempts whose deadlines have passed, the earliest first, at most
/// [`DUE_PER_HAND_OUT`] of them. An attempt kept for both its deadlines may
/// come twice, in two hand-outs: the second finds it no longer running, or
/// not yet past its other deadline.
pub(crate) fn take_due() -> Vec<Due> {
    let now = Instant::now();
    let mut times = times();
    let mut due = Vec::new();
    while due.len() < DUE_PER_HAND_OUT {
        let Some(mut first) = times.0.first_entry() else {
            break;
        };
        if *first.key() > now {
            break;
        }
        let ids = first.get_mut();
        let take = (DUE_PER_HAND_OUT - due.len()).min(ids.len());
        due.extend(ids.drain(..take));
        if ids.is_empty() {
            first.remove();
        }
    }
    times.1 -= due.len();
    due.sort_unstable();
    due.dedup();
    due
}

/// The earliest deadline kept, if any.
pub(crate) fn earliest() -> Option<Instant> {
    times().0.first_key_value().map(|(due, _)| *due)
}

/// Waits until a deadline nearer than every one kept is added.
pub(crate) async fn nearer() {
    DEADLINES.wake.notified().await
}

/// How many deadlines are kept, for tests.
#[cfg(test)]
pub(crate) fn kept() -> usize {
    times().1
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_nearest_deadlines_are_kept_and_taken_in_order() {
        // One process-wide set: only this test touches it in this binary.
        let now = Instant::now();
        let at = Timestamptz::now();
        let ids: Vec<Due> = (0..3)
            .map(|_| (Uuid::new_v4(), Uuid::new_v4(), at))
            .collect();
        keep(now + Duration::from_secs(3600), ids[0]);
        keep(now, ids[1]);
        keep(now - Duration::from_millis(1), ids[2]);
        assert_eq!(kept(), 3);
        assert_eq!(earliest(), Some(now - Duration::from_millis(1)));

        let due = take_due();
        let mut expected = vec![ids[1], ids[2]];
        expected.sort_unstable();
        assert_eq!(due, expected, "only the passed deadlines are taken");
        assert_eq!(kept(), 1);
        assert!(take_due().is_empty(), "the far one has not passed");

        // Full: a nearer deadline lets the farthest go, a farther one is not kept.
        {
            let mut times = times();
            times.1 = DEADLINES_KEPT;
        }
        let near = (Uuid::new_v4(), Uuid::new_v4(), at);
        keep(now, near);
        keep(
            now + Duration::from_secs(7200),
            (Uuid::new_v4(), Uuid::new_v4(), at),
        );
        assert_eq!(take_due(), vec![near]);
        assert_eq!(earliest(), None, "the farthest deadline was let go");
        times().1 = 0;
    }
}
