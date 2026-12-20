//! The starvation guard on claims that hand work out by priority.
//!
//! A queue's claims take its highest-priority work first, so lower-priority
//! work waits for as long as higher-priority work keeps arriving: without a
//! guard, forever. One claim in [`OLDEST_FIRST_EVERY`] instead takes from the
//! priority tier whose oldest waiting work is the oldest on the queue, so every
//! tier keeps a share of the claims however busy the tiers above it are.
//!
//! The guard picks a tier rather than ordering by age alone, so its claim
//! reads the same index every other claim does, ordered by priority, then age:
//! a walk over the tiers that hold waiting work, one index probe each, then the
//! claim of that tier's oldest row. Ageing priorities by wait time would put a
//! time-dependent expression in the claim's order, which no index can serve.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// One claim in this many takes the oldest tier's work. The other claims
/// take the highest priority's, so a tier below the highest is guaranteed
/// at least this share of a busy queue's claims.
pub const OLDEST_FIRST_EVERY: u64 = 10;

/// Counts a store's claims to say which take the oldest tier's work.
/// Shared by the store's clones; counted per engine, as every claim an
/// engine makes goes through one store.
#[derive(Debug, Clone, Default)]
pub struct StarvationGuard(Arc<AtomicU64>);

impl StarvationGuard {
    /// Whether this claim, counted now, is the one in
    /// [`OLDEST_FIRST_EVERY`] that takes the oldest tier's work.
    pub fn oldest_first(&self) -> bool {
        self.0.fetch_add(1, Ordering::Relaxed) % OLDEST_FIRST_EVERY == OLDEST_FIRST_EVERY - 1
    }
}

/// A scalar subquery naming the priority tier whose oldest row is the oldest
/// of `table`'s rows matching `filter`, or NULL when none match.
///
/// `priority` is the expression the claim's index orders by, descending, and
/// `age` the column it orders by within a tier; `filter` names the rows
/// waiting on the queue (the index's leading columns and predicate), and
/// `alias` is the table's alias in it. Tiers are found one index probe at a
/// time, each the highest below the last, so the walk costs a probe per tier
/// holding waiting work, never a scan of the work itself.
pub fn oldest_tier(table: &str, alias: &str, priority: &str, age: &str, filter: &str) -> String {
    format!(
        "(WITH RECURSIVE tiers(p) AS ( \
             (SELECT {priority} FROM {table} {alias} WHERE {filter} \
              ORDER BY {priority} DESC LIMIT 1) \
           UNION ALL \
             SELECT (SELECT {priority} FROM {table} {alias} WHERE {filter} AND {priority} < tiers.p \
                     ORDER BY {priority} DESC LIMIT 1) \
             FROM tiers WHERE tiers.p IS NOT NULL \
         ) \
         SELECT tiers.p FROM tiers \
         CROSS JOIN LATERAL (SELECT {age} AS head FROM {table} {alias} \
                             WHERE {filter} AND {priority} = tiers.p \
                             ORDER BY {age} LIMIT 1) h \
         WHERE tiers.p IS NOT NULL \
         ORDER BY h.head LIMIT 1)"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_claim_in_n_takes_the_oldest_tier() {
        let guard = StarvationGuard::default();
        let turns: Vec<bool> = (0..2 * OLDEST_FIRST_EVERY)
            .map(|_| guard.oldest_first())
            .collect();
        assert_eq!(turns.iter().filter(|t| **t).count(), 2);
        assert!(turns[OLDEST_FIRST_EVERY as usize - 1]);
        assert!(!guard.clone().oldest_first());
    }
}
