//! Which databases a claim or a sweep reads.
//!
//! With shard databases, every engine used to read every database on every
//! poll, and each extra database added a query to each poll on each engine.
//! An engine owns whole databases' worth of shards (ownership ranges are cut
//! on database boundaries), so a claim filtered to its own shards can only
//! ever find rows in its own databases: these helpers pick exactly those.
//!
//! The one-in-N unfiltered sweep poll exists so a stale membership view cannot
//! strand a range. It reads this engine's databases and **one** other, a
//! different one each sweep, rather than all of them. Every database is still
//! swept in turn, and no poll reads all N.
//!
//! A database the checks found down ([`super::database_health`]) is left out
//! of all of these, so the others' work goes on while it is away.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use sqlx::PgPool;

use super::claim_scope::{ClaimBounds, ClaimParams, ClaimScope};
use super::database_health::answering;
use super::pool_routing::ShardPoolResolver;

/// The shard filter a read binds, and the databases it reads.
#[derive(Debug)]
pub struct ScopedPools<'a> {
    /// Bind values for [`shard_predicate`](super::shard_predicate).
    pub params: ClaimParams,
    /// The databases to read, this engine's own first.
    pub pools: Vec<&'a PgPool>,
}

/// Which way a sweep poll goes next: shared by a store's clones.
#[derive(Debug, Default, Clone)]
pub struct SweepCursor(Arc<AtomicUsize>);

impl SweepCursor {
    fn next(&self) -> usize {
        self.0.fetch_add(1, Ordering::Relaxed)
    }
}

/// The databases holding the shards in `bounds`. `None` when they cannot be
/// told apart: no resolver, no bounds, or a resolver that names none.
fn owned<'a>(
    resolver: Option<&'a dyn ShardPoolResolver>,
    bounds: Option<&ClaimBounds>,
) -> Option<Vec<&'a PgPool>> {
    let (resolver, bounds) = (resolver?, bounds?);
    let ranges: Vec<(i32, i32)> = bounds
        .los
        .iter()
        .copied()
        .zip(bounds.his.iter().copied())
        .collect();
    let pools = resolver.pools_for_ranges(&ranges);
    (!pools.is_empty()).then_some(pools)
}

/// Every database, or `own` without a resolver.
fn every<'a>(resolver: Option<&'a dyn ShardPoolResolver>, own: &'a PgPool) -> Vec<&'a PgPool> {
    match resolver {
        Some(resolver) => resolver.all_pools(),
        None => vec![own],
    }
}

/// For a pass every engine runs over only its own shards (retries, delayed
/// starts, expired leases): the filter for exactly those shards, and the
/// databases that hold them. Unfiltered over every database when ownership is
/// unknown, as [`ClaimBounds::for_owned`] fails open.
pub fn for_owned<'a>(
    resolver: Option<&'a dyn ShardPoolResolver>,
    own: &'a PgPool,
    scope: Option<&Arc<dyn ClaimScope>>,
) -> ScopedPools<'a> {
    let bounds = ClaimBounds::for_owned(scope);
    let pools = owned(resolver, bounds.as_ref()).unwrap_or_else(|| every(resolver, own));
    ScopedPools {
        params: ClaimBounds::params(bounds.as_ref()),
        pools: answering(pools),
    }
}

/// For a poll: the filter [`ClaimBounds::for_poll`] picks, and the databases
/// holding this engine's shards. A sweep poll, unfiltered, reads those and the
/// next other database in turn. Unfiltered over every database when ownership
/// is unknown.
pub fn for_poll<'a>(
    resolver: Option<&'a dyn ShardPoolResolver>,
    own: &'a PgPool,
    scope: Option<&Arc<dyn ClaimScope>>,
    cursor: &SweepCursor,
) -> ScopedPools<'a> {
    let filter = ClaimBounds::for_poll(scope);
    let params = ClaimBounds::params(filter.as_ref());
    if filter.is_some() {
        let pools = owned(resolver, filter.as_ref()).unwrap_or_else(|| every(resolver, own));
        return ScopedPools {
            params,
            pools: answering(pools),
        };
    }
    // A sweep, or nothing known: which of the two decides the databases.
    match owned_and_next_other(resolver, scope, cursor) {
        Some((mut pools, other)) => {
            pools.extend(other);
            ScopedPools {
                params,
                pools: answering(pools),
            }
        }
        None => ScopedPools {
            params,
            pools: answering(every(resolver, own)),
        },
    }
}

/// The databases holding this engine's shards, and the next of the others in
/// turn (none when it owns them all). `None` when ownership is unknown or
/// there is no resolver to tell databases apart: read every database then.
///
/// For a read with no shard column to filter on, such as the matching
/// queue's, which can only be scoped by database.
pub fn owned_and_next_other<'a>(
    resolver: Option<&'a dyn ShardPoolResolver>,
    scope: Option<&Arc<dyn ClaimScope>>,
    cursor: &SweepCursor,
) -> Option<(Vec<&'a PgPool>, Option<&'a PgPool>)> {
    let owned = owned(resolver, ClaimBounds::for_owned(scope).as_ref())?;
    let others: Vec<&PgPool> = resolver?
        .all_pools()
        .into_iter()
        .filter(|p| !owned.iter().any(|o| std::ptr::eq(*o, *p)))
        .collect();
    let other = (!others.is_empty())
        .then(|| others[cursor.next() % others.len()])
        .filter(|other| super::database_health::answers(other));
    Some((answering(owned), other))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU32;

    /// Four databases, 0-3, with shards `0..16` in blocks of four.
    #[derive(Debug)]
    struct Four(Vec<PgPool>);

    impl ShardPoolResolver for Four {
        fn pool_for_workflow(&self, _: Option<uuid::Uuid>, _: uuid::Uuid) -> &PgPool {
            &self.0[0]
        }
        fn all_pools(&self) -> Vec<&PgPool> {
            self.0.iter().collect()
        }
        fn shard_of(&self, _: uuid::Uuid) -> i32 {
            0
        }
        fn pools_for_shard(&self, shard: i32) -> Vec<&PgPool> {
            vec![&self.0[(shard / 4) as usize]]
        }
    }

    #[derive(Debug)]
    struct Owns {
        ranges: Vec<(i32, i32)>,
        polls: AtomicU32,
        sweep_every: u32,
    }

    impl ClaimScope for Owns {
        fn owned_ranges(&self) -> Vec<(i32, i32)> {
            self.ranges.clone()
        }
        fn should_sweep(&self) -> bool {
            let seen = self.polls.fetch_add(1, Ordering::Relaxed) + 1;
            self.sweep_every > 0 && seen.is_multiple_of(self.sweep_every)
        }
    }

    fn four() -> Four {
        // Lazy pools never connect: these tests only compare which pool.
        let pool = || PgPool::connect_lazy("postgres://localhost/none").unwrap();
        Four(vec![pool(), pool(), pool(), pool()])
    }

    fn owns(ranges: Vec<(i32, i32)>, sweep_every: u32) -> Arc<dyn ClaimScope> {
        Arc::new(Owns {
            ranges,
            polls: AtomicU32::new(0),
            sweep_every,
        })
    }

    fn indexes(dbs: &Four, pools: &[&PgPool]) -> Vec<usize> {
        pools
            .iter()
            .map(|p| dbs.0.iter().position(|d| std::ptr::eq(d, *p)).unwrap())
            .collect()
    }

    #[tokio::test]
    async fn a_filtered_poll_reads_only_the_owned_databases() {
        let dbs = four();
        let scope = owns(vec![(4, 11)], 0);
        let read = for_poll(Some(&dbs), &dbs.0[0], Some(&scope), &SweepCursor::default());
        assert_eq!(indexes(&dbs, &read.pools), vec![1, 2]);
        assert_eq!(read.params.0, Some(vec![4]));
    }

    #[tokio::test]
    async fn a_sweep_reads_the_owned_databases_and_one_other_in_turn() {
        let dbs = four();
        let scope = owns(vec![(4, 7)], 1);
        let cursor = SweepCursor::default();
        let mut others = Vec::new();
        for _ in 0..3 {
            let read = for_poll(Some(&dbs), &dbs.0[0], Some(&scope), &cursor);
            assert_eq!(read.params.0, None, "a sweep is unfiltered");
            let read = indexes(&dbs, &read.pools);
            assert_eq!(read.len(), 2, "never every database: {read:?}");
            assert_eq!(read[0], 1, "its own first");
            others.push(read[1]);
        }
        others.sort();
        assert_eq!(others, vec![0, 2, 3], "every other database in turn");
    }

    #[tokio::test]
    async fn unknown_ownership_reads_every_database() {
        let dbs = four();
        let nobody = owns(vec![], 0);
        let read = for_poll(
            Some(&dbs),
            &dbs.0[0],
            Some(&nobody),
            &SweepCursor::default(),
        );
        assert_eq!(indexes(&dbs, &read.pools), vec![0, 1, 2, 3]);
        let read = for_owned(Some(&dbs), &dbs.0[0], None);
        assert_eq!(indexes(&dbs, &read.pools), vec![0, 1, 2, 3]);
        assert_eq!(read.params.0, None);
    }

    #[tokio::test]
    async fn an_owned_pass_reads_only_the_owned_databases() {
        let dbs = four();
        let scope = owns(vec![(12, 15), (0, 3)], 1);
        let read = for_owned(Some(&dbs), &dbs.0[0], Some(&scope));
        assert_eq!(indexes(&dbs, &read.pools), vec![3, 0]);
        assert_eq!(read.params.0, Some(vec![12, 0]));
    }
}
