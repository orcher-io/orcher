//! Shard → database routing — the seam that turns shared-Postgres (all shards in
//! one DB) into partitioned persistence (shards spread across many DBs) *without*
//! rewriting the engine. Consumers acquire a pool through the router instead of
//! holding a single `PgPool`, so going multi-DB later is a routing-table change,
//! not a code change.
//!
//! Design: `orcher.io/cluster-v2-partitioned-persistence.md`.
//!
//! This module is gated on the `storage` feature because it deals in real
//! `PgPool`s. [`SinglePoolRouter`] (every shard → the one pool) is the no-op
//! default, byte-identical to holding a single pool — it lets the seam land ahead
//! of any multi-DB code. [`MultiPoolRouter`] maps contiguous shard ranges to
//! distinct database pools (the actual partitioning). Neither routes anything yet —
//! the coordinator write-path conversion is the next, deliberate step.

use sqlx::PgPool;

use crate::shard::DEFAULT_VSHARDS;
use crate::types::ShardId;

/// Resolves the database pool that owns a shard's data. A workflow lives entirely
/// in one shard, so **all** of its state (executions, journal, timers, outbox) is
/// reachable through `pool_for_workflow` — a single DB, a single transaction.
pub trait ShardRouter: Send + Sync {
    /// The pool holding `shard`'s data.
    fn pool_for_shard(&self, shard: ShardId) -> &PgPool;

    /// The virtual-shard count this router hashes workflows against.
    fn vshards(&self) -> u32;

    /// Every pool behind the router — for scatter-gather reads (list/search across
    /// shards) and running migrations against each database.
    fn all_pools(&self) -> Vec<&PgPool>;

    /// The pool holding `workflow_id`'s data: `pool_for_shard(shard_of(workflow_id))`.
    fn pool_for_workflow(&self, workflow_id: &str) -> &PgPool {
        self.pool_for_shard(ShardId::of(workflow_id, self.vshards()))
    }
}

/// The no-op router: every shard resolves to the same single pool. Behaviour is
/// byte-identical to holding a bare `PgPool`, so it is the default until a
/// multi-database deployment supplies a real [`ShardRouter`].
#[derive(Debug)]
pub struct SinglePoolRouter {
    pool: PgPool,
    vshards: u32,
}

impl SinglePoolRouter {
    /// Route every shard to `pool`, using the default virtual-shard count.
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            vshards: DEFAULT_VSHARDS,
        }
    }

    /// Route every shard to `pool` with an explicit virtual-shard count.
    pub fn with_vshards(pool: PgPool, vshards: u32) -> Self {
        Self { pool, vshards }
    }
}

impl ShardRouter for SinglePoolRouter {
    fn pool_for_shard(&self, _shard: ShardId) -> &PgPool {
        &self.pool
    }
    fn vshards(&self) -> u32 {
        self.vshards
    }
    fn all_pools(&self) -> Vec<&PgPool> {
        vec![&self.pool]
    }
}

/// Which pool (of `n_pools`) owns `shard`: the shard space `[0, vshards)` is split
/// into `n_pools` contiguous, near-equal ranges. Contiguous (vs hash-striped) so a
/// range's data is co-located and a future range can be moved to a new database as
/// one block during rebalancing. Deterministic and pure — the routing invariant.
fn pool_index(shard: ShardId, n_pools: usize, vshards: u32) -> usize {
    debug_assert!(n_pools > 0 && vshards > 0);
    // shard * n / vshards, saturating at the last pool.
    let idx = (shard.0 as u64 * n_pools as u64 / vshards as u64) as usize;
    idx.min(n_pools - 1)
}

/// Add to `out` each of `pools` that holds a shard in one of `ranges`, once.
///
/// Shards map to pools in contiguous blocks, so a range's pools are the ones
/// between its two ends' pools: no need to visit every shard in between.
fn pools_in_ranges<'a>(
    pools: &'a [PgPool],
    vshards: u32,
    ranges: &[(i32, i32)],
    out: &mut Vec<&'a PgPool>,
) {
    for &(lo, hi) in ranges {
        if hi < lo || hi < 0 {
            continue;
        }
        let first = pool_index(ShardId(lo.max(0) as u32), pools.len(), vshards);
        let last = pool_index(ShardId(hi as u32), pools.len(), vshards);
        for pool in &pools[first..=last] {
            orcher_storage::sharding::pool_routing::push_distinct(out, pool);
        }
    }
}

/// Routes shard ranges to distinct database pools — the partitioned-persistence
/// router. The shard space is split into contiguous ranges, one per pool, so
/// aggregate write capacity grows with the number of databases. Adding a database
/// (and reassigning a range to it) is the "add capacity" operation; live movement
/// of a range's data between databases (rebalancing) is a later step, made safe by
/// the shard fencing token.
#[derive(Debug)]
pub struct MultiPoolRouter {
    pools: Vec<PgPool>,
    vshards: u32,
}

impl MultiPoolRouter {
    /// Build a router over `pools` (one Postgres per entry), using the default
    /// virtual-shard count. Panics if `pools` is empty — a router needs a database.
    pub fn new(pools: Vec<PgPool>) -> Self {
        Self::with_vshards(pools, DEFAULT_VSHARDS)
    }

    /// Build a router with an explicit virtual-shard count.
    pub fn with_vshards(pools: Vec<PgPool>, vshards: u32) -> Self {
        assert!(
            !pools.is_empty(),
            "MultiPoolRouter requires at least one pool"
        );
        assert!(vshards > 0, "vshards must be > 0");
        Self { pools, vshards }
    }
}

impl ShardRouter for MultiPoolRouter {
    fn pool_for_shard(&self, shard: ShardId) -> &PgPool {
        &self.pools[pool_index(shard, self.pools.len(), self.vshards)]
    }
    fn vshards(&self) -> u32 {
        self.vshards
    }
    fn all_pools(&self) -> Vec<&PgPool> {
        self.pools.iter().collect()
    }
}

// Bridge the routers to the storage-layer resolver seam so repositories can route a
// workflow's writes/reads to its shard's pool without depending on this crate. The
// routing key is the `workflow_executions.id` UUID (stringified), matching how the
// coordinator hashes it. `SinglePoolRouter`/`MultiPoolRouter` are namespace-agnostic
// (one shared set), so they ignore `namespace_id`; [`NamespacePlacement`] adds
// per-namespace pool-sets on top.
impl orcher_storage::sharding::pool_routing::ShardPoolResolver for SinglePoolRouter {
    fn pool_for_workflow(
        &self,
        _namespace_id: Option<uuid::Uuid>,
        workflow_id: uuid::Uuid,
    ) -> &PgPool {
        ShardRouter::pool_for_workflow(self, &workflow_id.to_string())
    }
    fn all_pools(&self) -> Vec<&PgPool> {
        ShardRouter::all_pools(self)
    }

    fn shard_of(&self, workflow_id: uuid::Uuid) -> i32 {
        // Same derivation as pool_for_workflow above — see the trait doc.
        ShardId::of(&workflow_id.to_string(), ShardRouter::vshards(self)).0 as i32
    }

    fn pools_for_shard(&self, shard_id: i32) -> Vec<&PgPool> {
        vec![ShardRouter::pool_for_shard(self, ShardId(shard_id as u32))]
    }

    fn position_among(
        &self,
        routing_id: uuid::Uuid,
        databases: usize,
        vshards: u32,
    ) -> Option<usize> {
        position_among(routing_id, databases, vshards)
    }

    fn vshards(&self) -> Option<u32> {
        Some(self.vshards)
    }
}

impl orcher_storage::sharding::pool_routing::ShardPoolResolver for MultiPoolRouter {
    fn pool_for_workflow(
        &self,
        _namespace_id: Option<uuid::Uuid>,
        workflow_id: uuid::Uuid,
    ) -> &PgPool {
        ShardRouter::pool_for_workflow(self, &workflow_id.to_string())
    }
    fn all_pools(&self) -> Vec<&PgPool> {
        ShardRouter::all_pools(self)
    }

    fn shard_of(&self, workflow_id: uuid::Uuid) -> i32 {
        // Same derivation as pool_for_workflow above — see the trait doc.
        ShardId::of(&workflow_id.to_string(), ShardRouter::vshards(self)).0 as i32
    }

    fn pools_for_shard(&self, shard_id: i32) -> Vec<&PgPool> {
        vec![ShardRouter::pool_for_shard(self, ShardId(shard_id as u32))]
    }

    fn pools_for_ranges(&self, ranges: &[(i32, i32)]) -> Vec<&PgPool> {
        let mut pools = Vec::new();
        pools_in_ranges(&self.pools, self.vshards, ranges, &mut pools);
        pools
    }

    fn position_among(
        &self,
        routing_id: uuid::Uuid,
        databases: usize,
        vshards: u32,
    ) -> Option<usize> {
        position_among(routing_id, databases, vshards)
    }

    fn vshards(&self) -> Option<u32> {
        Some(self.vshards)
    }
}

/// Of `databases` databases in a shard space of `vshards`, the position of the
/// one a run routed by `routing_id` is written to: the derivation every
/// router here routes by.
fn position_among(routing_id: uuid::Uuid, databases: usize, vshards: u32) -> Option<usize> {
    (databases > 0 && vshards > 0).then(|| {
        pool_index(
            ShardId::of(&routing_id.to_string(), vshards),
            databases,
            vshards,
        )
    })
}

/// A set of database pools that a namespace's workflows are distributed across by
/// `hash(workflow_id)` — the unit of persistence **placement**. One `PoolSet` is the
/// shared default; a namespace pinned to its own set gets dedicated capacity.
#[derive(Debug)]
pub struct PoolSet {
    pools: Vec<PgPool>,
    vshards: u32,
}

impl PoolSet {
    /// A pool-set over `pools`, using the default virtual-shard count. Panics if empty.
    pub fn new(pools: Vec<PgPool>) -> Self {
        Self::with_vshards(pools, DEFAULT_VSHARDS)
    }

    /// A pool-set with an explicit virtual-shard count.
    pub fn with_vshards(pools: Vec<PgPool>, vshards: u32) -> Self {
        assert!(!pools.is_empty(), "PoolSet requires at least one pool");
        assert!(vshards > 0, "vshards must be > 0");
        Self { pools, vshards }
    }

    fn pool_for_workflow(&self, workflow_id: &str) -> &PgPool {
        let shard = ShardId::of(workflow_id, self.vshards);
        &self.pools[pool_index(shard, self.pools.len(), self.vshards)]
    }

    fn pools(&self) -> impl Iterator<Item = &PgPool> {
        self.pools.iter()
    }
}

/// Namespace-aware persistence placement: every namespace's workflows live in a
/// [`PoolSet`]. The `default` set holds every namespace unless an `override` pins one
/// to a dedicated set (per-tenant capacity / isolation / residency — a **Cloud**
/// policy; OSS ships only the default, so routing is namespace-agnostic and identical
/// to a bare [`MultiPoolRouter`]). This is the shape the matching layer and future
/// `namespace → cluster` replication also key off. Design:
/// `orcher.io/cluster-v3-namespace-aware-sharding.md`.
#[derive(Debug)]
pub struct NamespacePlacement {
    default_set: PoolSet,
    overrides: std::collections::HashMap<uuid::Uuid, PoolSet>,
    /// The lists of databases engines have run with, once read.
    layouts: std::sync::OnceLock<
        std::sync::Arc<orcher_storage::sharding::database_layouts::DatabaseLayouts>,
    >,
    /// A pool that fails at once, for a run on a database this engine does
    /// not have: made when first needed.
    nowhere: std::sync::OnceLock<PgPool>,
}

impl NamespacePlacement {
    /// Placement with a single shared default set over `default_pools` and no
    /// per-namespace overrides — the OSS configuration.
    pub fn new(default_pools: Vec<PgPool>) -> Self {
        Self {
            default_set: PoolSet::new(default_pools),
            overrides: std::collections::HashMap::new(),
            layouts: std::sync::OnceLock::new(),
            nowhere: std::sync::OnceLock::new(),
        }
    }

    /// Route starts under a workflow id by the lists of databases engines
    /// have run with. Set once; a second call is ignored.
    pub fn set_layouts(
        &self,
        layouts: std::sync::Arc<orcher_storage::sharding::database_layouts::DatabaseLayouts>,
    ) {
        let _ = self.layouts.set(layouts);
    }

    /// Pin `namespace_id` to a dedicated pool-set (a Cloud placement policy).
    pub fn with_override(mut self, namespace_id: uuid::Uuid, pools: Vec<PgPool>) -> Self {
        self.overrides.insert(namespace_id, PoolSet::new(pools));
        self
    }

    /// The pool of the run routed by `routing_id` in the default set: its
    /// database under the list of databases its id carries the number of
    /// ([`orcher_storage::sharding::database_layouts`]), so that adding a
    /// database moves no run. Routed by the current list until the lists are
    /// read, or when a namespace is pinned to a set of its own.
    fn route(&self, routing_id: uuid::Uuid) -> &PgPool {
        let set = &self.default_set;
        match self.layouts.get() {
            Some(layouts) if self.overrides.is_empty() => {
                match layouts.database_of(self, routing_id) {
                    Some(position) if position < set.pools.len() => &set.pools[position],
                    _ => self.nowhere(),
                }
            }
            _ => set.pool_for_workflow(&routing_id.to_string()),
        }
    }

    fn nowhere(&self) -> &PgPool {
        self.nowhere.get_or_init(|| {
            orcher_storage::sharding::database_health::nowhere_pool(
                self.default_set.pools[0].connect_options().as_ref().clone(),
            )
        })
    }

    /// Each pool of the default set that can hold `shard` under a list of
    /// databases runs are made under, once. `None` when that is not known:
    /// then the current list's alone.
    fn pools_of_shard_in_use<'a>(&'a self, shard: ShardId, out: &mut Vec<&'a PgPool>) -> bool {
        let Some(layouts) = self.layouts.get() else {
            return false;
        };
        if !self.overrides.is_empty() {
            return false;
        }
        let set = &self.default_set;
        let mut known = true;
        layouts.each_list_in_use(|layout| {
            if layout.vshards != set.vshards || layout.databases.is_empty() {
                known = false;
                return;
            }
            let at = pool_index(shard, layout.databases.len(), layout.vshards);
            if let Some(position) = layouts.position_here(&layout.databases[at]) {
                if position < set.pools.len() {
                    orcher_storage::sharding::pool_routing::push_distinct(
                        out,
                        &set.pools[position],
                    );
                }
            }
        });
        if !known {
            out.clear();
            out.extend(set.pools.iter());
        }
        true
    }

    /// The first shard after `shard` where the pool of some list in use
    /// changes: the next block start under any of them.
    fn next_block(&self, shard: u32) -> u32 {
        let vshards = self.default_set.vshards;
        let mut next = vshards;
        if let Some(layouts) = self.layouts.get() {
            layouts.each_list_in_use(|layout| {
                let n = layout.databases.len().max(1) as u64;
                let at = pool_index(ShardId(shard), n as usize, vshards) as u64;
                // The first shard of block at+1: ceil((at+1) * vshards / n).
                let start = ((at + 1) * vshards as u64).div_ceil(n) as u32;
                if start > shard {
                    next = next.min(start);
                }
            });
        }
        next.max(shard + 1)
    }
}

impl orcher_storage::sharding::pool_routing::ShardPoolResolver for NamespacePlacement {
    fn pool_for_workflow(
        &self,
        namespace_id: Option<uuid::Uuid>,
        workflow_id: uuid::Uuid,
    ) -> &PgPool {
        match namespace_id.and_then(|ns| self.overrides.get(&ns)) {
            Some(set) => set.pool_for_workflow(&workflow_id.to_string()),
            None => self.route(workflow_id),
        }
    }
    fn all_pools(&self) -> Vec<&PgPool> {
        let mut pools: Vec<&PgPool> = self.default_set.pools().collect();
        for set in self.overrides.values() {
            pools.extend(set.pools());
        }
        pools
    }

    fn shard_of(&self, workflow_id: uuid::Uuid) -> i32 {
        // Same derivation as pool_for_workflow above — see the trait doc.
        ShardId::of(&workflow_id.to_string(), ShardRouter::vshards(self)).0 as i32
    }

    fn pools_for_shard(&self, shard_id: i32) -> Vec<&PgPool> {
        // The shard's pool in the default set and in every pinned set: a
        // namespace pinned elsewhere writes the same shard id to its own set.
        let shard = ShardId(shard_id as u32);
        let mut pools = Vec::new();
        if self.pools_of_shard_in_use(shard, &mut pools) {
            return pools;
        }
        std::iter::once(&self.default_set)
            .chain(self.overrides.values())
            .map(|set| &set.pools[pool_index(shard, set.pools.len(), set.vshards)])
            .collect()
    }

    fn pools_for_ranges(&self, ranges: &[(i32, i32)]) -> Vec<&PgPool> {
        let mut pools = Vec::new();
        if self.layouts.get().is_some() && self.overrides.is_empty() {
            // Under each list in use a range's pools are those between its
            // ends' pools, as below; the lists are few, so walk the ends of
            // each block instead of every shard.
            for &(lo, hi) in ranges {
                if hi < lo || hi < 0 {
                    continue;
                }
                let (lo, hi) = (lo.max(0) as u32, hi as u32);
                let mut shard = lo;
                loop {
                    let mut here = Vec::new();
                    self.pools_of_shard_in_use(ShardId(shard), &mut here);
                    for pool in here {
                        orcher_storage::sharding::pool_routing::push_distinct(&mut pools, pool);
                    }
                    if shard >= hi || pools.len() == self.default_set.pools.len() {
                        break;
                    }
                    shard = self.next_block(shard).min(hi);
                }
            }
            return pools;
        }
        for set in std::iter::once(&self.default_set).chain(self.overrides.values()) {
            pools_in_ranges(&set.pools, set.vshards, ranges, &mut pools);
        }
        pools
    }

    // Only with the default set alone: a namespace pinned to a set of its own
    // routes among other databases than `all_pools` lists first.
    fn position_among(
        &self,
        routing_id: uuid::Uuid,
        databases: usize,
        vshards: u32,
    ) -> Option<usize> {
        if !self.overrides.is_empty() {
            return None;
        }
        position_among(routing_id, databases, vshards)
    }

    fn vshards(&self) -> Option<u32> {
        self.overrides
            .is_empty()
            .then_some(self.default_set.vshards)
    }

    fn database_layouts(
        &self,
    ) -> Option<&orcher_storage::sharding::database_layouts::DatabaseLayouts> {
        self.layouts.get().map(|layouts| &**layouts)
    }
}

// The coordinator's write path uses `ShardRouter` (no namespace in scope yet), so it
// routes the default set. This agrees with the resolver for every namespace on the
// default set — i.e. all of OSS. Threading `namespace_id` through the coordinator is
// required only once dedicated pool-sets exist (Cloud) and is tracked as a follow-up.
impl ShardRouter for NamespacePlacement {
    fn pool_for_workflow(&self, workflow_id: &str) -> &PgPool {
        match uuid::Uuid::parse_str(workflow_id) {
            Ok(id) => self.route(id),
            Err(_) => self.pool_for_shard(ShardId::of(workflow_id, self.default_set.vshards)),
        }
    }
    fn pool_for_shard(&self, shard: ShardId) -> &PgPool {
        let set = &self.default_set;
        &set.pools[pool_index(shard, set.pools.len(), set.vshards)]
    }
    fn vshards(&self) -> u32 {
        self.default_set.vshards
    }
    fn all_pools(&self) -> Vec<&PgPool> {
        orcher_storage::sharding::pool_routing::ShardPoolResolver::all_pools(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn test_pool() -> PgPool {
        let url = std::env::var("DATABASE_URL")
            .unwrap_or_else(|_| "postgresql://localhost/orcher_cluster_test".to_string());
        PgPool::connect(&url).await.expect("connect")
    }

    #[tokio::test]
    #[ignore] // requires DATABASE_URL
    async fn single_pool_routes_every_shard_and_workflow_to_the_one_pool() {
        let router = SinglePoolRouter::new(test_pool().await);
        let base = router.pool_for_shard(ShardId(0));
        // Every shard → the same pool (pointer-identical).
        for i in [1u32, 7, 100, 4095] {
            assert!(std::ptr::eq(router.pool_for_shard(ShardId(i)), base));
        }
        // pool_for_workflow resolves via shard_of → the same pool.
        for wf in ["ord_1", "abc-123", ""] {
            assert!(std::ptr::eq(router.pool_for_workflow(wf), base));
        }
        assert_eq!(router.all_pools().len(), 1);
    }

    // ── pure range-mapping logic (no database) ────────────────────────────────

    #[test]
    fn pool_index_splits_the_shard_space_into_contiguous_equal_ranges() {
        let vshards = 4096;
        // 4 pools → 4 contiguous ranges of 1024.
        assert_eq!(pool_index(ShardId(0), 4, vshards), 0);
        assert_eq!(pool_index(ShardId(1023), 4, vshards), 0);
        assert_eq!(pool_index(ShardId(1024), 4, vshards), 1);
        assert_eq!(pool_index(ShardId(2048), 4, vshards), 2);
        assert_eq!(pool_index(ShardId(3072), 4, vshards), 3);
        // The very last shard stays in-bounds (saturates at the last pool).
        assert_eq!(pool_index(ShardId(vshards - 1), 4, vshards), 3);
        // One pool → everything routes to it.
        for s in [0u32, 1, 2048, vshards - 1] {
            assert_eq!(pool_index(ShardId(s), 1, vshards), 0);
        }
    }

    #[test]
    fn pool_index_covers_every_pool_and_never_out_of_bounds() {
        let vshards = 4096;
        for n in [1usize, 2, 3, 5, 8] {
            let mut seen = vec![false; n];
            for s in 0..vshards {
                let idx = pool_index(ShardId(s), n, vshards);
                assert!(idx < n, "index {idx} out of bounds for {n} pools");
                seen[idx] = true;
            }
            assert!(
                seen.iter().all(|&b| b),
                "every one of {n} pools owns some shard"
            );
        }
    }

    /// A range's databases, read from its ends, are exactly those the
    /// walk over every shard in it finds.
    /// A start reads the databases `position_among` names: it has to be the
    /// database `pool_for_workflow` writes the run to, or the run is missed.
    #[tokio::test]
    async fn a_run_is_placed_where_position_among_says() {
        use orcher_storage::sharding::ShardPoolResolver;
        let lazy = || PgPool::connect_lazy("postgres://localhost/none").unwrap();
        let placement = NamespacePlacement::new(vec![lazy(), lazy(), lazy()]);
        let vshards = ShardPoolResolver::vshards(&placement).expect("one shard space");
        let all = ShardPoolResolver::all_pools(&placement);
        for _ in 0..500 {
            let id = uuid::Uuid::new_v4();
            let at = placement.position_among(id, all.len(), vshards).unwrap();
            assert!(std::ptr::eq(
                all[at],
                ShardPoolResolver::pool_for_workflow(&placement, None, id)
            ));
        }
        let pinned =
            NamespacePlacement::new(vec![lazy()]).with_override(uuid::Uuid::new_v4(), vec![lazy()]);
        assert_eq!(
            pinned.position_among(uuid::Uuid::new_v4(), 2, vshards),
            None
        );
        assert_eq!(ShardPoolResolver::vshards(&pinned), None);
    }

    #[tokio::test]
    async fn the_databases_of_a_range_are_those_of_its_shards() {
        use orcher_storage::sharding::ShardPoolResolver;
        let lazy = || PgPool::connect_lazy("postgres://localhost/none").unwrap();
        let vshards = 64;
        let placement = NamespacePlacement {
            default_set: PoolSet::with_vshards(vec![lazy(), lazy(), lazy()], vshards),
            overrides: Default::default(),
            layouts: Default::default(),
            nowhere: Default::default(),
        };
        let walk = |ranges: &[(i32, i32)]| {
            let mut pools: Vec<&PgPool> = Vec::new();
            for &(lo, hi) in ranges {
                for shard in lo..=hi {
                    for pool in placement.pools_for_shard(shard) {
                        orcher_storage::sharding::pool_routing::push_distinct(&mut pools, pool);
                    }
                }
            }
            pools
        };
        for ranges in [
            vec![(0, 63)],
            vec![(0, 0)],
            vec![(21, 22)],
            vec![(43, 63)],
            vec![(50, 60), (0, 5)],
            vec![(10, 9)],
        ] {
            let fast = placement.pools_for_ranges(&ranges);
            let slow = walk(&ranges);
            assert_eq!(fast.len(), slow.len(), "{ranges:?}");
            for pool in slow {
                assert!(fast.iter().any(|p| std::ptr::eq(*p, pool)), "{ranges:?}");
            }
        }
    }

    #[tokio::test]
    #[ignore] // requires DATABASE_URL
    async fn multi_pool_distributes_shards_across_pools() {
        // Two distinct pool objects (same DB is fine — we assert on routing, not data).
        let router = MultiPoolRouter::new(vec![test_pool().await, test_pool().await]);
        let lo = router.pool_for_shard(ShardId(0));
        let hi = router.pool_for_shard(ShardId(DEFAULT_VSHARDS - 1));
        // Low and high shards land on different pools.
        assert!(
            !std::ptr::eq(lo, hi),
            "low and high shards must route to different pools"
        );
        assert!(std::ptr::eq(router.pool_for_shard(ShardId(1)), lo));
        assert!(std::ptr::eq(
            router.pool_for_shard(ShardId(DEFAULT_VSHARDS - 2)),
            hi
        ));
        assert_eq!(router.all_pools().len(), 2);
    }
}
