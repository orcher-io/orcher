//! Postgres repository backing the matching partitions (the `matching_partitions`
//! table, on the database of each task's workflow).

use std::time::Duration;

use async_trait::async_trait;
use orcher_common::{error::OrcherError, OrcherResult};
use sqlx::PgPool;
use uuid::Uuid;

use super::{MatchTask, MatchingStore};
use crate::repositories::starvation::{oldest_tier, StarvationGuard};
use crate::sharding::{scoped_pools, ClaimScope, SweepCursor};

/// Postgres-backed matching store over the `matching_partitions` table.
///
/// A task waits in the partition on its workflow's database: the one its
/// row, its outbox row and its journal are written to, so it is put there in
/// the transaction that schedules it and taken out in the one that starts it,
/// whatever the number of databases (orcher-io/orcher#18). Without shard
/// databases that is the one database.
///
/// In a cluster, with a claim scope set, a claim reads the databases holding
/// this engine's shards and, when they have nothing for it, one other
/// database, a different one each time: never all of them. The other one
/// keeps a worker that polls only this engine served from every database
/// until a poll can be handed to the engine that owns the task. The lease
/// sweep reads only this engine's databases; every engine sweeps its own.
/// Without a scope, claims and sweeps read every database, starting from a
/// different one each claim so none waits behind another.
#[derive(Debug, Clone)]
pub struct PgMatchingStore {
    pool: PgPool,
    /// Where each workflow's rows are, once the engine sets it; see
    /// [`set_shard_resolver`](Self::set_shard_resolver).
    shard_resolver: std::sync::Arc<
        std::sync::OnceLock<std::sync::Arc<dyn crate::sharding::pool_routing::ShardPoolResolver>>,
    >,
    /// The database the next claim starts from.
    next_pool: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    /// The shards this engine owns, once the engine sets it; see
    /// [`set_claim_scope`](Self::set_claim_scope).
    claim_scope: std::sync::Arc<std::sync::OnceLock<std::sync::Arc<dyn ClaimScope>>>,
    /// Which other database the next claim reads when this engine's own
    /// have nothing.
    other_pool: SweepCursor,
    /// The cluster node this engine runs as, recorded on every claim it makes
    /// so that if it dies its survivors can find the ones it left undelivered.
    /// `None` without clustering.
    node: Option<String>,
    /// Which claims take the oldest priority tier's task; see
    /// [`crate::repositories::starvation`].
    guard: StarvationGuard,
    /// The fairness gate its claims consult; open until the engine sets it.
    handout_gate: crate::repositories::handout_gate::GateSlot,
    /// Turns between fairness keys on each queue with a backlog.
    fair_turns: std::sync::Arc<crate::repositories::fair_turns::FairTurns>,
}

/// A matching row's fairness key, as `idx_matching_ready_by_key` (V109)
/// indexes it: the task's own, else its organization's, else empty.
const MATCH_KEY: &str = "COALESCE(mp.payload->>'fairness_key', mp.organization_id::text, '')";

/// A matching row's dispatch priority, as `idx_matching_ready_priority`
/// (V098) orders by it.
const MATCH_PRIORITY: &str = "COALESCE((t.payload->>'priority')::integer, 0)";

impl PgMatchingStore {
    /// A store over `pool` (the coordination database pool), the only one
    /// until a shard resolver is set.
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            shard_resolver: Default::default(),
            next_pool: Default::default(),
            claim_scope: Default::default(),
            other_pool: Default::default(),
            node: None,
            guard: StarvationGuard::default(),
            handout_gate: Default::default(),
            fair_turns: Default::default(),
        }
    }

    /// Route each task to its workflow's database (called once at startup
    /// with the router the repositories share). Shared by the store's
    /// clones; a second call is ignored.
    pub fn set_shard_resolver(
        &self,
        resolver: std::sync::Arc<dyn crate::sharding::pool_routing::ShardPoolResolver>,
    ) {
        let _ = self.shard_resolver.set(resolver);
    }

    /// Claim only from the databases holding the shards `scope` reports,
    /// then one other in turn, and sweep only those. Set once at startup when
    /// clustering is on; a second call is ignored.
    pub fn set_claim_scope(&self, scope: std::sync::Arc<dyn ClaimScope>) {
        let _ = self.claim_scope.set(scope);
    }

    /// The databases a claim reads, in turn: this engine's own, and the one
    /// other database to read when they have nothing. Every database, and
    /// no other, without a scope or while ownership is unknown.
    fn claim_pools(&self) -> (Vec<&PgPool>, Option<&PgPool>) {
        let resolver = self.shard_resolver.get().map(|r| r.as_ref());
        match scoped_pools::owned_and_next_other(resolver, self.claim_scope.get(), &self.other_pool)
        {
            Some((owned, other)) => (self.in_turn(owned), other),
            None => (
                self.in_turn(crate::sharding::database_health::answering(self.pools())),
                None,
            ),
        }
    }

    /// Every database a task can wait on.
    fn pools(&self) -> Vec<&PgPool> {
        match self.shard_resolver.get() {
            Some(resolver) => resolver.all_pools(),
            None => vec![&self.pool],
        }
    }

    /// `pools`, from the next one in turn: a claim takes the first task it
    /// finds, so the turn keeps one database's tasks from always going
    /// first.
    fn in_turn<'p>(&self, mut pools: Vec<&'p PgPool>) -> Vec<&'p PgPool> {
        if pools.len() > 1 {
            let start = self
                .next_pool
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                % pools.len();
            pools.rotate_left(start);
        }
        pools
    }

    /// The databases a claim reads ([`claim_pools`](Self::claim_pools)) in
    /// the order a claim on `task_queue` should try them, with the order for
    /// its oldest-tier step: the database whose next task comes first by
    /// priority, then age, leads the first; the one holding the oldest
    /// tier's head leads the second. So a claim takes the task one database
    /// would have given it, wherever the task waits. Databases with nothing
    /// ready come last, still tried, in turn; with one database there is
    /// nothing to read. The other database, when there is one, comes last in
    /// both.
    async fn pools_in_claim_order(
        &self,
        namespace: &str,
        task_queue: &str,
    ) -> OrcherResult<(Vec<&PgPool>, Vec<&PgPool>)> {
        let (pools, other) = self.claim_pools();
        let (mut next, mut oldest) = self.by_head(pools, namespace, task_queue).await?;
        next.extend(other);
        oldest.extend(other);
        Ok((next, oldest))
    }

    /// `pools` ordered by their next task and by their oldest tier's head,
    /// as [`pools_in_claim_order`](Self::pools_in_claim_order) says.
    async fn by_head<'p>(
        &self,
        pools: Vec<&'p PgPool>,
        namespace: &str,
        task_queue: &str,
    ) -> OrcherResult<(Vec<&'p PgPool>, Vec<&'p PgPool>)> {
        if pools.len() < 2 {
            return Ok((pools.clone(), pools));
        }
        let ready = "t.namespace = $1 AND t.task_queue = $2 AND t.status = 'ready'";
        let sql = format!(
            r#"
            SELECT
                (SELECT {MATCH_PRIORITY} FROM matching_partitions t WHERE {ready}
                 ORDER BY {MATCH_PRIORITY} DESC, t.created_at LIMIT 1),
                (SELECT t.created_at FROM matching_partitions t WHERE {ready}
                 ORDER BY {MATCH_PRIORITY} DESC, t.created_at LIMIT 1),
                (SELECT t.created_at FROM matching_partitions t WHERE {ready}
                   AND {MATCH_PRIORITY} = {tier}
                 ORDER BY t.created_at LIMIT 1)
            "#,
            tier = oldest_tier(
                "matching_partitions",
                "t",
                MATCH_PRIORITY,
                "t.created_at",
                ready
            ),
        );
        type Head = (
            Option<i32>,
            Option<chrono::DateTime<chrono::Utc>>,
            Option<chrono::DateTime<chrono::Utc>>,
        );
        let heads: Vec<Head> = futures::future::try_join_all(pools.iter().map(|pool| {
            sqlx::query_as::<_, Head>(sqlx::AssertSqlSafe(&*sql))
                .persistent(false)
                .bind(namespace)
                .bind(task_queue)
                .fetch_one(*pool)
        }))
        .await
        .map_err(|e| OrcherError::internal(format!("matching head read failed: {e}")))?;

        // Stable sorts: ties keep the turn's order.
        let mut by_next: Vec<(usize, &PgPool)> = pools.iter().copied().enumerate().collect();
        by_next.sort_by_key(|(i, _)| match heads[*i] {
            (Some(priority), Some(at), _) => (0, -i64::from(priority), at.timestamp_micros()),
            _ => (1, 0, 0),
        });
        let mut by_oldest: Vec<(usize, &PgPool)> = pools.iter().copied().enumerate().collect();
        by_oldest.sort_by_key(|(i, _)| match heads[*i].2 {
            Some(at) => (0, at.timestamp_micros()),
            None => (1, 0),
        });
        Ok((
            by_next.into_iter().map(|(_, p)| p).collect(),
            by_oldest.into_iter().map(|(_, p)| p).collect(),
        ))
    }

    /// The database `workflow_id`'s tasks wait on.
    fn pool_for(&self, workflow_id: Uuid) -> &PgPool {
        match self.shard_resolver.get() {
            Some(resolver) => resolver.pool_for_workflow(None, workflow_id),
            None => &self.pool,
        }
    }

    /// The tasks ready on `task_queue` in `namespace` for a poller of
    /// `organization_id` (any organization when `None`, as a claim for none
    /// takes any): how many, up to [`BACKLOG_COUNT_CAP`](super::BACKLOG_COUNT_CAP),
    /// and when the oldest was created. Read for display; a claim is not held
    /// back by it.
    pub async fn ready_backlog(
        &self,
        namespace: &str,
        task_queue: &str,
        organization_id: Option<Uuid>,
    ) -> OrcherResult<super::QueueBacklog> {
        // The organization as a claim reads it: the row's own stamp, or its
        // workflow's for a row transferred before rows were stamped. Given
        // one, only its own rows and unstamped ones are read, through the
        // organization's part of the ready index (V138), not every row on
        // the queue; given none, every row is.
        let organization = if organization_id.is_some() {
            "COALESCE(mp.organization_id::text, '') IN ($3::text, '') \
             AND (mp.organization_id = $3 \
                  OR (mp.organization_id IS NULL \
                      AND EXISTS (SELECT 1 FROM workflow_executions w \
                                  WHERE w.id = mp.workflow_id AND w.organization_id = $3)))"
        } else {
            "$3::uuid IS NULL"
        };
        let sql = format!(
            r#"
                SELECT
                    (SELECT COUNT(*) FROM (
                        SELECT 1 FROM matching_partitions mp
                        WHERE mp.namespace = $1 AND mp.task_queue = $2 AND mp.status = 'ready'
                          AND {organization}
                        LIMIT $4) capped),
                    (SELECT min(mp.created_at) FROM matching_partitions mp
                     WHERE mp.namespace = $1 AND mp.task_queue = $2 AND mp.status = 'ready'
                       AND {organization})
                "#
        );
        let mut waiting = 0i64;
        let mut oldest: Option<orcher_common::types::time::Timestamptz> = None;
        for pool in self.pools() {
            let (count, first): (i64, Option<orcher_common::types::time::Timestamptz>) =
                sqlx::query_as(sqlx::AssertSqlSafe(&*sql))
                    .bind(namespace)
                    .bind(task_queue)
                    .bind(organization_id)
                    .bind(super::BACKLOG_COUNT_CAP + 1)
                    .fetch_one(pool)
                    .await
                    .map_err(|e| {
                        OrcherError::internal(format!("matching backlog read failed: {e}"))
                    })?;
            waiting += count;
            oldest = match (oldest, first) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
        }
        Ok(super::QueueBacklog {
            waiting: waiting.min(super::BACKLOG_COUNT_CAP),
            capped: waiting > super::BACKLOG_COUNT_CAP,
            oldest,
        })
    }

    /// Consult `gate` on every claim from now on: a task whose fairness key
    /// it blocks waits, and every task claimed is counted by it. Shared by
    /// the store's clones.
    pub fn set_handout_gate(
        &self,
        gate: std::sync::Arc<dyn crate::repositories::handout_gate::HandoutGate>,
    ) {
        self.handout_gate.set(gate);
    }

    /// Record `node` as the engine making every claim through this store.
    pub fn with_node(mut self, node: impl Into<String>) -> Self {
        self.node = Some(node.into());
        self
    }

    /// The tasks engines that have died claimed in their last moments, as
    /// `(matching task id, task execution id)` — the candidates for
    /// [`release_to_ready`](Self::release_to_ready).
    ///
    /// A poll claims a task's matching row and then marks the task started.
    /// An engine that died between the two left the row claimed with nothing
    /// to return it, and the task scheduled for good. Only rows it claimed
    /// within `margin_secs` of its last heartbeat are read: the row of a task
    /// that was delivered stays claimed too, so over an engine's life the
    /// rows naming it are many, and the ones that can still be caught in that
    /// gap are the last few. Whether a candidate's task is still scheduled is
    /// for the caller to find out, on the database that holds it.
    pub async fn claims_of_dead_nodes(
        &self,
        dead: &[crate::repositories::domains::workflow_execution::DeadNode],
        margin_secs: i64,
    ) -> OrcherResult<Vec<(Uuid, Uuid)>> {
        if dead.is_empty() {
            return Ok(Vec::new());
        }
        let nodes: Vec<&str> = dead.iter().map(|d| d.node_id.as_str()).collect();
        let last_seen: Vec<orcher_common::types::time::Timestamptz> =
            dead.iter().map(|d| d.last_seen).collect();
        let mut rows = Vec::new();
        // A database that does not answer is passed over: its claims wait for
        // their lease, and the others' are released now.
        for pool in crate::sharding::database_health::answering(self.pools()) {
            rows.extend(
                sqlx::query_as::<_, (Uuid, Option<String>)>(
                    r#"
            SELECT m.task_id, m.payload->>'task_execution_id'
            FROM matching_partitions m
            JOIN unnest($1::text[], $2::timestamptz[]) AS dead(node_id, last_seen)
              ON m.claimed_on_node = dead.node_id
            WHERE m.status = 'claimed'
              AND m.claimed_at BETWEEN dead.last_seen - make_interval(secs => $3)
                                   AND dead.last_seen + make_interval(secs => $3)
            "#,
                )
                .bind(&nodes)
                .bind(&last_seen)
                .bind(margin_secs as f64)
                .fetch_all(pool)
                .await
                .map_err(|e| {
                    OrcherError::internal(format!("matching dead-node read failed: {e}"))
                })?,
            );
        }
        Ok(rows
            .into_iter()
            .filter_map(|(task_id, execution)| {
                Some((task_id, Uuid::parse_str(execution.as_deref()?).ok()?))
            })
            .collect())
    }

    /// The tasks an earlier process under `node` claimed whose lease has not
    /// run out, as `(matching task id, task execution id)`: the candidates
    /// for [`release_to_ready`](Self::release_to_ready) when an engine starts
    /// again under the node id it had. Its earlier life never looked dead to
    /// the others, so none of its claims were released, and it may have died
    /// any time after making them. A row whose lease ran out is returned by
    /// the lease sweep. Call before this process claims anything.
    pub async fn claims_of_earlier_life(&self, node: &str) -> OrcherResult<Vec<(Uuid, Uuid)>> {
        let mut rows = Vec::new();
        // A database that does not answer is passed over: its claims wait for
        // their lease, and the others' are released now.
        for pool in crate::sharding::database_health::answering(self.pools()) {
            rows.extend(
                sqlx::query_as::<_, (Uuid, Option<String>)>(
                    r#"
            SELECT task_id, payload->>'task_execution_id'
            FROM matching_partitions
            WHERE status = 'claimed'
              AND claimed_on_node = $1
              AND lease_expires_at > NOW()
            "#,
                )
                .bind(node)
                .fetch_all(pool)
                .await
                .map_err(|e| {
                    OrcherError::internal(format!("matching earlier-life read failed: {e}"))
                })?,
            );
        }
        Ok(rows
            .into_iter()
            .filter_map(|(task_id, execution)| {
                Some((task_id, Uuid::parse_str(execution.as_deref()?).ok()?))
            })
            .collect())
    }

    /// Return to `ready` the rows among `task_ids` that are still claimed by
    /// one of `dead`, and say which were returned, with their partition.
    ///
    /// Each row is returned by one caller however many engines try at once:
    /// the others find it no longer claimed by a dead engine.
    pub async fn release_to_ready(
        &self,
        task_ids: &[Uuid],
        dead: &[crate::repositories::domains::workflow_execution::DeadNode],
    ) -> OrcherResult<Vec<MatchTask>> {
        if task_ids.is_empty() {
            return Ok(Vec::new());
        }
        let nodes: Vec<&str> = dead.iter().map(|d| d.node_id.as_str()).collect();
        #[allow(clippy::type_complexity)]
        let mut rows = Vec::new();
        // A database that does not answer is passed over: its claims wait for
        // their lease, and the others' are released now.
        for pool in crate::sharding::database_health::answering(self.pools()) {
            rows.extend(
                sqlx::query_as::<_, (Uuid, String, String, Uuid, serde_json::Value, Option<Uuid>)>(
                    r#"
            UPDATE matching_partitions
            SET status = 'ready',
                lease_owner = NULL,
                lease_expires_at = NULL,
                claimed_on_node = NULL,
                claimed_at = NULL
            WHERE task_id = ANY($1)
              AND status = 'claimed'
              AND claimed_on_node = ANY($2)
            RETURNING task_id, namespace, task_queue, workflow_id, payload, organization_id
            "#,
                )
                .bind(task_ids)
                .bind(&nodes)
                .fetch_all(pool)
                .await
                .map_err(|e| {
                    OrcherError::internal(format!("matching dead-node release failed: {e}"))
                })?,
            );
        }
        Ok(rows
            .into_iter()
            .map(
                |(task_id, namespace, task_queue, workflow_id, payload, organization_id)| {
                    MatchTask {
                        task_id,
                        namespace,
                        task_queue,
                        workflow_id,
                        payload,
                        organization_id,
                    }
                },
            )
            .collect())
    }

    /// The tasks worker processes that died claimed and may not have
    /// started, as `(matching task id, task execution id)` — the candidates
    /// for [`release_claims_of_workers`](Self::release_claims_of_workers).
    ///
    /// Each worker is `(organization, namespace, worker instance id)`; the nil
    /// organization is none. A poll that names its process claims a task's
    /// matching row under that id, with a lease of minutes, and then marks
    /// the task started. A process whose poll was cut off in between — it
    /// died while the poll was being answered — left the row claimed and the
    /// task scheduled until the lease ran out. A delivered task's row is
    /// removed, so the rows still claimed are few; whether a candidate's task
    /// is still scheduled is for the caller to find out.
    pub async fn claims_of_workers(
        &self,
        workers: &[(Uuid, String, String)],
    ) -> OrcherResult<Vec<(Uuid, Uuid)>> {
        let workers: Vec<_> = workers.iter().filter(|w| !w.2.is_empty()).collect();
        if workers.is_empty() {
            return Ok(Vec::new());
        }
        let organizations: Vec<Uuid> = workers.iter().map(|w| w.0).collect();
        let namespaces: Vec<&str> = workers.iter().map(|w| w.1.as_str()).collect();
        let instances: Vec<&str> = workers.iter().map(|w| w.2.as_str()).collect();
        let mut rows = Vec::new();
        for pool in self.pools() {
            rows.extend(
sqlx::query_as::<_, (Uuid, Option<String>)>(
            r#"
            SELECT m.task_id, m.payload->>'task_execution_id'
            FROM matching_partitions m
            JOIN unnest($1::uuid[], $2::text[], $3::text[]) AS gone(organization_id, namespace, instance)
              ON m.lease_owner = gone.instance
             AND m.namespace = gone.namespace
             AND COALESCE(m.organization_id, '00000000-0000-0000-0000-000000000000'::uuid)
                 = gone.organization_id
            WHERE m.status = 'claimed'
            "#,
        )
        .bind(&organizations)
        .bind(&namespaces)
        .bind(&instances)
        .fetch_all(pool)
        .await
        .map_err(|e| OrcherError::internal(format!("matching dead-worker read failed: {e}")))?,
            );
        }
        Ok(rows
            .into_iter()
            .filter_map(|(task_id, execution)| {
                Some((task_id, Uuid::parse_str(execution.as_deref()?).ok()?))
            })
            .collect())
    }

    /// Return to `ready` the rows among `task_ids` that are still claimed by
    /// one of the worker processes `instances`, and say which were returned,
    /// with their partition. Each row is returned once however many engines
    /// try.
    pub async fn release_claims_of_workers(
        &self,
        task_ids: &[Uuid],
        instances: &[String],
    ) -> OrcherResult<Vec<MatchTask>> {
        if task_ids.is_empty() || instances.is_empty() {
            return Ok(Vec::new());
        }
        #[allow(clippy::type_complexity)]
        let mut rows = Vec::new();
        for pool in self.pools() {
            rows.extend(
                sqlx::query_as::<_, (Uuid, String, String, Uuid, serde_json::Value, Option<Uuid>)>(
                    r#"
            UPDATE matching_partitions
            SET status = 'ready',
                lease_owner = NULL,
                lease_expires_at = NULL,
                claimed_on_node = NULL,
                claimed_at = NULL
            WHERE task_id = ANY($1)
              AND status = 'claimed'
              AND lease_owner = ANY($2)
            RETURNING task_id, namespace, task_queue, workflow_id, payload, organization_id
            "#,
                )
                .bind(task_ids)
                .bind(instances)
                .fetch_all(pool)
                .await
                .map_err(|e| {
                    OrcherError::internal(format!("matching dead-worker release failed: {e}"))
                })?,
            );
        }
        Ok(rows
            .into_iter()
            .map(
                |(task_id, namespace, task_queue, workflow_id, payload, organization_id)| {
                    MatchTask {
                        task_id,
                        namespace,
                        task_queue,
                        workflow_id,
                        payload,
                        organization_id,
                    }
                },
            )
            .collect())
    }

    /// Remove the rows among `task_ids` that are still claimed by one of the
    /// worker processes `instances`, and say how many were removed.
    ///
    /// For rows whose task has been taken since they were claimed. A poll
    /// removes the row of the task it marks started, once it has; a process
    /// killed in between left the row claimed, though its task was already
    /// running. When that attempt is timed out — retried as a new attempt with
    /// a row of its own — the row has nothing left to deliver, but stays
    /// claimed until its lease runs out, and then goes back to `ready` for a
    /// poll that can only refuse it.
    pub async fn remove_claims_of_workers(
        &self,
        task_ids: &[Uuid],
        instances: &[String],
    ) -> OrcherResult<u64> {
        if task_ids.is_empty() || instances.is_empty() {
            return Ok(0);
        }
        let mut removed = 0;
        for pool in self.pools() {
            removed += sqlx::query(
                r#"
            DELETE FROM matching_partitions
            WHERE task_id = ANY($1)
              AND status = 'claimed'
              AND lease_owner = ANY($2)
            "#,
            )
            .bind(task_ids)
            .bind(instances)
            .execute(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("matching dead-worker removal failed: {e}"))
            })?
            .rows_affected();
        }
        Ok(removed)
    }
}

/// The statement that puts `task` in its partition, ready. Idempotent on
/// `task_id`.
fn enqueue_query(
    task: &MatchTask,
) -> sqlx::query::Query<'_, sqlx::Postgres, sqlx::postgres::PgArguments> {
    sqlx::query(
        r#"
        INSERT INTO matching_partitions
            (task_id, namespace, task_queue, workflow_id, payload, status, organization_id)
        VALUES ($1, $2, $3, $4, $5, 'ready', $6)
        ON CONFLICT (task_id) DO NOTHING
        "#,
    )
    .bind(task.task_id)
    .bind(&task.namespace)
    .bind(&task.task_queue)
    .bind(task.workflow_id)
    .bind(&task.payload)
    .bind(task.organization_id)
}

/// How many times one claim takes a task and puts it back because its
/// rate-limit key filled meanwhile, before it answers with none.
const CLAIMS_PAST_FILLED_KEYS: usize = 4;

/// The fairness weight a task's payload carries, if any.
fn fairness_weight(payload: &serde_json::Value) -> Option<f32> {
    payload
        .get("fairness_weight")
        .and_then(|w| w.as_f64())
        .map(|w| w as f32)
}

/// Returns a task this claim took, and may not hand out, to its queue as it
/// was, for the next claim.
async fn put_back(pool: &PgPool, task_id: Uuid, owner: &str) -> OrcherResult<()> {
    sqlx::query(
        r#"
        UPDATE matching_partitions
        SET status = 'ready', lease_owner = NULL, lease_expires_at = NULL,
            claimed_on_node = NULL, claimed_at = NULL
        WHERE task_id = $1 AND status = 'claimed' AND lease_owner = $2
        "#,
    )
    .bind(task_id)
    .bind(owner)
    .execute(pool)
    .await
    .map_err(|e| OrcherError::internal(format!("matching put back failed: {e}")))?;
    Ok(())
}

/// Put `task` in its partition inside `tx`, the transaction on its workflow's
/// database that schedules it: the task is ready for a poller the moment
/// the transaction that schedules it commits, with no transfer through the
/// outbox in between.
pub async fn enqueue_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    task: &MatchTask,
) -> OrcherResult<()> {
    enqueue_query(task)
        .execute(&mut **tx)
        .await
        .map_err(|e| OrcherError::internal(format!("matching enqueue failed: {e}")))?;
    Ok(())
}

impl PgMatchingStore {
    /// The claim of [`MatchingStore::claim`]: of the highest priority's
    /// tasks, or with `oldest_tier`, of the tier whose oldest task is the
    /// queue's oldest.
    #[allow(clippy::too_many_arguments)]
    async fn claim_in(
        &self,
        pool: &PgPool,
        namespace: &str,
        task_queue: &str,
        owner: &str,
        lease: Duration,
        organization_id: Option<Uuid>,
        oldest_tier_only: bool,
        key: Option<&crate::repositories::fair_turns::Turn>,
    ) -> OrcherResult<Option<MatchTask>> {
        // Claim the partition's ready task of the highest priority, the oldest of
        // them (V098), atomically leasing it. The
        // subquery + FOR UPDATE SKIP LOCKED lets many pollers race without blocking.
        let lease_secs = lease.as_secs_f64();
        // The row's own stamp first, and its workflow's organization only for
        // a row transferred before rows were stamped, where the workflow is on
        // this database; as the outbox claim does, and for the same reason: a
        // join to every row's workflow slowed the claim several times over. A
        // poll acting for no organization has its own statement.
        let organization = match organization_id {
            Some(_) => {
                "(mp.organization_id = $6 \
                  OR (mp.organization_id IS NULL \
                      AND EXISTS (SELECT 1 FROM workflow_executions w \
                                  WHERE w.id = mp.workflow_id AND w.organization_id = $6)))"
            }
            None => "$6::uuid IS NULL",
        };
        let tier = if oldest_tier_only {
            format!(
                "AND COALESCE((mp.payload->>'priority')::integer, 0) = {}",
                oldest_tier(
                    "matching_partitions",
                    "t",
                    MATCH_PRIORITY,
                    "t.created_at",
                    "t.namespace = $1 AND t.task_queue = $2 AND t.status = 'ready'",
                )
            )
        } else {
            String::new()
        };
        // On a turn, the tasks of that key of that organization alone, bound
        // as `[key, organization]` (the organization as text, empty for
        // none); otherwise any key's but the blocked ones.
        let key_filter = match key {
            Some(_) => format!(
                "COALESCE(mp.organization_id::text, '') = ($7::text[])[2] \
                 AND {MATCH_KEY} = ($7::text[])[1]"
            ),
            None => format!("{MATCH_KEY} <> ALL($7::text[])"),
        };
        let sql = format!(
            r#"
            UPDATE matching_partitions m
            SET status = 'claimed',
                lease_owner = $3,
                lease_expires_at = NOW() + make_interval(secs => $4),
                claimed_on_node = $5,
                claimed_at = NOW()
            WHERE m.task_id = (
                SELECT mp.task_id FROM matching_partitions mp
                WHERE mp.namespace = $1 AND mp.task_queue = $2 AND mp.status = 'ready'
                  AND {organization}
                  AND {key_filter}
                  AND COALESCE(mp.payload->>'rate_limit_key', '') <> ALL($8::text[])
                  {tier}
                ORDER BY COALESCE((mp.payload->>'priority')::integer, 0) DESC, mp.created_at
                FOR UPDATE OF mp SKIP LOCKED
                LIMIT 1
            )
            RETURNING m.task_id, m.namespace, m.task_queue, m.workflow_id, m.payload,
                      m.organization_id
            "#
        );
        // A task whose fairness or rate-limit key another claim filled
        // meanwhile is put back and the claim made again, with that key now
        // left out; a few times at most, for keys filling one after another.
        let mut task = None;
        for _ in 0..CLAIMS_PAST_FILLED_KEYS {
            // The keys whose in-flight cap or handout rate is spent: their
            // tasks wait their turn. Empty when nothing is capped.
            let keys = match key {
                Some((organization, key)) => vec![
                    key.clone(),
                    organization.map(|o| o.to_string()).unwrap_or_default(),
                ],
                None => self.handout_gate.blocked(organization_id, namespace),
            };
            // The rate-limit keys whose limit is spent or paused: their tasks
            // wait, whatever their fairness key. Empty when no key is limited,
            // which every row passes.
            let limited = self
                .handout_gate
                .blocked_rate_limits(organization_id, namespace);
            #[allow(clippy::type_complexity)]
            let row = sqlx::query_as::<
                _,
                (Uuid, String, String, Uuid, serde_json::Value, Option<Uuid>),
            >(sqlx::AssertSqlSafe(&*sql))
            // Planned on every call, never from a cached plan. This table is a
            // queue: a few live rows among the dead ones every claim and ack
            // leave until vacuum. A plan cached while it looked empty (just
            // after a vacuum) scans every page, dead ones included, on every
            // later claim; on a stock Postgres two of three claims ran that way,
            // reading up to 141 pages for one row. A fresh plan sees the
            // table's size and takes the index.
            .persistent(false)
            .bind(namespace)
            .bind(task_queue)
            .bind(owner)
            .bind(lease_secs)
            .bind(self.node.as_deref())
            .bind(organization_id)
            .bind(&keys)
            .bind(&limited)
            .fetch_optional(pool)
            .await
            .map_err(|e| OrcherError::internal(format!("matching claim failed: {e}")))?;
            let Some((task_id, namespace, task_queue, workflow_id, payload, organization_id)) = row
            else {
                break;
            };
            let claimed = MatchTask {
                task_id,
                namespace,
                task_queue,
                workflow_id,
                payload,
                organization_id,
            };
            // The keys' places are taken here, in the step that finds them
            // free: the lists above were read before the claim, and a claim
            // racing this one may have taken a last place since.
            let fair_key = crate::repositories::handout_gate::effective_key(
                claimed.payload.get("fairness_key").and_then(|k| k.as_str()),
                claimed.organization_id,
            );
            let weight = fairness_weight(&claimed.payload);
            if !self.handout_gate.admit(
                claimed.organization_id,
                &claimed.namespace,
                &fair_key,
                weight,
            ) {
                put_back(pool, claimed.task_id, owner).await?;
                if key.is_some() {
                    // The key's turn is over: it is full.
                    break;
                }
                continue;
            }
            if let Some(limit) = claimed
                .payload
                .get("rate_limit_key")
                .and_then(|k| k.as_str())
            {
                let cost = claimed
                    .payload
                    .get("rate_limit_cost")
                    .and_then(|c| c.as_u64())
                    .unwrap_or(0);
                if !self.handout_gate.rate_limit_admit(
                    claimed.organization_id,
                    &claimed.namespace,
                    limit,
                    cost,
                ) {
                    self.handout_gate.take_back(
                        claimed.organization_id,
                        &claimed.namespace,
                        &fair_key,
                    );
                    put_back(pool, claimed.task_id, owner).await?;
                    continue;
                }
            }
            task = Some(claimed);
            break;
        }
        if let Some(task) = &task {
            let key = crate::repositories::handout_gate::effective_key(
                task.payload.get("fairness_key").and_then(|k| k.as_str()),
                task.organization_id,
            );
            let weight = fairness_weight(&task.payload);
            self.fair_turns.served(
                organization_id,
                namespace,
                task_queue,
                task.organization_id,
                &key,
                weight,
            );
        }
        Ok(task)
    }

    /// The keys to try, in turn order, for a claim on this queue, reading
    /// the keys with ready tasks again when the list is old; `None` when
    /// fewer than two have any, for the queue's plain order (#12).
    async fn fair_order(
        &self,
        namespace: &str,
        task_queue: &str,
        organization_id: Option<Uuid>,
    ) -> Option<Vec<crate::repositories::fair_turns::Turn>> {
        if self
            .fair_turns
            .stale(organization_id, namespace, task_queue)
        {
            match self
                .ready_keys(namespace, task_queue, organization_id)
                .await
            {
                Ok(keys) => {
                    self.fair_turns
                        .set_ready_keys(organization_id, namespace, task_queue, keys)
                }
                // The plain order still serves every key; turns resume once
                // the keys can be read.
                Err(e) => {
                    tracing::warn!(error = %e, task_queue, namespace, "Failed to read the queue's keys");
                    return None;
                }
            }
        }
        // The gate's blocked keys are those of the poll's organization.
        let blocked: Vec<_> = self
            .handout_gate
            .blocked(organization_id, namespace)
            .into_iter()
            .map(|key| (organization_id, key))
            .collect();
        self.fair_turns
            .order(organization_id, namespace, task_queue, &blocked)
    }

    /// The fairness keys with ready tasks on this queue, each with the
    /// highest priority it has ready and its organization: a walk of
    /// `idx_matching_ready_by_organization_key` (V138) that reads one row per
    /// organization, up to [`MAX_KEYS`](crate::repositories::fair_turns::MAX_KEYS),
    /// then each one's keys, up to its even part of that many, not the
    /// backlog. A poll for an organization sees its own tasks' keys only.
    pub async fn ready_keys(
        &self,
        namespace: &str,
        task_queue: &str,
        organization_id: Option<Uuid>,
    ) -> OrcherResult<Vec<crate::repositories::fair_turns::ReadyKey>> {
        let organization = match organization_id {
            Some(_) => "AND mp.organization_id = $3",
            None => "AND $3::uuid IS NULL",
        };
        let ready = "mp.namespace = $1 AND mp.task_queue = $2 AND mp.status = 'ready'";
        let priority = "COALESCE((mp.payload->>'priority')::integer, 0)";
        let of = "COALESCE(mp.organization_id::text, '')";
        let sql = format!(
            r#"
            WITH RECURSIVE after(o) AS (
                (SELECT {of} FROM matching_partitions mp
                 WHERE {ready} {organization} AND {of} > $5
                 ORDER BY {of} LIMIT 1)
                UNION ALL
                SELECT (SELECT {of} FROM matching_partitions mp
                        WHERE {ready} {organization} AND {of} > after.o
                        ORDER BY {of} LIMIT 1)
                FROM after WHERE after.o IS NOT NULL
            ),
            before(o) AS (
                (SELECT {of} FROM matching_partitions mp
                 WHERE {ready} {organization} AND {of} <= $5
                 ORDER BY {of} LIMIT 1)
                UNION ALL
                SELECT (SELECT {of} FROM matching_partitions mp
                        WHERE {ready} {organization} AND {of} > before.o AND {of} <= $5
                        ORDER BY {of} LIMIT 1)
                FROM before WHERE before.o IS NOT NULL
            ),
            -- The organizations after the one the last read stopped at, then
            -- from the first, so that past MAX_KEYS of them each read lists
            -- the next ones.
            listed AS (
                SELECT o, round FROM (
                    (SELECT o, 0 AS round FROM after WHERE o IS NOT NULL LIMIT $4)
                    UNION ALL
                    (SELECT o, 1 FROM before WHERE o IS NOT NULL LIMIT $4)
                ) w
                ORDER BY round, o
                LIMIT $4
            ),
            part AS (
                SELECT GREATEST(1, $4 / GREATEST(count(*), 1)) AS n FROM listed
            )
            SELECT k.key, top.priority, NULLIF(l.o, '')::uuid, l.round, l.o,
                   (SELECT count(*) FROM listed)
            FROM listed l
            CROSS JOIN part
            CROSS JOIN LATERAL (
                WITH RECURSIVE keys(key) AS (
                    (SELECT {MATCH_KEY} FROM matching_partitions mp
                     WHERE {ready} AND {of} = l.o
                     ORDER BY {MATCH_KEY} LIMIT 1)
                    UNION ALL
                    SELECT (SELECT {MATCH_KEY} FROM matching_partitions mp
                            WHERE {ready} AND {of} = l.o AND {MATCH_KEY} > keys.key
                            ORDER BY {MATCH_KEY} LIMIT 1)
                    FROM keys WHERE keys.key IS NOT NULL
                )
                SELECT key FROM keys WHERE key IS NOT NULL LIMIT part.n
            ) k
            LEFT JOIN LATERAL (
                SELECT {priority} AS priority FROM matching_partitions mp
                WHERE {ready} AND {of} = l.o AND {MATCH_KEY} = k.key
                ORDER BY {priority} DESC LIMIT 1
            ) top ON true
            "#
        );
        // Each database's keys, merged: a turn's highest priority anywhere.
        // Where the last read stopped listing organizations, and where this
        // one stops, if it lists as many as it may.
        let from = self
            .fair_turns
            .organizations_from(organization_id, namespace, task_queue);
        let mut last: Option<(i32, String)> = None;
        let mut keys: std::collections::BTreeMap<(Option<Uuid>, String), i32> = Default::default();
        for pool in self.pools() {
            let rows: Vec<crate::repositories::fair_turns::ListedKey> =
                sqlx::query_as(sqlx::AssertSqlSafe(&*sql))
                    .persistent(false)
                    .bind(namespace)
                    .bind(task_queue)
                    .bind(organization_id)
                    .bind(crate::repositories::fair_turns::MAX_KEYS)
                    .bind(&from)
                    .fetch_all(pool)
                    .await
                    .map_err(|e| {
                        OrcherError::internal(format!(
                            "Failed to read the queue's fairness keys: {e}"
                        ))
                    })?;
            let mut stopped: Option<(i32, String)> = None;
            for (key, priority, organization, round, listed_as, listed) in rows {
                if listed >= crate::repositories::fair_turns::MAX_KEYS {
                    stopped = stopped.max(Some((round, listed_as)));
                }
                let priority = priority.unwrap_or(0);
                keys.entry((organization, key))
                    .and_modify(|p| *p = (*p).max(priority))
                    .or_insert(priority);
            }
            // The earliest stop of any database, so that none is passed over.
            last = match (last, stopped) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
        }
        self.fair_turns.set_organizations_from(
            organization_id,
            namespace,
            task_queue,
            last.map(|(_, organization)| organization),
        );
        Ok(keys
            .into_iter()
            .map(|((organization, key), priority)| (key, priority, organization))
            .collect())
    }
}

#[async_trait]
impl MatchingStore for PgMatchingStore {
    async fn enqueue(&self, task: &MatchTask) -> OrcherResult<()> {
        enqueue_query(task)
            .execute(self.pool_for(task.workflow_id))
            .await
            .map_err(|e| OrcherError::internal(format!("matching enqueue failed: {e}")))?;
        Ok(())
    }

    async fn claim(
        &self,
        namespace: &str,
        task_queue: &str,
        owner: &str,
        lease: Duration,
        organization_id: Option<Uuid>,
    ) -> OrcherResult<Option<MatchTask>> {
        // Every database this claim reads at each step below, the one whose
        // task comes next first: the first task found is the claim's.
        let (pools, oldest_first) = self.pools_in_claim_order(namespace, task_queue).await?;
        // One claim in N takes from the tier holding the queue's oldest
        // task, so lower priorities are never starved; when that tier has
        // nothing this poll may take, the claim is made as any other. The
        // tier is read on the database holding the oldest tier's head first.
        if self.guard.oldest_first() {
            for pool in &oldest_first {
                if let Some(task) = self
                    .claim_in(
                        pool,
                        namespace,
                        task_queue,
                        owner,
                        lease,
                        organization_id,
                        true,
                        None,
                    )
                    .await?
                {
                    return Ok(Some(task));
                }
            }
        }
        // Where several keys have ready tasks, each in turn; then the
        // queue's plain order, which finds a key the list hasn't seen yet.
        if let Some(keys) = self
            .fair_order(namespace, task_queue, organization_id)
            .await
        {
            for key in keys {
                for pool in &pools {
                    if let Some(task) = self
                        .claim_in(
                            pool,
                            namespace,
                            task_queue,
                            owner,
                            lease,
                            organization_id,
                            false,
                            Some(&key),
                        )
                        .await?
                    {
                        return Ok(Some(task));
                    }
                }
                self.fair_turns
                    .found_none(organization_id, namespace, task_queue, &key);
            }
        }
        for pool in &pools {
            if let Some(task) = self
                .claim_in(
                    pool,
                    namespace,
                    task_queue,
                    owner,
                    lease,
                    organization_id,
                    false,
                    None,
                )
                .await?
            {
                return Ok(Some(task));
            }
        }
        Ok(None)
    }
    async fn ack(&self, task_id: Uuid) -> OrcherResult<()> {
        // The row is on one database; the others delete nothing.
        for pool in self.pools() {
            let removed = sqlx::query("DELETE FROM matching_partitions WHERE task_id = $1")
                // Planned on every call, as the claim is, for the same reason.
                .persistent(false)
                .bind(task_id)
                .execute(pool)
                .await
                .map_err(|e| OrcherError::internal(format!("matching ack failed: {e}")))?;
            if removed.rows_affected() > 0 {
                break;
            }
        }
        Ok(())
    }

    async fn reclaim_expired(&self, limit: i64) -> OrcherResult<u64> {
        // Up to `limit` on each of this engine's databases, of the tasks of
        // runs on its shards: every engine sweeps its own, so between them
        // they sweep every one, once. Every task in every database without a
        // scope or while ownership is unknown, so two engines may sweep the
        // same rows at once, as claims take them: the rows are locked as
        // they are read, and a row another statement holds is skipped and
        // left to the next sweep, so that no two statements wait on each
        // other's rows.
        let swept = scoped_pools::for_owned(
            self.shard_resolver.get().map(|r| r.as_ref()),
            &self.pool,
            self.claim_scope.get(),
        );
        let sql = format!(
            r#"
            UPDATE matching_partitions
            SET status = 'ready', lease_owner = NULL, lease_expires_at = NULL
            WHERE ctid = ANY(ARRAY(
                SELECT ctid FROM matching_partitions
                WHERE status = 'claimed' AND lease_expires_at < NOW()
                  AND {shard}
                ORDER BY lease_expires_at
                LIMIT $1
                FOR UPDATE SKIP LOCKED
            ))
              AND status = 'claimed' AND lease_expires_at < NOW()
            "#,
            shard = crate::sharding::workflow_shard_predicate("matching_partitions.workflow_id", 2),
        );
        let (los, his, min, max) = swept.params;
        let mut reclaimed = 0;
        for pool in swept.pools {
            let res = sqlx::query(sqlx::AssertSqlSafe(&*sql))
                .bind(limit)
                .bind(los.clone())
                .bind(his.clone())
                .bind(min)
                .bind(max)
                .execute(pool)
                .await
                .map_err(|e| OrcherError::internal(format!("matching reclaim failed: {e}")))?;
            reclaimed += res.rows_affected();
        }
        Ok(reclaimed)
    }
}
