//! Actor operations waiting for a worker, kept where every engine can see
//! them (V095).
//!
//! The engine that admits an operation offers it here; a worker polling any
//! engine claims it. A claim deletes the row, so an operation is handed to one
//! worker only.

use std::collections::HashMap;

use orcher_common::{error::OrcherError, OrcherResult};
use sqlx::PgPool;
use uuid::Uuid;

/// The namespace of an actor request that names none, and of everything
/// kept before actors were kept apart by namespace.
pub const DEFAULT_NAMESPACE: &str = "default";

/// The channel an offer is announced on, so that pollers waiting on any
/// engine look again at once.
pub const ACTOR_READY_CHANNEL: &str = "actor_ready";

/// `OperationMode::Shared` as stored in `mode`: read-only operations, which
/// never hold their instance.
const SHARED_MODE: i32 = 2;

/// The poll an operation is claimed for: the engine it reached and the
/// worker that made it.
#[derive(Debug, Clone, Default)]
pub struct TakenBy {
    /// The worker's service id; empty when the poll names none.
    pub service_id: String,
    /// The engine the poll reached.
    pub node: String,
    /// The registration the poll was made under; empty when it names none.
    pub registration_id: String,
}

/// An operation waiting for a worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadyOperationRow {
    /// Names the operation, and the engine waiting for its completion.
    pub operation_id: String,
    /// The engine that admitted it.
    pub owner_node: String,
    /// The organization that invoked it; `None` when the caller named none.
    pub organization_id: Option<Uuid>,
    /// The namespace the actor instance is in.
    pub namespace: String,
    /// Actor type name.
    pub actor_name: String,
    /// Operation name.
    pub operation: String,
    /// Actor instance key.
    pub key: String,
    /// Serialized input.
    pub payload: Vec<u8>,
    /// The mode it runs in, as the proto enum's value.
    pub mode: i32,
    /// Execution id, for tracing.
    pub execution_id: String,
    /// The invoke's metadata.
    pub metadata: HashMap<String, String>,
    /// Its dispatch priority; higher first.
    pub priority: i32,
    /// Its place in the queue, which the database gives it when it is
    /// offered: `None` on an offer, set on a claim. An operation put back
    /// keeps it, so it is not sent behind those offered after it.
    pub seq: Option<i64>,
}

type Row = (
    i64,
    String,
    String,
    Option<Uuid>,
    String,
    String,
    String,
    String,
    Vec<u8>,
    i32,
    String,
    serde_json::Value,
    i32,
);

/// Reads and writes the actor operations waiting for a worker.
#[derive(Debug, Clone)]
pub struct ActorReadyOperationRepository {
    pool: PgPool,
    /// Which claims take the oldest operations whatever their priority; see
    /// [`crate::repositories::starvation`].
    guard: crate::repositories::starvation::StarvationGuard,
    /// Whose turn it is among the organizations, for workers serving every
    /// one; shared by the repository's clones.
    turns: std::sync::Arc<crate::repositories::fair_turns::FairTurns>,
}

/// What a claim may take, as [`ActorReadyOperationRepository::claim_for`]
/// was asked.
struct Claim<'a> {
    namespace: &'a str,
    actors: &'a [&'a str],
    operations: &'a [&'a str],
    live_owners: &'a [String],
    taken_by: &'a TakenBy,
}

/// The most rounds of turns one claim takes before it tops up from the
/// plain order.
const SHARE_ROUNDS: usize = 4;

/// How many more candidates than its share an organization's turn reads, so
/// that rows another claim has locked meanwhile do not leave it short.
const SHARE_CANDIDATES_OVER: i64 = 16;

/// Which operations a claim takes first.
#[derive(Clone, Copy)]
enum Pick<'a> {
    /// Highest priority first, then oldest.
    Plain,
    /// Oldest first, whatever the priority.
    Oldest,
    /// So many of each organization's, by its key, at the priority given
    /// or above (any, for turns between organizations).
    Shares(&'a [(String, usize, i32)]),
}

/// The key an organization's operations are counted under, as the fairness
/// gate counts its work: its id, or the empty key for none.
fn organization_key(organization_id: Option<Uuid>) -> String {
    crate::repositories::handout_gate::effective_key(None, organization_id)
}

/// The turns of workers with the same handlers are kept together: those
/// handlers, in order, as one name.
fn handlers_queue(handlers: &[(String, String)]) -> String {
    let mut names: Vec<String> = handlers
        .iter()
        .map(|(a, o)| format!("{a}\u{1f}{o}"))
        .collect();
    names.sort();
    names.dedup();
    names.join("\u{1e}")
}

impl ActorReadyOperationRepository {
    /// A repository on `pool`, which must be the primary database: every
    /// engine reads and writes the same rows.
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            guard: Default::default(),
            turns: Default::default(),
        }
    }

    /// Offer `operation` to workers, and wake every engine's waiting polls.
    pub async fn offer(&self, operation: &ReadyOperationRow) -> OrcherResult<()> {
        let metadata = serde_json::to_value(&operation.metadata).map_err(|e| {
            OrcherError::internal(format!(
                "Failed to encode an actor operation's metadata: {e}"
            ))
        })?;
        sqlx::query(
            r#"
            WITH offered AS (
                INSERT INTO actor_ready_operations
                    (operation_id, owner_node, organization_id, actor_name, operation, key,
                     payload, mode, execution_id, metadata, priority, namespace)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $12, $13)
                RETURNING 1
            )
            SELECT pg_notify($11, '') FROM offered
            "#,
        )
        .bind(&operation.operation_id)
        .bind(&operation.owner_node)
        .bind(operation.organization_id)
        .bind(&operation.actor_name)
        .bind(&operation.operation)
        .bind(&operation.key)
        .bind(&operation.payload)
        .bind(operation.mode)
        .bind(&operation.execution_id)
        .bind(metadata)
        .bind(ACTOR_READY_CHANNEL)
        .bind(operation.priority)
        .bind(&operation.namespace)
        .execute(&self.pool)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to offer an actor operation: {e}")))?;
        Ok(())
    }

    /// Claim, highest priority first and oldest first within one, up to
    /// `limit` operations of the given handlers
    /// that a worker of `organization_id` may be handed, admitted by one of
    /// `live_owners`.
    ///
    /// A worker naming an organization is handed only that organization's
    /// operations; one naming none, any. An empty `live_owners` means the
    /// live set is not known, and no operation is held back for its owner.
    pub async fn claim(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        handlers: &[(String, String)],
        live_owners: &[String],
        limit: i64,
    ) -> OrcherResult<Vec<ReadyOperationRow>> {
        self.claim_for(
            organization_id,
            namespace,
            handlers,
            live_owners,
            limit,
            &TakenBy::default(),
        )
        .await
    }

    /// [`claim`](Self::claim) for the poll `taken_by` names, recorded with
    /// each operation claimed (see [`lost`](Self::lost)). A poll naming no
    /// worker records nothing.
    ///
    /// A worker that names no organization serves every one, and with more
    /// than one organization's operations waiting for its handlers it takes
    /// turns between them (#403), as workflow and task claims take turns
    /// between fairness keys ([`crate::repositories::fair_turns`]), each
    /// organization at weight 1: a claim of several splits them as that many
    /// claims of one would. A turn is won by an organization's highest
    /// priority waiting and takes only operations at that priority; what the
    /// turns did not find is shared again by the next priority, and only
    /// then topped up from the plain order. One claim in
    /// [`OLDEST_FIRST_EVERY`](crate::repositories::starvation::OLDEST_FIRST_EVERY)
    /// still takes the oldest operations whatever their organization or
    /// priority, so nothing starves. A worker naming an organization takes
    /// only its operations, as before.
    pub async fn claim_for(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        handlers: &[(String, String)],
        live_owners: &[String],
        limit: i64,
        taken_by: &TakenBy,
    ) -> OrcherResult<Vec<ReadyOperationRow>> {
        if handlers.is_empty() || limit <= 0 {
            return Ok(Vec::new());
        }
        let actors: Vec<&str> = handlers.iter().map(|(a, _)| a.as_str()).collect();
        let operations: Vec<&str> = handlers.iter().map(|(_, o)| o.as_str()).collect();
        // One claim in N takes the oldest operations whatever their priority
        // or organization, so lower priorities are never starved. The rows
        // are only those waiting for a worker, a handful per handler, so
        // ordering them by age alone costs no more than by priority.
        let oldest_first = self.guard.oldest_first();
        let claim = Claim {
            namespace,
            actors: &actors,
            operations: &operations,
            live_owners,
            taken_by,
        };
        let turns_of = handlers_queue(handlers);
        let mut rows = Vec::new();
        // Turns may take a claim several statements. They run in one
        // transaction, begun with the first that takes anything, so that a
        // statement failing, or the poll going away, after some were taken
        // puts every one back: none is left taken that no worker is handed.
        let mut tx: Option<sqlx::Transaction<'_, sqlx::Postgres>> = None;
        let mut served: Vec<String> = Vec::new();
        if organization_id.is_none() && !oldest_first {
            // Each round takes the shares of the organizations whose turn
            // it is, each organization's own operations highest priority
            // first. What they did not find (an organization had fewer than
            // its share, or they were being claimed) is shared again from a
            // fresh read of the organizations.
            for _ in 0..SHARE_ROUNDS {
                let left = limit - rows.len() as i64;
                if left <= 0 {
                    break;
                }
                // A later round reads within the transaction, so that it
                // does not count again what the earlier ones took.
                let shares = match &mut tx {
                    Some(tx) => {
                        self.organization_shares(&mut **tx, &claim, &turns_of, left, true)
                            .await?
                    }
                    None => {
                        self.organization_shares(&self.pool, &claim, &turns_of, left, false)
                            .await?
                    }
                };
                let Some(shares) = shares else {
                    break;
                };
                let tx = match &mut tx {
                    Some(tx) => tx,
                    None => tx.insert(self.pool.begin().await.map_err(|e| {
                        OrcherError::internal(format!("Failed to claim actor operations: {e}"))
                    })?),
                };
                let taken = self
                    .take(
                        &mut **tx,
                        &claim,
                        organization_id,
                        Pick::Shares(&shares),
                        left,
                    )
                    .await?;
                served.extend(taken.iter().map(|row| organization_key(row.3)));
                let found = taken.len();
                rows.extend(taken);
                if found == 0 {
                    break;
                }
            }
        }
        let left = limit - rows.len() as i64;
        if left > 0 {
            let order = if oldest_first {
                Pick::Oldest
            } else {
                Pick::Plain
            };
            let taken = match &mut tx {
                Some(tx) => {
                    self.take(&mut **tx, &claim, organization_id, order, left)
                        .await?
                }
                None => {
                    self.take(&self.pool, &claim, organization_id, order, left)
                        .await?
                }
            };
            served.extend(taken.iter().map(|row| organization_key(row.3)));
            rows.extend(taken);
        }
        if let Some(tx) = tx {
            tx.commit().await.map_err(|e| {
                OrcherError::internal(format!("Failed to claim actor operations: {e}"))
            })?;
        }
        // The turns move on for what was taken, once it is.
        if organization_id.is_none() {
            for key in &served {
                let organization = Uuid::parse_str(key).ok();
                self.turns
                    .served(None, namespace, &turns_of, organization, key, None);
            }
        }
        // RETURNING keeps no order.
        if oldest_first {
            rows.sort_by_key(|row| row.0);
        } else {
            rows.sort_by_key(|row| (std::cmp::Reverse(row.12), row.0));
        }
        Ok(rows
            .into_iter()
            .map(
                |(
                    seq,
                    operation_id,
                    owner_node,
                    organization_id,
                    namespace,
                    actor_name,
                    operation,
                    key,
                    payload,
                    mode,
                    execution_id,
                    metadata,
                    priority,
                )| ReadyOperationRow {
                    operation_id,
                    owner_node,
                    organization_id,
                    namespace,
                    actor_name,
                    operation,
                    key,
                    payload,
                    mode,
                    execution_id,
                    metadata: serde_json::from_value(metadata).unwrap_or_default(),
                    priority,
                    seq: Some(seq),
                },
            )
            .collect())
    }

    /// How a claim of `limit` operations for a worker serving every
    /// organization splits them between the organizations whose turn it is,
    /// reading which have operations waiting for its handlers when the list
    /// is old. `None` when fewer than two have any: the plain order serves.
    async fn organization_shares<'e>(
        &self,
        executor: impl sqlx::PgExecutor<'e>,
        claim: &Claim<'_>,
        turns_of: &str,
        limit: i64,
        afresh: bool,
    ) -> OrcherResult<Option<Vec<(String, usize, i32)>>> {
        let namespace = claim.namespace;
        if afresh || self.turns.stale(None, namespace, turns_of) {
            // A walk of idx_actor_ready_operations_by_organization (V137)
            // that reads one row per organization, then the highest
            // priority each has waiting for these handlers.
            let keys: Vec<(String, Option<i32>)> = sqlx::query_as(
                r#"
                WITH RECURSIVE keys(k) AS (
                    (SELECT COALESCE(organization_id::text, '') FROM actor_ready_operations
                     WHERE namespace = $1
                     ORDER BY 1 LIMIT 1)
                    UNION ALL
                    SELECT (SELECT COALESCE(organization_id::text, '') FROM actor_ready_operations
                            WHERE namespace = $1
                              AND COALESCE(organization_id::text, '') > keys.k
                            ORDER BY 1 LIMIT 1)
                    FROM keys WHERE keys.k IS NOT NULL
                )
                SELECT keys.k,
                       (SELECT max(top.priority)
                        FROM unnest($2::text[], $3::text[]) AS h(a, o)
                        CROSS JOIN LATERAL (
                            SELECT priority FROM actor_ready_operations
                            WHERE namespace = $1
                              AND COALESCE(organization_id::text, '') = keys.k
                              AND actor_name = h.a AND operation = h.o
                              AND (cardinality($4::text[]) = 0 OR owner_node = ANY($4))
                            ORDER BY priority DESC LIMIT 1
                        ) top)
                FROM keys WHERE keys.k IS NOT NULL
                LIMIT $5
                "#,
            )
            .bind(namespace)
            .bind(claim.actors)
            .bind(claim.operations)
            .bind(claim.live_owners)
            .bind(crate::repositories::fair_turns::MAX_KEYS)
            .fetch_all(executor)
            .await
            .map_err(|e| {
                OrcherError::internal(format!(
                    "Failed to read which organizations have actor operations waiting: {e}"
                ))
            })?;
            // Each key is an organization, so turns go between
            // organizations alone, and priority orders only each one's own
            // operations.
            self.turns.set_ready_keys(
                None,
                namespace,
                turns_of,
                keys.into_iter()
                    .filter_map(|(key, priority)| {
                        let organization = Uuid::parse_str(&key).ok();
                        priority.map(|p| (key, p, organization))
                    })
                    .collect(),
            );
        }
        Ok(self
            .turns
            .shares(
                None,
                namespace,
                turns_of,
                &[],
                usize::try_from(limit).unwrap_or(0),
            )
            .map(|shares| {
                shares
                    .into_iter()
                    .map(|((_, key), n, priority)| (key, n, priority))
                    .collect()
            }))
    }

    /// Claim, by `pick`, up to `limit` of the operations `claim` may take.
    async fn take<'e>(
        &self,
        executor: impl sqlx::PgExecutor<'e>,
        claim: &Claim<'_>,
        organization_id: Option<Uuid>,
        pick: Pick<'_>,
        limit: i64,
    ) -> OrcherResult<Vec<Row>> {
        let eligible = "($1::uuid IS NULL OR organization_id = $1)
                  AND namespace = $6
                  AND (actor_name, operation) IN (
                      SELECT a, o FROM unnest($2::text[], $3::text[]) AS h(a, o)
                  )
                  AND (cardinality($4::text[]) = 0 OR owner_node = ANY($4))";
        let mut keys: Vec<&str> = Vec::new();
        let mut counts: Vec<i64> = Vec::new();
        let mut priorities: Vec<i32> = Vec::new();
        if let Pick::Shares(shares) = pick {
            for (key, n, priority) in shares {
                keys.push(key);
                counts.push(i64::try_from(*n).unwrap_or(i64::MAX));
                priorities.push(*priority);
            }
        }
        let picked = match pick {
            // Each organization's share, at its lowest priority given or
            // above, highest first, then oldest. Its candidates are read
            // without a lock, through its own part of the index for each
            // handler, a few more than its share; only the rows it takes are
            // locked, at the share's limit, as the plain pick locks. Locking
            // a handler's rows it then did not take would hide them from
            // another worker's claim, which would wait to look again.
            Pick::Shares(_) => format!(
                r#"
                SELECT p.operation_id
                FROM unnest($10::text[], $11::bigint[], $12::int[]) AS s(k, n, p)
                CROSS JOIN LATERAL (
                    SELECT w.operation_id
                    FROM actor_ready_operations w
                    WHERE w.operation_id IN (
                        SELECT c.operation_id
                        FROM unnest($2::text[], $3::text[]) AS h(a, o)
                        CROSS JOIN LATERAL (
                            SELECT operation_id
                            FROM actor_ready_operations
                            WHERE namespace = $6
                              AND COALESCE(organization_id::text, '') = s.k
                              AND actor_name = h.a AND operation = h.o
                              AND priority >= s.p
                              AND (cardinality($4::text[]) = 0 OR owner_node = ANY($4))
                            ORDER BY priority DESC, seq
                            LIMIT s.n + {SHARE_CANDIDATES_OVER}
                        ) c
                    )
                      AND {eligible}
                      AND COALESCE(w.organization_id::text, '') = s.k
                      AND w.priority >= s.p
                    ORDER BY w.priority DESC, w.seq
                    LIMIT s.n
                    FOR UPDATE OF w SKIP LOCKED
                ) p
                LIMIT $5
                "#
            ),
            Pick::Plain | Pick::Oldest => {
                let order = if matches!(pick, Pick::Oldest) {
                    "seq"
                } else {
                    "priority DESC, seq"
                };
                format!(
                    r#"
                    SELECT operation_id
                    FROM actor_ready_operations
                    WHERE {eligible}
                    ORDER BY {order}
                    LIMIT $5
                    FOR UPDATE SKIP LOCKED
                    "#
                )
            }
        };
        // The rows are picked once, apart from the delete. As a subquery of
        // the delete, the planner may run the pick again for each row it
        // scans, and with SKIP LOCKED each run picks another row, so a claim
        // of one took several.
        let sql = format!(
            r#"
            WITH picked AS MATERIALIZED (
                {picked}
            )
            , claimed AS (
                DELETE FROM actor_ready_operations
                WHERE operation_id IN (SELECT operation_id FROM picked)
                RETURNING seq, operation_id, owner_node, organization_id, namespace, actor_name,
                          operation, key, payload, mode, execution_id, metadata, priority
            )
            -- Each exclusive operation taken becomes the one its instance is
            -- running, replacing any before it, whose state writes are then
            -- refused (V126). The latest of several on one instance wins.
            , held AS (
                INSERT INTO actor_key_holders
                    (organization_id, namespace, actor_name, key, operation_id, taken_at)
                SELECT DISTINCT ON (1, 2, 3, 4)
                       COALESCE(organization_id, '00000000-0000-0000-0000-000000000000'::uuid),
                       namespace, actor_name, key, operation_id, NOW()
                FROM claimed
                WHERE mode <> {SHARED_MODE}
                ORDER BY 1, 2, 3, 4, seq DESC
                ON CONFLICT (organization_id, namespace, actor_name, key) DO UPDATE
                SET operation_id = EXCLUDED.operation_id, taken_at = EXCLUDED.taken_at
            )
            -- Who took them, for the engine waiting on each to tell when
            -- no answer will come.
            , taken AS (
                INSERT INTO actor_operation_takers
                    (operation_id, organization_id, namespace, service_id, taker_node, taken_at,
                     registration_id, gone_at)
                SELECT operation_id,
                       COALESCE(organization_id, '00000000-0000-0000-0000-000000000000'::uuid),
                       namespace, $7, $8, NOW(), $9, NULL
                FROM claimed
                WHERE $7 <> ''
                ON CONFLICT (operation_id) DO UPDATE
                SET service_id = EXCLUDED.service_id, taker_node = EXCLUDED.taker_node,
                    taken_at = EXCLUDED.taken_at, registration_id = EXCLUDED.registration_id,
                    gone_at = NULL
            )
            SELECT seq, operation_id, owner_node, organization_id, namespace, actor_name,
                   operation, key, payload, mode, execution_id, metadata, priority
            FROM claimed
            "#
        );
        let query = sqlx::query_as(sqlx::AssertSqlSafe(&*sql))
            .bind(organization_id)
            .bind(claim.actors)
            .bind(claim.operations)
            .bind(claim.live_owners)
            .bind(limit)
            .bind(claim.namespace)
            .bind(&claim.taken_by.service_id)
            .bind(&claim.taken_by.node)
            .bind(&claim.taken_by.registration_id);
        let query = match pick {
            Pick::Shares(_) => query.bind(keys).bind(counts).bind(priorities),
            _ => query,
        };
        query
            .fetch_all(executor)
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to claim actor operations: {e}")))
    }

    /// Put back operations claimed for a poll that could not be handed them,
    /// in the places they were claimed from, and wake every engine's waiting
    /// polls. An operation offered again under the same id since is kept as
    /// it is.
    pub async fn put_back(&self, operations: &[ReadyOperationRow]) -> OrcherResult<()> {
        if operations.is_empty() {
            return Ok(());
        }
        let failed =
            |e: String| OrcherError::internal(format!("Failed to put back actor operations: {e}"));
        let mut metadata = Vec::with_capacity(operations.len());
        for operation in operations {
            metadata.push(
                serde_json::to_value(&operation.metadata).map_err(|e| failed(e.to_string()))?,
            );
        }
        let column = |f: fn(&ReadyOperationRow) -> String| -> Vec<String> {
            operations.iter().map(f).collect()
        };
        sqlx::query(
            r#"
            WITH put_back AS (
                INSERT INTO actor_ready_operations
                    (seq, operation_id, owner_node, organization_id, actor_name, operation, key,
                     payload, mode, execution_id, metadata, priority, namespace)
                SELECT COALESCE(seq, nextval(pg_get_serial_sequence('actor_ready_operations', 'seq'))),
                       operation_id, owner_node, organization_id, actor_name, operation, key,
                       payload, mode, execution_id, metadata, priority, namespace
                FROM unnest($1::bigint[], $2::text[], $3::text[], $4::uuid[], $5::text[],
                            $6::text[], $7::text[], $8::bytea[], $9::int[], $10::text[],
                            $11::jsonb[], $12::int[], $14::text[])
                    AS o(seq, operation_id, owner_node, organization_id, actor_name, operation,
                         key, payload, mode, execution_id, metadata, priority, namespace)
                ON CONFLICT (operation_id) DO NOTHING
                RETURNING 1
            )
            -- Taken by no one again.
            , untaken AS (
                DELETE FROM actor_operation_takers WHERE operation_id = ANY($2::text[])
            )
            SELECT pg_notify($13, '') WHERE EXISTS (SELECT 1 FROM put_back)
            "#,
        )
        .bind(operations.iter().map(|o| o.seq).collect::<Vec<_>>())
        .bind(column(|o| o.operation_id.clone()))
        .bind(column(|o| o.owner_node.clone()))
        .bind(operations.iter().map(|o| o.organization_id).collect::<Vec<_>>())
        .bind(column(|o| o.actor_name.clone()))
        .bind(column(|o| o.operation.clone()))
        .bind(column(|o| o.key.clone()))
        .bind(operations.iter().map(|o| o.payload.clone()).collect::<Vec<_>>())
        .bind(operations.iter().map(|o| o.mode).collect::<Vec<_>>())
        .bind(column(|o| o.execution_id.clone()))
        .bind(metadata)
        .bind(operations.iter().map(|o| o.priority).collect::<Vec<_>>())
        .bind(ACTOR_READY_CHANNEL)
        .bind(column(|o| o.namespace.clone()))
        .execute(&self.pool)
        .await
        .map_err(|e| failed(e.to_string()))?;
        Ok(())
    }

    /// Wake every engine's waiting polls, so they look again at once.
    pub async fn wake_polls(&self) -> OrcherResult<()> {
        sqlx::query("SELECT pg_notify($1, '')")
            .bind(ACTOR_READY_CHANNEL)
            .execute(&self.pool)
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to wake actor polls: {e}")))?;
        Ok(())
    }

    /// Take back an operation no worker has claimed. False when it was
    /// already claimed, or was never offered.
    pub async fn withdraw(&self, operation_id: &str) -> OrcherResult<bool> {
        let withdrawn = sqlx::query("DELETE FROM actor_ready_operations WHERE operation_id = $1")
            .bind(operation_id)
            .execute(&self.pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to withdraw an actor operation: {e}"))
            })?;
        Ok(withdrawn.rows_affected() > 0)
    }

    /// Of the operations `owner_node` admitted and waits for, `waiting`, those
    /// whose answer will not come: the engine whose poll took one has left
    /// (`live_nodes` are those in the cluster; empty when not known), or the
    /// worker it was for has not been heard from for `gone_after_secs`, or
    /// the engine its poll reached saw it go ([`mark_gone`](Self::mark_gone)).
    /// Records of operations `owner_node` no longer waits for are deleted.
    pub async fn lost(
        &self,
        owner_node: &str,
        waiting: &[String],
        live_nodes: &[String],
        gone_after_secs: f64,
    ) -> OrcherResult<Vec<String>> {
        // An operation id begins with the id of the engine that admitted
        // it and a dot. Matched as a prefix, not a LIKE pattern, so a `_` or
        // `%` in a node id matches only itself.
        let prefix = format!("{owner_node}.");
        sqlx::query(
            // One taken after the engine listed what it waits for is not in
            // the list yet: kept until it is old enough to have been.
            "DELETE FROM actor_operation_takers \
             WHERE starts_with(operation_id, $1) AND operation_id <> ALL($2) \
               AND taken_at < NOW() - INTERVAL '5 seconds'",
        )
        .bind(&prefix)
        .bind(waiting)
        .execute(&self.pool)
        .await
        .map_err(|e| {
            OrcherError::internal(format!("Failed to forget who took actor operations: {e}"))
        })?;
        let lost: Vec<String> = sqlx::query_scalar(
            r#"
            DELETE FROM actor_operation_takers t
            WHERE starts_with(t.operation_id, $1)
              AND t.operation_id = ANY($2)
              AND (
                  t.gone_at IS NOT NULL
                  OR (cardinality($3::text[]) > 0 AND t.taker_node <> ALL($3))
                  OR (
                      NOT EXISTS (
                          SELECT 1 FROM actor_services s
                          WHERE s.organization_id = t.organization_id
                            AND s.service_id = t.service_id
                            AND s.last_heartbeat > NOW()
                                - make_interval(secs => $4 * GREATEST(COALESCE(s.heartbeat_interval_secs, 10.0) / 10.0, 1.0))
                      )
                      -- A worker that ended its registration to stop, and
                      -- still heartbeats while it finishes what it holds.
                      AND NOT EXISTS (
                          SELECT 1 FROM actor_draining_registrations d
                          WHERE d.organization_id = t.organization_id
                            AND d.service_id = t.service_id
                            AND d.registration_id = t.registration_id
                            AND d.last_heartbeat > NOW()
                                - make_interval(secs => $4 * GREATEST(COALESCE(d.heartbeat_interval_secs, 10.0) / 10.0, 1.0))
                      )
                  )
              )
            RETURNING t.operation_id
            "#,
        )
        .bind(&prefix)
        .bind(waiting)
        .bind(live_nodes)
        .bind(gone_after_secs)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            OrcherError::internal(format!("Failed to read who took actor operations: {e}"))
        })?;
        Ok(lost)
    }

    /// Record, for the engine `node_id`, that the actor workers `written`
    /// (organization, service id, registration) poll over a connection open
    /// to it, and that `closed` have none left (V142); and that it keeps
    /// these records, as of now. With `clear`, first remove every record it
    /// kept before: it has just started. A worker in both lists is taken as
    /// closed. Written in key order, in one transaction.
    pub async fn record_taker_connections(
        &self,
        node_id: &str,
        written: &[(Uuid, String, String)],
        closed: &[(Uuid, String, String)],
        clear: bool,
    ) -> OrcherResult<()> {
        let mut closed = closed.to_vec();
        closed.sort();
        closed.dedup();
        let mut written: Vec<(Uuid, String, String)> = written
            .iter()
            .filter(|w| closed.binary_search(w).is_err())
            .cloned()
            .collect();
        written.sort();
        written.dedup();
        let failed = |e: sqlx::Error| {
            OrcherError::internal(format!(
                "Failed to record which actor workers are connected here: {e}"
            ))
        };
        let mut tx = self.pool.begin().await.map_err(failed)?;
        if clear {
            sqlx::query("DELETE FROM actor_taker_connections WHERE node_id = $1")
                .bind(node_id)
                .execute(&mut *tx)
                .await
                .map_err(failed)?;
        }
        for (chunk, insert) in closed
            .chunks(1000)
            .map(|c| (c, false))
            .chain(written.chunks(1000).map(|c| (c, true)))
        {
            let organizations: Vec<Uuid> = chunk.iter().map(|c| c.0).collect();
            let services: Vec<&str> = chunk.iter().map(|c| c.1.as_str()).collect();
            let registrations: Vec<&str> = chunk.iter().map(|c| c.2.as_str()).collect();
            let sql = if insert {
                r#"
                INSERT INTO actor_taker_connections
                    (organization_id, service_id, registration_id, node_id)
                SELECT o, s, r, $4
                FROM unnest($1::uuid[], $2::text[], $3::text[]) AS c(o, s, r)
                ON CONFLICT (organization_id, service_id, registration_id, node_id)
                DO NOTHING
                "#
            } else {
                r#"
                DELETE FROM actor_taker_connections p
                USING unnest($1::uuid[], $2::text[], $3::text[]) AS c(o, s, r)
                WHERE p.organization_id = c.o
                  AND p.service_id = c.s
                  AND p.registration_id = c.r
                  AND p.node_id = $4
                "#
            };
            sqlx::query(sql)
                .bind(&organizations)
                .bind(&services)
                .bind(&registrations)
                .bind(node_id)
                .execute(&mut *tx)
                .await
                .map_err(failed)?;
        }
        sqlx::query(
            r#"
            INSERT INTO actor_connection_recorders (node_id, recorded_at)
            VALUES ($1, NOW())
            ON CONFLICT (node_id) DO UPDATE SET recorded_at = NOW()
            "#,
        )
        .bind(node_id)
        .execute(&mut *tx)
        .await
        .map_err(failed)?;
        tx.commit().await.map_err(failed)
    }

    /// Remove at most a batch of the actor worker connections, and the
    /// recorder rows, of engines with no heartbeat in `cluster_members` for
    /// `stopped_for_secs`: they stopped without removing them. Returns how
    /// many connections.
    pub async fn clear_taker_connections_of_stopped_engines(
        &self,
        stopped_for_secs: f64,
    ) -> OrcherResult<u64> {
        let failed = |e: sqlx::Error| {
            OrcherError::internal(format!(
                "Failed to clear the actor worker connections of stopped engines: {e}"
            ))
        };
        let removed = sqlx::query(
            r#"
            DELETE FROM actor_taker_connections
            WHERE ctid = ANY(ARRAY(
                SELECT p.ctid FROM actor_taker_connections p
                WHERE NOT EXISTS (
                    SELECT 1 FROM cluster_members m
                    WHERE m.node_id = p.node_id
                      AND m.heartbeat_at >= NOW() - make_interval(secs => $1)
                )
                LIMIT 1000
            ))
            "#,
        )
        .bind(stopped_for_secs)
        .execute(&self.pool)
        .await
        .map_err(failed)?
        .rows_affected();
        sqlx::query(
            r#"
            DELETE FROM actor_connection_recorders r
            WHERE NOT EXISTS (
                SELECT 1 FROM cluster_members m
                WHERE m.node_id = r.node_id
                  AND m.heartbeat_at >= NOW() - make_interval(secs => $1)
            )
            "#,
        )
        .bind(stopped_for_secs)
        .execute(&self.pool)
        .await
        .map_err(failed)?;
        Ok(removed)
    }

    /// Record as gone the worker of `organization_id` registered as
    /// `service_id` under `registration_id`, whose every connection to
    /// `taker_node` closed `disconnected_secs` ago: the operations that
    /// engine's polls took for it before then will get no answer. Left alone
    /// if the worker heartbeated since, or if another of `live_nodes`
    /// records a connection from it under any registration (V142): it went
    /// on through that engine.
    ///
    /// Once every one of `live_nodes` has recorded its connections within
    /// `recorded_within_secs`, the worker is gone once it has been
    /// disconnected for its heartbeat interval and 3 seconds more (13 for
    /// the default 10) with no heartbeat since: a live worker with every
    /// slot busy has no poll open, and after its connection is recycled
    /// sends nothing until its next heartbeat. Until then, as while
    /// engines from before V142 run, the worker is also left alone if it
    /// heartbeated within the last `quiet_secs`: a live worker whose
    /// connection here closed (a load balancer recycling it) and that went
    /// on through an engine that records nothing heartbeats there within
    /// its heartbeat interval, which `quiet_secs` covers. Returns how many
    /// operations were marked.
    #[allow(clippy::too_many_arguments)]
    pub async fn mark_gone(
        &self,
        taker_node: &str,
        organization_id: Uuid,
        service_id: &str,
        registration_id: &str,
        disconnected_secs: f64,
        quiet_secs: f64,
        live_nodes: &[String],
        recorded_within_secs: f64,
    ) -> OrcherResult<u64> {
        if registration_id.is_empty() {
            return Ok(0);
        }
        let marked = sqlx::query(
            r#"
            WITH every_engine_records AS (
                SELECT NOT EXISTS (
                    SELECT 1 FROM unnest($7::text[]) AS n(node)
                    WHERE n.node <> $1
                      AND NOT EXISTS (
                          SELECT 1 FROM actor_connection_recorders r
                          WHERE r.node_id = n.node
                            AND r.recorded_at >= NOW() - make_interval(secs => $8)
                      )
                ) AS yes
            )
            UPDATE actor_operation_takers t
            SET gone_at = NOW()
            FROM every_engine_records e
            WHERE t.taker_node = $1
              AND t.organization_id = $2
              AND t.service_id = $3
              AND t.registration_id = $4
              AND t.gone_at IS NULL
              AND t.taken_at < NOW() - make_interval(secs => $5)
              AND NOT EXISTS (
                  SELECT 1 FROM actor_taker_connections c
                  WHERE c.organization_id = t.organization_id
                    AND c.service_id = t.service_id
                    AND c.node_id <> $1
                    AND c.node_id = ANY($7::text[])
              )
              AND NOT EXISTS (
                  SELECT 1 FROM actor_services s
                  WHERE s.organization_id = t.organization_id
                    AND s.service_id = t.service_id
                    AND s.registration_id = t.registration_id
                    AND (
                        -- Heard from since its connections here closed.
                        s.last_heartbeat > NOW() - make_interval(secs => $5)
                        -- Every engine records: a live worker with no poll
                        -- open (every slot busy) or between polls sends
                        -- nothing for up to its heartbeat interval, and
                        -- retries a lost heartbeat a second later.
                        OR (e.yes AND $5 < COALESCE(s.heartbeat_interval_secs, 10.0) + 3.0)
                        OR (NOT e.yes AND s.last_heartbeat > NOW() - make_interval(secs =>
                            GREATEST(
                                $5, $6 + 2 * (COALESCE(s.heartbeat_interval_secs, 10.0) - 10.0))))
                    )
              )
              -- A worker stopping gracefully closes its polls and finishes
              -- what it holds: its heartbeats, in lost(), say when it went.
              AND NOT EXISTS (
                  SELECT 1 FROM actor_draining_registrations d
                  WHERE d.organization_id = t.organization_id
                    AND d.service_id = t.service_id
                    AND d.registration_id = t.registration_id
              )
            "#,
        )
        .bind(taker_node)
        .bind(organization_id)
        .bind(service_id)
        .bind(registration_id)
        .bind(disconnected_secs)
        .bind(quiet_secs)
        .bind(live_nodes)
        .bind(recorded_within_secs)
        .execute(&self.pool)
        .await
        .map_err(|e| {
            OrcherError::internal(format!(
                "Failed to mark a gone worker's actor operations: {e}"
            ))
        })?
        .rows_affected();
        Ok(marked)
    }

    /// Delete up to `batch` records of the operation each actor instance
    /// last took (V126) whose holder is gone: taken over `kept_for_secs`
    /// ago, by an operation no live worker holds. A worker holds it while
    /// the operation's taker is recorded, not seen gone, and its worker, or
    /// the registration it drains under, has heartbeated within
    /// `worker_silent_secs`. A record the claim of the instance's next
    /// operation, or a state write, holds is passed over (`SKIP LOCKED`) and
    /// read again under its lock, so one taken meanwhile is never deleted.
    /// Returns how many were deleted.
    ///
    /// Without this a record stayed until its instance took another
    /// operation, so the table grew with every instance ever used. An
    /// instance with no record accepts its next operation's writes as one
    /// whose holder is that operation does; `kept_for_secs` is far past the
    /// time an operation may run, so no older operation is still writing.
    pub async fn forget_abandoned_holders(
        &self,
        kept_for_secs: f64,
        worker_silent_secs: f64,
        batch: i64,
    ) -> OrcherResult<u64> {
        let abandoned = |h: &str| {
            format!(
                "{h}.taken_at < NOW() - make_interval(secs => $1) \
                 AND NOT EXISTS ( \
                     SELECT 1 FROM actor_operation_takers t \
                     WHERE t.operation_id = {h}.operation_id \
                       AND t.gone_at IS NULL \
                       AND (EXISTS ( \
                               SELECT 1 FROM actor_services s \
                               WHERE s.organization_id = t.organization_id \
                                 AND s.service_id = t.service_id \
                                 AND s.last_heartbeat > NOW() - make_interval(secs => $2)) \
                            OR EXISTS ( \
                               SELECT 1 FROM actor_draining_registrations d \
                               WHERE d.organization_id = t.organization_id \
                                 AND d.service_id = t.service_id \
                                 AND d.registration_id = t.registration_id \
                                 AND d.last_heartbeat > NOW() - make_interval(secs => $2))))"
            )
        };
        // The rows chosen once, as an array of their addresses, and planned
        // on every call: a plan kept from while the tables were small reads
        // the whole table against the chosen addresses, holding their locks.
        let sql = format!(
            "DELETE FROM actor_key_holders h \
             WHERE h.ctid = ANY(ARRAY( \
                     SELECT c.ctid FROM actor_key_holders c \
                     WHERE {chosen} \
                     LIMIT $3 \
                     FOR UPDATE SKIP LOCKED)) \
               AND {locked}",
            chosen = abandoned("c"),
            locked = abandoned("h"),
        );
        let deleted = sqlx::query(sqlx::AssertSqlSafe(sql))
            .persistent(false)
            .bind(kept_for_secs)
            .bind(worker_silent_secs)
            .bind(batch)
            .execute(&self.pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to forget abandoned actor key holders: {e}"))
            })?;
        Ok(deleted.rows_affected())
    }

    /// Delete every operation `owner_node` offered: no one there waits for
    /// them any more.
    pub async fn forget_owner(&self, owner_node: &str) -> OrcherResult<u64> {
        let forgotten = sqlx::query("DELETE FROM actor_ready_operations WHERE owner_node = $1")
            .bind(owner_node)
            .execute(&self.pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!(
                    "Failed to forget an engine's actor operations: {e}"
                ))
            })?;
        Ok(forgotten.rows_affected())
    }

    /// Delete every operation offered by an engine not in `live_owners`. Does
    /// nothing when `live_owners` is empty: the live set is not known.
    pub async fn forget_all_but(&self, live_owners: &[String]) -> OrcherResult<u64> {
        if live_owners.is_empty() {
            return Ok(0);
        }
        let forgotten =
            sqlx::query("DELETE FROM actor_ready_operations WHERE owner_node <> ALL($1)")
                .bind(live_owners)
                .execute(&self.pool)
                .await
                .map_err(|e| {
                    OrcherError::internal(format!(
                        "Failed to forget gone engines' actor operations: {e}"
                    ))
                })?;
        Ok(forgotten.rows_affected())
    }
}
