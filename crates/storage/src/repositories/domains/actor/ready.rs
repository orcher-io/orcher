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
}

impl ActorReadyOperationRepository {
    /// A repository on `pool`, which must be the primary database: every
    /// engine reads and writes the same rows.
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            guard: Default::default(),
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
        // One claim in N takes the oldest operations whatever their priority,
        // so lower priorities are never starved. The rows are only those
        // waiting for a worker, a handful per handler, so ordering them by age
        // alone costs no more than by priority.
        let oldest_first = self.guard.oldest_first();
        let order = if oldest_first {
            "seq"
        } else {
            "priority DESC, seq"
        };
        // The rows are picked once, apart from the delete. As a subquery of
        // the delete, the planner may run the pick again for each row it
        // scans, and with SKIP LOCKED each run picks another row, so a claim
        // of one took several.
        let sql = format!(
            r#"
            WITH picked AS MATERIALIZED (
                SELECT operation_id
                FROM actor_ready_operations
                WHERE ($1::uuid IS NULL OR organization_id = $1)
                  AND namespace = $6
                  AND (actor_name, operation) IN (
                      SELECT a, o FROM unnest($2::text[], $3::text[]) AS h(a, o)
                  )
                  AND (cardinality($4::text[]) = 0 OR owner_node = ANY($4))
                ORDER BY {order}
                LIMIT $5
                FOR UPDATE SKIP LOCKED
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
        let mut rows: Vec<Row> = sqlx::query_as(sqlx::AssertSqlSafe(&*sql))
            .bind(organization_id)
            .bind(&actors)
            .bind(&operations)
            .bind(live_owners)
            .bind(limit)
            .bind(namespace)
            .bind(&taken_by.service_id)
            .bind(&taken_by.node)
            .bind(&taken_by.registration_id)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to claim actor operations: {e}")))?;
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

    /// Record as gone the worker of `organization_id` registered as
    /// `service_id` under `registration_id`, whose every connection to
    /// `taker_node` closed `disconnected_secs` ago: the operations that
    /// engine's polls took for it will get no answer. Left alone if the
    /// worker heartbeated since, or within the last `quiet_secs`, under the
    /// same registration: a live worker whose connection here closed (a
    /// load balancer recycling it) and that went on through another engine
    /// heartbeats there within its heartbeat interval, which `quiet_secs`
    /// covers. Returns how many operations were marked.
    pub async fn mark_gone(
        &self,
        taker_node: &str,
        organization_id: Uuid,
        service_id: &str,
        registration_id: &str,
        disconnected_secs: f64,
        quiet_secs: f64,
    ) -> OrcherResult<u64> {
        if registration_id.is_empty() {
            return Ok(0);
        }
        let marked = sqlx::query(
            r#"
            UPDATE actor_operation_takers t
            SET gone_at = NOW()
            WHERE t.taker_node = $1
              AND t.organization_id = $2
              AND t.service_id = $3
              AND t.registration_id = $4
              AND t.gone_at IS NULL
              AND t.taken_at < NOW() - make_interval(secs => $5)
              AND NOT EXISTS (
                  SELECT 1 FROM actor_services s
                  WHERE s.organization_id = t.organization_id
                    AND s.service_id = t.service_id
                    AND s.registration_id = t.registration_id
                    AND s.last_heartbeat
                        > NOW() - make_interval(secs => GREATEST(
                            $5, $6 + 2 * (COALESCE(s.heartbeat_interval_secs, 10.0) - 10.0)))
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
