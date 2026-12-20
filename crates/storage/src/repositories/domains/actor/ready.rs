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

/// The channel an offer is announced on, so that pollers waiting on any
/// engine look again at once.
pub const ACTOR_READY_CHANNEL: &str = "actor_ready";

/// An operation waiting for a worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadyOperationRow {
    /// Names the operation, and the engine waiting for its completion.
    pub operation_id: String,
    /// The engine that admitted it.
    pub owner_node: String,
    /// The organization that invoked it; `None` when the caller named none.
    pub organization_id: Option<Uuid>,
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
}

type Row = (
    i64,
    String,
    String,
    Option<Uuid>,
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
                     payload, mode, execution_id, metadata, priority)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $12)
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
        handlers: &[(String, String)],
        live_owners: &[String],
        limit: i64,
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
        let sql = format!(
            r#"
            DELETE FROM actor_ready_operations
            WHERE operation_id IN (
                SELECT operation_id
                FROM actor_ready_operations
                WHERE ($1::uuid IS NULL OR organization_id = $1)
                  AND (actor_name, operation) IN (
                      SELECT a, o FROM unnest($2::text[], $3::text[]) AS h(a, o)
                  )
                  AND (cardinality($4::text[]) = 0 OR owner_node = ANY($4))
                ORDER BY {order}
                LIMIT $5
                FOR UPDATE SKIP LOCKED
            )
            RETURNING seq, operation_id, owner_node, organization_id, actor_name, operation,
                      key, payload, mode, execution_id, metadata, priority
            "#
        );
        let mut rows: Vec<Row> = sqlx::query_as(&sql)
            .bind(organization_id)
            .bind(&actors)
            .bind(&operations)
            .bind(live_owners)
            .bind(limit)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to claim actor operations: {e}")))?;
        // RETURNING keeps no order.
        if oldest_first {
            rows.sort_by_key(|row| row.0);
        } else {
            rows.sort_by_key(|row| (std::cmp::Reverse(row.11), row.0));
        }
        Ok(rows
            .into_iter()
            .map(
                |(
                    _,
                    operation_id,
                    owner_node,
                    organization_id,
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
                    actor_name,
                    operation,
                    key,
                    payload,
                    mode,
                    execution_id,
                    metadata: serde_json::from_value(metadata).unwrap_or_default(),
                    priority,
                },
            )
            .collect())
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
