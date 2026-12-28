//! Which exclusive operation each actor instance is running (V126), and state
//! writes accepted only from it.
//!
//! A worker taking an exclusive operation records it as its instance's
//! holder, replacing the one before it
//! ([`ActorReadyOperationRepository::claim`](super::ready::ActorReadyOperationRepository::claim)).
//! A write made for an operation another has replaced is refused: two
//! workers that ran operations on the same instance at once, because engines
//! saw the cluster differently, can no longer both have their writes
//! accepted, the later one overwriting state the other read.

use orcher_common::{error::OrcherError, OrcherResult};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::schema::types::actor::ActorState;

/// The operation a state write is made for, on its instance.
#[derive(Debug, Clone)]
pub struct WriteFor<'a> {
    /// The instance's organization; none on a single-tenant deployment.
    pub organization_id: Option<Uuid>,
    /// The instance's namespace.
    pub namespace: &'a str,
    /// The actor type.
    pub actor_name: &'a str,
    /// The instance key.
    pub key: &'a str,
    /// The operation the write is made for.
    pub operation_id: &'a str,
}

/// The message of the error a write from a replaced operation gets.
pub const SUPERSEDED: &str = "superseded";

/// The error a write from a replaced operation gets.
fn superseded(holder: &str, write: &WriteFor<'_>) -> OrcherError {
    OrcherError::conflict(format!(
        "{SUPERSEDED}: operation {} no longer holds actor {} key {}; operation {holder} took it",
        write.operation_id, write.actor_name, write.key
    ))
}

/// Whether `error` is the refusal of a write from a replaced operation.
pub fn is_superseded(error: &OrcherError) -> bool {
    error.to_string().contains(SUPERSEDED)
}

/// Writes accepted only from the operation holding their instance.
#[derive(Clone)]
pub struct HeldStateWrites {
    pool: PgPool,
}

impl HeldStateWrites {
    /// Writes to the database `pool`, the primary.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// A transaction in which `write`'s operation holds its instance, or the
    /// refusal: another operation holds it. The holder row stays locked
    /// until the transaction ends, so the instance cannot be taken by
    /// another operation while the write is made. An instance with no
    /// holder recorded accepts the write.
    async fn holding(&self, write: &WriteFor<'_>) -> OrcherResult<Transaction<'static, Postgres>> {
        let mut tx =
            self.pool.begin().await.map_err(|e| {
                OrcherError::internal(format!("Failed to begin a state write: {e}"))
            })?;
        let holder: Option<String> = sqlx::query_scalar(
            "SELECT operation_id FROM actor_key_holders \
             WHERE organization_id = COALESCE($1, '00000000-0000-0000-0000-000000000000'::uuid) \
               AND namespace = $2 AND actor_name = $3 AND key = $4 \
             FOR SHARE",
        )
        .bind(write.organization_id)
        .bind(write.namespace)
        .bind(write.actor_name)
        .bind(write.key)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to read an actor's holder: {e}")))?;
        match holder {
            Some(holder) if holder != write.operation_id => Err(superseded(&holder, write)),
            _ => Ok(tx),
        }
    }

    /// Store `value` at `state_key` (a full state key) for `write`.
    pub async fn upsert(
        &self,
        write: &WriteFor<'_>,
        state_key: String,
        value: Vec<u8>,
    ) -> OrcherResult<ActorState> {
        let mut tx = self.holding(write).await?;
        let state = sqlx::query_as::<_, ActorState>(
            r#"
            INSERT INTO actor_state (key, value, version, created_at, updated_at)
            VALUES ($1, $2, 1, NOW(), NOW())
            ON CONFLICT (key)
            DO UPDATE SET
                value = EXCLUDED.value,
                updated_at = NOW(),
                version = actor_state.version + 1
            RETURNING organization_id, key, value, version, created_at, updated_at, size_bytes, expires_at
            "#,
        )
        .bind(&state_key)
        .bind(&value)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to upsert actor state: {e}")))?;
        commit(tx).await?;
        Ok(state)
    }

    /// Store `value` at `state_key` for `write` if its version is still
    /// `expected_version`.
    pub async fn update_with_version(
        &self,
        write: &WriteFor<'_>,
        state_key: String,
        value: Vec<u8>,
        expected_version: i32,
    ) -> OrcherResult<ActorState> {
        let mut tx = self.holding(write).await?;
        let state = sqlx::query_as::<_, ActorState>(
            r#"
            UPDATE actor_state
            SET value = $2, updated_at = NOW(), version = version + 1
            WHERE key = $1 AND version = $3
            RETURNING organization_id, key, value, version, created_at, updated_at, size_bytes, expires_at
            "#,
        )
        .bind(&state_key)
        .bind(&value)
        .bind(expected_version)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to update actor state: {e}")))?;
        let Some(state) = state else {
            return Err(OrcherError::invalid_input(format!(
                "Version mismatch for key '{state_key}'. Expected version: {expected_version}"
            )));
        };
        commit(tx).await?;
        Ok(state)
    }

    /// Delete `state_key` for `write`: whether it was there.
    pub async fn delete(&self, write: &WriteFor<'_>, state_key: &str) -> OrcherResult<bool> {
        let mut tx = self.holding(write).await?;
        let deleted = sqlx::query("DELETE FROM actor_state WHERE key = $1")
            .bind(state_key)
            .execute(&mut *tx)
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to delete actor state: {e}")))?
            .rows_affected()
            > 0;
        commit(tx).await?;
        Ok(deleted)
    }
}

async fn commit(tx: Transaction<'static, Postgres>) -> OrcherResult<()> {
    tx.commit()
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to commit a state write: {e}")))
}
