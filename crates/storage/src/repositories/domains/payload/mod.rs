//! External payloads (V113): payloads stored outside the journal, and what
//! refers to them.
//!
//! A payload too large to travel inline is stored once, and a reference takes
//! its place in every message: a sealed envelope, the JSON object SDKs store
//! codec output in, whose `encoding` is [`EXTERNAL_ENCODING`] and whose
//! metadata names the payload's key ([`KEY_METADATA`]). The engine stores the
//! envelope as it stores any payload, and never reads the payload itself.
//!
//! [`PayloadBlobRepository`] keeps the stored payloads' records, in the
//! primary database, and their bytes when Postgres is the backend. A run
//! refers to a payload while its journal carries the reference: the journal's
//! statements record that in `run_payload_refs`, beside the run
//! ([`record_run_refs`]), before they write the entries. An actor state value
//! refers to one while it carries the reference, kept by a trigger. A payload
//! nothing refers to is collected once it is older than a grace period.

use std::collections::BTreeSet;

use orcher_common::types::time::Timestamptz;
use orcher_common::{error::OrcherError, OrcherResult};
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

/// The `encoding` of a reference to an externally stored payload.
pub const EXTERNAL_ENCODING: &str = "orcher/external";

/// The reference's metadata key that names the payload.
pub const KEY_METADATA: &str = "orcher-payload-key";

/// Where the bytes of a payload stored in Postgres are.
pub const POSTGRES_LOCATION: &str = "postgres";

/// The keys of the external payloads `value` refers to, added to `keys`.
///
/// A reference is an object whose `metadata.encoding` is
/// [`EXTERNAL_ENCODING`], wherever it sits in the value. A string that holds
/// JSON with a reference in it counts too, as a payload the engine kept as
/// text. Everything else is skipped without being parsed.
pub fn external_payload_keys(value: &serde_json::Value, keys: &mut BTreeSet<String>) {
    use serde_json::Value;
    match value {
        Value::Object(map) => {
            let is_reference = map
                .get("metadata")
                .and_then(|m| m.get("encoding"))
                .and_then(Value::as_str)
                == Some(EXTERNAL_ENCODING);
            if is_reference {
                if let Some(key) = map
                    .get("metadata")
                    .and_then(|m| m.get(KEY_METADATA))
                    .and_then(Value::as_str)
                {
                    keys.insert(key.to_string());
                }
                return;
            }
            for child in map.values() {
                external_payload_keys(child, keys);
            }
        }
        Value::Array(items) => {
            for child in items {
                external_payload_keys(child, keys);
            }
        }
        Value::String(text) if text.contains(EXTERNAL_ENCODING) => {
            if let Ok(inner) = serde_json::from_str::<Value>(text) {
                external_payload_keys(&inner, keys);
            }
        }
        _ => {}
    }
}

/// The `(execution_id, key)` pairs of the external payloads `entries` refer
/// to: each entry is its run's execution id and its JSON.
pub fn run_refs<'a>(
    entries: impl IntoIterator<Item = (&'a str, &'a serde_json::Value)>,
) -> Vec<(String, String)> {
    let mut refs = BTreeSet::new();
    for (execution_id, value) in entries {
        let mut keys = BTreeSet::new();
        external_payload_keys(value, &mut keys);
        for key in keys {
            refs.insert((execution_id.to_string(), key));
        }
    }
    refs.into_iter().collect()
}

/// Record that the runs refer to the payloads in `refs`, on `conn`: before
/// the journal entries that carry them are written, so a payload is never
/// left without its reference. A write that then fails leaves a reference
/// that keeps the payload until the run goes, which errs the safe way.
pub async fn record_run_refs(
    conn: &mut PgConnection,
    refs: &[(String, String)],
) -> OrcherResult<()> {
    insert_run_refs(conn, refs)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to record payload references: {e}")))
}

/// [`record_run_refs`], for statements that answer with `sqlx::Error`.
pub async fn insert_run_refs(
    conn: &mut PgConnection,
    refs: &[(String, String)],
) -> Result<(), sqlx::Error> {
    if refs.is_empty() {
        return Ok(());
    }
    let (execution_ids, keys): (Vec<&str>, Vec<&str>) =
        refs.iter().map(|(e, k)| (e.as_str(), k.as_str())).unzip();
    sqlx::query(
        "INSERT INTO run_payload_refs (execution_id, payload_key) \
         SELECT * FROM UNNEST($1::text[], $2::text[]) ON CONFLICT DO NOTHING",
    )
    .bind(&execution_ids)
    .bind(&keys)
    .execute(conn)
    .await?;
    Ok(())
}

/// Give the run `target` every payload reference `source` has: a reset
/// copies its history to the run that replaces it.
pub async fn copy_run_refs(
    conn: &mut PgConnection,
    source: &str,
    target: &str,
) -> OrcherResult<()> {
    sqlx::query(
        "INSERT INTO run_payload_refs (execution_id, payload_key) \
         SELECT $2, payload_key FROM run_payload_refs WHERE execution_id = $1 \
         ON CONFLICT DO NOTHING",
    )
    .bind(source)
    .bind(target)
    .execute(conn)
    .await
    .map_err(|e| OrcherError::internal(format!("Failed to copy payload references: {e}")))?;
    Ok(())
}

/// Which of `keys` some run or actor state in `pool`'s database refers to.
pub async fn referenced_keys(pool: &PgPool, keys: &[String]) -> OrcherResult<BTreeSet<String>> {
    let found: Vec<String> = sqlx::query_scalar(
        "SELECT payload_key FROM run_payload_refs WHERE payload_key = ANY($1) \
         UNION \
         SELECT payload_key FROM actor_payload_refs WHERE payload_key = ANY($1)",
    )
    .bind(keys)
    .fetch_all(pool)
    .await
    .map_err(|e| OrcherError::internal(format!("Failed to look up payload references: {e}")))?;
    Ok(found.into_iter().collect())
}

/// A stored payload's record.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct PayloadBlob {
    /// The record.
    pub id: Uuid,
    /// The organization it belongs to; `None` without tenancy.
    pub organization_id: Option<Uuid>,
    /// Its namespace.
    pub namespace: String,
    /// Its key: `sha256:` and the hex hash of its bytes.
    pub payload_key: String,
    /// Its size.
    pub size_bytes: i64,
    /// [`POSTGRES_LOCATION`], or where in the object store its bytes are.
    pub location: String,
    /// When it was stored.
    pub created_at: Timestamptz,
}

/// Stored payloads' records, and their bytes when Postgres is the backend.
#[derive(Debug, Clone)]
pub struct PayloadBlobRepository {
    pool: PgPool,
}

const BLOB_COLUMNS: &str =
    "id, organization_id, namespace, payload_key, size_bytes, location, created_at";

fn failed(what: &str, e: sqlx::Error) -> OrcherError {
    OrcherError::internal(format!("Failed to {what}: {e}"))
}

impl PayloadBlobRepository {
    /// Records kept in `pool`, the primary database.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// The complete payload `key` of `namespace` in `organization_id`.
    pub async fn find(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        key: &str,
    ) -> OrcherResult<Option<PayloadBlob>> {
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {BLOB_COLUMNS} FROM payload_blobs \
             WHERE organization_id IS NOT DISTINCT FROM $1 AND namespace = $2 \
               AND payload_key = $3 AND complete"
        )))
        .bind(organization_id)
        .bind(namespace)
        .bind(key)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| failed("find a stored payload", e))
    }

    /// Record a payload being stored, not yet complete, at `location`.
    pub async fn begin(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        key: &str,
        size: i64,
        location: &str,
    ) -> OrcherResult<Uuid> {
        let id = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO payload_blobs \
                 (id, organization_id, namespace, payload_key, size_bytes, location) \
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(id)
        .bind(organization_id)
        .bind(namespace)
        .bind(key)
        .bind(size)
        .bind(location)
        .execute(&self.pool)
        .await
        .map_err(|e| failed("record a payload being stored", e))?;
        Ok(id)
    }

    /// Store the bytes of the incomplete payload `id` that start at `offset`.
    pub async fn put_chunk(&self, id: Uuid, offset: i64, data: &[u8]) -> OrcherResult<()> {
        sqlx::query(
            "INSERT INTO payload_blob_chunks (blob_id, start_offset, data) VALUES ($1, $2, $3)",
        )
        .bind(id)
        .bind(offset)
        .bind(data)
        .execute(&self.pool)
        .await
        .map_err(|e| failed("store a payload chunk", e))?;
        Ok(())
    }

    /// Mark the payload `id` complete. `false` when the namespace already
    /// held a complete payload with its key (another upload finished first):
    /// then `id` is deleted, and the other one stands.
    pub async fn complete(&self, id: Uuid) -> OrcherResult<bool> {
        match sqlx::query("UPDATE payload_blobs SET complete = TRUE WHERE id = $1")
            .bind(id)
            .execute(&self.pool)
            .await
        {
            Ok(_) => Ok(true),
            Err(sqlx::Error::Database(e)) if e.is_unique_violation() => {
                self.delete(id).await?;
                Ok(false)
            }
            Err(e) => Err(failed("complete a stored payload", e)),
        }
    }

    /// Start the payload `id`'s grace period again: someone is about to
    /// refer to it, having stored it a second time.
    pub async fn touch(&self, id: Uuid) -> OrcherResult<()> {
        sqlx::query("UPDATE payload_blobs SET created_at = NOW() WHERE id = $1")
            .bind(id)
            .execute(&self.pool)
            .await
            .map_err(|e| failed("touch a stored payload", e))?;
        Ok(())
    }

    /// Delete the record `id` if it was still stored before `before`, so a
    /// payload stored again meanwhile ([`touch`](Self::touch)) is kept.
    /// Whether it was deleted.
    pub async fn delete_if_stored_before(
        &self,
        id: Uuid,
        before: Timestamptz,
    ) -> OrcherResult<bool> {
        let deleted = sqlx::query("DELETE FROM payload_blobs WHERE id = $1 AND created_at < $2")
            .bind(id)
            .bind(before)
            .execute(&self.pool)
            .await
            .map_err(|e| failed("delete a stored payload", e))?
            .rows_affected();
        Ok(deleted > 0)
    }

    /// Delete the record `id`, and its bytes if Postgres holds them.
    pub async fn delete(&self, id: Uuid) -> OrcherResult<()> {
        sqlx::query("DELETE FROM payload_blobs WHERE id = $1")
            .bind(id)
            .execute(&self.pool)
            .await
            .map_err(|e| failed("delete a stored payload", e))?;
        Ok(())
    }

    /// The chunks of the payload `id` that hold bytes from `offset` on, in
    /// order, as `(start_offset, data)`: at most `limit` of them.
    pub async fn chunks_from(
        &self,
        id: Uuid,
        offset: i64,
        limit: i64,
    ) -> OrcherResult<Vec<(i64, Vec<u8>)>> {
        sqlx::query_as(
            "SELECT start_offset, data FROM payload_blob_chunks \
             WHERE blob_id = $1 AND start_offset + length(data) > $2 \
             ORDER BY start_offset LIMIT $3",
        )
        .bind(id)
        .bind(offset)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| failed("read a stored payload", e))
    }

    /// Up to `limit` payloads stored before `before`, oldest first: those the
    /// collector looks at. Incomplete ones are among them, so an upload that
    /// was abandoned is collected too.
    pub async fn stored_before(
        &self,
        before: Timestamptz,
        limit: i64,
    ) -> OrcherResult<Vec<PayloadBlob>> {
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {BLOB_COLUMNS} FROM payload_blobs WHERE created_at < $1 \
             ORDER BY created_at LIMIT $2"
        )))
        .bind(before)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| failed("list stored payloads", e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn reference(key: &str) -> serde_json::Value {
        json!({"metadata": {"encoding": "orcher/external", "orcher-payload-key": key}, "data": ""})
    }

    #[test]
    fn references_are_found_wherever_they_sit() {
        let mut keys = BTreeSet::new();
        external_payload_keys(
            &json!({
                "input": reference("sha256:aa"),
                "results": [{"value": reference("sha256:bb")}, {"value": 3}],
                "as_text": reference("sha256:cc").to_string(),
            }),
            &mut keys,
        );
        assert_eq!(
            keys.into_iter().collect::<Vec<_>>(),
            ["sha256:aa", "sha256:bb", "sha256:cc"]
        );
    }

    #[test]
    fn other_envelopes_and_plain_values_hold_no_reference() {
        let mut keys = BTreeSet::new();
        external_payload_keys(
            &json!({
                "sealed": {"metadata": {"encoding": "binary/encrypted"}, "data": "3q2+7w=="},
                "text": "mentions orcher/external but is not JSON",
                "n": 1
            }),
            &mut keys,
        );
        assert!(keys.is_empty());
    }

    #[test]
    fn each_run_and_key_is_recorded_once() {
        let a = json!([reference("sha256:aa"), reference("sha256:aa")]);
        let b = json!({"x": reference("sha256:aa")});
        assert_eq!(
            run_refs([("run-1", &a), ("run-1", &b), ("run-2", &b)]),
            [
                ("run-1".to_string(), "sha256:aa".to_string()),
                ("run-2".to_string(), "sha256:aa".to_string())
            ]
        );
    }
}
