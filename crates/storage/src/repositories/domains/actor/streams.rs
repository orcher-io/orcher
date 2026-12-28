//! Actor streams (V114): chunks an actor operation appends to named streams
//! of the actor instance it runs on, read by clients from an offset across
//! every operation that wrote to the instance.
//!
//! Offsets are given out per stream, from 0 and without gaps: an append locks
//! the stream's row in `actor_streams` while it stores its chunks. A chunk is
//! known for retries by the operation and attempt that wrote it and the
//! writer's sequence, so a resent append returns the offsets it got the first
//! time.
//!
//! An instance never ends, so its streams never close. Old chunks are trimmed
//! by age or count instead, under the stream's row lock, and the stream's
//! `first_offset` moves up to the lowest offset it still holds.
//!
//! Whether the writing operation still holds its instance is for the caller
//! to know: the engine that admitted it keeps that in memory.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use orcher_common::types::time::Timestamptz;
use orcher_common::{error::OrcherError, OrcherResult};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

/// The channel an append notifies, with the stream's key and a newline as
/// its payload, so a reader waiting on that stream looks again.
pub const ACTOR_STREAM_CHANNEL: &str = "orcher_actor_stream";

/// One actor instance's stream.
#[derive(Debug, Clone, Copy)]
pub struct ActorStreamName<'a> {
    /// The organization the instance belongs to, if any.
    pub organization_id: Option<Uuid>,
    /// The namespace the instance is in.
    pub namespace: &'a str,
    /// The actor type.
    pub actor_name: &'a str,
    /// The instance's key.
    pub key: &'a str,
    /// The stream's name.
    pub stream: &'a str,
}

impl ActorStreamName<'_> {
    /// The stream's key: a hash of what names it. Every field is length
    /// prefixed, so no two names share a key. The namespace is hashed only
    /// when it is not the default one, so streams kept before actors were
    /// kept apart by namespace (V118) keep their keys, in "default".
    pub fn stream_key(&self) -> String {
        let mut hash = Sha256::new();
        let organization = self
            .organization_id
            .map(|id| id.to_string())
            .unwrap_or_default();
        let mut parts = vec![
            organization.as_str(),
            self.actor_name,
            self.key,
            self.stream,
        ];
        if self.namespace != super::DEFAULT_NAMESPACE {
            // A fifth part: no name of four parts hashes the same.
            parts.push(self.namespace);
        }
        for part in parts {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part.as_bytes());
        }
        hex::encode(hash.finalize())
    }
}

/// One chunk to append.
#[derive(Debug, Clone)]
pub struct ActorStreamAppend {
    /// The stream's name.
    pub stream: String,
    /// The writer's sequence for this chunk, per attempt and stream.
    pub sequence: i64,
    /// The encoded chunk, stored as it is.
    pub payload: Vec<u8>,
}

/// The operation attempt appending.
#[derive(Debug, Clone, Copy)]
pub struct ActorStreamWriter<'a> {
    /// The organization the instance belongs to, if any.
    pub organization_id: Option<Uuid>,
    /// The namespace the instance is in.
    pub namespace: &'a str,
    /// The actor type.
    pub actor_name: &'a str,
    /// The instance's key.
    pub key: &'a str,
    /// The operation.
    pub operation_id: &'a str,
    /// Its attempt, counted from 1.
    pub attempt: i32,
}

/// One stored chunk.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ActorStreamChunk {
    /// Its offset in its stream.
    pub chunk_offset: i64,
    /// The operation that appended it.
    pub operation_id: String,
    /// That operation's attempt.
    pub attempt: i32,
    /// The encoded chunk, as appended.
    pub payload: Vec<u8>,
    /// When it was stored.
    pub appended_at: Timestamptz,
}

/// What a read found.
#[derive(Debug, Clone, Default)]
pub struct ActorStreamRead {
    /// The chunks read, in offset order.
    pub chunks: Vec<ActorStreamChunk>,
    /// The offset to read from next: one past the last chunk looked at.
    pub next_offset: i64,
    /// The lowest offset the stream still holds.
    pub first_offset: i64,
    /// Every chunk the read could return up to the stream's end was returned:
    /// the read was not cut short by its chunk or byte limit.
    pub reached_end: bool,
}

/// How many streams one trim pass looks at per query.
const TRIM_BATCH: i64 = 500;

/// Actor streams, in the primary database.
#[derive(Debug, Clone)]
pub struct ActorStreamRepository {
    pool: PgPool,
}

impl ActorStreamRepository {
    /// Streams kept in `pool`, the primary database.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// The database to follow [`ACTOR_STREAM_CHANNEL`] on.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Append `appends` to the streams of the instance `writer` runs on, in
    /// one transaction. A chunk the same operation attempt already stored
    /// under the same stream and sequence is not stored again: its first
    /// offset is returned for it.
    ///
    /// The caller has checked that the operation holds the instance, and keeps
    /// it from completing until this returns.
    pub async fn append(
        &self,
        writer: ActorStreamWriter<'_>,
        appends: &[ActorStreamAppend],
    ) -> OrcherResult<Vec<i64>> {
        if appends.is_empty() {
            return Ok(Vec::new());
        }
        let failed = |what: &str, e: sqlx::Error| {
            OrcherError::internal(format!("Failed to append to an actor stream ({what}): {e}"))
        };
        let mut tx = crate::begin(&self.pool)
            .await
            .map_err(|e| failed("begin", e))?;

        // Lock each stream's row, in key order so concurrent appends to the
        // same streams cannot deadlock. A stream is created by its first
        // chunk.
        let mut streams: BTreeMap<String, (&str, i64, i64)> = BTreeMap::new();
        for append in appends {
            let name = ActorStreamName {
                organization_id: writer.organization_id,
                namespace: writer.namespace,
                actor_name: writer.actor_name,
                key: writer.key,
                stream: &append.stream,
            };
            streams
                .entry(name.stream_key())
                .or_insert((append.stream.as_str(), 0, 0));
        }
        for (stream_key, (stream, id, next)) in streams.iter_mut() {
            let (stream_id, next_offset): (i64, i64) = sqlx::query_as(
                "INSERT INTO actor_streams \
                     (stream_key, organization_id, actor_name, actor_key, stream, namespace) \
                 VALUES ($1, $2, $3, $4, $5, $6) \
                 ON CONFLICT (stream_key) \
                 DO UPDATE SET next_offset = actor_streams.next_offset \
                 RETURNING id, next_offset",
            )
            .bind(stream_key.as_str())
            .bind(writer.organization_id)
            .bind(writer.actor_name)
            .bind(writer.key)
            .bind(*stream)
            .bind(writer.namespace)
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| failed("stream", e))?;
            *id = stream_id;
            *next = next_offset;
        }
        let by_name: HashMap<&str, &str> = streams
            .iter()
            .map(|(key, (stream, _, _))| (*stream, key.as_str()))
            .collect();
        let stream_id = |stream: &str| streams[by_name[stream]].1;

        // Chunks this attempt already stored, from an earlier try of the call.
        let ids: Vec<i64> = appends.iter().map(|a| stream_id(&a.stream)).collect();
        let sequences: Vec<i64> = appends.iter().map(|a| a.sequence).collect();
        let stored: Vec<(i64, i64, i64)> = sqlx::query_as(
            "SELECT c.stream_id, c.writer_seq, c.chunk_offset FROM actor_stream_chunks c \
             JOIN UNNEST($3::bigint[], $4::bigint[]) AS a (stream_id, seq) \
               ON c.stream_id = a.stream_id AND c.writer_seq = a.seq \
             WHERE c.operation_id = $1 AND c.attempt = $2",
        )
        .bind(writer.operation_id)
        .bind(writer.attempt)
        .bind(&ids)
        .bind(&sequences)
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| failed("earlier chunks", e))?;
        let mut known: HashMap<(i64, i64), i64> = stored
            .into_iter()
            .map(|(id, seq, offset)| ((id, seq), offset))
            .collect();

        // Give the new chunks their offsets. A chunk repeated within the call
        // is stored once, like one repeated across calls.
        let mut next: HashMap<i64, i64> = streams.values().map(|(_, id, n)| (*id, *n)).collect();
        let mut offsets = Vec::with_capacity(appends.len());
        let (mut new_ids, mut new_offsets, mut new_seqs, mut new_payloads) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for append in appends {
            let id = stream_id(&append.stream);
            if let Some(offset) = known.get(&(id, append.sequence)) {
                offsets.push(*offset);
                continue;
            }
            let slot = next
                .get_mut(&id)
                .expect("every stream appended to was locked");
            let offset = *slot;
            *slot += 1;
            known.insert((id, append.sequence), offset);
            offsets.push(offset);
            new_ids.push(id);
            new_offsets.push(offset);
            new_seqs.push(append.sequence);
            new_payloads.push(append.payload.as_slice());
        }

        if !new_offsets.is_empty() {
            sqlx::query(
                "INSERT INTO actor_stream_chunks \
                     (stream_id, chunk_offset, operation_id, attempt, writer_seq, payload) \
                 SELECT a.stream_id, a.chunk_offset, $1, $2, a.seq, a.payload \
                 FROM UNNEST($3::bigint[], $4::bigint[], $5::bigint[], $6::bytea[]) \
                     AS a (stream_id, chunk_offset, seq, payload)",
            )
            .bind(writer.operation_id)
            .bind(writer.attempt)
            .bind(&new_ids)
            .bind(&new_offsets)
            .bind(&new_seqs)
            .bind(&new_payloads)
            .execute(&mut *tx)
            .await
            .map_err(|e| failed("chunks", e))?;

            let (grown, ends): (Vec<i64>, Vec<i64>) = next.iter().map(|(i, o)| (*i, *o)).unzip();
            sqlx::query(
                "UPDATE actor_streams s SET next_offset = a.next_offset \
                 FROM UNNEST($1::bigint[], $2::bigint[]) AS a (id, next_offset) \
                 WHERE s.id = a.id AND s.next_offset < a.next_offset",
            )
            .bind(&grown)
            .bind(&ends)
            .execute(&mut *tx)
            .await
            .map_err(|e| failed("offsets", e))?;

            // Sent on commit, once per stream that grew.
            let mut grew = new_ids.clone();
            grew.sort_unstable();
            grew.dedup();
            for id in grew {
                let key = streams
                    .iter()
                    .find(|(_, (_, stream_id, _))| *stream_id == id)
                    .map(|(key, _)| key.as_str())
                    .expect("a grown stream was locked");
                sqlx::query("SELECT pg_notify($1, $2)")
                    .bind(ACTOR_STREAM_CHANNEL)
                    .bind(format!("{key}\n"))
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| failed("notify", e))?;
            }
        }

        tx.commit().await.map_err(|e| failed("commit", e))?;
        Ok(offsets)
    }

    /// Up to `max_chunks` chunks of `name` from `offset` on (or from the
    /// stream's first held chunk, if that is later), only those
    /// `operation_id` appended when it is given, stopping early once they
    /// hold `max_bytes` (at least one chunk is returned when there is one).
    /// A stream nothing was appended to reads as empty.
    pub async fn read(
        &self,
        name: ActorStreamName<'_>,
        offset: i64,
        operation_id: Option<&str>,
        max_chunks: i64,
        max_bytes: usize,
    ) -> OrcherResult<ActorStreamRead> {
        let failed =
            |e: sqlx::Error| OrcherError::internal(format!("Failed to read an actor stream: {e}"));
        // One snapshot for the stream's row and its chunks, so a trim between
        // the two cannot hide chunks the row says are held.
        let mut tx = crate::begin(&self.pool).await.map_err(failed)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(failed)?;
        let Some((stream_id, end_offset, first_offset)): Option<(i64, i64, i64)> = sqlx::query_as(
            "SELECT id, next_offset, first_offset FROM actor_streams WHERE stream_key = $1",
        )
        .bind(name.stream_key())
        .fetch_optional(&mut *tx)
        .await
        .map_err(failed)?
        else {
            return Ok(ActorStreamRead {
                next_offset: offset,
                reached_end: true,
                ..ActorStreamRead::default()
            });
        };
        let from = offset.max(first_offset);
        if from >= end_offset {
            return Ok(ActorStreamRead {
                chunks: Vec::new(),
                next_offset: from,
                first_offset,
                reached_end: true,
            });
        }

        let rows: Vec<ActorStreamChunk> = sqlx::query_as(
            "SELECT chunk_offset, operation_id, attempt, payload, appended_at \
             FROM actor_stream_chunks \
             WHERE stream_id = $1 AND chunk_offset >= $2 \
               AND ($3::text IS NULL OR operation_id = $3) \
             ORDER BY chunk_offset LIMIT $4",
        )
        .bind(stream_id)
        .bind(from)
        .bind(operation_id)
        .bind(max_chunks)
        .fetch_all(&mut *tx)
        .await
        .map_err(failed)?;
        tx.commit().await.map_err(failed)?;

        let limited = rows.len() as i64 >= max_chunks;
        let mut chunks = Vec::with_capacity(rows.len());
        let mut bytes = 0usize;
        let mut cut = false;
        for row in rows {
            bytes += row.payload.len();
            if bytes > max_bytes && !chunks.is_empty() {
                cut = true;
                break;
            }
            chunks.push(row);
        }
        let reached_end = !cut && !limited;
        // Past every chunk looked at. A read narrowed to one operation that
        // reached the end skipped the other operations' chunks up to it.
        let next_offset = if reached_end {
            end_offset
        } else {
            chunks.last().map_or(from, |c| c.chunk_offset + 1)
        };
        Ok(ActorStreamRead {
            chunks,
            next_offset,
            first_offset,
            reached_end,
        })
    }

    /// Trim every stream to its chunks appended within `keep_for` and to its
    /// last `keep_chunks` chunks, moving each trimmed stream's first offset
    /// up. Returns how many chunks went. Streams an append holds are left for
    /// the next pass.
    pub async fn trim(&self, keep_for: Duration, keep_chunks: i64) -> OrcherResult<u64> {
        let failed =
            |e: sqlx::Error| OrcherError::internal(format!("Failed to trim actor streams: {e}"));
        let keep_for_secs = keep_for.as_secs_f64();
        let mut after = 0i64;
        let mut removed = 0u64;
        loop {
            let mut tx = crate::begin(&self.pool).await.map_err(failed)?;
            // The streams of this batch, and the lowest offset each keeps:
            // the first chunk young enough, but no lower than the last
            // keep_chunks. Chunks are appended in offset order, so every
            // chunk below the first young one is old.
            let batch: Vec<(i64, i64, i64)> = sqlx::query_as(
                "SELECT s.id, s.first_offset, GREATEST( \
                     s.next_offset - $3, \
                     COALESCE(( \
                         SELECT MIN(c.chunk_offset) FROM actor_stream_chunks c \
                         WHERE c.stream_id = s.id AND c.chunk_offset >= s.first_offset \
                           AND c.appended_at >= NOW() - make_interval(secs => $2) \
                     ), s.next_offset)) \
                 FROM actor_streams s \
                 WHERE s.id > $1 \
                 ORDER BY s.id LIMIT $4 \
                 FOR UPDATE SKIP LOCKED",
            )
            .bind(after)
            .bind(keep_for_secs)
            .bind(keep_chunks)
            .bind(TRIM_BATCH)
            .fetch_all(&mut *tx)
            .await
            .map_err(failed)?;
            let Some(last) = batch.last().map(|(id, _, _)| *id) else {
                return Ok(removed);
            };
            let full = batch.len() as i64 == TRIM_BATCH;
            let (ids, firsts): (Vec<i64>, Vec<i64>) = batch
                .into_iter()
                .filter(|(_, first, keep_from)| keep_from > first)
                .map(|(id, _, keep_from)| (id, keep_from))
                .unzip();
            if !ids.is_empty() {
                removed += sqlx::query(
                    "DELETE FROM actor_stream_chunks c \
                     USING UNNEST($1::bigint[], $2::bigint[]) AS t (id, first_offset) \
                     WHERE c.stream_id = t.id AND c.chunk_offset < t.first_offset",
                )
                .bind(&ids)
                .bind(&firsts)
                .execute(&mut *tx)
                .await
                .map_err(failed)?
                .rows_affected();
                sqlx::query(
                    "UPDATE actor_streams s SET first_offset = t.first_offset \
                     FROM UNNEST($1::bigint[], $2::bigint[]) AS t (id, first_offset) \
                     WHERE s.id = t.id",
                )
                .bind(&ids)
                .bind(&firsts)
                .execute(&mut *tx)
                .await
                .map_err(failed)?;
            }
            tx.commit().await.map_err(failed)?;
            if !full {
                return Ok(removed);
            }
            after = last;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name<'a>(organization: Option<Uuid>, actor: &'a str, key: &'a str) -> ActorStreamName<'a> {
        ActorStreamName {
            organization_id: organization,
            namespace: super::super::DEFAULT_NAMESPACE,
            actor_name: actor,
            key,
            stream: "default",
        }
    }

    #[test]
    fn a_stream_key_names_one_stream_of_one_instance() {
        let org = Some(Uuid::nil());
        assert_eq!(
            name(None, "Chat", "c1").stream_key(),
            name(None, "Chat", "c1").stream_key()
        );
        assert_ne!(
            name(None, "Chat", "c1").stream_key(),
            name(org, "Chat", "c1").stream_key()
        );
        // Length prefixes keep a split in a different place from matching.
        assert_ne!(
            name(None, "Chat", "c1").stream_key(),
            name(None, "Chatc", "1").stream_key()
        );
        assert_eq!(name(None, "Chat", "c1").stream_key().len(), 64);
    }

    /// A stream of the default namespace keeps the key it had before actors
    /// were kept apart by namespace; another namespace's is a different one.
    #[test]
    fn a_stream_key_names_its_namespace_unless_default() {
        let before = {
            let mut hash = Sha256::new();
            for part in ["", "Chat", "c1", "default"] {
                hash.update((part.len() as u64).to_be_bytes());
                hash.update(part.as_bytes());
            }
            hex::encode(hash.finalize())
        };
        assert_eq!(name(None, "Chat", "c1").stream_key(), before);
        let staging = ActorStreamName {
            namespace: "staging",
            ..name(None, "Chat", "c1")
        };
        assert_ne!(staging.stream_key(), before);
    }
}
