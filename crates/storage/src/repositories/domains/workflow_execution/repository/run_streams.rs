//! Run streams (V111): chunks a running task appends to named streams of its
//! workflow run, read by clients from an offset while the run goes on.
//!
//! Offsets are given out per stream, from 0 and without gaps: an append locks
//! the stream's row in `run_streams` while it stores its chunks. A chunk is
//! known for retries by the attempt that wrote it and the writer's sequence,
//! so a resent append returns the offsets it got the first time.
//!
//! A stream is sealed once its run has ended. Sealing takes the same row lock
//! as an append and a sealed stream takes no more chunks, so a reader that
//! sealed a stream, or found it sealed, has seen every chunk it will hold.
//! The reader seals: the run ends on many paths, and none of them has to
//! know about streams.

use std::collections::{BTreeMap, HashMap};

use orcher_common::types::time::Timestamptz;
use orcher_common::{error::OrcherError, OrcherResult};
use uuid::Uuid;

use super::WorkflowExecutionRepository;

/// The channel an append or a seal notifies, with `<execution_id>\n<stream>`
/// as its payload, so a reader waiting on that stream looks again.
pub const RUN_STREAM_CHANNEL: &str = "orcher_run_stream";

/// The run statuses in which a run may still be appended to. Any other is an
/// ended run, whose streams are sealed.
const OPEN_STATUSES: &str = "('pending', 'queued', 'running', 'retrying', 'waiting')";

/// One chunk to append.
#[derive(Debug, Clone)]
pub struct StreamAppend {
    /// The stream's name.
    pub stream: String,
    /// The writer's sequence for this chunk, per attempt and stream.
    pub sequence: i64,
    /// The encoded chunk, stored as it is.
    pub payload: Vec<u8>,
}

/// The task attempt appending.
#[derive(Debug, Clone, Copy)]
pub struct StreamWriter<'a> {
    /// The task's row (`task_executions.id`).
    pub task_row_id: Uuid,
    /// The token the attempt was handed out with. An append is taken only
    /// while it is still the task's token and the task is running.
    pub task_token: &'a str,
    /// The task's id within its run.
    pub task_id: &'a str,
    /// The attempt, counted from 1.
    pub attempt: i32,
}

/// What an append did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AppendOutcome {
    /// Every chunk is stored: its offset, in the order of the appends.
    Appended(Vec<i64>),
    /// The token is no longer the running attempt's. Nothing was stored.
    AttemptNotCurrent,
    /// The run has ended, so its streams take no more chunks. Nothing was
    /// stored.
    RunEnded,
}

/// One stored chunk.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct StreamChunk {
    /// Its offset in its stream.
    pub chunk_offset: i64,
    /// The task that appended it.
    pub task_id: String,
    /// That task's attempt.
    pub attempt: i32,
    /// The encoded chunk, as appended.
    pub payload: Vec<u8>,
    /// When it was stored.
    pub appended_at: Timestamptz,
}

/// What a read found.
#[derive(Debug, Clone, Default)]
pub struct StreamRead {
    /// The chunks from the offset read, in order.
    pub chunks: Vec<StreamChunk>,
    /// The offset the stream's next chunk will get: one past its last chunk.
    pub end_offset: i64,
    /// The stream takes no more chunks.
    pub sealed: bool,
}

impl WorkflowExecutionRepository {
    /// Every database a run stream can be in: those to follow
    /// [`RUN_STREAM_CHANNEL`] on.
    pub fn run_stream_pools(&self) -> Vec<sqlx::PgPool> {
        self.scan_pools().into_iter().cloned().collect()
    }

    /// Append `appends` to the streams of the run whose row is `run_id`, as
    /// the task attempt `writer`, in one transaction. A chunk the attempt
    /// already stored under the same stream and sequence is not stored again:
    /// its first offset is returned for it.
    pub async fn append_run_stream(
        &self,
        run_id: Uuid,
        execution_id: &str,
        writer: StreamWriter<'_>,
        appends: &[StreamAppend],
    ) -> OrcherResult<AppendOutcome> {
        let failed = |what: &str, e: sqlx::Error| {
            OrcherError::internal(format!("Failed to append to a run stream ({what}): {e}"))
        };
        let mut tx = self
            .pool_for(None, run_id)
            .begin()
            .await
            .map_err(|e| failed("begin", e))?;

        // The attempt must still be the running one. Held until commit, so a
        // retry cannot start between this check and the chunks being stored.
        let current: Option<i32> = sqlx::query_scalar(
            "SELECT attempt_number FROM task_executions \
             WHERE id = $1 AND task_token = $2 AND status = 'started' FOR SHARE",
        )
        .bind(writer.task_row_id)
        .bind(writer.task_token)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| failed("task", e))?;
        if current != Some(writer.attempt) {
            return Ok(AppendOutcome::AttemptNotCurrent);
        }

        let open: Option<bool> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT status IN {OPEN_STATUSES} FROM workflow_executions WHERE execution_id = $1"
        )))
        .bind(execution_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| failed("run", e))?;
        if open != Some(true) {
            return Ok(AppendOutcome::RunEnded);
        }

        // Lock each stream's row, in name order so concurrent appends to the
        // same streams cannot deadlock. A stream is created by its first
        // chunk. A sealed stream means the run ended after the check above.
        let mut next: BTreeMap<&str, i64> = BTreeMap::new();
        for append in appends {
            next.entry(append.stream.as_str()).or_insert(0);
        }
        for (stream, offset) in next.iter_mut() {
            let (next_offset, sealed): (i64, bool) = sqlx::query_as(
                "INSERT INTO run_streams (execution_id, stream) VALUES ($1, $2) \
                 ON CONFLICT (execution_id, stream) \
                 DO UPDATE SET next_offset = run_streams.next_offset \
                 RETURNING next_offset, sealed",
            )
            .bind(execution_id)
            .bind(*stream)
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| failed("stream", e))?;
            if sealed {
                return Ok(AppendOutcome::RunEnded);
            }
            *offset = next_offset;
        }

        // Chunks this attempt already stored, from an earlier try of the call.
        let streams: Vec<&str> = appends.iter().map(|a| a.stream.as_str()).collect();
        let sequences: Vec<i64> = appends.iter().map(|a| a.sequence).collect();
        let stored: Vec<(String, i64, i64)> = sqlx::query_as(
            "SELECT c.stream, c.writer_seq, c.chunk_offset FROM run_stream_chunks c \
             JOIN UNNEST($4::text[], $5::bigint[]) AS a (stream, seq) \
               ON c.stream = a.stream AND c.writer_seq = a.seq \
             WHERE c.execution_id = $1 AND c.task_id = $2 AND c.attempt = $3",
        )
        .bind(execution_id)
        .bind(writer.task_id)
        .bind(writer.attempt)
        .bind(&streams)
        .bind(&sequences)
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| failed("earlier chunks", e))?;
        let mut known: HashMap<(String, i64), i64> = stored
            .into_iter()
            .map(|(stream, seq, offset)| ((stream, seq), offset))
            .collect();

        // Give the new chunks their offsets. A chunk repeated within the call
        // is stored once, like one repeated across calls.
        let mut offsets = Vec::with_capacity(appends.len());
        let (mut new_streams, mut new_offsets, mut new_seqs, mut new_payloads) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for append in appends {
            let key = (append.stream.clone(), append.sequence);
            if let Some(offset) = known.get(&key) {
                offsets.push(*offset);
                continue;
            }
            let slot = next
                .get_mut(append.stream.as_str())
                .expect("every stream appended to was locked");
            let offset = *slot;
            *slot += 1;
            known.insert(key, offset);
            offsets.push(offset);
            new_streams.push(append.stream.as_str());
            new_offsets.push(offset);
            new_seqs.push(append.sequence);
            new_payloads.push(append.payload.as_slice());
        }

        if !new_offsets.is_empty() {
            sqlx::query(
                "INSERT INTO run_stream_chunks \
                     (execution_id, stream, chunk_offset, task_id, attempt, writer_seq, payload) \
                 SELECT $1, a.stream, a.chunk_offset, $2, $3, a.seq, a.payload \
                 FROM UNNEST($4::text[], $5::bigint[], $6::bigint[], $7::bytea[]) \
                     AS a (stream, chunk_offset, seq, payload)",
            )
            .bind(execution_id)
            .bind(writer.task_id)
            .bind(writer.attempt)
            .bind(&new_streams)
            .bind(&new_offsets)
            .bind(&new_seqs)
            .bind(&new_payloads)
            .execute(&mut *tx)
            .await
            .map_err(|e| failed("chunks", e))?;

            let (grown, ends): (Vec<&str>, Vec<i64>) = next.iter().map(|(s, o)| (*s, *o)).unzip();
            sqlx::query(
                "UPDATE run_streams s SET next_offset = a.next_offset \
                 FROM UNNEST($2::text[], $3::bigint[]) AS a (stream, next_offset) \
                 WHERE s.execution_id = $1 AND s.stream = a.stream \
                   AND s.next_offset < a.next_offset",
            )
            .bind(execution_id)
            .bind(&grown)
            .bind(&ends)
            .execute(&mut *tx)
            .await
            .map_err(|e| failed("offsets", e))?;

            // Sent on commit, once per stream that grew.
            let mut grew: Vec<&str> = new_streams.clone();
            grew.sort_unstable();
            grew.dedup();
            for stream in grew {
                notify(&mut tx, execution_id, stream).await?;
            }
        }

        tx.commit().await.map_err(|e| failed("commit", e))?;
        Ok(AppendOutcome::Appended(offsets))
    }

    /// Seal `stream` of the ended run `execution_id`, whose row is `run_id`:
    /// it takes no more chunks. Waits for an append in progress on it to
    /// commit. Sealing a stream nothing was appended to records it, empty.
    pub async fn seal_run_stream(
        &self,
        run_id: Uuid,
        execution_id: &str,
        stream: &str,
    ) -> OrcherResult<()> {
        let failed =
            |e: sqlx::Error| OrcherError::internal(format!("Failed to seal a run stream: {e}"));
        let mut tx = self.pool_for(None, run_id).begin().await.map_err(failed)?;
        let sealed_now = sqlx::query(
            "INSERT INTO run_streams (execution_id, stream, sealed) VALUES ($1, $2, TRUE) \
             ON CONFLICT (execution_id, stream) DO UPDATE SET sealed = TRUE \
             WHERE NOT run_streams.sealed",
        )
        .bind(execution_id)
        .bind(stream)
        .execute(&mut *tx)
        .await
        .map_err(failed)?
        .rows_affected()
            > 0;
        if sealed_now {
            // Other readers waiting on the stream learn it is done.
            notify(&mut tx, execution_id, stream).await?;
        }
        tx.commit().await.map_err(failed)
    }

    /// Up to `max_chunks` chunks of `stream` of the run `execution_id`, whose
    /// row is `run_id`, from `offset` on, stopping early once they hold
    /// `max_bytes` (at least one chunk is returned when there is one).
    pub async fn read_run_stream(
        &self,
        run_id: Uuid,
        execution_id: &str,
        stream: &str,
        offset: i64,
        max_chunks: i64,
        max_bytes: usize,
    ) -> OrcherResult<StreamRead> {
        let failed =
            |e: sqlx::Error| OrcherError::internal(format!("Failed to read a run stream: {e}"));
        let pool = self.pool_for(None, run_id);

        // The stream's state before its chunks: a stream found sealed here
        // has no chunk the read below could miss.
        let Some((end_offset, sealed)): Option<(i64, bool)> = sqlx::query_as(
            "SELECT next_offset, sealed FROM run_streams WHERE execution_id = $1 AND stream = $2",
        )
        .bind(execution_id)
        .bind(stream)
        .fetch_optional(pool)
        .await
        .map_err(failed)?
        else {
            return Ok(StreamRead::default());
        };
        if offset >= end_offset {
            return Ok(StreamRead {
                chunks: Vec::new(),
                end_offset,
                sealed,
            });
        }

        let rows: Vec<StreamChunk> = sqlx::query_as(
            "SELECT chunk_offset, task_id, attempt, payload, appended_at \
             FROM run_stream_chunks \
             WHERE execution_id = $1 AND stream = $2 AND chunk_offset >= $3 \
             ORDER BY chunk_offset LIMIT $4",
        )
        .bind(execution_id)
        .bind(stream)
        .bind(offset)
        .bind(max_chunks)
        .fetch_all(pool)
        .await
        .map_err(failed)?;

        let mut chunks = Vec::with_capacity(rows.len());
        let mut bytes = 0usize;
        for row in rows {
            bytes += row.payload.len();
            if bytes > max_bytes && !chunks.is_empty() {
                break;
            }
            chunks.push(row);
        }
        // Chunks appended after the stream's row was read are kept: they are
        // stored, and the next read starts after them.
        let end_offset = chunks
            .last()
            .map_or(end_offset, |c| end_offset.max(c.chunk_offset + 1));
        Ok(StreamRead {
            chunks,
            end_offset,
            sealed,
        })
    }
}

/// Notify [`RUN_STREAM_CHANNEL`] that `stream` of `execution_id` changed, on
/// commit of `tx`.
async fn notify(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    execution_id: &str,
    stream: &str,
) -> OrcherResult<()> {
    sqlx::query("SELECT pg_notify($1, $2)")
        .bind(RUN_STREAM_CHANNEL)
        .bind(format!("{execution_id}\n{stream}"))
        .execute(&mut **tx)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to notify a run stream: {e}")))?;
    Ok(())
}
