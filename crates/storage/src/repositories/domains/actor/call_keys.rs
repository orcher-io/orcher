//! Actor calls made with an idempotency key, and their answers (V143).
//!
//! The engine that admits a keyed call records it here first. A second call
//! with the same key finds the record: it joins the first while that runs,
//! and gets the first's answer once it has ended. Records are kept for the
//! engine's idempotency window after their call ended, then swept.

use orcher_common::{error::OrcherError, storable, OrcherResult};
use sqlx::PgPool;
use uuid::Uuid;

/// The organization of a call made on behalf of none.
const NO_ORGANIZATION: Uuid = Uuid::nil();

/// A call's idempotency key, in the place it belongs to: keys of different
/// organizations, namespaces, actors or instances never meet.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CallKey {
    /// The organization that made the call; `None` for none.
    pub organization_id: Option<Uuid>,
    /// The namespace of the actor instance.
    pub namespace: String,
    /// The actor type.
    pub actor_name: String,
    /// The actor instance's key.
    pub instance_key: String,
    /// The key the caller chose.
    pub idempotency_key: String,
}

impl CallKey {
    fn organization(&self) -> Uuid {
        self.organization_id.unwrap_or(NO_ORGANIZATION)
    }
}

/// Where a keyed call stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallKeyState {
    /// Admitted, and not ended.
    Running,
    /// Ended with an answer, which is kept.
    Answered,
    /// Ended with no answer to keep: the engine or the worker running it was
    /// lost, so whether it ran, and how far, is not known.
    Unknown,
}

impl CallKeyState {
    fn parse(state: &str) -> Self {
        match state {
            "answered" => Self::Answered,
            "unknown" => Self::Unknown,
            _ => Self::Running,
        }
    }
}

/// The response the first caller of a key got, as a repeat gets it too.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredAnswer {
    /// The response's status, an `ExecutionStatus`.
    pub status: i32,
    /// The operation's result; empty for an error.
    pub result: Vec<u8>,
    /// The error's message; empty for a result.
    pub error_message: String,
    /// The error's code; empty for a result.
    pub error_code: String,
}

/// A keyed call's record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallKeyRow {
    /// What the call asked for: see [`ActorCallKeyRepository::claim`].
    pub request_hash: Vec<u8>,
    /// The operation the call was admitted as.
    pub operation_id: String,
    /// The call's execution id, as its caller was told.
    pub execution_id: String,
    /// The engine that admitted it, by node id.
    pub admitted_by: String,
    /// Which start of that engine admitted it.
    pub admitted_start: String,
    /// Where it stands.
    pub state: CallKeyState,
    /// Its answer, once it is [`CallKeyState::Answered`].
    pub answer: Option<StoredAnswer>,
}

/// What [`ActorCallKeyRepository::claim`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Claimed {
    /// No call had the key: this one has it now, and runs.
    New,
    /// A call has the key, or had it within the window.
    Existing(Box<CallKeyRow>),
}

type Row = (
    Vec<u8>,
    String,
    String,
    String,
    String,
    String,
    Option<i32>,
    Option<Vec<u8>>,
    Option<String>,
    Option<String>,
);

fn row(
    (
        request_hash,
        operation_id,
        execution_id,
        admitted_by,
        admitted_start,
        state,
        status,
        result,
        message,
        code,
    ): Row,
) -> CallKeyRow {
    let state = CallKeyState::parse(&state);
    let answer = (state == CallKeyState::Answered).then(|| StoredAnswer {
        status: status.unwrap_or_default(),
        result: result.unwrap_or_default(),
        error_message: message.unwrap_or_default(),
        error_code: code.unwrap_or_default(),
    });
    CallKeyRow {
        request_hash,
        operation_id,
        execution_id,
        admitted_by,
        admitted_start,
        state,
        answer,
    }
}

/// How many times a claim looks again when the record it met went away
/// between its write and its read.
const CLAIM_TRIES: usize = 3;

/// Keyed actor calls, on the primary database.
#[derive(Debug, Clone)]
pub struct ActorCallKeyRepository {
    pool: PgPool,
}

impl ActorCallKeyRepository {
    /// Records on `pool`, the primary database.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Record the call `operation_id`, admitted by the start `start` of the
    /// engine `node` and asking for `request_hash`, as the one that has
    /// `key`, unless another call has it, or had it within the window. A
    /// record past its window counts as none, and is taken over; a running
    /// one never is.
    #[allow(clippy::too_many_arguments)]
    pub async fn claim(
        &self,
        key: &CallKey,
        request_hash: &[u8],
        operation_id: &str,
        execution_id: &str,
        node: &str,
        start: &str,
    ) -> OrcherResult<Claimed> {
        for _ in 0..CLAIM_TRIES {
            let taken: Option<(String,)> = sqlx::query_as(
                r#"
                INSERT INTO actor_call_keys (
                    organization_id, namespace, actor_name, instance_key, idempotency_key,
                    request_hash, operation_id, execution_id, admitted_by, admitted_start
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                ON CONFLICT (organization_id, namespace, actor_name, instance_key, idempotency_key)
                DO UPDATE SET
                    request_hash = EXCLUDED.request_hash,
                    operation_id = EXCLUDED.operation_id,
                    execution_id = EXCLUDED.execution_id,
                    admitted_by = EXCLUDED.admitted_by,
                    admitted_start = EXCLUDED.admitted_start,
                    state = 'running',
                    status = NULL,
                    result = NULL,
                    error_message = NULL,
                    error_code = NULL,
                    created_at = NOW(),
                    ended_at = NULL,
                    expires_at = NULL
                WHERE actor_call_keys.expires_at <= NOW()
                RETURNING operation_id
                "#,
            )
            .bind(key.organization())
            .bind(&key.namespace)
            .bind(&key.actor_name)
            .bind(&key.instance_key)
            .bind(&key.idempotency_key)
            .bind(request_hash)
            .bind(operation_id)
            .bind(execution_id)
            .bind(node)
            .bind(start)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| failed("record an actor call's idempotency key", e))?;
            if taken.is_some() {
                return Ok(Claimed::New);
            }
            if let Some(existing) = self.read(key).await? {
                return Ok(Claimed::Existing(Box::new(existing)));
            }
            // Released, or past its window, between the two: try again.
        }
        Err(OrcherError::internal(
            "the actor call's idempotency key changed hands while it was recorded; retry",
        ))
    }

    /// The record of `key`, unless there is none or it is past its window.
    /// A running record is never past it.
    pub async fn read(&self, key: &CallKey) -> OrcherResult<Option<CallKeyRow>> {
        let found: Option<Row> = sqlx::query_as(
            r#"
            SELECT request_hash, operation_id, execution_id, admitted_by, admitted_start,
                   state, status, result, error_message, error_code
            FROM actor_call_keys
            WHERE organization_id = $1 AND namespace = $2 AND actor_name = $3
              AND instance_key = $4 AND idempotency_key = $5
              AND (expires_at IS NULL OR expires_at > NOW())
            "#,
        )
        .bind(key.organization())
        .bind(&key.namespace)
        .bind(&key.actor_name)
        .bind(&key.instance_key)
        .bind(&key.idempotency_key)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| failed("read an actor call's idempotency key", e))?;
        Ok(found.map(row))
    }

    /// Keep `answer` as the answer of the call `operation_id`, which has
    /// `key`, for `window_secs` from now. Whether it was. A call recorded as
    /// unknown gets its answer too, as one that another engine took for lost
    /// while it ran: the answer is what happened. Text is kept as Postgres
    /// can keep it.
    pub async fn answer(
        &self,
        key: &CallKey,
        operation_id: &str,
        answer: &StoredAnswer,
        window_secs: f64,
    ) -> OrcherResult<bool> {
        let done = sqlx::query(
            r#"
            UPDATE actor_call_keys
            SET state = 'answered', status = $7, result = $8, error_message = $9,
                error_code = $10, ended_at = NOW(),
                expires_at = NOW() + make_interval(secs => $11)
            WHERE organization_id = $1 AND namespace = $2 AND actor_name = $3
              AND instance_key = $4 AND idempotency_key = $5
              AND operation_id = $6 AND state IN ('running', 'unknown')
            "#,
        )
        .bind(key.organization())
        .bind(&key.namespace)
        .bind(&key.actor_name)
        .bind(&key.instance_key)
        .bind(&key.idempotency_key)
        .bind(operation_id)
        .bind(answer.status)
        .bind(&answer.result)
        .bind(storable::text(&answer.error_message).as_ref())
        .bind(storable::text(&answer.error_code).as_ref())
        .bind(window_secs)
        .execute(&self.pool)
        .await
        .map_err(|e| failed("keep an actor call's answer", e))?;
        Ok(done.rows_affected() > 0)
    }

    /// Record that whether the call `operation_id`, which has `key` and is
    /// running, ran is not known, for `window_secs` from now. Whether it was.
    pub async fn mark_unknown(
        &self,
        key: &CallKey,
        operation_id: &str,
        window_secs: f64,
    ) -> OrcherResult<bool> {
        let done = sqlx::query(
            r#"
            UPDATE actor_call_keys
            SET state = 'unknown', ended_at = NOW(),
                expires_at = NOW() + make_interval(secs => $7)
            WHERE organization_id = $1 AND namespace = $2 AND actor_name = $3
              AND instance_key = $4 AND idempotency_key = $5
              AND operation_id = $6 AND state = 'running'
            "#,
        )
        .bind(key.organization())
        .bind(&key.namespace)
        .bind(&key.actor_name)
        .bind(&key.instance_key)
        .bind(&key.idempotency_key)
        .bind(operation_id)
        .bind(window_secs)
        .execute(&self.pool)
        .await
        .map_err(|e| failed("record an actor call's outcome as unknown", e))?;
        Ok(done.rows_affected() > 0)
    }

    /// Forget the call `operation_id`, which has `key` and is running: it
    /// never reached a worker, so a repeat may run. Whether it was.
    pub async fn release(&self, key: &CallKey, operation_id: &str) -> OrcherResult<bool> {
        let done = sqlx::query(
            r#"
            DELETE FROM actor_call_keys
            WHERE organization_id = $1 AND namespace = $2 AND actor_name = $3
              AND instance_key = $4 AND idempotency_key = $5
              AND operation_id = $6 AND state = 'running'
            "#,
        )
        .bind(key.organization())
        .bind(&key.namespace)
        .bind(&key.actor_name)
        .bind(&key.instance_key)
        .bind(&key.idempotency_key)
        .bind(operation_id)
        .execute(&self.pool)
        .await
        .map_err(|e| failed("release an actor call's idempotency key", e))?;
        Ok(done.rows_affected() > 0)
    }

    /// End as unknown each running call admitted by the engine `node` that
    /// its start `start` no longer holds: those of an earlier start of it,
    /// and those of `start` that are not in `held` and were admitted more
    /// than a moment ago, whose end could not be written. Whether they ran
    /// is not known, and nothing will answer them. Returns how many.
    pub async fn settle(
        &self,
        node: &str,
        start: &str,
        held: &[String],
        window_secs: f64,
    ) -> OrcherResult<u64> {
        let done = sqlx::query(
            r#"
            UPDATE actor_call_keys
            SET state = 'unknown', ended_at = NOW(),
                expires_at = NOW() + make_interval(secs => $4)
            WHERE admitted_by = $1 AND state = 'running'
              AND (admitted_start <> $2
                   OR (NOT (operation_id = ANY($3))
                       AND created_at < NOW() - INTERVAL '10 seconds'))
            "#,
        )
        .bind(node)
        .bind(start)
        .bind(held)
        .bind(window_secs)
        .execute(&self.pool)
        .await
        .map_err(|e| failed("end the actor calls an engine no longer holds", e))?;
        Ok(done.rows_affected())
    }

    /// Delete at most `limit` records past their window, whoever's they
    /// are, the longest past first. Returns how many.
    ///
    /// The expired records are found by walking `expires_at`'s index and
    /// stopping at `limit`, also with a plan made while the table looked
    /// empty, which would otherwise read the whole table to sort it.
    pub async fn sweep(&self, limit: i64) -> OrcherResult<u64> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| failed("sweep actor calls' idempotency keys", e))?;
        for setting in [
            "SET LOCAL enable_seqscan = off",
            "SET LOCAL enable_bitmapscan = off",
        ] {
            sqlx::query(setting)
                .execute(&mut *tx)
                .await
                .map_err(|e| failed("sweep actor calls' idempotency keys", e))?;
        }
        let done = sqlx::query(
            r#"
            DELETE FROM actor_call_keys
            WHERE ctid = ANY(ARRAY(
                SELECT ctid FROM actor_call_keys
                WHERE expires_at <= NOW()
                ORDER BY expires_at
                LIMIT $1
            ))
              AND expires_at <= NOW()
            "#,
        )
        .bind(limit)
        .execute(&mut *tx)
        .await
        .map_err(|e| failed("sweep actor calls' idempotency keys", e))?;
        tx.commit()
            .await
            .map_err(|e| failed("sweep actor calls' idempotency keys", e))?;
        Ok(done.rows_affected())
    }
}

fn failed(what: &str, e: sqlx::Error) -> OrcherError {
    OrcherError::internal(format!("could not {what}: {e}"))
}
