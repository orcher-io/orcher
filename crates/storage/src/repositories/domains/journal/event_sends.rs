//! Events a workflow has sent another, owed until delivered (V123).
//!
//! A send is recorded in the sender's journal and its delivery owed in
//! `event_sends`, in one transaction on the sender's database, so it is
//! either made and owed or not made at all. Delivery saves the event in the
//! target's journal once, with the send id as its identity, and then clears
//! the row, so a delivery repeated after a failure or a stopped engine saves
//! nothing twice.

use orcher_common::{error::OrcherError, OrcherResult};
use sqlx::PgPool;

use super::JournalRepository;
use crate::schema::types::journal::JournalEntry;

/// A send owed to its target, as `event_sends` holds it.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct EventSend {
    /// The sender's execution id and the send's step id: the same however
    /// often the send is repeated.
    pub send_id: String,
    /// The sender's organization, which the target is looked up in.
    pub organization_id: Option<uuid::Uuid>,
    /// The sender's namespace, which a target named by workflow id is in.
    pub namespace: String,
    /// The sender's internal workflow id: the routing UUID of its database.
    pub sender_workflow_id: String,
    /// The sender's execution id.
    pub sender_execution_id: String,
    /// The target's workflow id, as the command names it.
    pub target_workflow_id: String,
    /// The target's run id, as the command names it; empty for its latest.
    pub target_run_id: String,
    /// The event's name.
    pub event_name: String,
    /// The event's payload, as sent.
    pub payload: Vec<u8>,
}

/// A send as taken for delivery, with its place in the order sends were made.
#[derive(sqlx::FromRow)]
struct Numbered {
    seq: i64,
    #[sqlx(flatten)]
    send: EventSend,
}

/// The entry type a send is recorded as in its sender's journal.
const SEND_TYPES: &[&str] = &["ExternalEventSent"];
/// The payload key holding the send id in that entry.
pub const SEND_ID_KEY: &str = "send_id";

fn failed(what: &str, e: sqlx::Error) -> OrcherError {
    OrcherError::internal(format!("{what}: {e}"))
}

impl JournalRepository {
    /// Record `send` in its sender's journal as `entry` (an
    /// `ExternalEventSent` whose payload carries the send id) and owe its
    /// delivery, in one transaction; nothing when the journal already holds
    /// the send. A delivery left owed is first retried after `retry_after`,
    /// so the caller delivering it now does not race the sweep. Returns
    /// whether the send was new.
    pub async fn record_event_send(
        &self,
        entry: JournalEntry,
        send: &EventSend,
        retry_after: std::time::Duration,
    ) -> OrcherResult<bool> {
        let pool = self.pool_for(&send.sender_workflow_id);
        let mut tx = pool
            .begin()
            .await
            .map_err(|e| failed("begin recording a sent event", e))?;
        let recorded =
            Self::append_next_once_on(&mut tx, entry, SEND_TYPES, SEND_ID_KEY, &send.send_id)
                .await?;
        if recorded.is_none() {
            return Ok(false);
        }
        sqlx::query(
            "INSERT INTO event_sends \
               (send_id, organization_id, namespace, sender_workflow_id, sender_execution_id, \
                target_workflow_id, target_run_id, event_name, payload, next_attempt_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, \
                     NOW() + make_interval(secs => $10)) \
             ON CONFLICT (send_id) DO NOTHING",
        )
        .bind(&send.send_id)
        .bind(send.organization_id)
        .bind(&send.namespace)
        .bind(&send.sender_workflow_id)
        .bind(&send.sender_execution_id)
        .bind(&send.target_workflow_id)
        .bind(&send.target_run_id)
        .bind(&send.event_name)
        .bind(&send.payload)
        .bind(retry_after.as_secs_f64())
        .execute(&mut *tx)
        .await
        .map_err(|e| failed("owe a sent event's delivery", e))?;
        tx.commit()
            .await
            .map_err(|e| failed("commit a sent event", e))?;
        Ok(true)
    }

    /// The send `send_id` of the run `sender_workflow_id`, while its
    /// delivery is owed.
    pub async fn owed_event_send(
        &self,
        sender_workflow_id: &str,
        send_id: &str,
    ) -> OrcherResult<Option<EventSend>> {
        sqlx::query_as(
            "SELECT send_id, organization_id, namespace, sender_workflow_id, \
                    sender_execution_id, target_workflow_id, target_run_id, event_name, payload \
             FROM event_sends WHERE send_id = $1",
        )
        .bind(send_id)
        .fetch_optional(self.pool_for(sender_workflow_id))
        .await
        .map_err(|e| failed("read an owed event send", e))
    }

    /// Whether a send from the same run to the same target as `send`, made
    /// before it, is still owed: `send` waits for it, so that the target
    /// gets them in the order they were sent (V130).
    pub async fn earlier_send_owed(&self, send: &EventSend) -> OrcherResult<bool> {
        sqlx::query_scalar(
            "SELECT EXISTS ( \
               SELECT 1 FROM event_sends e, event_sends s \
               WHERE s.send_id = $1 \
                 AND e.sender_execution_id = s.sender_execution_id \
                 AND e.target_workflow_id = s.target_workflow_id \
                 AND e.target_run_id = s.target_run_id \
                 AND e.seq < s.seq)",
        )
        .bind(&send.send_id)
        .fetch_one(self.pool_for(&send.sender_workflow_id))
        .await
        .map_err(|e| failed("read whether an earlier event send is owed", e))
    }

    /// `send` waits for an earlier one: try it again after `after`, without
    /// counting the attempt that found it waiting.
    pub async fn defer_event_send(
        &self,
        send: &EventSend,
        after: std::time::Duration,
    ) -> OrcherResult<()> {
        sqlx::query(
            "UPDATE event_sends \
             SET attempts = GREATEST(attempts - 1, 0), \
                 next_attempt_at = NOW() + make_interval(secs => $2) \
             WHERE send_id = $1",
        )
        .bind(&send.send_id)
        .bind(after.as_secs_f64())
        .execute(self.pool_for(&send.sender_workflow_id))
        .await
        .map_err(|e| failed("defer an event send", e))?;
        Ok(())
    }

    /// Up to `limit` sends on `db` whose delivery is due, in the order they
    /// were made, each put back `backoff` (doubled per attempt, at most
    /// `max_backoff`) so that no other sweep takes it meanwhile.
    pub async fn take_due_event_sends(
        db: &PgPool,
        limit: i64,
        backoff: std::time::Duration,
        max_backoff: std::time::Duration,
    ) -> OrcherResult<Vec<EventSend>> {
        sqlx::query_as(
            "UPDATE event_sends s \
             SET attempts = s.attempts + 1, \
                 next_attempt_at = NOW() + make_interval(secs => \
                     LEAST($2 * power(2, LEAST(s.attempts, 20)), $3)) \
             FROM (SELECT send_id FROM event_sends \
                   WHERE next_attempt_at <= NOW() \
                   ORDER BY seq LIMIT $1 FOR UPDATE SKIP LOCKED) due \
             WHERE s.send_id = due.send_id \
             RETURNING s.seq, s.send_id, s.organization_id, s.namespace, s.sender_workflow_id, \
                       s.sender_execution_id, s.target_workflow_id, s.target_run_id, \
                       s.event_name, s.payload",
        )
        .bind(limit)
        .bind(backoff.as_secs_f64())
        .bind(max_backoff.as_secs_f64())
        .fetch_all(db)
        .await
        .map_err(|e| failed("take due event sends", e))
        .map(|mut due: Vec<Numbered>| {
            // RETURNING keeps no order; each is delivered after those made
            // before it.
            due.sort_by_key(|numbered| numbered.seq);
            due.into_iter().map(|numbered| numbered.send).collect()
        })
    }

    /// The send is delivered, or has nowhere to go: it is owed no more.
    pub async fn clear_event_send(&self, send: &EventSend) -> OrcherResult<()> {
        sqlx::query("DELETE FROM event_sends WHERE send_id = $1")
            .bind(&send.send_id)
            .execute(self.pool_for(&send.sender_workflow_id))
            .await
            .map_err(|e| failed("clear a delivered event send", e))?;
        Ok(())
    }

    /// Every database sends may be owed on.
    pub fn event_send_databases(&self) -> Vec<&PgPool> {
        self.scan_pools()
    }
}
