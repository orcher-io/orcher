//! When each worker process was last seen polling (V060).
//!
//! Every engine writes, every few seconds, the worker processes it has seen
//! polling since it last wrote — those with a poll open on it, and those whose
//! poll ended since. A process is named by the `worker_instance_id` its polls
//! carry, within the organization and namespace the polls were made for. Any
//! engine may then read the processes nobody has seen for a while and release
//! what they held. The release only takes claims still held, so reading the
//! same process again on the next sweep finds nothing more to do.

use orcher_common::types::time::Timestamptz;
use orcher_common::{error::OrcherError, OrcherResult};
use sqlx::PgPool;
use uuid::Uuid;

/// The most rows one write or one read takes.
const BATCH: usize = 1000;

/// How far back a poll counts as current: a process recorded polling within
/// this long is listed as a queue's poller. Every engine records what it sees
/// every few seconds, and a process with a poll open is recorded every time,
/// so a live poller is never older than a few seconds here.
pub const POLLERS_SEEN_WITHIN_SECS: i64 = 60;

/// A worker process an engine has seen polling.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SeenInstance {
    /// The organization its polls were made for; the nil UUID for none.
    pub organization_id: Uuid,
    /// The namespace they polled.
    pub namespace: String,
    /// The process, as its polls name it.
    pub worker_instance_id: String,
    /// The identity it last polled under, for the record only.
    pub identity: String,
    /// How long before the record it was seen, in milliseconds: 0 for a
    /// process with a poll open. Its `last_seen` is that time, never later,
    /// so that a record taken after it went does not count as a sighting.
    pub seen_ago_ms: i64,
}

/// What a poll asks a task queue for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PollKind {
    /// A workflow activation (`PollWorkflowExecution`).
    Workflow,
    /// A task attempt (`PollTaskExecution`).
    Task,
}

impl PollKind {
    /// The name stored in `task_queue_pollers.kind`, and shown.
    pub fn as_str(self) -> &'static str {
        match self {
            PollKind::Workflow => "workflow",
            PollKind::Task => "task",
        }
    }
}

/// A worker process an engine has seen polling a task queue (V103).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SeenPoller {
    /// The organization its polls were made for; the nil UUID for none.
    pub organization_id: Uuid,
    /// The namespace they polled.
    pub namespace: String,
    /// The queue they polled.
    pub task_queue: String,
    /// What they polled it for.
    pub kind: PollKind,
    /// The process, as its polls name it.
    pub worker_instance_id: String,
    /// The identity it last polled the queue under.
    pub identity: String,
}

/// A process recently seen polling a queue, as [`WorkerInstanceRepository::pollers_of`]
/// reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuePoller {
    /// What it polled the queue for: `workflow` or `task`.
    pub kind: String,
    /// The process.
    pub worker_instance_id: String,
    /// The identity it last polled under.
    pub identity: String,
    /// When an engine last recorded it polling, by the database's clock.
    pub last_seen: Timestamptz,
}

/// A worker process nobody has seen polling for longer than the lapse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LapsedInstance {
    /// The organization its polls were made for; the nil UUID for none.
    pub organization_id: Uuid,
    /// The namespace they polled.
    pub namespace: String,
    /// The process.
    pub worker_instance_id: String,
    /// When it was last seen, by the database's clock.
    pub last_seen: Timestamptz,
}

/// The engine asking, as [`WorkerInstanceRepository::not_seen_since`] needs
/// it to read which other engines a process is connected to.
#[derive(Debug, Clone, PartialEq)]
pub struct AskingEngine {
    /// Its node id, as in `cluster_members`.
    pub node_id: String,
    /// How recent an engine's heartbeat must be for it to count as running.
    pub live_within_secs: f64,
}

/// A worker process whose connections to one engine open or all close, as
/// [`WorkerInstanceRepository::record_connections`] writes it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ConnectedInstance {
    /// The organization its polls were made for; the nil UUID for none.
    pub organization_id: Uuid,
    /// The namespace they polled.
    pub namespace: String,
    /// The process.
    pub worker_instance_id: String,
}

/// Records and reads when worker processes were last seen.
#[derive(Debug, Clone)]
pub struct WorkerInstanceRepository {
    pool: PgPool,
}

impl WorkerInstanceRepository {
    /// A repository on `pool`, which must be the primary database: every
    /// engine reads and writes the same rows, whichever shards it owns.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Record that `seen` were seen polling now.
    ///
    /// Written in key order, so two engines writing overlapping sets at once
    /// take their row locks in the same order and cannot deadlock.
    pub async fn record_seen(&self, seen: &[SeenInstance]) -> OrcherResult<()> {
        let mut seen = seen.to_vec();
        seen.sort();
        seen.dedup_by(|a, b| {
            a.organization_id == b.organization_id
                && a.namespace == b.namespace
                && a.worker_instance_id == b.worker_instance_id
        });
        for chunk in seen.chunks(BATCH) {
            let organizations: Vec<Uuid> = chunk.iter().map(|s| s.organization_id).collect();
            let namespaces: Vec<&str> = chunk.iter().map(|s| s.namespace.as_str()).collect();
            let instances: Vec<&str> = chunk
                .iter()
                .map(|s| s.worker_instance_id.as_str())
                .collect();
            let identities: Vec<&str> = chunk.iter().map(|s| s.identity.as_str()).collect();
            let ago: Vec<i64> = chunk.iter().map(|s| s.seen_ago_ms.max(0)).collect();
            // Never moved back: another engine may have seen it later.
            sqlx::query(
                r#"
                INSERT INTO worker_instances
                    (organization_id, namespace, worker_instance_id, identity, last_seen)
                SELECT o, n, i, id, NOW() - make_interval(secs => ago / 1000.0)
                FROM unnest($1::uuid[], $2::text[], $3::text[], $4::text[], $5::bigint[])
                     AS s(o, n, i, id, ago)
                ON CONFLICT (organization_id, namespace, worker_instance_id) DO UPDATE
                SET last_seen = GREATEST(worker_instances.last_seen, EXCLUDED.last_seen),
                    identity = EXCLUDED.identity
                "#,
            )
            .bind(&organizations)
            .bind(&namespaces)
            .bind(&instances)
            .bind(&identities)
            .bind(&ago)
            .execute(&self.pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to record the worker processes seen: {e}"))
            })?;
        }
        Ok(())
    }

    /// Record, for the engine `node_id`, that `opened` now have a connection
    /// open to it and `closed` have none left (V140). A process in both is
    /// taken as closed. Written in key order, as [`Self::record_seen`].
    pub async fn record_connections(
        &self,
        node_id: &str,
        opened: &[ConnectedInstance],
        closed: &[ConnectedInstance],
    ) -> OrcherResult<()> {
        let mut closed = closed.to_vec();
        closed.sort();
        closed.dedup();
        let mut opened: Vec<ConnectedInstance> = opened
            .iter()
            .filter(|o| closed.binary_search(o).is_err())
            .cloned()
            .collect();
        opened.sort();
        opened.dedup();
        for chunk in closed.chunks(BATCH) {
            let (organizations, namespaces, instances) = columns(chunk);
            sqlx::query(
                r#"
                DELETE FROM worker_connections p
                USING unnest($1::uuid[], $2::text[], $3::text[]) AS c(o, n, i)
                WHERE p.organization_id = c.o
                  AND p.namespace = c.n
                  AND p.worker_instance_id = c.i
                  AND p.node_id = $4
                "#,
            )
            .bind(&organizations)
            .bind(&namespaces)
            .bind(&instances)
            .bind(node_id)
            .execute(&self.pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!(
                    "Failed to record the worker processes no longer connected here: {e}"
                ))
            })?;
        }
        for chunk in opened.chunks(BATCH) {
            let (organizations, namespaces, instances) = columns(chunk);
            sqlx::query(
                r#"
                INSERT INTO worker_connections
                    (organization_id, namespace, worker_instance_id, node_id)
                SELECT o, n, i, $4
                FROM unnest($1::uuid[], $2::text[], $3::text[]) AS c(o, n, i)
                ON CONFLICT (organization_id, namespace, worker_instance_id, node_id)
                DO NOTHING
                "#,
            )
            .bind(&organizations)
            .bind(&namespaces)
            .bind(&instances)
            .bind(node_id)
            .execute(&self.pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!(
                    "Failed to record the worker processes connected here: {e}"
                ))
            })?;
        }
        Ok(())
    }

    /// Remove every connection recorded for the engine `node_id`: it is
    /// starting, with none open yet. Returns how many.
    pub async fn clear_connections_of(&self, node_id: &str) -> OrcherResult<u64> {
        sqlx::query("DELETE FROM worker_connections WHERE node_id = $1")
            .bind(node_id)
            .execute(&self.pool)
            .await
            .map(|r| r.rows_affected())
            .map_err(|e| {
                OrcherError::internal(format!(
                    "Failed to clear this engine's recorded worker connections: {e}"
                ))
            })
    }

    /// Remove at most a batch of the connections recorded for engines with
    /// no heartbeat for `stopped_for_secs`: they stopped without removing
    /// them. Returns how many.
    pub async fn clear_connections_of_stopped_engines(
        &self,
        stopped_for_secs: f64,
    ) -> OrcherResult<u64> {
        sqlx::query(
            r#"
            DELETE FROM worker_connections
            WHERE ctid = ANY(ARRAY(
                SELECT p.ctid FROM worker_connections p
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
        .map(|r| r.rows_affected())
        .map_err(|e| {
            OrcherError::internal(format!(
                "Failed to clear the worker connections of stopped engines: {e}"
            ))
        })
    }

    /// The processes last seen more than `lapse_secs` and at most
    /// `lookback_secs` ago, most recently seen first. Anything a process last
    /// seen longer ago than that held has timed out already.
    pub async fn lapsed(
        &self,
        lapse_secs: i64,
        lookback_secs: i64,
    ) -> OrcherResult<Vec<LapsedInstance>> {
        // Judged lapsed and marked released in one statement, each row
        // judged again under its lock, so a process recorded in between is
        // neither released nor marked; see `released_since`.
        let rows: Vec<(Uuid, String, String, Timestamptz)> = sqlx::query_as(
            r#"
            UPDATE worker_instances w
            SET released_at = NOW()
            FROM (
                SELECT organization_id, namespace, worker_instance_id
                FROM worker_instances
                WHERE last_seen < NOW() - make_interval(secs => $1)
                  AND last_seen >= NOW() - make_interval(secs => $2)
                ORDER BY last_seen DESC
                LIMIT $3
            ) l
            WHERE w.organization_id = l.organization_id
              AND w.namespace = l.namespace
              AND w.worker_instance_id = l.worker_instance_id
              AND w.last_seen < NOW() - make_interval(secs => $1)
            RETURNING w.organization_id, w.namespace, w.worker_instance_id, w.last_seen
            "#,
        )
        .bind(lapse_secs as f64)
        .bind(lookback_secs as f64)
        .bind(BATCH as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            OrcherError::internal(format!("Failed to read the lapsed worker processes: {e}"))
        })?;
        Ok(rows
            .into_iter()
            .map(
                |(organization_id, namespace, worker_instance_id, last_seen)| LapsedInstance {
                    organization_id,
                    namespace,
                    worker_instance_id,
                    last_seen,
                },
            )
            .collect())
    }

    /// Of `candidates` — each a process and how many seconds ago its last
    /// connection to the asking engine closed — the ones no engine has
    /// recorded since, each with the database's time now as its last
    /// sighting. A process another engine has seen since is alive there.
    ///
    /// With `asking`, a process that another running engine records a
    /// connection open to (V140) is alive there too, however long ago that
    /// engine last wrote its sightings.
    pub async fn not_seen_since(
        &self,
        candidates: &[(Uuid, String, String, f64)],
        asking: Option<&AskingEngine>,
    ) -> OrcherResult<Vec<LapsedInstance>> {
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        let organizations: Vec<Uuid> = candidates.iter().map(|c| c.0).collect();
        let namespaces: Vec<&str> = candidates.iter().map(|c| c.1.as_str()).collect();
        let instances: Vec<&str> = candidates.iter().map(|c| c.2.as_str()).collect();
        let secs: Vec<f64> = candidates.iter().map(|c| c.3).collect();
        // Judged gone and marked released in one statement, as in `lapsed`:
        // a recorded process is judged again under its row's lock, and one
        // never recorded has nothing to mark.
        let rows: Vec<(Uuid, String, String, Timestamptz)> = sqlx::query_as(
            r#"
            WITH c AS (
                SELECT * FROM unnest($1::uuid[], $2::text[], $3::text[], $4::double precision[])
                     AS c(organization_id, namespace, instance, secs)
                WHERE $5::text IS NULL OR NOT EXISTS (
                    SELECT 1 FROM worker_connections p
                    JOIN cluster_members m ON m.node_id = p.node_id
                    WHERE p.organization_id = c.organization_id
                      AND p.namespace = c.namespace
                      AND p.worker_instance_id = c.instance
                      AND p.node_id <> $5
                      AND m.status <> 'offline'
                      AND m.heartbeat_at >= NOW() - make_interval(secs => $6)
                )
            ),
            marked AS (
                UPDATE worker_instances w
                SET released_at = NOW()
                FROM c
                WHERE w.organization_id = c.organization_id
                  AND w.namespace = c.namespace
                  AND w.worker_instance_id = c.instance
                  AND w.last_seen < NOW() - make_interval(secs => c.secs)
                RETURNING w.organization_id, w.namespace, w.worker_instance_id
            )
            SELECT organization_id, namespace, worker_instance_id, NOW() FROM marked
            UNION ALL
            SELECT c.organization_id, c.namespace, c.instance, NOW()
            FROM c
            WHERE NOT EXISTS (
                SELECT 1 FROM worker_instances w
                WHERE w.organization_id = c.organization_id
                  AND w.namespace = c.namespace
                  AND w.worker_instance_id = c.instance
            )
            "#,
        )
        .bind(&organizations)
        .bind(&namespaces)
        .bind(&instances)
        .bind(&secs)
        .bind(asking.map(|a| a.node_id.as_str()))
        .bind(asking.map_or(0.0, |a| a.live_within_secs))
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            OrcherError::internal(format!(
                "Failed to read whether disconnected worker processes were seen since: {e}"
            ))
        })?;
        Ok(rows
            .into_iter()
            .map(
                |(organization_id, namespace, worker_instance_id, last_seen)| LapsedInstance {
                    organization_id,
                    namespace,
                    worker_instance_id,
                    last_seen,
                },
            )
            .collect())
    }

    /// Record that the process `worker_instance_id` of `organization_id`
    /// (the nil UUID for none) in `namespace` opened a worker session now.
    /// Returns when, by the database's clock, in microseconds since the Unix
    /// epoch, and, when the session resumes one that opened at
    /// `resumes_opened_at` (as this returned it then), whether what the
    /// process held is still held for it: true unless its claims were
    /// released after then, or it is not known here at all (forgotten, long
    /// after its claims timed out, or never recorded).
    ///
    /// Recording first makes the answer hold: a release judges a process by
    /// when it was last seen, under the row's lock (see [`Self::lapsed`] and
    /// [`Self::not_seen_since`]), so none is judged after this record on
    /// what came before it, and one committed before it is seen here.
    pub async fn open_session(
        &self,
        organization_id: Uuid,
        namespace: &str,
        worker_instance_id: &str,
        identity: &str,
        resumes_opened_at: Option<i64>,
    ) -> OrcherResult<(i64, bool)> {
        sqlx::query_as(
            r#"
            WITH before AS (
                SELECT 1 FROM worker_instances
                WHERE organization_id = $1 AND namespace = $2 AND worker_instance_id = $3
            ),
            seen AS (
                INSERT INTO worker_instances
                    (organization_id, namespace, worker_instance_id, identity, last_seen)
                VALUES ($1, $2, $3, $4, NOW())
                ON CONFLICT (organization_id, namespace, worker_instance_id) DO UPDATE
                SET last_seen = NOW(),
                    identity = EXCLUDED.identity
                RETURNING released_at, last_seen
            )
            SELECT (EXTRACT(EPOCH FROM seen.last_seen) * 1000000)::BIGINT,
                   $5::BIGINT IS NOT NULL
                   AND EXISTS (SELECT 1 FROM before)
                   AND (seen.released_at IS NULL
                        OR seen.released_at < to_timestamp($5::BIGINT / 1000000.0))
            FROM seen
            "#,
        )
        .bind(organization_id)
        .bind(namespace)
        .bind(worker_instance_id)
        .bind(identity)
        .bind(resumes_opened_at)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| {
            OrcherError::internal(format!("Failed to record a worker session opening: {e}"))
        })
    }

    /// Record that `seen` were polling their queues now.
    ///
    /// Written in key order, as [`record_seen`](Self::record_seen) writes.
    pub async fn record_pollers(&self, seen: &[SeenPoller]) -> OrcherResult<()> {
        let mut seen = seen.to_vec();
        seen.sort();
        seen.dedup_by(|a, b| {
            a.organization_id == b.organization_id
                && a.namespace == b.namespace
                && a.task_queue == b.task_queue
                && a.kind == b.kind
                && a.worker_instance_id == b.worker_instance_id
        });
        for chunk in seen.chunks(BATCH) {
            let organizations: Vec<Uuid> = chunk.iter().map(|s| s.organization_id).collect();
            let namespaces: Vec<&str> = chunk.iter().map(|s| s.namespace.as_str()).collect();
            let queues: Vec<&str> = chunk.iter().map(|s| s.task_queue.as_str()).collect();
            let kinds: Vec<&str> = chunk.iter().map(|s| s.kind.as_str()).collect();
            let instances: Vec<&str> = chunk
                .iter()
                .map(|s| s.worker_instance_id.as_str())
                .collect();
            let identities: Vec<&str> = chunk.iter().map(|s| s.identity.as_str()).collect();
            sqlx::query(
                r#"
                INSERT INTO task_queue_pollers
                    (organization_id, namespace, task_queue, kind, worker_instance_id,
                     identity, last_seen)
                SELECT o, n, q, k, i, id, NOW()
                FROM unnest($1::uuid[], $2::text[], $3::text[], $4::text[], $5::text[],
                            $6::text[]) AS s(o, n, q, k, i, id)
                ON CONFLICT (organization_id, namespace, task_queue, kind, worker_instance_id)
                DO UPDATE SET last_seen = NOW(), identity = EXCLUDED.identity
                "#,
            )
            .bind(&organizations)
            .bind(&namespaces)
            .bind(&queues)
            .bind(&kinds)
            .bind(&instances)
            .bind(&identities)
            .execute(&self.pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to record the task queue pollers seen: {e}"))
            })?;
        }
        Ok(())
    }

    /// The processes recorded polling `task_queue` in `namespace` within the
    /// last `within_secs`, most recently seen first: for `organization_id`,
    /// or for every organization when it is `None`, as the by-queue counts of
    /// runs read.
    pub async fn pollers_of(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        task_queue: &str,
        within_secs: i64,
    ) -> OrcherResult<Vec<QueuePoller>> {
        let rows: Vec<(String, String, String, Timestamptz)> = sqlx::query_as(
            r#"
            SELECT kind, worker_instance_id, identity, last_seen
            FROM task_queue_pollers
            WHERE ($1::uuid IS NULL OR organization_id = $1)
              AND namespace = $2 AND task_queue = $3
              AND last_seen >= NOW() - make_interval(secs => $4)
            ORDER BY last_seen DESC, kind, worker_instance_id
            LIMIT $5
            "#,
        )
        .bind(organization_id)
        .bind(namespace)
        .bind(task_queue)
        .bind(within_secs as f64)
        .bind(BATCH as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            OrcherError::internal(format!("Failed to read the task queue's pollers: {e}"))
        })?;
        Ok(rows
            .into_iter()
            .map(
                |(kind, worker_instance_id, identity, last_seen)| QueuePoller {
                    kind,
                    worker_instance_id,
                    identity,
                    last_seen,
                },
            )
            .collect())
    }

    /// The processes seen polling `task_queue` in `namespace` in the last
    /// `within_secs`, as a caller of `organization_id` may be told of them:
    /// its own organization's, and those that name no organization, which
    /// serve every organization's runs. Those are the operator's, so their
    /// identity and process id are left empty. With no organization, every
    /// organization's, as [`pollers_of`](Self::pollers_of) reads them.
    pub async fn pollers_serving(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        task_queue: &str,
        within_secs: i64,
        limit: usize,
    ) -> OrcherResult<Vec<QueuePoller>> {
        let rows: Vec<(Uuid, String, String, String, Timestamptz)> = sqlx::query_as(
            r#"
            SELECT organization_id, kind, worker_instance_id, identity, last_seen
            FROM task_queue_pollers
            WHERE ($1::uuid IS NULL OR organization_id IN ($1, '00000000-0000-0000-0000-000000000000'))
              AND namespace = $2 AND task_queue = $3
              AND last_seen >= NOW() - make_interval(secs => $4)
            ORDER BY last_seen DESC, kind, worker_instance_id
            LIMIT $5
            "#,
        )
        .bind(organization_id)
        .bind(namespace)
        .bind(task_queue)
        .bind(within_secs as f64)
        .bind(limit.min(BATCH) as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            OrcherError::internal(format!("Failed to read the task queue's pollers: {e}"))
        })?;
        Ok(rows
            .into_iter()
            .map(
                |(organization, kind, worker_instance_id, identity, last_seen)| {
                    let shared = organization_id.is_some() && organization.is_nil();
                    QueuePoller {
                        kind,
                        worker_instance_id: if shared {
                            String::new()
                        } else {
                            worker_instance_id
                        },
                        identity: if shared { String::new() } else { identity },
                        last_seen,
                    }
                },
            )
            .collect())
    }

    /// When each kind of poller that serves a caller of `organization_id`
    /// (as [`pollers_serving`](Self::pollers_serving) counts them) was last
    /// recorded on `task_queue` in `namespace`, however long ago, as far as
    /// the records go: they are kept until
    /// [`forget_older_than`](Self::forget_older_than) drops them. A kind with
    /// no record is left out.
    pub async fn last_polled(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        task_queue: &str,
    ) -> OrcherResult<Vec<(String, Timestamptz)>> {
        sqlx::query_as(
            r#"
            SELECT kind, MAX(last_seen)
            FROM task_queue_pollers
            WHERE ($1::uuid IS NULL OR organization_id IN ($1, '00000000-0000-0000-0000-000000000000'))
              AND namespace = $2 AND task_queue = $3
            GROUP BY kind
            ORDER BY kind
            "#,
        )
        .bind(organization_id)
        .bind(namespace)
        .bind(task_queue)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            OrcherError::internal(format!("Failed to read when the task queue was polled: {e}"))
        })
    }

    /// Forget the processes not seen for more than `secs`, and the queues
    /// they were seen polling. By then every claim they made has timed out
    /// and been reclaimed anyway.
    pub async fn forget_older_than(&self, secs: i64) -> OrcherResult<u64> {
        let forgotten = sqlx::query(
            "DELETE FROM worker_instances WHERE last_seen < NOW() - make_interval(secs => $1)",
        )
        .bind(secs as f64)
        .execute(&self.pool)
        .await
        .map_err(|e| {
            OrcherError::internal(format!("Failed to forget old worker processes: {e}"))
        })?;
        sqlx::query(
            "DELETE FROM task_queue_pollers WHERE last_seen < NOW() - make_interval(secs => $1)",
        )
        .bind(secs as f64)
        .execute(&self.pool)
        .await
        .map_err(|e| {
            OrcherError::internal(format!("Failed to forget old task queue pollers: {e}"))
        })?;
        Ok(forgotten.rows_affected())
    }
}

/// The key columns of `processes`, for an `unnest`.
fn columns(processes: &[ConnectedInstance]) -> (Vec<Uuid>, Vec<&str>, Vec<&str>) {
    (
        processes.iter().map(|p| p.organization_id).collect(),
        processes.iter().map(|p| p.namespace.as_str()).collect(),
        processes
            .iter()
            .map(|p| p.worker_instance_id.as_str())
            .collect(),
    )
}
