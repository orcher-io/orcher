//! # Schedule Domain Repository
//!
//! Schedule persistence implementation using PostgreSQL backend.
//! Handles CRUD operations, schedule claiming for distributed processing,
//! and schedule-specific queries.

use async_trait::async_trait;
use jiff::SignedDuration;
use orcher_common::types::time::Timestamptz;
use orcher_common::{types::identifiers::ScheduleId, OrcherResult};
use sqlx::PgPool;
use std::sync::{Arc, OnceLock};
use tracing::{debug, error, info, warn};

use crate::sharding::pool_routing::ShardPoolResolver;

use crate::{
    repositories::base::CrudOperations,
    schema::types::{Schedule, ScheduleStatus},
    traits::{core::Repository, domain::ScheduleRepositoryTrait},
};

/// All columns for SELECT queries on the schedules table.
/// What [`ScheduleRepository::register`] found or did.
#[derive(Debug)]
pub enum Registration {
    /// No schedule had the name in its namespace; this one was created.
    Created(Schedule),
    /// The same schedule was there: the start was a repeat.
    Existing(Schedule),
    /// The same schedule was there under its earlier, derived name, and now
    /// has this one.
    Adopted(Schedule),
    /// A schedule with another definition has the name.
    Taken(Schedule),
}

/// Whether `a` and `b` fire the same runs at the same times: everything a
/// start sets, not what firing has changed since.
fn same_definition(a: &Schedule, b: &Schedule) -> bool {
    a.cron_expression == b.cron_expression
        && a.timezone == b.timezone
        && a.task_template == b.task_template
        && a.max_instances == b.max_instances
        && a.overlap_policy == b.overlap_policy
        && a.max_runs == b.max_runs
        && a.start_date.map(|t| t.timestamp()) == b.start_date.map(|t| t.timestamp())
        && a.end_date.map(|t| t.timestamp()) == b.end_date.map(|t| t.timestamp())
}

///
/// `max_runs` is an `INTEGER` column read into [`Schedule::max_runs`], an
/// `i64` as the run counts are, so it is widened here: read as it is
/// stored, no schedule with a run limit could be read at all.
const SCHEDULE_COLUMNS: &str = r#"
    id, organization_id, name, description, cron_expression, timezone, enabled,
    task_template, max_instances, overlap_policy, timeout_seconds, retry_policy,
    start_date, end_date, max_runs::bigint AS max_runs, status, next_run_at, last_run_at,
    run_count, success_count, failure_count, tags, metadata, created_at, updated_at, created_by
"#;

/// PostgreSQL implementation of ScheduleRepository
#[derive(Debug, Clone)]
pub struct ScheduleRepository {
    pool: PgPool,
    /// Where runs are, when they are spread over several databases. A
    /// schedule and its fires stay on `pool`; the runs a fire started are
    /// looked for through this.
    shard_resolver: Arc<OnceLock<Arc<dyn ShardPoolResolver>>>,
}

/// The channel a change to when schedules fire is announced on, on the
/// database schedules are kept in: a processor sleeping until the next fire
/// it knew of wakes and reads again, on whichever engine it runs.
pub const SCHEDULES_CHANGED_CHANNEL: &str = "orcher_schedules_changed";

impl ScheduleRepository {
    /// Announce that a schedule's next fire may be sooner than any processor
    /// knows: one was created, changed or resumed. A hint, sent after the
    /// change has committed and outside its transaction; a processor that
    /// misses it still reads again within its longest sleep.
    pub async fn announce_changed(&self) {
        if let Err(e) = sqlx::query("SELECT pg_notify($1, '')")
            .bind(SCHEDULES_CHANGED_CHANNEL)
            .execute(&self.pool)
            .await
        {
            warn!(error = %e, "Could not announce a schedule change");
        }
    }

    /// A listener on [`SCHEDULES_CHANGED_CHANNEL`], connected to the database
    /// schedules are kept in.
    pub async fn listen_for_changes(&self) -> sqlx::Result<sqlx::postgres::PgListener> {
        let mut listener = sqlx::postgres::PgListener::connect_with(&self.pool).await?;
        listener.listen(SCHEDULES_CHANGED_CHANNEL).await?;
        Ok(listener)
    }

    /// Create a new ScheduleRepository instance without caching
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            shard_resolver: Arc::new(OnceLock::new()),
        }
    }

    /// Say where runs are, once they are spread over several databases. Set
    /// once, at startup; a second call is ignored.
    pub fn set_shard_resolver(&self, resolver: Arc<dyn ShardPoolResolver>) {
        let _ = self.shard_resolver.set(resolver);
    }

    /// The cron expression of the schedule whose fire started the run
    /// `run_id` (its `workflow_executions.id`), if a schedule started it.
    pub async fn cron_of_run(&self, run_id: uuid::Uuid) -> OrcherResult<Option<String>> {
        sqlx::query_scalar(
            "SELECT s.cron_expression FROM schedule_executions se \
             JOIN schedules s ON s.id = se.schedule_id \
             WHERE se.workflow_execution_id = $1 \
             ORDER BY se.scheduled_at DESC LIMIT 1",
        )
        .bind(run_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to read the run's schedule: {e}"
            ))
        })
    }

    /// Every database a run can be on.
    fn run_pools(&self) -> Vec<&PgPool> {
        match self.shard_resolver.get() {
            Some(resolver) => resolver.all_pools(),
            None => vec![&self.pool],
        }
    }

    /// Get a reference to the connection pool
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    // ========================================================================
    // Schedule claiming (FOR UPDATE SKIP LOCKED)
    // ========================================================================

    /// Claim due schedules for processing using FOR UPDATE SKIP LOCKED.
    ///
    /// Atomically transitions active, enabled schedules whose `next_run_at` has
    /// passed to `processing` status. Multiple orchestrator instances can safely
    /// call this concurrently — each will claim a disjoint set of schedules.
    pub async fn claim_ready_schedules(&self, batch_size: usize) -> OrcherResult<Vec<Schedule>> {
        let rows = sqlx::query(&format!(
            r#"
            UPDATE schedules
            SET status = 'processing', updated_at = NOW()
            WHERE id IN (
                SELECT id FROM schedules
                WHERE enabled = true
                  AND status = 'active'
                  AND next_run_at IS NOT NULL
                  AND next_run_at <= NOW()
                ORDER BY next_run_at ASC
                LIMIT $1
                FOR UPDATE SKIP LOCKED
            )
            RETURNING {SCHEDULE_COLUMNS}
            "#
        ))
        .bind(batch_size as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to claim ready schedules: {}",
                e
            ))
        })?;

        // Each claimed row is read by itself, so one that cannot be read
        // holds back none of the others: it is marked failed, with the
        // reason logged, rather than left claimed with the batch.
        let mut schedules = Vec::with_capacity(rows.len());
        for row in &rows {
            match <Schedule as sqlx::FromRow<'_, sqlx::postgres::PgRow>>::from_row(row) {
                Ok(schedule) => schedules.push(schedule),
                Err(e) => {
                    let id: Option<uuid::Uuid> = sqlx::Row::try_get(row, "id").ok();
                    error!(schedule_id = ?id, error = %e, "A claimed schedule could not be read; marking it failed");
                    if let Some(id) = id {
                        if let Err(e) = sqlx::query(
                            "UPDATE schedules SET status = 'failed', updated_at = NOW() WHERE id = $1",
                        )
                        .bind(id)
                        .execute(&self.pool)
                        .await
                        {
                            warn!(schedule_id = %id, error = %e, "Could not mark an unreadable schedule failed");
                        }
                    }
                }
            }
        }

        if !schedules.is_empty() {
            debug!(count = schedules.len(), "Claimed schedules for processing");
        }

        Ok(schedules)
    }

    /// Get the earliest next_run_at across all active schedules.
    ///
    /// Used by the processor to determine how long to sleep before the next check.
    pub async fn get_next_fire_time(&self) -> OrcherResult<Option<Timestamptz>> {
        let next: Option<Timestamptz> = sqlx::query_scalar(
            r#"
            SELECT MIN(next_run_at)
            FROM schedules
            WHERE enabled = true
              AND status = 'active'
              AND next_run_at IS NOT NULL
            "#,
        )
        .fetch_one(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to get next fire time: {}",
                e
            ))
        })?;

        Ok(next)
    }

    /// Reset schedules stuck in `processing` state for longer than the threshold.
    ///
    /// This handles the case where a processor crashes after claiming a schedule
    /// but before completing it. Resets them to `active` for re-claiming.
    pub async fn reset_stuck_schedules(
        &self,
        stuck_threshold: SignedDuration,
    ) -> OrcherResult<i64> {
        let stuck_time = Timestamptz::now() - stuck_threshold;

        let result = sqlx::query(
            r#"
            UPDATE schedules
            SET status = 'active', updated_at = NOW()
            WHERE status = 'processing'
              AND updated_at < $1
            "#,
        )
        .bind(stuck_time)
        .execute(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to reset stuck schedules: {}",
                e
            ))
        })?;

        let count = result.rows_affected() as i64;
        if count > 0 {
            info!(count, "Reset stuck schedules back to active");
        }

        Ok(count)
    }

    /// Register the schedule a start with a cron expression asks for, named
    /// `entity.name` in its namespace (the run's workflow id).
    ///
    /// A schedule is never replaced here. One of that name with the same
    /// definition is the start repeated, and is answered as it is; one with
    /// another definition is [`Registration::Taken`]. Before naming a
    /// schedule after the workflow id, a start named it `legacy_name`
    /// ("{workflow_type}:{cron}") within the organisation: such a schedule in
    /// the same namespace with the same definition becomes this one, so an
    /// upgrade does not leave two copies firing.
    pub async fn register(
        &self,
        entity: Schedule,
        legacy_name: Option<&str>,
    ) -> OrcherResult<Registration> {
        let namespace = entity
            .task_template
            .get("namespace")
            .and_then(|v| v.as_str())
            .map(str::to_owned);
        // A concurrent start can take the name between the look and the
        // write; look again then.
        for _ in 0..3 {
            if let Some(found) = self
                .find_named(entity.organization_id, namespace.as_deref(), &entity.name)
                .await?
            {
                return Ok(if same_definition(&found, &entity) {
                    Registration::Existing(found)
                } else {
                    Registration::Taken(found)
                });
            }
            if let Some(legacy) = legacy_name.filter(|l| *l != entity.name) {
                if let Some(old) = self
                    .find_named(entity.organization_id, namespace.as_deref(), legacy)
                    .await?
                    .filter(|old| same_definition(old, &entity))
                {
                    match self.rename(&old, &entity.name).await? {
                        Some(adopted) => {
                            info!(schedule = %adopted.id, from = %legacy, to = %adopted.name, "Named a schedule after its workflow id");
                            self.announce_changed().await;
                            return Ok(Registration::Adopted(adopted));
                        }
                        None => continue,
                    }
                }
            }
            if let Some(created) = self.insert_unless_named(&entity).await? {
                debug!("Schedule created: name={}", created.name);
                self.announce_changed().await;
                return Ok(Registration::Created(created));
            }
        }
        Err(orcher_common::error::OrcherError::internal(format!(
            "Schedule '{}' kept changing while it was registered",
            entity.name
        )))
    }

    /// The schedule named `name` in `namespace`, of `organization_id`.
    async fn find_named(
        &self,
        organization_id: Option<uuid::Uuid>,
        namespace: Option<&str>,
        name: &str,
    ) -> OrcherResult<Option<Schedule>> {
        sqlx::query_as::<_, Schedule>(&format!(
            "SELECT {SCHEDULE_COLUMNS} FROM schedules \
             WHERE organization_id IS NOT DISTINCT FROM $1 \
               AND namespace IS NOT DISTINCT FROM $2 AND name = $3"
        ))
        .bind(organization_id)
        .bind(namespace)
        .bind(name)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!("Failed to read schedule: {e}"))
        })
    }

    /// Rename `schedule` to `name`, if it still has its name and `name` is
    /// free in its namespace; `None` otherwise.
    async fn rename(&self, schedule: &Schedule, name: &str) -> OrcherResult<Option<Schedule>> {
        let renamed = sqlx::query_as::<_, Schedule>(&format!(
            "UPDATE schedules SET name = $2, updated_at = NOW() \
             WHERE id = $1 AND name = $3 RETURNING {SCHEDULE_COLUMNS}"
        ))
        .bind(schedule.id.as_uuid())
        .bind(name)
        .bind(&schedule.name)
        .fetch_optional(&self.pool)
        .await;
        match renamed {
            Ok(renamed) => Ok(renamed),
            Err(sqlx::Error::Database(e)) if e.is_unique_violation() => Ok(None),
            Err(e) => Err(orcher_common::error::OrcherError::internal(format!(
                "Failed to rename schedule: {e}"
            ))),
        }
    }

    /// Insert `entity` unless a schedule of that name is in its namespace
    /// already; `None` then.
    async fn insert_unless_named(&self, entity: &Schedule) -> OrcherResult<Option<Schedule>> {
        let schedule = sqlx::query_as::<_, Schedule>(&format!(
            r#"
            INSERT INTO schedules (
                id, organization_id, name, description, cron_expression, timezone, enabled,
                task_template, max_instances, overlap_policy, timeout_seconds, retry_policy,
                start_date, end_date, max_runs, status, next_run_at, last_run_at,
                run_count, success_count, failure_count, tags, metadata, created_at, updated_at, created_by
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26)
            ON CONFLICT DO NOTHING
            RETURNING {SCHEDULE_COLUMNS}
            "#
        ))
        .bind(entity.id.as_uuid())
        .bind(entity.organization_id)
        .bind(&entity.name)
        .bind(&entity.description)
        .bind(&entity.cron_expression)
        .bind(&entity.timezone)
        .bind(entity.enabled)
        .bind(&entity.task_template)
        .bind(entity.max_instances)
        .bind(entity.overlap_policy)
        .bind(entity.timeout_seconds)
        .bind(&entity.retry_policy)
        .bind(entity.start_date)
        .bind(entity.end_date)
        .bind(entity.max_runs)
        .bind(entity.status)
        .bind(entity.next_run_at)
        .bind(entity.last_run_at)
        .bind(entity.run_count)
        .bind(entity.success_count)
        .bind(entity.failure_count)
        .bind(&entity.tags)
        .bind(&entity.metadata)
        .bind(entity.created_at)
        .bind(entity.updated_at)
        .bind(&entity.created_by)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to create schedule: {}",
                e
            ))
        })?;

        Ok(schedule)
    }

    /// Mark a schedule as fired: update last_run_at, next_run_at, increment run_count,
    /// and reset status back to active in a single atomic operation.
    pub async fn mark_fired(
        &self,
        schedule_id: ScheduleId,
        next_run_at: Option<Timestamptz>,
    ) -> OrcherResult<()> {
        let now = Timestamptz::now();

        let result = sqlx::query(
            r#"
            UPDATE schedules
            SET status = 'active',
                last_run_at = $1,
                next_run_at = $2,
                run_count = run_count + 1,
                updated_at = $1
            WHERE id = $3
            "#,
        )
        .bind(now)
        .bind(next_run_at)
        .bind(schedule_id.as_uuid())
        .execute(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to mark schedule as fired: {}",
                e
            ))
        })?;

        if result.rows_affected() == 0 {
            warn!(schedule_id = %schedule_id, "Schedule not found when marking as fired");
        }

        Ok(())
    }

    /// Put a claimed schedule back without firing it, due again at
    /// `next_run_at`: a tick its overlap policy skipped or held. Unlike
    /// [`Self::mark_fired`] it counts no run, so a skipped tick does not use
    /// up `max_runs`.
    pub async fn release_unfired(
        &self,
        schedule_id: ScheduleId,
        next_run_at: Option<Timestamptz>,
    ) -> OrcherResult<()> {
        sqlx::query(
            "UPDATE schedules SET status = 'active', next_run_at = $1, updated_at = NOW() \
             WHERE id = $2",
        )
        .bind(next_run_at)
        .bind(schedule_id.as_uuid())
        .execute(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to release an unfired schedule: {}",
                e
            ))
        })?;
        Ok(())
    }

    /// The runs this schedule started that are still open, by execution id:
    /// what its overlap policy is decided on.
    ///
    /// A fire links the run it started (`workflow_execution_id`). A run is
    /// open while it, or a run that carries on its workflow id after it (a
    /// retry, a reset, a fresh restart), is still live. A fire whose runs have
    /// all ended is settled here, to how the last of them ended, so the check
    /// only ever reads the fires still open rather than the schedule's whole
    /// history.
    ///
    /// The fires are kept beside the schedule, on this repository's database;
    /// with runs spread over several databases each run is on the one its id
    /// puts it on, so the runs are looked for on every one of them.
    pub async fn open_runs(&self, schedule_id: ScheduleId) -> OrcherResult<Vec<String>> {
        use crate::repositories::domains::workflow_execution::repository::STILL_LIVE;
        use std::collections::HashMap;

        let failed = |what: &str, e: sqlx::Error| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to read a schedule's open runs ({what}): {e}"
            ))
        };

        // The fires still open, by the run each started.
        let fires: Vec<(uuid::Uuid, uuid::Uuid)> = sqlx::query_as(
            "SELECT id, workflow_execution_id FROM schedule_executions \
             WHERE schedule_id = $1 AND status = 'running' AND workflow_execution_id IS NOT NULL",
        )
        .bind(schedule_id.as_uuid())
        .fetch_all(&self.pool)
        .await
        .map_err(|e| failed("fires", e))?;
        if fires.is_empty() {
            return Ok(Vec::new());
        }

        // The workflow each fire's run is under, from the database it is on.
        // A fire whose run is on none of them is neither open nor settled.
        let run_ids: Vec<uuid::Uuid> = fires.iter().map(|(_, run)| *run).collect();
        let mut identity: HashMap<uuid::Uuid, (Option<String>, String, Option<uuid::Uuid>)> =
            HashMap::new();
        for pool in self.run_pools() {
            let found: Vec<(uuid::Uuid, Option<String>, String, Option<uuid::Uuid>)> =
                sqlx::query_as(
                    "SELECT id, workflow_id, namespace, organization_id \
                     FROM workflow_executions WHERE id = ANY($1)",
                )
                .bind(&run_ids)
                .fetch_all(pool)
                .await
                .map_err(|e| failed("fired runs", e))?;
            for (id, workflow_id, namespace, organization_id) in found {
                identity.insert(id, (workflow_id, namespace, organization_id));
            }
        }
        let fired: Vec<(uuid::Uuid, uuid::Uuid)> = fires
            .into_iter()
            .filter(|(_, run)| identity.contains_key(run))
            .collect();
        if fired.is_empty() {
            return Ok(Vec::new());
        }

        // Every run of each fire, on every database: the one it started and
        // every run since under the same workflow id, in its organization and
        // namespace.
        let (mut fire_ids, mut runs, mut workflow_ids, mut namespaces, mut organizations) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for (fire, run) in &fired {
            let (workflow_id, namespace, organization_id) = &identity[run];
            fire_ids.push(*fire);
            runs.push(*run);
            workflow_ids.push(workflow_id.clone());
            namespaces.push(namespace.clone());
            organizations.push(*organization_id);
        }
        let sql = format!(
            r#"
            SELECT f.fire_id, r.id, r.execution_id, r.status::text, r.completed_at,
                   r.submitted_at, {STILL_LIVE} AS live
            FROM unnest($1::uuid[], $2::uuid[], $3::text[], $4::text[], $5::uuid[])
                AS f(fire_id, run_id, fired_workflow_id, fired_namespace, fired_organization_id)
            JOIN workflow_executions r
              ON r.id = f.run_id
              OR (r.workflow_id = f.fired_workflow_id
                  AND r.namespace = f.fired_namespace
                  AND r.organization_id IS NOT DISTINCT FROM f.fired_organization_id)
            "#
        );
        type Run = (
            uuid::Uuid,
            uuid::Uuid,
            String,
            String,
            Option<Timestamptz>,
            Timestamptz,
            bool,
        );
        let mut of_fire: HashMap<uuid::Uuid, Vec<Run>> = HashMap::new();
        for pool in self.run_pools() {
            let found: Vec<Run> = sqlx::query_as(&sql)
                .bind(&fire_ids)
                .bind(&runs)
                .bind(&workflow_ids)
                .bind(&namespaces)
                .bind(&organizations)
                .fetch_all(pool)
                .await
                .map_err(|e| failed("runs", e))?;
            for run in found {
                of_fire.entry(run.0).or_default().push(run);
            }
        }

        // The open runs, and how each fire whose runs have all ended ended:
        // as the last of them, by when it was submitted.
        let mut open: Vec<String> = Vec::new();
        let (mut settled, mut outcomes, mut ended_at) = (Vec::new(), Vec::new(), Vec::new());
        for (fire, _) in &fired {
            let fire_runs = of_fire.remove(fire).unwrap_or_default();
            if fire_runs.iter().any(|run| run.6) {
                open.extend(fire_runs.into_iter().filter(|run| run.6).map(|run| run.2));
                continue;
            }
            let Some(last) = fire_runs.into_iter().max_by_key(|run| (run.5, run.1)) else {
                continue;
            };
            let outcome = match last.3.as_str() {
                "completed" => "completed",
                "cancelled" | "terminated" => "cancelled",
                _ => "failed",
            };
            settled.push(*fire);
            outcomes.push(outcome.to_string());
            ended_at.push(last.4);
        }
        if !settled.is_empty() {
            sqlx::query(
                r#"
                WITH settled AS (
                    UPDATE schedule_executions se
                    SET status = s.outcome, completed_at = COALESCE(s.ended_at, NOW())
                    FROM unnest($1::uuid[], $2::text[], $3::timestamptz[])
                        AS s(id, outcome, ended_at)
                    WHERE se.id = s.id AND se.status = 'running'
                    RETURNING se.status
                )
                -- Count each fire once, as it settles: the guard on 'running'
                -- above keeps a fire settled twice from counting twice. A
                -- start that failed was counted when it failed.
                UPDATE schedules
                SET success_count = success_count
                        + (SELECT count(*) FROM settled WHERE status = 'completed'),
                    failure_count = failure_count
                        + (SELECT count(*) FROM settled WHERE status = 'failed')
                WHERE id = $4
                "#,
            )
            .bind(&settled)
            .bind(&outcomes)
            .bind(&ended_at)
            .bind(schedule_id.as_uuid())
            .execute(&self.pool)
            .await
            .map_err(|e| failed("settling ended fires", e))?;
        }

        open.sort();
        open.dedup();
        Ok(open)
    }

    /// Record a fire: the run it started, by its row id
    /// (`workflow_executions.id`), or none when the start failed, which ends
    /// the fire as failed.
    pub async fn insert_execution(
        &self,
        schedule_id: ScheduleId,
        execution_number: i64,
        scheduled_at: Timestamptz,
        run: Option<uuid::Uuid>,
    ) -> OrcherResult<uuid::Uuid> {
        let id = orcher_common::types::identifiers::new_record_id();

        sqlx::query(
            r#"
            INSERT INTO schedule_executions
                (id, schedule_id, workflow_execution_id, execution_number, scheduled_at,
                 started_at, completed_at, status, trigger_type)
            VALUES ($1, $2, $3, $4, $5,
                    CASE WHEN $3::uuid IS NULL THEN NULL ELSE NOW() END,
                    CASE WHEN $3::uuid IS NULL THEN NOW() END,
                    CASE WHEN $3::uuid IS NULL THEN 'failed' ELSE 'running' END,
                    'cron')
            "#,
        )
        .bind(id)
        .bind(schedule_id.as_uuid())
        .bind(run)
        .bind(execution_number)
        .bind(scheduled_at)
        .execute(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to insert schedule execution: {}",
                e
            ))
        })?;

        Ok(id)
    }
}

#[async_trait]
impl CrudOperations<Schedule, ScheduleId> for ScheduleRepository {
    async fn create(&self, entity: Schedule) -> OrcherResult<Schedule> {
        debug!("Creating schedule: id={}, name={}", entity.id, entity.name);

        let result = sqlx::query(
            r#"
            INSERT INTO schedules (id, organization_id, name, description, cron_expression, timezone, enabled,
                task_template, max_instances, overlap_policy, timeout_seconds, retry_policy,
                start_date, end_date, max_runs, status, next_run_at, last_run_at,
                run_count, success_count, failure_count, tags, metadata, created_at, updated_at, created_by)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26)
            "#,
        )
        .bind(entity.id.as_uuid())
        .bind(entity.organization_id)
        .bind(&entity.name)
        .bind(&entity.description)
        .bind(&entity.cron_expression)
        .bind(&entity.timezone)
        .bind(entity.enabled)
        .bind(&entity.task_template)
        .bind(entity.max_instances)
        .bind(entity.overlap_policy)
        .bind(entity.timeout_seconds)
        .bind(&entity.retry_policy)
        .bind(entity.start_date)
        .bind(entity.end_date)
        .bind(entity.max_runs)
        .bind(entity.status)
        .bind(entity.next_run_at)
        .bind(entity.last_run_at)
        .bind(entity.run_count)
        .bind(entity.success_count)
        .bind(entity.failure_count)
        .bind(&entity.tags)
        .bind(&entity.metadata)
        .bind(entity.created_at)
        .bind(entity.updated_at)
        .bind(&entity.created_by)
        .execute(&self.pool)
        .await
        .map_err(|e| schedule_write_error("create", &entity.name, e))?;

        if result.rows_affected() > 0 {
            debug!("Schedule created successfully: id={}", entity.id);
            Ok(entity)
        } else {
            Err(orcher_common::error::OrcherError::internal(
                "Failed to create schedule: no rows affected".to_string(),
            ))
        }
    }

    async fn find_by_id(&self, id: ScheduleId) -> OrcherResult<Option<Schedule>> {
        debug!("Finding schedule by id: {}", id);

        let schedule = sqlx::query_as::<_, Schedule>(&format!(
            "SELECT {SCHEDULE_COLUMNS} FROM schedules WHERE id = $1"
        ))
        .bind(id.as_uuid())
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to find schedule by id: {}",
                e
            ))
        })?;

        Ok(schedule)
    }

    async fn update(&self, entity: Schedule) -> OrcherResult<Schedule> {
        debug!("Updating schedule: id={}, name={}", entity.id, entity.name);

        let result = sqlx::query(
            r#"
            UPDATE schedules
            SET name = $2, description = $3, cron_expression = $4, timezone = $5, enabled = $6,
                task_template = $7, max_instances = $8, overlap_policy = $9, timeout_seconds = $10,
                retry_policy = $11, start_date = $12, end_date = $13, max_runs = $14, status = $15,
                next_run_at = $16, last_run_at = $17, run_count = $18, success_count = $19,
                failure_count = $20, tags = $21, metadata = $22, updated_at = $23, created_by = $24
            WHERE id = $1
            "#,
        )
        .bind(entity.id.as_uuid())
        .bind(&entity.name)
        .bind(&entity.description)
        .bind(&entity.cron_expression)
        .bind(&entity.timezone)
        .bind(entity.enabled)
        .bind(&entity.task_template)
        .bind(entity.max_instances)
        .bind(entity.overlap_policy)
        .bind(entity.timeout_seconds)
        .bind(&entity.retry_policy)
        .bind(entity.start_date)
        .bind(entity.end_date)
        .bind(entity.max_runs)
        .bind(entity.status)
        .bind(entity.next_run_at)
        .bind(entity.last_run_at)
        .bind(entity.run_count)
        .bind(entity.success_count)
        .bind(entity.failure_count)
        .bind(&entity.tags)
        .bind(&entity.metadata)
        .bind(Timestamptz::now())
        .bind(&entity.created_by)
        .execute(&self.pool)
        .await
        .map_err(|e| schedule_write_error("update", &entity.name, e))?;

        if result.rows_affected() > 0 {
            debug!("Schedule updated successfully: id={}", entity.id);
            Ok(entity)
        } else {
            Err(orcher_common::error::OrcherError::not_found(
                "Schedule",
                entity.id.to_string(),
            ))
        }
    }

    async fn delete(&self, id: ScheduleId) -> OrcherResult<bool> {
        debug!("Deleting schedule: id={}", id);

        let result = sqlx::query("DELETE FROM schedules WHERE id = $1")
            .bind(id.as_uuid())
            .execute(&self.pool)
            .await
            .map_err(|e| {
                orcher_common::error::OrcherError::internal(format!(
                    "Failed to delete schedule: {}",
                    e
                ))
            })?;

        Ok(result.rows_affected() > 0)
    }

    async fn exists(&self, id: ScheduleId) -> OrcherResult<bool> {
        debug!("Checking if schedule exists: id={}", id);

        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM schedules WHERE id = $1)")
                .bind(id.as_uuid())
                .fetch_one(&self.pool)
                .await
                .map_err(|e| {
                    orcher_common::error::OrcherError::internal(format!(
                        "Failed to check schedule existence: {}",
                        e
                    ))
                })?;

        Ok(exists)
    }
}

#[async_trait]
impl Repository<Schedule> for ScheduleRepository {
    type Id = ScheduleId;

    async fn create_validated(&self, entity: Schedule) -> OrcherResult<Schedule> {
        CrudOperations::create(self, entity).await
    }

    async fn find_by_id(&self, id: Self::Id) -> OrcherResult<Option<Schedule>> {
        CrudOperations::find_by_id(self, id).await
    }

    async fn update_validated(&self, entity: Schedule) -> OrcherResult<Schedule> {
        CrudOperations::update(self, entity).await
    }

    async fn delete(&self, id: Self::Id) -> OrcherResult<bool> {
        CrudOperations::delete(self, id).await
    }
}

#[async_trait]
impl ScheduleRepositoryTrait for ScheduleRepository {
    async fn find_all_schedules(&self) -> OrcherResult<Vec<Schedule>> {
        debug!("Finding all schedules");

        let schedules = sqlx::query_as::<_, Schedule>(&format!(
            "SELECT {SCHEDULE_COLUMNS} FROM schedules ORDER BY created_at DESC"
        ))
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to find all schedules: {}",
                e
            ))
        })?;

        debug!("Found {} schedules", schedules.len());
        Ok(schedules)
    }

    async fn find_by_status(&self, status: ScheduleStatus) -> OrcherResult<Vec<Schedule>> {
        debug!("Finding schedules by status: {:?}", status);

        let schedules = sqlx::query_as::<_, Schedule>(&format!(
            "SELECT {SCHEDULE_COLUMNS} FROM schedules WHERE status = $1"
        ))
        .bind(status)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to find schedules by status: {}",
                e
            ))
        })?;

        debug!(
            "Found {} schedules with status {:?}",
            schedules.len(),
            status
        );
        Ok(schedules)
    }

    async fn find_ready_to_run(&self) -> OrcherResult<Vec<Schedule>> {
        debug!("Finding schedules ready to run");

        let schedules = sqlx::query_as::<_, Schedule>(&format!(
            r#"
            SELECT {SCHEDULE_COLUMNS} FROM schedules
            WHERE enabled = true
              AND status = 'active'
              AND next_run_at IS NOT NULL
              AND next_run_at <= $1
            ORDER BY next_run_at ASC
            "#
        ))
        .bind(Timestamptz::now())
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to find ready schedules: {}",
                e
            ))
        })?;

        debug!("Found {} schedules ready to run", schedules.len());
        Ok(schedules)
    }

    async fn find_by_name_pattern(&self, pattern: &str) -> OrcherResult<Vec<Schedule>> {
        debug!("Finding schedules by name pattern: {}", pattern);

        let schedules = sqlx::query_as::<_, Schedule>(&format!(
            "SELECT {SCHEDULE_COLUMNS} FROM schedules WHERE name ILIKE $1"
        ))
        .bind(format!("%{}%", pattern))
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to find schedules by name pattern: {}",
                e
            ))
        })?;

        Ok(schedules)
    }

    async fn update_status(
        &self,
        schedule_id: ScheduleId,
        status: ScheduleStatus,
    ) -> OrcherResult<()> {
        debug!("Updating schedule {} status to {:?}", schedule_id, status);

        let result = sqlx::query("UPDATE schedules SET status = $1, updated_at = $2 WHERE id = $3")
            .bind(status)
            .bind(Timestamptz::now())
            .bind(schedule_id.as_uuid())
            .execute(&self.pool)
            .await
            .map_err(|e| {
                orcher_common::error::OrcherError::internal(format!(
                    "Failed to update schedule status: {}",
                    e
                ))
            })?;

        if result.rows_affected() > 0 {
            debug!("Schedule status updated successfully: id={}", schedule_id);
            Ok(())
        } else {
            Err(orcher_common::error::OrcherError::not_found(
                "Schedule",
                schedule_id.to_string(),
            ))
        }
    }

    async fn update_next_run(
        &self,
        schedule_id: ScheduleId,
        next_run_at: Timestamptz,
    ) -> OrcherResult<()> {
        debug!(
            "Updating schedule {} next_run_at to {}",
            schedule_id, next_run_at
        );

        let result =
            sqlx::query("UPDATE schedules SET next_run_at = $1, updated_at = $2 WHERE id = $3")
                .bind(next_run_at)
                .bind(Timestamptz::now())
                .bind(schedule_id.as_uuid())
                .execute(&self.pool)
                .await
                .map_err(|e| {
                    orcher_common::error::OrcherError::internal(format!(
                        "Failed to update schedule next_run_at: {}",
                        e
                    ))
                })?;

        if result.rows_affected() > 0 {
            Ok(())
        } else {
            Err(orcher_common::error::OrcherError::not_found(
                "Schedule",
                schedule_id.to_string(),
            ))
        }
    }

    async fn update_last_run(
        &self,
        schedule_id: ScheduleId,
        last_run_at: Timestamptz,
    ) -> OrcherResult<()> {
        debug!(
            "Updating schedule {} last_run_at to {}",
            schedule_id, last_run_at
        );

        let result =
            sqlx::query("UPDATE schedules SET last_run_at = $1, updated_at = $2 WHERE id = $3")
                .bind(last_run_at)
                .bind(Timestamptz::now())
                .bind(schedule_id.as_uuid())
                .execute(&self.pool)
                .await
                .map_err(|e| {
                    orcher_common::error::OrcherError::internal(format!(
                        "Failed to update schedule last_run_at: {}",
                        e
                    ))
                })?;

        if result.rows_affected() > 0 {
            Ok(())
        } else {
            Err(orcher_common::error::OrcherError::not_found(
                "Schedule",
                schedule_id.to_string(),
            ))
        }
    }

    async fn increment_run_count(&self, schedule_id: ScheduleId) -> OrcherResult<()> {
        debug!("Incrementing run count for schedule: {}", schedule_id);

        let result = sqlx::query(
            "UPDATE schedules SET run_count = run_count + 1, updated_at = $1 WHERE id = $2",
        )
        .bind(Timestamptz::now())
        .bind(schedule_id.as_uuid())
        .execute(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to increment run count: {}",
                e
            ))
        })?;

        if result.rows_affected() > 0 {
            Ok(())
        } else {
            Err(orcher_common::error::OrcherError::not_found(
                "Schedule",
                schedule_id.to_string(),
            ))
        }
    }

    async fn increment_success_count(&self, schedule_id: ScheduleId) -> OrcherResult<()> {
        debug!("Incrementing success count for schedule: {}", schedule_id);

        let result = sqlx::query(
            "UPDATE schedules SET success_count = success_count + 1, updated_at = $1 WHERE id = $2",
        )
        .bind(Timestamptz::now())
        .bind(schedule_id.as_uuid())
        .execute(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to increment success count: {}",
                e
            ))
        })?;

        if result.rows_affected() > 0 {
            Ok(())
        } else {
            Err(orcher_common::error::OrcherError::not_found(
                "Schedule",
                schedule_id.to_string(),
            ))
        }
    }

    async fn increment_failure_count(&self, schedule_id: ScheduleId) -> OrcherResult<()> {
        debug!("Incrementing failure count for schedule: {}", schedule_id);

        let result = sqlx::query(
            "UPDATE schedules SET failure_count = failure_count + 1, updated_at = $1 WHERE id = $2",
        )
        .bind(Timestamptz::now())
        .bind(schedule_id.as_uuid())
        .execute(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to increment failure count: {}",
                e
            ))
        })?;

        if result.rows_affected() > 0 {
            Ok(())
        } else {
            Err(orcher_common::error::OrcherError::not_found(
                "Schedule",
                schedule_id.to_string(),
            ))
        }
    }

    async fn enable_schedule(&self, schedule_id: ScheduleId) -> OrcherResult<()> {
        debug!("Enabling schedule: {}", schedule_id);

        let result =
            sqlx::query("UPDATE schedules SET enabled = true, updated_at = $1 WHERE id = $2")
                .bind(Timestamptz::now())
                .bind(schedule_id.as_uuid())
                .execute(&self.pool)
                .await
                .map_err(|e| {
                    orcher_common::error::OrcherError::internal(format!(
                        "Failed to enable schedule: {}",
                        e
                    ))
                })?;

        if result.rows_affected() > 0 {
            Ok(())
        } else {
            Err(orcher_common::error::OrcherError::not_found(
                "Schedule",
                schedule_id.to_string(),
            ))
        }
    }

    async fn disable_schedule(&self, schedule_id: ScheduleId) -> OrcherResult<()> {
        debug!("Disabling schedule: {}", schedule_id);

        let result =
            sqlx::query("UPDATE schedules SET enabled = false, updated_at = $1 WHERE id = $2")
                .bind(Timestamptz::now())
                .bind(schedule_id.as_uuid())
                .execute(&self.pool)
                .await
                .map_err(|e| {
                    orcher_common::error::OrcherError::internal(format!(
                        "Failed to disable schedule: {}",
                        e
                    ))
                })?;

        if result.rows_affected() > 0 {
            Ok(())
        } else {
            Err(orcher_common::error::OrcherError::not_found(
                "Schedule",
                schedule_id.to_string(),
            ))
        }
    }

    async fn find_by_tag(&self, tag: &str) -> OrcherResult<Vec<Schedule>> {
        let schedules = sqlx::query_as::<_, Schedule>(&format!(
            "SELECT {SCHEDULE_COLUMNS} FROM schedules WHERE $1 = ANY(tags)"
        ))
        .bind(tag)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to find schedules by tag: {}",
                e
            ))
        })?;

        Ok(schedules)
    }

    async fn find_by_cron_expression(&self, cron_expression: &str) -> OrcherResult<Vec<Schedule>> {
        let schedules = sqlx::query_as::<_, Schedule>(&format!(
            "SELECT {SCHEDULE_COLUMNS} FROM schedules WHERE cron_expression = $1"
        ))
        .bind(cron_expression)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to find schedules by cron expression: {}",
                e
            ))
        })?;

        Ok(schedules)
    }

    async fn find_by_creator(&self, created_by: &str) -> OrcherResult<Vec<Schedule>> {
        let schedules = sqlx::query_as::<_, Schedule>(&format!(
            "SELECT {SCHEDULE_COLUMNS} FROM schedules WHERE created_by = $1"
        ))
        .bind(created_by)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to find schedules by creator: {}",
                e
            ))
        })?;

        Ok(schedules)
    }

    async fn find_completed_schedules(&self) -> OrcherResult<Vec<Schedule>> {
        let schedules = sqlx::query_as::<_, Schedule>(&format!(
            "SELECT {SCHEDULE_COLUMNS} FROM schedules WHERE status = 'completed'"
        ))
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to find completed schedules: {}",
                e
            ))
        })?;

        Ok(schedules)
    }

    async fn find_schedules_to_complete(&self) -> OrcherResult<Vec<Schedule>> {
        let schedules = sqlx::query_as::<_, Schedule>(&format!(
            r#"
            SELECT {SCHEDULE_COLUMNS} FROM schedules
            WHERE status = 'active'
              AND (
                (max_runs IS NOT NULL AND run_count >= max_runs)
                OR (end_date IS NOT NULL AND end_date <= NOW())
              )
            "#
        ))
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to find schedules to complete: {}",
                e
            ))
        })?;

        Ok(schedules)
    }

    async fn count_by_status(&self, status: ScheduleStatus) -> OrcherResult<u64> {
        debug!("Counting schedules by status: {:?}", status);

        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM schedules WHERE status = $1")
            .bind(status)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| {
                orcher_common::error::OrcherError::internal(format!(
                    "Failed to count schedules: {}",
                    e
                ))
            })?;

        Ok(count as u64)
    }

    async fn find_by_timezone(&self, timezone: &str) -> OrcherResult<Vec<Schedule>> {
        let schedules = sqlx::query_as::<_, Schedule>(&format!(
            "SELECT {SCHEDULE_COLUMNS} FROM schedules WHERE timezone = $1"
        ))
        .bind(timezone)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to find schedules by timezone: {}",
                e
            ))
        })?;

        Ok(schedules)
    }

    async fn update_statistics(
        &self,
        schedule_id: ScheduleId,
        run_count: i64,
        success_count: i64,
        failure_count: i64,
    ) -> OrcherResult<()> {
        debug!("Updating statistics for schedule: {}", schedule_id);

        let result = sqlx::query(
            r#"
            UPDATE schedules
            SET run_count = $1, success_count = $2, failure_count = $3, updated_at = $4
            WHERE id = $5
            "#,
        )
        .bind(run_count)
        .bind(success_count)
        .bind(failure_count)
        .bind(Timestamptz::now())
        .bind(schedule_id.as_uuid())
        .execute(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to update schedule statistics: {}",
                e
            ))
        })?;

        if result.rows_affected() > 0 {
            Ok(())
        } else {
            Err(orcher_common::error::OrcherError::not_found(
                "Schedule",
                schedule_id.to_string(),
            ))
        }
    }

    async fn find_active_schedules(&self) -> OrcherResult<Vec<Schedule>> {
        debug!("Finding active schedules");

        let schedules = sqlx::query_as::<_, Schedule>(&format!(
            "SELECT {SCHEDULE_COLUMNS} FROM schedules WHERE enabled = true AND status = 'active'"
        ))
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            orcher_common::error::OrcherError::internal(format!(
                "Failed to find active schedules: {}",
                e
            ))
        })?;

        debug!("Found {} active schedules", schedules.len());
        Ok(schedules)
    }
}

#[cfg(test)]
mod tenancy_tests {
    use super::*;
    use sqlx::postgres::PgPoolOptions;
    use uuid::Uuid;

    async fn repo() -> ScheduleRepository {
        let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
            "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
        });
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await
            .expect("a database to test against");
        ScheduleRepository::new(pool)
    }

    /// Schedules carry a foreign key to `organizations`, so a tenant in a test
    /// has to be a real row rather than a loose uuid.
    async fn an_organisation(repo: &ScheduleRepository) -> Uuid {
        let id = Uuid::new_v4();
        let slug = format!("tenancy-{}", &id.to_string()[..8]);
        // An organisation needs an owner, and an owner is a user.
        let owner = Uuid::new_v4();
        sqlx::query("INSERT INTO users (id, email, password_hash) VALUES ($1, $2, 'x')")
            .bind(owner)
            .bind(format!("{slug}@example.test"))
            .execute(repo.pool())
            .await
            .expect("create a user");
        sqlx::query(
            "INSERT INTO organizations (id, name, display_name, slug, owner_id) \
             VALUES ($1, $2, $2, $3, $4)",
        )
        .bind(id)
        .bind(&slug)
        .bind(&slug)
        .bind(owner)
        .execute(repo.pool())
        .await
        .expect("create an organisation");
        id
    }

    fn a_schedule(name: &str, owner: Uuid, cron: &str) -> Schedule {
        in_namespace(name, owner, "default", cron, "A")
    }

    fn in_namespace(name: &str, owner: Uuid, namespace: &str, cron: &str, input: &str) -> Schedule {
        let mut schedule = Schedule::new(
            name.to_string(),
            cron.to_string(),
            "UTC".to_string(),
            serde_json::json!({ "workflow_type": "reconcile", "namespace": namespace, "input": input }),
        );
        schedule.organization_id = Some(owner);
        schedule
    }

    async fn created(
        repo: &ScheduleRepository,
        schedule: Schedule,
        legacy: Option<&str>,
    ) -> Schedule {
        match repo.register(schedule, legacy).await.expect("register") {
            Registration::Created(s) => s,
            other => panic!("expected a new schedule, got {other:?}"),
        }
    }

    /// Two organisations may hold the same name, each its own schedule.
    #[tokio::test]
    #[ignore]
    async fn two_organisations_can_hold_the_same_schedule_name() {
        let repo = repo().await;
        let name = format!("reconcile-{}", Uuid::new_v4());
        let mine = an_organisation(&repo).await;
        let theirs = an_organisation(&repo).await;

        let ours = created(&repo, a_schedule(&name, mine, "0 * * * *"), None).await;
        let other = created(&repo, a_schedule(&name, theirs, "*/5 * * * *"), None).await;
        assert_ne!(ours.id, other.id, "each organisation gets its own row");
    }

    /// The same workflow id in two namespaces is two schedules, as it is two
    /// runs; neither replaces the other.
    #[tokio::test]
    #[ignore]
    async fn the_same_name_in_two_namespaces_is_two_schedules() {
        let repo = repo().await;
        let name = format!("w-{}", Uuid::new_v4());
        let mine = an_organisation(&repo).await;

        let prod = created(
            &repo,
            in_namespace(&name, mine, "prod", "0 9 * * *", "A"),
            None,
        )
        .await;
        let dev = created(
            &repo,
            in_namespace(&name, mine, "dev", "0 9 * * *", "B"),
            None,
        )
        .await;
        assert_ne!(prod.id, dev.id);
        let reread = CrudOperations::find_by_id(&repo, prod.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reread.task_template["input"], "A");
        assert_eq!(reread.task_template["namespace"], "prod");
    }

    /// A start repeated is answered with its schedule; one that differs is
    /// refused, and the schedule is left as it was.
    #[tokio::test]
    #[ignore]
    async fn a_repeat_finds_its_schedule_and_a_different_one_is_refused() {
        let repo = repo().await;
        let name = format!("w-{}", Uuid::new_v4());
        let mine = an_organisation(&repo).await;

        let first = created(&repo, a_schedule(&name, mine, "0 * * * *"), None).await;
        match repo
            .register(a_schedule(&name, mine, "0 * * * *"), None)
            .await
            .unwrap()
        {
            Registration::Existing(s) => assert_eq!(s.id, first.id),
            other => panic!("a repeat is the same schedule, got {other:?}"),
        }
        match repo
            .register(a_schedule(&name, mine, "*/5 * * * *"), None)
            .await
            .unwrap()
        {
            Registration::Taken(s) => assert_eq!(s.id, first.id),
            other => panic!("another cron is refused, got {other:?}"),
        }
        let mut other_input = a_schedule(&name, mine, "0 * * * *");
        other_input.task_template["input"] = serde_json::json!("B");
        assert!(matches!(
            repo.register(other_input, None).await.unwrap(),
            Registration::Taken(_)
        ));
        let reread = CrudOperations::find_by_id(&repo, first.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reread.cron_expression, "0 * * * *");
        assert_eq!(reread.task_template["input"], "A");
    }

    /// A schedule made before schedules were named after the workflow id is
    /// taken over by the first start with the same definition in its
    /// namespace, not doubled; one that differs is left alone.
    #[tokio::test]
    #[ignore]
    async fn a_schedule_under_its_old_name_is_taken_over_not_doubled() {
        let repo = repo().await;
        let mine = an_organisation(&repo).await;
        let legacy = format!("reconcile-{}:0 9 * * *", Uuid::new_v4());
        let old = created(
            &repo,
            in_namespace(&legacy, mine, "prod", "0 9 * * *", "A"),
            None,
        )
        .await;

        // Another namespace's start does not take it.
        let elsewhere = format!("w-{}", Uuid::new_v4());
        created(
            &repo,
            in_namespace(&elsewhere, mine, "dev", "0 9 * * *", "A"),
            Some(&legacy),
        )
        .await;

        // Nor one with other input.
        let other = format!("w-{}", Uuid::new_v4());
        created(
            &repo,
            in_namespace(&other, mine, "prod", "0 9 * * *", "B"),
            Some(&legacy),
        )
        .await;

        let id = format!("w-{}", Uuid::new_v4());
        match repo
            .register(
                in_namespace(&id, mine, "prod", "0 9 * * *", "A"),
                Some(&legacy),
            )
            .await
            .unwrap()
        {
            Registration::Adopted(s) => {
                assert_eq!(s.id, old.id, "the same schedule");
                assert_eq!(s.name, id, "now named after the workflow id");
            }
            other => panic!("expected the old schedule taken over, got {other:?}"),
        }
        // And found by that name from then on.
        assert!(matches!(
            repo.register(
                in_namespace(&id, mine, "prod", "0 9 * * *", "A"),
                Some(&legacy)
            )
            .await
            .unwrap(),
            Registration::Existing(_)
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_schedule_repository_creation() {
        fn _assert_send_sync<T: Send + Sync>() {}
        _assert_send_sync::<ScheduleRepository>();
    }

    #[test]
    fn test_schedule_repository_debug() {
        fn _assert_debug<T: std::fmt::Debug>() {}
        _assert_debug::<ScheduleRepository>();
    }

    #[test]
    fn test_schedule_repository_trait_impl() {
        fn _assert_crud<T: CrudOperations<Schedule, ScheduleId>>() {}
        _assert_crud::<ScheduleRepository>();
    }

    #[test]
    fn test_schedule_repository_repository_trait() {
        fn _assert_repository<T: Repository<Schedule>>() {}
        _assert_repository::<ScheduleRepository>();
    }
}

/// A failed schedule write, as the caller can act on it: the name already
/// taken in the organization is a conflict, anything else an internal error.
fn schedule_write_error(
    verb: &str,
    name: &str,
    error: sqlx::Error,
) -> orcher_common::error::OrcherError {
    match &error {
        sqlx::Error::Database(e) if e.is_unique_violation() => {
            orcher_common::error::OrcherError::conflict(format!(
                "A schedule named '{name}' already exists"
            ))
        }
        _ => orcher_common::error::OrcherError::internal(format!(
            "Failed to {verb} schedule: {error}"
        )),
    }
}
