//! Data retention and cleanup job.

use jiff::SignedDuration;
use orcher_common::types::time::Timestamptz;
use orcher_storage::repositories::domains::workflow_execution::STILL_LIVE;
use orcher_storage::schema::types::Namespace;

/// SQL list: every status a run ends in, as V003's check names them. Named,
/// rather than everything `STILL_LIVE` leaves out, so the delete reads only
/// ended runs through the status index.
/// SQL: the days the run `{alias}` is kept once it has ended: its
/// namespace's own period where one is set (V120), otherwise `{default}`, a
/// bind parameter holding the engine's. A stored period is read as at most
/// [`Namespace::MAX_RETENTION_DAYS`], so no value can push the cutoff out of
/// Postgres' range and fail the delete for every namespace.
fn retention_days_of(alias: &str, default: &str) -> String {
    let max = Namespace::MAX_RETENTION_DAYS;
    format!(
        "COALESCE((SELECT LEAST(n.retention_period_days, {max}) FROM namespaces n \
                   WHERE n.retention_applies AND n.name = {alias}.namespace \
                     AND n.organization_id IS NOT DISTINCT FROM {alias}.organization_id \
                   ORDER BY n.deleted_at IS NULL DESC LIMIT 1), {default})"
    )
}

/// SQL: the longest of `{default}` and every period a namespace of the
/// organization `{org}` sets, in days, read as at most
/// [`Namespace::MAX_RETENTION_DAYS`].
fn longest_retention_days(default: &str, org: &str) -> String {
    let max = Namespace::MAX_RETENTION_DAYS;
    format!(
        "GREATEST({default}, COALESCE((SELECT LEAST(MAX(n.retention_period_days), {max}) \
                                       FROM namespaces n WHERE n.retention_applies \
                                         AND n.organization_id IS NOT DISTINCT FROM {org}), \
                                      {default}))"
    )
}

/// SQL: the shortest of `{default}` and every period a namespace sets, in
/// days: no run is deleted younger than it, so it bounds what the index on
/// `completed_at` or `created_at` is read for.
fn shortest_retention_days(default: &str) -> String {
    format!(
        "LEAST({default}, COALESCE((SELECT MIN(retention_period_days) FROM namespaces \
                                    WHERE retention_applies), {default}))"
    )
}

const ENDED_RUN_STATUSES: &str = "('completed', 'failed', 'cancelled', 'terminated', 'timed_out', \
     'restarted_fresh', 'reset')";
use sqlx::PgPool;
use std::time::Instant;
use tracing::{info, warn};
use uuid::Uuid;

use crate::jobs::RetentionDays;

/// Metric names this job emits. See the module docs in `jobs/mod.rs` for why
/// these are constants rather than string literals at the call site.
pub(super) const METRIC_RUNS: &str = "jobs_data_retention_runs_total";
pub(super) const METRIC_DURATION: &str = "jobs_data_retention_duration_seconds";
pub(super) const METRIC_ROWS_DELETED: &str = "jobs_data_retention_rows_deleted_total";
pub(super) const METRIC_ERRORS: &str = "jobs_data_retention_errors_total";

/// Run data retention cleanup
///
/// Deletes old data from various tables based on the configured retention periods.
/// Each cleanup operation is independent - if one fails, others will still run.
///
/// # Arguments
///
/// * `pool` - Database connection pool
/// * `config` - Retention periods for different data types
///
/// # Returns
///
/// `Ok(())` on success, or an error if any critical cleanup fails
///
/// # Example
///
/// ```rust,ignore
/// use orcher_core::jobs::data_retention;
///
/// let config = RetentionDays::default();
/// data_retention::run(&pool, &config).await?;
/// ```
pub async fn run(pool: &PgPool, config: &RetentionDays) -> Result<(), Box<dyn std::error::Error>> {
    run_on(pool, pool, config).await
}

/// [`run`] on `pool`, one of the engine's databases, deleting the step rows
/// (`execution_log`) of the runs it deletes there from `step_rows` as well:
/// the database step rows are kept on, the primary, which with more than one
/// database is not where most runs are.
pub async fn run_on(
    pool: &PgPool,
    step_rows: &PgPool,
    config: &RetentionDays,
) -> Result<(), Box<dyn std::error::Error>> {
    let start = Instant::now();

    info!("Starting data retention cleanup");

    let mut total_deleted = 0;
    let mut errors = Vec::new();

    // Clean up old workflow executions
    match cleanup_workflow_executions(pool, config.workflow_executions).await {
        Ok((deleted, runs)) => {
            total_deleted += deleted;
            match delete_step_rows_of(pool, step_rows, &runs).await {
                Ok(rows) => total_deleted += rows,
                Err(e) => {
                    // The sweep finds them later.
                    warn!("Failed to delete the step rows of deleted runs: {}", e);
                    errors.push(("execution_log", e.to_string()));
                }
            }
        }
        Err(e) => {
            warn!("Failed to cleanup workflow executions: {}", e);
            errors.push(("workflow_executions", e.to_string()));
        }
    }

    // Clean up old execution logs
    match cleanup_execution_logs(pool, config.execution_logs).await {
        Ok(deleted) => {
            total_deleted += deleted;
        }
        Err(e) => {
            warn!("Failed to cleanup execution logs: {}", e);
            errors.push(("execution_logs", e.to_string()));
        }
    }

    // Clean up old journal entries
    match cleanup_journal_entries(pool, config.journal_entries).await {
        Ok(deleted) => {
            total_deleted += deleted;
        }
        Err(e) => {
            warn!("Failed to cleanup journal entries: {}", e);
            errors.push(("journal_entries", e.to_string()));
        }
    }

    // Clean up old task executions
    match cleanup_task_executions(pool, config.task_executions).await {
        Ok(deleted) => {
            total_deleted += deleted;
        }
        Err(e) => {
            warn!("Failed to cleanup task executions: {}", e);
            errors.push(("task_executions", e.to_string()));
        }
    }

    // Clean up completed outbox tasks
    match cleanup_outbox_queue(pool, config.outbox_queue).await {
        Ok(deleted) => {
            total_deleted += deleted;
        }
        Err(e) => {
            warn!("Failed to cleanup outbox queue: {}", e);
            errors.push(("outbox_queue", e.to_string()));
        }
    }

    // Clean up matching rows no poll will come back for
    match cleanup_matching_partitions(pool, config.outbox_queue).await {
        Ok(deleted) => {
            total_deleted += deleted;
        }
        Err(e) => {
            warn!("Failed to cleanup matching partitions: {}", e);
            errors.push(("matching_partitions", e.to_string()));
        }
    }

    let duration = start.elapsed();

    if errors.is_empty() {
        info!(
            "Data retention completed successfully: {} total rows deleted in {:?}",
            total_deleted, duration
        );
    } else {
        warn!(
            "Data retention completed with {} errors: {} rows deleted in {:?}",
            errors.len(),
            total_deleted,
            duration
        );
        for (table, error) in &errors {
            warn!("  - {}: {}", table, error);
        }
    }

    // Emit metrics about the job
    metrics::counter!(METRIC_RUNS).increment(1);
    metrics::histogram!(METRIC_DURATION).record(duration.as_secs_f64());
    metrics::gauge!(METRIC_ROWS_DELETED).set(total_deleted as f64);
    metrics::gauge!(METRIC_ERRORS).set(errors.len() as f64);

    Ok(())
}

/// SQL: whether the run `{alias}` is in a namespace that sets its own
/// retention period (V120), read as [`retention_days_of`] reads it.
fn own_retention_of(alias: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM namespaces n \
                 WHERE n.retention_applies AND n.name = {alias}.namespace \
                   AND n.organization_id IS NOT DISTINCT FROM {alias}.organization_id)"
    )
}

/// SQL list: the statuses a task ends in, V017's final ones.
const ENDED_TASK_STATUSES: &str = "('completed', 'failed', 'timed_out', 'cancelled')";

/// Clean up old workflow executions
///
/// Deletes workflow executions that:
/// - Have completed_at timestamp older than retention period: their
///   namespace's where it sets one (V120), otherwise `days`
/// - Have ended, in any of the statuses a run ends in (see [`STILL_LIVE`]): a
///   failure with a retry scheduled has not
/// - Are not a run restarted for a retry whose successor is not known to exist
///   yet (`restarted_fresh` with `next_retry_at` still set), which the
///   stranded-retry sweep finishes
///
/// A run in a namespace that sets its own period takes its journal and its
/// ended tasks with it, in the same statement: the period is how long the
/// namespace keeps the run's data, inputs and results included. Before, they
/// were left to the engine's journal and task periods, which a shorter
/// period then did not shorten. Other runs leave theirs to those periods, as
/// before.
///
/// Running workflows are never deleted. A failure waiting for its retry was,
/// once its failure was older than the period: the run the retry would start
/// again was gone, and its journal with it. Only completed, failed and
/// cancelled runs used to be deleted, so terminated, timed-out, reset and
/// restarted runs were kept for ever, and their journals with them.
async fn cleanup_workflow_executions(
    pool: &PgPool,
    days: i32,
) -> Result<(u64, Vec<Uuid>), sqlx::Error> {
    // A task names its run by the run's execution id as a UUID; one that
    // isn't one names no task.
    let (runs, journal, tasks, ids): (i64, i64, i64, Vec<Uuid>) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        r#"
        WITH gone AS (
            DELETE FROM workflow_executions we
            WHERE completed_at < NOW() - make_interval(days => {shortest})
              AND completed_at < NOW() - make_interval(days => {kept})
              AND status IN {ENDED_RUN_STATUSES}
              AND NOT {STILL_LIVE}
              AND NOT (status = 'restarted_fresh' AND next_retry_at IS NOT NULL)
            RETURNING we.id, we.execution_id, {own} AS own
        ),
        journal AS (
            DELETE FROM workflow_execution_journal j
            USING gone
            WHERE gone.own AND j.execution_id = gone.execution_id
            RETURNING 1
        ),
        -- Answers kept for the engine where a question waits (V133) go
        -- with their run.
        answers AS (
            DELETE FROM question_answers q
            USING gone
            WHERE q.execution_id = gone.execution_id
            RETURNING 1
        ),
        carried AS (
            DELETE FROM carried_updates c
            USING gone
            WHERE c.execution_id = gone.execution_id
            RETURNING 1
        ),
        tasks AS (
            DELETE FROM task_executions t
            WHERE t.status IN {ENDED_TASK_STATUSES}
              AND t.execution_id IN (
                  SELECT CASE WHEN gone.execution_id ~* '^[0-9a-f]{{8}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{12}}$'
                              THEN gone.execution_id::uuid END
                  FROM gone WHERE gone.own)
            RETURNING 1
        )
        SELECT (SELECT COUNT(*) FROM gone), (SELECT COUNT(*) FROM journal),
               (SELECT COUNT(*) FROM tasks) + (SELECT COUNT(*) FROM answers) + (SELECT COUNT(*) FROM carried),
               ARRAY(SELECT id FROM gone)
        "#,
        shortest = shortest_retention_days("$1"),
        kept = retention_days_of("we", "$1"),
        own = own_retention_of("we"),
    )))
    .bind(days)
    .fetch_one(pool)
    .await?;

    if runs > 0 {
        info!(
            "Deleted {} workflow executions older than {} days, with {} journal entries and {} task executions of runs in namespaces with their own period",
            runs, days, journal, tasks
        );
    } else {
        info!(
            "No workflow executions to delete (retention: {} days)",
            days
        );
    }

    Ok(((runs + journal + tasks) as u64, ids))
}

/// Delete the step rows (`execution_log`) of `runs`, which were just deleted
/// from `pool`, wherever they are kept: on `step_rows`, and on `pool` too
/// when that is another database. A run's step rows hold every task's input
/// and result, so they go with the run rather than outlive its period.
async fn delete_step_rows_of(
    pool: &PgPool,
    step_rows: &PgPool,
    runs: &[Uuid],
) -> Result<u64, sqlx::Error> {
    if runs.is_empty() {
        return Ok(0);
    }
    let mut deleted = 0;
    let mut databases = vec![step_rows];
    if !std::ptr::eq(pool, step_rows) {
        databases.push(pool);
    }
    for db in databases {
        deleted += sqlx::query("DELETE FROM execution_log WHERE workflow_id = ANY($1)")
            .bind(runs)
            .execute(db)
            .await?
            .rows_affected();
    }
    Ok(deleted)
}

/// [`sweep_step_rows`] through every step row on `db`, a page at a time,
/// each page a statement of its own. Returns the rows deleted.
///
/// `days` is the engine's retention period for runs: a run's rows are swept
/// only once every row of it is older than that and every namespace's own
/// period.
pub async fn sweep_all_step_rows(
    db: &PgPool,
    databases: &[&PgPool],
    days: i32,
) -> Result<u64, sqlx::Error> {
    let mut deleted = 0;
    let mut after = Uuid::nil();
    loop {
        let (rows, next) = sweep_step_rows(db, databases, after, days).await?;
        deleted += rows;
        if next.is_nil() {
            return Ok(deleted);
        }
        after = next;
    }
}

/// How many step rows one [`sweep_step_rows`] reads, for the runs they
/// belong to.
const SWEEP_ROWS: i64 = 10_000;

/// Delete step rows (`execution_log`) whose run is on none of `databases`,
/// for the runs of the next [`SWEEP_ROWS`] step rows on `db` after run
/// `after`. Returns the rows deleted and where the next sweep starts: from the
/// first run again once the end is reached.
///
/// Step rows used to outlive their run: retention deleted the run and left
/// them, inputs and results included. This deletes what was left, and
/// anything a failed delete leaves. A run's id is unique across databases, so
/// a run found on any of them keeps its rows; a run's step rows are only
/// written once the run exists, so a run found on none is gone.
pub async fn sweep_step_rows(
    db: &PgPool,
    databases: &[&PgPool],
    after: Uuid,
    days: i32,
) -> Result<(u64, Uuid), sqlx::Error> {
    let candidates: Vec<Uuid> = sqlx::query_scalar(
        "SELECT DISTINCT workflow_id FROM (
             SELECT workflow_id FROM execution_log
             WHERE workflow_id > $1 ORDER BY workflow_id LIMIT $2
         ) page ORDER BY workflow_id",
    )
    .bind(after)
    .bind(SWEEP_ROWS)
    .fetch_all(db)
    .await?;
    let Some(&last) = candidates.last() else {
        return Ok((0, Uuid::nil()));
    };
    // Only runs whose step rows all changed before the longest retention
    // period their organization has: a run newer than that is looked for no
    // further. A database
    // this engine isn't configured with yet holds runs it can't see, and a
    // run's rows are what a run from before journaled step results replays
    // from; neither has rows that old unless the run is gone by any period.
    let mut gone: Vec<Uuid> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT workflow_id FROM execution_log WHERE workflow_id = ANY($1)
         GROUP BY workflow_id, organization_id
         HAVING max(GREATEST(created_at, COALESCE(started_at, created_at),
                             COALESCE(completed_at, created_at)))
                < NOW() - make_interval(days => {longest})",
        longest = longest_retention_days("$2", "execution_log.organization_id")
    )))
    .bind(&candidates)
    .bind(days)
    .fetch_all(db)
    .await?;
    for database in databases {
        if gone.is_empty() {
            break;
        }
        let found: Vec<Uuid> =
            sqlx::query_scalar("SELECT id FROM workflow_executions WHERE id = ANY($1)")
                .bind(&gone)
                .fetch_all(*database)
                .await?;
        gone.retain(|id| !found.contains(id));
    }
    let deleted = if gone.is_empty() {
        0
    } else {
        // Checked again where the rows are, in the statement that deletes
        // them.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM execution_log e WHERE e.workflow_id = ANY($1)
               AND NOT EXISTS (SELECT 1 FROM workflow_executions w WHERE w.id = e.workflow_id)
               AND NOT EXISTS (SELECT 1 FROM execution_log n
                               WHERE n.workflow_id = e.workflow_id
                                 AND GREATEST(n.created_at, COALESCE(n.started_at, n.created_at),
                                              COALESCE(n.completed_at, n.created_at))
                                     >= NOW() - make_interval(days => {longest}))",
            longest = longest_retention_days("$2", "n.organization_id")
        )))
        .bind(&gone)
        .bind(days)
        .execute(db)
        .await?
        .rows_affected()
    };
    if deleted > 0 {
        info!("Deleted {} step rows of runs that no longer exist", deleted);
    }
    Ok((deleted, last))
}

/// Clean up old execution logs
///
/// Deletes workflow execution logs older than the retention period.
/// These are user-facing logs that can grow very large.
async fn cleanup_execution_logs(pool: &PgPool, days: i32) -> Result<u64, sqlx::Error> {
    let cutoff = Timestamptz::now() - SignedDuration::from_hours(days as i64 * 24);

    let result = sqlx::query(
        r#"
        DELETE FROM workflow_execution_logs
        WHERE created_at < $1
        "#,
    )
    .bind(cutoff)
    .execute(pool)
    .await?;

    let deleted = result.rows_affected();
    if deleted > 0 {
        info!(
            "Deleted {} execution log entries older than {} days",
            deleted, days
        );
    } else {
        info!("No execution logs to delete (retention: {} days)", days);
    }

    Ok(deleted)
}

/// Clean up the journals of runs that ended long ago
///
/// A run's journal is what it replays from, so it is deleted only once the
/// run has ended (see [`STILL_LIVE`]: a failure waiting for its retry has not)
/// and ended before the retention period began, and then as a whole: every
/// entry was written before the run ended. The journal of a run that no
/// longer exists, its row deleted by [`cleanup_workflow_executions`], goes as
/// its entries age, as every entry did before. A namespace that sets its own
/// period (V120) keeps its runs' journals for that long instead. A journal
/// lives on the
/// database its run does, so the run is looked for beside it.
///
/// This used to delete every entry older than the retention period whatever
/// its run's state, so a run that slept, waited on an event or ran longer
/// than the period lost the start of the history it replays from, and its
/// next activation failed as non-deterministic or did the work again
/// (orcher-io/orcher#44).
async fn cleanup_journal_entries(pool: &PgPool, days: i32) -> Result<u64, sqlx::Error> {
    let result = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
        DELETE FROM workflow_execution_journal j
        WHERE j.created_at < NOW() - make_interval(days => {shortest})
          AND NOT EXISTS (
              SELECT 1 FROM workflow_executions we
              WHERE we.execution_id = j.execution_id
                AND (completed_at IS NULL
                     OR completed_at >= NOW() - make_interval(days => {kept})
                     OR {STILL_LIVE})
          )
          AND (j.created_at < NOW() - make_interval(days => $1)
               OR EXISTS (SELECT 1 FROM workflow_executions we
                          WHERE we.execution_id = j.execution_id))
        "#,
        shortest = shortest_retention_days("$1"),
        kept = retention_days_of("we", "$1"),
    )))
    .bind(days)
    .execute(pool)
    .await?;

    let deleted = result.rows_affected();
    if deleted > 0 {
        info!(
            "Deleted {} journal entries older than {} days",
            deleted, days
        );
    } else {
        info!("No journal entries to delete (retention: {} days)", days);
    }

    Ok(deleted)
}

/// Clean up old task executions
///
/// Deletes task executions that:
/// - Have completed_at timestamp older than retention period
/// - Have ended: completed, failed, timed out or cancelled (V017's final
///   statuses; timed-out and cancelled tasks used to be kept for ever)
/// - Are not of a run that still exists in a namespace setting its own
///   period (V120): those go with their run, by
///   [`cleanup_workflow_executions`], however long the period
async fn cleanup_task_executions(pool: &PgPool, days: i32) -> Result<u64, sqlx::Error> {
    let cutoff = Timestamptz::now() - SignedDuration::from_hours(days as i64 * 24);

    let result = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
        DELETE FROM task_executions t
        WHERE t.completed_at < $1
          AND t.status IN {ENDED_TASK_STATUSES}
          AND NOT EXISTS (
              SELECT 1 FROM workflow_executions we
              WHERE we.execution_id = t.execution_id::text AND {own}
          )
        "#,
        own = own_retention_of("we"),
    )))
    .bind(cutoff)
    .execute(pool)
    .await?;

    let deleted = result.rows_affected();
    if deleted > 0 {
        info!(
            "Deleted {} task executions older than {} days",
            deleted, days
        );
    } else {
        info!("No task executions to delete (retention: {} days)", days);
    }

    Ok(deleted)
}

/// Clean up old outbox queue tasks
///
/// Deletes completed outbox tasks older than the retention period.
/// Only deletes tasks with status = 'completed' to avoid deleting
/// pending or processing tasks.
async fn cleanup_outbox_queue(pool: &PgPool, days: i32) -> Result<u64, sqlx::Error> {
    let cutoff = Timestamptz::now() - SignedDuration::from_hours(days as i64 * 24);

    let result = sqlx::query(
        r#"
        DELETE FROM outbox_queue
        WHERE completed_at < $1
          AND status = 'completed'
        "#,
    )
    .bind(cutoff)
    .execute(pool)
    .await?;

    let deleted = result.rows_affected();
    if deleted > 0 {
        info!(
            "Deleted {} outbox queue tasks older than {} days",
            deleted, days
        );
    } else {
        info!("No outbox queue tasks to delete (retention: {} days)", days);
    }

    Ok(deleted)
}

/// Clean up matching partition rows left claimed long past their lease
///
/// A row is deleted as soon as its task is taken, and one whose lease runs out
/// first is returned to its partition by the polling reclaimer. A row still
/// claimed a whole retention period after its lease ended is one neither
/// reached — left by an engine that stopped delivering from the matching layer
/// — and would otherwise stay for ever. Rows still waiting to be claimed are
/// never deleted here: each is a task not yet delivered.
async fn cleanup_matching_partitions(pool: &PgPool, days: i32) -> Result<u64, sqlx::Error> {
    let cutoff = Timestamptz::now() - SignedDuration::from_hours(days as i64 * 24);

    let result = sqlx::query(
        r#"
        DELETE FROM matching_partitions
        WHERE status = 'claimed'
          AND lease_expires_at < $1
        "#,
    )
    .bind(cutoff)
    .execute(pool)
    .await?;

    let deleted = result.rows_affected();
    if deleted > 0 {
        info!(
            "Deleted {} matching rows whose lease ended over {} days ago",
            deleted, days
        );
    }

    Ok(deleted)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_retention_config_values() {
        let config = RetentionDays::default();

        // Verify default values are reasonable
        assert!(config.workflow_executions > 0);
        assert!(config.execution_logs > 0);
        assert!(config.journal_entries > 0);
        assert!(config.task_executions > 0);
        assert!(config.outbox_queue > 0);

        // Journal should be kept longer than logs for audit
        assert!(config.journal_entries >= config.execution_logs);
    }
}
