//! Schedule queue for cron-based workflow scheduling.

use orcher_common::error::OrcherResult;
use orcher_common::types::identifiers::ScheduleId;
use orcher_common::types::time::Timestamptz;
use orcher_storage::repositories::domains::schedule::ScheduleRepository;
use orcher_storage::schema::types::Schedule;
use orcher_storage::traits::domain::ScheduleRepositoryTrait;

use jiff::SignedDuration;
use std::sync::Arc;

/// Schedule queue for cron-based workflow scheduling.
///
/// Thin wrapper around ScheduleRepository that provides the interface
/// used by the ScheduleProcessor. Mirrors the TimerQueue pattern.
#[derive(Clone)]
pub struct ScheduleQueue {
    repository: Arc<ScheduleRepository>,
}

impl ScheduleQueue {
    /// Create a new schedule queue.
    pub fn new(repository: Arc<ScheduleRepository>) -> Self {
        Self { repository }
    }

    /// A listener told each time a schedule is created, changed or resumed:
    /// see [`ScheduleRepository::announce_changed`].
    pub async fn listen_for_changes(&self) -> sqlx::Result<sqlx::postgres::PgListener> {
        self.repository.listen_for_changes().await
    }

    /// Say where runs are, once they are spread over several databases, so a
    /// schedule's overlap check finds the runs its fires started.
    pub fn set_shard_resolver(
        &self,
        resolver: Arc<dyn orcher_storage::sharding::pool_routing::ShardPoolResolver>,
    ) {
        self.repository.set_shard_resolver(resolver);
    }

    /// Claim due schedules for processing using FOR UPDATE SKIP LOCKED.
    ///
    /// Returns schedules whose `next_run_at` has passed and are active + enabled.
    /// Multiple processors can safely call this concurrently.
    pub async fn claim_ready_schedules(&self, batch_size: usize) -> OrcherResult<Vec<Schedule>> {
        self.repository.claim_ready_schedules(batch_size).await
    }

    /// Get the earliest next_run_at across all active schedules.
    ///
    /// Used to determine how long to sleep before the next check.
    pub async fn get_next_fire_time(&self) -> OrcherResult<Option<Timestamptz>> {
        self.repository.get_next_fire_time().await
    }

    /// Mark a schedule as fired: update timestamps, increment run_count,
    /// and reset status to active.
    pub async fn mark_fired(
        &self,
        schedule_id: ScheduleId,
        next_run_at: Option<Timestamptz>,
    ) -> OrcherResult<()> {
        self.repository.mark_fired(schedule_id, next_run_at).await
    }

    /// Increment the failure count for a schedule and reset status to active.
    pub async fn mark_failed(&self, schedule_id: ScheduleId) -> OrcherResult<()> {
        self.repository.increment_failure_count(schedule_id).await?;
        self.repository
            .update_status(
                schedule_id,
                orcher_storage::schema::types::ScheduleStatus::Active,
            )
            .await
    }

    /// Reset schedules stuck in `processing` state for longer than the threshold.
    pub async fn cleanup_stuck_schedules(&self, stuck_threshold_secs: i64) -> OrcherResult<usize> {
        let threshold = SignedDuration::from_secs(stuck_threshold_secs);
        let count = self.repository.reset_stuck_schedules(threshold).await?;
        Ok(count as usize)
    }

    /// The runs this schedule started that are still open, by execution id.
    pub async fn open_runs(&self, schedule_id: ScheduleId) -> OrcherResult<Vec<String>> {
        self.repository.open_runs(schedule_id).await
    }

    /// Put a claimed schedule back unfired, due again at `next_run_at`.
    pub async fn release_unfired(
        &self,
        schedule_id: ScheduleId,
        next_run_at: Option<Timestamptz>,
    ) -> OrcherResult<()> {
        self.repository
            .release_unfired(schedule_id, next_run_at)
            .await
    }

    /// Record a fire and the run it started (`workflow_executions.id`), if
    /// it started one.
    pub async fn insert_execution(
        &self,
        schedule_id: ScheduleId,
        execution_number: i64,
        scheduled_at: Timestamptz,
        run: Option<uuid::Uuid>,
    ) -> OrcherResult<uuid::Uuid> {
        self.repository
            .insert_execution(schedule_id, execution_number, scheduled_at, run)
            .await
    }

    /// Register the schedule a cron start asks for; see
    /// [`ScheduleRepository::register`].
    pub async fn register(
        &self,
        schedule: Schedule,
        legacy_name: Option<&str>,
    ) -> OrcherResult<orcher_storage::repositories::domains::schedule::Registration> {
        self.repository.register(schedule, legacy_name).await
    }

    /// Find a schedule by ID.
    pub async fn find_by_id(&self, id: ScheduleId) -> OrcherResult<Option<Schedule>> {
        use orcher_storage::repositories::base::CrudOperations;
        self.repository.find_by_id(id).await
    }

    /// Find schedules that should be marked as completed.
    pub async fn find_schedules_to_complete(&self) -> OrcherResult<Vec<Schedule>> {
        use orcher_storage::traits::domain::ScheduleRepositoryTrait;
        self.repository.find_schedules_to_complete().await
    }

    /// Update schedule status.
    pub async fn update_status(
        &self,
        schedule_id: ScheduleId,
        status: orcher_storage::schema::types::ScheduleStatus,
    ) -> OrcherResult<()> {
        use orcher_storage::traits::domain::ScheduleRepositoryTrait;
        self.repository.update_status(schedule_id, status).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_schedule_queue_creation() {
        fn _assert_can_create(repo: Arc<ScheduleRepository>) {
            let _queue = ScheduleQueue::new(repo);
        }
    }

    #[test]
    fn test_schedule_queue_is_clone() {
        fn _assert_clone<T: Clone>() {}
        _assert_clone::<ScheduleQueue>();
    }
}
