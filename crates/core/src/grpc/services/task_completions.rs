//! Task completions of one execution, applied together.
//!
//! A completion takes its execution's journal lock and holds it until it
//! commits, so completions of one execution cannot overlap. When they arrive
//! together — a workflow's parallel tasks finishing — each used to wait for
//! the one before it to commit, and the workflow's completions ran one
//! commit at a time. Here the first completion of an execution starts a
//! batch on a task of its own; those that arrive while it runs queue behind
//! it and make up the next batch. A batch is one transaction: the lock taken
//! once, each completion applied in turn as it was on its own, one commit.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use orcher_common::types::time::Timestamptz;
use orcher_common::{error::OrcherError, OrcherResult};
use orcher_storage::repositories::{ExecutionLogStatus, ExecutionStepType};
use tokio::sync::oneshot;
use tracing::{info, warn};

use super::execution::CompletionOutcome;

/// The most completions one transaction applies; more wait for the next.
const MAX_BATCH: usize = 64;

/// The most result bytes one transaction applies, past its first
/// completion: a batch holds every result it applies, and each again in the
/// statements that store it, until it commits. A single completion larger
/// than this is applied on its own.
const MAX_BATCH_BYTES: usize = 16 * 1024 * 1024;

/// One task's completion, as `CompleteTaskExecution` reported it.
pub(crate) struct TaskCompletion {
    pub task_execution_id: uuid::Uuid,
    pub result: Vec<u8>,
    pub workflow_id: String,
    pub execution_id: String,
    pub task_id: String,
    pub execution_attempt: i32,
    pub duration_ms: Option<i64>,
    /// What the attempt reported it used, stored on its TaskCompleted entry.
    pub usage: Option<orcher_proto::orcher::v1::TaskUsage>,
}

type Reply = oneshot::Sender<OrcherResult<CompletionOutcome>>;

/// The completions waiting for each execution whose batch is running, keyed
/// by `workflow_id:execution_id`. An execution with an entry has a batch
/// running; one without has none.
#[derive(Default)]
pub(crate) struct TaskCompletions {
    waiting: Arc<Mutex<HashMap<String, Vec<(TaskCompletion, Reply)>>>>,
    /// Batches applied so far, together or one by one.
    batches: Arc<std::sync::atomic::AtomicUsize>,
}

impl TaskCompletions {
    /// Apply `completion`, together with any others of its execution that
    /// arrive meanwhile, and answer its outcome.
    pub async fn apply(
        &self,
        pool: sqlx::PgPool,
        completion: TaskCompletion,
    ) -> OrcherResult<CompletionOutcome> {
        let key = format!("{}:{}", completion.workflow_id, completion.execution_id);
        let (reply, outcome) = oneshot::channel();
        let lead = {
            let mut waiting = self.waiting.lock().unwrap_or_else(|p| p.into_inner());
            match waiting.get_mut(&key) {
                Some(queue) => {
                    queue.push((completion, reply));
                    None
                }
                None => {
                    waiting.insert(key.clone(), Vec::new());
                    Some((completion, reply))
                }
            }
        };
        // The batch runs on a task of its own: had it run on this request's
        // and the caller gone away, the completions queued behind it would
        // never be applied.
        if let Some(first) = lead {
            let waiting = self.waiting.clone();
            tokio::spawn(lead_batches(
                waiting,
                self.batches.clone(),
                key,
                pool,
                first,
            ));
        }
        outcome.await.unwrap_or_else(|_| {
            Err(OrcherError::internal(
                "The batch applying this task completion ended without an answer",
            ))
        })
    }
}

/// Takes an execution's entry out of the map should its batches end early
/// (the task panicking). Completions still queued then are dropped, so their
/// callers are answered with an error rather than left waiting, and the next
/// completion starts a batch again. Batches that end because nothing more is
/// queued take the entry out themselves and mark this `done`: by the time it
/// is dropped, the entry may be a new batch's.
struct Leadership {
    waiting: Arc<Mutex<HashMap<String, Vec<(TaskCompletion, Reply)>>>>,
    key: String,
    done: bool,
}

impl Drop for Leadership {
    fn drop(&mut self) {
        if !self.done {
            let mut waiting = self.waiting.lock().unwrap_or_else(|p| p.into_inner());
            waiting.remove(&self.key);
        }
    }
}

/// Apply batches for one execution until nothing more is queued for it.
async fn lead_batches(
    waiting: Arc<Mutex<HashMap<String, Vec<(TaskCompletion, Reply)>>>>,
    batches: Arc<std::sync::atomic::AtomicUsize>,
    key: String,
    pool: sqlx::PgPool,
    first: (TaskCompletion, Reply),
) {
    let mut leadership = Leadership {
        waiting: waiting.clone(),
        key,
        done: false,
    };
    let mut batch = vec![first];
    loop {
        apply_batch(&pool, batch).await;
        batches.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut queued = waiting.lock().unwrap_or_else(|p| p.into_inner());
        let Some(queue) = queued.get_mut(&leadership.key) else {
            leadership.done = true;
            return;
        };
        if queue.is_empty() {
            // Removed while the lock is held, so a completion arriving now
            // finds no batch running and starts one.
            queued.remove(&leadership.key);
            leadership.done = true;
            return;
        }
        let take = batch_len(queue.iter().map(|(completion, _)| completion.result.len()));
        batch = queue.drain(..take).collect();
    }
}

/// How many of the queued completions, whose result sizes are `sizes` in
/// order, the next batch takes: at most [`MAX_BATCH`], and no more than
/// [`MAX_BATCH_BYTES`] of results, though always the first.
fn batch_len(sizes: impl Iterator<Item = usize>) -> usize {
    let mut bytes = 0usize;
    let mut take = 0;
    for size in sizes.take(MAX_BATCH) {
        bytes = bytes.saturating_add(size);
        if take > 0 && bytes > MAX_BATCH_BYTES {
            break;
        }
        take += 1;
    }
    take
}

/// Apply `batch` in one transaction and answer each completion in it. Should
/// the transaction fail, each is applied again on its own, so that one
/// completion's failure is its own.
async fn apply_batch(pool: &sqlx::PgPool, batch: Vec<(TaskCompletion, Reply)>) {
    if batch.len() > 1 {
        match apply_together(pool, &batch).await {
            Ok(outcomes) => {
                for ((_, reply), outcome) in batch.into_iter().zip(outcomes) {
                    let _ = reply.send(Ok(outcome));
                }
                return;
            }
            Err(e) => warn!(
                completions = batch.len(),
                error = %e,
                "Applying task completions together failed; applying each on its own"
            ),
        }
    }
    for (completion, reply) in batch {
        let outcome = apply_together(pool, std::slice::from_ref(&(completion, ())))
            .await
            .map(|mut outcomes| outcomes.remove(0));
        let _ = reply.send(outcome);
    }
}

/// Apply each completion in turn, in one transaction, and commit.
async fn apply_together<R>(
    pool: &sqlx::PgPool,
    batch: &[(TaskCompletion, R)],
) -> OrcherResult<Vec<CompletionOutcome>> {
    let first = &batch[0].0;
    let mut tx = pool.begin().await.map_err(|e| {
        OrcherError::internal(format!(
            "Failed to begin task completion transaction: {}",
            e
        ))
    })?;

    // Serialize journal work for this execution and make completion idempotent
    // to at-least-once re-delivery: a task re-dispatched during failover re-drive
    // can be completed more than once. The transaction-scoped advisory lock (held
    // until commit) makes each dedup check + append below atomic against a
    // concurrent completion, and shares the same key as get_next_event_id.
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(format!("{}:{}", first.workflow_id, first.execution_id))
        .execute(&mut *tx)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to acquire journal lock: {}", e)))?;

    let mut outcomes = Vec::with_capacity(batch.len());
    let mut appends = BatchAppends::default();
    for (completion, _) in batch {
        outcomes.push(apply_one(&mut tx, completion, &mut appends).await?);
    }
    orcher_storage::repositories::domains::journal::JournalRepository::append_all_next_on(
        &mut tx,
        &appends.entries,
    )
    .await?;

    tx.commit().await.map_err(|e| {
        OrcherError::internal(format!("Failed to commit task completion batch: {}", e))
    })?;
    Ok(outcomes)
}

/// The journal entries a batch's completions append, written together once
/// every completion has been applied: one insert for the batch, not two
/// statements per entry.
#[derive(Default)]
struct BatchAppends {
    entries: Vec<orcher_storage::schema::types::journal::JournalEntry>,
    /// The tasks completed earlier in this batch, with the result and attempt
    /// recorded for each: not in the journal yet, so a later report of the
    /// same task in the batch finds them here.
    completed: HashMap<String, (Vec<u8>, i32)>,
}

/// One completion, inside the batch's transaction, under the journal lock.
/// Its entries go to `appends`, for the batch to write.
async fn apply_one(
    tx: &mut sqlx::Transaction<'static, sqlx::Postgres>,
    completion: &TaskCompletion,
    appends: &mut BatchAppends,
) -> OrcherResult<CompletionOutcome> {
    let TaskCompletion {
        task_execution_id,
        result,
        workflow_id,
        execution_id,
        task_id,
        execution_attempt,
        duration_ms,
        usage,
    } = completion;
    let now = Timestamptz::now();

    // 1. Mark this attempt completed — only if it is still the one running.
    //    The row is the attempt: a retry is a new row with its own token, so
    //    a report from an attempt that was timed out or failed and then
    //    retried finds its own row no longer started, whatever became of
    //    the attempt that replaced it.
    let rows_affected = sqlx::query(
        r#"
        UPDATE task_executions
        SET status = 'completed',
            result = $2,
            completed_at = $3,
            updated_at = $4
        WHERE id = $1 AND (status = 'started') IS TRUE
        "#,
    )
    .bind(task_execution_id)
    .bind(result)
    .bind(now)
    .bind(now)
    .execute(&mut **tx)
    .await
    .map_err(|e| OrcherError::internal(format!("Failed to mark task as completed: {}", e)))?
    .rows_affected();

    if rows_affected == 0 {
        // Say why, from the same transaction. A row already completed was
        // completed by this very attempt — in an earlier transaction, or
        // earlier in this batch — so this report repeats one that is
        // recorded; any other status means the attempt ended some other way
        // and its result must not be recorded now.
        let row: Option<(String, Option<Vec<u8>>, i32)> = sqlx::query_as(
            "SELECT status, result, attempt_number FROM task_executions WHERE id = $1",
        )
        .bind(task_execution_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to read the task's status: {}", e)))?;
        return Ok(match row {
            Some((status, result, attempt)) if status == "completed" => {
                CompletionOutcome::AlreadyCompleted {
                    result: result.unwrap_or_default(),
                    attempt,
                }
            }
            Some((status, _, _)) => CompletionOutcome::NotStarted(status),
            None => CompletionOutcome::Missing,
        });
    }

    // A task re-dispatched during failover re-drive can be running as a
    // second row while the first has already answered it. The journal is
    // what the workflow replays, so it gets one TaskCompleted per task: if
    // one is there, this report is a duplicate and its own result is not
    // kept. Its row is still finished, though, and with the journaled
    // result: left started, the timeout watcher would retry a task that
    // has completed, and the workflow would count it as still running.
    // (V049 keeps a repeated ScheduleTask from inserting such a row, but
    // only for rows scheduled by command, so this stays reachable.)
    // The result is the task's StepCompleted entry's; a TaskCompleted
    // written before those entries carries it itself.
    // The same holds for a report of a task completed earlier in this batch,
    // whose entries are not written yet.
    //
    // The step's StepCompleted entry is read here too: its result for a
    // duplicate, and whether it is there at all otherwise, since a step
    // settles once and the first outcome recorded stands.
    type Journaled = (
        Option<String>,
        Option<i32>,
        Option<serde_json::Value>,
        bool,
        bool,
    );
    let (journaled_result, journaled_attempt, step_result, task_journaled, step_settled): Journaled =
        sqlx::query_as(
            r#"
            SELECT tc.result, tc.attempt, sc.result, tc.found IS NOT NULL, sc.found IS NOT NULL
            FROM (SELECT 1) one
            LEFT JOIN LATERAL (
                SELECT payload->>'result' AS result,
                       (payload->>'execution_attempt')::int AS attempt,
                       true AS found
                FROM workflow_execution_journal
                WHERE workflow_id = $1 AND execution_id = $2
                  AND event_type = 'TaskCompleted'
                  AND payload->>'task_id' = $3
                ORDER BY event_id
                LIMIT 1
            ) tc ON true
            LEFT JOIN LATERAL (
                SELECT payload->'result' AS result, true AS found
                FROM workflow_execution_journal
                WHERE workflow_id = $1 AND execution_id = $2
                  AND event_type = 'StepCompleted'
                  AND payload->>'step_name' = $3
                LIMIT 1
            ) sc ON true
            "#,
        )
        .bind(workflow_id)
        .bind(execution_id)
        .bind(task_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| {
            OrcherError::internal(format!("Failed to check completion idempotency: {}", e))
        })?;
    let earlier = if task_journaled {
        let from_step = step_result
            .as_ref()
            .map(|result| serde_json::to_vec(result).unwrap_or_default());
        let recorded = journaled_result
            .map(|encoded| {
                base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded).map_err(
                    |e| {
                        OrcherError::internal(format!("Journaled task result is not base64: {}", e))
                    },
                )
            })
            .transpose()?
            .or(from_step)
            .unwrap_or_default();
        Some((recorded, journaled_attempt.unwrap_or(*execution_attempt)))
    } else {
        appends.completed.get(task_id).cloned()
    };
    if let Some((recorded, attempt)) = earlier {
        sqlx::query("UPDATE task_executions SET result = $2 WHERE id = $1")
            .bind(task_execution_id)
            .bind(&recorded)
            .execute(&mut **tx)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to finish a duplicate task row: {}", e))
            })?;
        info!(
            task_id = %task_id,
            workflow_id = %workflow_id,
            "Duplicate task completion: row finished, journaled result kept"
        );
        return Ok(CompletionOutcome::AlreadyCompleted {
            result: recorded,
            attempt,
        });
    }

    // 2. The outbox row is already completed by this point: a dispatch's
    //    outbox entry records that the dispatch was emitted, and the outbox
    //    processor completes it as soon as the executor returns. Rows left in
    //    'processing' are handled by cleanup_stuck_tasks.

    // 3. The TaskCompleted entry. The result goes in the task's
    //    StepCompleted entry, appended below, and only there: it is what the
    //    workflow reads.
    let mut attributes = serde_json::json!({
        "task_id": task_id,
        "execution_attempt": execution_attempt,
        "duration_ms": duration_ms,
        "completed_at": Timestamptz::now().to_rfc3339(),
    });
    if let Some(usage) = usage {
        attributes[crate::workflows::journal::agent_view::USAGE_FIELD] =
            crate::workflows::journal::agent_view::usage_to_json(usage);
    }
    appends
        .entries
        .push(orcher_storage::schema::types::journal::JournalEntry::new(
            workflow_id.clone(),
            execution_id.clone(),
            0,
            "TaskCompleted".to_string(),
            attributes,
        ));

    // 4. The step's result, as its workflow reads it, with the rest, unless
    //    the step has settled already.
    let step_value = crate::workflows::journal::result_value(result);
    // What a later report of the task in this batch is answered with: the
    // step's result as the journal will hold it.
    let recorded = match step_result {
        Some(settled) => serde_json::to_vec(&settled).unwrap_or_default(),
        None if step_settled => Vec::new(),
        None => serde_json::to_vec(&step_value).unwrap_or_default(),
    };
    if !step_settled {
        appends.entries.push(
            crate::workflows::journal::SettledStep {
                step_name: task_id.clone(),
                step_type: ExecutionStepType::Task,
                status: ExecutionLogStatus::Completed,
                execution_attempt: *execution_attempt,
                // Moved, not copied: a result can be megabytes.
                result: Some(step_value),
                error_message: None,
                error_details: None,
                completed_at: Some(now),
                duration_ms: *duration_ms,
            }
            .journal_entry(workflow_id, execution_id),
        );
    }
    appends
        .completed
        .insert(task_id.clone(), (recorded, *execution_attempt));

    Ok(CompletionOutcome::Applied)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;

    #[test]
    fn a_batch_is_bounded_by_result_bytes_as_well_as_count() {
        const MIB: usize = 1024 * 1024;
        assert_eq!(batch_len(std::iter::repeat_n(10, 100)), MAX_BATCH);
        assert_eq!(batch_len(std::iter::repeat_n(4 * MIB, 10)), 4);
        // One result over the bound still goes, alone.
        assert_eq!(batch_len([40 * MIB, 1].into_iter()), 1);
        assert_eq!(batch_len([MIB, 40 * MIB].into_iter()), 1);
        assert_eq!(batch_len(std::iter::empty()), 0);
    }

    async fn pool() -> sqlx::PgPool {
        let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
            "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
        });
        let pool = sqlx::PgPool::connect(&url)
            .await
            .expect("connect to the test database");
        orcher_storage::setup::run_migrations(&pool)
            .await
            .expect("apply migrations");
        pool
    }

    /// A running workflow and `tasks` of its tasks, each attempt started.
    async fn workflow_with_started_tasks(
        pool: &sqlx::PgPool,
        tasks: usize,
    ) -> (uuid::Uuid, String, Vec<uuid::Uuid>) {
        let id = uuid::Uuid::new_v4();
        let execution_id = uuid::Uuid::new_v4().to_string();
        sqlx::query(
            r#"
            INSERT INTO workflow_executions (
                id, execution_id, workflow_id, workflow_name, workflow_version, namespace,
                task_queue, status, parameters, context, environment, progress,
                total_steps, completed_steps, failed_steps, retried_steps
            )
            VALUES ($1, $2, $1, 'fan-out', '1.0.0', 'default', $3, 'running',
                    '{}', '{}', '{}', '{}', 0, 0, 0, 0)
            "#,
        )
        .bind(id)
        .bind(&execution_id)
        .bind(format!("completions-{}", uuid::Uuid::new_v4().simple()))
        .execute(pool)
        .await
        .expect("insert workflow");
        let mut rows = Vec::with_capacity(tasks);
        for n in 0..tasks {
            let row = uuid::Uuid::new_v4();
            sqlx::query(
                "INSERT INTO task_executions (id, task_id, task_type, workflow_id, execution_id, \
                 task_queue, namespace, attempt_number, status, scheduled_at, started_at) \
                 VALUES ($1, $2, 'work', $3, $4::uuid, 'completions-tasks', 'default', 1, \
                 'started', NOW(), NOW())",
            )
            .bind(row)
            .bind(format!("task-{n}"))
            .bind(id)
            .bind(&execution_id)
            .execute(pool)
            .await
            .expect("insert a started task");
            rows.push(row);
        }
        (id, execution_id, rows)
    }

    fn completion(id: uuid::Uuid, execution_id: &str, row: uuid::Uuid, n: usize) -> TaskCompletion {
        TaskCompletion {
            task_execution_id: row,
            result: format!("{{\"n\":{n}}}").into_bytes(),
            workflow_id: id.to_string(),
            execution_id: execution_id.to_string(),
            task_id: format!("task-{n}"),
            execution_attempt: 1,
            duration_ms: Some(1),
            usage: None,
        }
    }

    /// Event ids of the execution's entries of `event_type`, in order.
    async fn entries(pool: &sqlx::PgPool, execution_id: &str, event_type: &str) -> Vec<i64> {
        sqlx::query_scalar(
            "SELECT event_id FROM workflow_execution_journal \
             WHERE execution_id = $1 AND event_type = $2 ORDER BY event_id",
        )
        .bind(execution_id)
        .bind(event_type)
        .fetch_all(pool)
        .await
        .expect("read entries")
    }

    async fn clean_up(pool: &sqlx::PgPool, id: uuid::Uuid, execution_id: &str) {
        for q in [
            "DELETE FROM workflow_execution_journal WHERE execution_id = $1",
            "DELETE FROM execution_log WHERE workflow_id = (SELECT id::text FROM workflow_executions WHERE execution_id = $1)",
            "DELETE FROM task_executions WHERE execution_id = $1::uuid",
        ] {
            let _ = sqlx::query(q).bind(execution_id).execute(pool).await;
        }
        let _ = sqlx::query("DELETE FROM workflow_executions WHERE id = $1")
            .bind(id)
            .execute(pool)
            .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    #[ignore] // Requires PostgreSQL
    async fn concurrent_completions_of_one_workflow_are_applied_together_each_once() {
        const TASKS: usize = 60;
        let pool = pool().await;
        let (id, execution_id, rows) = workflow_with_started_tasks(&pool, TASKS).await;
        let completions = Arc::new(TaskCompletions::default());

        let mut sends = tokio::task::JoinSet::new();
        for (n, row) in rows.iter().copied().enumerate() {
            let (completions, pool, execution_id) =
                (completions.clone(), pool.clone(), execution_id.clone());
            sends.spawn(async move {
                completions
                    .apply(pool, completion(id, &execution_id, row, n))
                    .await
            });
        }
        while let Some(sent) = sends.join_next().await {
            let outcome = sent.expect("join").expect("completion applied");
            assert!(matches!(outcome, CompletionOutcome::Applied));
        }

        let completed = entries(&pool, &execution_id, "TaskCompleted").await;
        assert_eq!(completed.len(), TASKS, "one TaskCompleted per task");
        assert_eq!(
            entries(&pool, &execution_id, "StepCompleted").await.len(),
            TASKS,
            "one StepCompleted per task"
        );
        let open: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM task_executions WHERE execution_id = $1::uuid \
             AND status <> 'completed'",
        )
        .bind(&execution_id)
        .fetch_one(&pool)
        .await
        .expect("count open tasks");
        assert_eq!(open, 0, "every attempt completed");
        let batches = completions.batches.load(Ordering::Relaxed);
        assert!(
            batches < TASKS,
            "{TASKS} concurrent completions took {batches} transactions: none were applied together"
        );
        assert!(
            completions.waiting.lock().unwrap().is_empty(),
            "no batch is left running"
        );

        clean_up(&pool, id, &execution_id).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    #[ignore] // Requires PostgreSQL
    async fn each_completion_in_a_batch_gets_its_own_outcome() {
        let pool = pool().await;
        let (id, execution_id, rows) = workflow_with_started_tasks(&pool, 3).await;
        // Task 2's attempt ended another way before its report arrived.
        sqlx::query(
            "UPDATE task_executions SET status = 'timed_out', completed_at = NOW() WHERE id = $1",
        )
        .bind(rows[2])
        .execute(&pool)
        .await
        .expect("time out task 2");
        let completions = Arc::new(TaskCompletions::default());

        // Task 0 reported twice, task 1 once, task 2 late, all at once.
        let reports = vec![(rows[0], 0), (rows[0], 0), (rows[1], 1), (rows[2], 2)];
        let mut sends = tokio::task::JoinSet::new();
        for (i, (row, n)) in reports.into_iter().enumerate() {
            let (completions, pool, execution_id) =
                (completions.clone(), pool.clone(), execution_id.clone());
            sends.spawn(async move {
                let outcome = completions
                    .apply(pool, completion(id, &execution_id, row, n))
                    .await;
                (i, n, outcome)
            });
        }
        let mut applied = [0; 3];
        let mut repeated = 0;
        let mut late = 0;
        while let Some(sent) = sends.join_next().await {
            let (_, n, outcome) = sent.expect("join");
            match outcome.expect("every report is answered") {
                CompletionOutcome::Applied => applied[n] += 1,
                CompletionOutcome::AlreadyCompleted { result, .. } => {
                    assert_eq!(n, 0);
                    assert_eq!(result, b"{\"n\":0}".to_vec(), "the recorded result");
                    repeated += 1;
                }
                CompletionOutcome::NotStarted(status) => {
                    assert_eq!((n, status.as_str()), (2, "timed_out"));
                    late += 1;
                }
                CompletionOutcome::Missing => panic!("no report is missing its row"),
            }
        }
        assert_eq!(applied, [1, 1, 0], "tasks 0 and 1 applied once each");
        assert_eq!((repeated, late), (1, 1));
        assert_eq!(
            entries(&pool, &execution_id, "TaskCompleted").await.len(),
            2,
            "nothing journaled for the repeat or the late report"
        );

        clean_up(&pool, id, &execution_id).await;
    }

    /// A task run twice, as a second row after a failover re-drive, and both
    /// reports applied in one batch: the journal gets one TaskCompleted and one
    /// StepCompleted, written together after every entry the execution had,
    /// and the second report is answered with the first one's result.
    #[tokio::test]
    #[ignore] // Requires PostgreSQL
    async fn a_task_completed_twice_in_one_batch_is_journaled_once() {
        let pool = pool().await;
        let (id, execution_id, rows) = workflow_with_started_tasks(&pool, 2).await;
        let second_row = uuid::Uuid::new_v4();
        sqlx::query(
            "INSERT INTO task_executions (id, task_id, task_type, workflow_id, execution_id, \
             task_queue, namespace, attempt_number, status, scheduled_at, started_at) \
             VALUES ($1, 'task-0', 'work', $2, $3::uuid, 'completions-tasks', 'default', 1, \
             'started', NOW(), NOW())",
        )
        .bind(second_row)
        .bind(id)
        .bind(&execution_id)
        .execute(&pool)
        .await
        .expect("insert the re-driven row");
        sqlx::query(
            "INSERT INTO workflow_execution_journal \
             (workflow_id, execution_id, event_id, event_type, payload) \
             VALUES ($1, $2, 1, 'WorkflowExecutionStarted', '{}')",
        )
        .bind(id.to_string())
        .bind(&execution_id)
        .execute(&pool)
        .await
        .expect("journal the start");

        let mut again = completion(id, &execution_id, second_row, 0);
        again.result = b"{\"n\":\"again\"}".to_vec();
        let batch = vec![
            (completion(id, &execution_id, rows[0], 0), ()),
            (again, ()),
            (completion(id, &execution_id, rows[1], 1), ()),
        ];
        let outcomes = apply_together(&pool, &batch)
            .await
            .expect("apply the batch");

        assert!(matches!(outcomes[0], CompletionOutcome::Applied));
        match &outcomes[1] {
            CompletionOutcome::AlreadyCompleted { result, attempt } => {
                assert_eq!(result, b"{\"n\":0}", "the first report's result");
                assert_eq!(*attempt, 1);
            }
            other => panic!("the second report of task-0 was {other:?}"),
        }
        assert!(matches!(outcomes[2], CompletionOutcome::Applied));
        let completed = entries(&pool, &execution_id, "TaskCompleted").await;
        let settled = entries(&pool, &execution_id, "StepCompleted").await;
        assert_eq!(
            completed,
            vec![2, 4],
            "one TaskCompleted per task, in order"
        );
        assert_eq!(settled, vec![3, 5], "one StepCompleted per task, in order");
        let second: String = sqlx::query_scalar("SELECT status FROM task_executions WHERE id = $1")
            .bind(second_row)
            .fetch_one(&pool)
            .await
            .expect("read the re-driven row");
        assert_eq!(second, "completed", "the re-driven row is finished too");

        clean_up(&pool, id, &execution_id).await;
    }
}
