//! A timer whose fire fails is retried after a backoff, until it fires.
//!
//! A failed fire used to put the timer straight back, due at once, and the
//! processor claimed it again on its next pass: a fault lasting a moment spent
//! all three attempts in milliseconds, the timer ended failed, and the
//! workflow parked on it never woke (orcher-io/orcher#45).
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test timer_retry -- --ignored --test-threads=1
//! ```

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use orcher_common::error::OrcherError;
use orcher_common::types::time::Timestamptz;
use orcher_core::engine::dispatch::PollingManager;
use orcher_core::engine::processors::{TimerProcessor, TimerProcessorConfig};
use orcher_core::engine::queues::{TimerQueue, TimerTask};
use orcher_core::services::TimerExecutionService;
use orcher_core::workflows::JournalService;
use orcher_storage::repositories::domains::coordination::TimerRepository;
use orcher_storage::repositories::domains::journal::JournalRepository;
use orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository;
use orcher_storage::schema::types::coordination::TimerTaskType;
use sqlx::PgPool;
use uuid::Uuid;

async fn pool() -> PgPool {
    let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
        "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
    });
    let pool = PgPool::connect(&url)
        .await
        .expect("connect to the test database");
    orcher_storage::setup::run_migrations(&pool)
        .await
        .expect("apply migrations");
    pool
}

/// A timer due now, in an organization of its own so only this test claims it.
async fn due_timer(timers: &TimerRepository) -> (Uuid, Uuid) {
    let organization = Uuid::new_v4();
    let timer = timers
        .create(TimerTask::new_with_org(
            organization,
            Uuid::new_v4(),
            TimerTaskType::FireTimer,
            serde_json::json!({ "timer_name": "nap" }),
            Timestamptz::now(),
        ))
        .await
        .expect("create the timer");
    (organization, timer.task_id)
}

/// The timer's status, attempts, and seconds until it is due.
async fn timer_state(pool: &PgPool, task_id: Uuid) -> (String, i32, f64) {
    sqlx::query_as(
        "SELECT status, attempt_count, EXTRACT(EPOCH FROM fire_at - NOW())::float8 \
         FROM timer_queue WHERE task_id = $1",
    )
    .bind(task_id)
    .fetch_one(pool)
    .await
    .expect("read the timer")
}

async fn make_due(pool: &PgPool, task_id: Uuid) {
    sqlx::query("UPDATE timer_queue SET fire_at = NOW() WHERE task_id = $1")
        .bind(task_id)
        .execute(pool)
        .await
        .expect("make the timer due");
}

async fn forget(pool: &PgPool, task_id: Uuid) {
    let _ = sqlx::query("DELETE FROM timer_queue WHERE task_id = $1")
        .bind(task_id)
        .execute(pool)
        .await;
}

/// Each failed attempt puts the timer back due after a backoff that doubles
/// from a second, spread by a fifth either way, and capped at five minutes;
/// it is still pending after more attempts than it used to be allowed.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_failed_fire_is_retried_after_a_growing_backoff() {
    let pool = pool().await;
    let timers = TimerRepository::new(Arc::new(pool.clone()));
    let (organization, task_id) = due_timer(&timers).await;

    for attempt in 1..=5 {
        let claimed = timers
            .claim_ready_tasks(Some(organization), 10)
            .await
            .expect("claim");
        assert_eq!(claimed.len(), 1, "attempt {attempt}");
        assert!(timers
            .fail(
                task_id,
                claimed[0].attempt_count,
                "the database blinked".to_string()
            )
            .await
            .expect("fail the fire"));

        let (status, attempts, due_in) = timer_state(&pool, task_id).await;
        assert_eq!(status, "pending", "attempt {attempt}");
        assert_eq!(attempts, attempt);
        let backoff = f64::from(1 << (attempt - 1));
        assert!(
            due_in > backoff * 0.8 - 0.2 && due_in <= backoff * 1.2,
            "attempt {attempt}: due in {due_in}s, backoff {backoff}s"
        );
        // Not handed out again before it is due.
        assert!(timers
            .claim_ready_tasks(Some(organization), 10)
            .await
            .expect("claim")
            .is_empty());
        make_due(&pool, task_id).await;
    }

    sqlx::query("UPDATE timer_queue SET attempt_count = 40 WHERE task_id = $1")
        .bind(task_id)
        .execute(&pool)
        .await
        .expect("age the timer");
    let claimed = timers
        .claim_ready_tasks(Some(organization), 10)
        .await
        .expect("claim");
    timers
        .fail(task_id, claimed[0].attempt_count, "still down".to_string())
        .await
        .expect("fail the fire");
    let (status, _, due_in) = timer_state(&pool, task_id).await;
    assert_eq!(status, "pending");
    assert!(due_in > 240.0 - 1.0 && due_in <= 360.0, "due in {due_in}s");

    forget(&pool, task_id).await;
}

/// A fire whose claim the stuck-timer sweep took back leaves the timer to
/// whoever holds it now.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_fire_that_lost_its_claim_leaves_the_timer_alone() {
    let pool = pool().await;
    let timers = TimerRepository::new(Arc::new(pool.clone()));
    let (organization, task_id) = due_timer(&timers).await;
    let ours = timers
        .claim_ready_tasks(Some(organization), 10)
        .await
        .expect("claim")[0]
        .attempt_count;
    release_claim(&pool, task_id).await;

    assert!(!timers
        .fail(task_id, ours, "late".to_string())
        .await
        .expect("fail the fire"));
    let (status, _, due_in) = timer_state(&pool, task_id).await;
    assert_eq!(status, "pending");
    assert!(due_in <= 0.0, "the timer was pushed back: due in {due_in}s");

    forget(&pool, task_id).await;
}

/// The stuck-timer sweep's release, as a test can do it at once.
async fn release_claim(pool: &PgPool, task_id: Uuid) {
    sqlx::query(
        "UPDATE timer_queue SET status = 'pending', processing_started_at = NULL \
         WHERE task_id = $1",
    )
    .bind(task_id)
    .execute(pool)
    .await
    .expect("release the claim");
}

/// A fire or a stop whose claim the stuck-timer sweep took back, and that
/// another processor has claimed again since, leaves the new claim alone.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_claim_taken_again_is_not_released_by_the_old_one() {
    let pool = pool().await;
    let timers = TimerRepository::new(Arc::new(pool.clone()));
    let (organization, task_id) = due_timer(&timers).await;
    let old = timers
        .claim_ready_tasks(Some(organization), 10)
        .await
        .expect("claim")[0]
        .attempt_count;
    release_claim(&pool, task_id).await;
    let new = timers
        .claim_ready_tasks(Some(organization), 10)
        .await
        .expect("claim again");
    assert_eq!(new.len(), 1);

    assert_eq!(
        timers.put_back(&[(task_id, old)]).await.expect("put back"),
        0,
        "the old claim put nothing back"
    );
    assert!(!timers
        .fail(task_id, old, "late".to_string())
        .await
        .expect("fail the fire"));
    let (status, attempts, _) = timer_state(&pool, task_id).await;
    assert_eq!(status, "processing", "still the new claim's");
    assert_eq!(attempts, new[0].attempt_count);

    assert_eq!(
        timers
            .put_back(&[(task_id, new[0].attempt_count)])
            .await
            .expect("put back"),
        1,
        "the new claim puts it back"
    );
    let (status, _, _) = timer_state(&pool, task_id).await;
    assert_eq!(status, "pending");

    forget(&pool, task_id).await;
}

/// The processor does not hand a failed timer out again at once, and fires it
/// when it is retried.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn the_processor_retries_a_failed_fire_later_and_fires_it() {
    let pool = pool().await;
    let timers = Arc::new(TimerRepository::new(Arc::new(pool.clone())));
    let (_, task_id) = due_timer(&timers).await;

    let processor = Arc::new(TimerProcessor::new(
        TimerQueue::new(timers.clone()),
        TimerProcessorConfig {
            max_sleep_duration: Duration::from_millis(50),
            ..TimerProcessorConfig::default()
        },
    ));
    let fires = Arc::new(AtomicUsize::new(0));
    let counted = fires.clone();
    processor
        .clone()
        .start(move |timer: TimerTask| {
            let counted = counted.clone();
            Box::pin(async move {
                if timer.task_id != task_id {
                    // Another test's timer; leave it be.
                    return Err(OrcherError::internal("not this test's timer"));
                }
                if counted.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err(OrcherError::internal("the database blinked"))
                } else {
                    Ok(())
                }
            })
        })
        .await
        .expect("start the processor");

    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(
        fires.load(Ordering::SeqCst),
        1,
        "retried before its backoff"
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while timer_state(&pool, task_id).await.0 != "completed" {
        assert!(tokio::time::Instant::now() < deadline, "never fired");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(fires.load(Ordering::SeqCst), 2);

    processor.shutdown().await;
    forget(&pool, task_id).await;
}

/// A timer whose workflow no longer exists has nothing to resume: its fire
/// succeeds rather than being retried for good.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_timer_whose_workflow_is_gone_is_done() {
    let pool = pool().await;
    let executions = Arc::new(WorkflowExecutionRepository::new(pool.clone()));
    let journal = Arc::new(JournalRepository::new(pool.clone()));
    let service = TimerExecutionService::new(
        executions.clone(),
        Arc::new(JournalService::new(journal.clone())),
        Arc::new(PollingManager::new(executions, journal, 300)),
    );
    service
        .execute_task(TimerTask::new(
            Uuid::new_v4(),
            TimerTaskType::FireTimer,
            serde_json::json!({ "timer_name": "nap" }),
            Timestamptz::now(),
        ))
        .await
        .expect("a fire for a workflow that is gone");
}

/// Timers falling due together fire concurrently. Fired one after another,
/// each waited for the round trips of every timer claimed ahead of it, and a
/// burst of a thousand took six seconds to fire.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore] // Requires PostgreSQL
async fn timers_due_together_fire_concurrently() {
    const TIMERS: usize = 32;
    const FIRE_TAKES: Duration = Duration::from_millis(200);
    let pool = pool().await;
    let timers = Arc::new(TimerRepository::new(Arc::new(pool.clone())));
    let mut ours = std::collections::HashSet::new();
    for _ in 0..TIMERS {
        ours.insert(due_timer(&timers).await.1);
    }
    let ours = Arc::new(ours);

    let processor = Arc::new(TimerProcessor::new(
        TimerQueue::new(timers.clone()),
        TimerProcessorConfig {
            max_sleep_duration: Duration::from_millis(50),
            ..TimerProcessorConfig::default()
        },
    ));
    let running = Arc::new(AtomicUsize::new(0));
    let most_at_once = Arc::new(AtomicUsize::new(0));
    let (fired, counted, seen) = (ours.clone(), running.clone(), most_at_once.clone());
    let started = tokio::time::Instant::now();
    processor
        .clone()
        .start(move |timer: TimerTask| {
            let (fired, counted, seen) = (fired.clone(), counted.clone(), seen.clone());
            Box::pin(async move {
                if !fired.contains(&timer.task_id) {
                    // Another test's timer; leave it be.
                    return Err(OrcherError::internal("not this test's timer"));
                }
                let now = counted.fetch_add(1, Ordering::SeqCst) + 1;
                seen.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(FIRE_TAKES).await;
                counted.fetch_sub(1, Ordering::SeqCst);
                Ok(())
            })
        })
        .await
        .expect("start the processor");

    // One after another they take TIMERS × FIRE_TAKES, 6.4s.
    let deadline = started + FIRE_TAKES * (TIMERS as u32) / 2;
    loop {
        let completed: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM timer_queue WHERE task_id = ANY($1) AND status = 'completed'",
        )
        .bind(ours.iter().copied().collect::<Vec<_>>())
        .fetch_one(&pool)
        .await
        .expect("count fired timers");
        if completed == TIMERS as i64 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{completed} of {TIMERS} timers fired by {:?}: they fire one at a time",
            started.elapsed()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        most_at_once.load(Ordering::SeqCst) > 1,
        "no two timers fired at once"
    );

    processor.shutdown().await;
    for task_id in ours.iter() {
        forget(&pool, *task_id).await;
    }
}

/// A processor told to stop finishes the timer it is firing and puts back,
/// due as they were and with no attempt counted, the timers it claimed and
/// had not fired, instead of leaving them claimed until the stuck-timer
/// sweep finds them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore] // Requires PostgreSQL
async fn a_stopping_processor_puts_back_the_timers_it_did_not_fire() {
    const TIMERS: usize = 6;
    let pool = pool().await;
    let timers = Arc::new(TimerRepository::new(Arc::new(pool.clone())));
    let mut ours = Vec::new();
    for _ in 0..TIMERS {
        ours.push(due_timer(&timers).await.1);
    }
    let ours = Arc::new(ours);

    let processor = Arc::new(TimerProcessor::new(
        TimerQueue::new(timers.clone()),
        TimerProcessorConfig {
            batch_size: 1000,
            concurrency: 1,
            max_sleep_duration: Duration::from_millis(50),
            ..TimerProcessorConfig::default()
        },
    ));
    let firing = Arc::new(tokio::sync::Notify::new());
    let fired = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (mine, told, record) = (ours.clone(), firing.clone(), fired.clone());
    processor
        .clone()
        .start(move |timer: TimerTask| {
            let (mine, told, record) = (mine.clone(), told.clone(), record.clone());
            Box::pin(async move {
                if !mine.contains(&timer.task_id) {
                    // Another test's timer; leave it be.
                    return Err(OrcherError::internal("not this test's timer"));
                }
                told.notify_one();
                tokio::time::sleep(Duration::from_millis(300)).await;
                record.lock().unwrap().push(timer.task_id);
                Ok(())
            })
        })
        .await
        .expect("start the processor");

    tokio::time::timeout(Duration::from_secs(10), firing.notified())
        .await
        .expect("one of the timers fires");
    processor.stop(Duration::from_secs(5)).await;

    let fired = fired.lock().unwrap().clone();
    assert_eq!(
        fired.len(),
        1,
        "the timer being fired finished, no other began"
    );
    for task_id in ours.iter() {
        let (status, attempts, due_in) = timer_state(&pool, *task_id).await;
        if fired.contains(task_id) {
            assert_eq!(status, "completed");
        } else {
            assert_eq!(status, "pending", "put back at once");
            assert_eq!(attempts, 0, "no attempt counted");
            assert!(due_in <= 0.0, "due as it was: in {due_in}s");
        }
        forget(&pool, *task_id).await;
    }
}
