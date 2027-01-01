//! A resuming worker session is told whether its process's claims outlived
//! the session it resumes. Requires PostgreSQL: set TEST_DATABASE_URL and run
//! with --ignored.

use orcher_storage::repositories::domains::worker::WorkerInstanceRepository;
use sqlx::PgPool;
use uuid::Uuid;

async fn pool() -> PgPool {
    let url = std::env::var("TEST_DATABASE_URL")
        .unwrap_or_else(|_| "postgresql://postgres@localhost:5432/orcher_test".to_string());
    let pool = PgPool::connect(&url).await.expect("connect");
    orcher_storage::setup::run_migrations(&pool)
        .await
        .expect("migrate");
    pool
}

/// A process known here resumes until its claims are released, and a session
/// it opens after that release resumes again; one never recorded does not.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_session_resumes_until_its_process_is_released() {
    let pool = pool().await;
    let instances = WorkerInstanceRepository::new(pool.clone());
    let organization = Uuid::new_v4();
    let instance = format!("resume-{}", Uuid::new_v4());
    let open = |resumes: Option<i64>| {
        let instances = instances.clone();
        let instance = instance.clone();
        async move {
            instances
                .open_session(organization, "default", &instance, "worker@host", resumes)
                .await
                .expect("open a session")
        }
    };

    let (first, resumed) = open(None).await;
    assert!(!resumed, "a new session resumed something");
    let (_, resumed) = open(Some(first)).await;
    assert!(
        resumed,
        "nothing was released, yet the session did not resume"
    );

    let gone = instances
        .not_seen_since(
            &[(organization, "default".to_string(), instance.clone(), 0.0)],
            None,
        )
        .await
        .expect("judge the process gone");
    assert_eq!(gone.len(), 1);
    let (second, resumed) = open(Some(first)).await;
    assert!(!resumed, "resumed a session whose claims were released");
    let (_, resumed) = open(Some(second)).await;
    assert!(resumed, "a session opened after the release did not resume");

    let (_, resumed) = instances
        .open_session(
            organization,
            "default",
            &format!("never-{}", Uuid::new_v4()),
            "w",
            Some(first),
        )
        .await
        .expect("open a session");
    assert!(!resumed, "a process never recorded resumed");

    sqlx::query("DELETE FROM worker_instances WHERE organization_id = $1")
        .bind(organization)
        .execute(&pool)
        .await
        .expect("clean up");
}
