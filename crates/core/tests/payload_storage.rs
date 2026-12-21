//! External payload storage: a payload too large to travel inline is stored
//! in chunks and fetched back, by key, within its namespace. A run whose
//! journal carries a reference to it, or an actor state that does, keeps it;
//! one nothing refers to is collected once its grace period is over.
//!
//! Requires PostgreSQL. The schema is created by the engine's own migration
//! runner. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test payload_storage -- --ignored --test-threads=1
//! ```

// Helpers return `tonic::Status`, the error the engine's gRPC services answer with.
#![allow(clippy::result_large_err)]

use std::sync::Arc;

use orcher_core::payloads::{PayloadServiceImpl, PayloadStorage, PayloadStorageSettings};
use orcher_proto::orcher::v1::payload_service_client::PayloadServiceClient;
use orcher_proto::orcher::v1::{
    store_payload_request::Part, DescribePayloadStorageRequest, FetchPayloadRequest,
    StorePayloadHeader, StorePayloadRequest, StorePayloadResponse,
};
use orcher_storage::repositories::domains::journal::JournalRepository;
use orcher_storage::schema::types::journal::JournalEntry;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tonic::transport::Channel;
use tonic::Code;
use uuid::Uuid;

async fn pool() -> PgPool {
    let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
        "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
    });
    let pool = PgPool::connect(&url)
        .await
        .expect("connect to the test database");
    static MIGRATED: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();
    MIGRATED
        .get_or_init(|| async {
            orcher_storage::setup::run_migrations(&pool)
                .await
                .expect("apply migrations");
        })
        .await;
    pool
}

/// A payload service on a local port, over `backend`, and a client of it.
async fn serve(
    pool: &PgPool,
    backend: &str,
    grace_secs: u64,
) -> (PayloadServiceClient<Channel>, Arc<PayloadStorage>) {
    let storage = Arc::new(
        PayloadStorage::new(
            PayloadStorageSettings {
                backend: backend.to_string(),
                unreferenced_grace_secs: grace_secs,
                ..Default::default()
            },
            pool.clone(),
            vec![pool.clone()],
        )
        .expect("payload storage"),
    );
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let service = PayloadServiceImpl::new(storage.clone()).into_server();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(service)
            .serve(addr),
    );
    let endpoint = format!("http://{addr}");
    for _ in 0..50 {
        if let Ok(client) = PayloadServiceClient::connect(endpoint.clone()).await {
            return (client, storage);
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("the payload service did not come up");
}

fn bytes(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
        .collect()
}

fn sha256(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

async fn store(
    client: &mut PayloadServiceClient<Channel>,
    namespace: &str,
    data: &[u8],
    declared_sha256: &str,
) -> Result<StorePayloadResponse, tonic::Status> {
    let mut messages = vec![StorePayloadRequest {
        part: Some(Part::Header(StorePayloadHeader {
            namespace: namespace.to_string(),
            size: data.len() as u64,
            sha256: declared_sha256.to_string(),
        })),
    }];
    for chunk in data.chunks(1024 * 1024) {
        messages.push(StorePayloadRequest {
            part: Some(Part::Chunk(chunk.to_vec())),
        });
    }
    client
        .store_payload(futures::stream::iter(messages))
        .await
        .map(|r| r.into_inner())
}

async fn fetch(
    client: &mut PayloadServiceClient<Channel>,
    namespace: &str,
    key: &str,
    offset: u64,
) -> Result<(u64, Vec<u8>), tonic::Status> {
    let mut stream = client
        .fetch_payload(FetchPayloadRequest {
            namespace: namespace.to_string(),
            key: key.to_string(),
            offset,
        })
        .await?
        .into_inner();
    let mut size = 0;
    let mut data = Vec::new();
    while let Some(message) = stream.message().await? {
        if message.size > 0 {
            size = message.size;
        }
        data.extend_from_slice(&message.chunk);
    }
    Ok((size, data))
}

fn namespace() -> String {
    format!("payloads-{}", Uuid::new_v4().simple())
}

async fn round_trip(backend: &str) {
    let pool = pool().await;
    let (mut client, _) = serve(&pool, backend, 3600).await;
    let ns = namespace();
    let data = bytes(2 * 1024 * 1024 + 512 * 1024, 7);

    let stored = store(&mut client, &ns, &data, &sha256(&data))
        .await
        .unwrap();
    let reference = stored.reference.unwrap();
    assert_eq!(reference.key, format!("sha256:{}", sha256(&data)));
    assert_eq!(reference.size, data.len() as u64);
    assert!(!stored.already_stored);

    let again = store(&mut client, &ns, &data, &sha256(&data))
        .await
        .unwrap();
    assert!(again.already_stored, "the same bytes are stored once");

    let (size, fetched) = fetch(&mut client, &ns, &reference.key, 0).await.unwrap();
    assert_eq!(size, data.len() as u64);
    assert!(fetched == data, "the bytes come back as stored");

    let (_, rest) = fetch(&mut client, &ns, &reference.key, 1_500_000)
        .await
        .unwrap();
    assert!(rest == data[1_500_000..], "a fetch resumes from its offset");

    let elsewhere = fetch(&mut client, &namespace(), &reference.key, 0)
        .await
        .unwrap_err();
    assert_eq!(
        elsewhere.code(),
        Code::NotFound,
        "a key is its namespace's only"
    );
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_payload_round_trips_through_postgres() {
    round_trip("postgres").await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_payload_round_trips_through_an_object_store() {
    let dir = std::env::temp_dir().join(format!("orcher-payloads-{}", Uuid::new_v4().simple()));
    std::fs::create_dir_all(&dir).unwrap();
    round_trip(&format!("file://{}", dir.display())).await;
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn bytes_that_do_not_match_their_header_are_not_stored() {
    let pool = pool().await;
    let (mut client, _) = serve(&pool, "postgres", 3600).await;
    let ns = namespace();
    let data = bytes(4096, 1);

    let wrong_hash = store(&mut client, &ns, &data, &sha256(b"something else"))
        .await
        .unwrap_err();
    assert_eq!(wrong_hash.code(), Code::InvalidArgument);
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM payload_blobs WHERE namespace = $1")
        .bind(&ns)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(left, 0, "nothing is kept of a refused upload");

    let mut messages = vec![StorePayloadRequest {
        part: Some(Part::Header(StorePayloadHeader {
            namespace: ns.clone(),
            size: 3 * 1024 * 1024 * 1024,
            sha256: sha256(&data),
        })),
    }];
    messages.push(StorePayloadRequest {
        part: Some(Part::Chunk(data.clone())),
    });
    let too_large = client
        .store_payload(futures::stream::iter(messages))
        .await
        .unwrap_err();
    assert_eq!(too_large.code(), Code::InvalidArgument);
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn storage_that_is_off_says_so() {
    let pool = pool().await;
    let (mut client, _) = serve(&pool, "off", 3600).await;
    let described = client
        .describe_payload_storage(DescribePayloadStorageRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert!(!described.enabled);
    let refused = store(&mut client, "default", b"x", &sha256(b"x"))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
}

/// A run in `ns`, for a journal to refer to payloads from.
async fn run(pool: &PgPool, ns: &str) -> (Uuid, String) {
    let id = Uuid::new_v4();
    let execution_id = Uuid::new_v4().to_string();
    sqlx::query(
        r#"
        INSERT INTO workflow_executions (
            id, execution_id, workflow_id, workflow_name, workflow_type, workflow_version,
            namespace, task_queue, status, parameters, context, environment, progress,
            total_steps, completed_steps, failed_steps, retried_steps
        )
        VALUES ($1, $2, $3, 'big', 'big', '1.0.0', $4, 'payloads', 'running',
                '{}', '{}', '{}', '{}', 0, 0, 0, 0)
        "#,
    )
    .bind(id)
    .bind(&execution_id)
    .bind(format!("big-{}", Uuid::new_v4().simple()))
    .bind(ns)
    .execute(pool)
    .await
    .expect("insert run");
    (id, execution_id)
}

fn envelope(key: &str) -> serde_json::Value {
    serde_json::json!({
        "metadata": {"encoding": "orcher/external", "orcher-payload-key": key, "orcher-payload-size": "4096"},
        "data": ""
    })
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_payload_is_kept_while_a_run_or_an_actor_state_refers_to_it() {
    let pool = pool().await;
    let (mut client, storage) = serve(&pool, "postgres", 1).await;
    let ns = namespace();
    let journaled = bytes(4096, 2);
    let in_state = bytes(4096, 3);
    let forgotten = bytes(4096, 4);
    let mut keys = Vec::new();
    for data in [&journaled, &in_state, &forgotten] {
        keys.push(
            store(&mut client, &ns, data, &sha256(data))
                .await
                .unwrap()
                .reference
                .unwrap()
                .key,
        );
    }

    // A task result in the run's journal carries the first reference.
    let (id, execution_id) = run(&pool, &ns).await;
    JournalRepository::new(pool.clone())
        .append_next(JournalEntry::new(
            id.to_string(),
            execution_id.clone(),
            0,
            "TaskCompleted".to_string(),
            serde_json::json!({ "task_id": "fetch", "result": envelope(&keys[0]) }),
        ))
        .await
        .expect("journal the result");
    // An actor state value carries the second.
    let state_key = format!("{ns}:actor:state");
    sqlx::query("INSERT INTO actor_state (key, value) VALUES ($1, $2)")
        .bind(&state_key)
        .bind(serde_json::to_vec(&envelope(&keys[1])).unwrap())
        .execute(&pool)
        .await
        .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    // Other tests' payloads may be due too; collect until nothing is left.
    while storage.collect_unreferenced(500).await.unwrap() > 0 {}
    let kept = |key: String| {
        let pool = pool.clone();
        let ns = ns.clone();
        async move {
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM payload_blobs WHERE namespace = $1 AND payload_key = $2",
            )
            .bind(ns)
            .bind(key)
            .fetch_one(&pool)
            .await
            .unwrap()
                == 1
        }
    };
    assert!(kept(keys[0].clone()).await, "the run's payload is kept");
    assert!(
        kept(keys[1].clone()).await,
        "the actor state's payload is kept"
    );
    assert!(
        !kept(keys[2].clone()).await,
        "a payload nothing refers to is collected"
    );

    // The run and the state go; so do their payloads.
    sqlx::query("DELETE FROM workflow_executions WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM actor_state WHERE key = $1")
        .bind(&state_key)
        .execute(&pool)
        .await
        .unwrap();
    while storage.collect_unreferenced(500).await.unwrap() > 0 {}
    assert!(!kept(keys[0].clone()).await);
    assert!(!kept(keys[1].clone()).await);
}
