//! Actor streams: an exclusive actor operation appends chunks to its
//! instance's streams, and a client reads them from an offset across every
//! operation. Offsets are dense per stream over the instance's life, a resent
//! append stores nothing twice, only an operation holding its instance alone
//! may append, a read narrowed to one operation says when that operation is
//! done, and old chunks are trimmed with the stream saying where it now
//! starts.
//!
//! Requires PostgreSQL. The schema is created by the engine's own migration
//! runner. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test actor_streams -- --ignored --test-threads=1
//! ```

// Helpers return `tonic::Status`, the error the engine's gRPC services answer with.
#![allow(clippy::result_large_err)]

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use orcher_core::actor::router::OperationResult;
use orcher_core::actor::{ActorRouter, ActorStreamSettings, ActorStreams};
use orcher_proto::orcher::v1::{
    ActorWriter, AppendRunStreamRequest, OperationMode, Payload, ReadActorStreamRequest,
    ReadActorStreamResponse, RunStreamAppend,
};
use orcher_storage::repositories::domains::actor::ActorStreamRepository;
use sqlx::PgPool;
use tonic::metadata::MetadataMap;
use tonic::Code;
use uuid::Uuid;

const ACTOR: &str = "Conversation";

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
                .expect("migrate the test database");
        })
        .await;
    pool
}

struct Engine {
    router: Arc<ActorRouter>,
    streams: Arc<ActorStreams>,
    pool: PgPool,
}

async fn engine() -> Engine {
    let pool = pool().await;
    let router = Arc::new(ActorRouter::new());
    let streams = Arc::new(ActorStreams::new(
        router.clone(),
        ActorStreamRepository::new(pool.clone()),
        ActorStreamSettings::default(),
    ));
    Engine {
        router,
        streams,
        pool,
    }
}

/// A key no other test uses.
fn instance() -> String {
    format!("conv-{}", Uuid::new_v4())
}

/// Invoke `operation` on `key` and take it as a worker would, returning its
/// id and the invoker's answer.
async fn run_operation(
    engine: &Engine,
    key: &str,
    mode: OperationMode,
) -> (
    String,
    tokio::sync::oneshot::Receiver<orcher_core::actor::router::OperationAnswer>,
) {
    let (id, answer) = engine
        .router
        .invoke_operation(
            ACTOR.to_string(),
            key.to_string(),
            "turn".to_string(),
            Vec::new(),
            mode,
            format!("exec-{key}"),
            HashMap::new(),
        )
        .await
        .expect("invoke");
    let handlers: HashSet<(String, String)> = [(ACTOR.to_string(), "turn".to_string())].into();
    let taken = engine
        .router
        .poll_operations("svc-1", 10, Duration::from_secs(5), &handlers)
        .await
        .expect("poll");
    assert!(
        taken
            .iter()
            .any(|op| op.operation_id == id && op.attempt == 1),
        "the operation is handed out as attempt 1"
    );
    (id, answer)
}

async fn complete(engine: &Engine, operation_id: &str) {
    engine
        .router
        .complete_operation(
            operation_id.to_string(),
            OperationResult::success(b"{}".to_vec(), 1),
        )
        .await
        .expect("complete");
}

fn chunk(stream: &str, sequence: u64, text: &str) -> RunStreamAppend {
    RunStreamAppend {
        stream: stream.to_string(),
        sequence,
        data: Some(Payload {
            data: text.as_bytes().to_vec(),
            metadata: [("encoding".to_string(), b"json".to_vec())].into(),
        }),
    }
}

async fn append(
    engine: &Engine,
    operation_id: &str,
    appends: Vec<RunStreamAppend>,
) -> Result<Vec<u64>, tonic::Status> {
    engine
        .streams
        .append(
            None,
            &MetadataMap::new(),
            AppendRunStreamRequest {
                identity: "svc".to_string(),
                actor: Some(ActorWriter {
                    service_id: "svc-1".to_string(),
                    operation_id: operation_id.to_string(),
                    attempt: 1,
                }),
                appends,
                ..Default::default()
            },
            Instant::now(),
        )
        .await
        .map(|response| response.offsets)
}

async fn read(
    engine: &Engine,
    key: &str,
    offset: u64,
    operation_id: &str,
    wait: Duration,
) -> ReadActorStreamResponse {
    engine
        .streams
        .read(
            None,
            &MetadataMap::new(),
            ReadActorStreamRequest {
                actor_name: ACTOR.to_string(),
                key: key.to_string(),
                offset,
                operation_id: operation_id.to_string(),
                wait: Some(wait.try_into().unwrap()),
                ..Default::default()
            },
            Instant::now(),
        )
        .await
        .expect("read")
}

fn texts(response: &ReadActorStreamResponse) -> Vec<String> {
    response
        .chunks
        .iter()
        .map(|c| String::from_utf8(c.data.as_ref().unwrap().data.clone()).unwrap())
        .collect()
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn offsets_run_on_across_operations_and_a_resend_stores_nothing_twice() {
    let engine = engine().await;
    let key = instance();

    let (first, _answer) = run_operation(&engine, &key, OperationMode::Exclusive).await;
    let sent = vec![chunk("", 1, "\"Hel\""), chunk("", 2, "\"lo\"")];
    assert_eq!(append(&engine, &first, sent.clone()).await.unwrap(), [0, 1]);
    assert_eq!(
        append(&engine, &first, sent).await.unwrap(),
        [0, 1],
        "a resent append gets the offsets it got the first time"
    );
    complete(&engine, &first).await;

    let (second, _answer) = run_operation(&engine, &key, OperationMode::Exclusive).await;
    assert_eq!(
        append(&engine, &second, vec![chunk("", 1, "\"Again\"")])
            .await
            .unwrap(),
        [2],
        "the next operation's chunks follow the first's: the stream is the instance's"
    );

    let all = read(&engine, &key, 0, "", Duration::ZERO).await;
    assert_eq!(texts(&all), ["\"Hel\"", "\"lo\"", "\"Again\""]);
    assert_eq!(all.chunks[0].operation_id, first);
    assert_eq!(all.chunks[2].operation_id, second);
    assert_eq!(all.next_offset, 3);
    assert_eq!(all.first_available_offset, 0);
    assert!(!all.operation_closed, "an unnarrowed read never closes");

    // Another instance's stream is its own.
    let other = read(&engine, &instance(), 0, "", Duration::ZERO).await;
    assert!(other.chunks.is_empty());
    assert_eq!(other.next_offset, 0);
    complete(&engine, &second).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn only_a_running_exclusive_operation_appends() {
    let engine = engine().await;
    let key = instance();

    let (shared, _answer) = run_operation(&engine, &key, OperationMode::Shared).await;
    let refused = append(&engine, &shared, vec![chunk("", 1, "\"no\"")])
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    complete(&engine, &shared).await;

    let (ended, _answer) = run_operation(&engine, &key, OperationMode::Exclusive).await;
    complete(&engine, &ended).await;
    let refused = append(&engine, &ended, vec![chunk("", 1, "\"late\"")])
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);

    let refused = append(&engine, "node-x.unknown", vec![chunk("", 1, "\"?\"")])
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);

    let all = read(&engine, &key, 0, "", Duration::ZERO).await;
    assert!(all.chunks.is_empty(), "nothing refused was stored");
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_read_narrowed_to_an_operation_closes_once_it_ends() {
    let engine = engine().await;
    let key = instance();

    let (earlier, _answer) = run_operation(&engine, &key, OperationMode::Exclusive).await;
    append(&engine, &earlier, vec![chunk("", 1, "\"old\"")])
        .await
        .unwrap();
    complete(&engine, &earlier).await;

    let (turn, _answer) = run_operation(&engine, &key, OperationMode::Exclusive).await;
    append(&engine, &turn, vec![chunk("", 1, "\"Hi\"")])
        .await
        .unwrap();

    let running = read(&engine, &key, 0, &turn, Duration::ZERO).await;
    assert_eq!(texts(&running), ["\"Hi\""], "only the turn's chunks");
    assert!(!running.operation_closed, "the turn is still running");
    assert_eq!(running.next_offset, 2);

    // A waiting read is woken by the turn ending, not by the 2-second look.
    let waiting = {
        let streams = engine.streams.clone();
        let key = key.clone();
        let turn = turn.clone();
        tokio::spawn(async move {
            let started = Instant::now();
            let response = streams
                .read(
                    None,
                    &MetadataMap::new(),
                    ReadActorStreamRequest {
                        actor_name: ACTOR.to_string(),
                        key,
                        offset: 2,
                        operation_id: turn,
                        wait: Some(Duration::from_secs(30).try_into().unwrap()),
                        ..Default::default()
                    },
                    Instant::now(),
                )
                .await
                .expect("read");
            (response, started.elapsed())
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    complete(&engine, &turn).await;
    let (closed, waited) = waiting.await.unwrap();
    assert!(closed.operation_closed);
    assert!(closed.chunks.is_empty());
    assert!(
        waited < Duration::from_millis(1500),
        "woken by the end, after {waited:?}"
    );

    // Read from the start, the ended turn answers with its chunks and closes.
    let whole = read(&engine, &key, 0, &turn, Duration::ZERO).await;
    assert_eq!(texts(&whole), ["\"Hi\""]);
    assert!(whole.operation_closed);
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn a_waiting_read_is_woken_by_the_next_append() {
    let engine = engine().await;
    let key = instance();
    let (turn, _answer) = run_operation(&engine, &key, OperationMode::Exclusive).await;

    let waiting = {
        let streams = engine.streams.clone();
        let key = key.clone();
        tokio::spawn(async move {
            let started = Instant::now();
            let response = streams
                .read(
                    None,
                    &MetadataMap::new(),
                    ReadActorStreamRequest {
                        actor_name: ACTOR.to_string(),
                        key,
                        wait: Some(Duration::from_secs(30).try_into().unwrap()),
                        ..Default::default()
                    },
                    Instant::now(),
                )
                .await
                .expect("read");
            (response, started.elapsed())
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    append(&engine, &turn, vec![chunk("", 1, "\"tok\"")])
        .await
        .unwrap();
    let (response, waited) = waiting.await.unwrap();
    assert_eq!(texts(&response), ["\"tok\""]);
    assert!(
        waited < Duration::from_millis(1500),
        "woken by the append, after {waited:?}"
    );
    complete(&engine, &turn).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn old_chunks_are_trimmed_and_a_read_says_where_the_stream_starts() {
    let engine = engine().await;
    let key = instance();
    let (turn, _answer) = run_operation(&engine, &key, OperationMode::Exclusive).await;
    let five: Vec<_> = (1..=5).map(|i| chunk("", i, &i.to_string())).collect();
    append(&engine, &turn, five).await.unwrap();

    let repository = ActorStreamRepository::new(engine.pool.clone());
    // By count: keep the last 3 of 5.
    repository
        .trim(Duration::from_secs(3600), 3)
        .await
        .expect("trim");
    let after = read(&engine, &key, 0, "", Duration::ZERO).await;
    assert_eq!(after.first_available_offset, 2);
    assert_eq!(texts(&after), ["3", "4", "5"]);
    assert_eq!(after.chunks[0].offset, 2);

    // By age: chunks older than the cutoff go, and offsets carry on.
    sqlx::query(
        "UPDATE actor_stream_chunks SET appended_at = NOW() - INTERVAL '2 hours' \
         WHERE stream_id = (SELECT id FROM actor_streams WHERE actor_key = $1) \
           AND chunk_offset < 4",
    )
    .bind(&key)
    .execute(&engine.pool)
    .await
    .unwrap();
    repository
        .trim(Duration::from_secs(3600), 1000)
        .await
        .expect("trim");
    let after = read(&engine, &key, 0, "", Duration::ZERO).await;
    assert_eq!(after.first_available_offset, 4);
    assert_eq!(texts(&after), ["5"]);
    assert_eq!(
        append(&engine, &turn, vec![chunk("", 6, "6")])
            .await
            .unwrap(),
        [5],
        "offsets carry on after a trim"
    );
    complete(&engine, &turn).await;
}
