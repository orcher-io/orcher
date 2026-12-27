//! An actor instance's state takes writes only from the exclusive operation
//! holding it (V126): the one a worker took last. Requires PostgreSQL.

use orcher_storage::repositories::domains::actor::{
    is_superseded, ActorReadyOperationRepository, HeldStateWrites, ReadyOperationRow, WriteFor,
};
use sqlx::PgPool;
use uuid::Uuid;

const NAMESPACE: &str = "default";
/// The proto's `OperationMode` values.
const EXCLUSIVE: i32 = 1;
const SHARED: i32 = 2;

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

/// Offer one operation on `actor`/`key` in `mode`, and claim it as a worker
/// would; returns its id.
async fn take(repo: &ActorReadyOperationRepository, actor: &str, key: &str, mode: i32) -> String {
    let operation_id = format!("node-test.{}", Uuid::new_v4());
    repo.offer(&ReadyOperationRow {
        operation_id: operation_id.clone(),
        owner_node: "node-test".to_string(),
        organization_id: None,
        namespace: NAMESPACE.to_string(),
        actor_name: actor.to_string(),
        operation: "op".to_string(),
        key: key.to_string(),
        payload: Vec::new(),
        mode,
        execution_id: Uuid::new_v4().to_string(),
        metadata: Default::default(),
        priority: 0,
        seq: None,
    })
    .await
    .expect("offer");
    let claimed = repo
        .claim(
            None,
            NAMESPACE,
            &[(actor.to_string(), "op".to_string())],
            &[],
            1,
        )
        .await
        .expect("claim");
    assert_eq!(claimed.len(), 1, "the offered operation is claimed");
    assert_eq!(claimed[0].operation_id, operation_id);
    operation_id
}

fn write<'a>(actor: &'a str, key: &'a str, operation_id: &'a str) -> WriteFor<'a> {
    WriteFor {
        organization_id: None,
        namespace: NAMESPACE,
        actor_name: actor,
        key,
        operation_id,
    }
}

fn state_key(actor: &str, key: &str) -> String {
    format!("{actor}:{key}:value")
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_replaced_operation_cannot_write_over_the_one_that_took_the_instance() {
    let pool = pool().await;
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let writes = HeldStateWrites::new(pool.clone());
    let actor = format!("held-{}", Uuid::new_v4().simple());

    let first = take(&repo, &actor, "k", EXCLUSIVE).await;
    writes
        .upsert(
            &write(&actor, "k", &first),
            state_key(&actor, "k"),
            b"1".to_vec(),
        )
        .await
        .expect("the holder writes");

    // A second engine admitted another operation on the instance, and a
    // worker took it while the first still ran.
    let second = take(&repo, &actor, "k", EXCLUSIVE).await;
    let refused = writes
        .upsert(
            &write(&actor, "k", &first),
            state_key(&actor, "k"),
            b"2".to_vec(),
        )
        .await
        .expect_err("the replaced operation's write is refused");
    assert!(is_superseded(&refused), "refused as superseded: {refused}");
    let refused = writes
        .delete(&write(&actor, "k", &first), &state_key(&actor, "k"))
        .await
        .expect_err("so is its delete");
    assert!(is_superseded(&refused), "refused as superseded: {refused}");

    let state = writes
        .upsert(
            &write(&actor, "k", &second),
            state_key(&actor, "k"),
            b"3".to_vec(),
        )
        .await
        .expect("the operation holding it writes");
    assert_eq!(state.value, b"3".to_vec());
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_shared_operation_leaves_the_holder_and_instances_are_apart() {
    let pool = pool().await;
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let writes = HeldStateWrites::new(pool.clone());
    let actor = format!("held-{}", Uuid::new_v4().simple());

    let exclusive = take(&repo, &actor, "k", EXCLUSIVE).await;
    // A read taken after it does not replace it.
    take(&repo, &actor, "k", SHARED).await;
    // Nor does an operation on another instance.
    take(&repo, &actor, "other", EXCLUSIVE).await;
    writes
        .upsert(
            &write(&actor, "k", &exclusive),
            state_key(&actor, "k"),
            b"1".to_vec(),
        )
        .await
        .expect("the exclusive operation still holds its instance");
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn an_instance_no_operation_was_recorded_on_takes_writes() {
    let pool = pool().await;
    let writes = HeldStateWrites::new(pool.clone());
    let actor = format!("held-{}", Uuid::new_v4().simple());
    // Taken by an engine older than V126: nothing is recorded.
    let state = writes
        .upsert(
            &write(&actor, "k", "node-old.any"),
            state_key(&actor, "k"),
            b"1".to_vec(),
        )
        .await
        .expect("accepted as before");
    assert_eq!(state.value, b"1".to_vec());
}
