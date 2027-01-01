//! An actor instance's state takes writes only from the exclusive operation
//! holding it (V126): the one a worker took last. Requires PostgreSQL.

use orcher_storage::repositories::domains::actor::{
    is_superseded, ActorHandlerRepository, ActorReadyOperationRepository, HeldStateWrites,
    ReadyOperationRow, TakenBy, WriteFor,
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

/// Claim one operation offered on `actor` for the worker `service_id`, on
/// the engine `node`; returns its id.
async fn take_for(
    repo: &ActorReadyOperationRepository,
    actor: &str,
    owner: &str,
    service_id: &str,
    node: &str,
) -> String {
    let operation_id = format!("{owner}.{}", Uuid::new_v4());
    repo.offer(&ReadyOperationRow {
        operation_id: operation_id.clone(),
        owner_node: owner.to_string(),
        organization_id: None,
        namespace: NAMESPACE.to_string(),
        actor_name: actor.to_string(),
        operation: "op".to_string(),
        key: Uuid::new_v4().to_string(),
        payload: Vec::new(),
        mode: EXCLUSIVE,
        execution_id: Uuid::new_v4().to_string(),
        metadata: Default::default(),
        priority: 0,
        seq: None,
    })
    .await
    .expect("offer");
    let claimed = repo
        .claim_for(
            None,
            NAMESPACE,
            &[(actor.to_string(), "op".to_string())],
            &[],
            1,
            &TakenBy {
                service_id: service_id.to_string(),
                node: node.to_string(),
                registration_id: "r".to_string(),
            },
        )
        .await
        .expect("claim");
    assert_eq!(claimed.len(), 1);
    operation_id
}

/// Live engines one of which records no actor worker connections, as one
/// from before V142: workers are judged by their heartbeats too.
fn before_v142() -> Vec<String> {
    vec![
        "node-a".to_string(),
        "an-engine-from-before-v142".to_string(),
    ]
}

async fn heartbeat(pool: &PgPool, service_id: &str, secs_ago: f64) {
    sqlx::query(
        "INSERT INTO actor_services (organization_id, service_id, registration_id, status, \
         last_heartbeat) VALUES ('00000000-0000-0000-0000-000000000000', $1, 'r', 1, \
         NOW() - make_interval(secs => $2))",
    )
    .bind(service_id)
    .bind(secs_ago)
    .execute(pool)
    .await
    .expect("register the worker");
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn an_operation_whose_engine_or_worker_is_gone_is_lost() {
    let pool = pool().await;
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let actor = format!("taken-{}", Uuid::new_v4().simple());
    let owner = format!("owner-{}", Uuid::new_v4().simple());
    let alive = format!("alive-{}", Uuid::new_v4().simple());
    let dead = format!("dead-{}", Uuid::new_v4().simple());
    heartbeat(&pool, &alive, 1.0).await;
    heartbeat(&pool, &dead, 120.0).await;
    let live = vec![owner.clone(), "node-a".to_string()];

    let running = take_for(&repo, &actor, &owner, &alive, "node-a").await;
    let worker_died = take_for(&repo, &actor, &owner, &dead, "node-a").await;
    let engine_left = take_for(&repo, &actor, &owner, &alive, "node-gone").await;
    let finished = take_for(&repo, &actor, &owner, &dead, "node-a").await;

    let waiting = vec![running.clone(), worker_died.clone(), engine_left.clone()];
    let mut lost = repo
        .lost(&owner, &waiting, &live, 60.0)
        .await
        .expect("lost");
    lost.sort();
    let mut expected = vec![worker_died, engine_left];
    expected.sort();
    assert_eq!(lost, expected);

    // Each is reported once, and what is no longer waited for is forgotten
    // once it was taken long enough ago to have been in the list.
    sqlx::query(
        "UPDATE actor_operation_takers SET taken_at = NOW() - interval '10 seconds' \
         WHERE operation_id LIKE $1",
    )
    .bind(format!("{owner}.%"))
    .execute(&pool)
    .await
    .expect("age the takers");
    let lost = repo
        .lost(&owner, std::slice::from_ref(&running), &live, 60.0)
        .await
        .expect("lost");
    assert!(lost.is_empty(), "{lost:?}");
    let left: Vec<String> = sqlx::query_scalar(
        "SELECT operation_id FROM actor_operation_takers WHERE operation_id LIKE $1",
    )
    .bind(format!("{owner}.%"))
    .fetch_all(&pool)
    .await
    .expect("read");
    assert_eq!(left, vec![running]);
    let _ = finished;
}

/// A taker missing from the list of operations waited for is kept while it
/// is young: the operation may have been taken after the engine read that
/// list. Forgotten, a worker that died holding it would never be seen gone.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_just_taken_operation_missing_from_the_list_keeps_its_taker() {
    let pool = pool().await;
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let actor = format!("taken-{}", Uuid::new_v4().simple());
    let owner = format!("owner-{}", Uuid::new_v4().simple());
    let dead = format!("dead-{}", Uuid::new_v4().simple());
    heartbeat(&pool, &dead, 120.0).await;
    let live = vec![owner.clone(), "node-a".to_string()];

    let just_taken = take_for(&repo, &actor, &owner, &dead, "node-a").await;
    // The engine's list was read before it was taken.
    let lost = repo.lost(&owner, &[], &live, 60.0).await.expect("lost");
    assert!(lost.is_empty(), "{lost:?}");
    // Now listed: its worker is gone, so it is lost.
    let lost = repo
        .lost(&owner, std::slice::from_ref(&just_taken), &live, 60.0)
        .await
        .expect("lost");
    assert_eq!(lost, vec![just_taken]);
}

/// A worker the engine its poll reached saw go has its operations lost at
/// once, though its heartbeat is recent; one that heartbeated after it went
/// is alive elsewhere and keeps them; and an owner's node id is matched as a
/// prefix, not a pattern.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn an_operation_whose_worker_was_seen_to_go_is_lost() {
    let pool = pool().await;
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let actor = format!("taken-{}", Uuid::new_v4().simple());
    let owner = format!("own_{}", Uuid::new_v4().simple());
    // `_` in a LIKE pattern matches any character: this one must not match.
    let lookalike = owner.replacen('_', "x", 1);
    let gone = format!("gone-{}", Uuid::new_v4().simple());
    let moved = format!("moved-{}", Uuid::new_v4().simple());
    heartbeat(&pool, &gone, 30.0).await;
    heartbeat(&pool, &moved, 0.0).await;
    let live = vec![owner.clone(), lookalike.clone(), "node-a".to_string()];

    let of_gone = take_for(&repo, &actor, &owner, &gone, "node-a").await;
    let of_moved = take_for(&repo, &actor, &owner, &moved, "node-a").await;
    let not_ours = take_for(&repo, &actor, &lookalike, &gone, "node-a").await;
    sqlx::query("UPDATE actor_operation_takers SET taken_at = NOW() - interval '10 seconds' WHERE operation_id = ANY($1)")
        .bind(vec![of_gone.clone(), of_moved.clone(), not_ours.clone()])
        .execute(&pool)
        .await
        .expect("age the takes");

    let nil = Uuid::nil();
    assert_eq!(
        repo.mark_gone("node-a", nil, &gone, "r", 2.0, 25.0, &before_v142(), 10.0)
            .await
            .expect("mark"),
        2
    );
    assert_eq!(
        repo.mark_gone("node-a", nil, &moved, "r", 2.0, 25.0, &before_v142(), 10.0)
            .await
            .expect("mark"),
        0,
        "it heartbeated after its connection closed"
    );
    let recent = format!("recent-{}", Uuid::new_v4().simple());
    heartbeat(&pool, &recent, 5.0).await;
    take_for(&repo, &actor, &owner, &recent, "node-a").await;
    sqlx::query(
        "UPDATE actor_operation_takers SET taken_at = NOW() - interval '10 seconds' \
         WHERE service_id = $1",
    )
    .bind(&recent)
    .execute(&pool)
    .await
    .expect("age the take");
    assert_eq!(
        repo.mark_gone("node-a", nil, &recent, "r", 2.0, 25.0, &before_v142(), 10.0)
            .await
            .expect("mark"),
        0,
        "heard from within the quiet window: it may have moved to another engine"
    );
    assert_eq!(
        repo.mark_gone("node-a", nil, &recent, "r", 2.0, 4.0, &before_v142(), 10.0)
            .await
            .expect("mark"),
        1,
        "not heard from since the quiet window began"
    );
    assert_eq!(
        repo.mark_gone("node-b", nil, &gone, "r", 2.0, 25.0, &before_v142(), 10.0)
            .await
            .expect("mark"),
        0,
        "only what this engine's polls took"
    );
    assert_eq!(
        repo.mark_gone("node-a", nil, &gone, "r2", 2.0, 25.0, &before_v142(), 10.0)
            .await
            .expect("mark"),
        0,
        "only under the registration that went"
    );

    let waiting = vec![of_gone.clone(), of_moved.clone(), not_ours.clone()];
    let lost = repo
        .lost(&owner, &waiting, &live, 60.0)
        .await
        .expect("lost");
    assert_eq!(lost, vec![of_gone]);
    // The lookalike's own operation is its own to report, and still there.
    let lost = repo
        .lost(&lookalike, std::slice::from_ref(&not_ours), &live, 60.0)
        .await
        .expect("lost");
    assert_eq!(lost, vec![not_ours]);
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn an_operation_of_a_worker_stopping_gracefully_is_not_lost() {
    let pool = pool().await;
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let handlers = ActorHandlerRepository::new(pool.clone());
    let actor = format!("draining-{}", Uuid::new_v4().simple());
    let owner = format!("own-{}", Uuid::new_v4().simple());
    let stopping = format!("stopping-{}", Uuid::new_v4().simple());
    let ended = format!("ended-{}", Uuid::new_v4().simple());
    let nil = Uuid::nil();
    for service in [&stopping, &ended] {
        handlers
            .register(nil, NAMESPACE, service, "r", 1, &[], None)
            .await
            .expect("register");
    }
    let of_stopping = take_for(&repo, &actor, &owner, &stopping, "node-a").await;
    let of_ended = take_for(&repo, &actor, &owner, &ended, "node-a").await;
    let live = vec![owner.clone(), "node-a".to_string()];
    let waiting = vec![of_stopping.clone(), of_ended.clone()];

    assert!(handlers
        .deregister(nil, NAMESPACE, &stopping, "r", true)
        .await
        .expect("deregister"));
    assert!(handlers
        .deregister(nil, NAMESPACE, &ended, "r", false)
        .await
        .expect("deregister"));
    let lost = repo
        .lost(&owner, &waiting, &live, 60.0)
        .await
        .expect("lost");
    assert_eq!(
        lost,
        vec![of_ended],
        "a worker finishing what it holds is not lost; one whose session ended is"
    );

    // Its polls closing does not mark it gone: it is finishing its work.
    sqlx::query(
        "UPDATE actor_operation_takers SET taken_at = NOW() - interval '10 seconds' \
         WHERE operation_id = $1",
    )
    .bind(&of_stopping)
    .execute(&pool)
    .await
    .expect("age the take");
    assert_eq!(
        repo.mark_gone(
            "node-a",
            nil,
            &stopping,
            "r",
            2.0,
            25.0,
            &before_v142(),
            10.0
        )
        .await
        .expect("mark"),
        0
    );

    // Its heartbeats keep it, and are answered as from a registered worker,
    // so it does not register again while it stops.
    sqlx::query(
        "UPDATE actor_draining_registrations SET last_heartbeat = NOW() - interval '50 seconds' \
         WHERE service_id = $1",
    )
    .bind(&stopping)
    .execute(&pool)
    .await
    .expect("age");
    assert!(handlers
        .heartbeat(nil, NAMESPACE, &stopping, 1)
        .await
        .expect("heartbeat"));
    let waiting = vec![of_stopping.clone()];
    assert!(repo
        .lost(&owner, &waiting, &live, 30.0)
        .await
        .expect("lost")
        .is_empty());

    // Once they stop, what it holds is lost.
    sqlx::query(
        "UPDATE actor_draining_registrations SET last_heartbeat = NOW() - interval '120 seconds' \
         WHERE service_id = $1",
    )
    .bind(&stopping)
    .execute(&pool)
    .await
    .expect("age");
    let lost = repo
        .lost(&owner, &waiting, &live, 60.0)
        .await
        .expect("lost");
    assert_eq!(lost, vec![of_stopping]);
}

/// A worker that named a longer heartbeat interval is taken for gone after
/// the waits scaled by it; one that named a shorter one or none, after the
/// waits as they were.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_worker_is_lost_after_waits_scaled_by_its_heartbeat_interval() {
    let pool = pool().await;
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let handlers = ActorHandlerRepository::new(pool.clone());
    let actor = format!("interval-{}", Uuid::new_v4().simple());
    let owner = format!("own-{}", Uuid::new_v4().simple());
    let nil = Uuid::nil();
    // (interval named, seconds since its last heartbeat, lost at 60 s)
    let workers = [
        (None, 40.0, false),
        (None, 70.0, true),
        (Some(2.0), 40.0, false),
        (Some(2.0), 70.0, true),
        (Some(60.0), 300.0, false),
        (Some(60.0), 400.0, true),
    ];
    let mut expected = Vec::new();
    let mut waiting = Vec::new();
    for (n, (interval, ago, gone)) in workers.into_iter().enumerate() {
        let service = format!("w{n}-{}", Uuid::new_v4().simple());
        handlers
            .register(nil, NAMESPACE, &service, "r", 1, &[], interval)
            .await
            .expect("register");
        sqlx::query(
            "UPDATE actor_services SET last_heartbeat = NOW() - make_interval(secs => $2) \
             WHERE service_id = $1",
        )
        .bind(&service)
        .bind(ago)
        .execute(&pool)
        .await
        .expect("age");
        let taken = take_for(&repo, &actor, &owner, &service, "node-a").await;
        if gone {
            expected.push(taken.clone());
        }
        waiting.push(taken);
    }
    let live = vec![owner.clone(), "node-a".to_string()];
    let mut lost = repo
        .lost(&owner, &waiting, &live, 60.0)
        .await
        .expect("lost");
    lost.sort();
    expected.sort();
    assert_eq!(lost, expected);
}

/// The interval goes with a registration ended for a worker finishing what
/// it holds, and its forgetting is scaled too.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_stopping_worker_keeps_its_heartbeat_interval() {
    let pool = pool().await;
    let handlers = ActorHandlerRepository::new(pool.clone());
    let nil = Uuid::nil();
    let slow = format!("slow-{}", Uuid::new_v4().simple());
    let quick = format!("quick-{}", Uuid::new_v4().simple());
    for (service, interval) in [(&slow, Some(60.0)), (&quick, Some(1.0))] {
        handlers
            .register(nil, NAMESPACE, service, "r", 1, &[], interval)
            .await
            .expect("register");
        assert!(handlers
            .deregister(nil, NAMESPACE, service, "r", true)
            .await
            .expect("deregister"));
    }
    let kept: Vec<(String, Option<f64>)> = sqlx::query_as(
        "SELECT service_id, heartbeat_interval_secs FROM actor_draining_registrations \
         WHERE service_id = ANY($1) ORDER BY service_id",
    )
    .bind(vec![quick.clone(), slow.clone()])
    .fetch_all(&pool)
    .await
    .expect("read");
    assert_eq!(
        kept,
        vec![(quick.clone(), Some(1.0)), (slow.clone(), Some(60.0))]
    );
    sqlx::query(
        "UPDATE actor_draining_registrations SET last_heartbeat = NOW() - interval '150 seconds' \
         WHERE service_id = ANY($1)",
    )
    .bind(vec![quick.clone(), slow.clone()])
    .execute(&pool)
    .await
    .expect("age");
    handlers.forget_older_than(120.0).await.expect("forget");
    let left: Vec<String> = sqlx::query_scalar(
        "SELECT service_id FROM actor_draining_registrations WHERE service_id = ANY($1)",
    )
    .bind(vec![quick.clone(), slow.clone()])
    .fetch_all(&pool)
    .await
    .expect("read");
    assert_eq!(
        left,
        vec![slow],
        "the quick one gets 120 s, as one naming none; the slow one 720 s"
    );
}

/// A worker whose connections closed is marked gone after the quiet time
/// moved by two of its own intervals, as the engine counts it in memory.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_disconnected_worker_is_marked_gone_after_its_own_quiet_time() {
    let pool = pool().await;
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let handlers = ActorHandlerRepository::new(pool.clone());
    let actor = format!("quiet-{}", Uuid::new_v4().simple());
    let owner = format!("own-{}", Uuid::new_v4().simple());
    let nil = Uuid::nil();
    // (interval named, seconds silent, marked): quiet 25 s is 7 s at 1 s,
    // 25 s with none, 125 s at 60 s.
    for (interval, silent, marked) in [
        (Some(1.0), 10.0, 1),
        (Some(1.0), 5.0, 0),
        (None, 10.0, 0),
        (None, 30.0, 1),
        (Some(60.0), 100.0, 0),
        (Some(60.0), 130.0, 1),
    ] {
        let service = format!("w-{}", Uuid::new_v4().simple());
        handlers
            .register(nil, NAMESPACE, &service, "r", 1, &[], interval)
            .await
            .expect("register");
        take_for(&repo, &actor, &owner, &service, "node-a").await;
        sqlx::query(
            "UPDATE actor_services SET last_heartbeat = NOW() - make_interval(secs => $2) \
             WHERE service_id = $1",
        )
        .bind(&service)
        .bind(silent)
        .execute(&pool)
        .await
        .expect("age");
        sqlx::query(
            "UPDATE actor_operation_takers SET taken_at = NOW() - make_interval(secs => $2) \
             WHERE service_id = $1",
        )
        .bind(&service)
        .bind(silent + 1.0)
        .execute(&pool)
        .await
        .expect("age the take");
        assert_eq!(
            repo.mark_gone(
                "node-a",
                nil,
                &service,
                "r",
                2.0,
                25.0,
                &before_v142(),
                10.0
            )
            .await
            .expect("mark"),
            marked,
            "interval {interval:?}, silent {silent} s"
        );
    }
}

/// Whether the instance record naming `operation_id` as its holder is
/// still there.
async fn holder_kept(pool: &PgPool, operation_id: &str) -> bool {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM actor_key_holders WHERE operation_id = $1)")
        .bind(operation_id)
        .fetch_one(pool)
        .await
        .expect("read the holder")
}

/// Make the records of `operations` as if taken `secs_ago`.
async fn age_holders(pool: &PgPool, operations: &[&str], secs_ago: f64) {
    sqlx::query(
        "UPDATE actor_key_holders SET taken_at = NOW() - make_interval(secs => $2) \
         WHERE operation_id = ANY($1)",
    )
    .bind(operations.iter().map(|o| o.to_string()).collect::<Vec<_>>())
    .bind(secs_ago)
    .execute(pool)
    .await
    .expect("age the holders");
}

/// Kept for this long once no live worker holds them, in these tests.
const KEPT_FOR: f64 = 600.0;
/// A worker silent for this long holds nothing, in these tests.
const SILENT_FOR: f64 = 120.0;

/// The sweep of abandoned instance records deletes those whose operation no
/// live worker holds, once old enough, and keeps every record a live worker
/// may still write under: its worker heartbeats, or drains a registration
/// that does.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn records_no_live_worker_holds_are_swept_and_the_rest_kept() {
    let pool = pool().await;
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let actor = format!("swept-{}", Uuid::new_v4().simple());
    let owner = format!("owner-{}", Uuid::new_v4().simple());
    let alive = format!("alive-{}", Uuid::new_v4().simple());
    let dead = format!("dead-{}", Uuid::new_v4().simple());
    let draining = format!("draining-{}", Uuid::new_v4().simple());
    heartbeat(&pool, &alive, 1.0).await;
    heartbeat(&pool, &dead, 3600.0).await;
    heartbeat(&pool, &draining, 3600.0).await;
    sqlx::query(
        "INSERT INTO actor_draining_registrations \
             (organization_id, namespace, service_id, registration_id, last_heartbeat) \
         VALUES ('00000000-0000-0000-0000-000000000000', $1, $2, 'r', NOW())",
    )
    .bind(NAMESPACE)
    .bind(&draining)
    .execute(&pool)
    .await
    .expect("a draining registration");

    let running = take_for(&repo, &actor, &owner, &alive, "node-a").await;
    let stopping = take_for(&repo, &actor, &owner, &draining, "node-a").await;
    let worker_died = take_for(&repo, &actor, &owner, &dead, "node-a").await;
    let seen_gone = take_for(&repo, &actor, &owner, &alive, "node-a").await;
    sqlx::query("UPDATE actor_operation_takers SET gone_at = NOW() WHERE operation_id = $1")
        .bind(&seen_gone)
        .execute(&pool)
        .await
        .expect("seen gone");
    let finished = take_for(&repo, &actor, &owner, &alive, "node-a").await;
    sqlx::query("DELETE FROM actor_operation_takers WHERE operation_id = $1")
        .bind(&finished)
        .execute(&pool)
        .await
        .expect("no longer waited for");
    let young = take_for(&repo, &actor, &owner, &dead, "node-a").await;
    age_holders(
        &pool,
        &[&running, &stopping, &worker_died, &seen_gone, &finished],
        2.0 * KEPT_FOR,
    )
    .await;

    // In small batches, as many as it takes.
    while repo
        .forget_abandoned_holders(KEPT_FOR, SILENT_FOR, 2)
        .await
        .expect("sweep")
        > 0
    {}

    for (operation, kept) in [
        (&running, true),
        (&stopping, true),
        (&young, true),
        (&worker_died, false),
        (&seen_gone, false),
        (&finished, false),
    ] {
        assert_eq!(holder_kept(&pool, operation).await, kept, "{operation}");
    }
}

/// A record a state write or the claim of the instance's next operation
/// holds is passed over, not waited for, and swept once free.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_record_held_by_a_write_is_passed_over() {
    let pool = pool().await;
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let actor = format!("held-sweep-{}", Uuid::new_v4().simple());
    let owner = format!("owner-{}", Uuid::new_v4().simple());
    let dead = format!("dead-{}", Uuid::new_v4().simple());
    heartbeat(&pool, &dead, 3600.0).await;
    let operation = take_for(&repo, &actor, &owner, &dead, "node-a").await;
    age_holders(&pool, &[&operation], 2.0 * KEPT_FOR).await;

    // As a state write holds it.
    let mut write = pool.begin().await.expect("begin");
    sqlx::query("SELECT 1 FROM actor_key_holders WHERE operation_id = $1 FOR SHARE")
        .bind(&operation)
        .execute(&mut *write)
        .await
        .expect("hold");
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        repo.forget_abandoned_holders(KEPT_FOR, SILENT_FOR, 1000),
    )
    .await
    .expect("the sweep does not wait for the write")
    .expect("sweep");
    assert!(holder_kept(&pool, &operation).await, "passed over");
    write.rollback().await.expect("roll back");

    repo.forget_abandoned_holders(KEPT_FOR, SILENT_FOR, 1000)
        .await
        .expect("sweep");
    assert!(!holder_kept(&pool, &operation).await, "swept once free");
}

/// An instance whose record was swept takes its next operation as before:
/// that operation holds it, and an earlier one's write is refused.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn an_instance_swept_holds_its_next_operation() {
    let pool = pool().await;
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let writes = HeldStateWrites::new(pool.clone());
    let actor = format!("next-{}", Uuid::new_v4().simple());
    let first = take(&repo, &actor, "k", EXCLUSIVE).await;
    age_holders(&pool, &[&first], 2.0 * KEPT_FOR).await;
    repo.forget_abandoned_holders(KEPT_FOR, SILENT_FOR, 1000)
        .await
        .expect("sweep");
    assert!(
        !holder_kept(&pool, &first).await,
        "swept: no taker recorded"
    );

    let second = take(&repo, &actor, "k", EXCLUSIVE).await;
    let refused = writes
        .upsert(
            &write(&actor, "k", &first),
            state_key(&actor, "k"),
            b"1".to_vec(),
        )
        .await
        .expect_err("the earlier operation's write is refused");
    assert!(is_superseded(&refused), "{refused}");
    writes
        .upsert(
            &write(&actor, "k", &second),
            state_key(&actor, "k"),
            b"2".to_vec(),
        )
        .await
        .expect("the holder writes");
}

/// Once every live engine records which actor workers poll over its
/// connections, a worker whose connections to one engine closed is gone
/// once it has been silent since for its heartbeat interval and 3 seconds,
/// not the longer quiet window, unless another live engine records a
/// connection from it. Only operations taken
/// before the disconnect are marked.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_worker_no_live_engine_records_is_gone_after_its_heartbeat_interval() {
    let pool = pool().await;
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let actor = format!("taken-{}", Uuid::new_v4().simple());
    let owner = format!("own_{}", Uuid::new_v4().simple());
    let a = format!("a-{}", Uuid::new_v4().simple());
    let b = format!("b-{}", Uuid::new_v4().simple());
    let live = vec![a.clone(), b.clone()];
    let nil = Uuid::nil();
    let killed = format!("killed-{}", Uuid::new_v4().simple());
    let elsewhere = format!("elsewhere-{}", Uuid::new_v4().simple());
    for service in [&killed, &elsewhere] {
        // Heartbeated 5 seconds ago, inside the quiet window.
        heartbeat(&pool, service, 5.0).await;
        take_for(&repo, &actor, &owner, service, &a).await;
    }
    sqlx::query(
        "UPDATE actor_operation_takers SET taken_at = NOW() - interval '10 seconds' \
         WHERE service_id = ANY($1)",
    )
    .bind(vec![killed.clone(), elsewhere.clone()])
    .execute(&pool)
    .await
    .expect("age the takes");
    // Taken after the disconnect: not marked.
    let late = take_for(&repo, &actor, &owner, &killed, &a).await;

    // Engine b records a connection from `elsewhere`, under another
    // registration; engine a has none left for either.
    repo.record_taker_connections(&b, &[(nil, elsewhere.clone(), "r9".into())], &[], true)
        .await
        .expect("record b");
    repo.record_taker_connections(&a, &[], &[], true)
        .await
        .expect("record a");

    assert_eq!(
        repo.mark_gone(&a, nil, &killed, "r", 2.0, 25.0, &live, 10.0)
            .await
            .expect("mark"),
        0,
        "disconnected 2 s: a live worker with every slot busy is silent as long"
    );
    assert_eq!(
        repo.mark_gone(&a, nil, &killed, "r", 5.0, 25.0, &live, 10.0)
            .await
            .expect("mark"),
        0,
        "disconnected 5 s, silent since: still within its heartbeat interval"
    );
    assert_eq!(
        repo.mark_gone(&a, nil, &killed, "r", 13.0, 25.0, &live, 10.0)
            .await
            .expect("mark"),
        0,
        "it heartbeated 5 s ago, after the close 13 s ago"
    );
    // Both silent since 14 s ago, their takes from before that.
    sqlx::query(
        "UPDATE actor_services SET last_heartbeat = NOW() - interval '14 seconds' \
         WHERE service_id = ANY($1)",
    )
    .bind(vec![killed.clone(), elsewhere.clone()])
    .execute(&pool)
    .await
    .expect("age the heartbeats");
    sqlx::query(
        "UPDATE actor_operation_takers SET taken_at = NOW() - interval '20 seconds' \
         WHERE service_id = ANY($1) AND operation_id <> $2",
    )
    .bind(vec![killed.clone(), elsewhere.clone()])
    .bind(&late)
    .execute(&pool)
    .await
    .expect("age the takes");
    assert_eq!(
        repo.mark_gone(&a, nil, &killed, "r", 13.0, 25.0, &live, 10.0)
            .await
            .expect("mark"),
        1,
        "every engine records: its interval and 3 s, not the 25 s window, \
         and only what was taken before"
    );
    let late_gone: Option<chrono::DateTime<chrono::Utc>> =
        sqlx::query_scalar("SELECT gone_at FROM actor_operation_takers WHERE operation_id = $1")
            .bind(&late)
            .fetch_one(&pool)
            .await
            .expect("late take");
    assert!(
        late_gone.is_none(),
        "an operation taken after the disconnect was marked"
    );
    assert_eq!(
        repo.mark_gone(&a, nil, &elsewhere, "r", 13.0, 25.0, &live, 10.0)
            .await
            .expect("mark"),
        0,
        "connected to another live engine"
    );

    // Engine b's record no longer counts once b is not live, and b keeping
    // no records brings back the quiet window.
    let other = format!("other-{}", Uuid::new_v4().simple());
    heartbeat(&pool, &other, 5.0).await;
    take_for(&repo, &actor, &owner, &other, &a).await;
    sqlx::query(
        "UPDATE actor_operation_takers SET taken_at = NOW() - interval '10 seconds' \
         WHERE service_id = $1",
    )
    .bind(&other)
    .execute(&pool)
    .await
    .expect("age the take");
    let with_silent = vec![a.clone(), b.clone(), "c-records-nothing".to_string()];
    assert_eq!(
        repo.mark_gone(&a, nil, &other, "r", 2.0, 25.0, &with_silent, 10.0)
            .await
            .expect("mark"),
        0,
        "an engine records nothing: heard from within the quiet window"
    );
    assert_eq!(
        repo.mark_gone(
            &a,
            nil,
            &elsewhere,
            "r",
            13.0,
            25.0,
            std::slice::from_ref(&a),
            10.0
        )
        .await
        .expect("mark"),
        1,
        "the engine recording it is not live"
    );

    // Closing removes the record; the last write of each engine is kept.
    repo.record_taker_connections(&b, &[], &[(nil, elsewhere.clone(), "r9".into())], false)
        .await
        .expect("close b");
    let left: i64 =
        sqlx::query_scalar("SELECT count(*) FROM actor_taker_connections WHERE node_id = $1")
            .bind(&b)
            .fetch_one(&pool)
            .await
            .expect("count");
    assert_eq!(left, 0);
    for node in [&a, &b] {
        let _ = sqlx::query("DELETE FROM actor_connection_recorders WHERE node_id = $1")
            .bind(node)
            .execute(&pool)
            .await;
    }
}
