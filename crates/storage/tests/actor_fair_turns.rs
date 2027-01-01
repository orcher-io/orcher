//! Turns between organizations for actor operations (#403).
//!
//! A worker that serves every organization takes turns between the
//! organizations with operations waiting for its handlers, as workflow and
//! task claims take turns between fairness keys, so one organization's deep
//! backlog no longer takes every claim ahead of another's. One claim in
//! [`OLDEST_FIRST_EVERY`] still takes the oldest operation, whatever its
//! organization, and a worker naming an organization takes only its own.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-storage --test actor_fair_turns -- --ignored --test-threads=1
//! ```

use orcher_storage::repositories::domains::actor::{
    ActorReadyOperationRepository, ReadyOperationRow, TakenBy,
};
use orcher_storage::repositories::starvation::OLDEST_FIRST_EVERY;
use sqlx::PgPool;
use uuid::Uuid;

const NAMESPACE: &str = "default";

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

/// An actor of its own, so that each test reads only its operations.
fn actor() -> String {
    format!("fair-{}", Uuid::new_v4().simple())
}

/// Offer `n` operations of `organization_id` to `actor`'s handler, at
/// `priority`, oldest first.
async fn offer(
    repo: &ActorReadyOperationRepository,
    actor: &str,
    organization_id: Option<Uuid>,
    priority: i32,
    n: usize,
) {
    offer_to(repo, actor, "op", organization_id, priority, n).await;
}

/// [`offer`] to `actor`'s `operation`.
async fn offer_to(
    repo: &ActorReadyOperationRepository,
    actor: &str,
    operation: &str,
    organization_id: Option<Uuid>,
    priority: i32,
    n: usize,
) {
    for _ in 0..n {
        repo.offer(&ReadyOperationRow {
            operation_id: Uuid::new_v4().to_string(),
            owner_node: "node".to_string(),
            organization_id,
            namespace: NAMESPACE.to_string(),
            actor_name: actor.to_string(),
            operation: operation.to_string(),
            key: Uuid::new_v4().to_string(),
            payload: Vec::new(),
            mode: 0,
            execution_id: Uuid::new_v4().to_string(),
            metadata: Default::default(),
            priority,
            seq: None,
        })
        .await
        .expect("offer");
    }
}

fn handlers(actor: &str) -> Vec<(String, String)> {
    vec![(actor.to_string(), "op".to_string())]
}

/// The organizations of `n` claims of one operation each, by a worker
/// serving every organization.
async fn claim_one_by_one(
    repo: &ActorReadyOperationRepository,
    actor: &str,
    n: usize,
) -> Vec<Option<Uuid>> {
    let mut taken = Vec::new();
    for _ in 0..n {
        let rows = repo
            .claim(None, NAMESPACE, &handlers(actor), &[], 1)
            .await
            .expect("claim");
        assert!(rows.len() <= 1, "a claim of one took {}", rows.len());
        taken.extend(rows.into_iter().map(|row| row.organization_id));
    }
    taken
}

async fn cleanup(pool: &PgPool, actor: &str) {
    for table in ["actor_ready_operations", "actor_key_holders"] {
        let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM {table} WHERE actor_name = $1"
        )))
        .bind(actor)
        .execute(pool)
        .await;
    }
}

/// With one organization's backlog ten times another's, and older, a worker
/// serving both takes them in turns: the small one is served whole within
/// about twice its size, not after the large one's backlog.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_deep_backlog_takes_turns_with_a_small_one() {
    let pool = pool().await;
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let actor = actor();
    let (large, small) = (Some(Uuid::new_v4()), Some(Uuid::new_v4()));
    offer(&repo, &actor, large, 0, 100).await;
    offer(&repo, &actor, small, 0, 10).await;

    let taken = claim_one_by_one(&repo, &actor, 22).await;
    let of_small = taken.iter().filter(|o| **o == small).count();
    assert_eq!(of_small, 10, "the small backlog waited: {taken:?}");
    // Each turn alternates while both have operations; the one claim in
    // OLDEST_FIRST_EVERY that takes the oldest takes the large one's.
    assert_ne!(taken[0], taken[1], "no turns: {taken:?}");

    cleanup(&pool, &actor).await;
}

/// A claim of several splits them between the organizations as that many
/// claims of one would.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_claim_of_several_is_shared_between_organizations() {
    let pool = pool().await;
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let actor = actor();
    let (large, small) = (Some(Uuid::new_v4()), Some(Uuid::new_v4()));
    offer(&repo, &actor, large, 0, 100).await;
    offer(&repo, &actor, small, 0, 10).await;

    let rows = repo
        .claim(None, NAMESPACE, &handlers(&actor), &[], 10)
        .await
        .expect("claim");
    assert_eq!(rows.len(), 10);
    let of_small = rows.iter().filter(|r| r.organization_id == small).count();
    assert_eq!(of_small, 5, "shares: {of_small} of 10");

    // What one organization's share did not find is topped up from the
    // others': nothing is left waiting while the claim has room.
    let rows = repo
        .claim(None, NAMESPACE, &handlers(&actor), &[], 20)
        .await
        .expect("claim");
    assert_eq!(rows.len(), 20);
    assert_eq!(
        rows.iter().filter(|r| r.organization_id == small).count(),
        5,
        "the small one's last 5, the rest the large one's"
    );

    cleanup(&pool, &actor).await;
}

/// Organizations take turns whatever the priority of their operations,
/// and one claim in OLDEST_FIRST_EVERY still takes the oldest operation,
/// whatever its organization.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn organizations_take_turns_whatever_their_priority() {
    let pool = pool().await;
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let actor = actor();
    let (old, busy, other) = (
        Some(Uuid::new_v4()),
        Some(Uuid::new_v4()),
        Some(Uuid::new_v4()),
    );
    let n = OLDEST_FIRST_EVERY as usize;
    offer(&repo, &actor, old, 0, 2 * n).await;
    offer(&repo, &actor, busy, 5, 2 * n).await;
    offer(&repo, &actor, other, 5, 2 * n).await;

    let taken = claim_one_by_one(&repo, &actor, n).await;
    for organization in [old, busy, other] {
        let of_it = taken[..n - 1]
            .iter()
            .filter(|o| **o == organization)
            .count();
        assert!(
            (2..=4).contains(&of_it),
            "three organizations at two priorities take turns: {taken:?}"
        );
    }
    assert_eq!(taken[n - 1], old, "the oldest-first claim: {taken:?}");

    cleanup(&pool, &actor).await;
}

/// Within one organization, priority still orders its own operations: an
/// organization's turn takes its highest priority first.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn priority_orders_an_organizations_own_operations() {
    let pool = pool().await;
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let actor = actor();
    let (one, two) = (Some(Uuid::new_v4()), Some(Uuid::new_v4()));
    offer(&repo, &actor, one, 0, 5).await;
    offer(&repo, &actor, one, 7, 5).await;
    offer(&repo, &actor, two, 0, 10).await;

    let rows = repo
        .claim(None, NAMESPACE, &handlers(&actor), &[], 8)
        .await
        .expect("claim");
    let of_one: Vec<i32> = rows
        .iter()
        .filter(|r| r.organization_id == one)
        .map(|r| r.priority)
        .collect();
    assert_eq!(of_one, vec![7, 7, 7, 7], "{rows:?}");
    assert_eq!(rows.iter().filter(|r| r.organization_id == two).count(), 4);

    cleanup(&pool, &actor).await;
}

/// Claims of one operation each take turns between organizations even
/// while one organization keeps offering operations at a higher priority
/// than another's: a tenant's priority never puts its work ahead of
/// another tenant's.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn claims_of_one_take_turns_over_a_higher_priority_trickle() {
    let pool = pool().await;
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let actor = actor();
    let (large, small) = (Some(Uuid::new_v4()), Some(Uuid::new_v4()));
    offer(&repo, &actor, large, 0, 600).await;
    offer(&repo, &actor, small, 0, 50).await;

    let (mut served, mut of_small) = (0, 0);
    while of_small < 50 && served < 650 {
        // One higher-priority operation of the large one before each claim.
        offer(&repo, &actor, large, 1, 1).await;
        let rows = repo
            .claim(None, NAMESPACE, &handlers(&actor), &[], 1)
            .await
            .expect("claim");
        assert_eq!(rows.len(), 1, "nothing claimed with work waiting");
        served += 1;
        of_small += rows.iter().filter(|r| r.organization_id == small).count();
    }
    assert_eq!(of_small, 50);
    assert!(
        served <= 120,
        "the small organization's 50 waited for {served} operations"
    );

    cleanup(&pool, &actor).await;
}

/// A worker naming an organization takes only that organization's
/// operations, and with one organization waiting the order is as before:
/// highest priority, then oldest.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn one_organization_is_served_in_its_plain_order() {
    let pool = pool().await;
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let actor = actor();
    let (ours, theirs) = (Some(Uuid::new_v4()), Some(Uuid::new_v4()));
    offer(&repo, &actor, ours, 0, 3).await;
    offer(&repo, &actor, ours, 2, 3).await;
    offer(&repo, &actor, theirs, 9, 3).await;

    let rows = repo
        .claim(ours, NAMESPACE, &handlers(&actor), &[], 10)
        .await
        .expect("claim");
    assert_eq!(rows.len(), 6);
    assert!(rows.iter().all(|r| r.organization_id == ours));
    let priorities: Vec<i32> = rows.iter().map(|r| r.priority).collect();
    assert_eq!(priorities, [2, 2, 2, 0, 0, 0]);
    let seqs: Vec<i64> = rows.iter().map(|r| r.seq.unwrap()).collect();
    assert!(seqs[..3].is_sorted() && seqs[3..].is_sorted(), "{seqs:?}");

    // Only theirs left: a worker serving every organization takes them in
    // order, as before turns.
    let rows = repo
        .claim(None, NAMESPACE, &handlers(&actor), &[], 10)
        .await
        .expect("claim");
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().all(|r| r.organization_id == theirs));

    cleanup(&pool, &actor).await;
}

/// Operations invoked without an organization take their turn under the
/// empty key, beside an organization's.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn operations_without_an_organization_take_turns_too() {
    let pool = pool().await;
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let actor = actor();
    let some = Some(Uuid::new_v4());
    offer(&repo, &actor, some, 0, 20).await;
    offer(&repo, &actor, None, 0, 4).await;

    let taken = claim_one_by_one(&repo, &actor, 9).await;
    assert_eq!(taken.iter().filter(|o| o.is_none()).count(), 4, "{taken:?}");

    cleanup(&pool, &actor).await;
}

/// A claim of several shares them between organizations while one keeps
/// offering operations at a higher priority than another's, and within each
/// share the higher priority goes first.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_claim_of_several_takes_turns_over_a_higher_priority_trickle() {
    let pool = pool().await;
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let actor = actor();
    let (large, small) = (Some(Uuid::new_v4()), Some(Uuid::new_v4()));
    offer(&repo, &actor, large, 0, 600).await;
    offer(&repo, &actor, small, 0, 50).await;

    let (mut served, mut of_small) = (0, 0);
    while of_small < 50 && served < 650 {
        // One higher-priority operation of the large one before each claim.
        offer(&repo, &actor, large, 1, 1).await;
        let rows = repo
            .claim(None, NAMESPACE, &handlers(&actor), &[], 10)
            .await
            .expect("claim");
        assert!(!rows.is_empty(), "nothing claimed with work waiting");
        // Every higher-priority one waiting goes first.
        let first_low = rows
            .iter()
            .position(|r| r.priority == 0)
            .unwrap_or(rows.len());
        assert!(
            rows[first_low..].iter().all(|r| r.priority == 0),
            "{rows:?}"
        );
        served += rows.len();
        of_small += rows.iter().filter(|r| r.organization_id == small).count();
    }
    assert_eq!(of_small, 50);
    assert!(
        served <= 150,
        "the small organization's 50 waited for {served} operations"
    );

    cleanup(&pool, &actor).await;
}

/// A claim locks only the operations it takes: a worker with several
/// handlers does not, while it claims, hide another handler's operation
/// from a worker that serves only that one.
#[tokio::test(flavor = "multi_thread")]
#[ignore] // Requires PostgreSQL
async fn a_claim_hides_no_operation_it_does_not_take() {
    let pool = pool().await;
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let actor = actor();
    let orgs = [Some(Uuid::new_v4()), Some(Uuid::new_v4())];
    let wide: Vec<(String, String)> = ["x", "y"]
        .iter()
        .map(|o| (actor.clone(), o.to_string()))
        .collect();
    let narrow = vec![(actor.clone(), "y".to_string())];
    // The wide workers have plenty of x, at a higher priority, to take.
    for organization in orgs {
        offer_to(&repo, &actor, "x", organization, 5, 2000).await;
    }
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut wides = Vec::new();
    for _ in 0..4 {
        let (repo, wide, stop) = (
            ActorReadyOperationRepository::new(pool.clone()),
            wide.clone(),
            stop.clone(),
        );
        wides.push(tokio::spawn(async move {
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                repo.claim(None, NAMESPACE, &wide, &[], 1)
                    .await
                    .expect("wide claim");
            }
        }));
    }
    let mut hidden = 0;
    for i in 0..100 {
        offer_to(&repo, &actor, "y", orgs[i % 2], 0, 1).await;
        let rows = repo
            .claim(None, NAMESPACE, &narrow, &[], 1)
            .await
            .expect("narrow claim");
        if rows.is_empty() {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM actor_ready_operations WHERE actor_name = $1 AND operation = 'y'",
            )
            .bind(&actor)
            .fetch_one(&pool)
            .await
            .expect("count");
            hidden += usize::from(waiting > 0);
            sqlx::query(
                "DELETE FROM actor_ready_operations WHERE actor_name = $1 AND operation = 'y'",
            )
            .bind(&actor)
            .execute(&pool)
            .await
            .expect("clear");
        }
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for wide in wides {
        wide.await.expect("wide worker");
    }
    assert_eq!(hidden, 0, "claims found nothing while an operation waited");

    cleanup(&pool, &actor).await;
}

/// A claim that takes its turns in several statements takes all or none:
/// should a later statement fail, every operation an earlier one took is
/// waiting again, none left taken that no worker is handed.
#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn a_claim_failing_part_way_leaves_every_operation_waiting() {
    let pool = pool().await;
    let repo = ActorReadyOperationRepository::new(pool.clone());
    let actor = actor();
    let service = format!("fails-later-{}", Uuid::new_v4().simple());
    // Refuses a claim's record of who took what from its second statement
    // on: the first statement's records pass.
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS fair_turns_first_statement (service_id TEXT PRIMARY KEY, at TIMESTAMPTZ)",
    )
    .execute(&pool)
    .await
    .expect("table");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE OR REPLACE FUNCTION fair_turns_fail_later() RETURNS trigger AS $$
         BEGIN
           IF NEW.service_id = '{service}' THEN
             INSERT INTO fair_turns_first_statement VALUES (NEW.service_id, statement_timestamp())
               ON CONFLICT DO NOTHING;
             IF (SELECT at FROM fair_turns_first_statement WHERE service_id = NEW.service_id)
                <> statement_timestamp() THEN
               RAISE EXCEPTION 'a later statement fails';
             END IF;
           END IF;
           RETURN NEW;
         END $$ LANGUAGE plpgsql"
    )))
    .execute(&pool)
    .await
    .expect("function");
    sqlx::query(
        "CREATE OR REPLACE TRIGGER fair_turns_fail_later BEFORE INSERT ON actor_operation_takers
         FOR EACH ROW EXECUTE FUNCTION fair_turns_fail_later()",
    )
    .execute(&pool)
    .await
    .expect("trigger");

    let (large, small) = (Some(Uuid::new_v4()), Some(Uuid::new_v4()));
    offer(&repo, &actor, large, 0, 100).await;
    offer(&repo, &actor, small, 0, 2).await;
    // Shares of 5 and 5 find 7: the other 3 are taken by a later statement.
    let claimed = repo
        .claim_for(
            None,
            NAMESPACE,
            &handlers(&actor),
            &[],
            10,
            &TakenBy {
                service_id: service.clone(),
                node: "node".to_string(),
                registration_id: String::new(),
            },
        )
        .await;
    assert!(claimed.is_err(), "the later statement did not fail");

    let waiting: i64 =
        sqlx::query_scalar("SELECT count(*) FROM actor_ready_operations WHERE actor_name = $1")
            .bind(&actor)
            .fetch_one(&pool)
            .await
            .expect("count");
    let taken: i64 =
        sqlx::query_scalar("SELECT count(*) FROM actor_operation_takers WHERE service_id = $1")
            .bind(&service)
            .fetch_one(&pool)
            .await
            .expect("count");
    sqlx::query("DROP TRIGGER fair_turns_fail_later ON actor_operation_takers")
        .execute(&pool)
        .await
        .expect("drop trigger");
    assert_eq!(waiting, 102, "operations were taken and lost");
    assert_eq!(taken, 0);

    cleanup(&pool, &actor).await;
}
