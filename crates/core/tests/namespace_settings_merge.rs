//! A namespace update merges settings into its data key by key: `set_data`
//! adds or changes them, `remove_data` removes them, and every other key
//! keeps its value, also under updates racing each other. A setting the
//! engine reads must hold a value it takes.
//!
//! Rate limits and fairness caps are namespace settings. They could only be
//! set through `data`, which replaces the whole map: changing one key's limit
//! meant sending every other setting again, and a typo left a limit off
//! without a word.
//!
//! Requires PostgreSQL. Run with:
//!
//! ```bash
//! export TEST_DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orcher_test"
//! cargo test -p orcher-core --test namespace_settings_merge -- --include-ignored --test-threads=1
//! ```
#![allow(clippy::result_large_err)]

use std::collections::HashMap;
use std::sync::Arc;

use orcher_core::grpc::services::NamespaceServiceImpl;
use orcher_proto::orcher::v1::namespace_service_server::NamespaceService;
use orcher_proto::orcher::v1::{
    CreateNamespaceRequest, GetNamespaceRequest, UpdateNamespaceRequest,
};
use sqlx::PgPool;
use tonic::Request;
use uuid::Uuid;

async fn service() -> (PgPool, Arc<NamespaceServiceImpl>) {
    let url = std::env::var("TEST_DATABASE_URL")
        .or_else(|_| std::env::var("DATABASE_URL"))
        .unwrap_or_else(|_| "postgresql://postgres:postgres@localhost:5432/orcher_test".into());
    let pool = PgPool::connect(&url)
        .await
        .expect("connect to the test database");
    orcher_storage::setup::run_migrations(&pool)
        .await
        .expect("apply migrations");
    let service = NamespaceServiceImpl::new(Arc::new(
        orcher_storage::repositories::domains::NamespaceRepository::new(pool.clone()),
    ));
    (pool, Arc::new(service))
}

fn set(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

async fn data(service: &NamespaceServiceImpl, name: &str) -> HashMap<String, String> {
    service
        .get_namespace(Request::new(GetNamespaceRequest { name: name.into() }))
        .await
        .unwrap()
        .into_inner()
        .namespace
        .unwrap()
        .data
}

#[tokio::test]
#[ignore] // Requires PostgreSQL
async fn an_update_merges_settings_key_by_key() {
    let (pool, service) = service().await;
    let name = format!("settings-{}", &Uuid::new_v4().simple().to_string()[..12]);
    service
        .create_namespace(Request::new(CreateNamespaceRequest {
            name: name.clone(),
            data: set(&[("team", "billing")]),
            ..Default::default()
        }))
        .await
        .unwrap();
    let update =
        |set_data: HashMap<String, String>, remove_data: Vec<String>| UpdateNamespaceRequest {
            name: name.clone(),
            set_data,
            remove_data,
            ..Default::default()
        };
    let gpt = "rate_limit.openai/gpt-4.1";

    service
        .update_namespace(Request::new(update(
            set(&[
                (&format!("{gpt}.max_in_flight"), "3"),
                (&format!("{gpt}.tokens_per_minute"), "150000"),
            ]),
            vec![],
        )))
        .await
        .unwrap();
    service
        .update_namespace(Request::new(update(
            set(&[(&format!("{gpt}.max_in_flight"), "5")]),
            vec![format!("{gpt}.tokens_per_minute"), "not-set".into()],
        )))
        .await
        .unwrap();
    assert_eq!(
        data(&service, &name).await,
        set(&[("team", "billing"), (&format!("{gpt}.max_in_flight"), "5")])
    );

    // The limit is the one the engine reads.
    let limits = orcher_storage::repositories::rate_limits::namespace_rate_limits(&pool)
        .await
        .unwrap();
    let (_, limit) = limits
        .iter()
        .find(|((_, namespace, key), _)| namespace == &name && key == "openai/gpt-4.1")
        .expect("the key's limits");
    assert_eq!(limit.max_in_flight, Some(5));

    // Refused, changing nothing: a value the engine can't read, a setting
    // it doesn't know, a key both set and removed, and data, which replaces
    // the lot, sent with either list.
    for request in [
        update(set(&[(&format!("{gpt}.max_in_flight"), "0")]), vec![]),
        update(set(&[(&format!("{gpt}.max_inflight"), "3")]), vec![]),
        update(set(&[("fairness.max_in_flight_per_key", "lots")]), vec![]),
        update(set(&[("team", "payments")]), vec!["team".into()]),
        UpdateNamespaceRequest {
            data: set(&[("team", "payments")]),
            ..update(set(&[("owner", "ops")]), vec![])
        },
    ] {
        let refused = service
            .update_namespace(Request::new(request))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{refused:?}");
    }
    assert_eq!(
        data(&service, &name).await,
        set(&[("team", "billing"), (&format!("{gpt}.max_in_flight"), "5")])
    );

    // Updates racing each other each keep the other's settings.
    let racing: Vec<_> = (0..16)
        .map(|i| {
            let service = Arc::clone(&service);
            let request = update(
                set(&[(&format!("rate_limit.key-{i}.max_in_flight"), "2")]),
                vec![],
            );
            tokio::spawn(async move { service.update_namespace(Request::new(request)).await })
        })
        .collect();
    for update in racing {
        update.await.unwrap().unwrap();
    }
    let settled = data(&service, &name).await;
    for i in 0..16 {
        assert_eq!(
            settled
                .get(&format!("rate_limit.key-{i}.max_in_flight"))
                .map(String::as_str),
            Some("2"),
            "key-{i}"
        );
    }
    assert_eq!(settled.len(), 18);

    // data still replaces the lot, as before.
    service
        .update_namespace(Request::new(UpdateNamespaceRequest {
            name: name.clone(),
            data: set(&[("team", "payments")]),
            ..Default::default()
        }))
        .await
        .unwrap();
    assert_eq!(data(&service, &name).await, set(&[("team", "payments")]));

    sqlx::query("DELETE FROM namespaces WHERE name = $1")
        .bind(&name)
        .execute(&pool)
        .await
        .unwrap();
}
