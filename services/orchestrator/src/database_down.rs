//! While the database does not answer, calls are answered UNAVAILABLE at
//! once, not INTERNAL after the pool's 30-second wait for a connection.
//!
//! Most handlers turn a storage error into INTERNAL, which clients treat as a
//! bug and do not retry, though a database that does not answer is the
//! textbook case for retrying elsewhere or later; and the answer came only
//! once the pool gave up waiting, after the client had given up itself.
//! Telling the cases apart where each error is made would take every one of
//! them; this asks the database instead, once a second, on a connection of
//! its own so a busy pool never makes it look down.
//!
//! The same holds for a shard database: while one does not answer, requests
//! for its runs fail at once ([`orcher_storage::sharding::database_health`]),
//! and their INTERNAL answers are UNAVAILABLE too, with a message that says
//! so in place of the connection's error.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use sqlx::Connection;
use tonic::codegen::http::{self, HeaderValue};
use tonic::codegen::BoxFuture;
use tower::{Layer, Service};

/// How often the database is asked whether it answers.
const ASK_EVERY: Duration = Duration::from_secs(1);
/// How long the database may take to answer before it counts as a miss.
const ASK_FOR_AT_MOST: Duration = Duration::from_secs(2);
/// How many misses in a row count the database as down: one slow answer
/// under load is not an outage.
const MISSES_FOR_DOWN: u32 = 2;

const INTERNAL: &[u8] = b"13";
const MESSAGE: &str = "the database does not answer; retry";
const SHARD_MESSAGE: &str = "a shard database does not answer; retry";
const CONNECTION_MESSAGE: &str = "a database connection failed; retry";

/// Whether a call answered `status` failed because a shard database does not
/// answer: one is down, and the call failed on a connection, as a request to
/// a down database does (its pool points at a socket that does not exist),
/// or waited out the pool.
fn failed_on_a_down_shard(status: &tonic::Status) -> bool {
    orcher_storage::sharding::database_health::failed_because_down(status.message())
}

/// Whether a call answered `status` failed on its connection to a database,
/// or waiting for one, whether or not that database is found down yet.
fn failed_on_a_connection(status: &tonic::Status) -> bool {
    orcher_storage::sharding::database_health::failed_on_a_connection(status.message())
}

/// Whether the database answers, as last asked.
#[derive(Debug, Default)]
pub struct DatabaseProbe {
    down: AtomicBool,
}

impl DatabaseProbe {
    /// Ask the database at `options` every [`ASK_EVERY`], from now until the
    /// returned probe is dropped.
    pub fn watch(options: sqlx::postgres::PgConnectOptions) -> Arc<Self> {
        let probe = Arc::new(Self::default());
        let watched = Arc::downgrade(&probe);
        tokio::spawn(async move {
            let mut connection: Option<sqlx::PgConnection> = None;
            let mut misses = 0u32;
            let mut tick = tokio::time::interval(ASK_EVERY);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                let Some(probe) = watched.upgrade() else {
                    return;
                };
                let answered = tokio::time::timeout(ASK_FOR_AT_MOST, async {
                    if connection.is_none() {
                        connection = Some(sqlx::PgConnection::connect_with(&options).await?);
                    }
                    let held = connection.as_mut().expect("connected above");
                    held.ping().await
                })
                .await;
                let answers = match &answered {
                    Ok(Ok(())) => true,
                    Ok(Err(sqlx::Error::Database(e))) => refusal_is_an_answer(e.code().as_deref()),
                    _ => false,
                };
                if !matches!(answered, Ok(Ok(()))) {
                    connection = None;
                }
                misses = if answers { 0 } else { misses + 1 };
                let down = misses >= MISSES_FOR_DOWN;
                if probe.down.swap(down, Ordering::AcqRel) != down {
                    if down {
                        tracing::warn!("The database does not answer; calls are answered UNAVAILABLE until it does");
                    } else {
                        tracing::info!("The database answers again");
                    }
                }
            }
        });
        probe
    }

    fn is_down(&self) -> bool {
        self.down.load(Ordering::Acquire)
    }
}

/// Whether a database that refused the probe with SQLSTATE `code` still
/// serves: one with every connection slot taken (53300) or refusing this role
/// does, and the pool's connections may serve as ever. One starting, stopping
/// or recovering (class 57: 57P01 to 57P03) does not.
fn refusal_is_an_answer(code: Option<&str>) -> bool {
    !code.is_some_and(|code| code.starts_with("57"))
}

/// See the [module](self) documentation. Without a probe, passes every
/// answer through.
#[derive(Debug, Clone, Default)]
pub struct DatabaseDownLayer {
    probe: Option<Arc<DatabaseProbe>>,
}

impl DatabaseDownLayer {
    pub fn new(probe: Option<Arc<DatabaseProbe>>) -> Self {
        Self { probe }
    }
}

impl<S> Layer<S> for DatabaseDownLayer {
    type Service = DatabaseDown<S>;

    fn layer(&self, inner: S) -> Self::Service {
        DatabaseDown {
            inner,
            probe: self.probe.clone(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct DatabaseDown<S> {
    inner: S,
    probe: Option<Arc<DatabaseProbe>>,
}

impl<S, ReqBody, ResBody> Service<http::Request<ReqBody>> for DatabaseDown<S>
where
    S: Service<http::Request<ReqBody>, Response = http::Response<ResBody>>,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    ResBody: Default + Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<ReqBody>) -> Self::Future {
        if self.probe.as_ref().is_some_and(|probe| probe.is_down()) {
            return Box::pin(std::future::ready(Ok(unavailable())));
        }
        let answer = self.inner.call(request);
        let probe = self.probe.clone();
        Box::pin(async move {
            let mut response = answer.await?;
            // A failed call's status is in its headers (a trailers-only
            // answer); a stream that fails later carries it in trailers,
            // which this leaves as they are.
            let failed_inside = response
                .headers()
                .get("grpc-status")
                .map(HeaderValue::as_bytes)
                == Some(INTERNAL);
            // A handler's own error, whatever its text, is never a database's.
            let from_a_handler = response
                .headers()
                .contains_key(orcher_core::grpc::services::workflow::FROM_HANDLER_MARKER);
            if failed_inside && !from_a_handler {
                let replace = if probe.is_some_and(|probe| probe.is_down()) {
                    Some(MESSAGE)
                } else {
                    tonic::Status::from_header_map(response.headers()).and_then(|status| {
                        if failed_on_a_down_shard(&status) {
                            Some(SHARD_MESSAGE)
                        } else if failed_on_a_connection(&status) {
                            // A database not yet found down: the second
                            // before its health check notices.
                            Some(CONNECTION_MESSAGE)
                        } else {
                            None
                        }
                    })
                };
                if let Some(message) = replace {
                    let headers = response.headers_mut();
                    let _ = tonic::Status::unavailable(message).add_header(headers);
                }
            }
            Ok(response)
        })
    }
}

/// The trailers-only answer a call gets while the database is down.
fn unavailable<ResBody: Default>() -> http::Response<ResBody> {
    let mut response = http::Response::new(ResBody::default());
    let headers = response.headers_mut();
    headers.insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/grpc"),
    );
    let _ = tonic::Status::unavailable(MESSAGE).add_header(headers);
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Held by each test that marks a database down, for its whole body:
    /// the list of databases down is one for the whole process.
    static MARKS_A_DATABASE_DOWN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    fn answering(
        status: &'static str,
    ) -> impl Service<
        http::Request<()>,
        Response = http::Response<()>,
        Error = std::convert::Infallible,
        Future = std::future::Ready<Result<http::Response<()>, std::convert::Infallible>>,
    > + Clone {
        tower::service_fn(move |_: http::Request<()>| {
            let mut response = http::Response::new(());
            response
                .headers_mut()
                .insert("grpc-status", HeaderValue::from_static(status));
            std::future::ready(Ok(response))
        })
    }

    async fn status_through(layer: &DatabaseDownLayer, status: &'static str) -> String {
        let mut service = layer.layer(answering(status));
        let response = service.call(http::Request::new(())).await.unwrap();
        response.headers()["grpc-status"]
            .to_str()
            .unwrap()
            .to_string()
    }

    #[tokio::test]
    async fn while_the_database_does_not_answer_calls_are_unavailable() {
        let options: sqlx::postgres::PgConnectOptions =
            "postgresql://nobody@127.0.0.1:1/none".parse().unwrap();
        let probe = DatabaseProbe::watch(options);
        let layer = DatabaseDownLayer::new(Some(probe.clone()));
        tokio::time::timeout(Duration::from_secs(5), async {
            while !probe.is_down() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the probe sees the database down");
        assert_eq!(status_through(&layer, "0").await, "14", "answered at once");
        assert_eq!(status_through(&layer, "13").await, "14");
    }

    /// A database that refuses the probe's connection, as one with every
    /// connection slot taken does, still answers: calls are not refused for
    /// it. Here it refuses a user that does not exist.
    #[tokio::test]
    #[ignore] // Requires PostgreSQL
    async fn a_database_that_refuses_the_probe_is_not_down() {
        let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
            "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
        });
        let options: sqlx::postgres::PgConnectOptions = url.parse().unwrap();
        let probe = DatabaseProbe::watch(options.username("no_such_role").password("x"));
        tokio::time::sleep(ASK_EVERY * (MISSES_FOR_DOWN + 2)).await;
        assert!(!probe.is_down(), "a refusal is an answer");
    }

    /// A database refusing because it is starting, stopping or recovering
    /// is down; one refusing for any other reason answers.
    #[test]
    fn a_database_shutting_down_is_down_and_one_out_of_slots_is_not() {
        for down in ["57P01", "57P02", "57P03", "57014"] {
            assert!(!refusal_is_an_answer(Some(down)), "{down}");
        }
        for answers in ["53300", "28P01", "3D000", "42501"] {
            assert!(refusal_is_an_answer(Some(answers)), "{answers}");
        }
        assert!(refusal_is_an_answer(None));
    }

    fn failing(
        message: &'static str,
    ) -> impl Service<
        http::Request<()>,
        Response = http::Response<()>,
        Error = std::convert::Infallible,
        Future = std::future::Ready<Result<http::Response<()>, std::convert::Infallible>>,
    > + Clone {
        tower::service_fn(move |_: http::Request<()>| {
            let mut response = http::Response::new(());
            let _ = tonic::Status::internal(message).add_header(response.headers_mut());
            std::future::ready(Ok(response))
        })
    }

    #[tokio::test]
    async fn a_request_failed_by_a_down_shard_database_is_unavailable() {
        let _marking = MARKS_A_DATABASE_DOWN.lock().await;
        use orcher_storage::sharding::database_health;
        let failed = "Failed to load run: error communicating with database: \
                      No such file or directory (os error 2)";
        let through = |message: &'static str| async move {
            let layer = DatabaseDownLayer::new(Some(Arc::new(DatabaseProbe::default())));
            let mut service = layer.layer(failing(message));
            let response = service.call(http::Request::new(())).await.unwrap();
            tonic::Status::from_header_map(response.headers()).unwrap()
        };
        let before_it_is_noticed = through(failed).await;
        assert_eq!(
            before_it_is_noticed.code(),
            tonic::Code::Unavailable,
            "a connection failure, before any database is found down"
        );
        assert_eq!(before_it_is_noticed.message(), CONNECTION_MESSAGE);
        assert_eq!(
            through(
                "Failed to look up a start: error communicating with database: connection reset"
            )
            .await
            .code(),
            tonic::Code::Unavailable
        );
        database_health::mark_down_for_test("127.0.0.1:9/down_shard");
        let status = through(failed).await;
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(status.message(), SHARD_MESSAGE);
        assert_eq!(
            through("Failed to decode the input").await.code(),
            tonic::Code::Internal,
            "another failure stays as it was"
        );
        database_health::mark_up_for_test("127.0.0.1:9/down_shard");
    }

    #[tokio::test]
    async fn a_handlers_error_keeps_its_code_and_message() {
        let _marking = MARKS_A_DATABASE_DOWN.lock().await;
        use orcher_storage::sharding::database_health;
        let from_a_handler = |message: &'static str| {
            tower::service_fn(move |_: http::Request<()>| {
                let mut response = http::Response::new(());
                let mut metadata = tonic::metadata::MetadataMap::new();
                metadata.insert(
                    orcher_core::grpc::services::workflow::FROM_HANDLER_MARKER,
                    tonic::metadata::MetadataValue::from_static(
                        orcher_core::grpc::services::workflow::FROM_A_HANDLER,
                    ),
                );
                let _ = tonic::Status::with_metadata(tonic::Code::Internal, message, metadata)
                    .add_header(response.headers_mut());
                std::future::ready(Ok::<_, std::convert::Infallible>(response))
            })
        };
        let texts = [
            "Query handler error: No such file or directory",
            "Query handler error: error communicating with database",
            "Query handler error: pool timed out while waiting for an open connection",
        ];
        for down in [false, true] {
            let probe = Arc::new(DatabaseProbe::default());
            if down {
                database_health::mark_down_for_test("127.0.0.1:9/handler_shard");
            }
            for text in texts {
                let layer = DatabaseDownLayer::new(Some(probe.clone()));
                let mut service = layer.layer(from_a_handler(text));
                let response = service.call(http::Request::new(())).await.unwrap();
                let status = tonic::Status::from_header_map(response.headers()).unwrap();
                assert_eq!(status.code(), tonic::Code::Internal, "{text}, down: {down}");
                assert_eq!(status.message(), text, "down: {down}");
            }
            if down {
                database_health::mark_up_for_test("127.0.0.1:9/handler_shard");
            }
        }
    }

    #[tokio::test]
    async fn while_it_answers_every_answer_passes_through() {
        let layer = DatabaseDownLayer::new(Some(Arc::new(DatabaseProbe::default())));
        assert_eq!(status_through(&layer, "13").await, "13");
        assert_eq!(status_through(&layer, "0").await, "0");
        let layer = DatabaseDownLayer::default();
        assert_eq!(status_through(&layer, "13").await, "13");
    }
}
