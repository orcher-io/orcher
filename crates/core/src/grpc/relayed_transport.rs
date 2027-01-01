//! The transport of work claimed for a worker on another engine.
//!
//! A worker session claims work with the poll's own code, inside
//! [`over_stream`], so that the poll and schedule-to-start metrics it
//! records are labelled `transport="stream"`. A claim relayed to the engine
//! that owns the work runs there in a request of its own, where that scope
//! is gone, and its metrics said `transport="poll"`. The relay now names the
//! transport in [`TRANSPORT_HEADER`], and [`RelayedTransportLayer`] serves a
//! relayed request that names the stream inside [`over_stream`] again.
//!
//! The header only labels metrics, and is read only on a relayed request,
//! one that carries [`FORWARDED_BY_HEADER`].

use std::task::{Context, Poll};

use orcher_monitoring::metrics::polling::{over_stream, Transport};
use tonic::codegen::{http, BoxFuture};
use tower::{Layer, Service};

use crate::grpc::forward::FORWARDED_BY_HEADER;

/// Names, on a relayed request, the transport of the work it claims:
/// `stream` for a worker session's. Absent: a poll.
pub const TRANSPORT_HEADER: &str = "x-orcher-transport";

/// The value of [`TRANSPORT_HEADER`] to send with a relay made now, if any.
pub fn header_value() -> Option<&'static str> {
    (Transport::current() == Transport::Stream).then(|| Transport::Stream.as_str())
}

/// Whether the request with `headers` is a relay of a worker session's
/// claim.
fn relayed_over_stream(headers: &http::HeaderMap) -> bool {
    headers.contains_key(FORWARDED_BY_HEADER)
        && headers
            .get(TRANSPORT_HEADER)
            .is_some_and(|value| value.as_bytes() == Transport::Stream.as_str().as_bytes())
}

/// Serves each relayed request that names the stream as its transport
/// inside [`over_stream`].
#[derive(Debug, Clone, Copy, Default)]
pub struct RelayedTransportLayer;

impl<S> Layer<S> for RelayedTransportLayer {
    type Service = RelayedTransport<S>;

    fn layer(&self, inner: S) -> Self::Service {
        RelayedTransport { inner }
    }
}

/// See [`RelayedTransportLayer`].
#[derive(Debug, Clone)]
pub struct RelayedTransport<S> {
    inner: S,
}

impl<S, ReqBody> Service<http::Request<ReqBody>> for RelayedTransport<S>
where
    S: Service<http::Request<ReqBody>>,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<ReqBody>) -> Self::Future {
        let streamed = relayed_over_stream(request.headers());
        let answer = self.inner.call(request);
        if streamed {
            Box::pin(over_stream(answer))
        } else {
            Box::pin(answer)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_relay_that_names_the_stream_is_served_over_it() {
        let mut headers = http::HeaderMap::new();
        headers.insert(TRANSPORT_HEADER, "stream".parse().unwrap());
        assert!(!relayed_over_stream(&headers), "not relayed");
        headers.insert(FORWARDED_BY_HEADER, "node-a".parse().unwrap());
        assert!(relayed_over_stream(&headers));
        headers.insert(TRANSPORT_HEADER, "poll".parse().unwrap());
        assert!(!relayed_over_stream(&headers));
    }

    #[tokio::test]
    async fn a_relay_made_over_the_stream_names_it() {
        assert_eq!(header_value(), None);
        assert_eq!(over_stream(async { header_value() }).await, Some("stream"));
    }
}
