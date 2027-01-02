//! REST requests counted against the engine's receive budget.
//!
//! The REST API hands each request to the engine's gRPC services in-process,
//! where nothing counts it again, so it is counted here, once: its declared
//! length before its body is read, and whatever arrives past that as it
//! does. The room is held until the request has been answered. See
//! [`orcher_core::grpc::receive_budget`].

use std::sync::Arc;

use axum::{
    body::Body, extract::Request, middleware::Next, response::IntoResponse, response::Response,
};
use orcher_core::grpc::receive_budget::{
    self as budget, Part, ReceiveBudget, ReceivedBytes, ReservingBody, Wait,
};

/// Count the request against the receive budget, by the organization the
/// authentication found, until it is answered. Goes inside authentication.
pub async fn hold_to_receive_budget(request: Request, next: Next) -> Response {
    let shared = ReceiveBudget::shared();
    let org = request
        .extensions()
        .get::<orcher_core::auth::Principal>()
        .and_then(|p| p.organization_id);
    let declared = request
        .headers()
        .get(axum::http::header::CONTENT_LENGTH)
        // One too long to read is over every limit.
        .map(|v| {
            v.to_str()
                .ok()
                .and_then(|v| v.trim().parse::<usize>().ok())
                .unwrap_or(usize::MAX)
        })
        .unwrap_or(0);
    // A length no request may have is refused before it holds any room:
    // reserved, it would keep every other request out until its sender hung
    // up, and its body would be refused at the limit anyway.
    let limit = orcher_core::grpc::payload_limits::max_message_bytes_from_env();
    if declared > limit {
        return (
            axum::http::StatusCode::PAYLOAD_TOO_LARGE,
            format!("the request body is {declared} bytes, over the limit of {limit} bytes"),
        )
            .into_response();
    }
    let received = ReceivedBytes::default();
    if declared > 0 {
        match shared
            .reserve(
                Part::General,
                org,
                declared.saturating_mul(budget::MEMORY_PER_BYTE),
                Wait::Call,
            )
            .await
        {
            Ok(reservation) => received.push(reservation),
            Err(refused) => {
                return crate::error::ServerError::from_status(refused.status()).into_response()
            }
        }
    }
    let (parts, body) = request.into_parts();
    let body = Body::new(ReservingBody::new(
        body,
        Arc::clone(shared),
        org,
        received.clone(),
        declared,
    ));
    let response = next.run(Request::from_parts(parts, body)).await;
    drop(received);
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::{header, Method, StatusCode};
    use tower::ServiceExt as _;

    /// A request declaring more than any may have is refused at once,
    /// holding no room: held, it would keep every other request out until
    /// its sender hung up.
    #[tokio::test]
    async fn a_length_over_the_limit_is_refused_before_it_holds_room() {
        let app = axum::Router::new()
            .route(
                "/api/v1/workflows",
                axum::routing::post(|_: axum::body::Bytes| async { "ok" }),
            )
            .layer(axum::middleware::from_fn(hold_to_receive_budget));
        let limit = orcher_core::grpc::payload_limits::max_message_bytes_from_env();
        for declared in [
            (limit + 1).to_string(),
            (100u64 << 30).to_string(),
            "99999999999999999999999".to_string(),
        ] {
            let request = Request::builder()
                .method(Method::POST)
                .uri("/api/v1/workflows")
                .header(header::CONTENT_LENGTH, declared.as_str())
                .body(Body::empty())
                .unwrap();
            let answer = tokio::time::timeout(
                std::time::Duration::from_secs(1),
                app.clone().oneshot(request),
            )
            .await
            .expect("answered at once")
            .unwrap();
            assert_eq!(answer.status(), StatusCode::PAYLOAD_TOO_LARGE, "{declared}");
            assert_eq!(ReceiveBudget::shared().held(Part::General, None).0, 0);
        }
    }
}
