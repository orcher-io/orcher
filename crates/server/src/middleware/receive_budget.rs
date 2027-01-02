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
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);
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
