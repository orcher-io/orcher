//! Refuse requests that a web page of another site makes a browser send.
//!
//! A browser sends a page's requests to any address the page names, the
//! engine's on this machine included. Two checks keep such requests out:
//!
//! - **Host**, when the engine asks for no credential. A page can rebind its
//!   own domain name to this machine's address, and its requests then reach
//!   the engine as its own origin, with its domain in `Host`. Without sign-in
//!   nothing else would tell them apart, so a `Host` that is a name must be
//!   `localhost`, the name the engine is bound to, or one of the allowed
//!   hosts (`ORCHER_ALLOWED_HOSTS`). An address (`127.0.0.1`, `10.0.0.5`,
//!   `[::1]`) is let through: a page cannot make a browser send one in place
//!   of its own name.
//! - **Origin**, on writes, whatever the authentication. Browsers send some
//!   cross-site writes (a form's `POST`, or one with no body) without asking
//!   first, so CORS does not stop them reaching the engine. A write whose
//!   `Origin` is neither the engine's own nor one of `CORS_ALLOWED_ORIGINS`
//!   is refused. Requests with no `Origin` — the CLI, the SDKs, `curl` — are
//!   not a browser's page and are let through.

use axum::body::Body;
use axum::http::{header, HeaderMap, Method, Request, StatusCode, Uri};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use std::net::IpAddr;
use tracing::warn;

/// Which requests the REST API accepts, by `Host` and `Origin`.
#[derive(Debug, Clone, Default)]
pub struct RequestOrigins {
    /// Check `Host`: the engine asks for no credential.
    pub check_host: bool,
    /// Host names accepted besides `localhost` and addresses, lowercase.
    pub allowed_hosts: Vec<String>,
    /// Origins whose pages may write, besides the engine's own. `None` when
    /// any may (`CORS_ALLOWED_ORIGINS=*`).
    pub allowed_origins: Option<Vec<String>>,
}

impl RequestOrigins {
    /// Read the allowed hosts from `ORCHER_ALLOWED_HOSTS` (comma-separated)
    /// and the allowed origins from `CORS_ALLOWED_ORIGINS`.
    #[must_use]
    pub fn from_env(check_host: bool, bound_host: &str) -> Self {
        let mut allowed_hosts: Vec<String> = std::env::var("ORCHER_ALLOWED_HOSTS")
            .unwrap_or_default()
            .split(',')
            .map(|host| host.trim().to_ascii_lowercase())
            .filter(|host| !host.is_empty())
            .collect();
        let bound = hostname(bound_host).to_ascii_lowercase();
        if !bound.is_empty() && bound.parse::<IpAddr>().is_err() {
            allowed_hosts.push(bound);
        }
        Self {
            check_host,
            allowed_hosts,
            allowed_origins: crate::server::cors_allowed_origins(),
        }
    }

    /// Why the request is refused, if it is.
    ///
    /// The name the request was sent to is the URI's authority when it has
    /// one, as HTTP/2 carries it (`:authority`, with no `Host` header), and
    /// the `Host` header otherwise, as HTTP/1.1 carries it.
    pub fn refusal(&self, method: &Method, uri: &Uri, headers: &HeaderMap) -> Option<&'static str> {
        let host = uri
            .authority()
            .map(|authority| authority.as_str())
            .or_else(|| {
                headers
                    .get(header::HOST)
                    .and_then(|value| value.to_str().ok())
            })
            .unwrap_or_default();
        if self.check_host && !self.host_allowed(host) {
            return Some(
                "The Host of this request is not one this engine answers to without sign-in. \
                 Add it to ORCHER_ALLOWED_HOSTS to reach the engine by that name.",
            );
        }
        let writes = !matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS);
        if writes {
            if let Some(origin) = headers.get(header::ORIGIN) {
                let origin = origin.to_str().unwrap_or_default();
                if !self.origin_allowed(origin, host) {
                    return Some(
                        "Writes from a web page of another origin are refused. Add the origin to \
                         CORS_ALLOWED_ORIGINS to let its pages write.",
                    );
                }
            }
        }
        None
    }

    fn host_allowed(&self, host: &str) -> bool {
        let name = hostname(host).to_ascii_lowercase();
        if name.is_empty() {
            return false;
        }
        name == "localhost"
            || name.ends_with(".localhost")
            || name.parse::<IpAddr>().is_ok()
            || self.allowed_hosts.contains(&name)
    }

    fn origin_allowed(&self, origin: &str, host: &str) -> bool {
        let Some(allowed) = &self.allowed_origins else {
            return true;
        };
        // The engine's own pages, as the dashboard served beside the API.
        let own = origin
            .split_once("://")
            .is_some_and(|(_, authority)| authority.eq_ignore_ascii_case(host));
        own || allowed
            .iter()
            .any(|allowed| allowed.trim_end_matches('/').eq_ignore_ascii_case(origin))
    }
}

/// The host name of a `Host` value or bind address: without its port, and
/// without the brackets around an IPv6 address.
fn hostname(host: &str) -> &str {
    let host = host.trim();
    if let Some(rest) = host.strip_prefix('[') {
        return rest.split_once(']').map_or(rest, |(address, _)| address);
    }
    match host.rsplit_once(':') {
        // One colon: a name or IPv4 address and a port. More: a bare IPv6.
        Some((name, port)) if !name.contains(':') && port.parse::<u16>().is_ok() => name,
        _ => host,
    }
}

/// The middleware: refuses with 403 what [`RequestOrigins::refusal`] refuses.
pub async fn guard(origins: RequestOrigins, request: Request<Body>, next: Next) -> Response {
    if let Some(reason) = origins.refusal(request.method(), request.uri(), request.headers()) {
        warn!(
            method = %request.method(),
            path = %request.uri().path(),
            host = ?request.headers().get(header::HOST),
            origin = ?request.headers().get(header::ORIGIN),
            "Refused a request from a web page of another site"
        );
        return (StatusCode::FORBIDDEN, reason).into_response();
    }
    next.run(request).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn headers(host: &str, origin: Option<&str>) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, HeaderValue::from_str(host).unwrap());
        if let Some(origin) = origin {
            headers.insert(header::ORIGIN, HeaderValue::from_str(origin).unwrap());
        }
        headers
    }

    fn without_sign_in() -> RequestOrigins {
        RequestOrigins {
            check_host: true,
            allowed_hosts: vec!["orcher.internal".to_string()],
            allowed_origins: Some(vec!["http://localhost:3000".to_string()]),
        }
    }

    /// A rebound name reaches the engine as its own origin; without sign-in,
    /// its Host is what gives it away.
    #[test]
    fn a_rebound_name_is_refused_without_sign_in() {
        let origins = without_sign_in();
        for host in ["evil.example", "evil.example:8080"] {
            assert!(origins
                .refusal(
                    &Method::GET,
                    &Uri::from_static("/api/v1/workflows"),
                    &headers(host, None)
                )
                .is_some());
        }
        let same_origin = headers("evil.example:8080", Some("http://evil.example:8080"));
        assert!(origins
            .refusal(
                &Method::POST,
                &Uri::from_static("/api/v1/workflows"),
                &same_origin
            )
            .is_some());
    }

    #[test]
    fn local_names_addresses_and_allowed_hosts_are_answered() {
        let origins = without_sign_in();
        for host in [
            "localhost:8080",
            "LOCALHOST",
            "app.localhost:8080",
            "127.0.0.1:8080",
            "10.0.0.5",
            "[::1]:8080",
            "orcher.internal:8080",
        ] {
            assert_eq!(
                origins.refusal(
                    &Method::GET,
                    &Uri::from_static("/api/v1/workflows"),
                    &headers(host, None)
                ),
                None,
                "{host}"
            );
        }
    }

    /// With sign-in, a credential tells callers apart, and any Host is served.
    #[test]
    fn any_host_is_answered_with_sign_in() {
        let origins = RequestOrigins {
            check_host: false,
            ..without_sign_in()
        };
        assert_eq!(
            origins.refusal(
                &Method::GET,
                &Uri::from_static("/api/v1/workflows"),
                &headers("orcher.example.com", None)
            ),
            None
        );
    }

    /// A form's POST, or one with no body, is sent cross-site without asking
    /// first; it is refused here whatever the authentication.
    #[test]
    fn a_write_from_another_origin_is_refused() {
        for check_host in [true, false] {
            let origins = RequestOrigins {
                check_host,
                ..without_sign_in()
            };
            let request = headers("localhost:8080", Some("https://evil.example"));
            for method in [Method::POST, Method::PUT, Method::PATCH, Method::DELETE] {
                assert!(
                    origins
                        .refusal(&method, &Uri::from_static("/api/v1/workflows"), &request)
                        .is_some(),
                    "{method}"
                );
            }
            assert_eq!(
                origins.refusal(
                    &Method::GET,
                    &Uri::from_static("/api/v1/workflows"),
                    &request
                ),
                None
            );
        }
    }

    #[test]
    fn writes_from_the_engines_own_and_allowed_origins_are_taken() {
        let origins = without_sign_in();
        for (host, origin) in [
            ("localhost:8080", Some("http://localhost:8080")),
            ("localhost:8080", Some("http://localhost:3000")),
            ("localhost:8080", None),
        ] {
            assert_eq!(
                origins.refusal(
                    &Method::POST,
                    &Uri::from_static("/api/v1/workflows"),
                    &headers(host, origin)
                ),
                None,
                "{origin:?}"
            );
        }
    }

    #[test]
    fn any_origin_may_write_when_cors_allows_all() {
        let origins = RequestOrigins {
            allowed_origins: None,
            ..without_sign_in()
        };
        let request = headers("localhost:8080", Some("https://elsewhere.example"));
        assert_eq!(
            origins.refusal(
                &Method::POST,
                &Uri::from_static("/api/v1/workflows"),
                &request
            ),
            None
        );
    }

    /// HTTP/2 sends the name in `:authority`, which the request's URI carries,
    /// and no `Host` header.
    #[tokio::test]
    async fn the_name_of_an_http2_request_is_its_authority() {
        use tower::ServiceExt as _;

        let origins = without_sign_in();
        let app = axum::Router::new()
            .route("/api/v1/workflows", axum::routing::post(|| async { "ok" }))
            .layer(axum::middleware::from_fn(move |request, next| {
                guard(origins.clone(), request, next)
            }));
        let send = |uri: &'static str, origin: Option<&'static str>| {
            let app = app.clone();
            async move {
                let mut request = Request::builder()
                    .method(Method::POST)
                    .uri(uri)
                    .version(axum::http::Version::HTTP_2);
                if let Some(origin) = origin {
                    request = request.header(header::ORIGIN, origin);
                }
                app.oneshot(request.body(Body::empty()).unwrap())
                    .await
                    .unwrap()
                    .status()
            }
        };

        assert_eq!(
            send("http://127.0.0.1:8080/api/v1/workflows", None).await,
            StatusCode::OK
        );
        assert_eq!(
            send("http://localhost:8080/api/v1/workflows", None).await,
            StatusCode::OK
        );
        assert_eq!(
            send(
                "http://localhost:8080/api/v1/workflows",
                Some("http://localhost:8080")
            )
            .await,
            StatusCode::OK,
            "a write from the engine's own origin"
        );
        assert_eq!(
            send("http://evil.example:8080/api/v1/workflows", None).await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            send(
                "http://localhost:8080/api/v1/workflows",
                Some("https://evil.example")
            )
            .await,
            StatusCode::FORBIDDEN
        );
    }

    #[test]
    fn a_host_name_is_read_without_its_port() {
        assert_eq!(hostname("localhost:8080"), "localhost");
        assert_eq!(hostname("[::1]:8080"), "::1");
        assert_eq!(hostname("::1"), "::1");
        assert_eq!(hostname("0.0.0.0:8080"), "0.0.0.0");
        assert_eq!(hostname("example.com"), "example.com");
    }
}
