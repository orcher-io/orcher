//! The engine's gRPC connections and the calls open on each, so that a
//! connection left holding only calls the engine has given up on can be
//! closed.
//!
//! A stream the engine ends is not over for HTTP/2 until what is queued on it
//! has been sent, and a client that stops reading (a frozen process) takes
//! none of it: flow control holds the stream, and the gRPC server, which stops
//! only once every stream has ended, waits for it to its drain deadline. Only
//! a reset frees such a stream, and a handler cannot reset its own; closing
//! the connection does. A connection is closed only once every call left on
//! it has been given up on, so one shared with calls still served, as behind
//! a proxy that carries many clients on one connection, is left alone.
//!
//! A connection with no call left is closed too once the server is stopping
//! ([`Connections::stopping`]): the server's own graceful close of such a
//! connection waits for the client to acknowledge it, which a frozen process
//! never does.
//!
//! [`ConnectionsLayer`] counts the calls, [`ClosableIo`] closes the
//! connection, and a handler gives up on its call with [`Call::abandon`],
//! found in the call's extensions. Without the layer a call has no [`Call`],
//! and nothing is closed.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use futures::task::AtomicWaker;
use tonic::codegen::{http, BoxFuture};
use tonic::transport::server::{Connected, TcpConnectInfo, TlsConnectInfo};
use tower::{Layer, Service};

/// The engine's open connections, by the peer address each was accepted
/// from, and the calls open on each.
#[derive(Debug, Clone, Default)]
pub struct Connections {
    open: Arc<Mutex<HashMap<SocketAddr, Connection>>>,
    next_call: Arc<AtomicU64>,
    stopping: Arc<AtomicBool>,
}

#[derive(Debug)]
struct Connection {
    close: Arc<CloseSignal>,
    /// The calls open on it, each with whether it has been given up on.
    calls: HashMap<u64, bool>,
}

impl Connection {
    /// Whether nothing is served on it any more: every call left on it has
    /// been given up on, and, unless the server is stopping, there is one.
    fn nothing_served(&self, stopping: bool) -> bool {
        (stopping || !self.calls.is_empty()) && self.calls.values().all(|abandoned| *abandoned)
    }
}

/// Tells a connection's reads and writes that it is closed.
#[derive(Debug, Default)]
struct CloseSignal {
    closed: AtomicBool,
    read: AtomicWaker,
    write: AtomicWaker,
}

impl CloseSignal {
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.read.wake();
        self.write.wake();
    }

    fn is_closed(&self, waker: &AtomicWaker, cx: &Context<'_>) -> bool {
        waker.register(cx.waker());
        self.closed.load(Ordering::Acquire)
    }
}

impl Connections {
    /// Track `io`, accepted from `peer`, so it can be closed.
    pub fn track<T>(&self, io: T, peer: Option<SocketAddr>) -> ClosableIo<T> {
        let close = Arc::new(CloseSignal::default());
        if let Some(peer) = peer {
            self.open.lock().expect("connections lock").insert(
                peer,
                Connection {
                    close: Arc::clone(&close),
                    calls: HashMap::new(),
                },
            );
        }
        ClosableIo {
            io,
            close,
            tracked: peer.map(|peer| (self.clone(), peer)),
        }
    }

    /// The server is stopping: close every connection on which nothing is
    /// served, and each other one once nothing is.
    pub fn stopping(&self) {
        self.stopping.store(true, Ordering::Release);
        let open = self.open.lock().expect("connections lock");
        let idle = open
            .values()
            .filter(|connection| connection.nothing_served(true))
            .inspect(|connection| connection.close.close())
            .count();
        if idle > 0 {
            tracing::debug!(idle, "Closed the gRPC connections with no call left");
        }
    }

    /// A call opened on the connection from `peer`, if it is tracked.
    fn call_opened(&self, peer: SocketAddr) -> Option<(Call, CallEnd)> {
        let mut open = self.open.lock().expect("connections lock");
        let connection = open.get_mut(&peer)?;
        let id = self.next_call.fetch_add(1, Ordering::Relaxed);
        connection.calls.insert(id, false);
        let call = Call {
            connections: self.clone(),
            peer,
            id,
        };
        let end = CallEnd {
            connections: self.clone(),
            peer,
            id,
        };
        Some((call, end))
    }

    /// Mark call `id` on `peer`'s connection given up on (`Some(true)`) or
    /// ended (`None`), and close the connection if only calls given up on are
    /// left on it.
    fn update(&self, peer: SocketAddr, id: u64, abandoned: Option<bool>) {
        let mut open = self.open.lock().expect("connections lock");
        let Some(connection) = open.get_mut(&peer) else {
            return;
        };
        match abandoned {
            Some(abandoned) => {
                if let Some(call) = connection.calls.get_mut(&id) {
                    *call = abandoned;
                }
            }
            None => {
                connection.calls.remove(&id);
            }
        }
        let abandoned = connection.calls.len();
        if connection.nothing_served(self.stopping.load(Ordering::Acquire))
            && !connection.close.closed.load(Ordering::Acquire)
        {
            if abandoned > 0 {
                tracing::info!(
                    %peer,
                    calls = abandoned,
                    "Closing a gRPC connection: every call left on it was given up on"
                );
            }
            connection.close.close();
        }
    }

    fn forget(&self, peer: SocketAddr, close: &Arc<CloseSignal>) {
        let mut open = self.open.lock().expect("connections lock");
        if open
            .get(&peer)
            .is_some_and(|connection| Arc::ptr_eq(&connection.close, close))
        {
            open.remove(&peer);
        }
    }
}

/// A call, as its handler sees it in the request's extensions.
#[derive(Debug, Clone)]
pub struct Call {
    connections: Connections,
    peer: SocketAddr,
    id: u64,
}

impl Call {
    /// The handler gives up on this call, whose client takes nothing more of
    /// it: once every call left on its connection has been given up on, the
    /// connection is closed.
    pub fn abandon(&self) {
        self.connections.update(self.peer, self.id, Some(true));
    }
}

/// Ends a call when dropped, with its response.
#[derive(Debug)]
struct CallEnd {
    connections: Connections,
    peer: SocketAddr,
    id: u64,
}

impl Drop for CallEnd {
    fn drop(&mut self) {
        self.connections.update(self.peer, self.id, None);
    }
}

/// A connection that can be closed from outside it: from then on, its reads
/// and writes fail, and the server drops it.
#[derive(Debug)]
pub struct ClosableIo<T> {
    io: T,
    close: Arc<CloseSignal>,
    tracked: Option<(Connections, SocketAddr)>,
}

impl<T> ClosableIo<T> {
    /// The connection itself.
    pub fn get_ref(&self) -> &T {
        &self.io
    }
}

impl<T> Drop for ClosableIo<T> {
    fn drop(&mut self) {
        if let Some((connections, peer)) = &self.tracked {
            connections.forget(*peer, &self.close);
        }
    }
}

fn closed() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::ConnectionAborted,
        "the engine closed the connection",
    )
}

impl<T: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for ClosableIo<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.close.is_closed(&self.close.read, cx) {
            return Poll::Ready(Err(closed()));
        }
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl<T: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for ClosableIo<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        if self.close.is_closed(&self.close.write, cx) {
            return Poll::Ready(Err(closed()));
        }
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        if self.close.is_closed(&self.close.write, cx) {
            return Poll::Ready(Err(closed()));
        }
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        if self.close.is_closed(&self.close.write, cx) {
            return Poll::Ready(Err(closed()));
        }
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

impl<T: Connected> Connected for ClosableIo<T> {
    type ConnectInfo = T::ConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.io.connect_info()
    }
}

/// The peer a request came from, as tonic records it.
fn peer_of<B>(request: &http::Request<B>) -> Option<SocketAddr> {
    let extensions = request.extensions();
    extensions
        .get::<TcpConnectInfo>()
        .and_then(TcpConnectInfo::remote_addr)
        .or_else(|| {
            extensions
                .get::<TlsConnectInfo<TcpConnectInfo>>()
                .and_then(|info| info.get_ref().remote_addr())
        })
}

/// Counts each call on its connection, from its request until its response
/// has been sent or dropped, and gives its handler a [`Call`].
#[derive(Debug, Clone)]
pub struct ConnectionsLayer {
    connections: Connections,
}

impl ConnectionsLayer {
    /// Count calls on the connections `connections` tracks.
    pub fn new(connections: Connections) -> Self {
        Self { connections }
    }
}

impl<S> Layer<S> for ConnectionsLayer {
    type Service = CountCalls<S>;

    fn layer(&self, inner: S) -> Self::Service {
        CountCalls {
            inner,
            connections: self.connections.clone(),
        }
    }
}

/// See [`ConnectionsLayer`].
#[derive(Debug, Clone)]
pub struct CountCalls<S> {
    inner: S,
    connections: Connections,
}

impl<S, ReqBody, ResBody> Service<http::Request<ReqBody>> for CountCalls<S>
where
    S: Service<http::Request<ReqBody>, Response = http::Response<ResBody>>,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    ResBody: Send + 'static,
{
    type Response = http::Response<CallBody<ResBody>>;
    type Error = S::Error;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: http::Request<ReqBody>) -> Self::Future {
        let end = peer_of(&request)
            .and_then(|peer| self.connections.call_opened(peer))
            .map(|(call, end)| {
                request.extensions_mut().insert(call);
                end
            });
        let answer = self.inner.call(request);
        Box::pin(async move {
            let response = answer.await?;
            Ok(response.map(|body| CallBody { body, _end: end }))
        })
    }
}

/// A response body that ends its call when dropped.
#[derive(Debug)]
pub struct CallBody<B> {
    body: B,
    _end: Option<CallEnd>,
}

impl<B: http_body::Body + Unpin> http_body::Body for CallBody<B> {
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.body).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tracked(connections: &Connections, peer: SocketAddr) -> ClosableIo<()> {
        connections.track((), Some(peer))
    }

    fn is_closed(io: &ClosableIo<()>) -> bool {
        io.close.closed.load(Ordering::Acquire)
    }

    #[test]
    fn a_connection_whose_calls_were_all_given_up_on_is_closed() {
        let connections = Connections::default();
        let peer: SocketAddr = "127.0.0.1:4000".parse().unwrap();
        let io = tracked(&connections, peer);
        let (first, _first_end) = connections.call_opened(peer).unwrap();
        let (second, second_end) = connections.call_opened(peer).unwrap();
        first.abandon();
        assert!(!is_closed(&io), "another call is still served");
        drop(second_end);
        assert!(is_closed(&io), "only a call given up on was left");
        drop(second);
    }

    #[test]
    fn a_connection_with_a_call_still_served_stays_open() {
        let connections = Connections::default();
        let peer: SocketAddr = "127.0.0.1:4001".parse().unwrap();
        let io = tracked(&connections, peer);
        let (first, _first_end) = connections.call_opened(peer).unwrap();
        let (_second, _second_end) = connections.call_opened(peer).unwrap();
        first.abandon();
        assert!(!is_closed(&io));
    }

    #[test]
    fn a_connection_whose_calls_ended_stays_open() {
        let connections = Connections::default();
        let peer: SocketAddr = "127.0.0.1:4002".parse().unwrap();
        let io = tracked(&connections, peer);
        let (_call, end) = connections.call_opened(peer).unwrap();
        drop(end);
        assert!(!is_closed(&io), "no call was given up on");
    }

    #[test]
    fn a_stopping_server_closes_connections_as_their_calls_end() {
        let connections = Connections::default();
        let idle_peer: SocketAddr = "127.0.0.1:4004".parse().unwrap();
        let busy_peer: SocketAddr = "127.0.0.1:4005".parse().unwrap();
        let idle = tracked(&connections, idle_peer);
        let busy = tracked(&connections, busy_peer);
        let (_call, end) = connections.call_opened(busy_peer).unwrap();
        connections.stopping();
        assert!(is_closed(&idle), "nothing is served on it");
        assert!(!is_closed(&busy), "a call is still served");
        drop(end);
        assert!(is_closed(&busy), "its last call ended");
    }

    #[test]
    fn a_dropped_connection_is_forgotten() {
        let connections = Connections::default();
        let peer: SocketAddr = "127.0.0.1:4003".parse().unwrap();
        drop(tracked(&connections, peer));
        assert!(connections.call_opened(peer).is_none());
    }
}
