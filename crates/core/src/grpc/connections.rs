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
//! Either way, the connection is closed only once nothing has been written
//! to it for [`QUIET`], and no call on it has ended for as long: a call's
//! answer counts as sent once it is handed to HTTP/2, before it is written,
//! and a client that reads keeps the writes going until it has it all, so
//! its connection is not closed on it. The quiet time counts from the last
//! write or call end, not from when the last call was given up on: a session
//! gives up on a worker that has already gone quiet. A
//! client that pauses longer than that with an answer still unsent looks
//! frozen, and can lose that answer.
//!
//! [`ConnectionsLayer`] counts the calls, [`ClosableIo`] closes the
//! connection, and a handler gives up on its call with [`Call::abandon`],
//! found in the call's extensions. Without the layer a call has no [`Call`],
//! and nothing is closed.

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use futures::task::AtomicWaker;
use tonic::codegen::{http, BoxFuture};
use tonic::transport::server::{Connected, TcpConnectInfo, TlsConnectInfo};
use tower::{Layer, Service};

/// How long a connection on which nothing is served any more must go with
/// nothing written to it before it is closed: past a client's short pauses
/// (a garbage collection, a busy machine).
pub const QUIET: Duration = Duration::from_secs(3);

/// A connection's peer and local address: unique among open connections,
/// where the peer address alone is not when the engine listens on more than
/// one local address.
type Key = (SocketAddr, Option<SocketAddr>);

/// The engine's open connections, by their addresses, and the calls open on
/// each.
#[derive(Debug, Clone, Default)]
pub struct Connections {
    open: Arc<Mutex<HashMap<Key, Connection>>>,
    next_call: Arc<AtomicU64>,
    stopping: Arc<AtomicBool>,
}

#[derive(Debug)]
struct Connection {
    close: Arc<CloseSignal>,
    /// The calls open on it, each with whether it has been given up on.
    calls: HashMap<u64, bool>,
    /// Whether it is waiting for its writes to go quiet, to be closed.
    closing: bool,
}

impl Connection {
    /// Whether nothing is served on it any more: every call left on it has
    /// been given up on, and, unless the server is stopping, there is one.
    fn nothing_served(&self, stopping: bool) -> bool {
        (stopping || !self.calls.is_empty()) && self.calls.values().all(|abandoned| *abandoned)
    }
}

/// Tells a connection's reads and writes that it is closed.
#[derive(Debug)]
struct CloseSignal {
    closed: AtomicBool,
    /// When the connection was tracked: what `last_write` counts from.
    opened: tokio::time::Instant,
    /// When a write last made progress on it, in nanoseconds since
    /// `opened`; 0 when none has.
    last_write: AtomicU64,
    read: AtomicWaker,
    write: AtomicWaker,
}

impl Default for CloseSignal {
    fn default() -> Self {
        Self {
            closed: AtomicBool::new(false),
            opened: tokio::time::Instant::now(),
            last_write: AtomicU64::new(0),
            read: AtomicWaker::new(),
            write: AtomicWaker::new(),
        }
    }
}

impl CloseSignal {
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.read.wake();
        self.write.wake();
    }

    fn wrote(&self, written: &Poll<std::io::Result<usize>>) {
        if matches!(written, Poll::Ready(Ok(n)) if *n > 0) {
            self.mark_write();
        }
    }

    /// Count the connection as written to now.
    fn mark_write(&self) {
        let since = u64::try_from(self.opened.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.last_write.store(since.max(1), Ordering::Release);
    }

    /// How long nothing has been written to the connection: since its last
    /// write, or since it opened when nothing has been.
    fn quiet_for(&self) -> Duration {
        let last_write = Duration::from_nanos(self.last_write.load(Ordering::Acquire));
        self.opened.elapsed().saturating_sub(last_write)
    }

    fn is_closed(&self, waker: &AtomicWaker, cx: &Context<'_>) -> bool {
        waker.register(cx.waker());
        self.closed.load(Ordering::Acquire)
    }
}

impl Connections {
    /// Track `io`, accepted from `peer` on `local`, so it can be closed.
    pub fn track<T>(
        &self,
        io: T,
        peer: Option<SocketAddr>,
        local: Option<SocketAddr>,
    ) -> ClosableIo<T> {
        let close = Arc::new(CloseSignal::default());
        let key = peer.map(|peer| (peer, local));
        if let Some(key) = key {
            self.open.lock().expect("connections lock").insert(
                key,
                Connection {
                    close: Arc::clone(&close),
                    calls: HashMap::new(),
                    closing: false,
                },
            );
        }
        ClosableIo {
            io,
            close,
            tracked: key.map(|key| (self.clone(), key)),
            linger: None,
        }
    }

    /// The server is stopping: close every connection on which nothing is
    /// served, and each other one once nothing is.
    pub fn stopping(&self) {
        self.stopping.store(true, Ordering::Release);
        let mut open = self.open.lock().expect("connections lock");
        for (key, connection) in open.iter_mut() {
            // A connection with no call may have one on its way as the server
            // stops: give it a quiet time to be answered or refused by the
            // server's own close, rather than cut it at once.
            if connection.calls.is_empty() {
                connection.close.mark_write();
            }
            self.close_when_quiet(*key, connection);
        }
    }

    /// Close `connection` once nothing is served on it and nothing has been
    /// written to it for [`QUIET`], if nothing is served on it now.
    fn close_when_quiet(&self, key: Key, connection: &mut Connection) {
        if connection.closing || !connection.nothing_served(self.stopping.load(Ordering::Acquire)) {
            return;
        }
        connection.closing = true;
        let close = Arc::clone(&connection.close);
        let connections = self.clone();
        tokio::spawn(async move {
            // Looked at now and then a few times a quiet time, so the
            // connection closes about QUIET after its last write: counted
            // from that write, not from now, so one already quiet that long
            // closes at once.
            let mut first = true;
            loop {
                if !std::mem::take(&mut first) {
                    tokio::time::sleep(QUIET / 4).await;
                }
                let mut open = connections.open.lock().expect("connections lock");
                let Some(connection) = open
                    .get_mut(&key)
                    .filter(|connection| Arc::ptr_eq(&connection.close, &close))
                else {
                    return;
                };
                if !connection.nothing_served(connections.stopping.load(Ordering::Acquire)) {
                    connection.closing = false;
                    return;
                }
                if close.quiet_for() >= QUIET {
                    let abandoned = connection.calls.len();
                    if abandoned > 0 {
                        tracing::info!(
                            peer = %key.0,
                            calls = abandoned,
                            "Closing a gRPC connection: every call left on it was given up on"
                        );
                    }
                    close.close();
                    return;
                }
            }
        });
    }

    /// A call opened on the connection from `peer`, if it is tracked.
    fn call_opened(&self, key: Key) -> Option<(Call, CallEnd)> {
        let mut open = self.open.lock().expect("connections lock");
        let connection = open.get_mut(&key)?;
        let id = self.next_call.fetch_add(1, Ordering::Relaxed);
        connection.calls.insert(id, false);
        let abandoned = Arc::new(AtomicBool::new(false));
        let call = Call {
            connections: self.clone(),
            key,
            id,
            abandoned: Arc::clone(&abandoned),
        };
        let end = CallEnd {
            connections: self.clone(),
            key,
            id,
            abandoned,
        };
        Some((call, end))
    }

    /// Mark call `id` on connection `key` given up on (`Some(true)`) or
    /// ended (`None`), and close the connection once quiet if only calls
    /// given up on are left on it.
    fn update(&self, key: Key, id: u64, abandoned: Option<bool>) {
        let mut open = self.open.lock().expect("connections lock");
        let Some(connection) = open.get_mut(&key) else {
            return;
        };
        match abandoned {
            Some(abandoned) => {
                if let Some(call) = connection.calls.get_mut(&id) {
                    *call = abandoned;
                }
            }
            None => {
                // Its answer may not be written yet: quiet from now on. Not
                // for a call given up on, whose answer is not waited for.
                if connection.calls.remove(&id) == Some(false) {
                    connection.close.mark_write();
                }
            }
        }
        self.close_when_quiet(key, connection);
    }

    fn forget(&self, key: Key, close: &Arc<CloseSignal>) {
        let mut open = self.open.lock().expect("connections lock");
        if open
            .get(&key)
            .is_some_and(|connection| Arc::ptr_eq(&connection.close, close))
        {
            open.remove(&key);
        }
    }
}

/// A call, as its handler sees it in the request's extensions.
#[derive(Debug, Clone)]
pub struct Call {
    connections: Connections,
    key: Key,
    id: u64,
    abandoned: Arc<AtomicBool>,
}

impl Call {
    /// The handler gives up on this call, whose client takes nothing more of
    /// it: once every call left on its connection has been given up on, the
    /// connection is closed.
    pub fn abandon(&self) {
        self.abandoned.store(true, Ordering::Release);
        self.connections.update(self.key, self.id, Some(true));
    }
}

/// Ends a call when dropped, with its response.
#[derive(Debug)]
struct CallEnd {
    connections: Connections,
    key: Key,
    id: u64,
    abandoned: Arc<AtomicBool>,
}

impl Drop for CallEnd {
    fn drop(&mut self) {
        self.connections.update(self.key, self.id, None);
    }
}

/// A connection that can be closed from outside it: from then on, its reads
/// and writes fail, and the server drops it.
#[derive(Debug)]
pub struct ClosableIo<T> {
    io: T,
    close: Arc<CloseSignal>,
    tracked: Option<(Connections, Key)>,
    /// Once the server has shut its side: until when what the client still
    /// sends is read and dropped, see [`LINGER`].
    linger: Option<Pin<Box<tokio::time::Sleep>>>,
}

/// How long a connection the server has finished with is kept open, reading
/// and dropping what the client still sends, until the client closes it.
///
/// Closed with unread data from the client (a window update, a ping), a TCP
/// connection is reset rather than ended, and the client's system throws away
/// what it had received and not yet handed to the client: the end of the
/// last answers, though the server sent them all. Read until the client
/// closes, the connection ends after everything sent has been delivered.
pub const LINGER: Duration = Duration::from_secs(2);

impl<T> ClosableIo<T> {
    /// The connection itself.
    pub fn get_ref(&self) -> &T {
        &self.io
    }
}

impl<T> Drop for ClosableIo<T> {
    fn drop(&mut self) {
        if let Some((connections, key)) = &self.tracked {
            connections.forget(*key, &self.close);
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

impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite
    for ClosableIo<T>
{
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        if self.close.is_closed(&self.close.write, cx) {
            return Poll::Ready(Err(closed()));
        }
        let written = Pin::new(&mut self.io).poll_write(cx, buf);
        self.close.wrote(&written);
        written
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        if self.close.is_closed(&self.close.write, cx) {
            return Poll::Ready(Err(closed()));
        }
        let written = Pin::new(&mut self.io).poll_write_vectored(cx, bufs);
        self.close.wrote(&written);
        written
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

    /// Shut the server's side, then read and drop what the client still
    /// sends until it closes its own, for at most [`LINGER`]; see there. Not
    /// for a connection the engine closed: its client is taken to be gone.
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let this = &mut *self;
        if this.linger.is_none() {
            std::task::ready!(Pin::new(&mut this.io).poll_shutdown(cx))?;
            this.linger = Some(Box::pin(tokio::time::sleep(LINGER)));
        }
        let mut scratch = [0u8; 8192];
        loop {
            // The time limit first, every round: a client that never stops
            // sending uses up the task's budget, and a read without budget
            // returns pending as if there were nothing to read.
            let linger = this.linger.as_mut().expect("set above");
            if linger.as_mut().poll(cx).is_ready() || this.close.is_closed(&this.close.read, cx) {
                return Poll::Ready(Ok(()));
            }
            let mut buf = tokio::io::ReadBuf::new(&mut scratch);
            match Pin::new(&mut this.io).poll_read(cx, &mut buf) {
                // Read and dropped: the client is still sending.
                Poll::Ready(Ok(())) if !buf.filled().is_empty() => continue,
                // The client closed its side too, or the connection failed.
                Poll::Ready(_) => return Poll::Ready(Ok(())),
                // Woken by the client, the time limit or a close.
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl<T: Connected> Connected for ClosableIo<T> {
    type ConnectInfo = T::ConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.io.connect_info()
    }
}

/// The connection a request came on, as tonic records it.
fn connection_of<B>(request: &http::Request<B>) -> Option<Key> {
    let extensions = request.extensions();
    let info = extensions.get::<TcpConnectInfo>().or_else(|| {
        extensions
            .get::<TlsConnectInfo<TcpConnectInfo>>()
            .map(TlsConnectInfo::get_ref)
    })?;
    Some((info.remote_addr()?, info.local_addr()))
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
        let end = connection_of(&request)
            .and_then(|key| self.connections.call_opened(key))
            .map(|(call, end)| {
                request.extensions_mut().insert(call);
                end
            });
        let answer = self.inner.call(request);
        Box::pin(async move {
            let response = answer.await?;
            Ok(response.map(|body| CallBody { body, end }))
        })
    }
}

/// A response body that ends its call when dropped.
#[derive(Debug)]
pub struct CallBody<B> {
    body: B,
    end: Option<CallEnd>,
}

impl<B: http_body::Body + Unpin> http_body::Body for CallBody<B> {
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        // A call given up on sends nothing more, not even its end: its
        // client reads nothing, and writing its end would count as the
        // connection being written to, keeping it open a quiet time longer.
        // Closing the connection ends it.
        if self
            .end
            .as_ref()
            .is_some_and(|end| end.abandoned.load(Ordering::Acquire))
        {
            return Poll::Pending;
        }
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

    fn key(port: u16) -> Key {
        (
            SocketAddr::from(([127, 0, 0, 1], port)),
            Some(SocketAddr::from(([127, 0, 0, 1], 7233))),
        )
    }

    fn tracked(connections: &Connections, key: Key) -> ClosableIo<()> {
        connections.track((), Some(key.0), key.1)
    }

    fn is_closed(io: &ClosableIo<()>) -> bool {
        io.close.closed.load(Ordering::Acquire)
    }

    /// Past the quiet time, with nothing written meanwhile.
    async fn quiet() {
        tokio::time::sleep(QUIET + Duration::from_millis(100)).await;
    }

    #[tokio::test]
    async fn a_connection_whose_calls_were_all_given_up_on_is_closed_once_quiet() {
        let connections = Connections::default();
        let io = tracked(&connections, key(4000));
        let (first, _first_end) = connections.call_opened(key(4000)).unwrap();
        let (_second, second_end) = connections.call_opened(key(4000)).unwrap();
        first.abandon();
        quiet().await;
        assert!(!is_closed(&io), "another call is still served");
        drop(second_end);
        assert!(
            !is_closed(&io),
            "not before it is quiet: its answer may be unwritten"
        );
        quiet().await;
        assert!(is_closed(&io), "only a call given up on was left");
    }

    #[tokio::test]
    async fn a_connection_still_written_to_is_not_closed() {
        let connections = Connections::default();
        let io = tracked(&connections, key(4001));
        let (call, _end) = connections.call_opened(key(4001)).unwrap();
        call.abandon();
        for _ in 0..3 {
            tokio::time::sleep(QUIET / 2).await;
            io.close.wrote(&Poll::Ready(Ok(10)));
        }
        assert!(!is_closed(&io), "the client still takes what is written");
        // Quiet for a whole quiet time after the last write seen.
        tokio::time::sleep(QUIET / 2).await;
        quiet().await;
        assert!(is_closed(&io));
    }

    #[tokio::test]
    async fn a_connection_already_quiet_closes_soon_after_its_call_is_given_up_on() {
        let connections = Connections::default();
        let io = tracked(&connections, key(4007));
        let (call, _end) = connections.call_opened(key(4007)).unwrap();
        io.close.wrote(&Poll::Ready(Ok(10)));
        quiet().await;
        call.abandon();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            is_closed(&io),
            "nothing was written for a quiet time before it was given up on"
        );
    }

    #[tokio::test]
    async fn a_connection_whose_calls_ended_stays_open() {
        let connections = Connections::default();
        let io = tracked(&connections, key(4002));
        let (_call, end) = connections.call_opened(key(4002)).unwrap();
        drop(end);
        quiet().await;
        assert!(!is_closed(&io), "no call was given up on");
    }

    #[tokio::test]
    async fn a_stopping_server_closes_connections_once_their_calls_end() {
        let connections = Connections::default();
        let idle = tracked(&connections, key(4004));
        let busy = tracked(&connections, key(4005));
        let (_call, end) = connections.call_opened(key(4005)).unwrap();
        connections.stopping();
        quiet().await;
        assert!(is_closed(&idle), "nothing is served on it");
        assert!(!is_closed(&busy), "a call is still served");
        drop(end);
        quiet().await;
        assert!(is_closed(&busy), "its last call ended");
    }

    #[test]
    fn connections_from_one_peer_to_two_local_addresses_are_told_apart() {
        let connections = Connections::default();
        let peer = SocketAddr::from(([127, 0, 0, 1], 4006));
        let first = connections.track((), Some(peer), Some(SocketAddr::from(([127, 0, 0, 1], 1))));
        let _second =
            connections.track((), Some(peer), Some(SocketAddr::from(([127, 0, 0, 2], 1))));
        assert_eq!(connections.open.lock().unwrap().len(), 2);
        drop(first);
        assert_eq!(connections.open.lock().unwrap().len(), 1);
    }

    /// A connection the server is done with is not reset while the client
    /// still sends: the client receives every byte the server wrote.
    #[tokio::test]
    async fn a_finished_connection_delivers_everything_sent() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        const ANSWER: usize = 4 * 1024 * 1024;
        for _ in 0..20 {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (stream, peer) = listener.accept().await.unwrap();
                let mut io = Connections::default().track(stream, Some(peer), None);
                // Wait for the client's frames, left unread, as a server that
                // has finished leaves a window update.
                tokio::time::sleep(Duration::from_millis(20)).await;
                io.write_all(&vec![b'a'; ANSWER]).await.unwrap();
                io.shutdown().await.unwrap();
            });
            let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
            client
                .write_all(b"frames the server never reads")
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
            let mut answer = Vec::new();
            client
                .read_to_end(&mut answer)
                .await
                .expect("the connection ended, not reset");
            assert_eq!(answer.len(), ANSWER);
            drop(client);
            server.await.unwrap();
        }
    }

    #[test]
    fn a_dropped_connection_is_forgotten() {
        let connections = Connections::default();
        drop(tracked(&connections, key(4003)));
        assert!(connections.call_opened(key(4003)).is_none());
    }
}
