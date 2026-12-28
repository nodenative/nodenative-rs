//! HTTP/3: the QUIC connections of an h3 listener, with quinn, and their requests, with h3. The requests go through
//! the same plugins as those of HTTP/1.1 and HTTP/2, with the same limits. A WebSocket is an extended CONNECT
//! (RFC 9220): the stream of the request carries its frames once the route accepted it.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, OnceLock, mpsc};
use std::task::{Context, Poll, ready};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use h3::error::StreamError;
use http::{HeaderValue, Method, StatusCode, header};
use http_body_util::BodyExt;
use hyper::body::Body as _;
use quinn::crypto::rustls::QuicServerConfig;
use rustls::pki_types::CertificateDer;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::request::{BoxError, Connection, Response, empty};
use crate::server::{Active, Activity, ServerLink, Shared};

/// The QUIC connection of HTTP/3
type H3Connection = h3::server::Connection<h3_quinn::Connection, Bytes>;
/// A request of HTTP/3: its body, then the response
type H3Stream = h3::server::RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>;
/// What a WebSocket sends on its stream: boxed, as it moves in and out of each send
type H3Send = Box<h3::server::RequestStream<h3_quinn::SendStream<Bytes>, Bytes>>;
/// A send of h3, which gives the stream back
type SendFuture = Pin<Box<dyn Future<Output = (H3Send, Result<(), StreamError>)> + Send>>;
/// What a WebSocket receives on its stream
type H3Recv = h3::server::RequestStream<h3_quinn::RecvStream, Bytes>;

/// H3_NO_ERROR: a connection closed as it should
const NO_ERROR: u32 = 0x100;

/// The longest a QUIC peer delays its acknowledgements, by default (RFC 9000, `max_ack_delay`)
const MAX_ACK_DELAY: std::time::Duration = std::time::Duration::from_millis(25);

/// The endpoint of an h3 listener, on a UDP socket. A QUIC connection that hears nothing for `idleTimeout` is gone;
/// the server pings its clients meanwhile, so that a long request keeps it.
pub(crate) fn endpoint(
    address: SocketAddr,
    tls: Arc<rustls::ServerConfig>,
    shared: &Shared,
) -> std::io::Result<quinn::Endpoint> {
    let crypto = QuicServerConfig::try_from(tls).map_err(std::io::Error::other)?;
    let mut config = quinn::ServerConfig::with_crypto(Arc::new(crypto));
    let mut transport = quinn::TransportConfig::default();
    let idle = quinn::IdleTimeout::try_from(shared.idle_timeout).map_err(std::io::Error::other)?;
    transport.max_idle_timeout(Some(idle)).keep_alive_interval(Some(shared.idle_timeout / 3));
    config.transport_config(Arc::new(transport));
    quinn::Endpoint::server(config, address)
}

/// Accepts the connections of an h3 listener until the stop, then waits for them to close
pub(crate) async fn accept(
    endpoint: quinn::Endpoint,
    shared: Arc<Shared>,
    mut stop: watch::Receiver<bool>,
    finished: mpsc::Sender<()>,
) {
    loop {
        let incoming = tokio::select! {
            incoming = endpoint.accept() => match incoming {
                Some(incoming) => incoming,
                None => break,
            },
            _ = stop.changed() => break,
        };
        let activity = Activity::new();
        let server = ServerLink { stop: stop.clone(), finished: finished.clone(), activity, alt_svc: None };
        tokio::spawn(serve(incoming, shared.clone(), server));
    }
    // Until the connections have closed and their closes are sent, as quinn advises, a client that comes is refused
    loop {
        tokio::select! {
            incoming = endpoint.accept() => match incoming {
                Some(incoming) => incoming.refuse(),
                None => break,
            },
            () = endpoint.wait_idle() => break,
        }
    }
}

/// A QUIC connection: its requests, until the client closes it, it is idle for `idleTimeout`, or the server stops.
/// Then it tells the client (GOAWAY), lets the requests that run end, and closes.
async fn serve(incoming: quinn::Incoming, shared: Arc<Shared>, server: ServerLink) {
    let remote = incoming.remote_address();
    let quic = match incoming.accept() {
        Ok(connecting) => match tokio::time::timeout(shared.idle_timeout, connecting).await {
            Ok(Ok(quic)) => quic,
            Ok(Err(error)) => return tracing::debug!("{remote}: QUIC handshake: {error}"),
            Err(_) => return tracing::debug!("{remote}: no QUIC handshake in {:?}", shared.idle_timeout),
        },
        Err(error) => return tracing::debug!("{remote}: QUIC: {error}"),
    };
    let certificates = quic
        .peer_identity()
        .and_then(|identity| identity.downcast::<Vec<CertificateDer<'static>>>().ok())
        .map(|certificates| *certificates);
    let (mut stop, activity) = (server.stop.clone(), server.activity.clone());
    let connection = Arc::new(Connection {
        remote,
        secure: true,
        certificates,
        server: Some(server),
        peer: OnceLock::new(),
        kept: parking_lot::Mutex::new(None),
    });
    let mut h3: H3Connection = match h3::server::builder()
        .enable_extended_connect(true)
        .build(h3_quinn::Connection::new(quic.clone()))
        .await
    {
        Ok(h3) => h3,
        Err(error) => return tracing::debug!("{remote}: HTTP/3: {error}"),
    };
    let mut requests = JoinSet::new();
    // GOAWAY names the next request: those accepted get their responses (RFC 9114, 5.2)
    let mut closing = false;
    while !(closing && requests.is_empty()) {
        // While a request runs, look again in idleTimeout
        let idle_at =
            activity.idle_at(shared.idle_timeout).unwrap_or_else(|| Instant::now() + shared.idle_timeout);
        tokio::select! {
            accepted = h3.accept(), if !closing => match accepted {
                Ok(Some(resolver)) => {
                    let active = activity.start();
                    requests.spawn(request(resolver, connection.clone(), shared.clone(), active));
                }
                Ok(None) => break,
                Err(error) => {
                    tracing::debug!("{remote}: HTTP/3: {error}");
                    break;
                }
            },
            Some(_) = requests.join_next(), if !requests.is_empty() => {}
            () = tokio::time::sleep_until(idle_at), if !closing => {
                if activity.idle_at(shared.idle_timeout).is_some_and(|at| at <= Instant::now()) {
                    let _ = h3.shutdown(1).await;
                    closing = true;
                }
            }
            _ = stop.changed(), if !closing => {
                let _ = h3.shutdown(1).await;
                closing = true;
            }
        }
    }
    // The requests that run, if the client went away, end by themselves
    requests.detach_all();
    // A close drops the data not sent yet: the client closes once it has the responses, or about three probe
    // timeouts pass (RFC 9002), as long as QUIC drains a connection
    let drain = 3 * (2 * quic.rtt() + MAX_ACK_DELAY);
    let _ = tokio::time::timeout(drain, quic.closed()).await;
    quic.close(NO_ERROR.into(), b"");
}

/// A request: its head, its body, the plugins' response
async fn request(
    resolver: h3::server::RequestResolver<h3_quinn::Connection, Bytes>,
    connection: Arc<Connection>,
    shared: Arc<Shared>,
    _active: Active,
) {
    let remote = connection.remote;
    let (request, mut stream) = match tokio::time::timeout(shared.idle_timeout, resolver.resolve_request())
        .await
    {
        Ok(Ok(request)) => request,
        Ok(Err(error)) => return tracing::debug!("{remote}: an HTTP/3 request: {error}"),
        Err(_) => return tracing::debug!("{remote}: no HTTP/3 request head in {:?}", shared.idle_timeout),
    };
    let no_body = request.method() == Method::HEAD;
    let protocol = request.extensions().get::<h3::ext::Protocol>();
    let websocket = request.method() == Method::CONNECT && protocol == Some(&h3::ext::Protocol::WEBSOCKET);
    let (mut head, ()) = request.into_parts();
    // A WebSocket shows to the routes as one of HTTP/1.1, as on HTTP/2; its stream goes to WebSocket::accept
    let upgrade = websocket.then(|| {
        head.method = Method::GET;
        head.headers.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
        let (sender, receiver) = oneshot::channel();
        head.extensions.insert(H3Upgrade(Arc::new(std::sync::Mutex::new(Some(receiver)))));
        sender
    });
    // A body left unread: quinn stops its stream once the request ends. A WebSocket's stream carries its frames.
    let body =
        if websocket { Ok(Bytes::new()) } else { read_body(&mut stream, &shared, &head.headers).await };
    let response = match body {
        Ok(body) => shared.answer(head, body, &connection).await,
        Err(status) => empty(status),
    };
    // Accepted: WebSocket::accept kept the receiver, and answered 200 (RFC 9220, as RFC 8441)
    if let Some(upgrade) =
        upgrade.filter(|upgrade| !upgrade.is_closed() && response.status() == StatusCode::OK)
    {
        let (head, _) = response.into_parts();
        match stream.send_response(http::Response::from_parts(without_connection(head), ())).await {
            Ok(()) => drop(upgrade.send(stream)),
            Err(error) => tracing::debug!("{remote}: the answer to an HTTP/3 WebSocket: {error}"),
        }
        return;
    }
    if let Err(error) = send(&mut stream, response, no_body).await {
        tracing::debug!("{remote}: an HTTP/3 response: {error}");
    }
}

/// The stream of a WebSocket that a route accepted on HTTP/3, once its answer is sent: in the extensions of the
/// request, which must be `Clone`. [`take`](Self::take) takes it once.
#[derive(Clone)]
pub(crate) struct H3Upgrade(Arc<std::sync::Mutex<Option<oneshot::Receiver<H3Stream>>>>);

impl H3Upgrade {
    /// What gives the stream, if not taken yet
    pub(crate) fn take(&self) -> Option<H3Upgraded> {
        self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).take().map(H3Upgraded)
    }
}

/// Gives the stream of a WebSocket of HTTP/3 once its answer is sent
pub(crate) struct H3Upgraded(oneshot::Receiver<H3Stream>);

impl H3Upgraded {
    /// The stream; an error if the answer couldn't be sent
    pub(crate) async fn stream(self) -> Result<H3Io, oneshot::error::RecvError> {
        let (send, recv) = self.0.await?.split();
        Ok(H3Io { recv, pending: Bytes::new(), send: Sending::Ready(Box::new(send)), finished: false })
    }
}

/// The stream of a WebSocket of HTTP/3, as bytes both ways: the payloads of its DATA frames
pub(crate) struct H3Io {
    recv: H3Recv,
    /// What the last DATA frame has left
    pending: Bytes,
    send: Sending,
    /// The end of the stream is sent or being sent
    finished: bool,
}

/// h3 sends with `async fn`s: a write starts one, which owns the stream until it ends, and the next write, a flush or
/// the shutdown waits for it
enum Sending {
    Ready(H3Send),
    Busy(SendFuture),
    /// After an error
    Failed,
}

impl std::fmt::Debug for H3Io {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("H3Io").field("stream", &self.recv.id()).field("finished", &self.finished).finish()
    }
}

impl H3Io {
    /// Until the last send ended
    fn poll_sent(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.send {
            Sending::Ready(_) => Poll::Ready(Ok(())),
            Sending::Busy(sending) => {
                let (send, result) = ready!(sending.as_mut().poll(cx));
                self.send = match result {
                    Ok(()) => Sending::Ready(send),
                    Err(_) => Sending::Failed,
                };
                Poll::Ready(result.map_err(io::Error::other))
            }
            Sending::Failed => Poll::Ready(Err(io::ErrorKind::BrokenPipe.into())),
        }
    }

    /// Starts a send, once the last one ended
    fn start<F>(&mut self, send: impl FnOnce(H3Send) -> F)
    where
        F: Future<Output = (H3Send, Result<(), StreamError>)> + Send + 'static,
    {
        let Sending::Ready(stream) = std::mem::replace(&mut self.send, Sending::Failed) else {
            unreachable!("poll_sent() first")
        };
        self.send = Sending::Busy(Box::pin(send(stream)));
    }
}

impl AsyncRead for H3Io {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = &mut *self;
        while this.pending.is_empty() {
            match ready!(this.recv.poll_recv_data(cx)) {
                Ok(Some(mut data)) => this.pending = data.copy_to_bytes(data.remaining()),
                Ok(None) => return Poll::Ready(Ok(())), // the end of the stream
                Err(error) => return Poll::Ready(Err(io::Error::other(error))),
            }
        }
        let length = this.pending.len().min(buf.remaining());
        buf.put_slice(&this.pending.split_to(length));
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for H3Io {
    /// Takes all of `data` at once, in a DATA frame
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, data: &[u8]) -> Poll<io::Result<usize>> {
        ready!(self.poll_sent(cx))?;
        if self.finished {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        let data = Bytes::copy_from_slice(data);
        let length = data.len();
        self.start(|mut stream| async move {
            let result = stream.send_data(data).await;
            (stream, result)
        });
        Poll::Ready(Ok(length))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_sent(cx)
    }

    /// Ends the stream
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.poll_sent(cx))?;
        if !self.finished {
            self.finished = true;
            self.start(|mut stream| async move {
                let result = stream.finish().await;
                (stream, result)
            });
            return self.poll_sent(cx);
        }
        Poll::Ready(Ok(()))
    }
}

/// A head without the headers of a connection, which HTTP/3 has not
fn without_connection(mut head: http::response::Parts) -> http::response::Parts {
    for name in [
        header::CONNECTION,
        header::TRANSFER_ENCODING,
        header::UPGRADE,
        header::HeaderName::from_static("keep-alive"),
    ] {
        head.headers.remove(name);
    }
    head
}

/// The whole body of a request: 413 over `maxBodySize`, 400 if the client broke it off
async fn read_body(
    stream: &mut H3Stream,
    shared: &Shared,
    headers: &http::HeaderMap,
) -> Result<Bytes, StatusCode> {
    if shared.too_large(headers) {
        return Err(StatusCode::PAYLOAD_TOO_LARGE);
    }
    let mut body = BytesMut::new();
    loop {
        match stream.recv_data().await {
            Ok(Some(chunk)) if body.len() + chunk.remaining() > shared.max_body_size => {
                return Err(StatusCode::PAYLOAD_TOO_LARGE);
            }
            Ok(Some(chunk)) => body.put(chunk),
            Ok(None) => return Ok(body.freeze()),
            Err(error) => {
                tracing::debug!("the body of an HTTP/3 request: {error}");
                return Err(StatusCode::BAD_REQUEST);
            }
        }
    }
}

/// Sends a response: its head without the headers of a connection, which HTTP/3 has not, its body, its trailers
async fn send(stream: &mut H3Stream, response: Response, no_body: bool) -> Result<(), BoxError> {
    let (head, mut body) = response.into_parts();
    let mut head = without_connection(head);
    // As hyper: the length of the body, also for HEAD, which doesn't send it
    let bodiless = head.status.is_informational()
        || matches!(head.status, StatusCode::NO_CONTENT | StatusCode::NOT_MODIFIED);
    let length = body.size_hint().exact().filter(|_| !bodiless);
    if let Some(length) = length.filter(|_| !head.headers.contains_key(header::CONTENT_LENGTH)) {
        head.headers.insert(header::CONTENT_LENGTH, HeaderValue::from(length));
    }
    let no_body = no_body || bodiless;
    stream.send_response(http::Response::from_parts(head, ())).await?;
    if !no_body {
        while let Some(frame) = body.frame().await {
            match frame?.into_data() {
                Ok(data) => stream.send_data(data).await?,
                Err(frame) => {
                    if let Ok(trailers) = frame.into_trailers() {
                        stream.send_trailers(trailers).await?;
                        return Ok(());
                    }
                }
            }
        }
    }
    stream.finish().await?;
    Ok(())
}
