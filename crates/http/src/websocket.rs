//! WebSockets (RFC 6455) of the routes: the handshake on HTTP/1.1 (`Upgrade`), HTTP/2 (RFC 8441) and HTTP/3
//! (RFC 9220), then messages both ways. tokio-tungstenite reads and writes the frames.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::mpsc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http::{HeaderValue, StatusCode, Version, header};
use hyper::upgrade::{OnUpgrade, Upgraded};
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::watch;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::error::ProtocolError;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Role, WebSocketConfig};
use tokio_tungstenite::tungstenite::{Error, Message as Frame};

use crate::quic::{H3Io, H3Upgrade, H3Upgraded};
use crate::request::{Request, Response, empty, has_token};
use crate::server::Active;

/// How a server accepts WebSockets
#[derive(Clone, Debug)]
pub struct WebSocketOptions {
    /// Of a message, in all its frames: a larger one closes the WebSocket with 1009
    pub max_message_size: usize,
    /// The subprotocols it accepts (`Sec-WebSocket-Protocol`): the first that the client offers is chosen
    pub protocols: Vec<String>,
    /// How long the peer has to answer a close, then the connection is closed
    pub close_timeout: Duration,
}

impl Default for WebSocketOptions {
    fn default() -> Self {
        Self { max_message_size: 1 << 20, protocols: Vec::new(), close_timeout: Duration::from_secs(5) }
    }
}

/// A whole message of a WebSocket
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WebSocketMessage {
    /// UTF-8, checked
    Text(String),
    /// Bytes
    Binary(Bytes),
}

/// The WebSocket is closed
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the WebSocket is closed")]
pub struct WebSocketClosed;

/// A WebSocket that a route accepted: messages both ways over the connection of the request on HTTP/1.1, or its stream
/// on HTTP/2 and HTTP/3.
///
/// ```
/// use nodenative_http::{Routes, StatusCode, WebSocket, WebSocketOptions, text};
///
/// let mut routes = Routes::default();
/// routes.get("/echo", |mut request| async move {
///     if !request.is_websocket() {
///         return text(StatusCode::NOT_FOUND, "a WebSocket here");
///     }
///     WebSocket::accept(&mut request, &WebSocketOptions::default(), |mut socket| async move {
///         while let Some(message) = socket.recv().await {
///             if socket.send(message).await.is_err() {
///                 break;
///             }
///         }
///     })
/// })?;
/// # Ok::<(), nodenative_http::UriTemplateError>(())
/// ```
///
/// It closes when the peer closes, at an error of the protocol (with its code), when the server stops (1001), or
/// when the handler drops it (1000). The connection is not idle while it is open. When the server stops, it sends its
/// close and doesn't wait for the answer.
#[derive(Debug)]
pub struct WebSocket {
    /// `None` once closed
    stream: Option<WebSocketStream<Io>>,
    protocol: Option<String>,
    close_timeout: Duration,
    /// Of the server: true once it stops
    stop: Option<watch::Receiver<bool>>,
    /// The code and the reason of the close
    closed: Option<(u16, String)>,
    /// Keeps the connection busy until it is dropped
    active: Option<Active>,
    /// Keeps the server waiting until it is dropped, and its close sent
    finished: Option<mpsc::Sender<()>>,
}

impl WebSocket {
    /// A normal close
    pub const NORMAL: u16 = 1000;
    /// The server stops
    pub const GOING_AWAY: u16 = 1001;
    /// The peer broke the protocol: a frame that is not masked, a reserved bit or opcode, a control frame that is
    /// fragmented or larger than 125 bytes...
    pub const PROTOCOL_ERROR: u16 = 1002;
    /// Received a close without code; never sent
    pub const NO_STATUS: u16 = 1005;
    /// The connection ended without a close; never sent
    pub const ABNORMAL: u16 = 1006;
    /// A text that is not UTF-8
    pub const INVALID_DATA: u16 = 1007;
    /// A message that breaks a rule of the server, or a client that is too slow
    pub const POLICY_VIOLATION: u16 = 1008;
    /// A message larger than `max_message_size`
    pub const TOO_BIG: u16 = 1009;

    /// Answers the handshake of a request: 101, or 200 on HTTP/2 and HTTP/3. Once the connection is upgraded, or the
    /// answer of HTTP/3 sent, `handler` gets the WebSocket, in a task of its own. Refuses a request that is not a handshake with 400, and another version of
    /// the protocol than 13 with 426.
    pub fn accept<F, Fut>(request: &mut Request, options: &WebSocketOptions, handler: F) -> Response
    where
        F: FnOnce(WebSocket) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let http2 = request.version() >= Version::HTTP_2;
        let upgrade = has_token(request.header(header::CONNECTION), "upgrade");
        if !request.is_websocket() || (!http2 && (request.version() < Version::HTTP_11 || !upgrade)) {
            return empty(StatusCode::BAD_REQUEST);
        }
        if request.header("sec-websocket-version") != Some("13") {
            let mut response = empty(StatusCode::UPGRADE_REQUIRED);
            response.headers_mut().insert("sec-websocket-version", HeaderValue::from_static("13"));
            return response;
        }
        let mut response = empty(if http2 { StatusCode::OK } else { StatusCode::SWITCHING_PROTOCOLS });
        let headers = response.headers_mut();
        if !http2 {
            // HTTP/2 and HTTP/3 have no key: their streams can't be taken for another protocol
            let Some(key) = request.header("sec-websocket-key").filter(|key| is_key(key)) else {
                return empty(StatusCode::BAD_REQUEST);
            };
            let accept = HeaderValue::from_str(&derive_accept_key(key.as_bytes())).expect("base64");
            headers.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
            headers.insert(header::CONNECTION, HeaderValue::from_static("Upgrade"));
            headers.insert("sec-websocket-accept", accept);
        }
        let protocol = choose_protocol(request.header("sec-websocket-protocol"), &options.protocols);
        if let Some(protocol) = &protocol {
            headers
                .insert("sec-websocket-protocol", HeaderValue::from_str(protocol).expect("a header already"));
        }
        let upgrade = match request.extensions_mut().remove::<OnUpgrade>() {
            Some(upgrade) => Upgrade::Hyper(upgrade),
            None => match request.extensions_mut().remove::<H3Upgrade>().and_then(|upgrade| upgrade.take()) {
                Some(upgrade) => Upgrade::Http3(upgrade),
                None => {
                    tracing::warn!(
                        "{}: a WebSocket on a request that didn't come from a connection",
                        request.uri()
                    );
                    return empty(StatusCode::INTERNAL_SERVER_ERROR);
                }
            },
        };
        let server = request.connection().server.as_ref();
        let active = server.map(|server| server.activity.start());
        let finished = server.map(|server| server.finished.clone());
        let stop = server.map(|server| server.stop.clone());
        let size = Some(options.max_message_size);
        let config = WebSocketConfig::default().max_message_size(size).max_frame_size(size);
        let close_timeout = options.close_timeout;
        let remote = request.remote_addr();
        tokio::spawn(async move {
            // The server waits for the handler, also for what it does after the close
            let _finished = finished.clone();
            let io = match upgrade {
                Upgrade::Hyper(upgrade) => upgrade
                    .await
                    .map(|upgraded| Io::Upgraded(TokioIo::new(upgraded)))
                    .map_err(|e| e.to_string()),
                Upgrade::Http3(upgrade) => upgrade
                    .stream()
                    .await
                    .map(|io| Io::H3(Box::new(io)))
                    .map_err(|_| "the answer failed".into()),
            };
            let io = match io {
                Ok(io) => io,
                Err(error) => return tracing::debug!("{remote}: no WebSocket: {error}"),
            };
            let stream = WebSocketStream::from_raw_socket(io, Role::Server, Some(config)).await;
            let socket = WebSocket {
                stream: Some(stream),
                protocol,
                close_timeout,
                stop,
                closed: None,
                active,
                finished,
            };
            handler(socket).await;
        });
        response
    }

    /// The next message, `None` once it is closed: by the peer, by an error of the protocol, which it closes with its
    /// code, or by the stop of the server, which closes it with 1001. It answers pings meanwhile. While it waits for a
    /// message it can be cancelled, e.g. in a `select!`: nothing is lost.
    pub async fn recv(&mut self) -> Option<WebSocketMessage> {
        loop {
            let stream = self.stream.as_mut()?;
            // None: the server stops
            let next = match &mut self.stop {
                Some(stop) => tokio::select! {
                    next = stream.next() => Some(next),
                    // An error: the server dropped its sender, it stops too
                    _ = stop.wait_for(|stopping| *stopping) => None,
                },
                None => Some(stream.next().await),
            };
            let Some(next) = next else {
                self.close(Self::GOING_AWAY, "the server stops").await;
                return None;
            };
            match next {
                Some(Ok(Frame::Text(text))) => return Some(WebSocketMessage::Text(text.as_str().into())),
                Some(Ok(Frame::Binary(data))) => return Some(WebSocketMessage::Binary(data)),
                Some(Ok(Frame::Close(frame))) => {
                    let (code, reason) = frame
                        .map_or((Self::NO_STATUS, String::new()), |f| (f.code.into(), f.reason.to_string()));
                    self.closed.get_or_insert((code, reason));
                    // tungstenite answered: it sends the answer, then the stream ends
                    self.finish().await;
                    return None;
                }
                Some(Ok(_)) => {} // pings, which tungstenite answers, and pongs
                Some(Err(error)) => {
                    let code = match &error {
                        Error::Capacity(_) => Some(Self::TOO_BIG),
                        Error::Utf8(_) => Some(Self::INVALID_DATA),
                        // The connection ended: no close to send
                        Error::Protocol(ProtocolError::ResetWithoutClosingHandshake) => {
                            self.closed.get_or_insert((Self::ABNORMAL, String::new()));
                            self.ended();
                            return None;
                        }
                        Error::Protocol(_) => Some(Self::PROTOCOL_ERROR),
                        _ => None,
                    };
                    tracing::debug!("a WebSocket: {error}");
                    match code {
                        Some(code) => self.close(code, &error.to_string()).await,
                        None => {
                            self.closed.get_or_insert((Self::ABNORMAL, error.to_string()));
                            self.ended();
                        }
                    }
                    return None;
                }
                None => {
                    self.closed.get_or_insert((Self::ABNORMAL, String::new()));
                    self.ended();
                    return None;
                }
            }
        }
    }

    /// Sends a message
    pub async fn send(&mut self, message: WebSocketMessage) -> Result<(), WebSocketClosed> {
        let stream = self.stream.as_mut().ok_or(WebSocketClosed)?;
        stream.send(frame(message)).await.map_err(|_| WebSocketClosed)
    }

    /// Sends messages in one write
    pub async fn send_all(
        &mut self,
        messages: impl IntoIterator<Item = WebSocketMessage>,
    ) -> Result<(), WebSocketClosed> {
        let stream = self.stream.as_mut().ok_or(WebSocketClosed)?;
        for message in messages {
            stream.feed(frame(message)).await.map_err(|_| WebSocketClosed)?;
        }
        stream.flush().await.map_err(|_| WebSocketClosed)
    }

    /// Sends a ping, 125 bytes at most; [`recv`](Self::recv) takes the pong
    pub async fn ping(&mut self, data: Bytes) -> Result<(), WebSocketClosed> {
        let stream = self.stream.as_mut().ok_or(WebSocketClosed)?;
        stream.send(Frame::Ping(data)).await.map_err(|_| WebSocketClosed)
    }

    /// Starts the closing handshake, and waits for the peer's close, `close_timeout` at most, and not after the stop of
    /// the server
    pub async fn close(&mut self, code: u16, reason: &str) {
        let Some(stream) = self.stream.as_mut() else { return };
        self.closed.get_or_insert((code, reason.into()));
        // The reason has 123 bytes at most: the payload of a control frame has 125
        let mut end = reason.len().min(123);
        while !reason.is_char_boundary(end) {
            end -= 1;
        }
        let frame = CloseFrame { code: code.into(), reason: reason[..end].into() };
        let sent = until_stop(self.stop.as_mut(), self.close_timeout, stream.close(Some(frame))).await;
        if matches!(sent, Some(Ok(()))) {
            self.finish().await;
        }
        self.ended();
    }

    /// Reads until the peer closes, `close_timeout` at most, and not after the stop of the server
    async fn finish(&mut self) {
        if let Some(stream) = self.stream.as_mut() {
            until_stop(self.stop.as_mut(), self.close_timeout, async {
                while let Some(Ok(_)) = stream.next().await {}
            })
            .await;
        }
        self.ended();
    }

    /// Closed
    fn ended(&mut self) {
        self.stream = None;
    }

    /// Not closed yet
    pub fn is_open(&self) -> bool {
        self.stream.is_some()
    }

    /// The code and the reason of the close, once closed: the peer's, those of [`close`](Self::close) or of an error,
    /// [`ABNORMAL`](Self::ABNORMAL) if the connection ended
    pub fn close_code(&self) -> Option<(u16, &str)> {
        self.closed.as_ref().filter(|_| self.stream.is_none()).map(|(code, reason)| (*code, reason.as_str()))
    }

    /// The subprotocol chosen, if any
    pub fn protocol(&self) -> Option<&str> {
        self.protocol.as_deref()
    }
}

impl Drop for WebSocket {
    /// Closes it with 1000 in a task, which the server waits for
    fn drop(&mut self) {
        let Some(mut stream) = self.stream.take() else { return };
        let (timeout, mut stop) = (self.close_timeout, self.stop.take());
        let link = (self.active.take(), self.finished.take());
        let Ok(runtime) = tokio::runtime::Handle::try_current() else { return };
        runtime.spawn(async move {
            let _link = link;
            let frame = CloseFrame { code: Self::NORMAL.into(), reason: "".into() };
            until_stop(stop.as_mut(), timeout, async {
                if stream.close(Some(frame)).await.is_ok() {
                    while let Some(Ok(_)) = stream.next().await {}
                }
            })
            .await;
        });
    }
}

/// What gives the connection or the stream of a WebSocket, once answered
enum Upgrade {
    /// HTTP/1.1 and HTTP/2
    Hyper(OnUpgrade),
    Http3(H3Upgraded),
}

/// What carries the frames of a WebSocket: a function of each, not a `dyn` call
#[derive(Debug)]
enum Io {
    Upgraded(TokioIo<Upgraded>),
    /// Boxed: 700 bytes
    H3(Box<H3Io>),
}

impl AsyncRead for Io {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Io::Upgraded(io) => Pin::new(io).poll_read(cx, buf),
            Io::H3(io) => Pin::new(io).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Io {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, data: &[u8]) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Io::Upgraded(io) => Pin::new(io).poll_write(cx, data),
            Io::H3(io) => Pin::new(io).poll_write(cx, data),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Io::Upgraded(io) => Pin::new(io).poll_flush(cx),
            Io::H3(io) => Pin::new(io).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Io::Upgraded(io) => Pin::new(io).poll_shutdown(cx),
            Io::H3(io) => Pin::new(io).poll_shutdown(cx),
        }
    }
}

/// Runs `work` until it ends, for `timeout` at most, and stops when the server stops: once it has stopped, `work`
/// still runs until it waits
async fn until_stop<T>(
    stop: Option<&mut watch::Receiver<bool>>,
    timeout: Duration,
    work: impl Future<Output = T>,
) -> Option<T> {
    let stopped = async {
        match stop {
            // An error: the server dropped its sender, it stops too
            Some(stop) => drop(stop.wait_for(|stopping| *stopping).await),
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        biased;
        done = tokio::time::timeout(timeout, work) => done.ok(),
        () = stopped => None,
    }
}

fn frame(message: WebSocketMessage) -> Frame {
    match message {
        WebSocketMessage::Text(text) => Frame::Text(text.into()),
        WebSocketMessage::Binary(data) => Frame::Binary(data),
    }
}

/// `Sec-WebSocket-Key`: 16 bytes in base64
fn is_key(key: &str) -> bool {
    let alphabet = |c: &u8| c.is_ascii_alphanumeric() || *c == b'+' || *c == b'/';
    key.len() == 24 && key.ends_with("==") && key.as_bytes()[..22].iter().all(alphabet)
}

/// The first protocol the client offers that the server accepts
fn choose_protocol(offered: Option<&str>, accepted: &[String]) -> Option<String> {
    let offered = offered?.split(',').map(str::trim);
    offered.into_iter().find(|protocol| accepted.iter().any(|known| known == protocol)).map(Into::into)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys() {
        assert!(is_key("dGhlIHNhbXBsZSBub25jZQ=="));
        assert!(!is_key("dGhlIHNhbXBsZSBub25jZQ="));
        assert!(!is_key("dGhlIHNhbXBsZSBub25jZQ.="));
        assert!(!is_key("dGhlIHNhbXBsZSBub25jZ-=="));
        // RFC 6455, 1.3
        assert_eq!(derive_accept_key(b"dGhlIHNhbXBsZSBub25jZQ=="), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=");
    }

    #[test]
    fn protocols() {
        let accepted = ["json".to_string(), "v2".to_string()];
        assert_eq!(choose_protocol(Some("v1, v2 ,json"), &accepted).as_deref(), Some("v2"));
        assert_eq!(choose_protocol(Some("v1"), &accepted), None);
        assert_eq!(choose_protocol(None, &accepted), None);
        assert_eq!(choose_protocol(Some("json"), &[]), None);
    }
}
