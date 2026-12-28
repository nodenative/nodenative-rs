//! What a route gets, a [`Request`], and what it gives: a [`Response`], or the request to the next route

use std::net::{Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};

use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, Version, header};
use http_body_util::BodyExt;
use http_body_util::combinators::BoxBody;
use hyper::body::{Frame, SizeHint};
use parking_lot::Mutex;
use rustls::pki_types::CertificateDer;

use crate::certificate::PeerCertificate;
use crate::server::ServerLink;
use crate::uri_template::{End, UriTemplate, UriValue};

/// An error of a route: the server answers 500, and logs it
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The body of a response: bytes, which it holds without an allocation, or another body, which it boxes
#[derive(Debug)]
pub struct Body(Kind);

#[derive(Debug)]
enum Kind {
    /// `None` once sent, or when empty
    Bytes(Option<Bytes>),
    Boxed(BoxBody<Bytes, BoxError>),
}

impl Body {
    /// No body
    pub fn empty() -> Self {
        Self(Kind::Bytes(None))
    }

    /// Any body of bytes, e.g. a stream: boxed
    pub fn boxed<B>(body: B) -> Self
    where
        B: hyper::body::Body<Data = Bytes> + Send + Sync + 'static,
        B::Error: Into<BoxError>,
    {
        Self(Kind::Boxed(body.map_err(Into::into).boxed()))
    }
}

impl From<Bytes> for Body {
    fn from(bytes: Bytes) -> Self {
        Self(Kind::Bytes(Some(bytes).filter(|bytes| !bytes.is_empty())))
    }
}

impl hyper::body::Body for Body {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        match &mut self.get_mut().0 {
            Kind::Bytes(bytes) => Poll::Ready(bytes.take().map(|bytes| Ok(Frame::data(bytes)))),
            Kind::Boxed(body) => Pin::new(body).poll_frame(cx),
        }
    }

    fn is_end_stream(&self) -> bool {
        match &self.0 {
            Kind::Bytes(bytes) => bytes.is_none(),
            Kind::Boxed(body) => body.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match &self.0 {
            Kind::Bytes(bytes) => SizeHint::with_exact(bytes.as_ref().map_or(0, |bytes| bytes.len() as u64)),
            Kind::Boxed(body) => body.size_hint(),
        }
    }
}

/// What the server sends
pub type Response = http::Response<Body>;

/// A body of bytes, without an allocation
pub fn body(bytes: impl Into<Bytes>) -> Body {
    Body::from(bytes.into())
}

/// A response without body
pub fn empty(status: StatusCode) -> Response {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = status;
    response
}

/// A response of JSON: `Content-Type: application/json`
pub fn json(status: StatusCode, json: impl Into<Bytes>) -> Response {
    let mut response = Response::new(body(json));
    *response.status_mut() = status;
    response.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
}

/// A response of text: `Content-Type: text/plain; charset=utf-8`
pub fn text(status: StatusCode, text: impl Into<Bytes>) -> Response {
    let mut response = Response::new(body(text));
    *response.status_mut() = status;
    let plain = HeaderValue::from_static("text/plain; charset=utf-8");
    response.headers_mut().insert(header::CONTENT_TYPE, plain);
    response
}

/// The user of a request, which a plugin that authenticates sets: its name, its roles, and the scheme that
/// authenticated it (`Basic`, `Bearer`...)
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Principal {
    pub name: String,
    pub roles: Vec<String>,
    pub scheme: String,
}

impl Principal {
    /// Whether the user has a role
    pub fn has_role(&self, role: &str) -> bool {
        self.roles.iter().any(|own| own == role)
    }
}

/// What a connection tells its requests
#[derive(Debug)]
pub(crate) struct Connection {
    pub remote: SocketAddr,
    pub secure: bool,
    /// Of a client over TLS that has one: its own first
    pub certificates: Option<Vec<CertificateDer<'static>>>,
    /// `None` for a request that didn't come from the server
    pub server: Option<ServerLink>,
    /// The first of `certificates`, read once for the requests of the connection
    pub peer: OnceLock<Option<PeerCertificate>>,
    /// HTTP/1.1: the user that the connection keeps for its next requests
    pub kept: Mutex<Option<Principal>>,
}

/// A request with its whole body, as the routes see it. A route takes it, and gives it back to let the next routes
/// run: [`Outcome::Next`].
#[derive(Debug)]
pub struct Request {
    head: http::request::Parts,
    body: Bytes,
    connection: Arc<Connection>,
    /// Where the path of the route starts in the path of the URI; at its end, the path is `/`
    path_start: usize,
    values: UriValue,
    principal: Option<Principal>,
    /// For the response of the next plugins
    response_headers: HeaderMap,
}

impl Request {
    /// A request that didn't come from a connection, e.g. to call [`Routes::handle`](crate::Routes::handle) in a test:
    /// from `0.0.0.0:0`, not secure
    pub fn new(request: http::Request<Bytes>) -> Self {
        let remote = SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0));
        let connection = Arc::new(Connection {
            remote,
            secure: false,
            certificates: None,
            server: None,
            peer: OnceLock::new(),
            kept: Mutex::new(None),
        });
        Self::with_connection(request, connection)
    }

    pub(crate) fn with_connection(request: http::Request<Bytes>, connection: Arc<Connection>) -> Self {
        let (head, body) = request.into_parts();
        let values = UriValue::default();
        Self {
            head,
            body,
            connection,
            path_start: 0,
            values,
            principal: None,
            response_headers: HeaderMap::new(),
        }
    }

    pub fn method(&self) -> &Method {
        &self.head.method
    }

    /// The whole URI, as the client sent it
    pub fn uri(&self) -> &Uri {
        &self.head.uri
    }

    pub fn version(&self) -> Version {
        self.head.version
    }

    pub fn headers(&self) -> &HeaderMap {
        &self.head.headers
    }

    /// The text of a header, `None` without it or if it isn't visible ASCII
    pub fn header(&self, name: impl header::AsHeaderName) -> Option<&str> {
        self.head.headers.get(name).and_then(|value| value.to_str().ok())
    }

    /// The query of the URI, without `?`
    pub fn query(&self) -> Option<&str> {
        self.head.uri.query()
    }

    pub fn body(&self) -> &Bytes {
        &self.body
    }

    /// The path the route sees: what follows the paths of its plugin and of the route, from the `/` that ends them if
    /// they end with one; `/` when nothing follows. A plugin at `/api` with a route `/users` sees `/7` for
    /// `/api/users/7`. Percent-encoded, as the client sent it.
    pub fn path(&self) -> &str {
        match &self.head.uri.path()[self.path_start..] {
            "" => "/",
            path => path,
        }
    }

    /// The path of the URI, as the client sent it
    pub fn full_path(&self) -> &str {
        self.head.uri.path()
    }

    /// Matches a template on [`path`](Self::path), adds the values of its parameters, and sets the path to what
    /// follows the matched part, from the `/` that ends it if it does. False, and nothing changes, without a match.
    /// A template without parameters leaves the values as they are: it has none to give.
    pub(crate) fn enter(&mut self, template: &UriTemplate, end: End) -> bool {
        let path = match &self.head.uri.path()[self.path_start..] {
            "" => "/",
            path => path,
        };
        let length = if template.params().is_empty() {
            template.matches(path, end)
        } else {
            template.extract(path, end, &mut self.values)
        };
        let Some(length) = length else { return false };
        // On the "/" of an empty path, the match is "/" and moves nothing
        let length = if length > 0 && path.as_bytes()[length - 1] == b'/' { length - 1 } else { length };
        self.path_start += length;
        true
    }

    /// Where the path of the route starts, to come back to it
    pub(crate) fn path_start(&self) -> usize {
        self.path_start
    }

    pub(crate) fn set_path_start(&mut self, start: usize) {
        self.path_start = start;
    }

    /// The values of the parameters of the plugin's path and of the route's: `/users/:id` gives `id`. Its text is
    /// what the last of them with parameters matched.
    pub fn values(&self) -> &UriValue {
        &self.values
    }

    /// The user, which a plugin that authenticates set before
    pub fn principal(&self) -> Option<&Principal> {
        self.principal.as_ref()
    }

    /// Sets the user of the request, for the next plugins: their `roles` let it through, or not
    pub fn set_principal(&mut self, principal: Principal) {
        self.principal = Some(principal);
    }

    /// HTTP/1.1: a user that the connection keeps for its next requests, as an authentication of the connection
    /// (Negotiate) asks; `None` forgets it. Ignored on HTTP/2 and HTTP/3, whose requests share their connection.
    pub fn keep_principal(&self, principal: Option<Principal>) {
        if self.version() <= Version::HTTP_11 {
            *self.connection.kept.lock() = principal;
        }
    }

    /// The user that the connection keeps: [`keep_principal`](Self::keep_principal)
    pub fn kept_principal(&self) -> Option<Principal> {
        self.connection.kept.lock().clone()
    }

    /// A header for the response of the next plugins, whichever answers, also with 401, 403 or 404: e.g. the token of
    /// the server that ends a handshake of Negotiate. A plugin that answers sets the headers of its own response.
    pub fn add_response_header(&mut self, name: HeaderName, value: HeaderValue) {
        self.response_headers.append(name, value);
    }

    /// The headers of [`add_response_header`](Self::add_response_header), which the request no longer has
    pub(crate) fn take_response_headers(&mut self) -> HeaderMap {
        std::mem::take(&mut self.response_headers)
    }

    /// The address of the client
    pub fn remote_addr(&self) -> SocketAddr {
        self.connection.remote
    }

    /// Over TLS
    pub fn is_secure(&self) -> bool {
        self.connection.secure
    }

    /// The certificates of a client over TLS that sent one (a listener with `clientCa`), its own first
    pub fn peer_certificates(&self) -> Option<&[CertificateDer<'static>]> {
        self.connection.certificates.as_deref()
    }

    /// The fields of the client's own certificate, read once for the connection: `None` without one, or for one that
    /// rustls accepted and that is not X.509
    pub fn peer_certificate(&self) -> Option<&PeerCertificate> {
        let connection = &self.connection;
        let read =
            || connection.certificates.as_ref()?.first().and_then(|der| PeerCertificate::from_der(der).ok());
        connection.peer.get_or_init(read).as_ref()
    }

    /// The request asks for a WebSocket: a `GET` with `Upgrade: websocket`. On HTTP/2 and HTTP/3 it is an extended
    /// `CONNECT` (RFC 8441, RFC 9220), which the routes see as such a `GET`. [`WebSocket::accept`](crate::WebSocket::accept) answers it.
    pub fn is_websocket(&self) -> bool {
        self.head.method == Method::GET && has_token(self.header(header::UPGRADE), "websocket")
    }

    pub(crate) fn connection(&self) -> &Connection {
        &self.connection
    }

    /// Values that a plugin leaves for the next ones, by type
    pub fn extensions(&self) -> &http::Extensions {
        &self.head.extensions
    }

    pub fn extensions_mut(&mut self) -> &mut http::Extensions {
        &mut self.head.extensions
    }
}

/// A header of tokens separated by commas has this one, whatever its case: `keep-alive, Upgrade`
pub(crate) fn has_token(header: Option<&str>, token: &str) -> bool {
    header.is_some_and(|header| header.split(',').any(|item| item.trim().eq_ignore_ascii_case(token)))
}

/// What a route did: it answered, or it lets the next routes run
#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "a box would cost an allocation at each route that lets the next run"
)]
pub enum Outcome {
    Respond(Response),
    Next(Request),
}

impl From<Response> for Outcome {
    fn from(response: Response) -> Self {
        Self::Respond(response)
    }
}

impl From<Request> for Outcome {
    fn from(request: Request) -> Self {
        Self::Next(request)
    }
}

/// What a route may return: a [`Response`], a [`Request`] for the next routes, an [`Outcome`], or a `Result` of one
/// of them, whose error gets 500
pub trait IntoOutcome {
    fn into_outcome(self) -> Result<Outcome, BoxError>;
}

impl IntoOutcome for Outcome {
    fn into_outcome(self) -> Result<Outcome, BoxError> {
        Ok(self)
    }
}

impl IntoOutcome for Response {
    fn into_outcome(self) -> Result<Outcome, BoxError> {
        Ok(Outcome::Respond(self))
    }
}

impl IntoOutcome for Request {
    fn into_outcome(self) -> Result<Outcome, BoxError> {
        Ok(Outcome::Next(self))
    }
}

impl<T: IntoOutcome, E: Into<BoxError>> IntoOutcome for Result<T, E> {
    fn into_outcome(self) -> Result<Outcome, BoxError> {
        self.map_err(Into::into)?.into_outcome()
    }
}
