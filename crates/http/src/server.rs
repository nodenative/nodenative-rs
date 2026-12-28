//! The HttpServer node: its params, its listeners, and the connections, served by hyper (and by quinn and h3 for
//! HTTP/3, in `quic.rs`) on a tokio runtime of its own

use std::cell::RefCell;
use std::convert::Infallible;
use std::fmt;
use std::net::{SocketAddr, TcpListener as StdListener, ToSocketAddrs};
use std::panic::AssertUnwindSafe;
use std::pin::pin;
use std::sync::{Arc, Mutex, OnceLock, mpsc};
use std::task::Poll;
use std::time::Duration;

use futures_util::FutureExt;
use http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use http_body_util::{BodyExt, LengthLimitError, Limited};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto;
use nodenative_config::{ConfigError, Kind, Location, Value, duration};
use nodenative_engine::{Node, NodeContext, NodeResult};
use rustls::ServerConfig;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_rustls::TlsAcceptor;

use crate::auth::split_roles;
use crate::plugin::{HttpPlugin, HttpPlugins, NODE_KEYS, PluginContext, Poller};
use crate::quic;
use crate::request::{BoxError, Connection, Outcome, Request, Response, empty};
use crate::routes::Routes;
use crate::tls::{TlsFiles, server_config};
use crate::uri_template::{End, UriTemplate};

/// The keys of the params
const PARAMS: [&str; 6] =
    ["listeners", "plugins", "threads", "idleTimeout", "responseTimeout", "maxBodySize"];

/// How long a stop waits for the requests that run
const STOP_GRACE: Duration = Duration::from_secs(5);

/// A listener of the config
#[derive(Debug)]
struct Listener {
    /// `http`, `https` or `h3`
    protocol: &'static str,
    address: SocketAddr,
    tls: Option<Arc<ServerConfig>>,
    /// Asks the clients for a certificate: `clientCa`
    client_ca: bool,
    location: Option<Location>,
}

/// A plugin at its path
struct Mount {
    template: UriTemplate,
    /// Needs a user with one of them; `*` for any user
    roles: Vec<String>,
    routes: Routes,
}

/// What the connections share
pub(crate) struct Shared {
    mounts: Vec<Mount>,
    /// Of the plugins that authenticate, for a 401
    challenges: Option<HeaderValue>,
    pub idle_timeout: Duration,
    response_timeout: Duration,
    pub max_body_size: usize,
}

/// The server while it listens
struct Running {
    runtime: tokio::runtime::Runtime,
    addresses: Vec<SocketAddr>,
    stop: watch::Sender<bool>,
    /// Disconnected once every task of the server ended
    done: mpsc::Receiver<()>,
}

/// An HTTP server in the engine: HTTP/1.1, HTTP/2 and HTTP/3, with plugins that the config mounts at paths. See
/// `doc/http.md`.
///
/// ```yaml
/// - type: HttpServer
///   params:
///     threads: 2
///     listeners:
///       - http: 0.0.0.0:8080        # HTTP/1.1, and HTTP/2 with prior knowledge (h2c)
///       - https: 0.0.0.0:8443       # HTTP/2 or HTTP/1.1, chosen by ALPN
///         cert: cert.pem
///         key: key.pem
///       - h3: 0.0.0.0:8443          # HTTP/3 over QUIC, a UDP port: the https answers tell it (Alt-Svc)
///         cert: cert.pem
///         key: key.pem
///     plugins:
///       - { type: Hello, path: /api, roles: [admin] }
/// ```
///
/// It listens from `start_publish`, once every node receives, and closes in `pre_stop_publish`.
pub struct HttpServer {
    listeners: Vec<Listener>,
    threads: usize,
    shared: Arc<Shared>,
    /// Started with the runtime
    plugins: Vec<Arc<dyn HttpPlugin>>,
    running: RefCell<Option<Running>>,
    /// Of the plugins, on the node's thread
    pollers: RefCell<Vec<Poller>>,
}

impl fmt::Debug for HttpServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpServer")
            .field("listeners", &self.listeners)
            .field("threads", &self.threads)
            .field("addresses", &self.addresses())
            .finish_non_exhaustive()
    }
}

impl HttpServer {
    /// A server whose plugins are of the types of `plugins`
    pub fn with_plugins(ctx: &mut NodeContext<'_, Self>, plugins: &HttpPlugins) -> NodeResult<Self> {
        let none = Value::new(Kind::Map(Vec::new()), ctx.info().config.location.clone());
        let params = ctx.info().config.get("params").cloned().unwrap_or(none);
        let Kind::Map(entries) = &params.kind else {
            return Err(params.error(format!("the params are a map of {}", PARAMS.join(", "))).into());
        };
        if let Some(entry) = entries.iter().find(|entry| !PARAMS.contains(&entry.key.as_str())) {
            let message = format!("unknown key {} of an HttpServer: {}", entry.key, PARAMS.join(", "));
            return Err(entry.value.error(message).into());
        }
        let threads = match params.get("threads") {
            Some(value) => match value.to::<u64>()? {
                0 => return Err(value.error("threads must be at least 1").into()),
                threads @ 1..=1024 => threads as usize,
                _ => return Err(value.error("threads: at most 1024").into()),
            },
            None => 1,
        };
        let idle_timeout = timeout(&params, "idleTimeout", Duration::from_secs(30))?;
        let response_timeout = timeout(&params, "responseTimeout", Duration::from_secs(60))?;
        let max_body_size = match params.get("maxBodySize") {
            Some(value) => {
                usize::try_from(value.to::<u64>()?).map_err(|_| value.error("maxBodySize: too large"))?
            }
            None => 1 << 20,
        };
        let listeners = match params.get("listeners") {
            Some(Value { kind: Kind::List(items), .. }) if !items.is_empty() => {
                items.iter().map(listener).collect::<Result<Vec<_>, _>>()?
            }
            found => {
                let at = found.unwrap_or(&params);
                let error =
                    "an HttpServer needs listeners: a list of {http: host:port}, {https: ...} or {h3: ...}";
                return Err(at.error(error).into());
            }
        };
        let client_certificates = listeners.iter().any(|listener| listener.client_ca);
        let mut mounts = Vec::new();
        let mut pollers = Vec::new();
        let mut challenges: Vec<String> = Vec::new();
        let entries = match params.get("plugins") {
            Some(Value { kind: Kind::List(items), .. }) => items.clone(),
            Some(other) => return Err(other.error("plugins is a list of {type, path, ...}").into()),
            None => Vec::new(),
        };
        let mut created = Vec::new();
        for entry in &entries {
            let (mount, plugin) = mount(ctx, &mut pollers, plugins, entry, client_certificates)?;
            if let Some(challenge) = plugin.challenge().filter(|c| !c.is_empty() && !challenges.contains(c)) {
                challenges.push(challenge);
            }
            mounts.push(mount);
            created.push(plugin);
        }
        let challenges = match challenges.is_empty() {
            true => None,
            // From bytes: a realm may have UTF-8
            false => Some(HeaderValue::from_bytes(challenges.join(", ").as_bytes()).map_err(|_| {
                params.error(format!(
                    "the challenges of the plugins are not a header: {}",
                    challenges.join(", ")
                ))
            })?),
        };
        let shared = Shared { mounts, challenges, idle_timeout, response_timeout, max_body_size };
        if pollers.iter().any(|poller| poller.due.is_none()) {
            ctx.poll(|server| server.poll_plugins(false));
        }
        if pollers.iter().any(|poller| poller.due.is_some()) {
            ctx.poll_due(|server| server.poll_plugins(true), Self::next_due);
        }
        Ok(Self {
            listeners,
            threads,
            shared: Arc::new(shared),
            plugins: created,
            running: RefCell::new(None),
            pollers: RefCell::new(pollers),
        })
    }

    /// The addresses it listens on, in the order of `listeners`: a port 0 of the config is the port it got. Empty
    /// when it doesn't listen.
    pub fn addresses(&self) -> Vec<SocketAddr> {
        self.running.borrow().as_ref().map_or_else(Vec::new, |running| running.addresses.clone())
    }

    /// From `start_publish` to `pre_stop_publish`
    pub fn listening(&self) -> bool {
        self.running.borrow().is_some()
    }

    /// The threads of its runtime
    pub fn threads(&self) -> usize {
        self.threads
    }

    /// How many entries `plugins` has
    pub fn plugin_count(&self) -> usize {
        self.shared.mounts.len()
    }

    fn listen(&self) -> NodeResult {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(self.threads)
            .thread_name("http")
            .enable_all()
            .build()?;
        let (stop, stopped) = watch::channel(false);
        let (finished, done) = mpsc::channel();
        let entered = runtime.enter();
        let mut sockets = Vec::new();
        let mut addresses = Vec::new();
        for listener in &self.listeners {
            let cannot = |e: std::io::Error| {
                let message = format!("cannot listen for {} on {}: {e}", listener.protocol, listener.address);
                ConfigError::new(message).or_at(listener.location.as_ref())
            };
            let socket = match &listener.tls {
                Some(tls) if listener.protocol == "h3" => {
                    Socket::Quic(quic::endpoint(listener.address, tls.clone(), &self.shared).map_err(cannot)?)
                }
                _ => {
                    let socket = StdListener::bind(listener.address).map_err(cannot)?;
                    socket.set_nonblocking(true).map_err(cannot)?;
                    Socket::Tcp(TcpListener::from_std(socket).map_err(cannot)?)
                }
            };
            addresses.push(socket.local_addr().map_err(cannot)?);
            sockets.push(socket);
        }
        // The https answers tell the clients where HTTP/3 is, as in C++
        let h3 = self.listeners.iter().zip(&addresses).find(|(listener, _)| listener.protocol == "h3");
        let alt_svc = h3.map(|(_, address)| {
            HeaderValue::from_str(&format!("h3=\":{}\"; ma=86400", address.port())).expect("a header")
        });
        for ((listener, socket), address) in self.listeners.iter().zip(sockets).zip(&addresses) {
            let (shared, stopped, finished) = (self.shared.clone(), stopped.clone(), finished.clone());
            match socket {
                Socket::Tcp(socket) => {
                    let tls = listener.tls.clone().map(TlsAcceptor::from);
                    let alt_svc = alt_svc.clone().filter(|_| tls.is_some());
                    runtime.spawn(accept(socket, tls, alt_svc, shared, stopped, finished));
                }
                Socket::Quic(endpoint) => {
                    runtime.spawn(quic::accept(endpoint, shared, stopped, finished));
                }
            }
            tracing::info!("listening for {} on {address}", listener.protocol);
        }
        for plugin in &self.plugins {
            plugin.clone().start();
        }
        drop(entered);
        *self.running.borrow_mut() = Some(Running { runtime, addresses, stop, done });
        Ok(())
    }

    /// What the plugins do on the node's thread: those that say when they have work (`due`), or the others
    fn poll_plugins(&self, due: bool) -> bool {
        let mut any = false;
        for poller in self.pollers.borrow().iter().filter(|poller| poller.due.is_some() == due) {
            any |= (poller.poll)();
        }
        any
    }

    /// What every plugin does on the node's thread
    fn poll_all(&self) -> bool {
        self.poll_plugins(true) | self.poll_plugins(false)
    }

    /// The earliest timer of the plugins that say when they have work
    fn next_due(&self) -> Option<std::time::Instant> {
        self.pollers.borrow().iter().filter_map(|poller| poller.due.as_ref()?()).min()
    }

    /// Stops accepting, lets the requests that run end (for [`STOP_GRACE`] at most), and stops the threads. The
    /// plugins poll meanwhile: the requests may wait for them.
    fn close(&self) {
        let Some(Running { runtime, stop, done, .. }) = self.running.borrow_mut().take() else { return };
        let _ = stop.send(true);
        let deadline = std::time::Instant::now() + STOP_GRACE;
        let turn = if self.pollers.borrow().is_empty() { STOP_GRACE } else { Duration::from_millis(1) };
        // Every task has a sender: disconnected when they all ended
        while let Err(mpsc::RecvTimeoutError::Timeout) = done.recv_timeout(turn) {
            if std::time::Instant::now() >= deadline {
                break;
            }
            self.poll_all();
        }
        // Doesn't wait, so it can't panic on a thread of another runtime
        runtime.shutdown_background();
    }
}

impl Node for HttpServer {
    /// With the plugin types of [`HttpPlugins::collect`]
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        Self::with_plugins(ctx, &HttpPlugins::collect()?)
    }

    /// The plugins poll once before it listens: they take what the start gave them, e.g. a ring
    fn start_publish(&self) -> NodeResult {
        self.poll_all();
        self.listen()
    }

    fn pre_stop_publish(&self) -> NodeResult {
        self.close();
        Ok(())
    }
}

impl Drop for HttpServer {
    fn drop(&mut self) {
        // Without the engine, the plugins can't do their work: the requests that wait for them get their errors
        self.pollers.get_mut().clear();
        self.close();
    }
}

/// A duration of the params, more than 0
fn timeout(params: &Value, key: &str, default: Duration) -> Result<Duration, ConfigError> {
    let Some(value) = params.get(key) else { return Ok(default) };
    let text: String = value.to()?;
    match duration::parse(&text) {
        Ok(Duration::ZERO) => Err(value.error(format!("{key} must be more than 0"))),
        Ok(duration) => Ok(duration),
        Err(error) => Err(value.error(format!("{key}: {error}"))),
    }
}

/// A socket of a listener, bound
enum Socket {
    Tcp(TcpListener),
    Quic(quinn::Endpoint),
}

impl Socket {
    fn local_addr(&self) -> std::io::Result<SocketAddr> {
        match self {
            Self::Tcp(socket) => socket.local_addr(),
            Self::Quic(endpoint) => endpoint.local_addr(),
        }
    }
}

/// "host:port", "[::1]:port" or ":port" (every address). Port 0: a free port.
fn address(value: &Value) -> Result<SocketAddr, ConfigError> {
    let text: String = value.to()?;
    let Some((host, port)) = text.rsplit_once(':') else {
        return Err(value.error(format!("expected host:port, found {text}")));
    };
    let host = host.strip_prefix('[').and_then(|host| host.strip_suffix(']')).unwrap_or(host);
    let host = if host.is_empty() { "0.0.0.0" } else { host };
    let port: u16 = match port.parse() {
        Ok(number) if port.bytes().all(|c| c.is_ascii_digit()) => number,
        _ => return Err(value.error(format!("expected a port from 0 to 65535 in {text}"))),
    };
    let mut addresses = (host, port).to_socket_addrs().map_err(|e| value.error(format!("{text}: {e}")))?;
    addresses.next().ok_or_else(|| value.error(format!("{text} has no address")))
}

/// An entry of `listeners`: `{http: host:port}`, or `{https: host:port, cert, key, clientCa, clientCert}` and the same
/// with `h3`
fn listener(entry: &Value) -> Result<Listener, ConfigError> {
    const KEYS: &str = "http, https, h3, cert, key, clientCa, clientCert";
    let Kind::Map(entries) = &entry.kind else {
        return Err(entry.error("a listener is a map: {http: host:port} or {https: host:port, cert, key}"));
    };
    let mut protocol = None;
    for item in entries {
        match item.key.as_str() {
            "http" | "https" | "h3" if protocol.is_some() => {
                return Err(item.value.error("a listener has one protocol: http, https or h3"));
            }
            "http" => protocol = Some(("http", &item.value)),
            "https" => protocol = Some(("https", &item.value)),
            "h3" => protocol = Some(("h3", &item.value)),
            "cert" | "key" | "clientCa" | "clientCert" => {}
            key => return Err(item.value.error(format!("unknown key {key} in a listener: {KEYS}"))),
        }
    }
    let Some((protocol, at)) = protocol else {
        return Err(entry.error("a listener needs http, https or h3: host:port"));
    };
    let address = address(at)?;
    let (cert, key, client_ca) = (entry.get("cert"), entry.get("key"), entry.get("clientCa"));
    let required = match entry.get("clientCert") {
        None => false,
        Some(value) => match value.to::<String>()?.as_str() {
            "request" => false,
            "require" => true,
            other => return Err(value.error(format!("clientCert is request or require, not {other}"))),
        },
    };
    let tls = match (protocol, cert, key) {
        ("http", None, None) if client_ca.is_none() && entry.get("clientCert").is_none() => None,
        ("http", ..) => return Err(entry.error("a listener of http has no cert, key or clientCa: use https")),
        (_, Some(cert), Some(key)) => {
            if client_ca.is_none()
                && let Some(mode) = entry.get("clientCert")
            {
                return Err(mode.error("clientCert needs clientCa: the authorities of the clients"));
            }
            let client_ca = client_ca.map(|ca| (ca, required));
            Some(server_config(&TlsFiles { cert, key, client_ca }, protocol == "h3")?)
        }
        _ => return Err(entry.error(format!("a listener of {protocol} needs cert and key"))),
    };
    Ok(Listener { protocol, address, tls, client_ca: client_ca.is_some(), location: entry.location.clone() })
}

/// An entry of `plugins`: the plugin, created, at its path
fn mount(
    ctx: &mut NodeContext<'_, HttpServer>,
    pollers: &mut Vec<Poller>,
    plugins: &HttpPlugins,
    entry: &Value,
    client_certificates: bool,
) -> NodeResult<(Mount, Arc<dyn HttpPlugin>)> {
    let Some(type_value) = entry.get("type").filter(|_| matches!(entry.kind, Kind::Map(_))) else {
        return Err(entry.error("a plugin is a map with its type: {type: StaticFile, path: /, ...}").into());
    };
    let plugin_type: String = type_value.to()?;
    let path = match entry.get("path") {
        Some(value) => {
            let path: String = value.to()?;
            if !path.starts_with('/') {
                return Err(value.error("the path of a plugin starts with '/'").into());
            }
            UriTemplate::with_formats(&path, plugins.formats()).map_err(|e| value.error(e.to_string()))?
        }
        None => UriTemplate::new("/")?,
    };
    let roles = match entry.get("roles") {
        None => Vec::new(),
        Some(value) => {
            let roles: Vec<String> = match &value.kind {
                Kind::List(items) => items.iter().map(Value::to).collect::<Result<_, _>>()?,
                _ => split_roles(&value.to::<String>()?),
            };
            if roles.is_empty() {
                let error = "roles: the roles of the users that may use the plugin, \"*\" for any user";
                return Err(value.error(error).into());
            }
            roles
        }
    };
    let failed = |error: BoxError| -> BoxError {
        match error.downcast::<ConfigError>() {
            Ok(error) => error,
            Err(error) => Box::new(entry.error(format!("plugin {plugin_type}: {error}"))),
        }
    };
    let mut plugin_ctx = PluginContext::new(ctx, pollers, entry, plugins.formats(), client_certificates);
    let plugin = match plugins.create(&plugin_type, &mut plugin_ctx) {
        Some(plugin) => plugin.map_err(failed)?,
        None => {
            let known: Vec<&str> = plugins.names().collect();
            let known = if known.is_empty() { "none is registered".into() } else { known.join(", ") };
            return Err(type_value.error(format!("unknown HTTP plugin {plugin_type}: {known}")).into());
        }
    };
    if let Some(unread) = plugin_ctx.unread() {
        let keys = NODE_KEYS.join(", ");
        let error = format!("unknown key {} in a plugin {plugin_type}: {keys}", unread.key);
        return Err(unread.value.error(error).into());
    }
    let mut routes = Routes::with_formats(plugins.formats().clone());
    plugin.clone().routes(&mut routes).map_err(failed)?;
    Ok((Mount { template: path, roles, routes }, plugin))
}

impl Mount {
    /// 401 without a user, 403 without the roles
    fn refuse(&self, request: &Request, challenges: Option<&HeaderValue>) -> Option<Response> {
        if self.roles.is_empty() {
            return None;
        }
        let Some(principal) = request.principal() else {
            let mut response = empty(StatusCode::UNAUTHORIZED);
            if let Some(challenges) = challenges {
                response.headers_mut().insert(header::WWW_AUTHENTICATE, challenges.clone());
            }
            return Some(response);
        };
        let allowed = self.roles.iter().any(|role| role == "*" || principal.has_role(role));
        (!allowed).then(|| empty(StatusCode::FORBIDDEN))
    }
}

/// A response with the headers that plugins before added
fn with_headers(mut response: Response, added: &HeaderMap) -> Response {
    for (name, value) in added {
        response.headers_mut().append(name, value.clone());
    }
    response
}

impl Shared {
    /// Runs the plugins in the order of the config, each on the paths under its own, until one answers: its response
    /// gets the headers that the plugins before it added. Else the request, with them.
    async fn run(&self, mut request: Request) -> Result<Outcome, BoxError> {
        let mut added = HeaderMap::new();
        for mount in &self.mounts {
            request.set_path_start(0);
            if !request.enter(&mount.template, End::Segments) {
                continue;
            }
            if let Some(refusal) = mount.refuse(&request, self.challenges.as_ref()) {
                return Ok(Outcome::Respond(with_headers(refusal, &added)));
            }
            match mount.routes.handle(request).await? {
                Outcome::Respond(response) => return Ok(Outcome::Respond(with_headers(response, &added))),
                Outcome::Next(mut next) => {
                    for (name, value) in &next.take_response_headers() {
                        added.append(name, value.clone());
                    }
                    request = next;
                }
            }
        }
        for (name, value) in &added {
            request.add_response_header(name.clone(), value.clone());
        }
        Ok(Outcome::Next(request))
    }

    /// A `Content-Length` over `maxBodySize`
    pub(crate) fn too_large(&self, headers: &http::HeaderMap) -> bool {
        let length = headers.get(header::CONTENT_LENGTH).and_then(|value| value.to_str().ok());
        length.and_then(|length| length.parse::<u64>().ok()).is_some_and(|n| n > self.max_body_size as u64)
    }

    /// The response to a request of HTTP/1.1 or HTTP/2: 413 for a body over `maxBodySize`, then as
    /// [`answer`](Self::answer)
    async fn respond(&self, request: hyper::Request<Incoming>, connection: &Arc<Connection>) -> Response {
        if self.too_large(request.headers()) {
            return empty(StatusCode::PAYLOAD_TOO_LARGE);
        }
        let (mut head, body) = request.into_parts();
        // A WebSocket of HTTP/2 shows to the routes as one of HTTP/1.1, as in C++
        let protocol = head.extensions.get::<hyper::ext::Protocol>().map(hyper::ext::Protocol::as_str);
        if head.method == Method::CONNECT && protocol == Some("websocket") {
            head.method = Method::GET;
            head.headers.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
        }
        let body = if hyper::body::Body::is_end_stream(&body) {
            Ok(bytes::Bytes::new()) // a GET has none
        } else {
            Limited::new(body, self.max_body_size).collect().await.map(|body| body.to_bytes())
        };
        let body = match body {
            Ok(body) => body,
            Err(error) if error.is::<LengthLimitError>() => return empty(StatusCode::PAYLOAD_TOO_LARGE),
            Err(error) => {
                tracing::debug!("{} {}: the body: {error}", head.method, head.uri);
                return empty(StatusCode::BAD_REQUEST);
            }
        };
        self.answer(head, body, connection).await
    }

    /// The response to a request with its whole body: 503 without response in `responseTimeout`, 500 for an error or
    /// a panic of a route, 404 when no route answers
    pub(crate) async fn answer(
        &self,
        head: http::request::Parts,
        body: bytes::Bytes,
        connection: &Arc<Connection>,
    ) -> Response {
        let (method, uri) = (head.method.clone(), head.uri.clone());
        let request = Request::with_connection(http::Request::from_parts(head, body), connection.clone());
        let mut run = pin!(AssertUnwindSafe(self.run(request)).catch_unwind());
        // Most routes answer at once: the timer only for those that wait
        let first = std::future::poll_fn(|cx| Poll::Ready(run.as_mut().poll(cx))).await;
        let ran = match first {
            Poll::Ready(ran) => Ok(ran),
            Poll::Pending => tokio::time::timeout(self.response_timeout, run).await,
        };
        match ran {
            Ok(Ok(Ok(Outcome::Respond(response)))) => response,
            Ok(Ok(Ok(Outcome::Next(mut request)))) => {
                with_headers(empty(StatusCode::NOT_FOUND), &request.take_response_headers())
            }
            Ok(Ok(Err(error))) => {
                tracing::warn!("{method} {uri}: {error}");
                empty(StatusCode::INTERNAL_SERVER_ERROR)
            }
            Ok(Err(panic)) => {
                let why = panic
                    .downcast_ref::<&str>()
                    .copied()
                    .or(panic.downcast_ref::<String>().map(String::as_str));
                tracing::warn!("{method} {uri}: a route panicked: {}", why.unwrap_or("?"));
                empty(StatusCode::INTERNAL_SERVER_ERROR)
            }
            Err(_) => {
                tracing::warn!("{method} {uri}: no response in {:?}", self.response_timeout);
                empty(StatusCode::SERVICE_UNAVAILABLE)
            }
        }
    }
}

/// Accepts the connections of a listener until the stop
async fn accept(
    listener: TcpListener,
    tls: Option<TlsAcceptor>,
    alt_svc: Option<HeaderValue>,
    shared: Arc<Shared>,
    mut stop: watch::Receiver<bool>,
    finished: mpsc::Sender<()>,
) {
    loop {
        let (stream, remote) = tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok(accepted) => accepted,
                Err(error) => {
                    // E.g. too many open files: the next accept may work
                    tracing::warn!("accept on {:?}: {error}", listener.local_addr());
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    continue;
                }
            },
            _ = stop.changed() => return,
        };
        let server = ServerLink {
            stop: stop.clone(),
            finished: finished.clone(),
            activity: Activity::new(),
            alt_svc: alt_svc.clone(),
        };
        tokio::spawn(serve(stream, remote, tls.clone(), shared.clone(), server));
    }
}

/// A connection, after its TLS handshake
async fn serve(
    stream: TcpStream,
    remote: SocketAddr,
    tls: Option<TlsAcceptor>,
    shared: Arc<Shared>,
    server: ServerLink,
) {
    let _ = stream.set_nodelay(true);
    let stop = server.stop.clone();
    let Some(acceptor) = tls else {
        let connection = Arc::new(Connection {
            remote,
            secure: false,
            certificates: None,
            server: Some(server),
            peer: OnceLock::new(),
            kept: parking_lot::Mutex::new(None),
        });
        return run_connection(TokioIo::new(stream), connection, shared, stop).await;
    };
    let stream = match tokio::time::timeout(shared.idle_timeout, acceptor.accept(stream)).await {
        Ok(Ok(stream)) => stream,
        Ok(Err(error)) => return tracing::debug!("{remote}: TLS handshake: {error}"),
        Err(_) => return tracing::debug!("{remote}: no TLS handshake in {:?}", shared.idle_timeout),
    };
    let certificates = stream.get_ref().1.peer_certificates().map(<[_]>::to_vec);
    let connection = Arc::new(Connection {
        remote,
        secure: true,
        certificates,
        server: Some(server),
        peer: OnceLock::new(),
        kept: parking_lot::Mutex::new(None),
    });
    run_connection(TokioIo::new(stream), connection, shared, stop).await
}

/// What a connection keeps of the server, for what outlives its requests: a WebSocket
#[derive(Debug)]
pub(crate) struct ServerLink {
    /// True once the server stops
    pub stop: watch::Receiver<bool>,
    /// The server waits until all are dropped
    pub finished: mpsc::Sender<()>,
    pub activity: Arc<Activity>,
    /// Of the answers: where HTTP/3 is
    pub alt_svc: Option<HeaderValue>,
}

/// The requests and WebSockets that run on a connection, and when the last one ended
#[derive(Debug)]
pub(crate) struct Activity {
    state: Mutex<(usize, Instant)>,
}

/// A request or a WebSocket that runs: the connection is not idle
#[derive(Debug)]
pub(crate) struct Active(Arc<Activity>);

impl Activity {
    /// Of a new connection: idle from now
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self { state: Mutex::new((0, Instant::now())) })
    }

    pub(crate) fn start(self: &Arc<Self>) -> Active {
        self.state.lock().expect("not poisoned").0 += 1;
        Active(self.clone())
    }

    /// When the connection is idle for `idle`, if no request runs
    pub(crate) fn idle_at(&self, idle: Duration) -> Option<Instant> {
        let (running, last) = *self.state.lock().expect("not poisoned");
        (running == 0).then_some(last + idle)
    }
}

impl Drop for Active {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().expect("not poisoned");
        *state = (state.0 - 1, Instant::now());
    }
}

/// Serves HTTP/1.1 or HTTP/2 (with prior knowledge, or chosen by ALPN) on a connection, until the client closes it,
/// it is idle for `idleTimeout`, or the server stops
async fn run_connection<I>(
    io: I,
    connection: Arc<Connection>,
    shared: Arc<Shared>,
    mut stop: watch::Receiver<bool>,
) where
    I: hyper::rt::Read + hyper::rt::Write + Unpin + Send + 'static,
{
    let link = connection.server.as_ref().expect("a connection of the server");
    let (activity, alt_svc) = (link.activity.clone(), link.alt_svc.clone());
    let service = {
        let (shared, connection, activity) = (shared.clone(), connection.clone(), activity.clone());
        service_fn(move |request| {
            let (shared, connection, activity) = (shared.clone(), connection.clone(), activity.clone());
            let alt_svc = alt_svc.clone();
            async move {
                let _active = activity.start();
                let mut response = shared.respond(request, &connection).await;
                if let Some(alt_svc) = alt_svc {
                    response.headers_mut().insert(header::ALT_SVC, alt_svc);
                }
                Ok::<_, Infallible>(response)
            }
        })
    };
    let mut builder = auto::Builder::new(TokioExecutor::new());
    // A head that doesn't end in idleTimeout closes the connection: a graceful shutdown waits for it
    builder.http1().timer(TokioTimer::new()).header_read_timeout(shared.idle_timeout);
    // WebSockets over HTTP/2 (RFC 8441)
    builder.http2().enable_connect_protocol();
    let served = builder.serve_connection_with_upgrades(io, service);
    tokio::pin!(served);
    let mut closing = false;
    loop {
        // While a request runs, look again in idleTimeout
        let idle_at =
            activity.idle_at(shared.idle_timeout).unwrap_or_else(|| Instant::now() + shared.idle_timeout);
        tokio::select! {
            result = served.as_mut() => {
                if let Err(error) = result {
                    tracing::debug!("{}: {error}", connection.remote);
                }
                return;
            }
            () = tokio::time::sleep_until(idle_at), if !closing => {
                if activity.idle_at(shared.idle_timeout).is_some_and(|at| at <= Instant::now()) {
                    served.as_mut().graceful_shutdown();
                    closing = true;
                }
            }
            _ = stop.changed(), if !closing => {
                served.as_mut().graceful_shutdown();
                closing = true;
            }
        }
    }
}
