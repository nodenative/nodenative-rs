//! The HttpServer node, with plugins defined here, and a client of hyper: HTTP/1.1, HTTP/2 with prior knowledge, and
//! both over TLS

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream as StdStream};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode, Version};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::{TokioExecutor, TokioIo};
use nodenative::config::parse_yaml;
use nodenative::http::{
    HttpPlugin, HttpPlugins, HttpServer, Outcome, PluginContext, Principal, Request, Routes, add_nodes,
    add_server, text,
};
use nodenative::{Engine, NodeResult, Registry};
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use serde::Deserialize;
use tokio::net::TcpStream;

/// Answers `GET /hello/:name` with `{greeting} {name}`, and the user when there is one
struct Hello {
    greeting: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HelloParams {
    greeting: Option<String>,
}

impl HttpPlugin for Hello {
    fn new(ctx: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        let params: HelloParams = ctx.params()?;
        match params.greeting {
            Some(greeting) if greeting.is_empty() => Err("the greeting is empty".into()),
            greeting => Ok(Self { greeting: greeting.unwrap_or_else(|| "hello".into()) }),
        }
    }

    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        routes.get("/hello/:name", move |request| {
            let greeting = self.greeting.clone();
            async move {
                let name = request.values().str("name").unwrap_or_default();
                let user = match request.principal() {
                    Some(user) => format!(" for {} by {}", user.name, user.scheme),
                    None => String::new(),
                };
                text(StatusCode::OK, format!("{greeting} {name}{user}"))
            }
        })?;
        Ok(())
    }
}

/// What the routes of Trace saw, in the order they ran
#[derive(Clone, Default)]
struct Trail(Vec<String>);

fn trail(mut request: Request, what: String) -> Request {
    let path = request.path().to_string();
    request.extensions_mut().get_or_insert_default::<Trail>().0.push(format!("{what} {path}"));
    request
}

/// Routes that let the next ones run: each adds to the Trail what it is, and the path it sees
struct Trace {
    name: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TraceParams {
    name: String,
}

impl HttpPlugin for Trace {
    fn new(ctx: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        let TraceParams { name } = ctx.params()?;
        Ok(Self { name })
    }

    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        for (method, path) in [
            (None, "/"),
            (Some(Method::GET), "/a/:x/b"),
            (Some(Method::GET), "/a/:x"),
            (None, "/a/:x"),
            (None, "/a"),
            (Some(Method::GET), "/a"),
            (Some(Method::POST), "/a"),
        ] {
            let what = format!("{}:{}{path}", self.name, method.as_ref().map_or("any ", Method::as_str));
            let handler = move |request: Request| {
                let what = match request.values().str("x") {
                    Some(x) => format!("{what} x={x}"),
                    None => what.clone(),
                };
                async move { trail(request, what) }
            };
            match method {
                Some(method) => routes.route(method, path, handler)?,
                None => routes.any(path, handler)?,
            };
        }
        Ok(())
    }
}

/// Answers every request with the Trail, its own path, the path it sees, and the `version` of its mount path
struct Answer {
    /// Of the entry, read as a whole
    at: String,
}

impl HttpPlugin for Answer {
    fn new(ctx: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        let at = ctx.entry().get("path").map_or(Ok("/".into()), |path| path.to::<String>())?;
        Ok(Self { at })
    }

    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        routes.any("/", move |request: Request| {
            let at = self.at.clone();
            async move {
                let trail = request.extensions().get::<Trail>().cloned().unwrap_or_default();
                let version =
                    request.values().str("version").map_or(String::new(), |v| format!(" version={v}"));
                let lines = trail.0.join("\n");
                text(StatusCode::OK, format!("{lines}\nanswer at {at}: {}{version}", request.path()))
            }
        })?;
        Ok(())
    }
}

/// Sets the user of `X-User: name:role,role`; answers 401 at once for `X-User: wrong`
struct Auth {
    challenge: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AuthParams {
    challenge: Option<String>,
}

impl HttpPlugin for Auth {
    fn new(ctx: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        let AuthParams { challenge } = ctx.params()?;
        Ok(Self { challenge })
    }

    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        routes.any("/", |mut request: Request| async move {
            let Some(user) = request.header("x-user").map(str::to_string) else {
                return Outcome::Next(request);
            };
            let Some((name, roles)) = user.split_once(':') else {
                return Outcome::Respond(text(StatusCode::UNAUTHORIZED, "wrong user"));
            };
            let roles = roles.split(',').filter(|r| !r.is_empty()).map(Into::into).collect();
            request.set_principal(Principal { name: name.into(), roles, scheme: "Test".into() });
            Outcome::Next(request)
        })?;
        Ok(())
    }

    fn challenge(&self) -> Option<String> {
        self.challenge.clone()
    }
}

/// Routes that fail, panic, wait, or tell what they got
struct Faulty;

impl HttpPlugin for Faulty {
    fn new(_: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        Ok(Self)
    }

    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        routes
            .get("/fail", |_| async { Err::<Outcome, _>("it failed") })?
            .get("/panic", |_| async { panic!("on purpose") as Outcome })?
            .get("/sleep/:ms", |request: Request| async move {
                let ms: u64 = request.values().str("ms").unwrap_or("0").parse()?;
                tokio::time::sleep(Duration::from_millis(ms)).await;
                Ok::<_, std::num::ParseIntError>(text(StatusCode::OK, "slept"))
            })?
            .post("/echo", |request: Request| async move {
                let certificates = request.peer_certificates().map_or(0, <[_]>::len);
                let about = format!(
                    "{} bytes, secure {}, {certificates} certificates, from loopback {}, query {}: ",
                    request.body().len(),
                    request.is_secure(),
                    request.remote_addr().ip().is_loopback(),
                    request.query().unwrap_or("none"),
                );
                let mut body = about.into_bytes();
                body.extend_from_slice(request.body());
                text(StatusCode::OK, body)
            })?;
        Ok(())
    }
}

/// A route whose template is wrong
struct BadRoute;

impl HttpPlugin for BadRoute {
    fn new(_: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        Ok(Self)
    }

    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        routes.get("/(x)", |request: Request| async move { request })?;
        Ok(())
    }
}

nodenative::http::register_http_plugin!(Hello, Trace, Answer, Auth, Faulty, BadRoute);

/// What the client got
#[derive(Debug)]
struct Reply {
    status: StatusCode,
    version: Version,
    headers: HeaderMap,
    body: String,
}

/// The TLS of the client: ALPN, and its own certificate
#[derive(Clone, Copy)]
struct Tls<'a> {
    alpn: &'a [u8],
    client: Option<&'a str>,
}

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap())
}

/// A connection of the client: HTTP/1.1 or HTTP/2, maybe over TLS
enum Sender {
    One(hyper::client::conn::http1::SendRequest<Full<Bytes>>),
    Two(hyper::client::conn::http2::SendRequest<Full<Bytes>>),
}

/// Connects; the task ends when the connection closes
async fn connect(
    address: SocketAddr,
    http2: bool,
    tls: Option<Tls<'_>>,
) -> Result<(Sender, tokio::task::JoinHandle<()>), String> {
    let stream = TcpStream::connect(address).await.map_err(|e| e.to_string())?;
    match tls {
        None => handshake(TokioIo::new(stream), http2).await,
        Some(tls) => {
            let connector = tokio_rustls::TlsConnector::from(client_config(tls));
            let name = ServerName::try_from("localhost").unwrap();
            let stream = connector.connect(name, stream).await.map_err(|e| e.to_string())?;
            let http2 = stream.get_ref().1.alpn_protocol() == Some(b"h2");
            handshake(TokioIo::new(stream), http2).await
        }
    }
}

async fn handshake<I>(io: I, http2: bool) -> Result<(Sender, tokio::task::JoinHandle<()>), String>
where
    I: hyper::rt::Read + hyper::rt::Write + Unpin + Send + 'static,
{
    if http2 {
        let (sender, connection) = hyper::client::conn::http2::handshake(TokioExecutor::new(), io)
            .await
            .map_err(|e| e.to_string())?;
        Ok((Sender::Two(sender), tokio::spawn(async move { drop(connection.await) })))
    } else {
        let (sender, connection) =
            hyper::client::conn::http1::handshake(io).await.map_err(|e| e.to_string())?;
        Ok((Sender::One(sender), tokio::spawn(async move { drop(connection.await) })))
    }
}

impl Sender {
    async fn send(
        &mut self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> Result<Reply, String> {
        let mut request = http::Request::builder().method(method).uri(path).header("host", "localhost");
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let request = request.body(Full::new(Bytes::from(body.to_string()))).unwrap();
        let response = match self {
            Sender::One(sender) => sender.send_request(request).await,
            Sender::Two(sender) => sender.send_request(request).await,
        }
        .map_err(|e| e.to_string())?;
        let (head, body) = response.into_parts();
        let body = body.collect().await.map_err(|e| e.to_string())?.to_bytes();
        let body = String::from_utf8(body.to_vec()).unwrap();
        Ok(Reply { status: head.status, version: head.version, headers: head.headers, body })
    }
}

/// One request on a connection of its own
fn send(
    address: SocketAddr,
    http2: bool,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> Reply {
    runtime().block_on(async {
        let (mut sender, _) = connect(address, http2, None).await.unwrap();
        sender.send(method, path, headers, body).await.unwrap()
    })
}

fn get(address: SocketAddr, path: &str) -> Reply {
    send(address, false, "GET", path, &[], "")
}

/// Sends text over a plain socket, and reads until the server closes it, or for one second
fn raw(address: SocketAddr, request: &str) -> String {
    let mut stream = StdStream::connect(address).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    let mut answer = Vec::new();
    let _ = stream.read_to_end(&mut answer);
    String::from_utf8_lossy(&answer).into_owned()
}

/// An engine with an HttpServer `web` of these params, started
fn engine(params: &str) -> Engine {
    let mut registry = Registry::new();
    add_nodes(&mut registry).unwrap();
    let mut engine = Engine::new(registry);
    let config = format!("nodes:\n  - {{ type: HttpServer, name: web, params: {{ {params} }} }}\n");
    engine.configure(&parse_yaml(&config, "a.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    engine
}

/// The address of the listener `index` of `web`
fn address(engine: &mut Engine, index: usize) -> SocketAddr {
    engine.with_node("web", move |server: &HttpServer| server.addresses()[index]).unwrap()
}

const HTTP: &str = "listeners: [{ http: '127.0.0.1:0' }]";

#[test]
fn hello_over_http1_and_http2() {
    let mut engine = engine(&format!(
        "{HTTP}, threads: 2, plugins: [{{ type: Hello, path: /api }}, {{ type: Hello, path: /hi, greeting: hi }}]"
    ));
    let web = address(&mut engine, 0);
    assert_eq!(
        engine.with_node("web", |server: &HttpServer| (server.threads(), server.plugin_count())).unwrap(),
        (2, 2)
    );
    for http2 in [false, true] {
        let reply = send(web, http2, "GET", "/api/hello/ann", &[], "");
        assert_eq!((reply.status, reply.body.as_str()), (StatusCode::OK, "hello ann"));
        assert_eq!(reply.version, if http2 { Version::HTTP_2 } else { Version::HTTP_11 });
        assert_eq!(reply.headers["content-type"], "text/plain; charset=utf-8");
        assert_eq!(send(web, http2, "GET", "/hi/hello/bob", &[], "").body, "hi bob");
        // A route of GET matches the whole path, and only GET
        assert_eq!(send(web, http2, "GET", "/api/hello/ann/x", &[], "").status, StatusCode::NOT_FOUND);
        assert_eq!(send(web, http2, "POST", "/api/hello/ann", &[], "").status, StatusCode::NOT_FOUND);
        // A plugin at /api doesn't get /apis
        assert_eq!(send(web, http2, "GET", "/apis/hello/ann", &[], "").status, StatusCode::NOT_FOUND);
    }
    // Several requests on one connection, of both versions
    runtime().block_on(async {
        for http2 in [false, true] {
            let (mut sender, _) = connect(web, http2, None).await.unwrap();
            for name in ["a", "b", "c"] {
                let reply = sender.send("GET", &format!("/api/hello/{name}"), &[], "").await.unwrap();
                assert_eq!(reply.body, format!("hello {name}"));
            }
        }
    });
    engine.stop().unwrap();
}

#[test]
fn routes_in_order() {
    let mut engine = engine(&format!(
        "{HTTP}, plugins: [{{ type: Trace, name: t }}, {{ type: Trace, name: v, path: '/v/:version' }}, {{ type: Answer, \
         path: '/v/:version' }}, {{ type: Answer }}]"
    ));
    let web = address(&mut engine, 0);
    // By the length of the matched part; at the same length, those of every method first, then in the order they
    // were added. Each sees what follows its matched part.
    assert_eq!(
        get(web, "/a/7").body,
        "t:any / /a/7\nt:any /a /7\nt:any /a/:x x=7 /\nt:GET/a/:x x=7 /\nanswer at /: /a/7"
    );
    assert_eq!(get(web, "/a").body, "t:any / /a\nt:any /a /\nt:GET/a /\nanswer at /: /a");
    assert_eq!(
        send(web, false, "POST", "/a", &[], "").body,
        "t:any / /a\nt:any /a /\nt:POST/a /\nanswer at /: /a"
    );
    assert_eq!(
        get(web, "/a/7/b").body,
        "t:any / /a/7/b\nt:any /a /7/b\nt:any /a/:x x=7 /b\nt:GET/a/:x/b x=7 /\nanswer at /: /a/7/b"
    );
    assert_eq!(get(web, "/ab").body, "t:any / /ab\nanswer at /: /ab");
    assert_eq!(get(web, "/").body, "t:any / /\nanswer at /: /");
    // Each plugin matches its path on the whole path. A template that ends with '/' leaves it to the path: "/" for
    // "/", "/x" for "/x".
    assert_eq!(get(web, "/v/2/x").body, "t:any / /v/2/x\nv:any / /x\nanswer at /v/:version: /x version=2");
    assert_eq!(get(web, "/v/2").body, "t:any / /v/2\nv:any / /\nanswer at /v/:version: / version=2");
    engine.stop().unwrap();
}

#[test]
fn routes_without_server() {
    let mut routes = Routes::default();
    routes
        .any(
            "/files/",
            |request: Request| async move { text(StatusCode::OK, format!("file {}", request.path())) },
        )
        .unwrap()
        .get(
            "/n/{n}",
            |request: Request| async move { text(StatusCode::OK, request.values().text().to_string()) },
        )
        .unwrap();
    assert_eq!(routes.len(), 2);
    let handle = |path: &str| {
        let request = Request::new(http::Request::get(path).body(Bytes::new()).unwrap());
        match runtime().block_on(routes.handle(request)).unwrap() {
            Outcome::Respond(response) => {
                let body = runtime().block_on(response.into_body().collect()).unwrap().to_bytes();
                String::from_utf8(body.to_vec()).unwrap()
            }
            Outcome::Next(request) => format!("next {}", request.path()),
        }
    };
    assert_eq!(handle("/files/a/b"), "file /a/b");
    assert_eq!(handle("/files/"), "file /");
    assert_eq!(handle("/files"), "next /files");
    assert_eq!(handle("/n/5"), "/n/5");
    assert_eq!(handle("/n/5/6"), "next /n/5/6");
    assert_eq!(handle("/x"), "next /x");
}

#[test]
fn roles() {
    let mut engine = engine(&format!(
        "{HTTP}, plugins: [\
         {{ type: Auth, challenge: 'Test realm=\"web\"' }}, {{ type: Auth, challenge: Other }}, \
         {{ type: Auth, challenge: 'Test realm=\"web\"' }}, \
         {{ type: Hello, path: /admin, roles: [admin] }}, {{ type: Hello, path: /desk, roles: 'trader, sales' }}, \
         {{ type: Hello, path: /any, roles: '*' }}, {{ type: Hello }}]"
    ));
    let web = address(&mut engine, 0);
    let ask = |path: &str, user: Option<&str>| {
        let headers: Vec<(&str, &str)> = user.map(|user| ("x-user", user)).into_iter().collect();
        send(web, false, "GET", path, &headers, "")
    };
    // Without a user: 401 with each challenge once, in the order of the plugins
    let anonymous = ask("/admin/hello/x", None);
    assert_eq!(anonymous.status, StatusCode::UNAUTHORIZED);
    assert_eq!(anonymous.headers["www-authenticate"], "Test realm=\"web\", Other");
    assert_eq!(ask("/any/hello/x", None).status, StatusCode::UNAUTHORIZED);
    // A plugin without roles: everybody
    assert_eq!(ask("/hello/x", None).body, "hello x");
    assert_eq!(ask("/hello/x", Some("ann:")).body, "hello x for ann by Test");
    // Without the role: 403
    let trader = Some("bob:trader");
    assert_eq!(ask("/admin/hello/x", trader).status, StatusCode::FORBIDDEN);
    assert!(!ask("/admin/hello/x", trader).headers.contains_key("www-authenticate"));
    assert_eq!(ask("/desk/hello/x", trader).body, "hello x for bob by Test");
    assert_eq!(ask("/desk/hello/x", Some("cy:sales,ops")).body, "hello x for cy by Test");
    assert_eq!(ask("/admin/hello/x", Some("ann:trader,admin")).body, "hello x for ann by Test");
    // "*": any user, even without roles
    assert_eq!(ask("/any/hello/x", Some("dan:")).body, "hello x for dan by Test");
    // A plugin that refuses answers before the others
    assert_eq!(ask("/hello/x", Some("wrong")).status, StatusCode::UNAUTHORIZED);
    engine.stop().unwrap();
}

#[test]
fn errors_of_routes() {
    let mut engine = engine(&format!(
        "{HTTP}, responseTimeout: 300ms, maxBodySize: 1000, plugins: [{{ type: Faulty, path: /f }}]"
    ));
    let web = address(&mut engine, 0);
    for http2 in [false, true] {
        assert_eq!(send(web, http2, "GET", "/f/fail", &[], "").status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(send(web, http2, "GET", "/f/panic", &[], "").status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(send(web, http2, "GET", "/f/sleep/x", &[], "").status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(send(web, http2, "GET", "/f/sleep/10", &[], "").body, "slept");
        let started = Instant::now();
        assert_eq!(send(web, http2, "GET", "/f/sleep/5000", &[], "").status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
        let body = "x".repeat(1000);
        let echo = send(web, http2, "POST", "/f/echo?a=1", &[], &body);
        let about = "1000 bytes, secure false, 0 certificates, from loopback true, query a=1: ";
        assert_eq!(echo.body, format!("{about}{body}"));
        assert_eq!(
            send(web, http2, "POST", "/f/echo", &[], &"x".repeat(1001)).status,
            StatusCode::PAYLOAD_TOO_LARGE
        );
        assert_eq!(send(web, http2, "GET", "/nowhere", &[], "").status, StatusCode::NOT_FOUND);
    }
    // A body over the limit without length: read up to the limit
    let head = "POST /f/echo HTTP/1.1\r\nhost: a\r\nconnection: close\r\n";
    let chunks = format!("{head}transfer-encoding: chunked\r\n\r\n3e8\r\n{}\r\n", "y".repeat(1000));
    let answer = raw(web, &format!("{chunks}1\r\ny\r\n0\r\n\r\n"));
    assert!(answer.starts_with("HTTP/1.1 413 "), "{answer}");
    let answer = raw(web, &format!("{chunks}0\r\n\r\n"));
    assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
    // A length over the limit: 413 at once, without the body
    let started = Instant::now();
    let answer = raw(web, &format!("{head}content-length: 1000000\r\n\r\n"));
    assert!(answer.starts_with("HTTP/1.1 413 "), "{answer}");
    assert!(started.elapsed() < Duration::from_millis(900), "{:?}", started.elapsed());
    engine.stop().unwrap();
}

#[test]
fn idle_connections_close() {
    let mut engine = engine(&format!("{HTTP}, idleTimeout: 300ms, plugins: [{{ type: Faulty }}]"));
    let web = address(&mut engine, 0);
    runtime().block_on(async {
        for http2 in [false, true] {
            // Busy for longer than idleTimeout: still open
            let (mut sender, connection) = connect(web, http2, None).await.unwrap();
            assert_eq!(sender.send("GET", "/sleep/600", &[], "").await.unwrap().body, "slept");
            assert_eq!(sender.send("GET", "/sleep/0", &[], "").await.unwrap().body, "slept");
            // Then idle: closed after idleTimeout
            let started = Instant::now();
            tokio::time::timeout(Duration::from_secs(2), connection).await.unwrap().unwrap();
            let elapsed = started.elapsed();
            assert!(
                elapsed >= Duration::from_millis(150) && elapsed < Duration::from_millis(1500),
                "{elapsed:?}"
            );
        }
    });
    // A request whose head doesn't end: closed after idleTimeout. The bounds leave room for a busy machine.
    let mut stream = StdStream::connect(web).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    let started = Instant::now();
    stream.write_all(b"GET /sleep/0 HTTP/1.1\r\nhost: a\r\n").unwrap();
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).unwrap();
    let elapsed = started.elapsed();
    assert!(elapsed >= Duration::from_millis(150) && elapsed < Duration::from_millis(1500), "{elapsed:?}");
    engine.stop().unwrap();
}

#[test]
fn stop_closes_the_listeners_and_the_connections() {
    let mut engine = engine(&format!("{HTTP}, plugins: [{{ type: Faulty }}]"));
    let web = address(&mut engine, 0);
    assert!(engine.with_node("web", |server: &HttpServer| server.listening()).unwrap());
    let (mut sender, connection) = runtime().block_on(connect(web, false, None)).unwrap();
    // A request that runs when the stop comes ends first
    // The sender comes back: a client without one closes the connection
    let running = runtime().spawn(async move { (sender.send("GET", "/sleep/1000", &[], "").await, sender) });
    std::thread::sleep(Duration::from_millis(100));
    let started = Instant::now();
    engine.stop().unwrap();
    // It waited for the request, and closed the connection after it. The request had 900 ms left, less if the sleep
    // above took longer on a busy machine; without a graceful close, the stop waits its 5 s.
    let elapsed = started.elapsed();
    assert!(elapsed >= Duration::from_millis(300) && elapsed < Duration::from_secs(3), "{elapsed:?}");
    let (reply, _sender) = runtime().block_on(running).unwrap();
    assert_eq!(reply.unwrap().body, "slept");
    runtime()
        .block_on(async { tokio::time::timeout(Duration::from_secs(1), connection).await.unwrap().unwrap() });
    assert!(StdStream::connect(web).is_err());
    assert!(engine.with_node("web", |server: &HttpServer| server.addresses()).unwrap().is_empty());
}

#[test]
fn a_port_that_is_taken() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port();
    let mut registry = Registry::new();
    add_nodes(&mut registry).unwrap();
    let mut engine = Engine::new(registry);
    let config = format!(
        "nodes:\n  - {{ type: HttpServer, name: web, params: {{ listeners: [{{ http: '127.0.0.1:{port}' }}] }} }}\n"
    );
    engine.configure(&parse_yaml(&config, "a.yaml").unwrap()).unwrap();
    let error = engine.start().unwrap_err().to_string();
    let column = config.lines().nth(1).unwrap().find("{ http").unwrap() + 1;
    let expected = format!("a.yaml:2:{column}: cannot listen for http on 127.0.0.1:{port}: ");
    assert!(error.contains(&expected), "{error}");
}

/// The test certificates, made once: `ca.pem` signs `cert.pem` (localhost), `client-ca.pem` signs `client-cert.pem`;
/// each key is in `x-key.pem`
fn certificates() -> &'static Path {
    static FOLDER: OnceLock<PathBuf> = OnceLock::new();
    FOLDER.get_or_init(|| {
        let folder = std::env::temp_dir().join(format!("nodenative-http-tls-{}", std::process::id()));
        std::fs::create_dir_all(&folder).unwrap();
        let write = |name: &str, text: &str| std::fs::write(folder.join(name), text).unwrap();
        let authority = |name: &str, file: &str| {
            let mut params = CertificateParams::new(Vec::new()).unwrap();
            params.distinguished_name.push(DnType::CommonName, name);
            params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::DigitalSignature];
            let key = KeyPair::generate().unwrap();
            write(file, &params.self_signed(&key).unwrap().pem());
            Issuer::new(params, key)
        };
        let leaf = |names: &[&str], issuer: &Issuer<'_, KeyPair>, prefix: &str| {
            let params =
                CertificateParams::new(names.iter().map(ToString::to_string).collect::<Vec<_>>()).unwrap();
            let key = KeyPair::generate().unwrap();
            write(&format!("{prefix}cert.pem"), &params.signed_by(&key, issuer).unwrap().pem());
            write(&format!("{prefix}key.pem"), &key.serialize_pem());
        };
        leaf(&["localhost"], &authority("test servers", "ca.pem"), "");
        leaf(&[], &authority("test clients", "client-ca.pem"), "client-");
        folder
    })
}

fn client_config(tls: Tls<'_>) -> Arc<rustls::ClientConfig> {
    let folder = certificates();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(CertificateDer::from_pem_file(folder.join("ca.pem")).unwrap()).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots);
    let mut config = match tls.client {
        Some(prefix) => {
            let chain =
                vec![CertificateDer::from_pem_file(folder.join(format!("{prefix}cert.pem"))).unwrap()];
            let key = PrivateKeyDer::from_pem_file(folder.join(format!("{prefix}key.pem"))).unwrap();
            builder.with_client_auth_cert(chain, key).unwrap()
        }
        None => builder.with_no_client_auth(),
    };
    config.alpn_protocols = vec![tls.alpn.to_vec()];
    Arc::new(config)
}

fn send_tls(address: SocketAddr, tls: Tls<'_>, path: &str) -> Result<Reply, String> {
    runtime().block_on(async {
        let (mut sender, _) = connect(address, false, Some(tls)).await?;
        sender.send("POST", path, &[], "hi").await
    })
}

#[test]
fn https() {
    let folder = certificates().display().to_string();
    let files = format!("cert: '{folder}/cert.pem', key: '{folder}/key.pem'");
    let mut engine = engine(&format!(
        "listeners: [{{ https: '127.0.0.1:0', {files} }}, {{ https: '127.0.0.1:0', {files}, clientCa: \
         '{folder}/client-ca.pem' }}, {{ https: '127.0.0.1:0', {files}, clientCa: '{folder}/client-ca.pem', \
         clientCert: require }}, {{ http: '127.0.0.1:0' }}], plugins: [{{ type: Faulty }}]"
    ));
    let [plain, asking, requiring, http] = [0, 1, 2, 3].map(|index| address(&mut engine, index));
    for (alpn, version) in [(&b"h2"[..], Version::HTTP_2), (b"http/1.1", Version::HTTP_11)] {
        let tls = Tls { alpn, client: None };
        let reply = send_tls(plain, tls, "/echo").unwrap();
        assert_eq!(reply.version, version);
        assert_eq!(reply.body, "2 bytes, secure true, 0 certificates, from loopback true, query none: hi");
        // A client certificate is asked for, not required
        let reply = send_tls(asking, tls, "/echo").unwrap();
        assert_eq!(reply.body, "2 bytes, secure true, 0 certificates, from loopback true, query none: hi");
        let with_cert = Tls { alpn, client: Some("client-") };
        let reply = send_tls(asking, with_cert, "/echo").unwrap();
        assert_eq!(reply.body, "2 bytes, secure true, 1 certificates, from loopback true, query none: hi");
        assert_eq!(send_tls(requiring, with_cert, "/echo").unwrap().status, StatusCode::OK);
        // Without it: TLS 1.3 tells it after the handshake, at the first read
        assert!(send_tls(requiring, tls, "/echo").is_err());
        // A certificate of a server is no client's
        assert!(send_tls(asking, Tls { alpn, client: Some("") }, "/echo").is_err());
    }
    assert_eq!(
        send(http, false, "POST", "/echo", &[], "hi").body,
        "2 bytes, secure false, 0 certificates, from loopback true, query none: hi"
    );
    engine.stop().unwrap();
}

#[test]
fn plugins_and_formats_of_a_registry() {
    let mut plugins = HttpPlugins::new();
    plugins.add_plugin::<Hello>("Greeter").unwrap().add_format("Leg", "[A-Z]{3}-[A-Z]{3}").unwrap();
    assert_eq!(
        plugins.add_plugin::<Hello>("Greeter").unwrap_err().to_string(),
        "HTTP plugin Greeter is registered twice"
    );
    assert_eq!(
        plugins.add_format("Leg", "x").unwrap_err().to_string(),
        "URI template \"x\": the format Leg exists already"
    );
    assert_eq!(plugins.names().collect::<Vec<_>>(), ["Greeter"]);
    assert_eq!(
        HttpPlugins::collect().unwrap().names().collect::<Vec<_>>(),
        ["Answer", "Auth", "BadRoute", "Faulty", "Hello", "Trace"]
    );
    let mut registry = Registry::new();
    add_server(&mut registry, plugins.clone()).unwrap();
    // Twice: the second one would be ignored
    assert!(add_server(&mut registry, plugins).is_err());
    let mut engine = Engine::new(registry);
    let config = format!(
        "nodes:\n  - {{ type: HttpServer, name: web, params: {{ {HTTP}, plugins: [{{ type: Greeter, path: \
         '/legs/{{leg:Leg}}' }}] }} }}\n"
    );
    engine.configure(&parse_yaml(&config, "a.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    let web = address(&mut engine, 0);
    assert_eq!(get(web, "/legs/LHR-JFK/hello/ann").body, "hello ann");
    assert_eq!(get(web, "/legs/LHR/hello/ann").status, StatusCode::NOT_FOUND);
    engine.stop().unwrap();
}

/// The error of a config with an HttpServer of these params, and the column of `at` in its line
fn config_error(params: &str, at: &str) -> (String, String) {
    let mut registry = Registry::new();
    add_nodes(&mut registry).unwrap();
    let mut engine = Engine::new(registry);
    let config = format!("nodes:\n  - {{ type: HttpServer, name: web, params: {{ {params} }} }}\n");
    let error = match engine.configure(&parse_yaml(&config, "a.yaml").unwrap()) {
        Ok(()) => engine.start().map_or_else(|e| e.to_string(), |()| "no error".into()),
        Err(error) => error.to_string(),
    };
    let line = config.lines().nth(1).unwrap();
    let column = line.find(at).unwrap_or_else(|| panic!("{at} is not in {line}")) + 1;
    (error, format!("node web, new: a.yaml:2:{column}: "))
}

#[test]
fn config_errors() {
    let check = |params: &str, at: &str, message: &str| {
        let (error, place) = config_error(params, at);
        assert_eq!(error, format!("{place}{message}"), "{params}");
    };
    let starts = |params: &str, at: &str, message: &str| {
        let (error, place) = config_error(params, at);
        assert!(error.starts_with(&format!("{place}{message}")), "{params}: {error}");
    };
    let needs = "an HttpServer needs listeners: a list of {http: host:port} or {https: host:port, ...}";
    check("threads: 1", "{ threads", needs);
    check("listeners: []", "[]", needs);
    check("listeners: { http: ':80' }", "{ http", needs);
    check(
        &format!("{HTTP}, port: 80"),
        "80",
        "unknown key port of an HttpServer: listeners, plugins, threads, idleTimeout, responseTimeout, maxBodySize",
    );
    check(
        "listeners: [{ ftp: ':21' }]",
        "':21'",
        "unknown key ftp in a listener: http, https, h3, cert, key, clientCa, clientCert",
    );
    check("listeners: [{ http: ':99999' }]", "':99999'", "expected a port from 0 to 65535 in :99999");
    check("listeners: [{ http: ':+80' }]", "':+80'", "expected a port from 0 to 65535 in :+80");
    check("listeners: [{ http: 'nowhere' }]", "'nowhere'", "expected host:port, found nowhere");
    starts("listeners: [{ http: 'no.such.host.invalid:80' }]", "'no.such", "no.such.host.invalid:80: ");
    check(
        "listeners: [{ http: ':80', https: ':443' }]",
        "':443'",
        "a listener has one protocol: http, https or h3",
    );
    check("listeners: [{ h3: ':443' }]", "':443'", "h3 is not there yet: use https");
    check("listeners: [{ cert: c.pem }]", "{ cert", "a listener needs http, https or h3: host:port");
    check(
        "listeners: [ ':80' ]",
        "':80'",
        "a listener is a map: {http: host:port} or {https: host:port, cert, key}",
    );
    check("listeners: [{ https: ':443', cert: c.pem }]", "{ https", "a listener of https needs cert and key");
    check(
        "listeners: [{ http: ':80', cert: c.pem, key: k.pem }]",
        "{ http",
        "a listener of http has no cert, key or clientCa: use https",
    );
    check(
        "listeners: [{ http: ':80', clientCa: ca.pem }]",
        "{ http",
        "a listener of http has no cert, key or clientCa: use https",
    );
    check(
        "listeners: [{ https: ':443', cert: c.pem, key: k.pem, clientCert: require }]",
        "require",
        "clientCert needs clientCa: the authorities of the clients",
    );
    check(
        "listeners: [{ https: ':443', cert: c.pem, key: k.pem, clientCert: maybe }]",
        "maybe",
        "clientCert is request or require, not maybe",
    );
    starts("listeners: [{ https: ':443', cert: /no/c.pem, key: /no/k.pem }]", "/no/c.pem", "/no/c.pem: ");
    check(&format!("{HTTP}, threads: 0"), "0 }", "threads must be at least 1");
    check(&format!("{HTTP}, threads: 2000"), "2000", "threads: at most 1024");
    check(
        &format!("{HTTP}, idleTimeout: soon"),
        "soon",
        "idleTimeout: wrong duration soon: expected a number and a unit, e.g. 100ms, 1.5s, 2m, 1d",
    );
    check(&format!("{HTTP}, responseTimeout: 0s"), "0s", "responseTimeout must be more than 0");
    check(
        &format!("{HTTP}, plugins: {{ type: Hello }}"),
        "{ type: Hello",
        "plugins is a list of {type, path, ...}",
    );
    let map = "a plugin is a map with its type: {type: StaticFile, path: /, ...}";
    check(&format!("{HTTP}, plugins: [{{ path: /x }}]"), "{ path", map);
    check(&format!("{HTTP}, plugins: [Hello]"), "Hello", map);
    check(
        &format!("{HTTP}, plugins: [{{ type: Nope }}]"),
        "Nope",
        "unknown HTTP plugin Nope: Answer, Auth, BadRoute, Faulty, Hello, Trace",
    );
    check(
        &format!("{HTTP}, plugins: [{{ type: Hello, path: api }}]"),
        "api",
        "the path of a plugin starts with '/'",
    );
    check(
        &format!("{HTTP}, plugins: [{{ type: Hello, path: '/(a|b)' }}]"),
        "'/(a",
        "URI template \"/(a|b)\": a capturing group: use (?:...)",
    );
    check(
        &format!("{HTTP}, plugins: [{{ type: Hello, path: '/{{a:Leg}}' }}]"),
        "'/{a",
        "URI template \"/{a:Leg}\": no format Leg",
    );
    let roles = "roles: the roles of the users that may use the plugin, \"*\" for any user";
    check(&format!("{HTTP}, plugins: [{{ type: Hello, roles: ', ' }}]"), "', '", roles);
    check(&format!("{HTTP}, plugins: [{{ type: Hello, roles: [] }}]"), "[] }", roles);
    let unknown = "unknown field `greet`, expected `greeting`";
    check(&format!("{HTTP}, plugins: [{{ type: Hello, greet: hi }}]"), "greet", unknown);
    check(
        &format!("{HTTP}, plugins: [{{ type: Faulty, greeting: hi }}]"),
        "hi }",
        "unknown key greeting in a plugin Faulty: type, path, roles",
    );
    check(
        &format!("{HTTP}, plugins: [{{ type: Hello, greeting: '' }}]"),
        "{ type: Hello",
        "plugin Hello: the greeting is empty",
    );
    check(
        &format!("{HTTP}, plugins: [{{ type: BadRoute }}]"),
        "{ type: BadRoute",
        "plugin BadRoute: URI template \"/(x)\": a capturing group: use (?:...)",
    );
}
