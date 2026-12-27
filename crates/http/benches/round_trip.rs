//! The round trip of an HTTP request to an HttpServer with a StaticFile plugin, in microseconds: the client sends a GET,
//! and reads the whole response, on one connection that stays open. One request is on the way at a time. The server is
//! a Rust engine, or the C++ sample engine with the same config when `NODENATIVE_CPP_ENGINE` names it: they run in
//! turns. Both servers have one thread; the client is the same, hyper on a tokio runtime of one thread.
//!
//! The cases: `h1`, a file of 1 KiB over HTTP/1.1; `h1-100k`, a file of 100 KiB; `h1-304`, the small file with its
//! `If-None-Match`, which gets 304 without a body; `h2c`, the small file over HTTP/2 with prior knowledge; `https-h2`,
//! over HTTP/2 and TLS; `h3`, over HTTP/3, whose client is quinn's and h3's. `post`: a POST of a message to a
//! MsgPublisher over HTTP/1.1, 3 ms after the last answer, whose node is on a thread that sleeps when it has nothing to
//! do (`threads: [{ name: web }]`, the defaults; libuv in C++): the node's thread publishes it, then the answer goes;
//! 100 requests of warmup, then 1000. `CASE=h2c` runs one.
//!
//! ```text
//! NODENATIVE_CPP_ENGINE=$PWD/../nodenative/out/cmake/engine_sample cargo bench -p nodenative-http --bench round_trip
//! ```
//!
//! Prints, for each server, case and round: the fastest round trip, the median and the 99th percentile.

use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use nodenative::config::parse_yaml;
use nodenative::http::add_nodes;
use nodenative::{Engine, Registry, message};

#[path = "../tests/common/mod.rs"]
mod common;

use common::{Sender, Tls, certificates, handshake};

const WARMUP: usize = 2000;
const REQUESTS: usize = 20_000;
const ROUNDS: usize = 5;
/// The case `post`: a request 3 ms after the last answer, fewer of them
const PAUSE: Duration = Duration::from_millis(3);
const POST_WARMUP: usize = 100;
const POSTS: usize = 1000;

/// `StatusMsg` of the C++ samples/engine/nodes.cpp, which its engine knows
#[message("sample.Status", version = 1)]
struct StatusMsg {
    up: u32,
    _pad0: u32,
}

const SMALL: usize = 1024;
const LARGE: usize = 100 * 1024;

/// A case: the protocol, the file, and what comes back
struct Case {
    name: &'static str,
    /// HTTP/3, on the UDP port of the https listener
    h3: bool,
    http2: bool,
    tls: bool,
    path: &'static str,
    /// Sends the ETag of the file in `If-None-Match`
    unchanged: bool,
    /// The length of the body that comes back
    length: usize,
    /// A POST of a message to the MsgPublisher, `PAUSE` after the last answer
    post: bool,
}

const CASES: [Case; 7] = [
    Case {
        name: "h1",
        h3: false,
        http2: false,
        tls: false,
        path: "/app.js",
        unchanged: false,
        length: SMALL,
        post: false,
    },
    Case {
        name: "h1-100k",
        h3: false,
        http2: false,
        tls: false,
        path: "/big.bin",
        unchanged: false,
        length: LARGE,
        post: false,
    },
    Case {
        name: "h1-304",
        h3: false,
        http2: false,
        tls: false,
        path: "/app.js",
        unchanged: true,
        length: 0,
        post: false,
    },
    Case {
        name: "h2c",
        h3: false,
        http2: true,
        tls: false,
        path: "/app.js",
        unchanged: false,
        length: SMALL,
        post: false,
    },
    Case {
        name: "https-h2",
        h3: false,
        http2: true,
        tls: true,
        path: "/app.js",
        unchanged: false,
        length: SMALL,
        post: false,
    },
    Case {
        name: "h3",
        h3: true,
        http2: false,
        tls: true,
        path: "/app.js",
        unchanged: false,
        length: SMALL,
        post: false,
    },
    Case {
        name: "post",
        h3: false,
        http2: false,
        tls: false,
        path: "/publish/Ping",
        unchanged: false,
        // {"published":1} and a new line
        length: 16,
        post: true,
    },
];

/// The files: a page, a script of 1 KiB and 100 KiB of data
fn files() -> PathBuf {
    let folder = std::env::temp_dir().join(format!("nodenative-round-trip-{}", std::process::id()));
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(folder.join("index.html"), "<html>app</html>").unwrap();
    std::fs::write(folder.join("app.js"), "x".repeat(SMALL)).unwrap();
    std::fs::write(folder.join("big.bin"), (0..LARGE).map(|i| (i * 7) as u8).collect::<Vec<_>>()).unwrap();
    folder
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

/// The config of both servers for `post`: the server's node on a thread of its own, which publishes
fn config_post(http: u16) -> String {
    format!(
        "threads: [{{ name: web }}]
nodes:
  - name: web
    type: HttpServer
    thread: web
    params:
      threads: 1
      listeners: [{{ http: 127.0.0.1:{http} }}]
      plugins: [{{ type: MsgPublisher, path: /publish, messages: {{ Ping: sample.Status }} }}]
"
    )
}

/// The config of both servers
fn config(root: &Path, http: u16, https: u16) -> String {
    let tls = certificates().display();
    format!(
        "nodes:
  - name: web
    type: HttpServer
    params:
      threads: 1
      listeners:
        - http: 127.0.0.1:{http}
        - https: 127.0.0.1:{https}
          cert: {tls}/cert.pem
          key: {tls}/key.pem
        - h3: 127.0.0.1:{https}
          cert: {tls}/cert.pem
          key: {tls}/key.pem
      plugins: [{{ type: StaticFile, root: {}, cache: 1h }}]
",
        root.display()
    )
}

/// A server: a Rust engine, or the C++ one, stopped when dropped
enum Server {
    /// Runs until dropped
    Rust {
        _engine: Box<Engine>,
    },
    Cpp(Child, PathBuf),
}

impl Server {
    /// The C++ engine when `cpp` names it, else a Rust one; it listens when this returns
    fn start(cpp: Option<&str>, config: &str, ports: &[u16]) -> Self {
        let server = match cpp {
            None => {
                let mut registry = Registry::new();
                add_nodes(&mut registry).unwrap();
                registry.add_message::<StatusMsg>().unwrap();
                let mut engine = Engine::new(registry);
                engine.configure(&parse_yaml(config, "round_trip.yaml").unwrap()).unwrap();
                engine.start().unwrap();
                Server::Rust { _engine: Box::new(engine) }
            }
            Some(program) => {
                let file =
                    std::env::temp_dir().join(format!("nodenative-round-trip-{}.yaml", std::process::id()));
                std::fs::write(&file, config).unwrap();
                let log = std::fs::File::create(file.with_extension("log")).unwrap();
                let child = Command::new(program)
                    .args(["-c", file.to_str().unwrap(), "-i", "web"])
                    .stdout(Stdio::from(log.try_clone().unwrap()))
                    .stderr(Stdio::from(log))
                    .spawn()
                    .unwrap();
                Server::Cpp(child, file)
            }
        };
        let deadline = Instant::now() + Duration::from_secs(20);
        for &port in ports {
            while TcpStream::connect(("127.0.0.1", port)).is_err() {
                if Instant::now() >= deadline {
                    panic!("waited 20 s for port {port}; the log of the C++ server:\n{}", server.log());
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        server
    }

    fn log(&self) -> String {
        match self {
            Server::Cpp(_, config) => {
                std::fs::read_to_string(config.with_extension("log")).unwrap_or_default()
            }
            Server::Rust { .. } => String::new(),
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Server::Cpp(child, config) = self {
            let _ = child.kill();
            let _ = child.wait();
            let _ = std::fs::remove_file(config.with_extension("log"));
            let _ = std::fs::remove_file(config);
        }
    }
}

/// A request, and its whole response: the status and the length of the body. It waits until the connection is ready: it
/// may still be busy with the last response, and hyper refuses a request until then.
async fn get(sender: &mut Sender, request: http::Request<Full<Bytes>>) -> (u16, usize, Option<String>) {
    let response = match sender {
        Sender::One(sender) => match sender.ready().await {
            Ok(()) => sender.send_request(request).await,
            Err(e) => Err(e),
        },
        Sender::Two(sender) => match sender.ready().await {
            Ok(()) => sender.send_request(request).await,
            Err(e) => Err(e),
        },
    }
    .unwrap();
    let (head, body) = response.into_parts();
    let etag = head.headers.get(http::header::ETAG).map(|tag| tag.to_str().unwrap().to_string());
    let length = body.collect().await.unwrap().to_bytes().len();
    (head.status.as_u16(), length, etag)
}

/// A GET over HTTP/3, and its whole response: the status and the length of the body
async fn get_h3(client: &mut common::H3Client, path: &str) -> (u16, usize) {
    let uri = format!("https://localhost:{}{path}", client.quic.remote_address().port());
    let mut stream = client.sender.send_request(http::Request::get(uri).body(()).unwrap()).await.unwrap();
    stream.finish().await.unwrap();
    let status = stream.recv_response().await.unwrap().status().as_u16();
    let mut length = 0;
    while let Some(chunk) = stream.recv_data().await.unwrap() {
        length += bytes::Buf::remaining(&chunk);
    }
    (status, length)
}

/// The round trips of HTTP/3, sorted, in ns
async fn round_h3(address: SocketAddr, case: &Case, server: &Server) -> Vec<u64> {
    let mut client = common::H3Client::connect(address, None)
        .await
        .unwrap_or_else(|e| panic!("{}: {e}; the log of the C++ server:\n{}", case.name, server.log()));
    let mut trips = Vec::with_capacity(REQUESTS);
    for i in 0..WARMUP + REQUESTS {
        let start = Instant::now();
        let (status, length) = get_h3(&mut client, case.path).await;
        let trip = start.elapsed().as_nanos() as u64;
        assert_eq!((status, length), (200, case.length), "{}", case.name);
        if i >= WARMUP {
            trips.push(trip);
        }
    }
    trips.sort_unstable();
    trips
}

/// The round trips of a case, sorted, in ns
fn round(runtime: &tokio::runtime::Runtime, address: SocketAddr, case: &Case, server: &Server) -> Vec<u64> {
    if case.h3 {
        return runtime.block_on(round_h3(address, case, server));
    }
    runtime.block_on(async {
        let tls =
            case.tls.then_some(Tls { alpn: if case.http2 { b"h2" } else { b"http/1.1" }, client: None });
        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        stream.set_nodelay(true).unwrap();
        let (mut sender, _connection) = match tls {
            None => handshake(hyper_util::rt::TokioIo::new(stream), case.http2).await,
            Some(tls) => {
                let connector = tokio_rustls::TlsConnector::from(common::client_config(tls));
                let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
                let stream = connector.connect(name, stream).await.unwrap();
                handshake(hyper_util::rt::TokioIo::new(stream), case.http2).await
            }
        }
        .unwrap_or_else(|e| panic!("{}: {e}; the log of the C++ server:\n{}", case.name, server.log()));
        let request = |etag: Option<&str>| {
            let method = if case.post { http::Method::POST } else { http::Method::GET };
            let mut request = http::Request::builder()
                .method(method)
                .uri(case.path)
                .header(http::header::HOST, "localhost");
            if let Some(etag) = etag {
                request = request.header(http::header::IF_NONE_MATCH, etag);
            }
            let body = if case.post { Bytes::from_static(br#"{"up": 1}"#) } else { Bytes::new() };
            request.body(Full::new(body)).unwrap()
        };
        let (_, _, etag) = get(&mut sender, request(None)).await;
        let etag = etag.filter(|_| case.unchanged);
        let expected = (if case.unchanged { 304 } else { 200 }, case.length);
        let (warmup, requests) = if case.post { (POST_WARMUP, POSTS) } else { (WARMUP, REQUESTS) };
        let mut trips = Vec::with_capacity(requests);
        for i in 0..warmup + requests {
            if case.post {
                tokio::time::sleep(PAUSE).await;
            }
            let request = request(etag.as_deref());
            let start = Instant::now();
            let (status, length, _) = get(&mut sender, request).await;
            let trip = start.elapsed().as_nanos() as u64;
            assert_eq!((status, length), expected, "{}", case.name);
            if i >= warmup {
                trips.push(trip);
            }
        }
        trips.sort_unstable();
        trips
    })
}

fn main() {
    let cpp = std::env::var("NODENATIVE_CPP_ENGINE").ok();
    let servers: Vec<(&str, Option<&str>)> = match &cpp {
        Some(program) => vec![("rust", None), ("cpp", Some(program.as_str()))],
        None => vec![("rust", None)],
    };
    let only = std::env::var("CASE").ok();
    let cases: Vec<&Case> =
        CASES.iter().filter(|case| only.as_deref().is_none_or(|only| only == case.name)).collect();
    let root = files();
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    println!("server\tcase\tround\tfastest\tmedian\tp99");
    for round_number in 1..=ROUNDS {
        for case in &cases {
            for &(name, program) in &servers {
                let ports = [free_port(), free_port()];
                let server = match case.post {
                    true => Server::start(program, &config_post(ports[0]), &ports[..1]),
                    false => Server::start(program, &config(&root, ports[0], ports[1]), &ports),
                };
                let port = if case.tls { ports[1] } else { ports[0] };
                let trips = round(&runtime, SocketAddr::from(([127, 0, 0, 1], port)), case, &server);
                drop(server);
                let us = |ns: u64| ns as f64 / 1000.0;
                println!(
                    "{name}\t{}\t{round_number}\t{:.1}\t{:.1}\t{:.1}",
                    case.name,
                    us(trips[0]),
                    us(trips[trips.len() / 2]),
                    us(trips[trips.len() * 99 / 100])
                );
            }
        }
    }
    let _ = std::fs::remove_dir_all(root);
}
