//! The MsgSubscriber plugin: the cases of `HttpServer_test.cpp` of the C++ nodenative, and its heartbeats, slow
//! clients and stop

mod common;

use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use common::{Reply, send};
use futures_util::StreamExt;
use nodenative::config::parse_yaml;
use nodenative::http::{HttpServer, add_nodes};
use nodenative::{Engine, Flex, MainSymbol, Registry, element, message};
use tokio_tungstenite::tungstenite::Message;

#[message("trading.Order", version = 1)]
struct OrderMsg {
    order_id: u64,
    qty: u32,
    _pad0: u32,
}

#[message("md.Quote", version = 1)]
struct QuoteMsg {
    #[timestamp]
    time: i64,
    price: i64,
}

#[element]
struct BookLevel {
    price: i64,
    qty: u32,
    _pad0: u32,
}

#[message("md.Book", version = 1, arrays(levels: BookLevel))]
struct BookMsg {
    instrument_id: u64,
}

/// The tests listen and log
static SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    add_nodes(&mut registry).unwrap();
    registry.add_message::<OrderMsg>().unwrap().add_message::<QuoteMsg>().unwrap();
    registry.add_message::<Flex<BookMsg>>().unwrap();
    registry
}

/// A server `publisher` with a MsgPublisher at `/publish`, and a server `web` on another thread with a MsgSubscriber
/// at `/stream` of these keys
fn config(subscriber: &str) -> String {
    let tls = common::tls_files();
    format!(
        "
symbols:
  - {{ type: main, capacity: 16 }}
nodes:
  - type: HttpServer
    name: publisher
    thread: publisher
    params:
      listeners: [{{ http: '127.0.0.1:0' }}]
      plugins:
        - type: MsgPublisher
          path: /publish
          symbols: main
          messages:
            Quotes: md.Quote
            Orders: trading.Order
            Book: {{ type: md.Book, capacities: [64] }}
  - type: HttpServer
    name: web
    thread: web
    params:
      threads: 2
      listeners: [{{ http: '127.0.0.1:0' }}, {{ h3: '127.0.0.1:0', {tls} }}]
      plugins:
        - {{ type: MsgSubscriber, path: /stream, {subscriber} }}
"
    )
}

/// The engine, started, with the symbols AAPL and MSFT, and the addresses of `publisher` and `web`
fn engine(subscriber: &str) -> (Engine, SocketAddr, SocketAddr) {
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(&config(subscriber), "a.yaml").unwrap()).unwrap();
    let table = engine.symbol_table::<MainSymbol>().unwrap();
    for name in ["AAPL", "MSFT"] {
        table.get_index(&MainSymbol::new(name).unwrap()).unwrap();
    }
    engine.start().unwrap();
    let mut address =
        |node: &str| engine.with_node(node, |server: &HttpServer| server.addresses()[0]).unwrap();
    let (publisher, web) = (address("publisher"), address("web"));
    (engine, publisher, web)
}

/// The error of a config, at its configuration or its start
fn error(config: &str) -> String {
    let mut engine = Engine::new(registry());
    match engine.configure(&parse_yaml(config, "a.yaml").unwrap()) {
        Err(error) => error.to_string(),
        Ok(()) => engine.start().err().map_or_else(|| "no error".into(), |error| error.to_string()),
    }
}

#[track_caller]
fn publish(publisher: SocketAddr, path: &str, body: &str) {
    let reply = send(publisher, false, "POST", &format!("/publish{path}"), &[], body);
    assert_eq!(reply.status, 200, "{}", reply.body);
}

fn get(web: SocketAddr, path: &str) -> Reply {
    common::get(web, path)
}

/// A GET of HTTP/1.1 or HTTP/2 (h2c) with headers
fn get_with(web: SocketAddr, http2: bool, path: &str, headers: &[(&str, &str)]) -> Reply {
    send(web, http2, "GET", path, headers, "")
}

/// A response of HTTP/1.1 read as it comes, on a socket
struct RawStream {
    stream: TcpStream,
    received: String,
}

impl RawStream {
    /// A GET with these lines of headers, each ending with `\r\n`
    fn open(address: SocketAddr, path: &str, headers: &str) -> Self {
        let mut stream = TcpStream::connect(address).unwrap();
        stream.set_read_timeout(Some(Duration::from_millis(50))).unwrap();
        stream.write_all(format!("GET {path} HTTP/1.1\r\nhost: x\r\n{headers}\r\n").as_bytes()).unwrap();
        Self { stream, received: String::new() }
    }

    /// Reads until it has received `text`, for 5 seconds at most, or until the server closes the connection
    fn wait_for(&mut self, text: &str) -> bool {
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut buffer = [0; 4096];
        while !self.received.contains(text) && Instant::now() < deadline {
            match self.stream.read(&mut buffer) {
                Ok(0) => break,
                Ok(n) => self.received.push_str(&String::from_utf8_lossy(&buffer[..n])),
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
                Err(_) => break,
            }
        }
        self.received.contains(text)
    }

    /// Reads for a while
    fn read_for(&mut self, time: Duration) {
        let deadline = Instant::now() + time;
        let mut buffer = [0; 4096];
        while Instant::now() < deadline {
            match self.stream.read(&mut buffer) {
                Ok(0) => break,
                Ok(n) => self.received.push_str(&String::from_utf8_lossy(&buffer[..n])),
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
                Err(_) => break,
            }
        }
    }

    /// Reads until the server closes the connection, 5 seconds at most: whether it did
    fn closed(&mut self) -> bool {
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut buffer = [0; 4096];
        while Instant::now() < deadline {
            match self.stream.read(&mut buffer) {
                Ok(0) => return true,
                Ok(n) => self.received.push_str(&String::from_utf8_lossy(&buffer[..n])),
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
                Err(_) => return true,
            }
        }
        false
    }
}

/// The text messages of a WebSocket until it closes, and the code and reason of its close
async fn socket_messages<S>(socket: &mut S) -> (Vec<String>, Option<(u16, String)>)
where
    S: futures_util::Stream<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    let (mut messages, mut close) = (Vec::new(), None);
    while let Some(Ok(message)) = socket.next().await {
        match message {
            Message::Text(text) => messages.push(text.to_string()),
            Message::Close(frame) => {
                close = frame.map(|frame| (u16::from(frame.code), frame.reason.to_string()))
            }
            _ => {}
        }
    }
    (messages, close)
}

const QUOTE1: &str =
    r#"{"seq":1,"message":"Quotes","symbol":"AAPL","data":{"time":"1970-01-01T00:00:00Z","price":1}}"#;
const QUOTE2: &str =
    r#"{"seq":2,"message":"Quotes","symbol":"MSFT","data":{"time":"1970-01-01T00:00:00Z","price":2}}"#;
const ORDER3: &str = r#"{"seq":3,"message":"Orders","symbol":"AAPL","data":{"order_id":9,"qty":0}}"#;

#[test]
fn streams_and_long_polls() {
    let _serial = serial();
    let (mut engine, publisher, web) = engine("messages: [Quotes, Orders], symbols: main, history: 100");
    publish(publisher, "/Quotes/AAPL", r#"{"price": 1}"#);
    publish(publisher, "/Quotes/MSFT", r#"{"price": 2}"#);
    publish(publisher, "/Orders/AAPL", r#"{"order_id": 9}"#);

    // Long polling: answers once there are messages after the number
    let mut reply = get(web, "/stream/poll?after=0&timeout=1");
    for _ in 0..50 {
        if reply.body.contains("\"seq\":3,") {
            break;
        }
        reply = get(web, "/stream/poll?after=0&timeout=1");
    }
    assert_eq!(reply.status, 200);
    assert_eq!(reply.headers["content-type"], "application/json");
    assert_eq!(reply.body, format!("{{\"seq\":3,\"events\":[{QUOTE1},{QUOTE2},{ORDER3}]}}\n"));
    let reply = get(web, "/stream/poll?after=1&messages=Quotes");
    assert_eq!(reply.body, format!("{{\"seq\":3,\"events\":[{QUOTE2}]}}\n"));
    assert_eq!(get(web, "/stream/poll?after=99").body, "{\"seq\":3,\"lost\":true,\"events\":[]}\n");
    assert_eq!(get(web, "/stream/poll?after=3&timeout=0").body, "{\"seq\":3,\"events\":[]}\n");
    assert_eq!(get(web, "/stream/poll?timeout=0").body, "{\"seq\":3,\"events\":[]}\n");
    assert_eq!(get(web, "/stream/poll?after=&timeout=0").body, "{\"seq\":3,\"events\":[]}\n");
    let reply = get(web, "/stream/poll?after=0&messages=,Quotes,&symbols=MSFT,");
    assert_eq!(reply.body, format!("{{\"seq\":3,\"events\":[{QUOTE2}]}}\n"));
    let reply = get(web, "/stream/poll?after=0&limit=1&symbols=MSFT");
    assert_eq!(reply.body, format!("{{\"seq\":3,\"events\":[{QUOTE2}]}}\n"));

    // Streams that end after limit messages, on both versions: the number of the last message, then what came after
    for http2 in [false, true] {
        let reply = get_with(web, http2, "/stream?after=0&limit=3", &[]);
        assert_eq!(reply.status, 200);
        assert_eq!(reply.headers["content-type"], "application/x-ndjson");
        assert_eq!(reply.headers["cache-control"], "no-store");
        assert_eq!(reply.headers["x-accel-buffering"], "no");
        assert_eq!(reply.body, format!("{{\"seq\":3}}\n{QUOTE1}\n{QUOTE2}\n{ORDER3}\n"));
        let reply = get_with(web, http2, "/stream?after=0&limit=1&symbols=MSFT", &[]);
        assert_eq!(reply.body, format!("{{\"seq\":3}}\n{QUOTE2}\n"));
        let headers = [("accept", "text/event-stream"), ("last-event-id", "1")];
        let reply = get_with(web, http2, "/stream?limit=2&messages=Quotes,Orders", &headers);
        assert_eq!(reply.headers["content-type"], "text/event-stream");
        let events = format!(
            ": 3\n\nid: 2\nevent: Quotes\ndata: {QUOTE2}\n\nid: 3\nevent: Orders\ndata: {ORDER3}\n\n"
        );
        assert_eq!(reply.body, events);

        // A WebSocket: a message per line, closed after limit
        let (messages, close) = common::runtime().block_on(async {
            let mut socket = common::web_socket(web, http2, "/stream?after=0&limit=3", &[])
                .await
                .unwrap()
                .1
                .expect("accepted");
            socket_messages(&mut socket).await
        });
        assert_eq!(messages, ["{\"seq\":3}", QUOTE1, QUOTE2, ORDER3]);
        assert_eq!(close, Some((1000, "limit".into())));
    }

    // HTTP/3
    let h3 = engine.with_node("web", |server: &HttpServer| server.addresses()[1]).unwrap();
    let reply = common::send_h3(h3, "GET", "/stream?after=0&limit=3", &[], "");
    assert_eq!(reply.headers["content-type"], "application/x-ndjson");
    assert_eq!(reply.body, format!("{{\"seq\":3}}\n{QUOTE1}\n{QUOTE2}\n{ORDER3}\n"));
    let headers = [("accept", "text/event-stream"), ("last-event-id", "2")];
    let reply = common::send_h3(h3, "GET", "/stream?limit=1", &headers, "");
    assert_eq!(reply.body, format!(": 3\n\nid: 3\nevent: Orders\ndata: {ORDER3}\n\n"));
    let reply = common::send_h3(h3, "GET", "/stream/poll?after=2", &[], "");
    assert_eq!(reply.body, format!("{{\"seq\":3,\"events\":[{ORDER3}]}}\n"));
    let (messages, close) = common::runtime().block_on(async {
        let mut client = common::H3Client::connect(h3, None).await.unwrap();
        let (_, socket) = client.web_socket("/stream?after=0&limit=3", &[]).await.unwrap();
        socket_messages(&mut socket.expect("accepted")).await
    });
    assert_eq!(messages, ["{\"seq\":3}", QUOTE1, QUOTE2, ORDER3], "a WebSocket on HTTP/3");
    assert_eq!(close, Some((1000, "limit".into())));

    // after wins over Last-Event-ID; a number from before the start is lost
    let headers = "accept: text/event-stream\r\nlast-event-id: 1\r\n";
    let mut lost = RawStream::open(web, "/stream?after=7", headers);
    assert!(lost.wait_for(": 3\n\nevent: lost\ndata: {}\n\n"), "{}", lost.received);
    let mut lost = RawStream::open(web, "/stream?after=4", "");
    assert!(lost.wait_for("{\"seq\":3}\n{\"lost\":true}\n"), "{}", lost.received);

    // Live: a stream and a long poll get the next messages
    let mut lines = RawStream::open(web, "/stream?symbols=MSFT", "");
    let mut events = RawStream::open(web, "/stream", "accept: text/event-stream\r\nlast-event-id: 3\r\n");
    let mut waiting = RawStream::open(web, "/stream/poll?after=3", "");
    assert!(lines.wait_for("{\"seq\":3}\n"), "{}", lines.received);
    assert!(events.wait_for(": 3\n\n"), "{}", events.received);
    let mut socket = common::runtime().block_on(async {
        let mut socket =
            common::web_socket(web, true, "/stream?messages=Quotes", &[]).await.unwrap().1.unwrap();
        let first = socket.next().await.unwrap().unwrap();
        assert_eq!(first.into_text().unwrap().as_str(), "{\"seq\":3}");
        socket
    });
    publish(publisher, "/Quotes/AAPL", r#"{"price": 4}"#);
    publish(publisher, "/Orders/MSFT", r#"{"order_id": 5}"#);
    publish(publisher, "/Quotes/MSFT", r#"{"price": 6}"#);
    assert!(
        waiting.wait_for(r#""events":[{"seq":4,"message":"Quotes","symbol":"AAPL""#),
        "{}",
        waiting.received
    );
    // The end of the body: no error
    assert!(waiting.wait_for("]}\n\r\n0\r\n\r\n"), "{}", waiting.received);
    let order5 = r#"{"seq":5,"message":"Orders","symbol":"MSFT","data":{"order_id":5,"qty":0}}"#;
    let quote6 =
        r#"{"seq":6,"message":"Quotes","symbol":"MSFT","data":{"time":"1970-01-01T00:00:00Z","price":6}}"#;
    assert!(lines.wait_for(&format!("{order5}\n")), "{}", lines.received);
    assert!(lines.wait_for(&format!("{quote6}\n")), "{}", lines.received);
    assert!(!lines.received.contains("\"seq\":4,"), "{}", lines.received);
    assert!(events.wait_for("id: 6\nevent: Quotes\n"), "{}", events.received);
    assert!(events.received.contains("id: 4\nevent: Quotes\n"), "{}", events.received);
    assert!(events.received.contains("id: 5\nevent: Orders\n"), "{}", events.received);
    let texts = common::runtime().block_on(async {
        let mut texts = Vec::new();
        while texts.len() < 2 {
            texts.push(socket.next().await.unwrap().unwrap().into_text().unwrap().to_string());
        }
        texts
    });
    assert!(texts[0].starts_with("{\"seq\":4,"), "{texts:?}");
    assert_eq!(texts[1], quote6);

    // Wrong requests
    let refused = |path: &str, status: u16, error: &str| {
        let reply = get(web, path);
        assert_eq!(
            (reply.status.as_u16(), reply.body.as_str()),
            (status, format!("{{\"error\":\"{error}\"}}\n").as_str())
        );
    };
    refused("/stream?messages=Quotes,Trades", 404, "no message Trades here");
    refused("/stream?symbols=AAPL,IBM", 404, "unknown symbol IBM");
    refused("/stream?after=x", 400, "after is the number of a message: x");
    refused("/stream?after=-1", 400, "after is the number of a message: -1");
    refused("/stream?limit=0", 400, "limit is a number of messages: 0");
    refused("/stream?limit=%2B1", 400, "limit is a number of messages: +1");
    refused("/stream/poll?timeout=61", 400, "timeout is seconds, at most 60: 61");
    refused("/stream/poll?timeout=", 400, "timeout is seconds, at most 60: ");
    refused("/stream/poll?messages=Book", 404, "no message Book here");
    let reply = get_with(web, false, "/stream", &[("last-event-id", "z")]);
    assert_eq!(reply.body, "{\"error\":\"after is the number of a message: z\"}\n");

    // Open streams, long polls and WebSockets don't keep the server from stopping: a long poll gets its answer
    let mut waiting = RawStream::open(web, "/stream/poll?after=6&timeout=60", "");
    // Its head comes at once: the body later
    assert!(waiting.wait_for("HTTP/1.1 200 OK\r\n"), "{}", waiting.received);
    assert!(lines.wait_for(&format!("{quote6}\n")));
    let (client, mut stream) = common::runtime().block_on(async {
        let mut client = common::H3Client::connect(h3, None).await.unwrap();
        let uri = format!("https://localhost:{}/stream", h3.port());
        let mut stream = client.sender.send_request(http::Request::get(uri).body(()).unwrap()).await.unwrap();
        stream.finish().await.unwrap();
        assert_eq!(stream.recv_response().await.unwrap().status(), 200);
        (client, stream)
    });
    let streaming_h3 = common::runtime().spawn(async move {
        let _client = client;
        let mut bytes = Vec::new();
        while let Some(chunk) = stream.recv_data().await.map_err(|e| e.to_string())? {
            bytes.extend_from_slice(bytes::Buf::chunk(&chunk));
        }
        Ok::<_, String>(String::from_utf8(bytes).unwrap())
    });
    let start = Instant::now();
    engine.stop().unwrap();
    assert!(start.elapsed() < Duration::from_secs(2), "{:?}", start.elapsed());
    assert!(waiting.wait_for("{\"seq\":6,\"events\":[]}\n"), "{}", waiting.received);
    // The streams end without error: the last chunk of HTTP/1.1
    assert!(lines.wait_for("\r\n0\r\n\r\n"), "{}", lines.received);
    assert!(events.wait_for("\r\n0\r\n\r\n"), "{}", events.received);
    let (_, close) = common::runtime().block_on(socket_messages(&mut socket));
    assert_eq!(close, Some((1001, "the server stops".into())));
    let body = common::runtime().block_on(streaming_h3).unwrap();
    assert_eq!(body, Ok("{\"seq\":6}\n".to_string()));
}

#[test]
fn symbols_without_their_table() {
    let _serial = serial();
    let (mut engine, publisher, web) = engine("messages: ['/Quo.*/']");
    publish(publisher, "/Quotes/MSFT", r#"{"price": 2}"#);
    publish(publisher, "/Quotes", r#"{"price": 3}"#);
    publish(publisher, "/Orders/MSFT", "{}");
    let mut reply = get(web, "/stream/poll?after=0");
    for _ in 0..50 {
        if reply.body.contains("\"seq\":2,") {
            break;
        }
        reply = get(web, "/stream/poll?after=0");
    }
    // The ID of the symbol, none for a message without symbol, and only the names it matches
    let quote1 =
        r#"{"seq":1,"message":"Quotes","symbol":1,"data":{"time":"1970-01-01T00:00:00Z","price":2}}"#;
    let quote2 = r#"{"seq":2,"message":"Quotes","data":{"time":"1970-01-01T00:00:00Z","price":3}}"#;
    assert_eq!(reply.body, format!("{{\"seq\":2,\"events\":[{quote1},{quote2}]}}\n"));
    let reply = get(web, "/stream?symbols=MSFT");
    assert_eq!(reply.body, "{\"error\":\"symbols needs the plugin's symbols\"}\n");
    assert_eq!(get(web, "/stream?messages=Orders").status, 404);
    engine.stop().unwrap();
}

#[test]
fn heartbeats() {
    let _serial = serial();
    let (mut engine, publisher, web) = engine("messages: [Quotes], symbols: main, heartbeat: 100ms");
    let mut lines = RawStream::open(web, "/stream", "");
    let mut events = RawStream::open(web, "/stream", "accept: text/event-stream\r\n");
    assert!(lines.wait_for("{\"seq\":0}\n"), "{}", lines.received);
    let start = Instant::now();
    // Again when nothing else came
    assert!(lines.wait_for("{\"seq\":0}\n\r\nA\r\n{\"seq\":0}\n"), "{}", lines.received);
    assert!(start.elapsed() >= Duration::from_millis(50), "{:?}", start.elapsed());
    assert!(events.wait_for(": 0\n\n\r\n5\r\n: 0\n\n"), "{}", events.received);
    publish(publisher, "/Quotes/AAPL", r#"{"price": 1}"#);
    assert!(lines.wait_for("{\"seq\":1}\n"), "{}", lines.received);
    assert!(events.wait_for(": 1\n\n"), "{}", events.received);
    // Not more often: in 350 ms, at 0, 100, 200 and 300 ms
    let mut quiet = RawStream::open(web, "/stream", "");
    quiet.read_for(Duration::from_millis(350));
    let beats = quiet.received.matches("{\"seq\":1}\n").count();
    assert!((2..=5).contains(&beats), "{}", quiet.received);
    let texts = common::runtime().block_on(async {
        let mut socket = common::web_socket(web, false, "/stream", &[]).await.unwrap().1.unwrap();
        let mut texts = Vec::new();
        let read = async {
            while let Some(Ok(message)) = socket.next().await {
                texts.push(message.into_text().unwrap().to_string());
            }
        };
        let _ = tokio::time::timeout(Duration::from_millis(350), read).await;
        texts
    });
    assert!((2..=5).contains(&texts.len()), "{texts:?}");
    assert!(texts.iter().all(|text| text == "{\"seq\":1}"), "{texts:?}");

    // A client that wants none of the messages that come gets its heartbeats
    let mut other = RawStream::open(web, "/stream?symbols=MSFT", "");
    assert!(other.wait_for("{\"seq\":1}\n"), "{}", other.received);
    let start = Instant::now();
    while start.elapsed() < Duration::from_millis(350) {
        publish(publisher, "/Quotes/AAPL", r#"{"price": 2}"#);
        std::thread::sleep(Duration::from_millis(10));
    }
    other.read_for(Duration::from_millis(50));
    assert!(!other.received.contains("\"message\""), "{}", other.received);
    assert!(other.received.matches("{\"seq\":").count() >= 3, "{}", other.received);
    engine.stop().unwrap();
}

/// A server on the engine's thread knows its names before it listens, and reads the ring when the engine runs
#[test]
fn on_the_engine_thread() {
    let _serial = serial();
    let mut engine = Engine::new(registry());
    let config = config("messages: [Quotes]").replace("    name: web\n    thread: web\n", "    name: web\n");
    engine.configure(&parse_yaml(&config, "a.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    let web = engine.with_node("web", |server: &HttpServer| server.addresses()[0]).unwrap();
    let publisher = engine.with_node("publisher", |server: &HttpServer| server.addresses()[0]).unwrap();
    assert_eq!(get(web, "/stream/poll?messages=Quotes&timeout=0").body, "{\"seq\":0,\"events\":[]}\n");
    publish(publisher, "/Quotes", r#"{"price": 1}"#);
    assert_eq!(get(web, "/stream/poll?timeout=0").body, "{\"seq\":0,\"events\":[]}\n");
    let start = Instant::now();
    while !engine.poll() {
        assert!(start.elapsed() < Duration::from_secs(5));
    }
    assert!(
        get(web, "/stream/poll?after=0&timeout=0").body.starts_with("{\"seq\":1,\"events\":[{\"seq\":1,")
    );
    engine.stop().unwrap();
}

/// On threads that sleep: a POST wakes the thread of the MsgPublisher, whose interval is 10 s, and the message the
/// thread of the MsgSubscriber, through its ring. Idle, the threads don't wake, also with an interval of 1 ms.
#[test]
fn a_request_and_a_message_wake_threads_that_sleep() {
    let _serial = serial();
    let mut engine = Engine::new(registry());
    let threads = "threads: [{ name: publisher, interval: 10s }, { name: web, interval: 1ms }]";
    let config = format!("{threads}\n{}", config("messages: [Quotes]"));
    engine.configure(&parse_yaml(&config, "a.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    let web = engine.with_node("web", |server: &HttpServer| server.addresses()[0]).unwrap();
    let publisher = engine.with_node("publisher", |server: &HttpServer| server.addresses()[0]).unwrap();
    let slept = |engine: &Engine| ["publisher", "web"].map(|thread| engine.sleeps(thread).unwrap().slept);
    let start = Instant::now();
    while !["publisher", "web"].iter().all(|thread| engine.sleeps(thread).unwrap().asleep) {
        assert!(start.elapsed() < Duration::from_secs(5), "the threads never slept");
        std::thread::sleep(Duration::from_millis(1));
    }
    // The commands of the start rouse them: their next sleep returns at once
    std::thread::sleep(Duration::from_millis(20));
    let before = slept(&engine);
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(slept(&engine), before, "idle");

    let start = Instant::now();
    publish(publisher, "/Quotes", r#"{"price": 1}"#);
    let body = get(web, "/stream/poll?after=0&timeout=5").body;
    assert!(body.starts_with("{\"seq\":1,\"events\":[{\"seq\":1,"), "{body}");
    assert!(start.elapsed() < Duration::from_secs(2), "{:?}", start.elapsed());
    engine.stop().unwrap();
}

/// The messages of a WebSocket's client are ignored, up to 4096 bytes; a stream keeps its connection busy. The idle
/// timeout is 500 ms: a connection without a request for 100 ms was closed on a slow CI runner before its first one.
#[test]
fn clients_and_their_connections() {
    use bytes::Bytes;
    use futures_util::SinkExt;
    use http_body_util::Full;

    let _serial = serial();
    let mut engine = Engine::new(registry());
    let config = config("messages: [Quotes], heartbeat: 100ms")
        .replace("threads: 2", "threads: 2\n      idleTimeout: 500ms");
    let past_idle = Duration::from_millis(700);
    engine.configure(&parse_yaml(&config, "a.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    let web = engine.with_node("web", |server: &HttpServer| server.addresses()[0]).unwrap();
    common::runtime().block_on(async {
        let mut socket = common::web_socket(web, false, "/stream", &[]).await.unwrap().1.unwrap();
        assert_eq!(socket.next().await.unwrap().unwrap().into_text().unwrap().as_str(), "{\"seq\":0}");
        socket.send(Message::text("x".repeat(4096))).await.unwrap();
        // The heartbeats, past the idle timeout
        let start = Instant::now();
        while start.elapsed() < past_idle {
            assert_eq!(socket.next().await.unwrap().unwrap().into_text().unwrap().as_str(), "{\"seq\":0}");
        }
        socket.send(Message::text("x".repeat(4097))).await.unwrap();
        let (_, close) = socket_messages(&mut socket).await;
        assert_eq!(close.map(|close| close.0), Some(1009));

        // A connection of HTTP/2 with a stream is not idle: it takes more requests
        let (mut sender, _) = common::connect(web, true, None).await.unwrap();
        let request = |path: &str| http::Request::get(path).body(Full::new(Bytes::new())).unwrap();
        let streaming = sender.send_request(request("/stream")).await.unwrap();
        tokio::time::sleep(past_idle).await;
        let polled = sender.send_request(request("/stream/poll?timeout=0")).await.unwrap();
        assert_eq!(polled.status(), 200);
        drop(streaming);
    });
    engine.stop().unwrap();
}

#[test]
fn too_slow_clients() {
    let _serial = serial();
    let (mut engine, publisher, web) = engine("messages: [Quotes, Book], maxClientBuffer: 300");
    for price in 1..=6 {
        publish(publisher, "/Quotes", &format!(r#"{{"price": {price}}}"#));
    }
    let mut reply = get(web, "/stream/poll?after=0");
    for _ in 0..50 {
        if reply.body.contains("\"seq\":6,") {
            break;
        }
        reply = get(web, "/stream/poll?after=0");
    }
    // What a client missed is more than it may have waiting: disconnected at once
    let missed = RawStream::open(web, "/stream?after=0", "");
    let mut missed = missed;
    assert!(missed.closed(), "{}", missed.received);
    assert!(missed.received.starts_with("HTTP/1.1 200 OK\r\n"), "{}", missed.received);
    assert!(!missed.received.contains("\r\n0\r\n\r\n"), "{}", missed.received);
    // Less is sent
    let mut few = RawStream::open(web, "/stream?after=3", "");
    assert!(few.wait_for("\"seq\":6,"), "{}", few.received);
    let (_, close) = common::runtime().block_on(async {
        let mut socket = common::web_socket(web, false, "/stream?after=0", &[]).await.unwrap().1.unwrap();
        socket_messages(&mut socket).await
    });
    assert_eq!(close, Some((1008, "too slow".into())));

    // A message larger than what a client may have waiting
    let mut lines = RawStream::open(web, "/stream", "");
    let mut quotes = RawStream::open(web, "/stream?messages=Quotes", "");
    assert!(lines.wait_for("{\"seq\":6}\n"));
    assert!(quotes.wait_for("{\"seq\":6}\n"));
    let mut socket = common::runtime().block_on(async {
        let mut socket = common::web_socket(web, true, "/stream", &[]).await.unwrap().1.unwrap();
        socket.next().await.unwrap().unwrap();
        socket
    });
    let level = r#"{"price": 100, "qty": 1}"#;
    let book = format!(r#"{{"instrument_id": 1, "levels": [{}]}}"#, [level; 40].join(","));
    publish(publisher, "/Book", &book);
    publish(publisher, "/Quotes", r#"{"price": 8}"#);
    assert!(lines.closed(), "{}", lines.received);
    assert!(!lines.received.contains("\"seq\":7,"), "{}", lines.received);
    assert!(!lines.received.contains("\r\n0\r\n\r\n"), "{}", lines.received);
    let (messages, close) = common::runtime().block_on(socket_messages(&mut socket));
    assert_eq!(messages, Vec::<String>::new());
    assert_eq!(close, Some((1008, "too slow".into())));
    // A client that doesn't want it gets the next ones
    assert!(quotes.wait_for("\"seq\":8,"), "{}", quotes.received);
    engine.stop().unwrap();
}

#[test]
fn config_errors() {
    let _serial = serial();
    let check = |keys: &str, expected: &str| {
        let found = error(&config(keys));
        assert!(found.contains(expected), "{keys}: {found}");
    };
    check("symbols: main", "MsgSubscriber needs messages: the names it sends, or regular expressions");
    check("messages: [Quotes], size: 3", "unknown key size in a plugin MsgSubscriber");
    check("messages: [Quotes], symbols: nope", "nope");
    check("messages: [Quotes], capacity: 1", "capacity: from 2 to 2^31 messages");
    check("messages: [Quotes], capacity: 4294967296", "capacity: from 2 to 2^31 messages");
    check("messages: [Quotes], capacity: x", "x");
    check("messages: [Quotes], history: 10000001", "history: at most 10000000 messages");
    check("messages: [Quotes], heartbeat: 0s", "heartbeat must be more than 0");
    check("messages: [Quotes], heartbeat: soon", "heartbeat: ");
    check("messages: [Quotes], maxClientBuffer: 0", "maxClientBuffer must be more than 0");
    check("messages: [Trades]", "Trades");
    // The thread of the server publishes what it reads: it would wait for itself
    let same = config("messages: [Quotes]").replace("thread: publisher", "thread: web");
    let found = error(&same);
    assert!(found.contains("web") && found.contains("Quotes"), "{found}");
}
