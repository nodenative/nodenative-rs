//! TLS on TcpPublisher and TcpSubscriber: the cases of `TcpTls`, `TcpTlsSilentClient` and `TcpTlsRefused` of the C++
//! nodenative, with certificates made when the tests run

use std::cell::Cell;
use std::io::Write;
use std::net::TcpStream;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use nodenative::config::parse_yaml;
use nodenative::net::{TcpPublisher, TcpSubscriber, add_nodes};
use nodenative::{
    Engine, NoSymbol, Node, NodeContext, NodeResult, Publisher, Record, Registry, SymbolId, message,
};
use serde::Deserialize;

mod common;
use common::certificates;

#[message("md.Quote", version = 1)]
struct QuoteMsg {
    seq: u64,
}

/// The tests share GO, and ports
static SERIAL: Mutex<()> = Mutex::new(());
/// The feeds publish once it is set
static GO: AtomicBool = AtomicBool::new(false);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FeedParams {
    count: u64,
}

/// Publishes quotes 1..=count, once GO is set
struct FeedNode {
    count: u64,
    sent: Cell<u64>,
    quotes: Publisher<QuoteMsg, NoSymbol>,
}

impl Node for FeedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.poll(Self::poll);
        let FeedParams { count } = ctx.params()?;
        Ok(Self { count, sent: Cell::new(0), quotes: ctx.publisher::<_, NoSymbol>("Quotes", &[])? })
    }
}

impl FeedNode {
    fn poll(&self) -> bool {
        if !GO.load(Ordering::Acquire) || self.sent.get() == self.count {
            return false;
        }
        let seq = self.sent.get() + 1;
        self.sent.set(seq);
        self.quotes.publish(SymbolId(seq % 5), &QuoteMsg { seq }).unwrap();
        true
    }
}

/// Counts the quotes in order
#[derive(Default)]
struct TallyNode {
    quotes: Cell<u64>,
    wrong: Cell<u64>,
}

impl Node for TallyNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe::<_, NoSymbol>("Quotes", |node: &Self, symbol, quote: &QuoteMsg| {
            let seq = node.quotes.get() + 1;
            node.quotes.set(seq);
            if quote.seq != seq || symbol != SymbolId(seq % 5) {
                node.wrong.set(node.wrong.get() + 1);
            }
        })?;
        Ok(Self::default())
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry.add_message::<QuoteMsg>().unwrap();
    registry.add_node::<FeedNode>("Feed").unwrap().add_node::<TallyNode>("Tally").unwrap();
    add_nodes(&mut registry).unwrap();
    registry
}

/// An engine of a config, in the folder of the certificates: its relative paths are there
fn engine(config: &str) -> Result<Engine, String> {
    let mut engine = Engine::new(registry());
    let file = certificates().join("a.yaml");
    engine.configure(&parse_yaml(config, &file.to_string_lossy()).unwrap()).map_err(|e| e.to_string())?;
    engine.start().map_err(|e| e.to_string())?;
    Ok(engine)
}

/// `config`, whose thread `thread` sleeps 10 s at a time: only its sockets, its timers and commands wake it in time.
/// A test that looks whether a timer woke it doesn't call `with_node` before: a command runs before the turn it wakes.
fn slow(thread: &str, config: String) -> String {
    format!("threads: [{{ name: {thread}, interval: 10s }}]\n{config}")
}

/// Waits until `done` is true, at most 20 s
fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "waited 20 s for {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn publisher<R: Send + 'static>(engine: &mut Engine, get: fn(&TcpPublisher) -> R) -> R {
    engine.with_node("out", get).unwrap()
}

fn subscriber<R: Send + 'static>(engine: &mut Engine, get: fn(&TcpSubscriber) -> R) -> R {
    engine.with_node("in", get).unwrap()
}

/// A feed of `count` quotes, and a TcpPublisher of them with `params`, on 127.0.0.1
fn publishing(count: u64, params: &str) -> String {
    publishing_on("127.0.0.1", count, params)
}

/// The same on `host`: `localhost` is ::1 first on some hosts, 127.0.0.1 on others, and a subscriber connects to the
/// first address of its host
fn publishing_on(host: &str, count: u64, params: &str) -> String {
    format!(
        "
nodes:
  - {{ type: Feed, name: feed, thread: feed, params: {{ count: {count} }} }}
  - {{ type: TcpPublisher, name: out, thread: out, params: {{ listen: '{host}:0', messages: [Quotes]{params} }} }}
"
    )
}

/// A TcpSubscriber to `host:port` with `params`, connecting again every 10 ms, and a tally on its thread
fn subscribing(host: &str, port: u16, params: &str) -> String {
    format!(
        "
nodes:
  - {{ type: TcpSubscriber, name: in, thread: net, params: {{ connect: '{host}:{port}', reconnect: 10ms, messages: \
         {{ Quotes: md.Quote }}{params} }} }}
  - {{ type: Tally, name: tally, thread: net }}
"
    )
}

/// The publisher's params of a case
const SERVER: &str = ", tls: { cert: cert.pem, key: key.pem }";
const CLIENTS_ONLY: &str = ", tls: { cert: cert.pem, key: key.pem, clientCa: client-ca.pem }";

/// Messages through TLS: with a server certificate, with client certificates, and with the name to check
#[test]
fn messages_through_tls() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let cases = [
        ("server certificate", SERVER, "127.0.0.1", ", tls: { ca: ca.pem }"),
        (
            "client certificates",
            CLIENTS_ONLY,
            "127.0.0.1",
            ", tls: { ca: ca.pem, cert: client-cert.pem, key: client-key.pem }",
        ),
        ("server name", SERVER, "127.0.0.1", ", tls: { ca: ca.pem, serverName: localhost }"),
        ("host of connect", SERVER, "localhost", ", tls: { ca: ca.pem }"),
    ];
    for (case, server, host, client) in cases {
        GO.store(false, Ordering::Release);
        let mut a = engine(&publishing_on(host, 10_000, server)).unwrap();
        let port = publisher(&mut a, |node| node.port());
        let mut b = engine(&subscribing(host, port, client)).unwrap();
        wait_for(case, || {
            subscriber(&mut b, |node| node.connected()) && publisher(&mut a, |node| node.clients()) == 1
        });
        GO.store(true, Ordering::Release);
        let tally = |b: &mut Engine| {
            b.with_node("tally", |node: &TallyNode| (node.quotes.get(), node.wrong.get())).unwrap()
        };
        wait_for(case, || tally(&mut b).0 == 10_000);
        assert_eq!(tally(&mut b), (10_000, 0), "{case}");
        assert_eq!(subscriber(&mut b, |node| (node.received(), node.connections())), (10_000, 1), "{case}");
        assert_eq!(publisher(&mut a, |node| (node.refused_clients(), node.to_string())).0, 0, "{case}");
        assert!(publisher(&mut a, |node| node.to_string()).ends_with("; TLS"), "{case}");
        b.stop().unwrap();
        a.stop().unwrap();
    }
}

/// The sockets wake the threads through the handshake too, whose interval is 10 s: with client certificates, the
/// subscriber is connected within a second, gets the messages within another, and the threads sleep meanwhile. The
/// test looks after each second, without waking the threads before: a command runs before the turn it wakes.
#[test]
fn the_sockets_wake_the_threads() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    GO.store(false, Ordering::Release);
    let mut a = engine(&slow("out", publishing(1000, CLIENTS_ONLY))).unwrap();
    let port = publisher(&mut a, |node| node.port());
    let client = ", tls: { ca: ca.pem, cert: client-cert.pem, key: client-key.pem }";
    let mut b = engine(&slow("net", subscribing("127.0.0.1", port, client))).unwrap();
    std::thread::sleep(Duration::from_secs(1));
    let slept = |engine: &Engine, thread| engine.sleeps(thread).unwrap().slept;
    let before = (slept(&a, "out"), slept(&b, "net"));
    std::thread::sleep(Duration::from_millis(500));
    assert!(slept(&a, "out") - before.0 < 10, "the publisher sleeps: {}", slept(&a, "out") - before.0);
    assert!(slept(&b, "net") - before.1 < 10, "the subscriber sleeps: {}", slept(&b, "net") - before.1);
    assert!(
        subscriber(&mut b, |node| node.connected()),
        "the handshake went on as its sockets woke the threads"
    );
    GO.store(true, Ordering::Release);
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(b.with_node("tally", |node: &TallyNode| node.quotes.get()).unwrap(), 1000);
    b.stop().unwrap();
    a.stop().unwrap();
}

/// Handshakes that fail: the subscriber never counts a connection, receives nothing, and tries again; the publisher
/// counts the refusals
#[test]
fn refused_handshakes() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let cases = [
        ("no client certificate", CLIENTS_ONLY, ", tls: { ca: ca.pem }", true),
        (
            "untrusted client certificate",
            CLIENTS_ONLY,
            ", tls: { ca: ca.pem, cert: untrusted-cert.pem, key: untrusted-key.pem }",
            true,
        ),
        (
            "expired client certificate",
            CLIENTS_ONLY,
            ", tls: { ca: ca.pem, cert: expired-client-cert.pem, key: expired-client-key.pem }",
            true,
        ),
        (
            "expired server certificate",
            ", tls: { cert: expired-cert.pem, key: expired-key.pem }",
            ", tls: { ca: ca.pem }",
            true,
        ),
        (
            "server certificate not valid yet",
            ", tls: { cert: future-cert.pem, key: future-key.pem }",
            ", tls: { ca: ca.pem }",
            true,
        ),
        ("untrusted server certificate", SERVER, ", tls: { ca: client-ca.pem }", true),
        ("another server name", SERVER, ", tls: { ca: ca.pem, serverName: other.example }", true),
        (
            "a host of connect that the certificate doesn't name",
            ", tls: { cert: named-cert.pem, key: named-key.pem }",
            ", tls: { ca: ca.pem }",
            true,
        ),
        ("a publisher without TLS", "", ", tls: { ca: ca.pem }", false),
    ];
    for (case, server, client, counted) in cases {
        GO.store(true, Ordering::Release);
        let mut a = engine(&publishing(1, server)).unwrap();
        let port = publisher(&mut a, |node| node.port());
        let mut b = engine(&subscribing("127.0.0.1", port, client)).unwrap();
        if counted {
            wait_for(case, || publisher(&mut a, |node| node.refused_clients()) >= 2); // refused, and again
        } else {
            std::thread::sleep(Duration::from_millis(300));
        }
        assert_eq!(publisher(&mut a, |node| node.sent()), 1, "{case}");
        std::thread::sleep(Duration::from_millis(100));
        let got = subscriber(&mut b, |node| (node.connected(), node.connections(), node.received()));
        assert_eq!(got, (false, 0, 0), "{case}");
        b.stop().unwrap();
        a.stop().unwrap();
    }
}

/// A client that doesn't speak TLS: refused at once if it sends something else, after `handshakeTimeout` if it sends
/// nothing. Until then, the messages wait for it within `maxClientBuffer`.
#[test]
fn a_client_without_tls() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    GO.store(false, Ordering::Release);
    let params = format!("{SERVER}, handshakeTimeout: 300ms, maxClientBuffer: 2000");
    let mut a = engine(&publishing(100, &params)).unwrap();
    let port = publisher(&mut a, |node| node.port());
    let mut talker = TcpStream::connect(("127.0.0.1", port)).unwrap();
    talker.write_all(b"GET / HTTP/1.1\r\n\r\n").unwrap();
    wait_for("the refusal", || publisher(&mut a, |node| node.refused_clients()) == 1);
    drop(talker);

    let silent = TcpStream::connect(("127.0.0.1", port)).unwrap();
    wait_for("the connection", || publisher(&mut a, |node| node.clients()) == 1);
    let started = Instant::now();
    wait_for("no handshake in 300ms", || {
        publisher(&mut a, |node| (node.refused_clients(), node.clients())) == (2, 0)
    });
    assert!(started.elapsed() >= Duration::from_millis(250), "{:?}", started.elapsed());
    drop(silent);
    a.stop().unwrap();

    // The messages that wait for the handshake count in maxClientBuffer
    let params = format!("{SERVER}, handshakeTimeout: 1m, maxClientBuffer: 2000");
    let mut a = engine(&publishing(100, &params)).unwrap();
    let port = publisher(&mut a, |node| node.port());
    let quiet = TcpStream::connect(("127.0.0.1", port)).unwrap();
    wait_for("the connection", || publisher(&mut a, |node| node.clients()) == 1);
    GO.store(true, Ordering::Release);
    wait_for("the slow client", || publisher(&mut a, |node| (node.slow_clients(), node.clients())) == (1, 0));
    assert_eq!(publisher(&mut a, |node| node.refused_clients()), 0);
    drop(quiet);
}

/// The end of `handshakeTimeout` wakes the publisher's thread, which sleeps 10 s at a time
#[test]
fn the_handshake_timeout_wakes_the_publisher() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    GO.store(false, Ordering::Release);
    let params = format!("{SERVER}, handshakeTimeout: 100ms");
    let mut a = engine(&slow("out", publishing(1, &params))).unwrap();
    let port = publisher(&mut a, |node| node.port());
    let _silent = TcpStream::connect(("127.0.0.1", port)).unwrap();
    std::thread::sleep(Duration::from_millis(600));
    assert_eq!(publisher(&mut a, |node| (node.refused_clients(), node.clients())), (1, 0));
    a.stop().unwrap();
}

/// A publisher whose TLS doesn't agree on the protocol (ALPN): the subscriber refuses it before it handles a frame,
/// though they are right
#[test]
fn a_publisher_of_another_protocol() {
    use std::sync::Arc;

    use nodenative::net::wire;
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};

    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let folder = certificates();
    let chain =
        CertificateDer::pem_file_iter(folder.join("cert.pem")).unwrap().collect::<Result<_, _>>().unwrap();
    let key = PrivateKeyDer::from_pem_file(folder.join("key.pem")).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .unwrap(); // no ALPN
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let done = Arc::new(AtomicBool::new(false));
    let server = {
        let done = done.clone();
        std::thread::spawn(move || {
            listener.set_nonblocking(true).unwrap();
            let mut handshakes = 0;
            while !done.load(Ordering::Acquire) {
                let Ok((stream, _)) = listener.accept() else {
                    std::thread::sleep(Duration::from_millis(1));
                    continue;
                };
                stream.set_nonblocking(false).unwrap();
                let connection = rustls::ServerConnection::new(Arc::new(config.clone())).unwrap();
                let mut tls = rustls::StreamOwned::new(connection, stream);
                let mut hello = Vec::new();
                wire::append_hello(&mut hello, 1, "other", 0, None);
                wire::append_name(&mut hello, 0, "Quotes", QuoteMsg::INFO);
                wire::append_message(&mut hello, 1, 0, 1, bytemuck::bytes_of(&QuoteMsg { seq: 1 }), 0);
                if tls.write_all(&hello).and_then(|()| tls.flush()).is_ok() {
                    handshakes += 1;
                }
            }
            handshakes
        })
    };
    let mut b = engine(&subscribing("127.0.0.1", port, ", tls: { ca: ca.pem }")).unwrap();
    std::thread::sleep(Duration::from_millis(300));
    let got = subscriber(&mut b, |node| (node.connected(), node.connections(), node.received()));
    b.stop().unwrap();
    done.store(true, Ordering::Release);
    assert!(server.join().unwrap() >= 2, "handshakes made, and the frames sent");
    assert_eq!(got, (false, 0, 0));
}

/// The column of `text` in line `line` of `config`, from 1
fn column(config: &str, line: usize, text: &str) -> usize {
    config.lines().nth(line - 1).unwrap().find(text).unwrap() + 1
}

#[test]
fn config_errors() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // Paths without the folder of the certificates, where the config is
    let folder = format!("{}{}", certificates().display(), std::path::MAIN_SEPARATOR);
    let error = |config: &str| engine(config).expect_err("an error").replace(&folder, "");
    let at = |config: &str, text: &str| {
        let line = config.lines().position(|line| line.contains("TcpPublisher")).unwrap() + 1;
        format!("node out, new: a.yaml:{line}:{}: ", column(config, line, text))
    };

    let cert_only = publishing(1, ", tls: { cert: cert.pem }");
    assert_eq!(error(&cert_only), format!("{}tls needs cert and key", at(&cert_only, "{ cert")));
    let ca = publishing(1, ", tls: { cert: cert.pem, key: key.pem, ca: ca.pem }");
    assert_eq!(error(&ca), format!("{}unknown key ca in tls: cert, key, clientCa", at(&ca, "ca.pem")));
    let yes = publishing(1, ", tls: true");
    assert_eq!(error(&yes), format!("{}tls of a publisher: {{cert, key, clientCa}}", at(&yes, "true")));
    let missing = publishing(1, ", tls: { cert: missing.pem, key: key.pem }");
    assert!(
        error(&missing).starts_with(&format!("{}missing.pem: ", at(&missing, "missing.pem"))),
        "{}",
        error(&missing)
    );
    let not_a_key = publishing(1, ", tls: { cert: cert.pem, key: cert.pem }");
    assert!(
        error(&not_a_key).starts_with(&format!("{}cert.pem: ", at(&not_a_key, "cert.pem }"))),
        "{}",
        error(&not_a_key)
    );
    let mismatch = publishing(1, ", tls: { cert: cert.pem, key: client-key.pem }");
    assert!(
        error(&mismatch).starts_with(&format!("{}cert and key: ", at(&mismatch, "cert.pem"))),
        "{}",
        error(&mismatch)
    );

    let subscriber_error = |params: &str| {
        let config = subscribing("127.0.0.1", 9, params);
        (config.lines().nth(2).unwrap().to_string(), error(&config))
    };
    let (line, text) = subscriber_error(", tls: yes");
    assert_eq!(
        text,
        format!(
            "node in, new: a.yaml:3:{}: tls of a subscriber: true, or {{ca, cert, key, serverName}}",
            line.find("yes").unwrap() + 1
        )
    );
    let (line, text) = subscriber_error(", tls: { cert: client-cert.pem }");
    assert_eq!(
        text,
        format!(
            "node in, new: a.yaml:3:{}: tls needs both cert and key, or neither",
            line.find("{ cert").unwrap() + 1
        )
    );
    let (line, text) = subscriber_error(", tls: { ca: missing.pem }");
    let place = format!("node in, new: a.yaml:3:{}: missing.pem: ", line.find("missing").unwrap() + 1);
    assert!(text.starts_with(&place), "{text}");
    let (line, text) = subscriber_error(", tls: { ca: ca.pem, serverName: 'not a name' }");
    assert_eq!(
        text,
        format!(
            "node in, new: a.yaml:3:{}: tls: not a name is neither a host name nor an IP address",
            line.find("{ ca").unwrap() + 1
        )
    );
    let (line, text) = subscriber_error(", tls: { ca: ca.pem, capath: x }");
    assert_eq!(
        text,
        format!(
            "node in, new: a.yaml:3:{}: unknown key capath in tls: ca, cert, key, serverName",
            line.find("x }").unwrap() + 1
        )
    );
}
