//! UdpPublisher and UdpSubscriber with QUIC: two engines in one process, with certificates made when the tests run.
//! The cases of `Quic`, `QuicRefused`, `QuicReconnects`, `QuicAcknowledgesInBatches`, `QuicLargeMessages`,
//! `QuicLossShownAtOnce`, `QuicAnnouncementInSlices` and `QuicRecovery` of the C++ nodenative. A QUIC peer of the
//! tests' own does what the nodes never do: a publisher that ends a recovery early, a subscriber that gives one up.

use std::cell::{Cell, RefCell};
use std::net::{SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use nodenative::config::parse_yaml;
use nodenative::net::{UdpPublisher, UdpSubscriber, add_nodes, wire};
use nodenative::{
    Engine, Flex, MainSymbol, Node, NodeContext, NodeResult, Publisher, Record, Registry, SymbolId, element,
    message,
};
use quinn_proto::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use quinn_proto::{
    ClientConfig, Connection, ConnectionHandle, DatagramEvent, Dir, Endpoint, EndpointConfig, Event,
    ReadError, ServerConfig, StreamEvent, StreamId, VarInt,
};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use serde::Deserialize;

mod common;
use common::certificates;
mod lossy;
use lossy::Lossy;

#[message("md.Quote", version = 1)]
struct QuoteMsg {
    seq: u64,
}

#[element]
struct Level {
    price: i64,
}

#[message("md.Book", version = 1, arrays(levels: Level))]
struct BookMsg {
    seq: u64,
}

/// The tests share TO_SEND, HOLD, and ports
static SERIAL: Mutex<()> = Mutex::new(());
/// The feed publishes quotes up to this one
static TO_SEND: AtomicU64 = AtomicU64::new(0);
/// The recorder waits in its next quote while it is set: its thread reads nothing
static HOLD: AtomicBool = AtomicBool::new(false);
/// The recorder waits
static HOLDING: AtomicBool = AtomicBool::new(false);
/// Sets HOLD until dropped: a test that fails while the recorder waits doesn't wait for it forever
struct Hold;

impl Hold {
    fn new() -> Self {
        HOLD.store(true, Ordering::Release);
        Self
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        HOLD.store(false, Ordering::Release);
    }
}

/// The feed's quotes are for this symbol, rather than `seq % symbols`; none for `u64::MAX`
static SYMBOL: AtomicU64 = AtomicU64::new(u64::MAX);

/// The publisher's quic, of the certificate of localhost and 127.0.0.1
const SERVER: &str = "{ cert: cert.pem, key: key.pem }";
/// The subscriber's quic, of the authority of the publisher's certificate
const CLIENT: &str = "{ ca: ca.pem }";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FeedParams {
    /// Of the books, every tenth quote; none for 0
    #[serde(default)]
    levels: u32,
    /// Symbols S0, S1... of the table `main`
    #[serde(default = "five")]
    symbols: u64,
}

fn five() -> u64 {
    5
}

/// Publishes quotes up to TO_SEND: quote `seq` for symbol `S{seq % symbols}`, or `S{SYMBOL}`; and with every tenth a
/// book of `levels` levels, priced 0, 1, 2...
struct FeedNode {
    levels: u32,
    symbols: Vec<SymbolId>,
    sent: Cell<u64>,
    quotes: Publisher<QuoteMsg>,
    books: Publisher<Flex<BookMsg>>,
    book: RefCell<Box<Flex<BookMsg>>>,
}

impl Node for FeedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let FeedParams { levels, symbols } = ctx.params()?;
        let table = ctx.symbol_table::<MainSymbol>()?;
        let symbols = (0..symbols)
            .map(|k| table.get_index(&MainSymbol::new(&format!("S{k}")).unwrap()))
            .collect::<Result<_, _>>()?;
        ctx.poll(Self::poll);
        Ok(Self {
            levels,
            symbols,
            sent: Cell::new(0),
            quotes: ctx.publisher::<_, MainSymbol>("Quotes", &[])?,
            books: ctx.publisher::<_, MainSymbol>("Books", &[levels.max(1)])?,
            book: RefCell::new(BookMsg::boxed(levels.max(1))),
        })
    }
}

impl FeedNode {
    fn poll(&self) -> bool {
        if self.sent.get() >= TO_SEND.load(Ordering::Acquire) {
            return false;
        }
        let seq = self.sent.get() + 1;
        self.sent.set(seq);
        let at = match SYMBOL.load(Ordering::Acquire) {
            u64::MAX => seq % self.symbols.len() as u64,
            at => at,
        };
        let symbol = self.symbols[at as usize];
        self.quotes.publish(symbol, &QuoteMsg { seq }).unwrap();
        if self.levels != 0 && seq.is_multiple_of(10) {
            let mut book = self.book.borrow_mut();
            book.clear();
            book.seq = seq;
            for price in 0..self.levels {
                book.array_mut(BookMsg::LEVELS).push(Level { price: i64::from(price) }).unwrap();
            }
            self.books.publish(symbol, &book).unwrap();
        }
        true
    }
}

/// Keeps the quotes and books it gets; waits in a quote while HOLD is set
#[derive(Default)]
struct RecorderNode {
    /// seq, symbol
    quotes: RefCell<Vec<(u64, SymbolId)>>,
    /// seq, and whether its levels were priced 0, 1, 2...
    books: RefCell<Vec<(u64, usize, bool)>>,
}

impl Node for RecorderNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe::<_, MainSymbol>("Quotes", |node: &Self, symbol, quote: &QuoteMsg| {
            while HOLD.load(Ordering::Acquire) {
                HOLDING.store(true, Ordering::Release);
                std::thread::sleep(Duration::from_millis(1));
            }
            HOLDING.store(false, Ordering::Release);
            node.quotes.borrow_mut().push((quote.seq, symbol));
        })?;
        ctx.subscribe::<_, MainSymbol>("Books", |node: &Self, _, book: &Flex<BookMsg>| {
            let levels = book.array(BookMsg::LEVELS);
            let right = levels.iter().enumerate().all(|(at, level)| level.price == at as i64);
            node.books.borrow_mut().push((book.seq, levels.len(), right));
        })?;
        Ok(Self::default())
    }
}

/// The flood sends a packet that isn't QUIC to this port of 127.0.0.1 at each turn of its thread; none while 0
static FLOOD_TO: AtomicU16 = AtomicU16::new(0);

/// On the thread of a subscriber: a packet at each of its steps, which it drops. Never more than it reads, also when the
/// machine is slow (ThreadSanitizer): a full socket would drop the publisher's packets too.
struct FloodNode {
    socket: UdpSocket,
    /// Gets a packet after each one to the subscriber: once it is there, so is the subscriber's
    probe: UdpSocket,
}

impl Node for FloodNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.poll(Self::poll);
        let probe = UdpSocket::bind("127.0.0.1:0")?;
        probe.set_nonblocking(true)?;
        Ok(Self { socket: UdpSocket::bind("127.0.0.1:0")?, probe })
    }
}

impl FloodNode {
    fn poll(&self) -> bool {
        let port = FLOOD_TO.load(Ordering::Acquire);
        if port == 0 {
            return false;
        }
        let _ = self.socket.send_to(&[0], SocketAddr::from(([127, 0, 0, 1], port)));
        // The loopback of macOS delivers later, in order: the probe's packet comes after the subscriber's
        let _ = self.socket.send_to(&[0], self.probe.local_addr().unwrap());
        let deadline = Instant::now() + Duration::from_millis(100);
        while self.probe.recv(&mut [0]).is_err() && Instant::now() < deadline {}
        true
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry.add_message::<QuoteMsg>().unwrap().add_message::<Flex<BookMsg>>().unwrap();
    registry.add_node::<FeedNode>("Feed").unwrap().add_node::<RecorderNode>("Recorder").unwrap();
    registry.add_node::<FloodNode>("Flood").unwrap();
    add_nodes(&mut registry).unwrap();
    registry
}

/// An engine of a config, in the folder of the certificates: its relative paths are there
fn try_engine(config: &str) -> Result<Engine, String> {
    let mut engine = Engine::new(registry());
    let file = certificates().join("a.yaml");
    engine.configure(&parse_yaml(config, &file.to_string_lossy()).unwrap()).map_err(|e| e.to_string())?;
    engine.start().map_err(|e| e.to_string())?;
    Ok(engine)
}

fn engine(config: &str) -> Engine {
    try_engine(config).unwrap()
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

fn publisher<R: Send + 'static>(engine: &mut Engine, get: fn(&UdpPublisher) -> R) -> R {
    engine.with_node("out", get).unwrap()
}

fn subscriber<R: Send + 'static>(engine: &mut Engine, get: fn(&UdpSubscriber) -> R) -> R {
    engine.with_node("in", get).unwrap()
}

/// received, dropped, gaps, invalid datagrams
fn counts(engine: &mut Engine) -> (u64, u64, u64, u64) {
    subscriber(engine, |node| (node.received(), node.dropped(), node.gaps(), node.invalid_datagrams()))
}

/// A publishing engine: a feed, and a UdpPublisher of its quotes and books on `address`, with `quic`
fn publishing(address: &str, feed: &str, quic: &str, params: &str) -> String {
    format!(
        "
symbols: [{{ type: main, capacity: 32768 }}]
nodes:
  - {{ type: Feed, name: feed, thread: feed, params: {{ {feed} }} }}
  - {{ type: UdpPublisher, name: out, thread: out, params: {{ address: '{address}', messages: [Quotes, Books], \
         symbols: main, quic: {quic}{params} }} }}
"
    )
}

/// A subscribing engine: a UdpSubscriber with `quic` to the publisher on `port`, connecting again every 50 ms, and a
/// recorder on its thread
fn subscribing(port: u16, levels: u32, quic: &str, params: &str) -> String {
    format!(
        "
symbols: [{{ type: main, capacity: 32768 }}]
nodes:
  - {{ type: UdpSubscriber, name: in, thread: net, params: {{ address: '127.0.0.1:{port}', messages: {{ Quotes: \
         md.Quote, Books: {{ type: md.Book, capacities: [{levels}] }} }}, symbols: main, quic: {quic}, reconnect: \
         50ms{params} }} }}
  - {{ type: Recorder, name: recorder, thread: net }}
"
    )
}

/// A publisher on a port the system chooses, and a subscriber connected to it
fn pair(
    feed: &str,
    levels: u32,
    (out, out_params): (&str, &str),
    (to, in_params): (&str, &str),
) -> (Engine, Engine) {
    TO_SEND.store(0, Ordering::Release);
    SYMBOL.store(u64::MAX, Ordering::Release);
    let mut a = engine(&publishing("127.0.0.1:0", feed, out, out_params));
    let port = publisher(&mut a, |node| node.port());
    assert_ne!(port, 0);
    let b = engine(&subscribing(port, levels, to, in_params));
    (a, b)
}

/// The subscriber gets the messages published from now on
fn wait_connected(a: &mut Engine, b: &mut Engine) {
    wait_for("the connection", || {
        subscriber(b, |node| node.connected()) && publisher(a, |node| node.clients()) == 1
    });
}

/// The feed publishes up to `last`, then waits until the publisher took them
fn send_up_to(publishing: &mut Engine, last: u64, messages: u64) {
    TO_SEND.store(last, Ordering::Release);
    wait_for("the feed", || publisher(publishing, |node| node.sent()) == messages);
}

fn quotes(engine: &mut Engine) -> Vec<(u64, SymbolId)> {
    engine.with_node("recorder", |node: &RecorderNode| node.quotes.borrow().clone()).unwrap()
}

fn books(engine: &mut Engine) -> Vec<(u64, usize, bool)> {
    engine.with_node("recorder", |node: &RecorderNode| node.books.borrow().clone()).unwrap()
}

/// The messages in DATAGRAM frames, encrypted: the subscriber checks the publisher's certificate, and with clientCa
/// the publisher checks the subscriber's
#[test]
fn messages_over_quic() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let cases = [
        ("server certificate", SERVER, CLIENT, "; QUIC"),
        (
            "client certificates",
            "{ cert: cert.pem, key: key.pem, clientCa: client-ca.pem }",
            "{ ca: ca.pem, cert: client-cert.pem, key: client-key.pem }",
            "; QUIC, subscribers with a certificate",
        ),
    ];
    for (case, out, to, described) in cases {
        let (mut a, mut b) = pair("levels: 3", 4, (out, ""), (to, ""));
        wait_connected(&mut a, &mut b);
        for round in 1..=10 {
            send_up_to(&mut a, 100 * round, 110 * round);
            wait_for("the messages", || counts(&mut b).0 == 110 * round);
        }
        assert_eq!(counts(&mut b), (1100, 0, 0, 0), "{case}");
        let table = b.symbol_table::<MainSymbol>().unwrap();
        let quotes = quotes(&mut b);
        assert_eq!(quotes.len(), 1000);
        for (at, &(seq, symbol)) in quotes.iter().enumerate() {
            assert_eq!(seq, at as u64 + 1, "{case}: in order");
            assert_eq!(table.at(symbol).name(), format!("S{}", seq % 5), "{case}: quote {seq}");
        }
        let expected: Vec<_> = (1..=100).map(|k| (10 * k, 3, true)).collect();
        assert_eq!(books(&mut b), expected, "{case}");
        assert_eq!(subscriber(&mut b, |node| node.connections()), 1, "{case}");
        let (lost, refused, clients) =
            publisher(&mut a, |node| (node.lost_datagrams(), node.refused_clients(), node.clients()));
        assert_eq!((lost, refused, clients), (0, 0, 1), "{case}");
        let text = publisher(&mut a, |node| node.to_string());
        assert!(text.ends_with(described), "{case}: {text}");
        b.stop().unwrap(); // closes the connection: the publisher knows at once, not after its idle timeout
        let stopped = Instant::now();
        wait_for("the publisher to know", || publisher(&mut a, |node| node.clients()) == 0);
        assert!(stopped.elapsed() < Duration::from_secs(1), "{case}: {:?}", stopped.elapsed());
        a.stop().unwrap();
    }
}

/// Both threads sleep 10 s at a time: only the sockets wake them in time, for each packet of the handshake, then for
/// the datagrams. Nothing else may wake them: `with_node` does.
#[test]
fn the_sockets_wake_the_threads() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    SYMBOL.store(u64::MAX, Ordering::Release);
    let mut a = engine(&slow("out", publishing("127.0.0.1:0", "levels: 3", SERVER, "")));
    let port = publisher(&mut a, |node| node.port());
    let mut b = engine(&slow("net", subscribing(port, 4, CLIENT, "")));
    std::thread::sleep(Duration::from_secs(1));
    assert!(subscriber(&mut b, |node| node.connected()), "the handshake woke both threads");
    assert_eq!(publisher(&mut a, |node| node.clients()), 1);
    // Connected and quiet, the threads sleep: a socket watched for what it always is would wake them all the time
    let slept = |engine: &Engine, thread| engine.sleeps(thread).unwrap().slept;
    let before = (slept(&a, "out"), slept(&b, "net"));
    std::thread::sleep(Duration::from_millis(500));
    assert!(slept(&a, "out") - before.0 < 10, "the publisher sleeps: {}", slept(&a, "out") - before.0);
    assert!(slept(&b, "net") - before.1 < 10, "the subscriber sleeps: {}", slept(&b, "net") - before.1);
    send_up_to(&mut a, 100, 110);
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(counts(&mut b), (110, 0, 0, 0), "the datagrams woke the subscriber");
    b.stop().unwrap();
    a.stop().unwrap();
}

/// The timers wake both threads, which sleep 10 s at a time: the subscriber sends its first packets again, and the
/// publisher, which started meanwhile, gets them; then the heartbeats come. After the publisher stops, the subscriber
/// connects again after `reconnect`.
#[test]
fn the_timers_wake_the_threads() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    SYMBOL.store(u64::MAX, Ordering::Release);
    let port = UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port(); // nobody listens there
    let mut b = engine(&slow("net", subscribing(port, 1, CLIENT, "")));
    std::thread::sleep(Duration::from_millis(300));
    let params = ", heartbeat: 20ms, announce: 1h";
    let mut a = engine(&slow("out", publishing(&format!("127.0.0.1:{port}"), "", SERVER, params)));
    // The first packets go again after a second, then two
    std::thread::sleep(Duration::from_millis(2700));
    assert!(subscriber(&mut b, |node| node.connected()), "connected");
    let before = subscriber(&mut b, |node| node.heartbeats());
    std::thread::sleep(Duration::from_millis(300));
    let heartbeats = subscriber(&mut b, |node| node.heartbeats()) - before;
    assert!(heartbeats >= 5, "{heartbeats} heartbeats in 300 ms");
    a.stop().unwrap(); // the subscriber knows at once
    drop(a);
    let mut a = engine(&slow("out", publishing(&format!("127.0.0.1:{port}"), "", SERVER, params)));
    // Its first packets may come before the publisher listens: they go again after a second, then two
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(subscriber(&mut b, |node| (node.connected(), node.connections())), (true, 2));
    b.stop().unwrap();
    a.stop().unwrap();
}

/// A connection without packets for 5 s ends: the timers of QUIC wake both threads, which sleep 10 s at a time.
/// Nothing else wakes them: no heartbeat, no announcement, no next connection.
#[test]
fn an_idle_connection_ends_on_threads_that_sleep() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    SYMBOL.store(u64::MAX, Ordering::Release);
    let quiet = ", heartbeat: 1h, announce: 1h";
    let mut a = engine(&slow("out", publishing("127.0.0.1:0", "", SERVER, quiet)));
    let port = publisher(&mut a, |node| node.port());
    let config = subscribing(port, 1, CLIENT, "").replace("reconnect: 50ms", "reconnect: 1h");
    let mut b = engine(&slow("net", config));
    wait_connected(&mut a, &mut b);
    std::thread::sleep(Duration::from_millis(6500));
    assert_eq!(publisher(&mut a, |node| node.clients()), 0, "the idle timer woke the publisher");
    assert!(!subscriber(&mut b, |node| node.connected()), "the idle timer woke the subscriber");
    b.stop().unwrap();
    a.stop().unwrap();
}

/// Handshakes that fail: the subscriber never counts a connection, receives nothing, and tries again; the publisher
/// counts the refusals
#[test]
fn refused() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let clients_only = "{ cert: cert.pem, key: key.pem, clientCa: client-ca.pem }";
    let cases = [
        ("no client certificate", clients_only, CLIENT),
        (
            "untrusted client certificate",
            clients_only,
            "{ ca: ca.pem, cert: untrusted-cert.pem, key: untrusted-key.pem }",
        ),
        (
            "expired client certificate",
            clients_only,
            "{ ca: ca.pem, cert: expired-client-cert.pem, key: expired-client-key.pem }",
        ),
        ("expired server certificate", "{ cert: expired-cert.pem, key: expired-key.pem }", CLIENT),
        ("server certificate not valid yet", "{ cert: future-cert.pem, key: future-key.pem }", CLIENT),
        ("untrusted server certificate", SERVER, "{ ca: client-ca.pem }"),
        ("another server name", SERVER, "{ ca: ca.pem, serverName: other.example }"),
    ];
    for (case, out, to) in cases {
        let (mut a, mut b) = pair("", 1, (out, ""), (to, ""));
        wait_for(case, || publisher(&mut a, |node| node.refused_clients()) >= 2);
        send_up_to(&mut a, 1, 1);
        std::thread::sleep(Duration::from_millis(100));
        let got = subscriber(&mut b, |node| (node.connected(), node.connections(), node.received()));
        assert_eq!(got, (false, 0, 0), "{case}");
        assert_eq!(publisher(&mut a, |node| node.clients()), 0, "{case}");
        a.stop().unwrap();
        b.stop().unwrap();
    }
}

/// The publisher starts again on the same port: the subscriber connects again, and its sequence starts again
#[test]
fn a_subscriber_connects_again() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (mut a, mut b) = pair("", 1, (SERVER, ""), (CLIENT, ""));
    wait_connected(&mut a, &mut b);
    send_up_to(&mut a, 1, 1);
    wait_for("the quote", || counts(&mut b).0 == 1);
    let port = publisher(&mut a, |node| node.port());
    a.stop().unwrap(); // closes the connection: the subscriber knows at once, not after its idle timeout
    let stopped = Instant::now();
    wait_for("the subscriber to know", || !subscriber(&mut b, |node| node.connected()));
    assert!(stopped.elapsed() < Duration::from_secs(1), "{:?}", stopped.elapsed());
    TO_SEND.store(0, Ordering::Release);
    let mut a = engine(&publishing(&format!("127.0.0.1:{port}"), "", SERVER, ""));
    wait_connected(&mut a, &mut b);
    send_up_to(&mut a, 1, 1);
    wait_for("the quote", || counts(&mut b).0 == 2);
    assert_eq!(subscriber(&mut b, |node| node.connections()), 2);
    assert_eq!(counts(&mut b), (2, 0, 0, 0), "a new session");
    a.stop().unwrap();
    b.stop().unwrap();
}

/// The subscriber acknowledges at most once a millisecond, not each datagram: a system call less on both sides for
/// each message
#[test]
fn acknowledgements_in_batches() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (mut a, mut b) = pair("", 1, (SERVER, ""), (CLIENT, ""));
    wait_connected(&mut a, &mut b);
    send_up_to(&mut a, 1, 1);
    wait_for("the quote", || counts(&mut b).0 == 1);
    let before = subscriber(&mut b, |node| node.packets_sent());
    let start = Instant::now();
    const COUNT: u64 = 500;
    for seq in 2..=COUNT + 1 {
        // One datagram each: the next once this one arrived
        TO_SEND.store(seq, Ordering::Release);
        let deadline = Instant::now() + Duration::from_secs(5);
        while counts(&mut b).0 != seq {
            assert!(Instant::now() < deadline, "quote {seq}");
            std::thread::yield_now();
        }
    }
    let ms = start.elapsed().as_millis() as u64;
    let sent = subscriber(&mut b, |node| node.packets_sent()) - before;
    assert!(sent <= ms * 2 + 10, "{sent} packets for {COUNT} datagrams in {ms} ms");
    assert!(sent < COUNT, "{sent} packets in {ms} ms");
    assert_eq!(counts(&mut b).2, 0);
    a.stop().unwrap();
    b.stop().unwrap();
}

/// A message larger than a datagram goes in Parts, each in a datagram: the subscriber puts them together
#[test]
fn large_messages_in_parts() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // Buffers that hold a book: once the congestion window is open, it goes at once. Windows lost datagrams of it with
    // the buffers of the system.
    let buffers = (", sendBuffer: 1048576", ", receiveBuffer: 1048576");
    let (mut a, mut b) = pair("levels: 16384", 16384, (SERVER, buffers.0), (CLIENT, buffers.1));
    wait_connected(&mut a, &mut b);
    // 10 quotes and a book of 128 KB at a time: what waits for the congestion window stays below 1 MiB
    for round in 1..=10 {
        send_up_to(&mut a, 10 * round, 11 * round);
        wait_for("the messages", || counts(&mut b).0 == 11 * round);
    }
    assert_eq!(counts(&mut b), (110, 0, 0, 0));
    let expected: Vec<_> = (1..=10).map(|k| (10 * k, 16384, true)).collect();
    assert_eq!(books(&mut b), expected);
    assert_eq!(publisher(&mut a, |node| (node.lost_datagrams(), node.send_error())), (0, None));
    a.stop().unwrap();
    b.stop().unwrap();
}

/// A subscriber that reads nothing: what waits for it beyond 1 MiB is dropped, as a full buffer drops UDP datagrams.
/// The heartbeat goes at once, and shows the gap; the Names and Symbols go again at once, as an announcement: those
/// dropped are not missing until the next one.
#[test]
fn a_backlog_is_dropped_and_shown_at_once() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // A symbol for each quote: their Symbol frames are dropped with them. Buffers that hold the announcement that
    // follows: a Symbol frame it loses goes again in 1 h only, and Windows lost some with the system's buffers.
    let out = (SERVER, ", heartbeat: 10s, announce: 1h, sendBuffer: 1048576");
    let (mut a, mut b) = pair("symbols: 32000", 1, out, (CLIENT, ", receiveBuffer: 1048576"));
    wait_connected(&mut a, &mut b);
    send_up_to(&mut a, 1, 1);
    wait_for("the quote", || counts(&mut b).0 == 1);
    let heartbeats = subscriber(&mut b, |node| node.heartbeats());
    let hold = Hold::new();
    send_up_to(&mut a, 2, 2);
    wait_for("the recorder to wait", || HOLDING.load(Ordering::Acquire));
    let mut sent = 2;
    while publisher(&mut a, |node| node.lost_datagrams()) == 0 {
        assert!(sent < 31000, "nothing dropped");
        sent += 1000;
        send_up_to(&mut a, sent, sent);
    }
    drop(hold);
    let released = Instant::now();
    wait_for("the heartbeat", || subscriber(&mut b, |node| node.heartbeats()) > heartbeats);
    assert!(released.elapsed() < Duration::from_secs(2), "the heartbeat waits out its 10 s");
    let (received, dropped, gaps, invalid) = counts(&mut b);
    assert!(received < sent, "{received} of {sent}");
    assert_eq!((dropped, invalid), (0, 0));
    assert!(gaps > 0);
    assert!(subscriber(&mut b, |node| node.connected()), "the connection stays");
    // A symbol of the round before the last, which waited when what waited was dropped: its Symbol frame went again
    let table = b.symbol_table::<MainSymbol>().unwrap();
    let name = MainSymbol::new(&format!("S{}", sent - 1500)).unwrap();
    wait_for("its Symbol frame", || table.find(&name).is_some()); // as the congestion window lets it
    let (before, ..) = counts(&mut b);
    SYMBOL.store(sent - 1500, Ordering::Release);
    send_up_to(&mut a, sent + 5, sent + 5);
    wait_for("the quotes", || {
        let (received, dropped, ..) = counts(&mut b);
        received + dropped == before + 5
    });
    assert_eq!(counts(&mut b).1, 0, "dropped: their Symbol frame was lost");
    a.stop().unwrap();
    b.stop().unwrap();
}

/// Without messages, the heartbeats keep the connection open. A subscriber that sends nothing for 5 s: the publisher
/// closes its connection, and counts it no more. The subscriber sees the same once it reads again, and connects again.
#[test]
fn a_silent_subscriber_times_out() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (mut a, mut b) = pair("", 1, (SERVER, ", announce: 1h"), (CLIENT, "")); // the heartbeats only
    wait_connected(&mut a, &mut b);
    std::thread::sleep(Duration::from_secs(6)); // more than the idle timeout
    let both = subscriber(&mut b, |node| (node.connected(), node.connections()));
    assert_eq!((both, publisher(&mut a, |node| node.clients())), ((true, 1), 1), "open");
    let hold = Hold::new();
    send_up_to(&mut a, 1, 1);
    wait_for("the recorder to wait", || HOLDING.load(Ordering::Acquire));
    let held = Instant::now();
    wait_for("the timeout", || publisher(&mut a, |node| node.clients()) == 0);
    assert!(held.elapsed() >= Duration::from_secs(4), "after 5 s of silence: {:?}", held.elapsed());
    drop(hold);
    wait_for("the next connection", || subscriber(&mut b, |node| node.connections()) == 2);
    wait_connected(&mut a, &mut b);
    assert_eq!(publisher(&mut a, |node| node.refused_clients()), 0);
    a.stop().unwrap();
    b.stop().unwrap();
}

/// The announcement goes in slices, as the congestion window lets them go: the Symbol frames of 20000 symbols, more
/// than 1 MiB, are not dropped
#[test]
fn an_announcement_goes_in_slices() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    const SYMBOLS: u64 = 20000;
    let feed = format!("symbols: {SYMBOLS}");
    let (mut a, mut b) = pair(&feed, 1, (SERVER, ", announce: 300ms"), (CLIENT, ""));
    wait_connected(&mut a, &mut b);
    // Received, or lost on the way (gaps, the heartbeat shows the last ones), or before their Symbol frame (dropped)
    let accounted = |b: &mut Engine| {
        let (received, dropped, gaps, _) = counts(b);
        received + dropped + gaps
    };
    for last in (500..=SYMBOLS).step_by(500) {
        send_up_to(&mut a, last, last); // what the connection takes: nothing waits 1 MiB
        wait_for("the quotes", || accounted(&mut b) == last);
    }
    assert_eq!(publisher(&mut a, |node| node.lost_datagrams()), 0);
    std::thread::sleep(Duration::from_secs(1)); // 3 announcements
    send_up_to(&mut a, SYMBOLS + 10, SYMBOLS + 10);
    wait_for("the last quotes", || accounted(&mut b) == SYMBOLS + 10);
    assert_eq!(publisher(&mut a, |node| node.lost_datagrams()), 0);
    a.stop().unwrap();
    b.stop().unwrap();
}

/// Each subscriber has its own announcements: the Symbol frames that the network lost come again with the next one.
/// Until then, the messages of their symbols are dropped.
#[test]
fn lost_symbols_come_with_the_next_announcement() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    SYMBOL.store(u64::MAX, Ordering::Release);
    let mut a = engine(&publishing("127.0.0.1:0", "symbols: 1000", SERVER, ", announce: 300ms"));
    let network = Lossy::new(publisher(&mut a, |node| node.port()));
    let mut b = engine(&subscribing(network.port(), 1, CLIENT, ""));
    wait_connected(&mut a, &mut b);
    send_up_to(&mut a, 1, 1);
    wait_for("the quote", || counts(&mut b).0 == 1);
    network.lose(true);
    // Quotes 2 to 101, of symbols S2 to S101, with their Symbol frames: the first are lost, those that waited for the
    // congestion window go once the network is back
    send_up_to(&mut a, 101, 101);
    std::thread::sleep(Duration::from_millis(50));
    network.lose(false);
    SYMBOL.store(2, Ordering::Release);
    send_up_to(&mut a, 102, 102);
    // Received, lost (gaps), or dropped: a quote that came without its Symbol frame, which ended a datagram lost
    wait_for("quote 102", || {
        let (received, dropped, gaps, _) = counts(&mut b);
        received + dropped + gaps == 102
    });
    assert_eq!(counts(&mut b).3, 0);
    assert!(quotes(&mut b).iter().all(|&(seq, _)| seq != 102), "quote 102 dropped: S2 is unknown");
    // The next announcement: a sleep of 2 periods was not always enough on the runners of CI
    let table = b.symbol_table::<MainSymbol>().unwrap();
    wait_for("S2 in an announcement", || table.find(&MainSymbol::new("S2").unwrap()).is_some());
    send_up_to(&mut a, 103, 103);
    wait_for("quote 103", || quotes(&mut b).last().is_some_and(|&(seq, _)| seq == 103));
    drop(network);
    a.stop().unwrap();
    b.stop().unwrap();
}

/// A publisher that the network loses: the subscriber knows after 5 s without packets, as the publisher does, and
/// connects again once the network is back. With `snapshot`, it gets the latest values at each connection, also to the
/// same session: what was published between them is lost.
#[test]
fn a_lost_publisher_times_out() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    SYMBOL.store(u64::MAX, Ordering::Release);
    let mut a = engine(&publishing("127.0.0.1:0", "", SERVER, ", recovery: true"));
    let network = Lossy::new(publisher(&mut a, |node| node.port()));
    let mut b = engine(&subscribing(network.port(), 1, CLIENT, ", snapshot: true"));
    wait_connected(&mut a, &mut b);
    wait_for("the first snapshot", || subscriber(&mut b, |node| node.snapshots()) == 1);
    network.lose(true); // the subscriber gets nothing more, and sends nothing
    let lost = Instant::now();
    send_up_to(&mut a, 5, 5); // lost
    wait_for("the subscriber to know", || !subscriber(&mut b, |node| node.connected()));
    assert!(lost.elapsed() >= Duration::from_secs(4), "after 5 s without packets: {:?}", lost.elapsed());
    wait_for("the publisher to know", || publisher(&mut a, |node| node.clients()) == 0);
    network.lose(false);
    wait_for("the next connection", || subscriber(&mut b, |node| node.connections()) == 2);
    wait_for("the second snapshot", || subscriber(&mut b, |node| node.snapshots()) == 2);
    let mut seqs: Vec<u64> = quotes(&mut b).iter().map(|&(seq, _)| seq).collect();
    seqs.sort_unstable();
    assert_eq!(seqs, [1, 2, 3, 4, 5], "the latest quote of each symbol");
    assert_eq!(subscriber(&mut b, |node| (node.conflated(), node.recoveries())), (5, 0));
    assert_eq!(publisher(&mut a, |node| node.recoveries()), 2);
    drop(network);
    a.stop().unwrap();
    b.stop().unwrap();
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
    let error = |config: &str| try_engine(config).expect_err("an error").replace(&folder, "");
    let node = |node_type: &str, name: &str, params: &str| {
        format!(
            "symbols: [{{ type: main, capacity: 16 }}]\nnodes:\n  - {{ type: Feed, name: feed, thread: feed }}\n  - \
             {{ type: {node_type}, name: {name}, thread: t, params: {{ {params} }} }}"
        )
    };
    let publisher = |params: &str| node("UdpPublisher", "out", &format!("messages: [Quotes], {params}"));
    let subscriber = |params: &str| node("UdpSubscriber", "in", &format!("messages: {{}}, {params}"));
    let cases = [
        (
            publisher(&format!("address: '239.1.1.1:9001', quic: {SERVER}")),
            "'239",
            "quic: address is where the publisher listens, not a multicast group",
        ),
        (
            publisher("address: '127.0.0.1:0', quic: true"),
            "true",
            "quic of a publisher: {cert, key, clientCa}",
        ),
        (publisher("address: '127.0.0.1:0', quic: { cert: cert.pem }"), "{ cert", "quic needs cert and key"),
        (
            publisher("address: '127.0.0.1:0', quic: { cert: cert.pem, key: key.pem, ca: ca.pem }"),
            "ca.pem",
            "unknown key ca in quic: cert, key, clientCa",
        ),
        (
            publisher(&format!("address: '127.0.0.1:0', quic: {SERVER}, interface: 127.0.0.1")),
            "127.0.0.1 ",
            "interface is for multicast, not quic",
        ),
        (
            publisher(&format!("address: '127.0.0.1:0', quic: {SERVER}, ttl: 2")),
            "2 }",
            "ttl is for multicast, not quic",
        ),
        (
            publisher(&format!("address: '127.0.0.1:0', quic: {SERVER}, maxDatagram: 1400")),
            "1400",
            "maxDatagram is not for quic: the connection sets the size of its datagrams (about 1.3 KB)",
        ),
        (
            publisher(&format!("address: '127.0.0.1:0', quic: {SERVER}, announceGap: 1ms")),
            "1ms",
            "announceGap is not for quic: the connection paces the announcement",
        ),
        (
            publisher(&format!("address: '127.0.0.1:0', quic: {SERVER}, recovery: '127.0.0.1:0'")),
            "'127.0.0.1:0' }",
            "recovery is true or false with quic: the latest values go on a stream of each connection",
        ),
        (
            subscriber(&format!("address: '239.1.1.1:9001', quic: {CLIENT}")),
            "'239",
            "quic: address is the publisher's, not a multicast group",
        ),
        (
            subscriber(&format!("address: '127.0.0.1:9', quic: {CLIENT}, interface: 127.0.0.1")),
            "127.0.0.1 ",
            "interface is for multicast, not quic",
        ),
        (
            subscriber("address: '127.0.0.1:9', quic: { cert: client-cert.pem }"),
            "{ cert",
            "quic needs both cert and key, or neither",
        ),
        (
            subscriber("address: '127.0.0.1:9', quic: { ca: ca.pem, bogus: yes }"),
            "yes",
            "unknown key bogus in quic: ca, cert, key, serverName",
        ),
        (
            subscriber("address: '127.0.0.1:9', quic: { ca: ca.pem, serverName: 'not a name' }"),
            "{ ca",
            "quic: not a name is neither a host name nor an IP address",
        ),
        (
            subscriber(&format!("address: '127.0.0.1:9', quic: {CLIENT}, reconnect: soon")),
            "soon",
            "wrong duration soon: expected a number and a unit",
        ),
    ];
    for (config, value, message) in cases {
        let name = if config.contains("UdpPublisher") { "out" } else { "in" };
        let expected = format!("node {name}, new: a.yaml:4:{}: {message}", column(&config, 4, value));
        assert!(error(&config).starts_with(&expected), "{}\nnot {expected}", error(&config));
    }
    let in_use = UdpSocket::bind("127.0.0.1:0").unwrap();
    let port = in_use.local_addr().unwrap().port();
    let taken = publisher(&format!("address: '127.0.0.1:{port}', quic: {SERVER}"));
    let expected = format!("node out, pre_start_receive: can't listen on 127.0.0.1:{port}: bind: ");
    assert!(error(&taken).starts_with(&expected), "{}", error(&taken));
    // quic: false is plain UDP
    let mut plain = engine(&subscriber("address: '127.0.0.1:0', quic: false, interface: 127.0.0.1"));
    assert!(!plain.with_node("in", |node: &UdpSubscriber| node.to_string()).unwrap().contains("quic"));
    plain.stop().unwrap();
}

/// A QUIC peer of the tests' own, on quinn-proto: a publisher, or a subscriber, of one connection at a time
struct Peer {
    socket: UdpSocket,
    endpoint: Endpoint,
    /// To this address, for a subscriber
    to: Option<SocketAddr>,
    client: Option<ClientConfig>,
    connection: Option<(ConnectionHandle, Connection)>,
    packet: Vec<u8>,
}

/// The TLS of both sides: the certificates of `certificates()`, and the protocol of the nodes
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

impl Peer {
    fn new(server: Option<Arc<ServerConfig>>, to: Option<SocketAddr>, client: Option<ClientConfig>) -> Self {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket.set_read_timeout(Some(Duration::from_millis(1))).unwrap();
        let endpoint = Endpoint::new(Arc::new(EndpointConfig::default()), server, true, None);
        Self { socket, endpoint, to, client, connection: None, packet: vec![0; 65536] }
    }

    /// A publisher with the certificate of localhost, on a port the system chooses
    fn publisher() -> Self {
        let file = |name: &str| certificates().join(name);
        let chain: Vec<_> =
            CertificateDer::pem_file_iter(file("cert.pem")).unwrap().map(Result::unwrap).collect();
        let key = PrivateKeyDer::from_pem_file(file("key.pem")).unwrap();
        let mut tls = rustls::ServerConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .unwrap();
        tls.alpn_protocols = vec![b"nn-engine".to_vec()];
        let config = ServerConfig::with_crypto(Arc::new(QuicServerConfig::try_from(tls).unwrap()));
        Self::new(Some(Arc::new(config)), None, None)
    }

    /// A subscriber of the publisher on `port`, which trusts the authority of its certificate
    fn subscriber(port: u16) -> Self {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(CertificateDer::from_pem_file(certificates().join("ca.pem")).unwrap()).unwrap();
        let mut tls = rustls::ClientConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        tls.alpn_protocols = vec![b"nn-engine".to_vec()];
        let config = ClientConfig::new(Arc::new(QuicClientConfig::try_from(tls).unwrap()));
        Self::new(None, Some(SocketAddr::from(([127, 0, 0, 1], port))), Some(config))
    }

    fn port(&self) -> u16 {
        self.socket.local_addr().unwrap().port()
    }

    fn connection(&mut self) -> &mut Connection {
        &mut self.connection.as_mut().expect("a connection").1
    }

    /// Reads the packets that came, accepts a new connection in place of the last one, and sends what the connection
    /// has to send. Returns its events.
    fn step(&mut self) -> Vec<Event> {
        let now = Instant::now();
        if self.connection.is_none()
            && let (Some(to), Some(config)) = (self.to, &self.client)
        {
            self.connection = Some(self.endpoint.connect(now, config.clone(), to, "localhost").unwrap());
        }
        while let Ok((size, from)) = self.socket.recv_from(&mut self.packet) {
            let mut response = Vec::new();
            let data = BytesMut::from(&self.packet[..size]);
            match self.endpoint.handle(now, from, None, None, data, &mut response) {
                Some(DatagramEvent::NewConnection(incoming)) => {
                    let accepted = self.endpoint.accept(incoming, now, &mut response, None);
                    self.connection = Some(accepted.unwrap_or_else(|e| panic!("{}", e.cause)));
                }
                Some(DatagramEvent::ConnectionEvent(handle, event)) => {
                    if let Some((ours, connection)) = &mut self.connection
                        && *ours == handle
                    {
                        connection.handle_event(event);
                    }
                }
                Some(DatagramEvent::Response(transmit)) => {
                    self.socket.send_to(&response[..transmit.size], transmit.destination).unwrap();
                }
                None => {}
            }
        }
        let Some((handle, connection)) = &mut self.connection else { return Vec::new() };
        if connection.poll_timeout().is_some_and(|at| at <= now) {
            connection.handle_timeout(now);
        }
        while let Some(event) = connection.poll_endpoint_events() {
            if let Some(event) = self.endpoint.handle_event(*handle, event) {
                connection.handle_event(event);
            }
        }
        let mut packet = Vec::new();
        while let Some(transmit) = connection.poll_transmit(now, 1, &mut packet) {
            self.socket.send_to(&packet[..transmit.size], transmit.destination).unwrap();
            packet.clear();
        }
        let mut events = Vec::new();
        while let Some(event) = connection.poll() {
            events.push(event);
        }
        events
    }

    /// Steps until `done` returns something, at most 20 s
    fn until<R>(&mut self, what: &str, mut done: impl FnMut(&mut Self, &[Event]) -> Option<R>) -> R {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            assert!(Instant::now() < deadline, "waited 20 s for {what}");
            let events = self.step();
            if let Some(result) = done(self, &events) {
                return result;
            }
        }
    }

    /// Steps until the handshake ended
    fn connected(&mut self) {
        self.until("the handshake", |_, events| {
            events.iter().any(|e| matches!(e, Event::Connected)).then_some(())
        });
    }

    /// Sends a DATAGRAM frame of these frames
    fn datagram(&mut self, frames: impl FnOnce(&mut Vec<u8>)) {
        let mut datagram = Vec::new();
        frames(&mut datagram);
        self.connection().datagrams().send(Bytes::from(datagram), false).unwrap();
        self.step();
    }

    /// Steps until the subscriber opened a stream, and ended its request. Returns the stream, and when it ended.
    fn request(&mut self) -> (StreamId, Instant) {
        let mut stream = None;
        self.until("a request", |peer, events| {
            if events.iter().any(|e| matches!(e, Event::Stream(StreamEvent::Opened { dir: Dir::Bi }))) {
                stream = peer.connection().streams().accept(Dir::Bi);
            }
            let id = stream?;
            let mut stream = peer.connection().recv_stream(id);
            let mut chunks = stream.read(true).unwrap();
            let ended = loop {
                match chunks.next(usize::MAX) {
                    Ok(Some(chunk)) => assert!(chunk.bytes.is_empty(), "a request says nothing"),
                    Ok(None) => break true,
                    Err(ReadError::Blocked) => break false,
                    Err(e) => panic!("{e}"),
                }
            };
            let _ = chunks.finalize();
            ended.then(|| (id, Instant::now()))
        })
    }

    /// Writes these frames on stream `id`, and ends it
    fn answer(&mut self, id: StreamId, frames: impl FnOnce(&mut Vec<u8>)) {
        let mut data = Vec::new();
        frames(&mut data);
        let mut stream = self.connection().send_stream(id);
        assert_eq!(stream.write(&data).unwrap(), data.len());
        stream.finish().unwrap();
        self.step();
    }

    /// Reads stream `id` until it ends, or until `enough` bytes came. Returns what came, aligned to 8 as the frames,
    /// and whether it ended.
    fn read(&mut self, id: StreamId, enough: usize) -> (Vec<u64>, usize, bool) {
        let mut data = Vec::new();
        let ended = self.until("the latest values", |peer, _| {
            let mut stream = peer.connection().recv_stream(id);
            let mut chunks = stream.read(true).unwrap();
            let ended = loop {
                match chunks.next(usize::MAX) {
                    Ok(Some(chunk)) => data.extend_from_slice(&chunk.bytes),
                    Ok(None) => break Some(true),
                    Err(ReadError::Blocked) => break (data.len() >= enough).then_some(false),
                    Err(e) => panic!("{e}"),
                }
            };
            let _ = chunks.finalize();
            ended
        });
        let mut words = vec![0u64; data.len().div_ceil(8)];
        bytemuck::cast_slice_mut::<u64, u8>(&mut words)[..data.len()].copy_from_slice(&data);
        (words, data.len(), ended)
    }
}

/// Frames that `frames` appends: the kind of each, and the last sequence of a Heartbeat with the flag CONFLATED
fn kinds(frames: &[u8]) -> (Vec<wire::Kind>, Option<u64>) {
    let (mut kinds, mut up_to, mut offset) = (Vec::new(), None, 0);
    while let Some(frame) = wire::read_frame(frames, &mut offset).unwrap() {
        if frame.kind == wire::Kind::Heartbeat && frame.header.flags & wire::CONFLATED != 0 {
            up_to = Some(frame.heartbeat().unwrap().last_sequence);
        }
        kinds.push(frame.kind);
    }
    assert_eq!(offset, frames.len(), "whole frames");
    (kinds, up_to)
}

/// Quote `sequence` of symbol `symbol`, with these flags
fn quote_of(out: &mut Vec<u8>, sequence: u64, symbol: u64, flags: u16) {
    wire::append_message(out, sequence, 0, symbol, bytemuck::bytes_of(&QuoteMsg { seq: sequence }), flags);
}

/// The config of a subscriber without a table of symbols, connected to the peer `fake`. The recorder reads the IDs as
/// those of its table `main`.
fn subscriber_of(fake: &Peer, params: &str) -> String {
    format!(
        "
symbols: [{{ type: main, capacity: 16 }}]
nodes:
  - {{ type: UdpSubscriber, name: in, thread: net, params: {{ address: '127.0.0.1:{}', messages: {{ Quotes: \
         md.Quote, Books: {{ type: md.Book, capacities: [1] }} }}, quic: {CLIENT}, reconnect: 50ms{params} }} }}
  - {{ type: Recorder, name: recorder, thread: net }}
  - {{ type: Flood, name: flood, thread: net }}
",
        fake.port()
    )
}

/// The latest values on a stream of the connection, in parts: the snapshot of a subscriber that connects, more than
/// the 1 MiB the connection keeps. Live messages go meanwhile.
#[test]
fn a_snapshot_on_a_stream() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    const SYMBOLS: u64 = 20000;
    let feed = format!("symbols: {SYMBOLS}, levels: 3");
    let (mut a, mut b) = {
        TO_SEND.store(0, Ordering::Release);
        SYMBOL.store(u64::MAX, Ordering::Release);
        let mut a = engine(&publishing("127.0.0.1:0", &feed, SERVER, ", recovery: true"));
        // Quote k for symbol S(k % 20000): each symbol has its latest quote; the books, of every tenth, too
        send_up_to(&mut a, SYMBOLS, SYMBOLS + SYMBOLS / 10);
        let port = publisher(&mut a, |node| node.port());
        let b = engine(&subscribing(port, 3, CLIENT, ", snapshot: true"));
        (a, b)
    };
    let text = publisher(&mut a, |node| node.to_string());
    assert!(text.ends_with("; QUIC, latest values on request"), "{text}");
    assert_eq!(publisher(&mut a, |node| node.recovery_port()), publisher(&mut a, |node| node.port()));
    wait_connected(&mut a, &mut b);
    // Live quotes while the latest values come: newer, they are published whichever comes first
    send_up_to(&mut a, SYMBOLS + 100, SYMBOLS + SYMBOLS / 10 + 110);
    let snapshots =
        |b: &mut Engine| subscriber(b, |node| (node.snapshots(), node.recoveries(), node.conflated()));
    wait_for("the snapshot", || snapshots(&mut b).0 == 1);
    wait_for("the live quotes", || quotes(&mut b).iter().any(|&(seq, _)| seq == SYMBOLS + 100));
    let (_, recoveries, conflated) = snapshots(&mut b);
    assert_eq!(recoveries, 0);
    let (received, dropped, gaps, invalid) = counts(&mut b);
    assert_eq!((dropped, gaps, invalid), (0, 0, 0));
    // A latest value of each quote and book. The 110 live messages may come before theirs, which are then skipped, or
    // be in it, and skipped themselves.
    let keys = SYMBOLS + SYMBOLS / 10;
    assert!((keys - 110..=keys).contains(&conflated), "{conflated} latest values");
    assert!((keys..=keys + 110).contains(&received), "{received} received");
    // The newest quote of each symbol, whichever way it came
    let table = b.symbol_table::<MainSymbol>().unwrap();
    let mut newest = vec![0; SYMBOLS as usize];
    for (seq, symbol) in quotes(&mut b) {
        let k: usize = table.at(symbol).name()[1..].parse().unwrap();
        newest[k] = newest[k].max(seq);
    }
    for (k, &seq) in (0..).zip(&newest) {
        let expected = match k {
            0 => SYMBOLS,
            1..=100 => SYMBOLS + k,
            _ => k,
        };
        assert_eq!(seq, expected, "S{k}");
    }
    assert_eq!(publisher(&mut a, |node| (node.recoveries(), node.lost_datagrams())), (1, 0));
    a.stop().unwrap();
    b.stop().unwrap();
}

/// A gap: the subscriber gets the latest values on a stream of its connection, and the newest of each symbol wins
#[test]
fn a_gap_is_recovered_on_a_stream() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    SYMBOL.store(u64::MAX, Ordering::Release);
    let mut a = engine(&publishing("127.0.0.1:0", "", SERVER, ", recovery: true"));
    let network = Lossy::new(publisher(&mut a, |node| node.port()));
    let mut b = engine(&subscribing(network.port(), 1, CLIENT, ", recover: true"));
    wait_connected(&mut a, &mut b);
    send_up_to(&mut a, 1, 1);
    wait_for("the quote", || counts(&mut b).0 == 1);
    network.lose(true);
    send_up_to(&mut a, 100, 100); // the first are lost, those that waited for the congestion window go later
    std::thread::sleep(Duration::from_millis(50));
    network.lose(false);
    send_up_to(&mut a, 101, 101);
    wait_for("the recovery", || subscriber(&mut b, |node| node.recoveries()) == 1);
    let table = b.symbol_table::<MainSymbol>().unwrap();
    let mut newest = [0; 5];
    for (seq, symbol) in quotes(&mut b) {
        let k: usize = table.at(symbol).name()[1..].parse().unwrap();
        newest[k] = newest[k].max(seq);
    }
    assert_eq!(newest, [100, 101, 97, 98, 99], "the newest quote of S0 to S4");
    // Quotes may also be dropped: the Symbol frames of S0, S2 to S4 were lost, until the latest values brought them
    let (_, _, gaps, invalid) = counts(&mut b);
    assert_eq!(invalid, 0);
    assert!(gaps > 0);
    std::thread::sleep(Duration::from_millis(200)); // nothing more is asked: the latest values cover the gap
    assert_eq!(subscriber(&mut b, |node| (node.recoveries(), node.snapshots())), (1, 0));
    assert_eq!(publisher(&mut a, |node| node.recoveries()), 1);
    drop(network);
    a.stop().unwrap();
    b.stop().unwrap();
}

/// A recovery on a stream that fails is tried again 1 s later: the publisher ends the stream without the latest
/// values, sends wrong data (the subscriber stops the stream at once), or resets it. When the connection ends, the next
/// one asks again at once. Packets that keep coming don't hold up the latest values.
#[test]
fn a_recovery_on_a_stream_is_tried_again() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut fake = Peer::publisher();
    // The end of the wait before the next wakes the thread, which sleeps 10 s at a time
    let mut b = engine(&slow("net", subscriber_of(&fake, ", snapshot: true")));
    let port = fake.port();
    fake.connected();
    let hello = |out: &mut Vec<u8>| {
        wire::append_hello(out, 8, "one", port, None);
        wire::append_name(out, 0, "Quotes", QuoteMsg::INFO);
    };
    fake.datagram(|out| {
        hello(out);
        quote_of(out, 4, 0, 0);
    });
    // Ended without the latest values, wrong data, reset: each tried again 1 s later
    let (first, mut at) = fake.request();
    fake.answer(first, |_| {});
    let mut again = |fake: &mut Peer| {
        let (stream, next) = fake.request();
        let again = next - at;
        assert!(
            again >= Duration::from_secs(1) && again < Duration::from_secs(3),
            "tried again after {again:?}"
        );
        at = next;
        stream
    };
    let second = again(&mut fake);
    let wrong = [0xff; 64]; // no frame
    assert_eq!(fake.connection().send_stream(second).write(&wrong).unwrap(), 64);
    fake.until("the stream stopped", |_, events| {
        events
            .iter()
            .any(|e| matches!(e, Event::Stream(StreamEvent::Stopped { id, .. }) if *id == second))
            .then_some(())
    });
    let third = again(&mut fake);
    fake.connection().send_stream(third).reset(VarInt::from_u32(7)).unwrap();
    fake.step();
    again(&mut fake);
    // The connection ends: the next one asks again, at once
    fake.connection().close(Instant::now(), VarInt::from_u32(0), Bytes::from_static(b"bye"));
    fake.step();
    fake.connection = None;
    // The handshake waits: the thread sleeps meanwhile, though the latest values are due, and the time to ask again
    // passed
    std::thread::sleep(Duration::from_millis(100));
    let before = b.sleeps("net").unwrap().slept;
    std::thread::sleep(Duration::from_millis(200));
    let slept = b.sleeps("net").unwrap().slept - before;
    assert!(
        slept < 20,
        "{slept} sleeps in 200 ms: the time to ask again woke the thread before the connection"
    );
    fake.connected();
    fake.datagram(|out| {
        hello(out);
        quote_of(out, 5, 1, 0);
    });
    let connected = Instant::now();
    let (fourth, asked) = fake.request();
    assert!(asked - connected < Duration::from_millis(500), "asked after {:?}", asked - connected);
    assert_eq!(subscriber(&mut b, |node| node.connections()), 2);
    // A packet at each step of the subscriber
    FLOOD_TO.store(subscriber(&mut b, |node| node.port()), Ordering::Release);
    fake.answer(fourth, |out| {
        hello(out);
        quote_of(out, 3, 0, wire::CONFLATED); // older than quote 4: skipped
        quote_of(out, 2, 2, wire::CONFLATED);
        wire::append_heartbeat(out, 5, wire::CONFLATED);
    });
    fake.until("the snapshot", |_, _| (subscriber(&mut b, |node| node.snapshots()) == 1).then_some(()));
    FLOOD_TO.store(0, Ordering::Release);
    let seqs: Vec<u64> = quotes(&mut b).iter().map(|&(seq, _)| seq).collect();
    assert_eq!(seqs, [4, 5, 2]);
    assert_eq!(subscriber(&mut b, |node| (node.recoveries(), node.conflated(), node.dropped())), (0, 1, 0));
    // Nothing more is asked
    let quiet = Instant::now() + Duration::from_millis(1500);
    while Instant::now() < quiet {
        let events = fake.step();
        assert!(
            !events.iter().any(|e| matches!(e, Event::Stream(StreamEvent::Opened { .. }))),
            "asked again"
        );
    }
    b.stop().unwrap();
}

/// What a publisher answers on the streams of a subscriber: the latest values, then the end of the stream; a stream
/// the subscriber gives up is given up; without `recovery`, the end of the stream at once
#[test]
fn requests_on_streams() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    SYMBOL.store(u64::MAX, Ordering::Release);
    let mut a = engine(&publishing("127.0.0.1:0", "symbols: 20000", SERVER, ", recovery: true"));
    send_up_to(&mut a, 20000, 20000);
    let mut fake = Peer::subscriber(publisher(&mut a, |node| node.port()));
    fake.connected();
    let request = |fake: &mut Peer| {
        let id = fake.connection().streams().open(Dir::Bi).unwrap();
        fake.connection().send_stream(id).finish().unwrap();
        fake.step();
        id
    };
    // Given up after its first bytes: the publisher stops, and the connection stays
    let first = request(&mut fake);
    let (_, size, ended) = fake.read(first, 1);
    assert!(!ended && size > 0, "{size} bytes");
    fake.connection().recv_stream(first).stop(VarInt::from_u32(0)).unwrap();
    fake.step();
    std::thread::sleep(Duration::from_millis(100));
    fake.step();
    assert_eq!(publisher(&mut a, |node| (node.recoveries(), node.clients())), (0, 1));
    // All of them: a Hello, the Symbols and the quotes, then a Heartbeat with the flag CONFLATED
    let second = request(&mut fake);
    let (words, size, ended) = fake.read(second, usize::MAX);
    assert!(ended);
    assert!(size > 1 << 20, "{size} bytes: more than the connection keeps");
    let (kinds, up_to) = kinds(&bytemuck::cast_slice(&words)[..size]);
    assert_eq!(up_to, Some(20000));
    assert_eq!(kinds.first(), Some(&wire::Kind::Hello));
    assert_eq!(kinds.last(), Some(&wire::Kind::Heartbeat));
    let count = |kind: wire::Kind| kinds.iter().filter(|&&k| k == kind).count();
    assert_eq!((count(wire::Kind::Symbol), count(wire::Kind::Message)), (20000, 20000));
    assert_eq!(publisher(&mut a, |node| node.recoveries()), 1);
    a.stop().unwrap();
    // Without recovery: the end of the stream at once
    TO_SEND.store(0, Ordering::Release);
    let mut a = engine(&publishing("127.0.0.1:0", "", SERVER, ""));
    send_up_to(&mut a, 5, 5);
    let mut fake = Peer::subscriber(publisher(&mut a, |node| node.port()));
    fake.connected();
    let id = request(&mut fake);
    assert_eq!(fake.read(id, usize::MAX).1, 0);
    assert_eq!(publisher(&mut a, |node| node.recoveries()), 0);
    a.stop().unwrap();
}
