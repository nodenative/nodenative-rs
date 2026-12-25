//! UdpPublisher and UdpSubscriber with QUIC: two engines in one process, with certificates made when the tests run.
//! The cases of `Quic`, `QuicRefused`, `QuicReconnects`, `QuicAcknowledgesInBatches`, `QuicLargeMessages`,
//! `QuicLossShownAtOnce` and `QuicAnnouncementInSlices` of the C++ nodenative.

use std::cell::{Cell, RefCell};
use std::net::UdpSocket;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nodenative::config::parse_yaml;
use nodenative::net::{UdpPublisher, UdpSubscriber, add_nodes};
use nodenative::{
    Engine, Flex, MainSymbol, Node, NodeContext, NodeResult, Publisher, Registry, SymbolId, element, message,
};
use serde::Deserialize;

mod common;
use common::certificates;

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
            quotes: ctx.publisher("Quotes", &[])?,
            books: ctx.publisher("Books", &[levels.max(1)])?,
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
        ctx.subscribe("Quotes", |node: &Self, symbol, quote: &QuoteMsg| {
            while HOLD.load(Ordering::Acquire) {
                HOLDING.store(true, Ordering::Release);
                std::thread::sleep(Duration::from_millis(1));
            }
            HOLDING.store(false, Ordering::Release);
            node.quotes.borrow_mut().push((quote.seq, symbol));
        })?;
        ctx.subscribe("Books", |node: &Self, _, book: &Flex<BookMsg>| {
            let levels = book.array(BookMsg::LEVELS);
            let right = levels.iter().enumerate().all(|(at, level)| level.price == at as i64);
            node.books.borrow_mut().push((book.seq, levels.len(), right));
        })?;
        Ok(Self::default())
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry.add_message::<QuoteMsg>().unwrap().add_message::<Flex<BookMsg>>().unwrap();
    registry.add_node::<FeedNode>("Feed").unwrap().add_node::<RecorderNode>("Recorder").unwrap();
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
    let (mut a, mut b) = pair("levels: 16384", 16384, (SERVER, ""), (CLIENT, ""));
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
    // A symbol for each quote: their Symbol frames are dropped with them
    let out = (SERVER, ", heartbeat: 10s, announce: 1h");
    let (mut a, mut b) = pair("symbols: 32000", 1, out, (CLIENT, ""));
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
    std::thread::sleep(Duration::from_millis(500)); // the announcement goes as the congestion window lets it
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

/// Forwards the packets between a subscriber and the publisher at `to`; those of the publisher are lost while `lose` is
/// set. Returns its port.
fn relay(to: u16, lose: Arc<AtomicBool>, done: Arc<AtomicBool>) -> (u16, std::thread::JoinHandle<()>) {
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.set_read_timeout(Some(Duration::from_millis(1))).unwrap();
    let port = socket.local_addr().unwrap().port();
    let thread = std::thread::spawn(move || {
        let publisher = std::net::SocketAddr::from(([127, 0, 0, 1], to));
        let mut client = None;
        let mut packet = vec![0; 65536];
        while !done.load(Ordering::Acquire) {
            let Ok((size, from)) = socket.recv_from(&mut packet) else { continue };
            if from != publisher {
                client = Some(from);
                socket.send_to(&packet[..size], publisher).unwrap();
            } else if let Some(client) = client
                && !lose.load(Ordering::Acquire)
            {
                socket.send_to(&packet[..size], client).unwrap();
            }
        }
    });
    (port, thread)
}

/// Each subscriber has its own announcements: the Symbol frames that the network lost come again with the next one.
/// Until then, the messages of their symbols are dropped.
#[test]
fn lost_symbols_come_with_the_next_announcement() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    SYMBOL.store(u64::MAX, Ordering::Release);
    let mut a = engine(&publishing("127.0.0.1:0", "symbols: 1000", SERVER, ", announce: 300ms"));
    let (lose, done) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
    let (port, thread) = relay(publisher(&mut a, |node| node.port()), lose.clone(), done.clone());
    let mut b = engine(&subscribing(port, 1, CLIENT, ""));
    wait_connected(&mut a, &mut b);
    send_up_to(&mut a, 1, 1);
    wait_for("the quote", || counts(&mut b).0 == 1);
    lose.store(true, Ordering::Release);
    // Quotes 2 to 101, of symbols S2 to S101, with their Symbol frames: the first are lost, those that waited for the
    // congestion window go once the network is back
    send_up_to(&mut a, 101, 101);
    std::thread::sleep(Duration::from_millis(50));
    lose.store(false, Ordering::Release);
    SYMBOL.store(2, Ordering::Release);
    send_up_to(&mut a, 102, 102);
    // Received, lost (gaps), or dropped: a quote that came without its Symbol frame, which ended a datagram lost
    wait_for("quote 102", || {
        let (received, dropped, gaps, _) = counts(&mut b);
        received + dropped + gaps == 102
    });
    assert_eq!(counts(&mut b).3, 0);
    assert!(quotes(&mut b).iter().all(|&(seq, _)| seq != 102), "quote 102 dropped: S2 is unknown");
    std::thread::sleep(Duration::from_millis(700)); // an announcement
    send_up_to(&mut a, 103, 103);
    wait_for("quote 103", || quotes(&mut b).last().is_some_and(|&(seq, _)| seq == 103));
    done.store(true, Ordering::Release);
    thread.join().unwrap();
    a.stop().unwrap();
    b.stop().unwrap();
}

/// A publisher that the network loses: the subscriber knows after 5 s without packets, as the publisher does, and
/// connects again once the network is back
#[test]
fn a_lost_publisher_times_out() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    SYMBOL.store(u64::MAX, Ordering::Release);
    let mut a = engine(&publishing("127.0.0.1:0", "", SERVER, ""));
    let (lose, done) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
    let (port, thread) = relay(publisher(&mut a, |node| node.port()), lose.clone(), done.clone());
    let mut b = engine(&subscribing(port, 1, CLIENT, ""));
    wait_connected(&mut a, &mut b);
    lose.store(true, Ordering::Release); // the subscriber gets nothing more, and sends nothing
    let lost = Instant::now();
    wait_for("the subscriber to know", || !subscriber(&mut b, |node| node.connected()));
    assert!(lost.elapsed() >= Duration::from_secs(4), "after 5 s without packets: {:?}", lost.elapsed());
    wait_for("the publisher to know", || publisher(&mut a, |node| node.clients()) == 0);
    lose.store(false, Ordering::Release);
    wait_for("the next connection", || subscriber(&mut b, |node| node.connections()) == 2);
    done.store(true, Ordering::Release);
    thread.join().unwrap();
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
    let folder = format!("{}/", certificates().display());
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
            "recovery is not there yet with quic",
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
            subscriber(&format!("address: '127.0.0.1:9', quic: {CLIENT}, recover: true")),
            "true",
            "recover is not there yet with quic",
        ),
        (
            subscriber(&format!("address: '127.0.0.1:9', quic: {CLIENT}, snapshot: true")),
            "true",
            "snapshot is not there yet with quic",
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
