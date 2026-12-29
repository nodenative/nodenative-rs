//! TcpPublisher and TcpSubscriber: two engines in one process, or one of them and a fake peer that writes or reads frames

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use nodenative::config::parse_yaml;
use nodenative::latency::LatencyMsg;
use nodenative::net::{TcpPublisher, TcpSubscriber, add_nodes, wire};
use nodenative::{
    Engine, Flex, LatencyMonitor, NoSymbol, Node, NodeContext, NodeResult, Publisher, Record, Registry,
    SymbolId, element, message,
};
use serde::Deserialize;

#[message("md.Quote", version = 1)]
struct QuoteMsg {
    seq: u64,
    bid: i64,
}

#[message("md.Quote", version = 2, upgrade)]
struct QuoteV2Msg {
    seq: u64,
    bid: i64,
    ask: i64,
}

impl QuoteV2Msg {
    /// The ask of a quote from a process with version 1, as the feeds of version 2 set it
    fn upgrade(&mut self, from_version: u32) {
        if from_version < 2 {
            self.ask = self.bid + 1;
        }
    }
}

#[element]
struct Level {
    price: i64,
}

#[message("md.Book", version = 1, arrays(levels: Level))]
struct BookMsg {
    seq: u64,
}

#[message("other.Thing", version = 1)]
struct ThingMsg {
    x: u64,
}

/// The tests share GO, and ports
static SERIAL: Mutex<()> = Mutex::new(());
/// The feeds publish once it is set
static GO: AtomicBool = AtomicBool::new(false);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FeedParams {
    count: u64,
    #[serde(default = "five")]
    symbols: u64,
}

fn five() -> u64 {
    5
}

/// Publishes quotes 1..=count of version 2 for symbol `seq % symbols` (5 by default), bid `10 * seq`, ask `bid + 1`,
/// and a book with `seq % 4` levels for every tenth, once GO is set
struct FeedNode {
    count: u64,
    symbols: u64,
    sent: Cell<u64>,
    quotes: Publisher<QuoteV2Msg, NoSymbol>,
    books: Publisher<Flex<BookMsg>, NoSymbol>,
    book: RefCell<Box<Flex<BookMsg>>>,
}

impl Node for FeedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.poll(Self::poll);
        let FeedParams { count, symbols } = ctx.params()?;
        Ok(Self {
            count,
            symbols,
            sent: Cell::new(0),
            quotes: ctx.publisher::<_, NoSymbol>("Quotes", &[])?,
            books: ctx.publisher::<_, NoSymbol>("Books", &[4])?,
            book: RefCell::new(BookMsg::boxed(4)),
        })
    }
}

impl FeedNode {
    fn poll(&self) -> bool {
        if !GO.load(Ordering::Acquire) || self.sent.get() == self.count {
            return false;
        }
        let seq = self.sent.get() + 1;
        self.sent.set(seq);
        let bid = 10 * seq as i64;
        let symbol = SymbolId(seq % self.symbols);
        self.quotes.publish(symbol, &QuoteV2Msg { seq, bid, ask: bid + 1 }).unwrap();
        if seq.is_multiple_of(10) {
            let mut book = self.book.borrow_mut();
            book.clear();
            book.seq = seq;
            for price in 0..seq % 4 {
                book.array_mut(BookMsg::LEVELS).push(Level { price: price as i64 }).unwrap();
            }
            self.books.publish(symbol, &book).unwrap();
        }
        true
    }
}

/// The same with quotes of version 1
struct FeedV1Node {
    count: u64,
    sent: Cell<u64>,
    quotes: Publisher<QuoteMsg, NoSymbol>,
}

impl Node for FeedV1Node {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.poll(Self::poll);
        let FeedParams { count, .. } = ctx.params()?;
        Ok(Self { count, sent: Cell::new(0), quotes: ctx.publisher::<_, NoSymbol>("Quotes", &[])? })
    }
}

impl FeedV1Node {
    fn poll(&self) -> bool {
        if !GO.load(Ordering::Acquire) || self.sent.get() == self.count {
            return false;
        }
        let seq = self.sent.get() + 1;
        self.sent.set(seq);
        self.quotes.publish(SymbolId(seq % 5), &QuoteMsg { seq, bid: 10 * seq as i64 }).unwrap();
        true
    }
}

/// What a tally got
#[derive(Clone, Debug, Default, PartialEq)]
struct Tally {
    quotes: u64,
    /// Sum of seq
    seqs: u64,
    /// Sum of the asks, of the version 2 tallies
    asks: i64,
    books: u64,
    levels: u64,
    /// Quotes out of order, a wrong symbol or bid, a wrong book
    wrong: u64,
}

impl Tally {
    fn quote(&mut self, symbol: SymbolId, seq: u64, bid: i64) {
        if seq != self.quotes + 1 || symbol != SymbolId(seq % 5) || bid != 10 * seq as i64 {
            self.wrong += 1;
        }
        self.quotes += 1;
        self.seqs += seq;
    }
}

/// Counts the quotes it gets as version 1, and the books
#[derive(Default)]
struct TallyNode {
    tally: RefCell<Tally>,
}

impl Node for TallyNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe::<_, NoSymbol>("Quotes", |node: &Self, symbol, quote: &QuoteMsg| {
            node.tally.borrow_mut().quote(symbol, quote.seq, quote.bid);
        })?;
        ctx.subscribe::<_, NoSymbol>("Books", |node: &Self, _, book: &Flex<BookMsg>| {
            let mut tally = node.tally.borrow_mut();
            let levels = book.array(BookMsg::LEVELS);
            let right = levels.len() as u64 == book.seq % 4
                && levels.iter().enumerate().all(|(at, level)| level.price == at as i64);
            tally.wrong += u64::from(!right);
            tally.books += 1;
            tally.levels += levels.len() as u64;
        })?;
        Ok(Self::default())
    }
}

/// Counts the quotes it gets as version 2
#[derive(Default)]
struct TallyV2Node {
    tally: RefCell<Tally>,
}

impl Node for TallyV2Node {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe::<_, NoSymbol>("Quotes", |node: &Self, symbol, quote: &QuoteV2Msg| {
            let mut tally = node.tally.borrow_mut();
            tally.quote(symbol, quote.seq, quote.bid);
            tally.asks += quote.ask;
        })?;
        Ok(Self::default())
    }
}

/// Keeps the symbol and seq of each quote it gets as version 1, and counts the books
#[derive(Default)]
struct RecorderNode {
    quotes: RefCell<Vec<(u64, u64)>>,
    books: Cell<u64>,
}

impl Node for RecorderNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe::<_, NoSymbol>("Quotes", |node: &Self, symbol, quote: &QuoteMsg| {
            node.quotes.borrow_mut().push((symbol.0, quote.seq));
        })?;
        ctx.subscribe::<_, NoSymbol>("Books", |node: &Self, _, _: &Flex<BookMsg>| {
            node.books.set(node.books.get() + 1)
        })?;
        Ok(Self::default())
    }
}

/// The quotes a recorder got, and its books
fn recorded(engine: &mut Engine) -> (Vec<(u64, u64)>, u64) {
    engine
        .with_node("recorder", |node: &RecorderNode| (node.quotes.borrow().clone(), node.books.get()))
        .unwrap()
}

/// Keeps the latencies of its engine: node, stage, count, max
#[derive(Default)]
struct LatencySinkNode {
    got: RefCell<Vec<(String, String, u64, i64)>>,
}

impl Node for LatencySinkNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe::<_, NoSymbol>("Latency", |node: &Self, _, latency: &LatencyMsg| {
            let (name, stage) = (latency.node_name().into(), latency.stage_name().into());
            node.got.borrow_mut().push((name, stage, latency.count, latency.max));
        })?;
        Ok(Self::default())
    }
}

/// The nodes, and the newest version of a quote
fn registry(quote_version: u32) -> Registry {
    let mut registry = Registry::new();
    match quote_version {
        1 => registry.add_message::<QuoteMsg>().unwrap(),
        _ => registry.add_message::<QuoteV2Msg>().unwrap(),
    };
    registry.add_message::<Flex<BookMsg>>().unwrap().add_message::<ThingMsg>().unwrap();
    registry.add_node::<FeedNode>("Feed").unwrap().add_node::<FeedV1Node>("FeedV1").unwrap();
    registry.add_node::<TallyNode>("Tally").unwrap().add_node::<TallyV2Node>("TallyV2").unwrap();
    registry
        .add_node::<LatencySinkNode>("LatencySink")
        .unwrap()
        .add_node::<RecorderNode>("Recorder")
        .unwrap();
    add_nodes(&mut registry).unwrap();
    registry
}

fn engine(quote_version: u32, config: &str) -> Engine {
    let mut engine = Engine::new(registry(quote_version));
    engine.configure(&parse_yaml(config, "a.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    engine
}

fn config_error(config: &str) -> String {
    let mut engine = Engine::new(registry(2));
    match engine.configure(&parse_yaml(config, "a.yaml").unwrap()) {
        Ok(()) => engine.start().unwrap_err().to_string(),
        Err(e) => e.to_string(),
    }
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

/// received, dropped, gaps, conflated, connections
fn counts(engine: &mut Engine) -> (u64, u64, u64, u64, u64) {
    subscriber(engine, |node| {
        (node.received(), node.dropped(), node.gaps(), node.conflated(), node.connections())
    })
}

fn tally(engine: &mut Engine) -> Tally {
    engine.with_node("tally", |node: &TallyNode| node.tally.borrow().clone()).unwrap()
}

/// A publishing engine: a feed, and a TcpPublisher of its quotes and books
fn publishing(feed: &str, count: u64, listen: &str) -> String {
    format!(
        "
nodes:
  - {{ type: {feed}, name: feed, thread: feed, params: {{ count: {count} }} }}
  - {{ type: TcpPublisher, name: out, thread: out, params: {{ listen: '{listen}', messages: [Quotes, '/Bo.*/'] }} }}
"
    )
}

/// A subscribing engine: a TcpSubscriber, and a tally on its thread
fn subscribing(port: u16, tally: &str, messages: &str) -> String {
    format!(
        "
nodes:
  - {{ type: TcpSubscriber, name: in, thread: net, params: {{ connect: '127.0.0.1:{port}', reconnect: 10ms, messages: \
         {messages} }} }}
  - {{ type: {tally}, name: tally, thread: net }}
"
    )
}

const QUOTES_AND_BOOKS: &str = "{ Quotes: md.Quote, Books: { type: md.Book, capacities: [4] } }";

/// Connects a subscribing engine to a publishing one, then lets the feed publish
fn connected(publishing: &mut Engine, config: &str) -> Engine {
    let mut subscribing = engine(1, config);
    wait_for("the connection", || {
        publisher(publishing, |node| node.clients()) == 1
            && subscriber(&mut subscribing, |node| node.connected())
    });
    GO.store(true, Ordering::Release);
    subscribing
}

#[test]
fn messages_of_a_newer_version() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    GO.store(false, Ordering::Release);
    let mut a = engine(2, &publishing("Feed", 10_000, "127.0.0.1:0"));
    let port = publisher(&mut a, |node| node.port());
    assert_ne!(port, 0);
    let mut b = connected(&mut a, &subscribing(port, "Tally", QUOTES_AND_BOOKS));
    wait_for("the quotes", || tally(&mut b).quotes == 10_000 && tally(&mut b).books == 1000);
    let levels = (1..=10_000u64).filter(|seq| seq.is_multiple_of(10)).map(|seq| seq % 4).sum();
    assert_eq!(
        tally(&mut b),
        Tally { quotes: 10_000, seqs: 10_000 * 10_001 / 2, books: 1000, levels, ..Tally::default() }
    );
    assert_eq!(counts(&mut b), (11_000, 0, 0, 0, 1));
    assert_eq!(publisher(&mut a, |node| node.sent()), 11_000);
    b.stop().unwrap();
    wait_for("the disconnection", || publisher(&mut a, |node| node.clients()) == 0);
    a.stop().unwrap();
}

/// `sendBuffer` and `receiveBuffer`: what was asked, or up to twice that (Linux doubles them, up to twice
/// `net.core.wmem_max` or `rmem_max`, 425984 bytes by default), and not the default. 0 is the default.
#[test]
fn buffers() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let about = |size: usize| (250_000..=500_000).contains(&size);
    let publishing = |params: &str| {
        engine(
            2,
            &format!(
                "nodes:\n  - {{ type: Feed, name: feed, thread: feed, params: {{ count: 1000 }} }}\n  - {{ type: \
                 TcpPublisher, name: out, thread: out, params: {{ listen: '127.0.0.1:0', messages: [Quotes, Books]\
                 {params} }} }}"
            ),
        )
    };
    // Connected, the subscriber's connection and the publisher's
    let buffers = |params: (&str, &str)| {
        GO.store(false, Ordering::Release);
        let mut a = publishing(params.0);
        let port = publisher(&mut a, |node| node.port());
        let mut b =
            connected(&mut a, &subscribing(port, "Tally", &format!("{QUOTES_AND_BOOKS}{}", params.1)));
        wait_for("the quotes", || tally(&mut b).quotes == 1000 && tally(&mut b).books == 100);
        assert_eq!(tally(&mut b).wrong, 0);
        let sizes =
            (publisher(&mut a, |node| node.send_buffer()), subscriber(&mut b, |node| node.receive_buffer()));
        b.stop().unwrap();
        a.stop().unwrap();
        sizes
    };
    let asked = buffers((", sendBuffer: 250000", ", receiveBuffer: 250000"));
    let defaults = buffers(("", ""));
    for (size, default) in [(asked.0, defaults.0), (asked.1, defaults.1)] {
        assert!(about(size) && size != default, "{size} bytes, {default} by default");
    }
    assert_eq!(buffers((", sendBuffer: 0", ", receiveBuffer: 0")), defaults);
}

/// `latency`: the publisher measures `send`, the subscriber `publish`, for each message
/// The sockets wake the threads, whose interval is 10 s: the subscriber connects, the messages come, and the publisher
/// finds the subscriber gone, each within a second. The test looks after that second, without waking the threads
/// before: a command runs before the turn it wakes.
#[test]
fn the_sockets_wake_the_threads() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    GO.store(false, Ordering::Release);
    let mut a = engine(2, &slow("out", publishing("Feed", 1000, "127.0.0.1:0")));
    let port = publisher(&mut a, |node| node.port());
    let slept = |engine: &Engine, thread| engine.sleeps(thread).unwrap().slept;
    let accepting = slept(&a, "out");
    let mut b = engine(1, &slow("net", subscribing(port, "Tally", QUOTES_AND_BOOKS)));
    std::thread::sleep(Duration::from_secs(1));
    // The publisher accepts when the listener wakes it: at its next check, the listener would wake it until then
    let accepted = slept(&a, "out") - accepting;
    assert!(accepted < 10, "the publisher accepted at once: {accepted} sleeps");
    // Connected and quiet, the threads sleep: a socket watched for what it always is would wake them all the time
    let before = (slept(&a, "out"), slept(&b, "net"));
    std::thread::sleep(Duration::from_millis(500));
    assert!(slept(&a, "out") - before.0 < 10, "the publisher sleeps: {}", slept(&a, "out") - before.0);
    assert!(slept(&b, "net") - before.1 < 10, "the subscriber sleeps: {}", slept(&b, "net") - before.1);
    // One that leaves as the publisher falls asleep, a millisecond after its accept, before its next check: the socket
    // wakes it, and it drops the subscriber at once; at its next check, the socket would wake it until then. Nothing
    // else may wake it: `with_node` does.
    let leaving = slept(&a, "out");
    let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    std::thread::sleep(Duration::from_micros(1300));
    drop(stream);
    std::thread::sleep(Duration::from_millis(500));
    let left = slept(&a, "out") - leaving;
    assert!(left < 10, "the publisher dropped the one that left at once: {left} sleeps");
    assert_eq!(publisher(&mut a, |node| node.clients()), 1);
    assert!(
        subscriber(&mut b, |node| node.connected()),
        "the listener woke the publisher, which sent its Hello"
    );
    GO.store(true, Ordering::Release);
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(tally(&mut b).quotes, 1000, "the socket woke the subscriber");
    let closing = slept(&a, "out");
    b.stop().unwrap();
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(publisher(&mut a, |node| node.clients()), 0, "the closed socket woke the publisher");
    let closed = slept(&a, "out") - closing;
    assert!(closed < 10, "the publisher dropped the subscriber at once: {closed} sleeps");
    a.stop().unwrap();
}

#[test]
fn latencies() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    GO.store(false, Ordering::Release);
    let monitor = "
latency: { interval: 1h, thread: stats }
";
    let sink = "  - { type: LatencySink, name: sink, thread: stats }\n";
    let publishing =
        publishing("Feed", 1000, "127.0.0.1:0").replace("'/Bo.*/']", "'/Bo.*/'], latency: { publish: true }");
    let mut a = engine(2, &format!("{monitor}{publishing}{sink}"));
    let port = publisher(&mut a, |node| node.port());
    let subscribing = subscribing(port, "Tally", QUOTES_AND_BOOKS)
        .replace("messages:", "latency: { publish: true }, messages:");
    let mut b = connected(&mut a, &format!("{monitor}{subscribing}{sink}"));
    wait_for("the quotes", || tally(&mut b).quotes == 1000 && tally(&mut b).books == 100);
    let latencies = |engine: &mut Engine| {
        engine.with_node("latency", |monitor: &LatencyMonitor| monitor.collect()).unwrap();
        let got = engine.with_node("sink", |sink: &LatencySinkNode| sink.got.take()).unwrap();
        got.into_iter()
            .map(|(node, stage, count, max)| {
                assert!((0..20_000_000_000).contains(&max), "{node} {stage}: max {max} ns");
                (node, stage, count)
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(latencies(&mut a), [("out".into(), "send".into(), 1100)]);
    assert_eq!(latencies(&mut b), [("in".into(), "publish".into(), 1100)]);
    b.stop().unwrap();
    a.stop().unwrap();
}

#[test]
fn messages_of_an_older_version() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    GO.store(false, Ordering::Release);
    let mut a = engine(1, &publishing("FeedV1", 1000, "127.0.0.1:0"));
    let port = publisher(&mut a, |node| node.port());
    let mut b = Engine::new(registry(2));
    b.configure(&parse_yaml(&subscribing(port, "TallyV2", "{ Quotes: md.Quote }"), "a.yaml").unwrap())
        .unwrap();
    b.start().unwrap();
    wait_for("the connection", || subscriber(&mut b, |node| node.connected()));
    GO.store(true, Ordering::Release);
    let got =
        |b: &mut Engine| b.with_node("tally", |node: &TallyV2Node| node.tally.borrow().clone()).unwrap();
    wait_for("the quotes", || got(&mut b).quotes == 1000);
    let asks = 10 * 1000 * 1001 / 2 + 1000; // bid + 1
    let tally = Tally { quotes: 1000, seqs: 1000 * 1001 / 2, asks, ..Tally::default() };
    assert_eq!(got(&mut b), tally, "asks set by upgrade(), with the version of the publisher");
    assert_eq!(counts(&mut b), (1000, 0, 0, 0, 1));
}

/// What every thread logged, from the first call of [`logged()`] on
static LOG: Mutex<Vec<u8>> = Mutex::new(Vec::new());

struct LogWriter;

impl Write for LogWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        LOG.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The lines logged since the last call
fn logged() -> String {
    static INSTALLED: OnceLock<()> = OnceLock::new();
    INSTALLED.get_or_init(|| {
        let subscriber =
            tracing_subscriber::fmt().with_writer(|| LogWriter).with_ansi(false).without_time().finish();
        tracing::subscriber::set_global_default(subscriber).unwrap();
    });
    String::from_utf8(std::mem::take(&mut *LOG.lock().unwrap())).unwrap()
}

/// No publisher: the connect is refused, on Windows after about 2 s, as it sends the SYN again. Windows took the
/// connect that went on for one made, and the subscriber failed at once with `WSAENOTCONN`, not `refused`: a
/// publisher on another host, which takes longer than a turn of the thread to answer, was never reached.
#[test]
fn no_publisher() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    for sleeps in [false, true] {
        logged();
        let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let config = subscribing(port, "Tally", QUOTES_AND_BOOKS);
        let mut b = engine(1, &if sleeps { slow("net", config) } else { config });
        let failed = format!("can't connect to 127.0.0.1:{port}: ");
        let mut log = String::new();
        wait_for("a refused connect", || {
            log += &logged();
            log.contains(&failed)
        });
        let line = log.lines().find(|line| line.contains(&failed)).unwrap();
        assert!(line.contains("refused"), "{line}");
        assert_eq!((counts(&mut b).4, subscriber(&mut b, |node| node.connected())), (0, false));
        b.stop().unwrap();
    }
}

#[test]
fn reconnects_to_a_publisher_that_starts_again() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    GO.store(false, Ordering::Release);
    let mut a = engine(2, &publishing("Feed", 100, "127.0.0.1:0"));
    let port = publisher(&mut a, |node| node.port());
    let mut b = connected(&mut a, &subscribing(port, "Tally", QUOTES_AND_BOOKS));
    wait_for("the quotes", || tally(&mut b).quotes == 100);
    a.stop().unwrap();
    drop(a);
    wait_for("the disconnection", || !subscriber(&mut b, |node| node.connected()));

    // Another session on the same port: its sequence starts again at 1, and isn't taken for late messages
    GO.store(false, Ordering::Release);
    let mut a = engine(2, &publishing("Feed", 100, &format!("127.0.0.1:{port}")));
    wait_for("the new connection", || publisher(&mut a, |node| node.clients()) == 1);
    GO.store(true, Ordering::Release);
    wait_for("the quotes", || subscriber(&mut b, |node| node.received()) == 220);
    assert_eq!(counts(&mut b), (220, 0, 0, 0, 2));
    assert_eq!(tally(&mut b).wrong, 100, "the second feed starts again at 1");
}

#[test]
fn a_subscriber_that_doesnt_read() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    GO.store(false, Ordering::Release);
    let config = "
nodes:
  - { type: Feed, name: feed, thread: feed, params: { count: 300000 } }
  - { type: TcpPublisher, name: out, thread: out, params: { listen: '127.0.0.1:0', messages: [Quotes], \
               maxClientBuffer: 65536 } }
";
    let mut a = engine(2, config);
    let port = publisher(&mut a, |node| node.port());
    let stuck = TcpStream::connect(("127.0.0.1", port)).unwrap();
    wait_for("the connection", || publisher(&mut a, |node| node.clients()) == 1);
    GO.store(true, Ordering::Release);
    wait_for("the disconnection", || publisher(&mut a, |node| node.slow_clients()) == 1);
    assert_eq!(publisher(&mut a, |node| node.clients()), 0);
    drop(stuck);
}

/// A name and a symbol
type Key = (String, u64);

/// What a reader of the frames of a TcpPublisher saw, checked as it comes
#[derive(Default)]
struct Seen {
    /// By name ID
    names: Vec<String>,
    /// Sequence of the next message without the flag CONFLATED
    next: u64,
    /// The latest value of each key: the sequence of its message
    latest: BTreeMap<Key, u64>,
    /// The messages with the flag since the last run, and the sequence of the next message when the first one came
    conflated: Vec<Key>,
    run_from: u64,
    /// The runs of latest values that ended, with a Heartbeat with the flag
    runs: Vec<Run>,
}

/// A run of latest values
#[derive(Debug)]
struct Run {
    /// Its keys, sorted
    keys: Vec<Key>,
    /// The sequence of the next message when it started
    from: u64,
    /// The latest values are up to this message
    up_to: u64,
}

impl Seen {
    fn handle(&mut self, frame: wire::Frame<'_>) {
        let conflated = frame.header.flags & wire::CONFLATED != 0;
        match frame.kind {
            wire::Kind::Hello => self.next = 1,
            wire::Kind::Name => {
                let name = frame.name().unwrap();
                let id = name.name.name_id as usize;
                self.names.resize(self.names.len().max(id + 1), String::new());
                self.names[id] = name.text.to_string();
            }
            wire::Kind::Message => {
                let message = frame.message().unwrap();
                let key = (self.names[message.message.name_id as usize].clone(), message.message.symbol);
                let sequence = frame.header.sequence;
                if conflated {
                    assert!(sequence >= self.next, "a latest value newer than the messages before");
                    assert!(!self.conflated.contains(&key), "{key:?} twice");
                    if self.conflated.is_empty() {
                        self.run_from = self.next;
                    }
                    self.conflated.push(key.clone());
                } else {
                    assert_eq!(sequence, self.next, "every message, in order");
                    self.next += 1;
                }
                if key.0 == "Quotes" {
                    // 11 messages every 10 quotes: their records are the right ones
                    let record: QuoteV2Msg = bytemuck::pod_read_unaligned(message.record);
                    assert_eq!(record.seq, sequence - (sequence - 1) / 11, "the quote of message {sequence}");
                }
                self.latest.insert(key, sequence);
            }
            wire::Kind::Heartbeat => {
                let last = frame.heartbeat().unwrap().last_sequence;
                if conflated {
                    assert!(last >= self.next, "a run up to message {last}, before message {}", self.next);
                    let mut keys = std::mem::take(&mut self.conflated);
                    keys.sort();
                    self.runs.push(Run { keys, from: self.run_from, up_to: last });
                    self.next = last + 1;
                } else {
                    assert!(
                        last < self.next,
                        "a heartbeat of message {last} before message {}: a gap",
                        self.next
                    );
                }
            }
            _ => {}
        }
    }
}

/// Reads frames from a TcpPublisher
struct FrameReader {
    stream: TcpStream,
    data: Vec<u8>,
    seen: Seen,
}

impl FrameReader {
    /// Reads and checks frames until `done`
    fn read_until(&mut self, what: &str, done: impl Fn(&Seen) -> bool) {
        self.stream.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        let mut buffer = [0; 65536];
        while !done(&self.seen) {
            let count = self.stream.read(&mut buffer).unwrap_or_else(|e| panic!("{what}: {e}"));
            assert_ne!(count, 0, "closed before {what}");
            self.data.extend_from_slice(&buffer[..count]);
            let mut offset = 0;
            while let Some(frame) = wire::read_frame(&self.data, &mut offset).unwrap() {
                self.seen.handle(frame);
            }
            self.data.drain(..offset);
        }
    }
}

/// The sequence of the latest message of each key after the first `messages` of a Feed: a book after every tenth quote
fn latest_of_feed(messages: u64) -> BTreeMap<Key, u64> {
    let keys = (1..).flat_map(|seq: u64| {
        let book = seq.is_multiple_of(10).then(|| ("Books".to_string(), seq % 5));
        std::iter::once(("Quotes".to_string(), seq % 5)).chain(book)
    });
    keys.zip(1..=messages).collect()
}

/// With `conflate`, a subscriber that falls behind gets the latest value of each name and symbol that changed, once,
/// then every message again: twice behind, then to the end. It stays connected, past `maxClientBuffer`, and gets no
/// heartbeat meanwhile, which would make it count the messages it skips as lost.
#[test]
fn a_subscriber_that_falls_behind_gets_the_latest_values() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    GO.store(false, Ordering::Release);
    const COUNT: u64 = 1_000_000;
    let config = format!(
        "
nodes:
  - {{ type: Feed, name: feed, thread: feed, params: {{ count: {COUNT} }} }}
  - {{ type: TcpPublisher, name: out, thread: out, params: {{ listen: '127.0.0.1:0', messages: [Quotes, '/Bo.*/'], \
               conflate: true, conflateAfter: 65536, maxClientBuffer: 1048576, heartbeat: 10ms }} }}
"
    );
    let mut a = engine(2, &config);
    let port = publisher(&mut a, |node| node.port());
    let mut reader = FrameReader {
        stream: TcpStream::connect(("127.0.0.1", port)).unwrap(),
        data: Vec::new(),
        seen: Seen::default(),
    };
    wait_for("the connection", || publisher(&mut a, |node| node.clients()) == 1);
    let fed = |a: &mut Engine| a.with_node("feed", |feed: &FeedNode| feed.sent.get()).unwrap();
    let mut checked = 0;
    for round in 1..=3 {
        let before = publisher(&mut a, |node| node.conflations());
        GO.store(true, Ordering::Release);
        if round < 3 {
            // 22 MB of frames: more than the system and maxClientBuffer hold
            wait_for("the quotes", || fed(&mut a) >= round * 400_000);
            GO.store(false, Ordering::Release);
        }
        let quotes = if round < 3 { fed(&mut a) } else { COUNT };
        let messages = quotes + quotes / 10;
        wait_for("the ring", || publisher(&mut a, |node| node.sent()) == messages);
        if round < 3 {
            std::thread::sleep(Duration::from_millis(50)); // heartbeats would come meanwhile
            let (conflations, clients, slow) =
                publisher(&mut a, |node| (node.conflations(), node.clients(), node.slow_clients()));
            assert!(conflations > before, "fell behind in round {round}");
            assert_eq!((clients, slow), (1, 0), "still connected");
        }

        // Every message up to the last one, or the latest values up to it: the subscriber caught up
        reader.read_until("the messages", |seen| seen.next == messages + 1);
        // The system takes more as its buffer grows: a subscriber that reads nothing may catch up, then fall behind
        // again
        assert_eq!(
            reader.seen.runs.len() as u64,
            publisher(&mut a, |node| node.conflations()),
            "a run each time"
        );
        for Run { keys, from, up_to } in &reader.seen.runs[checked..] {
            let changed: Vec<Key> = latest_of_feed(*up_to)
                .into_iter()
                .filter(|(_, sequence)| sequence >= from)
                .map(|(key, _)| key)
                .collect();
            assert_eq!(*keys, changed, "the latest value of each key that changed while it was behind, once");
        }
        checked = reader.seen.runs.len();
        assert_eq!(reader.seen.latest, latest_of_feed(messages));
    }
}

/// The messages of a Feed of 5 symbols for its first `quotes` quotes: a book after every tenth
fn messages_of_feed(quotes: u64) -> u64 {
    quotes + quotes / 10
}

/// A subscribing engine with `snapshot`, and a recorder on its thread
fn snapshotting(port: u16) -> String {
    format!(
        "
nodes:
  - {{ type: TcpSubscriber, name: in, thread: net, params: {{ connect: '127.0.0.1:{port}', reconnect: 10ms, messages: \
         {QUOTES_AND_BOOKS}, snapshot: true }} }}
  - {{ type: Recorder, name: recorder, thread: net }}
"
    )
}

/// With `snapshot`, a subscriber that connects gets the latest value of each name and symbol published before, then
/// every message
#[test]
fn a_subscriber_gets_the_latest_values_when_it_connects() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    GO.store(false, Ordering::Release);
    let config = "
nodes:
  - { type: Feed, name: feed, thread: feed, params: { count: 100 } }
  - { type: TcpPublisher, name: out, thread: out, params: { listen: '127.0.0.1:0', messages: [Quotes, '/Bo.*/'], \
               snapshot: true } }
";
    let mut a = engine(2, config);
    GO.store(true, Ordering::Release);
    wait_for("the first quotes", || a.with_node("feed", |feed: &FeedNode| feed.sent.get()).unwrap() >= 50);
    GO.store(false, Ordering::Release);
    let fed = a.with_node("feed", |feed: &FeedNode| feed.sent.get()).unwrap();
    wait_for("the ring", || publisher(&mut a, |node| node.sent()) == messages_of_feed(fed));

    let port = publisher(&mut a, |node| node.port());
    let mut b = engine(1, &snapshotting(port));
    wait_for("the snapshot", || {
        subscriber(&mut b, |node| node.snapshots()) == 1 && publisher(&mut a, |node| node.snapshots()) == 1
    });
    let (quotes, books) = recorded(&mut b);
    let mut latest: Vec<(u64, u64)> =
        (0..5).map(|symbol| (symbol, (1..=fed).rev().find(|seq| seq % 5 == symbol).unwrap())).collect();
    let mut got = quotes.clone();
    got.sort();
    latest.sort();
    assert_eq!(got, latest, "the latest quote of each symbol");
    assert_eq!(books, 1, "the latest book, of symbol 0");
    assert_eq!(counts(&mut b), (6, 0, 0, 6, 1), "received, dropped, gaps, conflated, connections");

    GO.store(true, Ordering::Release);
    let more = messages_of_feed(100) - messages_of_feed(fed);
    wait_for("the next messages", || counts(&mut b).0 == 6 + more);
    let (quotes, _) = recorded(&mut b);
    let next: Vec<(u64, u64)> = (fed + 1..=100).map(|seq| (seq % 5, seq)).collect();
    assert_eq!(quotes[5..], next, "then every quote, in order");
    assert_eq!(counts(&mut b), (6 + more, 0, 0, 6, 1));
}

/// The latest values come after the messages published since the subscriber connected: only a newer message of a
/// name and symbol is published
#[test]
fn the_newest_value_wins() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut fake = FakePublisher::new();
    let mut b = engine(1, &snapshotting(fake.port()));
    fake.accept();
    let stream = fake.stream.as_mut().unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    let mut request = [0; 16];
    stream.read_exact(&mut request).unwrap();
    let mut snapshot = Vec::new();
    wire::append_snapshot(&mut snapshot);
    assert_eq!(request[..], snapshot, "a Snapshot frame");

    let latest = |out: &mut Vec<u8>, sequence: u64, seq: u64| {
        let record = QuoteV2Msg { seq, bid: 10 * seq as i64, ask: 0 };
        wire::append_message(out, sequence, 0, seq % 5, bytemuck::bytes_of(&record), wire::CONFLATED);
    };
    let mut out = Vec::new();
    wire::append_hello(&mut out, 7, "fake", 0, None);
    wire::append_name(&mut out, 0, "Quotes", QuoteV2Msg::INFO);
    quote(&mut out, 5, 5); // symbol 0, live
    quote(&mut out, 6, 6); // symbol 1, live
    latest(&mut out, 5, 5); // the same message: not again
    latest(&mut out, 3, 3); // symbol 3: published
    latest(&mut out, 1, 1); // symbol 1: older than the live one
    wire::append_heartbeat(&mut out, 4, wire::CONFLATED);
    quote(&mut out, 7, 7); // symbol 2, live
    let record = QuoteV2Msg { seq: 8, bid: 80, ask: 0 };
    wire::append_message(&mut out, 8, 0, 1 << 24, bytemuck::bytes_of(&record), 0); // beyond the symbols kept: dropped
    fake.send(&out);
    wait_for("the messages", || counts(&mut b).0 + counts(&mut b).1 == 5);
    assert_eq!(recorded(&mut b).0, [(0, 5), (1, 6), (3, 3), (2, 7)]);
    assert_eq!(counts(&mut b), (4, 1, 0, 1, 1), "received, dropped, gaps, conflated, connections");
    assert_eq!(subscriber(&mut b, |node| node.snapshots()), 1);
}

/// A publisher without `snapshot` or `conflate` keeps no latest values: it says so, and sends the messages
#[test]
fn a_snapshot_from_a_publisher_without_latest_values() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    GO.store(false, Ordering::Release);
    let mut a = engine(2, &publishing("Feed", 10, "127.0.0.1:0"));
    let port = publisher(&mut a, |node| node.port());
    let mut b = connected(&mut a, &snapshotting(port));
    wait_for("the messages", || counts(&mut b).0 == messages_of_feed(10));
    std::thread::sleep(Duration::from_millis(50)); // the request, read within a millisecond
    assert_eq!(counts(&mut b), (11, 0, 0, 0, 1));
    assert_eq!(subscriber(&mut b, |node| node.snapshots()), 0);
    assert_eq!(publisher(&mut a, |node| (node.snapshots(), node.clients())), (0, 1));
}

/// A subscriber sends Snapshot frames, or nothing: another frame, or a frame larger than a Snapshot, disconnects it
#[test]
fn wrong_data_from_a_subscriber() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    GO.store(false, Ordering::Release);
    let mut a = engine(2, &publishing("Feed", 0, "127.0.0.1:0"));
    let port = publisher(&mut a, |node| node.port());
    let mut heartbeat = Vec::new();
    wire::append_heartbeat(&mut heartbeat, 1, 0);
    let mut larger = Vec::new();
    wire::append_message(&mut larger, 1, 0, 0, &[0; 64], 0);
    for (frame, sent) in [(&heartbeat[..], heartbeat.len()), (&larger[..], 16)] {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        wait_for("the connection", || publisher(&mut a, |node| node.clients()) == 1);
        stream.write_all(&frame[..sent]).unwrap();
        wait_for("the disconnection", || publisher(&mut a, |node| node.clients()) == 0);
    }
}

/// The latest values of 200000 symbols go in parts, and the live messages between them: the other subscribers never
/// wait for a whole snapshot. The next part goes once the subscriber took the last: 11 MB of them never wait in the
/// publisher, whose `maxClientBuffer` is 8 MiB. Their sequence is the one when the subscriber asked: what it lost after
/// is a gap. A second request while the snapshot goes on asks for the same.
#[test]
fn a_snapshot_in_parts() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    GO.store(false, Ordering::Release);
    const SYMBOLS: u64 = 200_000;
    let config = format!(
        "
nodes:
  - {{ type: Feed, name: feed, thread: feed, params: {{ count: {count}, symbols: {SYMBOLS} }} }}
  - {{ type: TcpPublisher, name: out, thread: out, params: {{ listen: '127.0.0.1:0', messages: [Quotes], \
               snapshot: true, maxClientBuffer: 8388608 }} }}
",
        count = SYMBOLS + 100_000
    );
    let mut a = engine(2, &config);
    let fed = |a: &mut Engine| a.with_node("feed", |feed: &FeedNode| feed.sent.get()).unwrap();
    GO.store(true, Ordering::Release);
    wait_for("a quote of each symbol", || fed(&mut a) >= SYMBOLS);
    GO.store(false, Ordering::Release);
    let up_to = fed(&mut a);
    wait_for("the ring", || publisher(&mut a, |node| node.sent()) == up_to);

    // 11 MB of latest values: more than the system holds for a subscriber that doesn't read yet
    let port = publisher(&mut a, |node| node.port());
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    wait_for("the connection", || publisher(&mut a, |node| node.clients()) == 1);
    let mut request = Vec::new();
    wire::append_snapshot(&mut request);
    stream.write_all(&request).unwrap();
    std::thread::sleep(Duration::from_millis(50)); // the request, read within a millisecond
    GO.store(true, Ordering::Release);
    let total = SYMBOLS + 100_000;
    wait_for("the next quotes", || publisher(&mut a, |node| node.sent()) == total);

    let mut data = Vec::new();
    let mut offset = 0;
    let mut buffer = vec![0; 1 << 16];
    let (mut next, mut latest, mut live_before_end, mut end) = (up_to + 1, BTreeMap::new(), 0, None);
    stream.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    while end.is_none() || next <= total {
        let count = stream.read(&mut buffer).unwrap();
        assert_ne!(count, 0, "closed");
        data.extend_from_slice(&buffer[..count]);
        while let Some(frame) = wire::read_frame(&data, &mut offset).unwrap() {
            let conflated = frame.header.flags & wire::CONFLATED != 0;
            match frame.kind {
                wire::Kind::Message => {
                    let message = frame.message().unwrap();
                    let record: QuoteV2Msg = bytemuck::pod_read_unaligned(message.record);
                    let sequence = frame.header.sequence;
                    assert_eq!((message.message.symbol, record.seq), (sequence % SYMBOLS, sequence));
                    if conflated {
                        assert!(
                            latest.insert(message.message.symbol, sequence).is_none(),
                            "each symbol once"
                        );
                        if latest.len() == 1 {
                            stream.write_all(&request).unwrap(); // while the snapshot goes on: 11 MB
                        }
                    } else {
                        assert_eq!(sequence, next, "the live messages, in order");
                        next += 1;
                        live_before_end += u64::from(end.is_none());
                    }
                }
                wire::Kind::Heartbeat if conflated => end = Some(frame.heartbeat().unwrap().last_sequence),
                _ => {}
            }
        }
    }
    assert_eq!(end, Some(up_to), "the sequence when the subscriber asked");
    assert_eq!(latest.len() as u64, SYMBOLS, "a value of each symbol");
    for (symbol, sequence) in &latest {
        let then = up_to - (up_to - symbol) % SYMBOLS; // its last quote when the subscriber asked
        assert!(*sequence >= then, "symbol {symbol}: message {sequence}, older than {then}");
    }
    assert!(live_before_end > 0, "live messages between the parts");
    assert_eq!(publisher(&mut a, |node| (node.snapshots(), node.clients())), (1, 1));

    // The parts: 64 KiB or a little more each, the same bytes as at once
    let (whole, at_once) =
        a.with_node("out", |node: &TcpPublisher| node.time_snapshot(usize::MAX)).unwrap().unwrap();
    let (bytes, parts) =
        a.with_node("out", |node: &TcpPublisher| node.time_snapshot(65536)).unwrap().unwrap();
    assert_eq!((at_once.len(), bytes), (1, whole));
    assert_eq!(parts.len(), whole.div_ceil(65536 + 56), "parts of 64 KiB and a message at most");
}

/// The heartbeats wake the publisher's thread, which sleeps 10 s at a time
#[test]
fn heartbeats_keep_an_idle_connection() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    GO.store(false, Ordering::Release);
    let config = "
nodes:
  - { type: Feed, name: feed, thread: feed, params: { count: 0 } }
  - { type: TcpPublisher, name: out, thread: out, params: { listen: '127.0.0.1:0', messages: [Quotes], heartbeat: \
               10ms } }
";
    let mut a = engine(2, &slow("out", config.into()));
    let port = publisher(&mut a, |node| node.port());
    let config = format!(
        "
nodes:
  - {{ type: TcpSubscriber, name: in, thread: net, params: {{ connect: '127.0.0.1:{port}', timeout: 100ms, \
         messages: {{ Quotes: md.Quote }} }} }}
"
    );
    let mut b = engine(1, &slow("net", config));
    wait_for("the connection", || subscriber(&mut b, |node| node.connected()));
    std::thread::sleep(Duration::from_millis(500));
    assert!(subscriber(&mut b, |node| node.connected()));
    assert_eq!(counts(&mut b), (0, 0, 0, 0, 1), "still the first connection");
}

/// A fake publisher: the frames that a test writes, to one subscriber
struct FakePublisher {
    listener: TcpListener,
    stream: Option<TcpStream>,
}

impl FakePublisher {
    fn new() -> Self {
        Self { listener: TcpListener::bind("127.0.0.1:0").unwrap(), stream: None }
    }

    fn port(&self) -> u16 {
        self.listener.local_addr().unwrap().port()
    }

    fn accept(&mut self) {
        self.stream = Some(self.listener.accept().unwrap().0);
    }

    fn send(&mut self, frames: &[u8]) {
        self.stream.as_mut().unwrap().write_all(frames).unwrap();
    }

    /// Waits until the subscriber closes the connection
    fn closed(&mut self) {
        let stream = self.stream.as_mut().unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        assert_eq!(stream.read(&mut [0; 16]).unwrap(), 0, "closed by the subscriber");
    }
}

fn quote(out: &mut Vec<u8>, sequence: u64, seq: u64) {
    let record = QuoteV2Msg { seq, bid: 10 * seq as i64, ask: 0 };
    wire::append_message(out, sequence, 0, seq % 5, bytemuck::bytes_of(&record), 0);
}

#[test]
fn gaps_late_and_wrong_messages() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut fake = FakePublisher::new();
    let mut b = engine(1, &subscribing(fake.port(), "Tally", QUOTES_AND_BOOKS));
    fake.accept();
    let mut out = Vec::new();
    wire::append_hello(&mut out, 7, "fake", 0, None);
    quote(&mut out, 1, 1); // before its Name frame
    wire::append_name(&mut out, 0, "Quotes", QuoteV2Msg::INFO);
    wire::append_name(&mut out, 1, "Things", ThingMsg::INFO); // not a name of the subscriber
    wire::append_name(&mut out, 2, "Books", <Flex<BookMsg>>::INFO);
    quote(&mut out, 2, 1);
    quote(&mut out, 6, 2); // 3, 4 and 5 lost
    quote(&mut out, 4, 3); // late
    wire::append_message(&mut out, 7, 1, 0, bytemuck::bytes_of(&ThingMsg { x: 1 }), 0); // ignored
    wire::append_heartbeat(&mut out, 9, 0); // 8 and 9 lost
    let mut book = BookMsg::boxed(5);
    for price in 0..5 {
        book.array_mut(BookMsg::LEVELS).push(Level { price }).unwrap();
    }
    wire::append_message(&mut out, 10, 2, 0, book.raw().bytes(), 0); // 5 levels, the capacity is 4
    quote(&mut out, 11, 3);
    // The latest value of symbol 4, then the end of a run of them: not checked for gaps
    let latest = QuoteV2Msg { seq: 4, bid: 40, ask: 0 };
    wire::append_message(&mut out, 3, 0, 4, bytemuck::bytes_of(&latest), wire::CONFLATED);
    wire::append_heartbeat(&mut out, 20, wire::CONFLATED);
    quote(&mut out, 21, 5);
    fake.send(&out);
    wait_for("the messages", || counts(&mut b).0 == 5);
    assert_eq!(counts(&mut b), (5, 3, 5, 1, 1), "dropped: the quote before its name, the late one, the book");
    assert_eq!(tally(&mut b).seqs, 1 + 2 + 3 + 4 + 5);
}

#[test]
fn wrong_data_closes_the_connection() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut fake = FakePublisher::new();
    let mut b = engine(1, &subscribing(fake.port(), "Tally", QUOTES_AND_BOOKS));
    fake.accept();
    let mut out = Vec::new();
    wire::append_hello(&mut out, 7, "fake", 0, None);
    out.extend_from_slice(&[12, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]); // a frame of 12 bytes
    fake.send(&out);
    fake.closed();
    assert_eq!(counts(&mut b).4, 1, "connected at the Hello, before the wrong frame");
    // It connects again, and counts the connection at the first frame
    fake.accept();
    let mut hello = Vec::new();
    wire::append_hello(&mut hello, 8, "fake", 0, None);
    fake.send(&hello);
    wait_for("the second connection", || counts(&mut b).4 == 2);
}

/// Connected means that the publisher accepted: from its first frame, its Hello, not from the TCP connection, which the
/// system makes before the publisher accepts it. Messages published in between would not reach the subscriber.
#[test]
fn connected_at_the_first_frame() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut fake = FakePublisher::new();
    let mut b = engine(1, &subscribing(fake.port(), "Tally", QUOTES_AND_BOOKS));
    std::thread::sleep(Duration::from_millis(100)); // the system made the TCP connection: nobody accepted it
    assert_eq!(subscriber(&mut b, |node| (node.connected(), node.connections())), (false, 0));
    fake.accept();
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(
        subscriber(&mut b, |node| (node.connected(), node.connections())),
        (false, 0),
        "accepted, no frame"
    );
    let mut hello = Vec::new();
    wire::append_hello(&mut hello, 7, "fake", 0, None);
    let (first, rest) = hello.split_at(hello.len() / 2);
    fake.send(first);
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(subscriber(&mut b, |node| (node.connected(), node.connections())), (false, 0), "half a frame");
    fake.send(rest);
    wait_for("the connection", || subscriber(&mut b, |node| node.connected()));
    assert_eq!(subscriber(&mut b, |node| node.connections()), 1);
}

/// The end of `timeout`, then the next attempt, wake the subscriber's thread, which sleeps 10 s at a time
#[test]
fn a_silent_publisher_times_out() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut fake = FakePublisher::new();
    let config = format!(
        "
nodes:
  - {{ type: TcpSubscriber, name: in, thread: net, params: {{ connect: '127.0.0.1:{}', timeout: 50ms, reconnect: \
         100ms, messages: {{ Quotes: md.Quote }} }} }}
",
        fake.port()
    );
    let _b = engine(1, &slow("net", config));
    fake.accept();
    let started = Instant::now();
    fake.closed();
    let closed = started.elapsed();
    assert!(
        closed >= Duration::from_millis(50) && closed < Duration::from_secs(2),
        "closed after {closed:?}"
    );
    let started = Instant::now();
    fake.accept();
    let again = started.elapsed();
    assert!(again >= Duration::from_millis(90) && again < Duration::from_secs(2), "again after {again:?}");
}

#[test]
fn a_message_of_another_type() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut fake = FakePublisher::new();
    let mut b = engine(1, &subscribing(fake.port(), "Tally", QUOTES_AND_BOOKS));
    fake.accept();
    let mut out = Vec::new();
    wire::append_hello(&mut out, 7, "fake", 0, None);
    wire::append_name(&mut out, 0, "Quotes", ThingMsg::INFO);
    wire::append_message(&mut out, 1, 0, 0, bytemuck::bytes_of(&ThingMsg { x: 1 }), 0);
    quote(&mut out, 2, 1); // the name 0 is still a Thing
    wire::append_name(&mut out, 1, "Quotes", QuoteV2Msg::INFO);
    let record = QuoteV2Msg { seq: 1, bid: 10, ask: 0 };
    wire::append_message(&mut out, 3, 1, 1, bytemuck::bytes_of(&record), 0);
    fake.send(&out);
    wait_for("the quote", || counts(&mut b).0 == 1);
    assert_eq!(counts(&mut b), (1, 0, 0, 0, 1), "the Things are not published, nor dropped");
}

#[test]
fn config_errors() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let node = |node_type: &str, thread: &str, params: &str| {
        format!(
            "nodes:\n  - {{ type: Feed, name: feed, thread: feed, params: {{ count: 1 }} }}\n  - {{ type: {node_type}, \
             name: n{thread}, params: {{ {params} }} }}"
        )
    };
    let column = |config: &str, text: &str| config.lines().nth(2).unwrap().find(text).unwrap() + 1;
    let publisher = node("TcpPublisher", "", "listen: 'localhost:0', messages: [Quotes]");
    assert_eq!(
        config_error(&publisher),
        "node n, new: a.yaml:3:5: a TcpPublisher sends from a thread of its own, not one that publishes its \
         messages: give the node a thread"
    );
    let large = "listen: 'localhost:0', messages: [Quotes], sendBuffer: 2147483648";
    let large = node("TcpPublisher", ", thread: out", large);
    assert_eq!(
        config_error(&large),
        format!(
            "node n, new: a.yaml:3:{}: sendBuffer: at most 2147483647 bytes",
            column(&large, "2147483648")
        )
    );
    let later = node(
        "TcpPublisher",
        ", thread: out",
        "listen: 'localhost:0', messages: [Quotes], fullDisruptorReport: 1",
    );
    assert_eq!(
        config_error(&later),
        format!("node n, new: a.yaml:3:{}: fullDisruptorReport is not there yet", column(&later, "1 }"))
    );
    let late = node(
        "TcpPublisher",
        ", thread: out",
        "listen: 'localhost:0', messages: [Quotes], conflate: true, conflateAfter: 65536, maxClientBuffer: 65536",
    );
    assert_eq!(
        config_error(&late),
        format!(
            "node n, new: a.yaml:3:{}: conflateAfter (65536 bytes) must be below maxClientBuffer (65536): the \
             subscriber would be disconnected first",
            column(&late, "65536,")
        )
    );
    let default = node(
        "TcpPublisher",
        ", thread: out",
        "listen: 'localhost:0', messages: [Quotes], conflate: true, maxClientBuffer: 1024",
    );
    assert_eq!(
        config_error(&default),
        format!(
            "node n, new: a.yaml:3:{}: conflateAfter (1048576 bytes) must be below maxClientBuffer (1024): the \
             subscriber would be disconnected first",
            column(&default, "true")
        )
    );
    let negative =
        node("TcpSubscriber", ", thread: net", "connect: 'localhost:9', messages: {}, receiveBuffer: -1");
    assert_eq!(
        config_error(&negative),
        format!(
            "node n, new: a.yaml:3:{}: invalid value: integer `-1`, expected u64",
            column(&negative, "-1")
        )
    );
    let large = node(
        "TcpSubscriber",
        ", thread: net",
        "connect: 'localhost:9', messages: {}, receiveBuffer: 2147483648",
    );
    assert_eq!(
        config_error(&large),
        format!(
            "node n, new: a.yaml:3:{}: receiveBuffer: at most 2147483647 bytes",
            column(&large, "2147483648")
        )
    );
    let address = node("TcpPublisher", ", thread: out", "listen: 'nowhere', messages: [Quotes]");
    assert!(
        config_error(&address).starts_with(&format!(
            "node n, new: a.yaml:3:{}: listen: nowhere is not host:port",
            column(&address, "'nowhere'")
        )),
        "{}",
        config_error(&address)
    );
    let unknown =
        node("TcpSubscriber", ", thread: net", "connect: 'localhost:9', messages: { Quotes: md.Nope }");
    assert_eq!(
        config_error(&unknown),
        format!("node n, new: a.yaml:3:{}: unknown message type md.Nope", column(&unknown, "md.Nope"))
    );
    let typo = node("TcpSubscriber", ", thread: net", "connect: 'localhost:9', messages: {}, reconect: 1s");
    assert!(config_error(&typo).contains("unknown field `reconect`"), "{}", config_error(&typo));
    let list = node("TcpSubscriber", ", thread: net", "connect: 'localhost:9', messages: [Quotes]");
    assert_eq!(
        config_error(&list),
        format!(
            "node n, new: a.yaml:3:{}: messages: a map from message names to their types",
            column(&list, "[Quotes]")
        )
    );
    let in_use = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = in_use.local_addr().unwrap().port();
    let taken =
        node("TcpPublisher", ", thread: out", &format!("listen: '127.0.0.1:{port}', messages: [Quotes]"));
    assert!(
        config_error(&taken)
            .starts_with(&format!("node n, pre_start_receive: can't listen on 127.0.0.1:{port}")),
        "{}",
        config_error(&taken)
    );
}
