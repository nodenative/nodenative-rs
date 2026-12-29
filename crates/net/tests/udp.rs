//! UdpPublisher and UdpSubscriber: two engines in one process, or one of them and a plain UDP socket. The cases of
//! `Udp`, `UdpLargeDatagrams`, `UdpDatagramTooLarge`, `LossShownAtOnce`, `UdpLargeMessagesInParts`, `UdpParts`,
//! `UdpGaps`, `UdpMulticast`, `UdpLateSubscriber` and `UdpRecovery` of the C++ nodenative, and more.

use std::cell::{Cell, RefCell};
use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream, UdpSocket};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nodenative::config::parse_yaml;
use nodenative::net::{UdpPublisher, UdpSubscriber, add_nodes, wire};
use nodenative::{
    Engine, Flex, MainSymbol, Node, NodeContext, NodeResult, Publisher, Record, Registry, SymbolId,
    SymbolIdOf, element, message, symbol,
};
use serde::Deserialize;

#[message("md.Quote", version = 1)]
struct QuoteMsg {
    seq: u64,
    bid: i64,
}

#[message("md.Quote", version = 2)]
struct QuoteV2Msg {
    seq: u64,
    bid: i64,
    ask: i64,
}

#[element]
struct Level {
    price: i64,
}

#[message("md.Book", version = 1, arrays(levels: Level))]
struct BookMsg {
    seq: u64,
}

/// A symbol of two levels: the feed adds it by its name, the test fills the currency
#[symbol("test.Stock", version = 1)]
struct StockSym {
    #[parent]
    h: MainSymbol,
    currency: u64,
}

/// The tests share TO_SEND, and ports
static SERIAL: Mutex<()> = Mutex::new(());
/// The feed publishes quotes up to this one
static TO_SEND: AtomicU64 = AtomicU64::new(0);
/// The last quote that the feed published, and its book
static FED: AtomicU64 = AtomicU64::new(0);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FeedParams {
    /// Of the books, every tenth quote; none for 0
    #[serde(default)]
    levels: u32,
    /// Symbols S0, S1... of the table `main`, rather than IDs 0, 1...
    #[serde(default)]
    table: bool,
    /// How many: 5 by default
    #[serde(default = "five")]
    symbols: u64,
}

fn five() -> u64 {
    5
}

/// Publishes quotes of version 2 up to TO_SEND: quote `seq` for symbol `seq % symbols`, bid `10 * seq`, ask `bid + 1`;
/// and with every tenth a book of `levels` levels, priced 0, 1, 2...
struct FeedNode {
    levels: u32,
    symbols: Vec<SymbolId>,
    sent: Cell<u64>,
    quotes: Publisher<QuoteV2Msg, MainSymbol>,
    books: Publisher<Flex<BookMsg>, MainSymbol>,
    book: RefCell<Box<Flex<BookMsg>>>,
}

impl Node for FeedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let FeedParams { levels, table, symbols } = ctx.params()?;
        let symbols = if table {
            let table = ctx.symbol_table::<MainSymbol>()?;
            (0..symbols)
                .map(|k| table.get_index(&MainSymbol::new(&format!("S{k}")).unwrap()))
                .collect::<Result<_, _>>()?
        } else {
            (0..symbols).map(SymbolId).collect()
        };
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
        let symbol = self.symbols[(seq % self.symbols.len() as u64) as usize];
        let bid = 10 * seq as i64;
        self.quotes.publish(SymbolIdOf::new(symbol), &QuoteV2Msg { seq, bid, ask: bid + 1 }).unwrap();
        if self.levels != 0 && seq.is_multiple_of(10) {
            let mut book = self.book.borrow_mut();
            book.clear();
            book.seq = seq;
            for price in 0..self.levels {
                book.array_mut(BookMsg::LEVELS).push(Level { price: i64::from(price) }).unwrap();
            }
            self.books.publish(SymbolIdOf::new(symbol), &book).unwrap();
        }
        FED.store(seq, Ordering::Release);
        true
    }
}

/// Keeps the quotes it gets as version 1, and the books
#[derive(Default)]
struct RecorderNode {
    /// seq, symbol, bid
    quotes: RefCell<Vec<(u64, SymbolId, i64)>>,
    /// seq, and whether its levels were priced 0, 1, 2...
    books: RefCell<Vec<(u64, usize, bool)>>,
}

impl Node for RecorderNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe::<_, MainSymbol>("Quotes", |node: &Self, symbol, quote: &QuoteMsg| {
            node.quotes.borrow_mut().push((quote.seq, symbol.id, quote.bid));
        })?;
        ctx.subscribe::<_, MainSymbol>("Books", |node: &Self, _, book: &Flex<BookMsg>| {
            let levels = book.array(BookMsg::LEVELS);
            let right = levels.iter().enumerate().all(|(at, level)| level.price == at as i64);
            node.books.borrow_mut().push((book.seq, levels.len(), right));
        })?;
        Ok(Self::default())
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry.add_message::<QuoteV2Msg>().unwrap().add_message::<Flex<BookMsg>>().unwrap();
    registry.add_symbol::<StockSym>().unwrap();
    registry.add_node::<FeedNode>("Feed").unwrap().add_node::<RecorderNode>("Recorder").unwrap();
    add_nodes(&mut registry).unwrap();
    registry
}

fn engine(config: &str) -> Engine {
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(config, "a.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    engine
}

fn config_error(config: &str) -> String {
    let mut engine = Engine::new(registry());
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

fn quotes(engine: &mut Engine) -> Vec<(u64, SymbolId, i64)> {
    engine.with_node("recorder", |node: &RecorderNode| node.quotes.borrow().clone()).unwrap()
}

fn books(engine: &mut Engine) -> Vec<(u64, usize, bool)> {
    engine.with_node("recorder", |node: &RecorderNode| node.books.borrow().clone()).unwrap()
}

/// A publishing engine: a feed, and a UdpPublisher of its quotes and books to `address`
fn publishing(address: &str, feed: &str, params: &str) -> String {
    format!(
        "
symbols: [{{ type: main, capacity: 16 }}]
nodes:
  - {{ type: Feed, name: feed, thread: feed, params: {{ {feed} }} }}
  - {{ type: UdpPublisher, name: out, thread: out, params: {{ address: '{address}', messages: [Quotes, Books]{params} \
         }} }}
"
    )
}

/// A subscribing engine: a UdpSubscriber on `address`, and a recorder on its thread
fn subscribing(address: &str, levels: u32, params: &str) -> String {
    format!(
        "
symbols: [{{ type: main, capacity: 16 }}]
nodes:
  - {{ type: UdpSubscriber, name: in, thread: net, params: {{ address: '{address}', messages: {{ Quotes: md.Quote, \
         Books: {{ type: md.Book, capacities: [{levels}] }} }}{params} }} }}
  - {{ type: Recorder, name: recorder, thread: net }}
"
    )
}

/// The feed publishes up to `last`, then waits until it has
fn send_up_to(publishing: &mut Engine, last: u64, messages: u64) {
    TO_SEND.store(last, Ordering::Release);
    wait_for("the feed", || publisher(publishing, |node| node.sent()) == messages);
}

#[test]
fn messages_over_udp() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    let mut b = engine(&subscribing("127.0.0.1:0", 4, ""));
    let port = subscriber(&mut b, |node| node.port());
    assert_ne!(port, 0);
    let mut a = engine(&publishing(&format!("127.0.0.1:{port}"), "levels: 3", ", maxDatagram: 200"));
    // 100 quotes and 10 books at a time: no burst beyond the receive buffer of the system
    for round in 1..=10 {
        send_up_to(&mut a, 100 * round, 110 * round);
        wait_for("the messages", || counts(&mut b).0 == 110 * round);
    }
    assert_eq!(counts(&mut b), (1100, 0, 0, 0));
    let quotes = quotes(&mut b);
    let expected: Vec<_> = (1..=1000).map(|seq| (seq, SymbolId(seq % 5), 10 * seq as i64)).collect();
    assert_eq!(quotes, expected, "in order, of version 1, with the IDs of the feed");
    let expected: Vec<_> = (1..=100).map(|k| (10 * k, 3, true)).collect();
    assert_eq!(books(&mut b), expected);
    assert_eq!(publisher(&mut a, |node| (node.lost_datagrams(), node.send_error())), (0, None));
    a.stop().unwrap();
    b.stop().unwrap();
}

/// A `sendBuffer` and a `receiveBuffer` of 0 are the system's default, as in C++: macOS refuses a buffer of 0 bytes
#[test]
fn buffers_of_0_bytes() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    let mut b = engine(&subscribing("127.0.0.1:0", 4, ", receiveBuffer: 0"));
    let port = subscriber(&mut b, |node| node.port());
    let mut a = engine(&publishing(&format!("127.0.0.1:{port}"), "levels: 3", ", sendBuffer: 0"));
    send_up_to(&mut a, 100, 110);
    wait_for("the messages", || counts(&mut b).0 == 110);
    assert_eq!(counts(&mut b), (110, 0, 0, 0));
    a.stop().unwrap();
    b.stop().unwrap();
}

/// A subscriber that starts after the publisher sent its Names and Symbols gets them in the next announcement: it
/// starts with the first message it can publish, without gaps
#[test]
fn a_late_subscriber_gets_the_names_and_symbols() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    let port = UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port(); // free once dropped
    let address = format!("127.0.0.1:{port}");
    let mut a = engine(&publishing(&address, "table: true", ", symbols: main, announce: 20ms"));
    send_up_to(&mut a, 5, 5); // nobody receives them: every symbol is sent
    let mut b = engine(&subscribing(&address, 4, ", symbols: main"));
    let mut last = 5;
    wait_for("the quotes", || {
        last += 1;
        send_up_to(&mut a, last, last);
        std::thread::sleep(Duration::from_millis(5));
        quotes(&mut b).len() >= 5
    });
    let (received, _, gaps, invalid) = counts(&mut b);
    assert_eq!((gaps, invalid), (0, 0), "it starts at the first message it can read");
    let quotes = quotes(&mut b);
    assert_eq!(quotes.len() as u64, received);
    let first = quotes[0].0;
    assert!(first > 5, "the first quote sent after it started: {first}");
    let table = b.symbol_table::<MainSymbol>().unwrap();
    for (at, &(seq, symbol, _)) in quotes.iter().enumerate() {
        assert_eq!(seq, first + at as u64);
        assert_eq!(table.at(symbol).name(), format!("S{}", seq % 5), "quote {seq}");
    }
    a.stop().unwrap();
    b.stop().unwrap();
}

/// A symbol that the publisher's table fills after it was sent goes again with its next message, and in the next
/// announcement even without one; a subscriber that starts later gets it filled from the announcements
#[test]
fn symbols_filled_later_go_again() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    let port = UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port(); // free once dropped
    let address = format!("127.0.0.1:{port}");
    let stocks = |config: String| config.replace("main", "test.Stock");
    let mut b = engine(&stocks(subscribing(&address, 4, ", symbols: main")));
    let mut a = engine(&stocks(publishing(&address, "table: true", ", symbols: main, announce: 20ms")));
    let filled = |engine: &mut Engine| -> Vec<(bool, u64)> {
        let table = engine.symbol_table::<StockSym>().unwrap();
        (0..5)
            .map(|k| {
                let name = MainSymbol::new(&format!("S{k}")).unwrap();
                let key = StockSym { h: name, currency: 0 };
                table.find(&key).map_or((false, 0), |id| (table.filled(id), table.at(id).currency))
            })
            .collect()
    };
    send_up_to(&mut a, 5, 5);
    wait_for("the quotes", || counts(&mut b).0 == 5);
    assert_eq!(filled(&mut b), [(false, 0); 5], "their names only");

    // S1 is filled, then quoted; S3 is filled, and not quoted
    let table = a.symbol_table::<StockSym>().unwrap();
    let fill = |k: u64| {
        table.get_index(&StockSym { h: MainSymbol::new(&format!("S{k}")).unwrap(), currency: 100 + k })
    };
    fill(1).unwrap();
    send_up_to(&mut a, 6, 6);
    wait_for("the quote", || counts(&mut b).0 == 6);
    assert_eq!(filled(&mut b)[1], (true, 101));
    fill(3).unwrap();
    wait_for("the next announcement", || filled(&mut b)[3] == (true, 103));
    let expected = [(false, 0), (true, 101), (false, 0), (true, 103), (false, 0)];
    assert_eq!(filled(&mut b), expected);
    b.stop().unwrap();

    // Another subscriber on the same port: the frames of the announcements
    let mut c = engine(&stocks(subscribing(&address, 4, ", symbols: main")));
    let mut last = 6;
    wait_for("the quotes", || {
        last += 1;
        send_up_to(&mut a, last, last);
        std::thread::sleep(Duration::from_millis(5));
        quotes(&mut c).len() >= 5
    });
    assert_eq!(filled(&mut c), expected);
    a.stop().unwrap();
    c.stop().unwrap();
}

fn quote(out: &mut Vec<u8>, sequence: u64, seq: u64) {
    let record = QuoteV2Msg { seq, bid: 10 * seq as i64, ask: 0 };
    wire::append_message(out, sequence, 0, seq % 5, bytemuck::bytes_of(&record), 0);
}

/// Datagrams of fake publishers: each has its own sequence
#[test]
fn gaps_late_and_wrong_datagrams() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut b = engine(&subscribing("127.0.0.1:0", 4, ""));
    let to = format!("127.0.0.1:{}", subscriber(&mut b, |node| node.port()));
    let send = |from: &UdpSocket, frames: &dyn Fn(&mut Vec<u8>)| {
        let mut datagram = Vec::new();
        frames(&mut datagram);
        from.send_to(&datagram, &to).unwrap();
    };
    let one = UdpSocket::bind("127.0.0.1:0").unwrap();
    send(&one, &|out| {
        wire::append_hello(out, 7, "one", 0, None);
        wire::append_name(out, 0, "Quotes", QuoteV2Msg::INFO);
        quote(out, 1, 1);
    });
    wait_for("the first quote", || counts(&mut b).0 == 1);
    for sequence in [2, 5, 4, 6] {
        send(&one, &|out| quote(out, sequence, sequence)); // 3 and 4 lost, then 4 too late
    }
    wait_for("the quotes", || counts(&mut b).0 == 4 && counts(&mut b).1 == 1);
    assert_eq!(counts(&mut b), (4, 1, 2, 0));
    assert_eq!(subscriber(&mut b, |node| node.heartbeats()), 0);
    send(&one, &|out| wire::append_heartbeat(out, 9, 0)); // 7, 8 and 9 lost
    wait_for("the heartbeat", || counts(&mut b).2 == 5);
    assert_eq!(subscriber(&mut b, |node| node.heartbeats()), 1);
    send(&one, &|out| quote(out, 10, 10));
    wait_for("the quote", || counts(&mut b).0 == 5);

    // Another publisher, with its own numbers: from 1 again
    let two = UdpSocket::bind("127.0.0.1:0").unwrap();
    send(&two, &|out| {
        wire::append_hello(out, 8, "two", 0, None);
        wire::append_name(out, 3, "Quotes", QuoteV2Msg::INFO);
        wire::append_message(out, 1, 3, 1, bytemuck::bytes_of(&QuoteV2Msg { seq: 100, bid: 1, ask: 0 }), 0);
    });
    wait_for("the quote of two", || counts(&mut b).0 == 6);
    send(&one, &|out| quote(out, 11, 11));
    wait_for("the quote of one", || counts(&mut b).0 == 7);
    assert_eq!(counts(&mut b), (7, 1, 5, 0), "no gap between the publishers");
    let seqs: Vec<u64> = quotes(&mut b).iter().map(|&(seq, _, _)| seq).collect();
    assert_eq!(seqs, [1, 2, 5, 6, 10, 100, 11]);

    send(&one, &|out| quote(out, 12, 12));
    send(&two, &|out| wire::append_message(out, 2, 1, 0, &[0; 8], 0)); // name 1 was never announced
    wait_for("the drop", || counts(&mut b).1 == 2);
    one.send_to(b"not frames", &to).unwrap();
    wait_for("the invalid datagram", || counts(&mut b).3 == 1);
    let mut cut = Vec::new();
    quote(&mut cut, 13, 13);
    one.send_to(&cut[..cut.len() - 8], &to).unwrap(); // a frame that ends past the datagram
    wait_for("the cut datagram", || counts(&mut b).3 == 2);
    let wrong = wire::Header { size: 20, kind: 4, flags: 0, sequence: 14 }; // not a multiple of 8
    one.send_to(bytemuck::bytes_of(&wrong), &to).unwrap();
    wait_for("the wrong header", || counts(&mut b).3 == 3);
    send(&one, &|out| wire::append_name(out, 1 << 16, "Quotes", QuoteV2Msg::INFO)); // past the name numbers
    wait_for("the wrong name", || counts(&mut b).3 == 4);
    assert_eq!(counts(&mut b), (8, 2, 5, 4));
    b.stop().unwrap();
}

/// Within a session, an index of the publisher keeps the symbol it had: an announcement sends the Symbol frames again,
/// and the subscriber reads them once. A new session starts again.
#[test]
fn a_symbol_index_keeps_its_symbol_for_the_session() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut b = engine(&subscribing("127.0.0.1:0", 4, ", symbols: main"));
    let to = format!("127.0.0.1:{}", subscriber(&mut b, |node| node.port()));
    let one = UdpSocket::bind("127.0.0.1:0").unwrap();
    let send = |session: u64, sequence: u64, name: &str| {
        let mut out = Vec::new();
        wire::append_hello(&mut out, session, "one", 0, None);
        wire::append_name(&mut out, 0, "Quotes", QuoteV2Msg::INFO);
        let symbol = MainSymbol::new(name).unwrap();
        wire::append_symbol(&mut out, 0, MainSymbol::INFO, bytemuck::bytes_of(&symbol), 0);
        let quote = QuoteV2Msg { seq: sequence, bid: 0, ask: 0 };
        wire::append_message(&mut out, sequence, 0, 0, bytemuck::bytes_of(&quote), 0);
        one.send_to(&out, &to).unwrap();
    };
    let names = |b: &mut Engine| {
        let table = b.symbol_table::<MainSymbol>().unwrap();
        let names: Vec<String> =
            quotes(b).iter().map(|&(_, symbol, _)| table.at(symbol).name().into()).collect();
        (names, table.len())
    };
    send(7, 1, "AAA");
    wait_for("the first quote", || counts(&mut b).0 == 1);
    send(7, 2, "BBB"); // the same session: index 0 is still AAA
    wait_for("the second quote", || counts(&mut b).0 == 2);
    assert_eq!(names(&mut b), (vec!["AAA".into(), "AAA".into()], 1));
    send(8, 1, "BBB"); // a new session
    wait_for("the third quote", || counts(&mut b).0 == 3);
    assert_eq!(names(&mut b), (vec!["AAA".into(), "AAA".into(), "BBB".into()], 2));
    assert_eq!(counts(&mut b), (3, 0, 0, 0));
    b.stop().unwrap();
}

/// What a UdpPublisher sends: a Hello first, the Name before the first message of a name, datagrams of whole frames
/// within `maxDatagram`, the Hello and the Names again every `announce`, and heartbeats when idle
#[test]
fn datagrams_announcements_and_heartbeats() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    let address = format!("127.0.0.1:{}", socket.local_addr().unwrap().port());
    let params = ", maxDatagram: 120, announce: 50ms, heartbeat: 10ms";
    let mut a = engine(&publishing(&address, "", params));
    send_up_to(&mut a, 10, 10);
    // Each datagram: its frames, and their kinds and sequences
    let mut frames = Vec::new();
    let mut buffer = vec![0u64; 8192];
    let deadline = Instant::now() + Duration::from_secs(20);
    let (mut announced, mut heartbeats) = (0, 0);
    while announced < 2 || heartbeats < 2 {
        assert!(Instant::now() < deadline, "waited 20 s for the announcements and heartbeats");
        let bytes: &mut [u8] = bytemuck::cast_slice_mut(&mut buffer);
        let size = socket.recv(bytes).unwrap();
        assert!(size <= 120, "a datagram of {size} bytes");
        let mut offset = 0;
        let mut datagram = Vec::new();
        while let Some(frame) = wire::read_frame(&bytes[..size], &mut offset).unwrap() {
            datagram.push((frame.kind, frame.header.sequence));
        }
        assert_eq!(offset, size, "whole frames");
        match datagram[0].0 {
            wire::Kind::Hello if !frames.is_empty() => {
                assert_eq!(datagram[1..], [(wire::Kind::Name, 0)], "Hello, then the Name of Quotes");
                announced += 1;
            }
            wire::Kind::Heartbeat if announced > 0 => {
                assert_eq!(datagram, [(wire::Kind::Heartbeat, 0)]);
                heartbeats += 1;
            }
            _ => {}
        }
        frames.push(datagram);
    }
    // Heartbeats may come before the first quotes, which wait for a test that runs late
    let first: Vec<_> =
        frames.iter().flatten().filter(|frame| frame.0 != wire::Kind::Heartbeat).take(12).copied().collect();
    let mut expected = vec![(wire::Kind::Hello, 0), (wire::Kind::Name, 0)];
    expected.extend((1..=10).map(|sequence| (wire::Kind::Message, sequence)));
    assert_eq!(first, expected, "in {} datagrams", frames.len());
    assert!(frames.len() >= 4, "several datagrams of at most 120 bytes");
    a.stop().unwrap();
}

/// The timers wake the publisher's thread, which sleeps 10 s at a time: the announcements, each part of one after
/// `announceGap`, and the heartbeats. Nothing else wakes it.
#[test]
fn the_timers_wake_the_publisher() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // The kinds of the frames that come in `time`
    let receive = |socket: &UdpSocket, time: Duration| {
        let (mut kinds, mut buffer) = (Vec::new(), vec![0u64; 8192]);
        let end = Instant::now() + time;
        while let Some(left) = end.checked_duration_since(Instant::now()).filter(|left| !left.is_zero()) {
            socket.set_read_timeout(Some(left)).unwrap();
            let bytes: &mut [u8] = bytemuck::cast_slice_mut(&mut buffer);
            let Ok(size) = socket.recv(bytes) else { continue };
            let mut offset = 0;
            while let Some(frame) = wire::read_frame(&bytes[..size], &mut offset).unwrap() {
                kinds.push(frame.kind);
            }
        }
        kinds
    };
    // A Symbol frame of `MainSymbol` (16 + 32 + 64 bytes) in each datagram: an announcement in 4 parts
    let quiet = [", announce: 50ms, announceGap: 5ms, heartbeat: 1h", ", announce: 1h, heartbeat: 10ms"];
    for params in quiet {
        TO_SEND.store(0, Ordering::Release);
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let address = format!("127.0.0.1:{}", socket.local_addr().unwrap().port());
        let config = format!(
            "
symbols: [{{ type: main, capacity: 8 }}]
nodes:
  - {{ type: Feed, name: feed, thread: feed, params: {{ table: true, symbols: 3 }} }}
  - {{ type: UdpPublisher, name: out, thread: out, params: {{ address: '{address}', messages: [Quotes], symbols: \
             main, maxDatagram: 112{params} }} }}
"
        );
        let mut a = engine(&slow("out", config));
        send_up_to(&mut a, 3, 3);
        let kinds = receive(&socket, Duration::from_millis(400));
        let count = |kind| kinds.iter().filter(|&&each| each == kind).count();
        if params.contains("heartbeat: 1h") {
            // 8 announcements, after the first Hello: each with the 3 Symbols
            let hellos: Vec<usize> = (0..kinds.len()).filter(|&at| kinds[at] == wire::Kind::Hello).collect();
            assert!(hellos.len() >= 4, "{} Hellos in 400 ms: {kinds:?}", hellos.len());
            for pair in hellos[1..].windows(2) {
                let symbols =
                    kinds[pair[0]..pair[1]].iter().filter(|&&kind| kind == wire::Kind::Symbol).count();
                assert_eq!(symbols, 3, "an announcement: {:?}", &kinds[pair[0]..pair[1]]);
            }
            assert_eq!(count(wire::Kind::Heartbeat), 0);
        } else {
            // 40 heartbeats, after the first Hello
            assert!(
                count(wire::Kind::Heartbeat) >= 10,
                "{} heartbeats in 400 ms",
                count(wire::Kind::Heartbeat)
            );
            assert_eq!(count(wire::Kind::Hello), 1, "the first one only");
        }
        a.stop().unwrap();
    }
}

/// An announcement of many symbols: the Hello and the Names at once, then the Symbols a datagram at a time, at most one
/// every `announceGap`, between the messages, the same frames as the first time; the next one starts once it ended
#[test]
fn an_announcement_goes_between_the_messages() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    const SYMBOLS: u64 = 500;
    /// `announceGap`: the test reads a datagram in less, with ThreadSanitizer too, and its receive buffer holds the
    /// datagrams of about 15 ms (Linux caps it at `net.core.rmem_max`, 416 KB by default)
    const GAP: Duration = Duration::from_micros(30);
    /// Quotes after one for each symbol, one every 150 µs: at least these, for 60 ms
    const MORE: u64 = 400;
    /// Datagrams are read for that long after the first quotes: several announcements
    const WINDOW: Duration = Duration::from_millis(60);
    /// `maxDatagram`: a Symbol frame of `MainSymbol` (16 + 32 + 64 bytes) in each datagram of the announcement, whole
    const DATAGRAM: usize = 112;
    // Large enough for the datagrams that wait while the test is not running
    let socket = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::DGRAM, None).unwrap();
    socket.set_recv_buffer_size(4 << 20).unwrap();
    socket.bind(&"127.0.0.1:0".parse::<std::net::SocketAddr>().unwrap().into()).unwrap();
    let socket = UdpSocket::from(socket);
    socket.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    let address = format!("127.0.0.1:{}", socket.local_addr().unwrap().port());
    let started = Instant::now();
    let mut a = engine(&format!(
        "
symbols: [{{ type: main, capacity: {} }}]
nodes:
  - {{ type: Feed, name: feed, thread: feed, params: {{ table: true, symbols: {SYMBOLS} }} }}
  - {{ type: UdpPublisher, name: out, thread: out, params: {{ address: '{address}', messages: [Quotes, Books], \
         symbols: main, maxDatagram: {DATAGRAM}, announce: 1ms, announceGap: {}us }} }}
",
        2 * SYMBOLS,
        GAP.as_micros()
    ));
    // The frames in their order: kind, sequence, and the Symbol index and body
    let mut frames: Vec<(wire::Kind, u64, u64, Vec<u8>)> = Vec::new();
    let mut buffer = vec![0u64; 8192];
    // Until `done` is true of the frames of a datagram
    let mut receive_until = |frames: &mut Vec<(wire::Kind, u64, u64, Vec<u8>)>,
                             done: &mut dyn FnMut(&[_]) -> bool| {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            assert!(Instant::now() < deadline, "waited 20 s, {} frames", frames.len());
            let from = frames.len();
            let bytes: &mut [u8] = bytemuck::cast_slice_mut(&mut buffer);
            let size = socket.recv(bytes).unwrap();
            let mut offset = 0;
            while let Some(frame) = wire::read_frame(&bytes[..size], &mut offset).unwrap() {
                let (index, body) = match frame.kind {
                    wire::Kind::Symbol => (frame.symbol().unwrap().symbol.index, frame.body.to_vec()),
                    _ => (0, Vec::new()),
                };
                frames.push((frame.kind, frame.header.sequence, index, body));
            }
            if done(&frames[from..]) {
                return;
            }
        }
    };
    let message = |frames: &[(wire::Kind, u64, u64, Vec<u8>)], sequence| {
        frames.iter().any(|frame| frame.0 == wire::Kind::Message && frame.1 == sequence)
    };
    TO_SEND.store(SYMBOLS, Ordering::Release);
    receive_until(&mut frames, &mut |frames| message(frames, SYMBOLS));
    // The first time of each symbol, before its first message: an announcement may have started meanwhile
    let mut first: Vec<(u64, Vec<u8>)> = Vec::new();
    for frame in frames.iter().filter(|frame| frame.0 == wire::Kind::Symbol) {
        if first.iter().all(|(index, _)| *index != frame.2) {
            first.push((frame.2, frame.3.clone()));
        }
    }
    assert_eq!(first.len(), SYMBOLS as usize);
    // The announcements that follow have them all. Quotes go on meanwhile: the test may read datagrams that waited, so
    // they go by the clock, through several announcements, until one of them has some between its Symbols. A test that
    // ran late sends many at once, which may fall between two announcements.
    let after = frames.len();
    let quotes = Instant::now();
    let (mut last, mut hellos) = (false, 0);
    // Quotes between the Symbols of the announcements that ended, and of the one going on: after its last Symbol
    let (mut between, mut announcement, mut after_symbol) = (0, 0, None::<usize>);
    receive_until(&mut frames, &mut |frames| {
        let due = (quotes.elapsed().as_micros() / 150) as u64;
        TO_SEND.store(SYMBOLS + due, Ordering::Release);
        last |= message(frames, SYMBOLS + MORE);
        for frame in frames {
            match frame.0 {
                wire::Kind::Hello => {
                    between += announcement;
                    (announcement, after_symbol) = (0, None);
                    hellos += 1;
                }
                wire::Kind::Symbol if hellos > 0 => announcement += after_symbol.replace(0).unwrap_or(0),
                wire::Kind::Message => {
                    if let Some(count) = &mut after_symbol {
                        *count += 1;
                    }
                }
                _ => {}
            }
        }
        last && hellos >= 3 && between > 0 && quotes.elapsed() >= WINDOW
    });
    let elapsed = started.elapsed();
    let hellos: Vec<usize> = (after..frames.len()).filter(|&at| frames[at].0 == wire::Kind::Hello).collect();
    let mut between = 0;
    for pair in hellos.windows(2) {
        let announcement = &frames[pair[0]..pair[1]];
        let symbols: Vec<(u64, Vec<u8>)> = announcement
            .iter()
            .filter(|frame| frame.0 == wire::Kind::Symbol)
            .map(|frame| (frame.2, frame.3.clone()))
            .collect();
        assert!(
            symbols == first,
            "an announcement of {} Symbols, not the {SYMBOLS} of the first time",
            symbols.len()
        );
        let from = announcement.iter().position(|frame| frame.0 == wire::Kind::Symbol).unwrap();
        let to = announcement.iter().rposition(|frame| frame.0 == wire::Kind::Symbol).unwrap();
        between += announcement[from..to].iter().filter(|frame| frame.0 == wire::Kind::Message).count();
    }
    assert!(between > 0, "quotes between the Symbols of {} announcements", hellos.len() - 1);
    // An announcement: at least GAP between its parts, each of whole frames within DATAGRAM bytes
    let sizes = first.iter().map(|(_, body)| size_of::<wire::Header>() + body.len());
    let part = sizes.clone().max().unwrap().max(DATAGRAM);
    let least = GAP * (sizes.sum::<usize>().div_ceil(part) - 1) as u32;
    assert!(
        least * (hellos.len() - 1) as u32 <= elapsed,
        "{} announcements of at least {least:?} in {elapsed:?}",
        hellos.len() - 1
    );
    assert_eq!(publisher(&mut a, |node| node.lost_datagrams()), 0);
    a.stop().unwrap();
}

/// Datagrams of 32 KB: macOS refuses one above 9216 bytes unless sendBuffer is larger
#[test]
fn large_datagrams() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    let mut b = engine(&subscribing("127.0.0.1:0", 4096, ", receiveBuffer: 1048576"));
    let port = subscriber(&mut b, |node| node.port());
    let params = ", maxDatagram: 60000, sendBuffer: 262144";
    let mut a = engine(&publishing(&format!("127.0.0.1:{port}"), "levels: 4000", params));
    for book in 1..=20 {
        send_up_to(&mut a, 10 * book, 11 * book); // one book at a time
        wait_for("the book", || counts(&mut b).0 == 11 * book);
    }
    assert_eq!(counts(&mut b), (220, 0, 0, 0));
    assert!(books(&mut b).iter().all(|&(_, levels, right)| levels == 4000 && right));
    assert_eq!(publisher(&mut a, |node| (node.lost_datagrams(), node.send_error())), (0, None));
    a.stop().unwrap();
    b.stop().unwrap();
}

/// A datagram the system refuses for another reason than a full buffer: lost, and the publisher says why. Then one
/// heartbeat, at once. Only macOS refuses a datagram of 32 KB, with its default sendBuffer.
#[cfg(target_os = "macos")]
#[test]
fn a_datagram_too_large() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let address = format!("127.0.0.1:{}", socket.local_addr().unwrap().port());
    let params = ", maxDatagram: 65507, heartbeat: 10s"; // a frame up to 65507 bytes goes whole
    let mut a = engine(&publishing(&address, "levels: 4000", params));
    send_up_to(&mut a, 9, 9);
    assert_eq!(publisher(&mut a, |node| (node.lost_datagrams(), node.send_error())), (0, None));
    // Quote 10 and a book of 32 KB, above macOS's 9216 bytes, which the publisher's thread takes together: they go in
    // one datagram, both lost. Without the wait, they came together or apart, by the speed of the threads.
    publisher(&mut a, |_| {
        TO_SEND.store(10, Ordering::Release);
        let deadline = Instant::now() + Duration::from_secs(20);
        while FED.load(Ordering::Acquire) < 10 {
            assert!(Instant::now() < deadline, "waited 20 s for the feed");
            std::thread::sleep(Duration::from_millis(1));
        }
    });
    wait_for("the feed", || publisher(&mut a, |node| node.sent()) == 11);
    wait_for("the lost datagram", || publisher(&mut a, |node| node.lost_datagrams()) == 1);
    assert_eq!(publisher(&mut a, |node| node.send_error()), Some(libc::EMSGSIZE));
    send_up_to(&mut a, 11, 12); // quote 11, message 12
    std::thread::sleep(Duration::from_millis(10));
    assert_eq!(publisher(&mut a, |node| node.lost_datagrams()), 1, "the next ones are sent");
    let mut buffer = [0u8; 2048];
    socket.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    let (mut sequences, mut heartbeats) = (Vec::new(), Vec::new());
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut read = |sequences: &mut Vec<u64>, heartbeats: &mut Vec<u64>| -> bool {
        let Ok(size) = socket.recv(&mut buffer) else { return false };
        let mut offset = 0;
        while let Some(frame) = wire::read_frame(&buffer[..size], &mut offset).unwrap() {
            match frame.kind {
                wire::Kind::Message => sequences.push(frame.header.sequence),
                wire::Kind::Heartbeat => heartbeats.push(frame.heartbeat().unwrap().last_sequence),
                _ => {}
            }
        }
        true
    };
    while sequences.last() != Some(&12) {
        assert!(Instant::now() < deadline, "waited 20 s for message 12: {sequences:?}");
        read(&mut sequences, &mut heartbeats);
    }
    socket.set_read_timeout(Some(Duration::from_millis(50))).unwrap();
    let quiet = Instant::now() + Duration::from_millis(200);
    while Instant::now() < quiet && read(&mut sequences, &mut heartbeats) {} // until nothing comes for 50 ms
    assert_eq!(sequences, [1, 2, 3, 4, 5, 6, 7, 8, 9, 12], "quote 10 and the book, 11, lost");
    assert!(heartbeats == [11] || heartbeats == [12], "one heartbeat after the loss: {heartbeats:?}");
    a.stop().unwrap();
}

/// A loss the publisher knows about sends the heartbeat at the next check: the subscriber counts the gap at once, not
/// a heartbeat interval later. Only macOS refuses a datagram of 32 KB, a loss sure to be the last message.
#[cfg(target_os = "macos")]
#[test]
fn a_loss_is_shown_at_once() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    let mut b = engine(&subscribing("127.0.0.1:0", 4000, ""));
    let port = subscriber(&mut b, |node| node.port());
    let params = ", maxDatagram: 65507, heartbeat: 10s"; // a frame up to 65507 bytes goes whole
    let mut a = engine(&publishing(&format!("127.0.0.1:{port}"), "levels: 4000", params));
    send_up_to(&mut a, 9, 9);
    wait_for("the quotes", || counts(&mut b).0 == 9);
    send_up_to(&mut a, 10, 11); // quote 10, and a book of 32 KB: above macOS's 9216 bytes
    wait_for("the lost datagram", || publisher(&mut a, |node| node.lost_datagrams()) == 1);
    let lost = Instant::now();
    while counts(&mut b).2 == 0 {
        assert!(lost.elapsed() < Duration::from_secs(1), "the heartbeat waits out its 10 s");
        std::thread::sleep(Duration::from_millis(1));
    }
    let (received, dropped, gaps, invalid) = counts(&mut b);
    assert_eq!(
        (received + gaps, dropped, invalid),
        (11, 0, 0),
        "the book lost, with quote 10 if they went together"
    );
    a.stop().unwrap();
    b.stop().unwrap();
}

/// A frame larger than maxDatagram goes in Parts, each in a datagram: no IP fragments, and no size limit but the
/// subscriber's capacities. With the smallest maxDatagram, 64 bytes, the Symbols go in Parts too, and the quotes whole.
#[test]
fn large_messages_in_parts() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // Books of 128 KB, above the largest UDP datagram: about 95 Parts each
    for (max_datagram, levels) in [(1400, 16384), (64, 4)] {
        TO_SEND.store(0, Ordering::Release);
        let mut b = engine(&subscribing("127.0.0.1:0", levels, ", symbols: main, receiveBuffer: 4194304"));
        let port = subscriber(&mut b, |node| node.port());
        let params = format!(", symbols: main, maxDatagram: {max_datagram}, sendBuffer: 4194304");
        let feed = format!("levels: {levels}, table: true");
        let mut a = engine(&publishing(&format!("127.0.0.1:{port}"), &feed, &params));
        for book in 1..=3 {
            send_up_to(&mut a, 10 * book, 11 * book); // one book at a time
            wait_for("the book", || counts(&mut b).0 == 11 * book);
        }
        assert_eq!(counts(&mut b), (33, 0, 0, 0), "maxDatagram {max_datagram}");
        let books = books(&mut b);
        assert_eq!(books.len(), 3);
        assert!(books.iter().all(|&(_, size, right)| size == levels as usize && right), "{books:?}");
        let table = b.symbol_table::<MainSymbol>().unwrap();
        for (seq, symbol, _) in quotes(&mut b) {
            assert_eq!(table.at(symbol).name(), format!("S{}", seq % 5), "quote {seq}");
        }
        assert_eq!(publisher(&mut a, |node| (node.lost_datagrams(), node.send_error())), (0, None));
        a.stop().unwrap();
        b.stop().unwrap();
    }
}

/// Parts, sent by hand to a subscriber: a frame comes when all its pieces came in order; a piece lost or out of order
/// loses it, and the next message shows the gap
#[test]
fn parts_by_hand() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut b = engine(&subscribing("127.0.0.1:0", 4, ""));
    let to = format!("127.0.0.1:{}", subscriber(&mut b, |node| node.port()));
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let send = |datagram: &[u8]| {
        socket.send_to(datagram, &to).unwrap();
    };
    let mut id = 0;
    // The Parts of a frame in pieces of 16 bytes, one datagram each
    let mut parts = |whole: &[u8]| {
        id += 1;
        let mut parts = Vec::new();
        let mut offset = 0;
        while (offset as usize) < whole.len() {
            let mut part = Vec::new();
            offset += wire::append_part(&mut part, id, whole, offset, 48);
            parts.push(part);
        }
        parts
    };
    let message = |sequence: u64| {
        let mut frame = Vec::new();
        quote(&mut frame, sequence, sequence);
        frame
    };
    let mut hello = Vec::new();
    wire::append_hello(&mut hello, 7, "test", 0, None);
    send(&hello);
    let mut name = Vec::new(); // the Name too may come in Parts
    wire::append_name(&mut name, 0, "Quotes", QuoteV2Msg::INFO);
    parts(&name).iter().for_each(|piece| send(piece));
    parts(&message(1)).iter().for_each(|piece| send(piece));
    wait_for("quote 1", || counts(&mut b).0 == 1);
    let second = parts(&message(2));
    assert_eq!(second.len(), 4);
    send(&second[0]); // the second piece lost
    send(&second[2]);
    send(&second[1]); // too late
    let third = parts(&message(3));
    send(&third[1]); // out of order
    send(&third[0]);
    third[2..].iter().for_each(|piece| send(piece));
    parts(&message(4)).iter().for_each(|piece| send(piece));
    wait_for("quote 4", || counts(&mut b).0 == 2);
    assert_eq!(counts(&mut b), (2, 0, 2, 0), "2 and 3 lost");
    send(&second[0]); // a piece of a frame before: starts it again, alone
    parts(&message(5)).iter().for_each(|piece| send(piece));
    wait_for("quote 5", || counts(&mut b).0 == 3);
    let seqs: Vec<u64> = quotes(&mut b).iter().map(|&(seq, _, _)| seq).collect();
    assert_eq!(seqs, [1, 4, 5]);
    assert_eq!(counts(&mut b), (3, 0, 2, 0));

    // Pieces of one frame with two sizes; Parts that make a Part
    let sixth = parts(&message(6));
    send(&sixth[0]);
    let mut other = sixth[1].clone();
    other[24..28].copy_from_slice(&64u32.to_le_bytes()); // 56 bytes in the first
    send(&other);
    wait_for("the other size", || counts(&mut b).3 == 1);
    let mut nested = Vec::new();
    wire::append_part(&mut nested, 99, &sixth[0], 0, 4096);
    parts(&nested).iter().for_each(|piece| send(piece));
    wait_for("the Part in Parts", || counts(&mut b).3 == 2);
    assert_eq!(counts(&mut b), (3, 0, 2, 2));
    b.stop().unwrap();
}

#[test]
fn multicast() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    let group = ", interface: 127.0.0.1";
    let mut b = Engine::new(registry());
    b.configure(&parse_yaml(&subscribing("239.255.42.42:0", 4, group), "a.yaml").unwrap()).unwrap();
    if let Err(e) = b.start() {
        eprintln!("no multicast on this host: {e}");
        return;
    }
    let port = subscriber(&mut b, |node| node.port());
    let mut a = engine(&publishing(&format!("239.255.42.42:{port}"), "", group));
    send_up_to(&mut a, 1, 1);
    let deadline = Instant::now() + Duration::from_secs(2);
    while counts(&mut b).0 == 0 {
        if Instant::now() > deadline {
            eprintln!("multicast doesn't loop back on this host");
            return;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(counts(&mut b), (1, 0, 0, 0));
    a.stop().unwrap();
    b.stop().unwrap();
}

#[test]
fn config_errors() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let node = |node_type: &str, thread: &str, params: &str| {
        format!(
            "nodes:\n  - {{ type: Feed, name: feed, thread: feed }}\n  - {{ type: {node_type}, name: n{thread}, \
             params: {{ {params} }} }}\nsymbols: [{{ type: main, capacity: 16 }}]"
        )
    };
    let column = |config: &str, text: &str| config.lines().nth(2).unwrap().find(text).unwrap() + 1;
    let publisher = node("UdpPublisher", "", "address: '127.0.0.1:9', messages: [Quotes]");
    assert_eq!(
        config_error(&publisher),
        "node n, new: a.yaml:3:5: a UdpPublisher sends from a thread of its own, not one that publishes its \
         messages: give the node a thread"
    );
    let subscriber = node("UdpSubscriber", "", "address: '127.0.0.1:0', messages: {}");
    assert_eq!(
        config_error(&subscriber),
        "node n, new: a.yaml:3:5: a UdpSubscriber publishes from a thread of its own: give the node a thread"
    );
    let cases = [
        (
            "UdpPublisher",
            "address: '127.0.0.1:9', messages: [Quotes], interface: eth0",
            "eth0",
            "interface eth0: an IPv4 address, e.g. 127.0.0.1",
        ),
        (
            "UdpSubscriber",
            "address: '127.0.0.1:0', messages: {}, interface: '::1'",
            "'::1'",
            "interface ::1: an IPv4 address, e.g. 127.0.0.1",
        ),
        (
            "UdpPublisher",
            "address: '127.0.0.1:9', messages: [Quotes], maxDatagram: 65508",
            "65508",
            "maxDatagram: at most 65507 bytes",
        ),
        (
            "UdpPublisher",
            "address: '127.0.0.1:9', messages: [Quotes], maxDatagram: 63",
            "63",
            "maxDatagram of 63 bytes: at least 64, for the Parts of the larger frames",
        ),
        (
            "UdpPublisher",
            "address: '127.0.0.1:9', messages: [Quotes], announceGap: soon",
            "soon",
            "wrong duration soon: expected a number and a unit",
        ),
        (
            "UdpSubscriber",
            "address: '127.0.0.1:0', messages: {}, receiveBuffer: 4294967296",
            "4294967296",
            "receiveBuffer: at most 2147483647 bytes",
        ),
        (
            "UdpPublisher",
            "address: 'nowhere', messages: [Quotes]",
            "'nowhere'",
            "address: nowhere is not host:port",
        ),
        (
            "UdpPublisher",
            "address: '127.0.0.1:9', messages: [Quotes], recovery: nowhere",
            "nowhere",
            "recovery: nowhere is not host:port",
        ),
        (
            "UdpSubscriber",
            "address: '127.0.0.1:0', messages: {}, recover: maybe",
            "maybe",
            "invalid type: string \"maybe\", expected a boolean",
        ),
        (
            "UdpSubscriber",
            "address: '127.0.0.1:0', messages: {}, snapshot: 42",
            "42",
            "invalid type: integer `42`, expected a boolean",
        ),
    ];
    for (node_type, params, value, error) in cases {
        let config = node(node_type, ", thread: t", params);
        assert!(
            config_error(&config)
                .starts_with(&format!("node n, new: a.yaml:3:{}: {error}", column(&config, value))),
            "{}",
            config_error(&config)
        );
    }
    let typo = node("UdpPublisher", ", thread: t", "address: '127.0.0.1:9', messages: [Quotes], listen: x");
    assert!(config_error(&typo).contains("unknown field `listen`"), "{}", config_error(&typo));
    let in_use = UdpSocket::bind("127.0.0.1:0").unwrap();
    let port = in_use.local_addr().unwrap().port();
    let taken = node("UdpSubscriber", ", thread: t", &format!("address: '127.0.0.1:{port}', messages: {{}}"));
    assert!(
        config_error(&taken)
            .starts_with(&format!("node n, pre_start_publish: can't receive on 127.0.0.1:{port}: bind: ")),
        "{}",
        config_error(&taken)
    );
    // The port of another subscriber: Linux and Windows would let a second one take it with SO_REUSEADDR, and only one
    // gets the datagrams. It is for a multicast group only.
    let mut first = engine(&subscribing("127.0.0.1:0", 1, ""));
    let port = first.with_node("in", |node: &UdpSubscriber| node.port()).unwrap();
    assert!(
        config_error(&subscribing(&format!("127.0.0.1:{port}"), 1, ""))
            .starts_with(&format!("node in, pre_start_publish: can't receive on 127.0.0.1:{port}: bind: ")),
        "{}",
        config_error(&subscribing(&format!("127.0.0.1:{port}"), 1, ""))
    );
    first.stop().unwrap();
    let in_use = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = in_use.local_addr().unwrap().port();
    let params = format!("address: '127.0.0.1:9', messages: [Quotes], recovery: '127.0.0.1:{port}'");
    let taken = node("UdpPublisher", ", thread: t", &params);
    assert!(
        config_error(&taken)
            .starts_with(&format!("node n, pre_start_receive: recovery: can't listen on 127.0.0.1:{port}: ")),
        "{}",
        config_error(&taken)
    );
}

/// Messages the network lost come back as the latest values: the UdpPublisher sends to a relay, which loses the
/// datagrams of messages 6 to 15. Message 16 shows the gap; the subscriber gets the latest quote of each symbol, up to
/// the last message sent then, and publishes those newer than what it has: not 16 again. With `snapshot` too, it got
/// the latest values at the start of the publisher, none: a snapshot, then a recovery.
#[test]
fn a_gap_is_recovered() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    let mut b = engine(&subscribing("127.0.0.1:0", 4, ", symbols: main, recover: true, snapshot: true"));
    let to = format!("127.0.0.1:{}", subscriber(&mut b, |node| node.port()));
    let relay = UdpSocket::bind("127.0.0.1:0").unwrap();
    relay.set_read_timeout(Some(Duration::from_millis(10))).unwrap();
    let address = relay.local_addr().unwrap().to_string();
    let stop = Arc::new(AtomicBool::new(false));
    let relaying = {
        let stop = stop.clone();
        std::thread::spawn(move || {
            let mut buffer = vec![0u64; 8192];
            while !stop.load(Ordering::Acquire) {
                let bytes: &mut [u8] = bytemuck::cast_slice_mut(&mut buffer);
                let Ok(size) = relay.recv(bytes) else { continue };
                let mut offset = 0;
                let mut lost = false;
                while let Some(frame) = wire::read_frame(&bytes[..size], &mut offset).unwrap() {
                    lost |= frame.kind == wire::Kind::Message && (6..=15).contains(&frame.header.sequence);
                }
                if !lost {
                    relay.send_to(&bytes[..size], &to).unwrap();
                }
            }
        })
    };
    // No heartbeat: the gap shows with message 16. No announcement: the first Hello gives the port.
    let params = ", symbols: main, heartbeat: 60s, announce: 60s, recovery: '127.0.0.1:0'";
    let mut a = engine(&publishing(&address, "table: true", params));
    wait_for("the snapshot at the start", || subscriber(&mut b, |node| node.snapshots()) == 1);
    send_up_to(&mut a, 5, 5);
    wait_for("the first quotes", || counts(&mut b).0 == 5);
    send_up_to(&mut a, 15, 15); // lost
    send_up_to(&mut a, 16, 16);
    wait_for("the recovery", || subscriber(&mut b, |node| node.recoveries()) == 1);
    stop.store(true, Ordering::Release);
    relaying.join().unwrap();
    assert_eq!(counts(&mut b), (10, 0, 10, 0), "received, dropped, gaps, invalid datagrams");
    assert_eq!(subscriber(&mut b, |node| (node.snapshots(), node.recoveries(), node.conflated())), (1, 1, 4));
    let table = b.symbol_table::<MainSymbol>().unwrap();
    let quotes: Vec<(u64, String)> =
        quotes(&mut b).iter().map(|&(seq, symbol, _)| (seq, table.at(symbol).name().into())).collect();
    // The latest values in the order of the publisher's symbols, S0 to S4
    let seqs = [1, 2, 3, 4, 5, 16, 15, 12, 13, 14];
    let expected: Vec<(u64, String)> = seqs.iter().map(|&seq| (seq, format!("S{}", seq % 5))).collect();
    assert_eq!(quotes, expected);
    wait_for("the publisher's count", || publisher(&mut a, |node| node.recoveries()) == 2);
    a.stop().unwrap();
    b.stop().unwrap();
}

/// What a UdpPublisher with `recovery` sends: its Hello gives the port; a subscriber that connects to it gets a Hello,
/// the Name, the latest quote of each of 5000 symbols with the flag CONFLATED and its sequence, in parts, and a
/// Heartbeat with the flag and the last message sent; then the connection closes. Two at once get the same.
#[test]
fn the_latest_values_of_a_recovery() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    let address = format!("127.0.0.1:{}", socket.local_addr().unwrap().port());
    let mut a = engine(&publishing(&address, "symbols: 5000", ", recovery: '127.0.0.1:0', announce: 20ms"));
    let port = publisher(&mut a, |node| node.recovery_port());
    assert_ne!(port, 0);
    // The Hellos of the datagrams: the first, and that of an announcement
    let mut buffer = vec![0u64; 8192];
    let mut hellos = Vec::new();
    while hellos.len() < 2 {
        let bytes: &mut [u8] = bytemuck::cast_slice_mut(&mut buffer);
        let size = socket.recv(bytes).unwrap();
        let mut offset = 0;
        let frame = wire::read_frame(&bytes[..size], &mut offset).unwrap().unwrap();
        if frame.kind == wire::Kind::Hello {
            let hello = frame.hello().unwrap();
            hellos.push((hello.session, hello.publisher.to_string(), hello.recovery_port));
        }
    }
    let session = hellos[0].0;
    assert_eq!(hellos, [(session, "out".into(), port), (session, "out".into(), port)]);
    send_up_to(&mut a, 6000, 6000);

    let mut streams: Vec<TcpStream> =
        (0..2).map(|_| TcpStream::connect(("127.0.0.1", port)).unwrap()).collect();
    for stream in &mut streams {
        stream.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        let mut read = Vec::new();
        stream.read_to_end(&mut read).unwrap(); // up to the end: the publisher closed the connection
        let mut words = vec![0u64; read.len().div_ceil(8)];
        let all = &mut bytemuck::cast_slice_mut::<u64, u8>(&mut words)[..read.len()]; // aligned to 8, as the records
        all.copy_from_slice(&read);
        let mut offset = 0;
        let mut frames = Vec::new();
        while let Some(frame) = wire::read_frame(all, &mut offset).unwrap() {
            frames.push(frame.kind);
            match frame.kind {
                wire::Kind::Hello => {
                    let hello = frame.hello().unwrap();
                    assert_eq!((hello.session, hello.recovery_port), (session, port));
                }
                wire::Kind::Message => {
                    assert_eq!(frame.header.flags, wire::CONFLATED);
                    let view = frame.message().unwrap();
                    let symbol = view.message.symbol;
                    // Quote `seq` is of symbol `seq % 5000`
                    let latest = if symbol <= 1000 { 5000 + symbol } else { symbol };
                    assert_eq!(frame.header.sequence, latest, "symbol {symbol}");
                    let quote: QuoteV2Msg = bytemuck::pod_read_unaligned(view.record);
                    assert_eq!(quote.seq, latest);
                }
                wire::Kind::Heartbeat => {
                    assert_eq!(frame.header.flags, wire::CONFLATED);
                    assert_eq!(frame.heartbeat().unwrap().last_sequence, 6000);
                }
                _ => {}
            }
        }
        assert_eq!(offset, all.len(), "whole frames");
        assert!(offset > 4 * (64 << 10), "several parts: {offset} bytes");
        let mut expected = vec![wire::Kind::Hello, wire::Kind::Name];
        expected.extend([wire::Kind::Message; 5000]);
        expected.push(wire::Kind::Heartbeat);
        assert_eq!(frames, expected);
    }
    wait_for("the recoveries", || publisher(&mut a, |node| node.recoveries()) == 2);
    a.stop().unwrap();
}

/// A publisher of the tests: datagrams from a UDP socket, and the recoveries that a TCP listener accepts
struct FakePublisher {
    socket: UdpSocket,
    /// The subscriber's address
    to: String,
    listener: TcpListener,
    /// Of the listener
    port: u16,
}

impl FakePublisher {
    /// One that sends to the UdpSubscriber of `b`
    fn new(b: &mut Engine) -> Self {
        let to = format!("127.0.0.1:{}", subscriber(b, |node| node.port()));
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        Self { socket: UdpSocket::bind("127.0.0.1:0").unwrap(), to, listener, port }
    }

    /// Sends a datagram of these frames
    fn send(&self, frames: impl FnOnce(&mut Vec<u8>)) {
        let mut datagram = Vec::new();
        frames(&mut datagram);
        self.socket.send_to(&datagram, &self.to).unwrap();
    }

    /// The next recovery, and when it connected
    fn accept(&self) -> (TcpStream, Instant) {
        let mut stream = None;
        wait_for("a recovery", || {
            stream = self.listener.accept().ok().map(|(stream, _)| stream);
            stream.is_some()
        });
        let stream = stream.unwrap();
        stream.set_nonblocking(false).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        (stream, Instant::now())
    }

    /// No recovery connected
    fn none_accepted(&self) -> bool {
        self.listener.accept().is_err_and(|e| e.kind() == ErrorKind::WouldBlock)
    }
}

/// Quote `sequence` of `symbol`, with these flags
fn quote_of(out: &mut Vec<u8>, sequence: u64, symbol: u64, flags: u16) {
    let record = QuoteV2Msg { seq: sequence, bid: 0, ask: 0 };
    wire::append_message(out, sequence, 0, symbol, bytemuck::bytes_of(&record), flags);
}

/// A recovery that fails is tried again 1 s later: the publisher closes the connection, starts a new session, sends
/// nothing for 5 s after its last bytes. Live messages keep coming meanwhile, and the newest value of a symbol wins.
/// Without a recovery port in the Hello, there is none.
#[test]
fn a_recovery_is_tried_again_until_it_ends() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // The ends of the time of a recovery and of the wait before the next wake the thread, which sleeps 10 s at a time
    let mut b = engine(&slow("net", subscribing("127.0.0.1:0", 4, ", recover: true")));
    let fake = FakePublisher::new(&mut b);
    let port = fake.port;
    let recoveries = |b: &mut Engine| subscriber(b, |node| (node.recoveries(), node.conflated()));
    let seqs = |b: &mut Engine| quotes(b).iter().map(|&(seq, _, _)| seq).collect::<Vec<u64>>();

    // No recovery port: nothing to connect to
    fake.send(|out| {
        wire::append_hello(out, 7, "one", 0, None);
        wire::append_name(out, 0, "Quotes", QuoteV2Msg::INFO);
        quote_of(out, 1, 1, 0);
        quote_of(out, 4, 4, 0); // 2 and 3 lost
    });
    wait_for("the quotes", || counts(&mut b).0 == 2);
    std::thread::sleep(Duration::from_millis(20));
    assert_eq!(recoveries(&mut b), (0, 0));

    // The next Hello gives the port: the recovery starts. Closed at once, it is tried again 1 s later.
    fake.send(|out| wire::append_hello(out, 7, "one", port, None));
    let (first, at) = fake.accept();
    drop(first);
    // A new session of the publisher: wrong
    let (mut second, second_at) = fake.accept();
    let again = second_at - at;
    assert!(again >= Duration::from_secs(1) && again < Duration::from_secs(3), "tried again after {again:?}");
    let mut frames = Vec::new();
    wire::append_hello(&mut frames, 9, "one", port, None);
    second.write_all(&frames).unwrap();
    assert_eq!(second.read(&mut [0; 8]).unwrap(), 0, "closed by the subscriber");
    // Bytes 3 s after the start keep it going; nothing for 5 s after them gives it up
    let (mut third, third_at) = fake.accept();
    let again = third_at - second_at;
    assert!(again >= Duration::from_secs(1) && again < Duration::from_secs(3), "tried again after {again:?}");
    let mut frames = Vec::new();
    wire::append_hello(&mut frames, 7, "one", port, None);
    third.write_all(&frames).unwrap();
    std::thread::sleep(Duration::from_secs(3));
    let mut frames = Vec::new();
    wire::append_name(&mut frames, 0, "Quotes", QuoteV2Msg::INFO);
    third.write_all(&frames).unwrap();
    let last_bytes = Instant::now();
    assert_eq!(third.read(&mut [0; 8]).unwrap(), 0, "given up by the subscriber");
    let given_up = last_bytes.elapsed();
    assert!(
        given_up >= Duration::from_millis(4900) && given_up < Duration::from_secs(7),
        "given up after {given_up:?}"
    );
    assert_eq!(recoveries(&mut b), (0, 0));

    // Live quote 5 of symbol 2 comes during the recovery: the older value of symbol 2 that the recovery brings is not
    // published, nor the one of symbol 4 it has. The latest values are up to message 6, which comes after them: it is
    // neither published again nor late.
    let (mut fourth, _) = fake.accept();
    fake.send(|out| quote_of(out, 5, 2, 0));
    wait_for("the live quote", || counts(&mut b).0 == 3);
    let mut frames = Vec::new();
    wire::append_hello(&mut frames, 7, "one", port, None);
    wire::append_name(&mut frames, 0, "Quotes", QuoteV2Msg::INFO);
    for (sequence, symbol) in [(6, 1), (2, 2), (3, 3), (4, 4)] {
        quote_of(&mut frames, sequence, symbol, wire::CONFLATED);
    }
    wire::append_heartbeat(&mut frames, 6, wire::CONFLATED);
    fourth.write_all(&frames).unwrap();
    wait_for("the recovery", || recoveries(&mut b) == (1, 2));
    fake.send(|out| quote_of(out, 6, 1, 0));
    wait_for("the live quote", || seqs(&mut b).len() == 5 && counts(&mut b).1 == 0);
    std::thread::sleep(Duration::from_millis(20));
    assert_eq!(seqs(&mut b), [1, 4, 5, 6, 3]);
    assert_eq!(counts(&mut b), (5, 0, 2, 0));

    // A heartbeat shows a gap after the latest values: another recovery
    fake.send(|out| wire::append_heartbeat(out, 7, 0)); // 7 lost
    let (mut fifth, _) = fake.accept();
    let mut frames = Vec::new();
    quote_of(&mut frames, 7, 3, wire::CONFLATED);
    wire::append_heartbeat(&mut frames, 7, wire::CONFLATED);
    quote_of(&mut frames, 8, 4, wire::CONFLATED); // after the end: not read
    fifth.write_all(&frames).unwrap();
    wait_for("the second recovery", || recoveries(&mut b) == (2, 3));
    assert_eq!(seqs(&mut b), [1, 4, 5, 6, 3, 7]);
    assert_eq!(counts(&mut b), (6, 0, 3, 0));
    std::thread::sleep(Duration::from_millis(20));
    assert!(fake.none_accepted(), "no other recovery");

    // A Hello without the port, and a gap: no recovery, and the thread sleeps, though one failed before
    fake.send(|out| {
        wire::append_hello(out, 7, "one", 0, None);
        wire::append_heartbeat(out, 9, 0); // 8 and 9 lost
    });
    std::thread::sleep(Duration::from_millis(50));
    let before = b.sleeps("net").unwrap().slept;
    std::thread::sleep(Duration::from_millis(200));
    let slept = b.sleeps("net").unwrap().slept - before;
    assert!(slept < 20, "{slept} sleeps in 200 ms: the time of a recovery it can't make woke the thread");
    assert!(fake.none_accepted());
    b.stop().unwrap();
}

/// With `snapshot`, a subscriber gets the latest values at the first Hello of each session of a publisher, over its
/// recovery: once per session, tried again 1 s after a failure. Without a recovery port, there is none for the session.
/// A gap starts no recovery without `recover`.
/// Both threads sleep 10 s at a time: only the sockets wake them in time. The publisher's announcement wakes the
/// subscriber, which connects to `recovery` for its snapshot: the listener wakes the publisher, which accepts and
/// writes it; the connection wakes the subscriber. Then the datagrams. Nothing else may wake them: `with_node` does.
#[test]
fn the_sockets_wake_the_threads() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    let mut b = engine(&slow("net", subscribing("127.0.0.1:0", 4, ", snapshot: true")));
    let port = subscriber(&mut b, |node| node.port());
    let params = ", recovery: '127.0.0.1:0', heartbeat: 60s, announce: 60s";
    let mut a = engine(&slow("out", publishing(&format!("127.0.0.1:{port}"), "levels: 3", params)));
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(subscriber(&mut b, |node| node.snapshots()), 1, "the snapshot of the first session");
    assert_eq!(publisher(&mut a, |node| node.recoveries()), 1);
    // Quiet, the threads sleep: a socket watched for what it always is would wake them all the time
    let slept = |engine: &Engine, thread| engine.sleeps(thread).unwrap().slept;
    let before = (slept(&a, "out"), slept(&b, "net"));
    std::thread::sleep(Duration::from_millis(500));
    assert!(slept(&a, "out") - before.0 < 10, "the publisher sleeps: {}", slept(&a, "out") - before.0);
    assert!(slept(&b, "net") - before.1 < 10, "the subscriber sleeps: {}", slept(&b, "net") - before.1);
    // Two that recover, the second as the publisher falls asleep after the first, before its next check: the listener
    // wakes it, and it accepts at once; at its next check, the listener would wake it until then
    let recovery = publisher(&mut a, |node| node.recovery_port());
    std::thread::sleep(Duration::from_millis(10)); // asleep again
    let accepting = slept(&a, "out");
    let first = TcpStream::connect(("127.0.0.1", recovery)).unwrap();
    std::thread::sleep(Duration::from_micros(1300));
    let second = TcpStream::connect(("127.0.0.1", recovery)).unwrap();
    std::thread::sleep(Duration::from_millis(500));
    let accepted = slept(&a, "out") - accepting;
    assert!(accepted < 10, "the publisher accepted at once: {accepted} sleeps");
    assert_eq!(publisher(&mut a, |node| node.recoveries()), 3);
    drop((first, second));
    send_up_to(&mut a, 100, 110);
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(counts(&mut b), (110, 0, 0, 0), "the datagrams woke the subscriber");
    a.stop().unwrap();
    b.stop().unwrap();
}

/// A subscriber whose publisher holds the connection of the snapshot sleeps meanwhile: its socket wakes its thread
/// once connected, for what comes to read
#[test]
fn a_subscriber_that_waits_for_its_snapshot_sleeps() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let config = subscribing("127.0.0.1:0", 4, ", snapshot: true");
    let mut b = engine(&format!("threads: [{{ name: net, interval: 10s }}]\n{config}"));
    let fake = FakePublisher::new(&mut b);
    fake.send(|out| wire::append_hello(out, 8, "one", fake.port, None));
    let (mut held, _) = fake.accept();
    std::thread::sleep(Duration::from_millis(100));
    let slept = |b: &Engine| b.sleeps("net").unwrap().slept;
    let before = slept(&b);
    std::thread::sleep(Duration::from_millis(500));
    assert!(slept(&b) - before < 10, "the subscriber sleeps: {}", slept(&b) - before);
    let mut frames = Vec::new();
    wire::append_hello(&mut frames, 8, "one", fake.port, None);
    wire::append_heartbeat(&mut frames, 0, wire::CONFLATED);
    held.write_all(&frames).unwrap();
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(subscriber(&mut b, |node| node.snapshots()), 1, "the snapshot woke the subscriber");
    b.stop().unwrap();
}

#[test]
fn a_snapshot_at_each_session() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut b = engine(&subscribing("127.0.0.1:0", 4, ", snapshot: true"));
    let fake = FakePublisher::new(&mut b);
    let port = fake.port;
    let snapshots =
        |b: &mut Engine| subscriber(b, |node| (node.snapshots(), node.recoveries(), node.conflated()));
    let seqs = |b: &mut Engine| quotes(b).iter().map(|&(seq, _, _)| seq).collect::<Vec<u64>>();
    let quiet = |b: &mut Engine| {
        std::thread::sleep(Duration::from_millis(20));
        assert!(fake.none_accepted(), "no snapshot");
        snapshots(b)
    };

    // Session 7 has no recovery: no snapshot, also once a Hello gives a port
    fake.send(|out| {
        wire::append_hello(out, 7, "one", 0, None);
        wire::append_name(out, 0, "Quotes", QuoteV2Msg::INFO);
        quote_of(out, 1, 1, 0);
    });
    wait_for("the quote", || counts(&mut b).0 == 1);
    assert_eq!(quiet(&mut b), (0, 0, 0));
    fake.send(|out| wire::append_hello(out, 7, "one", port, None));
    assert_eq!(quiet(&mut b), (0, 0, 0));

    // Session 8: its snapshot, closed at once, then tried again 1 s later. Live quote 4 comes first: the older quote
    // 1 of the same symbol isn't published.
    fake.send(|out| {
        wire::append_hello(out, 8, "one", port, None);
        wire::append_name(out, 0, "Quotes", QuoteV2Msg::INFO);
        quote_of(out, 4, 0, 0);
    });
    let (first, at) = fake.accept();
    drop(first);
    let (mut second, second_at) = fake.accept();
    assert!(second_at - at >= Duration::from_secs(1), "tried again after {:?}", second_at - at);
    let mut frames = Vec::new();
    wire::append_hello(&mut frames, 8, "one", port, None);
    wire::append_name(&mut frames, 0, "Quotes", QuoteV2Msg::INFO);
    quote_of(&mut frames, 1, 0, wire::CONFLATED);
    quote_of(&mut frames, 2, 2, wire::CONFLATED);
    quote_of(&mut frames, 3, 3, wire::CONFLATED);
    wire::append_heartbeat(&mut frames, 3, wire::CONFLATED);
    second.write_all(&frames).unwrap();
    wait_for("the snapshot", || snapshots(&mut b) == (1, 0, 2));
    assert_eq!(seqs(&mut b), [1, 4, 2, 3]);
    // Its next Hellos: no snapshot again. A gap: no recovery without `recover`.
    fake.send(|out| {
        wire::append_hello(out, 8, "one", port, None);
        quote_of(out, 6, 1, 0); // 5 lost
    });
    wait_for("the quote", || counts(&mut b).0 == 5);
    assert_eq!(quiet(&mut b), (1, 0, 2));

    // Session 9: another snapshot, of nothing
    fake.send(|out| wire::append_hello(out, 9, "one", port, None));
    let (mut third, _) = fake.accept();
    let mut frames = Vec::new();
    wire::append_hello(&mut frames, 9, "one", port, None);
    wire::append_heartbeat(&mut frames, 0, wire::CONFLATED);
    third.write_all(&frames).unwrap();
    wait_for("the second snapshot", || snapshots(&mut b) == (2, 0, 2));
    assert_eq!(quiet(&mut b), (2, 0, 2));
    assert_eq!(counts(&mut b), (5, 0, 1, 0), "received, dropped, gaps, invalid datagrams");
    b.stop().unwrap();
}

/// A subscriber that starts after the publisher sent its quotes gets the latest one of each symbol at the publisher's
/// next announcement, then the next quotes
#[test]
fn a_late_subscriber_gets_the_latest_values() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TO_SEND.store(0, Ordering::Release);
    let port = UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port(); // free once dropped
    let address = format!("127.0.0.1:{port}");
    let params = ", symbols: main, announce: 20ms, recovery: '127.0.0.1:0'";
    let mut a = engine(&publishing(&address, "table: true", params));
    send_up_to(&mut a, 10, 10); // nobody receives them
    let mut b = engine(&subscribing(&address, 4, ", symbols: main, snapshot: true"));
    wait_for("the snapshot", || subscriber(&mut b, |node| node.snapshots()) == 1);
    send_up_to(&mut a, 11, 11);
    wait_for("the next quote", || counts(&mut b).0 == 6);
    let table = b.symbol_table::<MainSymbol>().unwrap();
    let quotes: Vec<(u64, String)> =
        quotes(&mut b).iter().map(|&(seq, symbol, _)| (seq, table.at(symbol).name().into())).collect();
    // The latest values in the order of the publisher's symbols, S0 to S4, then quote 11
    let expected: Vec<(u64, String)> =
        [10, 6, 7, 8, 9, 11].iter().map(|&seq| (seq, format!("S{}", seq % 5))).collect();
    assert_eq!(quotes, expected);
    assert_eq!(counts(&mut b), (6, 0, 0, 0), "received, dropped, gaps, invalid datagrams");
    assert_eq!(subscriber(&mut b, |node| (node.snapshots(), node.recoveries(), node.conflated())), (1, 0, 5));
    assert_eq!(publisher(&mut a, |node| node.recoveries()), 1);
    a.stop().unwrap();
    b.stop().unwrap();
}
