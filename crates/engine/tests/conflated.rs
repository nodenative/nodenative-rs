//! ConflatedDisruptor nodes: the latest message of each name and symbol, to other threads, without waiting

use std::cell::{Cell, RefCell};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use nodenative::config::parse_yaml;
use nodenative::{
    Engine, Flex, MainSymbol, Node, NodeContext, NodeResult, Publisher, Record, Registry, SymbolId,
    SymbolIdOf, element, message,
};
use serde::Deserialize;

#[message("md.Quote", version = 1)]
struct QuoteMsg {
    seq: u64,
    bid: i64,
}

#[element]
struct Level {
    price: i64,
}

#[message("md.Book", version = 1, arrays(levels: Level))]
struct BookMsg {
    seq: u64,
}

/// The tests run one after the other: they share the gates of the feeds
static SERIAL: Mutex<()> = Mutex::new(());
/// The feeds publish when it is set, and set `DONE` after
static GO: AtomicBool = AtomicBool::new(false);
static DONE: AtomicBool = AtomicBool::new(false);

/// -1: no symbol
fn symbol(symbol: i64) -> SymbolId {
    u64::try_from(symbol).map_or(SymbolId::UNDEFINED, SymbolId)
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct FeedParams {
    /// `[symbol, levels]`: a quote of each, whose seq is its index, and a book with that many levels when not 0
    ticks: Vec<(i64, u64)>,
    /// Waits for `GO`, then publishes its ticks in its poller, and sets `DONE`
    gated: bool,
    /// Publishes the ticks these many times, 1 by default; the seq goes on
    repeat: u64,
    /// Publishes these many quotes in its poller, one a turn, on the symbols from `first`, `spread` of them in turn.
    /// Gated and without ticks: all at once.
    quotes: u64,
    first: u64,
    spread: Option<u64>,
}

struct FeedNode {
    params: FeedParams,
    sent: Cell<u64>,
    quotes: Publisher<QuoteMsg, MainSymbol>,
    books: Publisher<Flex<BookMsg>, MainSymbol>,
    book: RefCell<Box<Flex<BookMsg>>>,
}

impl Node for FeedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.poll(Self::poll);
        Ok(Self {
            params: ctx.params()?,
            sent: Cell::new(0),
            quotes: ctx.publisher::<_, MainSymbol>("Quotes", &[])?,
            books: ctx.publisher::<_, MainSymbol>("Books", &[8])?,
            book: RefCell::new(BookMsg::boxed(8)),
        })
    }
}

impl FeedNode {
    fn poll(&self) -> bool {
        let sent = self.sent.get();
        if self.params.gated && sent == 0 && GO.load(Ordering::Acquire) {
            let repeat = self.params.repeat.max(1) as usize;
            let ticks = self.params.ticks.iter().copied().cycle().take(self.params.ticks.len() * repeat);
            let spread = self.params.spread.unwrap_or(4);
            let quotes = (0..self.params.quotes).map(|seq| ((self.params.first + seq % spread) as i64, 0));
            let ticks: Vec<(i64, u64)> =
                if self.params.ticks.is_empty() { quotes.collect() } else { ticks.collect() };
            for (seq, &(at, levels)) in ticks.iter().enumerate() {
                let seq = seq as u64;
                self.quotes
                    .publish(SymbolIdOf::new(symbol(at)), &QuoteMsg { seq, bid: 10 * seq as i64 })
                    .unwrap();
                if levels != 0 {
                    let mut book = self.book.borrow_mut();
                    book.clear();
                    book.seq = seq;
                    for price in 0..levels {
                        book.array_mut(BookMsg::LEVELS).push(Level { price: price as i64 }).unwrap();
                    }
                    self.books.publish(SymbolIdOf::new(symbol(at)), &book).unwrap();
                }
            }
            self.sent.set(1);
            DONE.store(true, Ordering::Release);
            return true;
        }
        if !self.params.gated && sent < self.params.quotes {
            let at = SymbolId(self.params.first + sent % self.params.spread.unwrap_or(4));
            self.quotes.publish(SymbolIdOf::new(at), &QuoteMsg { seq: sent, bid: 10 * sent as i64 }).unwrap();
            self.sent.set(sent + 1);
            return true;
        }
        false
    }
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct KeepParams {
    books: bool,
}

/// What a node got: the name, the symbol and the seq, and the levels of a book
type Got = (&'static str, u64, u64, Vec<i64>);

/// Keeps what it gets
#[derive(Default)]
struct KeepNode {
    got: RefCell<Vec<Got>>,
}

impl Node for KeepNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let params: KeepParams = ctx.params()?;
        ctx.subscribe::<_, MainSymbol>("Quotes", |node: &Self, symbol, quote: &QuoteMsg| {
            assert_eq!(quote.bid, 10 * quote.seq as i64, "a whole message");
            node.got.borrow_mut().push(("Quotes", symbol.id.0, quote.seq, Vec::new()));
        })?;
        if params.books {
            ctx.subscribe::<_, MainSymbol>("Books", |node: &Self, symbol, book: &Flex<BookMsg>| {
                let levels = book.array(BookMsg::LEVELS).iter().map(|level| level.price).collect();
                node.got.borrow_mut().push(("Books", symbol.id.0, book.seq, levels));
            })?;
        }
        Ok(Self::default())
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry.add_message::<QuoteMsg>().unwrap().add_message::<Flex<BookMsg>>().unwrap();
    registry.add_node::<FeedNode>("Feed").unwrap().add_node::<KeepNode>("Keep").unwrap();
    registry
}

fn engine(config: &str) -> Engine {
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(config, "a.yaml").unwrap()).unwrap();
    engine
}

fn got(engine: &mut Engine, node: &str) -> Vec<Got> {
    engine.with_node(node, |node: &KeepNode| node.got.borrow().clone()).unwrap()
}

fn start_error(config: &str) -> String {
    let mut engine = Engine::new(registry());
    match engine.configure(&parse_yaml(config, "a.yaml").unwrap()) {
        Ok(()) => engine.start().unwrap_err().to_string(),
        Err(e) => e.to_string(),
    }
}

/// Lets the gated feeds publish while the thread of `node` waits: it then finds each key once in its ring. Panics if
/// they don't end in 10 s: they waited for that thread.
fn publish_while_waiting(engine: &mut Engine, node: &str) {
    GO.store(false, Ordering::Release);
    DONE.store(false, Ordering::Release);
    engine
        .with_node(node, |_: &KeepNode| {
            GO.store(true, Ordering::Release);
            let start = std::time::Instant::now();
            while !DONE.load(Ordering::Acquire) {
                assert!(start.elapsed().as_secs() < 10, "the feed waits for a slow thread");
                std::hint::spin_loop();
            }
            GO.store(false, Ordering::Release);
        })
        .unwrap();
}

#[test]
fn the_latest_message_of_each_symbol() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // Symbols 0 to 3 have their cells; 7, 9 and none share the last one
    let config = "
symbols: [{ type: main, capacity: 4 }]
threads: [{ name: io, wait: spin }, { name: r, wait: spin }, { name: q, wait: spin }]
nodes:
  - { type: Feed, name: feed, thread: io, params: { gated: true, ticks: [[0, 0], [1, 3], [0, 0], [3, 0], [1, 5], \
     [7, 0], [9, 2], [-1, 0], [0, 0], [3, 1]] } }
  - { type: Keep, name: here, thread: io, params: { books: true } }
  - { type: Keep, name: there, thread: r, params: { books: true } }
  - { type: Keep, name: quotes, thread: q }
  - { type: ConflatedDisruptor, name: prices, params: { symbols: main, messages: [Quotes, '/Bo.*/'], copies: 3 } }
";
    let mut engine = engine(config);
    engine.start().unwrap();
    let prices = engine.disruptor("prices").unwrap();
    assert_eq!(
        prices.to_string(),
        "conflated disruptor prices (main, 4 symbols, 3 copies): messages Books, Quotes; from io; to r, q; rings of \
         512 keys"
    );
    assert!(prices.ring().is_none());
    assert_eq!(prices.messages(), ["Books", "Quotes"]);
    publish_while_waiting(&mut engine, "there");
    engine.stop().unwrap();
    let mut there = got(&mut engine, "there");
    there.sort();
    let undefined = SymbolId::UNDEFINED.0;
    assert_eq!(
        there,
        [
            ("Books", 1, 4, vec![0, 1, 2, 3, 4]),
            ("Books", 3, 9, vec![0]),
            ("Books", 9, 6, vec![0, 1]),
            ("Quotes", 0, 8, vec![]),
            ("Quotes", 1, 4, vec![]),
            ("Quotes", 3, 9, vec![]),
            ("Quotes", undefined, 7, vec![]),
        ],
        "the latest of each cell, once"
    );
    assert_eq!(got(&mut engine, "here").len(), 10 + 4, "on its own thread, a node gets them all");
    // A thread that reads the quotes only, while the feed publishes: in order, and the latest of each cell at the end
    let quotes = got(&mut engine, "quotes");
    assert!(quotes.iter().all(|(name, ..)| *name == "Quotes"), "{quotes:?}");
    for (symbol, latest) in [(0, 8), (1, 4), (3, 9), (undefined, 7)] {
        let seqs: Vec<u64> =
            quotes.iter().filter(|(_, at, ..)| *at == symbol).map(|&(_, _, seq, _)| seq).collect();
        assert!(seqs.is_sorted_by(|a, b| a < b), "symbol {symbol}: {seqs:?}");
        assert_eq!(seqs.last(), Some(&latest), "symbol {symbol}");
    }
    // The cells, with the symbol before the message
    let book = <Flex<BookMsg> as Record>::INFO.required_size(&[8]).unwrap();
    let prices = engine.disruptor("prices").unwrap();
    let quotes = prices.cache("Quotes").unwrap();
    assert_eq!((quotes.cells(), quotes.copies(), quotes.value_size()), (5, 3, 8 + 16));
    assert_eq!((0..5).map(|cell| quotes.version(cell)).collect::<Vec<_>>(), [3, 2, 0, 2, 3]);
    let mut value = [0; 24];
    quotes.read(4, &mut value);
    assert_eq!(u64::from_ne_bytes(value[..8].try_into().unwrap()), undefined, "the symbol of the latest");
    assert_eq!(u64::from_ne_bytes(value[8..16].try_into().unwrap()), 7);
    assert_eq!(prices.cache("Books").unwrap().value_size(), 8 + book);
    assert!(prices.cache("Trades").is_none());
    assert_eq!(prices.full_count(), 0);
}

/// A key comes again for the messages after the last read, and only for the cells that changed: of each name
#[test]
fn keys_come_again() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let config = "
symbols: [{ type: main, capacity: 4 }]
threads: [{ name: io, wait: spin }, { name: r, wait: spin }]
nodes:
  - { type: Feed, name: feed, thread: io, params: { gated: true, ticks: [[0, 1], [1, 2], [0, 0]] } }
  - { type: Keep, name: there, thread: r, params: { books: true } }
  - { type: ConflatedDisruptor, name: prices, params: { symbols: main, messages: [Quotes, Books] } }
";
    let mut engine = engine(config);
    engine.start().unwrap();
    assert_eq!(engine.disruptor("prices").unwrap().cache("Quotes").unwrap().copies(), 2, "by default");
    let round = [
        ("Books", 0, 0, vec![0]),
        ("Books", 1, 1, vec![0, 1]),
        ("Quotes", 0, 2, vec![]),
        ("Quotes", 1, 1, vec![]),
    ];
    publish_while_waiting(&mut engine, "there");
    // Until the reader took the keys
    while got(&mut engine, "there").len() < round.len() {}
    let mut there = got(&mut engine, "there");
    there.sort();
    assert_eq!(there, round);
    engine.with_node("feed", |feed: &FeedNode| feed.sent.set(0)).unwrap();
    publish_while_waiting(&mut engine, "there");
    engine.stop().unwrap();
    let mut there = got(&mut engine, "there").split_off(round.len());
    there.sort();
    assert_eq!(there, round, "a new version: once more");
    assert_eq!(
        engine.disruptor("prices").unwrap().to_string().split(';').next_back().unwrap(),
        " rings of 512 keys"
    );
}

/// A thread that doesn't read doesn't hold the publisher: its ring has a slot for each key, which comes once. The table
/// has more than 2^16 symbols.
#[test]
fn never_waits_for_a_slow_thread() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let config = "
symbols: [{ type: main, capacity: 100000 }]
threads: [{ name: io, wait: spin }, { name: r, wait: spin }]
nodes:
  - { type: Feed, name: feed, thread: io, params: { gated: true, ticks: [[70000, 0], [1, 0]], repeat: 70000 } }
  - { type: Keep, name: there, thread: r }
  - { type: ConflatedDisruptor, name: prices, params: { symbols: main, messages: [Quotes] } }
";
    let mut engine = engine(config);
    engine.start().unwrap();
    publish_while_waiting(&mut engine, "there");
    engine.stop().unwrap();
    let mut there = got(&mut engine, "there");
    there.sort();
    assert_eq!(
        there,
        [("Quotes", 1, 139_999, vec![]), ("Quotes", 70000, 139_998, vec![])],
        "140000 keys: more than the slots"
    );
    assert_eq!(
        engine.disruptor("prices").unwrap().to_string().split(';').next_back().unwrap(),
        " rings of 131072 keys"
    );
}

/// The engine's thread takes messages only when the test calls it: the stop takes those still in its ring
#[test]
fn the_stop_takes_what_is_left() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    const SYMBOLS: u64 = 100_000;
    let config = format!(
        "
symbols: [{{ type: main, capacity: {SYMBOLS} }}]
threads: [{{ name: io, wait: spin }}]
nodes:
  - {{ type: Feed, name: feed, thread: io, params: {{ gated: true, quotes: {SYMBOLS}, spread: {SYMBOLS} }} }}
  - {{ type: Keep, name: here }}
  - {{ type: ConflatedDisruptor, name: prices, params: {{ symbols: main, messages: [Quotes] }} }}
"
    );
    let mut engine = engine(&config);
    engine.start().unwrap();
    DONE.store(false, Ordering::Release);
    GO.store(true, Ordering::Release);
    while !DONE.load(Ordering::Acquire) {
        std::hint::spin_loop();
    }
    GO.store(false, Ordering::Release);
    engine.stop().unwrap();
    let here = got(&mut engine, "here");
    assert_eq!(here.len() as u64, SYMBOLS, "each symbol once");
    assert!(here.iter().all(|&(_, symbol, seq, _)| symbol == seq));
}

/// Two threads write the same cells, which a third reads: whole messages, and the latest of one of them
#[test]
fn two_threads_write_one_cell() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    const QUOTES: u64 = 100_000;
    let config = format!(
        "
symbols: [{{ type: main, capacity: 4 }}]
threads: [{{ name: a, wait: spin }}, {{ name: b, wait: spin }}, {{ name: r, wait: spin }}]
nodes:
  - {{ type: Feed, name: fa, thread: a, params: {{ quotes: {QUOTES}, first: 0 }} }}
  - {{ type: Feed, name: fb, thread: b, params: {{ quotes: {QUOTES}, first: 0 }} }}
  - {{ type: Keep, name: there, thread: r }}
  - {{ type: ConflatedDisruptor, name: prices, params: {{ symbols: main, messages: [Quotes], copies: 1 }} }}
"
    );
    let mut engine = engine(&config);
    engine.start().unwrap();
    let sent = |engine: &mut Engine, feed| engine.with_node(feed, |feed: &FeedNode| feed.sent.get()).unwrap();
    while sent(&mut engine, "fa") < QUOTES || sent(&mut engine, "fb") < QUOTES {}
    // The keys of the last messages
    engine.with_node("there", |_: &KeepNode| ()).unwrap();
    engine.stop().unwrap();
    // KeepNode checks that each message is whole
    let got = got(&mut engine, "there");
    for symbol in 0..4 {
        let last = got.iter().rfind(|(_, at, ..)| *at == symbol).map(|&(_, _, seq, _)| seq);
        assert_eq!(last, Some(QUOTES - 4 + symbol), "symbol {symbol}: the latest");
    }
}

/// Two threads publish one name, on their own symbols, while each reads the other: each gets all of its own messages,
/// and of the other's the latest of each symbol at least, in order, never twice, never its own again
#[test]
fn a_name_published_on_two_threads() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    const QUOTES: u64 = 100_000;
    let config = format!(
        "
symbols: [{{ type: main, capacity: 8 }}]
threads: [{{ name: a, wait: spin }}, {{ name: b, wait: spin }}]
nodes:
  - {{ type: Feed, name: fa, thread: a, params: {{ quotes: {QUOTES}, first: 0 }} }}
  - {{ type: Feed, name: fb, thread: b, params: {{ quotes: {QUOTES}, first: 4 }} }}
  - {{ type: Keep, name: ka, thread: a }}
  - {{ type: Keep, name: kb, thread: b }}
  - {{ type: ConflatedDisruptor, name: prices, params: {{ symbols: main, messages: [Quotes], copies: 1 }} }}
"
    );
    let mut engine = engine(&config);
    engine.start().unwrap();
    assert_eq!(
        engine.disruptor("prices").unwrap().to_string(),
        "conflated disruptor prices (main, 8 symbols, 1 copies): messages Quotes; from a, b; to a, b; rings of 512 \
         keys"
    );
    let sent = |engine: &mut Engine, feed| engine.with_node(feed, |feed: &FeedNode| feed.sent.get()).unwrap();
    while sent(&mut engine, "fa") < QUOTES || sent(&mut engine, "fb") < QUOTES {}
    engine.stop().unwrap();
    for (node, own) in [("ka", 0..4), ("kb", 4..8)] {
        let got = got(&mut engine, node);
        let mine: Vec<u64> =
            got.iter().filter(|(_, at, ..)| own.contains(at)).map(|&(_, _, seq, _)| seq).collect();
        assert_eq!(mine, (0..QUOTES).collect::<Vec<_>>(), "{node}: its own, each once");
        for symbol in (0..8).filter(|at| !own.contains(at)) {
            let seqs: Vec<u64> =
                got.iter().filter(|(_, at, ..)| *at == symbol).map(|&(_, _, seq, _)| seq).collect();
            assert!(seqs.is_sorted_by(|a, b| a < b), "{node}, symbol {symbol}: in order, never twice");
            assert_eq!(seqs.last(), Some(&(QUOTES - 4 + symbol % 4)), "{node}, symbol {symbol}: the latest");
        }
    }
}

/// `a.yaml:line:column` of the value in `key: value`, or of `text` without a key, at its last place in `config`
fn at(config: &str, text: &str) -> String {
    let offset = config.rfind(text).unwrap() + text.find(": ").map_or(0, |colon| colon + 2);
    let line_start = config[..offset].rfind('\n').map_or(0, |newline| newline + 1);
    format!("a.yaml:{}:{}", config[..offset].lines().count().max(1), offset - line_start + 1)
}

#[test]
fn errors() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let nodes = "symbols: [{ type: main, capacity: 4 }]\nnodes:\n  - { type: Feed, thread: io }\n  - { type: Keep }\n";
    let conflated = |params: &str| {
        format!("{nodes}  - {{ type: ConflatedDisruptor, name: prices, params: {{ {params} }} }}\n")
    };
    let quotes = "symbols: main, messages: [Quotes, Books]";
    for (params, value, error) in [
        (format!("{quotes}, copies: 0"), "copies: 0", "copies: from 1 to 4"),
        (format!("{quotes}, copies: 5"), "copies: 5", "copies: from 1 to 4"),
        (
            format!("{quotes}, shm: true"),
            "shm: true",
            "a ConflatedDisruptor in shared memory is not there yet",
        ),
        ("symbols: other, messages: [Quotes]".into(), "symbols: other", "unknown symbol type other"),
        (
            "symbols: main, messages: []".into(),
            "messages: []",
            "messages: at least one message name or /regular expression/",
        ),
    ] {
        let config = conflated(&params);
        assert_eq!(start_error(&config), format!("{}: {error}", at(&config, value)), "{params}");
    }
    for params in [format!("{quotes}, capacity: 8"), format!("{quotes}, fullDisruptorReport: true")] {
        assert!(start_error(&conflated(&params)).contains("unknown field"), "{params}");
    }
    assert!(start_error(&conflated("messages: [Quotes]")).contains("missing field `symbols`"));
    let config = "nodes: [{ type: ConflatedDisruptor }]";
    assert_eq!(
        start_error(config),
        format!("{}: a ConflatedDisruptor needs params: symbols and messages", at(config, "{ type"))
    );
    let config = "nodes: [{ type: ConflatedDisruptor, subscribe: { a: A } }]";
    assert_eq!(
        start_error(config),
        format!(
            "{}: a ConflatedDisruptor has no subscribe: it is between the threads",
            at(config, "subscribe: {")
        )
    );
    assert_eq!(
        Registry::new().add_node::<FeedNode>("ConflatedDisruptor").map(drop).unwrap_err().to_string(),
        "node ConflatedDisruptor is a type of nodenative"
    );
}
