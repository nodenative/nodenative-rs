//! LVC nodes: the latest message of each symbol, read on other threads

use std::cell::{Cell, RefCell};
use std::sync::Mutex;

use nodenative::config::parse_yaml;
use nodenative::text::to_json;
use nodenative::{
    Engine, Flex, LvcReader, MainSymbol, MsgSymbols, Node, NodeContext, NodeResult, Publisher, RawLvcReader,
    Registry, SymbolId, SymbolIdOf, element, message,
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

#[message("other.Thing", version = 1)]
struct ThingMsg {
    x: u64,
}

/// The tests run one after the other: they share the feed's count
static SERIAL: Mutex<()> = Mutex::new(());

const SYMBOLS: u64 = 5;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FeedParams {
    quotes: u64,
}

/// Publishes quotes v2, and a book every 10 quotes, from its poller: quote `seq` is for symbol `seq % 5`, its ask is
/// its bid + 1, so that a torn read shows
struct FeedNode {
    quotes: u64,
    sent: Cell<u64>,
    publisher: Publisher<QuoteV2Msg, MainSymbol>,
    books: Publisher<Flex<BookMsg>, MainSymbol>,
    book: RefCell<Box<Flex<BookMsg>>>,
}

impl Node for FeedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let params: FeedParams = ctx.params()?;
        ctx.poll(Self::poll);
        Ok(Self {
            quotes: params.quotes,
            sent: Cell::new(0),
            publisher: ctx.publisher::<_, MainSymbol>("Quotes", &[])?,
            books: ctx.publisher::<_, MainSymbol>("Books", &[8])?,
            book: RefCell::new(BookMsg::boxed(8)),
        })
    }
}

impl FeedNode {
    fn poll(&self) -> bool {
        let seq = self.sent.get();
        if seq >= self.quotes {
            return false;
        }
        self.sent.set(seq + 1);
        let symbol = SymbolId(seq % SYMBOLS);
        self.publisher
            .publish(
                SymbolIdOf::new(symbol),
                &QuoteV2Msg { seq, bid: 10 * seq as i64, ask: 10 * seq as i64 + 1 },
            )
            .unwrap();
        if seq.is_multiple_of(10) {
            let mut book = self.book.borrow_mut();
            book.clear();
            book.seq = seq;
            for price in 0..seq % 8 {
                book.array_mut(BookMsg::LEVELS).push(Level { price: price as i64 }).unwrap();
            }
            self.books.publish(SymbolIdOf::new(symbol), &book).unwrap();
        }
        true
    }
}

/// Reads the LVC in its poller, as quotes v1, and checks what it reads
struct ReaderNode {
    quotes: LvcReader<QuoteMsg>,
    books: LvcReader<Flex<BookMsg>>,
    /// The last version of each symbol
    versions: RefCell<Vec<u64>>,
    reads: Cell<u64>,
    wrong: Cell<u64>,
}

impl Node for ReaderNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.poll(Self::poll);
        Ok(Self {
            quotes: ctx.lvc::<_, MainSymbol>("Quotes"),
            books: ctx.lvc::<_, MainSymbol>("Books"),
            versions: RefCell::new(vec![0; SYMBOLS as usize]),
            reads: Cell::new(0),
            wrong: Cell::new(0),
        })
    }
}

impl ReaderNode {
    fn poll(&self) -> bool {
        let mut versions = self.versions.borrow_mut();
        for symbol in 0..SYMBOLS {
            let Some((version, quote)) = self.quotes.get(SymbolId(symbol)) else { continue };
            // The version-th quote of the symbol
            let right = quote.seq % SYMBOLS == symbol
                && quote.seq / SYMBOLS + 1 == version
                && quote.bid == 10 * quote.seq as i64
                && version >= versions[symbol as usize];
            if !right {
                self.wrong.set(self.wrong.get() + 1);
            }
            versions[symbol as usize] = version;
        }
        self.reads.set(self.reads.get() + 1);
        false
    }
}

/// Counts the quotes it gets
#[derive(Default)]
struct CountNode {
    quotes: Cell<u64>,
}

impl Node for CountNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe::<_, MainSymbol>("Quotes", |node: &Self, _, _: &QuoteMsg| {
            node.quotes.set(node.quotes.get() + 1)
        })?;
        Ok(Self::default())
    }
}

/// Reads the LVC without knowing the types of the names
struct RawReaderNode {
    quotes: RawLvcReader,
    books: RawLvcReader,
}

impl Node for RawReaderNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let symbols = MsgSymbols::of::<MainSymbol>();
        Ok(Self { quotes: ctx.raw_lvc("Quotes", symbols.clone()), books: ctx.raw_lvc("Books", symbols) })
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry.add_message::<QuoteMsg>().unwrap().add_message::<QuoteV2Msg>().unwrap();
    registry.add_message::<Flex<BookMsg>>().unwrap().add_message::<ThingMsg>().unwrap();
    registry.add_node::<FeedNode>("Feed").unwrap().add_node::<ReaderNode>("Reader").unwrap();
    registry.add_node::<CountNode>("Count").unwrap().add_node::<RawReaderNode>("RawReader").unwrap();
    registry
}

const CONFIG: &str = "
symbols: [{ type: main, capacity: 8 }]
nodes:
  - { type: Feed, name: feed, thread: io, params: { quotes: 20000 } }
  - { type: Reader, name: strategy, thread: strategy }
  - { type: Reader, name: risk }
  - { type: LVC, name: prices, params: { symbols: main, messages: [Quotes, '/Bo.*/'] } }
";

fn start_error(config: &str) -> String {
    let mut engine = Engine::new(registry());
    match engine.configure(&parse_yaml(config, "a.yaml").unwrap()) {
        Ok(()) => engine.start().unwrap_err().to_string(),
        Err(e) => e.to_string(),
    }
}

#[test]
fn readers_on_other_threads() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(CONFIG, "a.yaml").unwrap()).unwrap();
    let outside = engine.lvc_reader::<QuoteV2Msg, MainSymbol>("Quotes").unwrap();
    engine.start().unwrap();
    let prices = engine.lvc("prices").unwrap();
    assert_eq!(
        prices.to_string(),
        "lvc prices (symbols main, 8 cells, 2 copies): Books published by feed, read by strategy, risk; Quotes \
         published by feed, read by strategy, risk, engine"
    );
    assert_eq!(prices.messages().collect::<Vec<_>>(), ["Books", "Quotes"]);
    assert_eq!(prices.cache("Quotes").unwrap().value_size(), 24);
    assert_eq!(prices.cache("Books").unwrap().value_size(), 24 + 8 * 8, "seq, the descriptor, 8 levels");
    assert_eq!((prices.cells(), prices.copies()), (8, 2));

    // The feed publishes while the strategy and this thread read
    let fed = |engine: &mut Engine| engine.with_node("feed", |feed: &FeedNode| feed.sent.get()).unwrap();
    while fed(&mut engine) < 20000 {
        engine.poll();
        for symbol in 0..SYMBOLS {
            if let Some((version, quote)) = outside.get(SymbolId(symbol)) {
                assert_eq!((quote.seq % SYMBOLS, quote.seq / SYMBOLS + 1), (symbol, version));
                assert_eq!(quote.ask, quote.bid + 1);
            }
        }
    }
    engine.poll();
    for node in ["strategy", "risk"] {
        let (reads, wrong, versions) = engine
            .with_node(node, |node: &ReaderNode| {
                node.poll();
                (node.reads.get(), node.wrong.get(), node.versions.borrow().clone())
            })
            .unwrap();
        assert!(reads > 0);
        assert_eq!((wrong, versions), (0, vec![4000; 5]), "{node}");
    }

    // The last of each symbol, in both versions, and the books with their arrays
    let (quote, books) = engine
        .with_node("risk", |node: &ReaderNode| {
            let mut buffer = Vec::new();
            let books: Vec<_> = (0..2)
                .map(|symbol| {
                    let read = node.books.read(SymbolId(symbol), &mut buffer);
                    read.map(|(version, book)| {
                        (
                            version,
                            book.seq,
                            book.array(BookMsg::LEVELS).iter().map(|level| level.price).collect(),
                        )
                    })
                })
                .collect::<Vec<Option<(u64, u64, Vec<i64>)>>>();
            (node.quotes.get(SymbolId(3)), books)
        })
        .unwrap();
    let quote = quote.unwrap();
    assert_eq!((quote.0, quote.1.seq, quote.1.bid), (4000, 19998, 199980));
    // A book every 10 quotes: of symbol 0 only, the last at 19990
    assert_eq!(books, [Some((2000, 19990, (0..6).collect())), None]);
    assert_eq!(outside.get(SymbolId(1)).unwrap().1.ask, 199961);
    assert_eq!(
        (outside.version(SymbolId(4)), outside.version(SymbolId(7)), outside.version(SymbolId(8))),
        (4000, 0, 0)
    );
    assert!(outside.get(SymbolId(7)).is_none(), "never published");
    assert!(outside.get(SymbolId(100)).is_none(), "beyond the table");
    engine.stop().unwrap();
}

/// A reader of any type gets the version of the dispatchers, and the bytes of their records
#[test]
fn a_raw_reader() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let config = "
symbols: [{ type: main, capacity: 8 }]
nodes:
  - { type: Feed, name: feed, thread: io, params: { quotes: 20 } }
  - { type: RawReader, name: raw }
  - { type: LVC, name: prices, params: { symbols: main, messages: [Quotes, Books] } }
";
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(config, "a.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    while engine.with_node("feed", |feed: &FeedNode| feed.sent.get()).unwrap() < 20 {
        engine.poll();
    }
    let read = |reader: &RawLvcReader, symbol| {
        let mut buffer = Vec::new();
        let read = reader.read(SymbolId(symbol), &mut buffer);
        read.map(|(version, record)| {
            (version, record.bytes().len(), to_json(reader.info(), record.bytes(), None))
        })
    };
    let (quotes, books) = engine
        .with_node("raw", move |raw: &RawReaderNode| {
            assert_eq!(
                (raw.quotes.message(), raw.quotes.info().name, raw.quotes.info().version),
                ("Quotes", "md.Quote", 2)
            );
            assert_eq!((raw.quotes.version(SymbolId(4)), raw.quotes.version(SymbolId(100))), (4, 0));
            let quotes = [4, 7, 100].map(|symbol| read(&raw.quotes, symbol));
            (quotes, read(&raw.books, 0))
        })
        .unwrap();
    assert_eq!(quotes, [Some((4, 24, r#"{"seq":19,"bid":190,"ask":191}"#.into())), None, None]);
    // A book every 10 quotes, with seq % 8 levels: compacted
    let book = r#"{"seq":10,"levels":[{"price":0},{"price":1}]}"#;
    assert_eq!(books, Some((2, 8 + 16 + 2 * 8, book.into())));
    engine.stop().unwrap();
}

#[test]
#[should_panic(expected = "node raw reads Quotes from an LVC before the engine started")]
fn a_raw_read_before_the_start() {
    let config = "
symbols: [{ type: main, capacity: 8 }]
nodes:
  - { type: RawReader, name: raw }
";
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(config, "a.yaml").unwrap()).unwrap();
    engine.with_node("raw", |raw: &RawReaderNode| raw.quotes.info()).unwrap();
}

/// Two threads publish the quotes: each writes them into the cells, with the lock of the cell, and a thread that gets
/// the quotes of the other one from a ring doesn't write them again
#[test]
fn writers_on_two_threads() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let config = "
symbols: [{ type: main, capacity: 8 }]
nodes:
  - { type: Feed, name: feed-a, thread: a, params: { quotes: 10000 } }
  - { type: Feed, name: feed-b, thread: b, params: { quotes: 10000 } }
  - { type: Count, name: count, thread: a }
  - { type: Disruptor, name: to-a, params: { capacity: 64, messages: [Quotes], threads: [a] } }
  - { type: LVC, name: prices, params: { symbols: main, messages: [Quotes] } }
";
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(config, "a.yaml").unwrap()).unwrap();
    let quotes = engine.lvc_reader::<QuoteV2Msg, MainSymbol>("Quotes").unwrap();
    engine.start().unwrap();
    assert_eq!(
        engine.lvc("prices").unwrap().to_string(),
        "lvc prices (symbols main, 8 cells, 2 copies): Quotes published by feed-a, feed-b, read by engine"
    );
    let fed =
        |engine: &mut Engine, feed: &str| engine.with_node(feed, |feed: &FeedNode| feed.sent.get()).unwrap();
    let mut last = [0; SYMBOLS as usize];
    while fed(&mut engine, "feed-a") < 10000 || fed(&mut engine, "feed-b") < 10000 {
        for symbol in 0..SYMBOLS {
            if let Some((version, quote)) = quotes.get(SymbolId(symbol)) {
                assert_eq!(
                    (quote.seq % SYMBOLS, quote.bid, quote.ask),
                    (symbol, 10 * quote.seq as i64, quote.bid + 1)
                );
                assert!(version >= last[symbol as usize]);
                last[symbol as usize] = version;
            }
        }
    }
    engine.stop().unwrap();
    assert_eq!(engine.with_node("count", |node: &CountNode| node.quotes.get()).unwrap(), 20000);
    // Each feed wrote each symbol 2000 times: once each
    for symbol in 0..SYMBOLS {
        assert_eq!(quotes.version(SymbolId(symbol)), 4000);
    }
}

#[test]
#[should_panic(expected = "node engine reads Quotes from an LVC before the engine started")]
fn a_read_before_the_start() {
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(CONFIG, "a.yaml").unwrap()).unwrap();
    engine.lvc_reader::<QuoteMsg, MainSymbol>("Quotes").unwrap().get(SymbolId(0));
}

#[test]
fn errors() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let lvc = |params: &str| {
        format!(
            "symbols: [{{ type: main, capacity: 8 }}]\nnodes:\n  - {{ type: Feed, thread: io, params: {{ quotes: 1 }} }}\n  - \
             {{ type: Reader }}\n  - {{ type: LVC, name: prices, params: {{ {params} }} }}\n"
        )
    };
    let quotes = "symbols: main, messages: [Quotes]";
    assert_eq!(
        start_error(&lvc(quotes)),
        "node Reader reads Books from an LVC: no LVC of the config keeps it"
    );
    assert_eq!(
        start_error(
            &(lvc("symbols: main, messages: [Quotes, Books]")
                + "  - { type: LVC, name: two, params: { symbols: main, messages: [Books] } }")
        ),
        "node Reader reads Books from an LVC: two LVCs keep it, prices and two"
    );
    assert_eq!(
        start_error(
            &(lvc("symbols: main, messages: [Quotes, Books]")
                + "  - { type: LVC, name: two, params: { symbols: main, messages: [Things] } }")
        ),
        "lvc two: keeps no message: no message name with a publisher matches Things"
    );
    assert_eq!(
        start_error(
            &(lvc("symbols: main, messages: [Quotes, Books]")
                + "  - { type: LVC, name: two, params: { symbols: main, messages: [Quotes] } }")
        ),
        "node Reader reads Quotes from an LVC: two LVCs keep it, prices and two"
    );
    assert_eq!(
        start_error(
            "symbols: [{ type: main, capacity: 8 }]\nnodes:\n  - { type: Feed, params: { quotes: 1 } }\n  - { type: LVC, name: prices, params: { symbols: main, messages: [Quotes] } }"
        ),
        "lvc prices: has no reader: nodes get one with NodeContext::lvc()"
    );
    let mut engine = Engine::new(registry());
    engine
        .configure(&parse_yaml(&lvc("symbols: main, messages: [Quotes, Books, Things]"), "a.yaml").unwrap())
        .unwrap();
    engine.lvc_reader::<ThingMsg, MainSymbol>("Quotes").unwrap();
    assert_eq!(
        engine.start().unwrap_err().to_string(),
        "node engine reads Quotes from an LVC: it reads other.Thing v1, the message is md.Quote v2"
    );
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(&lvc("symbols: main, messages: ['/.*/']"), "a.yaml").unwrap()).unwrap();
    engine.lvc_reader::<ThingMsg, MainSymbol>("Things").unwrap();
    assert_eq!(
        engine.start().unwrap_err().to_string(),
        "node engine reads Things from an LVC: lvc prices has no publisher of it: it keeps Books, Quotes"
    );
    assert_eq!(
        start_error(&lvc("symbols: main, messages: [A], copies: 5")),
        "a.yaml:5:80: copies: from 1 to 4"
    );
    assert_eq!(
        start_error(&lvc("symbols: main, messages: [A], shm: true")),
        "a.yaml:5:77: an LVC in shared memory is not there yet"
    );
    assert_eq!(
        start_error(&lvc("symbols: main, messages: [A], from: { instance: md, node: prices }")),
        "a.yaml:5:78: an LVC that reads another instance is not there yet"
    );
    assert_eq!(start_error(&lvc("symbols: stock, messages: [A]")), "a.yaml:5:51: unknown symbol type stock");
    assert_eq!(
        start_error("nodes: [{ type: LVC, params: { symbols: main, messages: [A] } }]"),
        "a.yaml:1:41: symbol type main is not activated"
    );
    assert_eq!(
        start_error("nodes: [{ type: LVC, thread: a, params: { symbols: main, messages: [A] } }]"),
        "a.yaml:1:30: an LVC has no thread: it keeps messages on the thread of their publisher, and its readers read \
         them on theirs"
    );
    assert_eq!(
        start_error("nodes: [{ type: LVC }]"),
        "a.yaml:1:9: an LVC needs params: symbols and messages"
    );
    assert!(start_error(&lvc("symbols: main, messages: [A], size: 1")).contains("unknown field `size`"));
}
