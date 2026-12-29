//! The MsgPrinter node: the cases of `MsgPrinter_test.cpp` of the C++ nodenative

use std::io::Write;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use nodenative::config::parse_yaml;
use nodenative::{
    Engine, Flex, MainSymbol, MsgPrinter, NoSymbol, Node, NodeContext, NodeResult, Publisher, Record,
    Registry, SymbolId, SymbolIdOf, element, message,
};

#[message("trading.Order", version = 1)]
struct OrderMsg {
    order_id: u64,
    price: i64,
    qty: u32,
    _pad0: u32,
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
    seq: u64,
}

/// A message whose fields all start with _
#[message("test.Opaque", version = 1)]
struct OpaqueMsg {
    _value: u64,
}

/// Publishes Orders, BookUS and Status
struct FeedNode {
    orders: Publisher<OrderMsg, MainSymbol>,
    books: Publisher<Flex<BookMsg>, MainSymbol>,
    status: Publisher<OpaqueMsg, NoSymbol>,
}

impl Node for FeedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        Ok(Self {
            orders: ctx.publisher::<_, MainSymbol>("Orders", &[])?,
            books: ctx.publisher::<_, MainSymbol>("BookUS", &[4])?,
            status: ctx.publisher::<_, NoSymbol>("Status", &[])?,
        })
    }
}

impl FeedNode {
    fn order(&self, symbol: SymbolId, id: u64) {
        let order = OrderMsg { order_id: id, price: id as i64 * 10, qty: 3, _pad0: 0 };
        self.orders.publish(SymbolIdOf::new(symbol), &order).unwrap();
    }

    fn book(&self, symbol: SymbolId) {
        self.books.publish(SymbolIdOf::new(symbol), &book()).unwrap();
    }

    fn status(&self) {
        self.status.publish(SymbolId::UNDEFINED, &OpaqueMsg { _value: 1 }).unwrap();
    }
}

fn book() -> Box<Flex<BookMsg>> {
    let mut book = BookMsg::boxed(4);
    book.seq = 9;
    book.array_mut(BookMsg::LEVELS).push(BookLevel { price: 100, qty: 5, _pad0: 0 }).unwrap();
    book
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry.add_message::<OrderMsg>().unwrap().add_message::<Flex<BookMsg>>().unwrap();
    registry.add_message::<OpaqueMsg>().unwrap().add_node::<FeedNode>("Feed").unwrap();
    registry
}

/// The tests share the log
static SERIAL: Mutex<()> = Mutex::new(());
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

/// The lines logged from now on, by every thread
fn log() -> std::sync::MutexGuard<'static, ()> {
    static INSTALLED: OnceLock<()> = OnceLock::new();
    INSTALLED.get_or_init(|| {
        let subscriber = tracing_subscriber::fmt()
            .with_writer(|| LogWriter)
            .with_ansi(false)
            .without_time()
            .with_target(false)
            .finish();
        tracing::subscriber::set_global_default(subscriber).unwrap();
    });
    let serial = SERIAL.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    LOG.lock().unwrap().clear();
    serial
}

fn lines() -> Vec<String> {
    String::from_utf8(LOG.lock().unwrap().clone()).unwrap().lines().map(str::to_owned).collect()
}

fn started(config: &str) -> Engine {
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(config, "a.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    engine
}

/// Until the printer took `count` messages from its ring
fn wait_printed(engine: &mut Engine, count: u64) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while engine.with_node("printer", |printer: &MsgPrinter| printer.printed()).unwrap() < count {
        assert!(Instant::now() < deadline, "printed fewer than {count}");
        std::thread::yield_now();
    }
}

#[test]
fn pretty() {
    let _log = log();
    let mut engine = started(
        "
symbols: [{ type: main, capacity: 8 }]
nodes:
  - { type: Feed, name: feed, thread: feed }
  - { type: MsgPrinter, name: printer, thread: printer, params: { messages: [Orders, '/Book.*/', Status], symbols: main } }
",
    );
    let table = engine.symbol_table::<MainSymbol>().unwrap();
    let aapl = table.get_index(&MainSymbol::new("AAPL").unwrap()).unwrap();
    let unnamed = table.get_index(&MainSymbol::new("").unwrap()).unwrap();
    let messages = engine.with_node("printer", |printer: &MsgPrinter| printer.messages()).unwrap();
    assert_eq!(messages, ["BookUS", "Orders", "Status"], "in the order of the names");

    engine
        .with_node("feed", move |feed: &FeedNode| {
            feed.order(aapl, 7);
            feed.order(SymbolId(5), 8); // not in the table
            feed.book(aapl);
            feed.status();
        })
        .unwrap();
    wait_printed(&mut engine, 4);
    let printed: Vec<String> = lines()
        .into_iter()
        .filter(|line| line.contains("printer") && !line.contains("ring of node"))
        .collect();
    assert_eq!(
        printed,
        [
            " INFO msg printer printer: BookUS, Orders, Status (pretty)",
            " INFO printer Orders AAPL: trading.Order{order_id: 7, price: 70, qty: 3}",
            " INFO printer Orders #5: trading.Order{order_id: 8, price: 80, qty: 3}",
            " INFO printer BookUS AAPL: md.Book{instrument_id: 0, seq: 9, levels: [{price: 100, qty: 5}]}",
            " INFO printer Status -: test.Opaque{}",
        ]
    );

    let order = OrderMsg { order_id: 7, price: 70, qty: 3, _pad0: 0 };
    let format = move |printer: &MsgPrinter| {
        let book = book();
        [
            printer.format("Orders", aapl, order.raw().bytes()),
            printer.format("BookUS", SymbolId(6), book.raw().bytes()),
            printer.format("Orders", unnamed, order.raw().bytes()),
            printer.format("Trades", aapl, order.raw().bytes()),
        ]
    };
    assert_eq!(
        engine.with_node("printer", format).unwrap(),
        [
            Some("Orders AAPL: trading.Order{order_id: 7, price: 70, qty: 3}".to_owned()),
            Some("BookUS #6: md.Book{instrument_id: 0, seq: 9, levels: [{price: 100, qty: 5}]}".to_owned()),
            Some("Orders #1: trading.Order{order_id: 7, price: 70, qty: 3}".to_owned()),
            None
        ]
    );
    engine.stop().unwrap();
}

#[test]
fn json() {
    let _log = log();
    let mut engine = started(
        "
symbols: [{ type: main, capacity: 8 }] # the IDs the feed publishes
nodes:
  - { type: Feed, name: feed, thread: feed }
  - { type: MsgPrinter, name: printer, params: { messages: [Orders], format: json } }
",
    );
    engine.with_node("feed", |feed: &FeedNode| feed.order(SymbolId(2), 7)).unwrap();
    // The pollers of the engine's thread run in its loop
    let deadline = Instant::now() + Duration::from_secs(10);
    while !lines().iter().any(|line| line.contains("printer Orders")) {
        assert!(Instant::now() < deadline, "not printed");
        engine.poll();
        std::thread::yield_now();
    }
    assert!(lines().contains(&r#" INFO printer Orders #2: {"order_id":7,"price":70,"qty":3}"#.to_owned()));
    engine.stop().unwrap();
}

/// Until `thread` sleeps, then the times it slept in `time`
fn slept(engine: &Engine, thread: &str, time: Duration) -> u64 {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !engine.sleeps(thread).unwrap().asleep {
        assert!(Instant::now() < deadline, "{thread} never slept");
        std::thread::yield_now();
    }
    // A command roused it, at the start or from with_node: its next sleep returns at once
    std::thread::sleep(Duration::from_millis(20));
    let before = engine.sleeps(thread).unwrap().slept;
    std::thread::sleep(time);
    engine.sleeps(thread).unwrap().slept - before
}

/// The publishers of the ring wake the thread of the printer: idle, it doesn't wake every interval
#[test]
fn an_idle_printer_does_not_wake_its_thread() {
    let _log = log();
    let mut engine = started(
        "
symbols: [{ type: main, capacity: 8 }]
threads: [{ name: printer, interval: 1ms }]
nodes:
  - { type: Feed, name: feed, thread: feed }
  - { type: MsgPrinter, name: printer, thread: printer, params: { messages: [Orders] } }
",
    );
    assert_eq!(slept(&engine, "printer", Duration::from_millis(200)), 0);
    engine.with_node("feed", |feed: &FeedNode| feed.order(SymbolId(1), 1)).unwrap();
    wait_printed(&mut engine, 1);
    assert_eq!(slept(&engine, "printer", Duration::from_millis(200)), 0);
    engine.stop().unwrap();
}

/// What is still in the ring at the stop is printed
#[test]
fn the_rest_at_the_stop() {
    let _log = log();
    let mut engine = started(
        "
symbols: [{ type: main, capacity: 8 }]
nodes:
  - { type: Feed, name: feed, thread: feed }
  - { type: MsgPrinter, name: printer, thread: printer, params: { messages: [Orders], capacity: 4096 } }
",
    );
    engine
        .with_node("feed", |feed: &FeedNode| {
            for id in 0..1000 {
                feed.order(SymbolId(1), id);
            }
        })
        .unwrap();
    engine.stop().unwrap();
    assert_eq!(engine.with_node("printer", |printer: &MsgPrinter| printer.printed()).unwrap(), 1000);
    assert_eq!(lines().iter().filter(|line| line.contains("printer Orders #1:")).count(), 1000);
}

fn error(config: &str) -> String {
    let mut engine = Engine::new(registry());
    match engine.configure(&parse_yaml(config, "a.yaml").unwrap()) {
        Ok(()) => engine.start().map_or_else(|e| e.to_string(), |()| "no error".into()),
        Err(e) => e.to_string(),
    }
}

#[test]
fn errors() {
    let _log = log();
    let feed = "nodes:\n  - { type: Feed, name: feed, thread: feed }\n";
    let printer = |params: &str| {
        let printer = format!("  - {{ type: MsgPrinter, name: printer, params: {params} }}");
        error(&format!("{feed}{printer}\nsymbols: [{{ type: main, capacity: 8 }}]"))
    };
    let column = |params: &str, text: &str| {
        "  - { type: MsgPrinter, name: printer, params: ".len() + params.find(text).unwrap() + 1
    };

    let params = "{ messages: [Orders], format: xml }";
    assert_eq!(
        printer(params),
        format!(
            "node printer, new: a.yaml:3:{}: unknown variant `xml`, expected `pretty` or `json`",
            column(params, "xml")
        )
    );
    let params = "{ messages: ['/Orders(/'] }";
    assert!(
        printer(params).starts_with(&format!(
            "node printer, new: a.yaml:3:{}: wrong regular expression /Orders(/",
            column(params, "'/")
        )),
        "{}",
        printer(params)
    );
    let params = "{ messages: [Orders], level: info }";
    assert!(
        printer(params)
            .contains("unknown field `level`, expected one of `messages`, `format`, `symbols`, `capacity`"),
        "{}",
        printer(params)
    );
    let params = "{ format: json }";
    assert!(
        printer(params).ends_with(&format!("a.yaml:3:{}: missing field `messages`", column(params, "{"))),
        "{}",
        printer(params)
    );
    let params = "{ messages: [Orders], symbols: venues }";
    assert!(
        printer(params).contains(&format!("a.yaml:3:{}: ", column(params, "venues"))),
        "{}",
        printer(params)
    );
    assert!(
        error(&format!("{feed}  - {{ type: MsgPrinter, name: printer }}"))
            .contains("a MsgPrinter needs params")
    );

    assert!(
        printer("{ messages: [Trades] }")
            .ends_with("the ring of node printer: no message name with a publisher matches Trades"),
        "{}",
        printer("{ messages: [Trades] }")
    );
    let same_thread = error(&format!(
        "{feed}  - {{ type: MsgPrinter, name: printer, thread: feed, params: {{ messages: [Orders] }} }}\n\
         symbols: [{{ type: main, capacity: 8 }}]"
    ));
    assert!(same_thread.contains("the thread feed publishes Orders and reads the ring"), "{same_thread}");
}
