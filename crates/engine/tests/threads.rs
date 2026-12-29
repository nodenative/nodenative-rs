//! Nodes on threads, and the Disruptor nodes between them

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Mutex;
use std::thread;

use nodenative::config::parse_yaml;
use nodenative::{
    Engine, Flex, NoSymbol, Node, NodeContext, NodeResult, Publisher, Registry, SymbolId, element, message,
};
use serde::Deserialize;

#[message("trading.Order", version = 1)]
#[derive(Default)]
struct OrderMsg {
    order_id: u64,
    price: i64,
}

#[message("trading.Order", version = 2)]
struct OrderV2Msg {
    order_id: u64,
    price: i64,
    flags: u64,
}

#[element]
struct Level {
    price: i64,
}

#[message("md.Book", version = 1, arrays(levels: Level))]
struct BookMsg {
    seq: u64,
}

/// What every thread logs, in order
static LOG: Mutex<Vec<String>> = Mutex::new(Vec::new());
/// The tests run one after the other: their nodes write the log
static SERIAL: Mutex<()> = Mutex::new(());

fn log(entry: String) {
    LOG.lock().unwrap().push(entry);
}

fn take_log() -> Vec<String> {
    std::mem::take(&mut LOG.lock().unwrap())
}

fn thread_name() -> String {
    thread::current().name().unwrap_or("?").into()
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct FeedParams {
    orders: u64,
    /// Publishes them in start_publish, instead of in its poller
    at_start: bool,
    panic: bool,
}

/// Publishes orders v2 and books, from its poller. Not `Send`: it has an `Rc`.
struct FeedNode {
    params: FeedParams,
    sent: Cell<u64>,
    orders: Publisher<OrderV2Msg, NoSymbol>,
    books: Publisher<Flex<BookMsg>, NoSymbol>,
    book: RefCell<Box<Flex<BookMsg>>>,
    _not_send: Rc<()>,
}

impl Node for FeedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        log(format!("{} new on {}", ctx.name(), thread_name()));
        ctx.poll(Self::poll);
        Ok(Self {
            params: ctx.params()?,
            sent: Cell::new(0),
            orders: ctx.publisher::<_, NoSymbol>(&ctx.publish_name("orders", "Orders")?, &[])?,
            books: ctx.publisher::<_, NoSymbol>("Book", &[16])?,
            book: RefCell::new(BookMsg::boxed(16)),
            _not_send: Rc::new(()),
        })
    }

    fn start_publish(&self) -> NodeResult {
        if self.params.at_start {
            while self.poll() {}
        }
        Ok(())
    }
}

impl FeedNode {
    fn poll(&self) -> bool {
        let id = self.sent.get();
        if id >= self.params.orders {
            return false;
        }
        self.sent.set(id + 1);
        assert!(!self.params.panic, "feed panics");
        self.orders
            .publish(SymbolId(id % 5), &OrderV2Msg { order_id: id, price: 10 * id as i64, flags: 1 })
            .unwrap();
        if id.is_multiple_of(10) {
            let mut book = self.book.borrow_mut();
            book.clear();
            book.seq = id;
            for price in 0..id % 16 {
                book.array_mut(BookMsg::LEVELS).push(Level { price: price as i64 }).unwrap();
            }
            self.books.publish(SymbolId(id % 5), &book).unwrap();
        }
        true
    }
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct StrategyParams {
    books: bool,
    /// Publishes an ack of each order
    ack: bool,
    panic: bool,
}

impl Default for StrategyParams {
    fn default() -> Self {
        Self { books: true, ack: false, panic: false }
    }
}

/// Gets orders, in the older version, and books
#[derive(Default)]
struct StrategyNode {
    orders: RefCell<Vec<u64>>,
    books: RefCell<Vec<(u64, usize)>>,
    wrong: Cell<u64>,
    ack: Option<Publisher<OrderMsg, NoSymbol>>,
    panic: bool,
}

impl Node for StrategyNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        log(format!("{} new on {}", ctx.name(), thread_name()));
        let params: StrategyParams = ctx.params()?;
        ctx.subscribe::<_, NoSymbol>(&ctx.subscribe_name("orders", "Orders")?, Self::on_order)?;
        if params.books {
            ctx.subscribe::<_, NoSymbol>("Book", Self::on_book)?;
        }
        let ack = params
            .ack
            .then(|| ctx.publisher::<_, NoSymbol>(&ctx.publish_name("ack", None)?, &[]))
            .transpose()?;
        Ok(Self { ack, panic: params.panic, ..Self::default() })
    }

    fn start_receive(&self) -> NodeResult {
        log(format!("start_receive on {}", thread_name()));
        Ok(())
    }

    fn stop_receive(&self) -> NodeResult {
        log(format!("stop_receive on {}", thread_name()));
        Ok(())
    }
}

impl StrategyNode {
    fn on_order(&self, symbol: SymbolId, order: &OrderMsg) {
        assert!(!self.panic, "strategy panics");
        let expected = self.orders.borrow().last().map_or(0, |last| last + 1);
        if order.order_id != expected
            || symbol.0 != order.order_id % 5
            || order.price != 10 * order.order_id as i64
        {
            self.wrong.set(self.wrong.get() + 1);
        }
        self.orders.borrow_mut().push(order.order_id);
        if let Some(ack) = &self.ack {
            ack.publish(symbol, order).unwrap();
        }
    }

    fn on_book(&self, _: SymbolId, book: &Flex<BookMsg>) {
        let levels = book.array(BookMsg::LEVELS);
        if levels.iter().enumerate().any(|(i, level)| level.price != i as i64) {
            self.wrong.set(self.wrong.get() + 1);
        }
        self.books.borrow_mut().push((book.seq, levels.len()));
    }
}

/// Counts the orders and books it gets, from any feed
#[derive(Default)]
struct TallyNode {
    orders: Cell<u64>,
    ids: Cell<u64>,
    books: Cell<u64>,
}

impl Node for TallyNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe::<_, NoSymbol>("Orders", |node: &Self, _, order: &OrderMsg| {
            node.orders.set(node.orders.get() + 1);
            node.ids.set(node.ids.get() + order.order_id);
        })?;
        ctx.subscribe::<_, NoSymbol>("Book", |node: &Self, _, _: &Flex<BookMsg>| {
            node.books.set(node.books.get() + 1)
        })?;
        Ok(Self::default())
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry.add_message::<OrderMsg>().unwrap().add_message::<OrderV2Msg>().unwrap();
    registry.add_message::<Flex<BookMsg>>().unwrap();
    registry.add_node::<FeedNode>("Feed").unwrap().add_node::<StrategyNode>("Strategy").unwrap();
    registry.add_node::<TallyNode>("Tally").unwrap();
    registry
}

fn engine(config: &str) -> Engine {
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(config, "a.yaml").unwrap()).unwrap();
    engine
}

fn start_error(config: &str) -> String {
    let mut engine = Engine::new(registry());
    match engine.configure(&parse_yaml(config, "a.yaml").unwrap()) {
        Ok(()) => engine.start().unwrap_err().to_string(),
        Err(e) => e.to_string(),
    }
}

/// The orders and books a strategy got, and whether they were wrong
fn received(engine: &mut Engine, node: &str) -> (Vec<u64>, Vec<(u64, usize)>, u64) {
    engine
        .with_node(node, |node: &StrategyNode| {
            (node.orders.borrow().clone(), node.books.borrow().clone(), node.wrong.get())
        })
        .unwrap()
}

const FEED: &str = "
threads: [{ name: io, wait: spin }, { name: strategy, wait: yield }]
nodes:
  - { type: Feed, name: feed, thread: io, params: { orders: 5000 } }
  - { type: Strategy, name: here, thread: io }
  - { type: Strategy, name: there, thread: strategy }
  - { type: Strategy, name: engine }
  - { type: Disruptor, name: bus, params: { capacity: 64, messages: [Orders, '/Bo.*/'] } }
";

#[test]
fn messages_between_threads() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    take_log();
    let mut engine = engine(FEED);
    assert_eq!(engine.thread_names().collect::<Vec<_>>(), ["engine", "io", "strategy"]);
    assert_eq!(
        take_log(),
        [
            "feed new on io",
            "here new on io",
            "there new on strategy",
            "engine new on tests::messages_between_threads"
        ]
        .map(|entry| entry.replace("tests::", ""))
    );
    engine.start().unwrap();
    let bus = engine.disruptor("bus").unwrap();
    assert_eq!(bus.messages(), ["Book", "Orders"]);
    assert!(
        bus.to_string()
            .starts_with("disruptor bus: messages Book, Orders; from io; to engine, strategy; 64 slots")
    );

    let fed = |engine: &mut Engine| engine.with_node("feed", |feed: &FeedNode| feed.sent.get()).unwrap();
    while fed(&mut engine) < 5000 {
        engine.poll();
    }
    engine.stop().unwrap();
    let books: Vec<_> = (0..500).map(|i| (i * 10, (i * 10 % 16) as usize)).collect();
    for node in ["here", "there", "engine"] {
        let (orders, got, wrong) = received(&mut engine, node);
        assert_eq!(orders.len(), 5000, "{node}: the stop brings what is in the rings");
        assert_eq!((got, wrong), (books.clone(), 0), "{node}");
    }
}

/// The phases of all threads go one after the other, in the order of the config
#[test]
fn phases_in_order_on_all_threads() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine = engine(FEED);
    take_log();
    engine.start().unwrap();
    engine.stop().unwrap();
    let log: Vec<_> = take_log().into_iter().filter(|entry| !entry.contains(" new ")).collect();
    let me = thread_name();
    assert_eq!(
        log,
        [
            "start_receive on io".to_string(),
            "start_receive on strategy".into(),
            format!("start_receive on {me}"),
            format!("stop_receive on {me}"),
            "stop_receive on strategy".into(),
            "stop_receive on io".into()
        ]
    );
}

/// A ring smaller than the messages of start_publish: the subscribers take them while the start goes on
#[test]
fn a_chain_of_threads_with_full_rings() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let config = "
nodes:
  - { type: Feed, name: feed, thread: a, params: { orders: 3000, at_start: true } }
  - { type: Strategy, name: middle, thread: b, params: { ack: true }, publish: { ack: Acks } }
  - { type: Strategy, name: last, subscribe: { orders: Acks }, params: { books: false } }
  - { type: Disruptor, name: ab, params: { capacity: 4, messages: [Orders, Book], fullDisruptorReport: true } }
  - { type: Disruptor, name: b-engine, params: { capacity: 2, messages: [Acks] } }
";
    let mut engine = engine(config);
    engine.start().unwrap();
    assert!(engine.disruptor("ab").unwrap().full_count() > 0, "the feed waited");
    assert_eq!(engine.disruptor("b-engine").unwrap().full_count(), 0, "not counted without the report");
    engine.stop().unwrap();
    let (orders, _, wrong) = received(&mut engine, "last");
    assert_eq!((orders.len(), wrong), (3000, 0));
}

/// Two threads publish the same names: every subscriber gets the messages of both, once
#[test]
fn a_name_published_on_two_threads() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let config = "
nodes:
  - { type: Feed, name: feed-a, thread: a, params: { orders: 1000 } }
  - { type: Feed, name: feed-b, thread: b, params: { orders: 1000 } }
  - { type: Tally, name: on-a, thread: a }
  - { type: Tally, name: on-c, thread: c }
  - { type: Tally, name: on-engine }
  - { type: Disruptor, name: to-a, params: { capacity: 16, messages: [Orders, Book], threads: [a] } }
  - { type: Disruptor, name: to-others, params: { capacity: 16, messages: [Orders, Book], threads: [c, engine] } }
";
    let mut engine = engine(config);
    engine.start().unwrap();
    let to_a = engine.disruptor("to-a").unwrap().ring().unwrap();
    assert_eq!((to_a.publishers(), to_a.subscribers()), (&["b".into()][..], &["a".into()][..]));
    let others = engine.disruptor("to-others").unwrap().ring().unwrap();
    assert_eq!(others.publishers(), ["a", "b"]);
    assert_eq!(others.subscribers(), ["engine", "c"]);
    let fed =
        |engine: &mut Engine, feed: &str| engine.with_node(feed, |feed: &FeedNode| feed.sent.get()).unwrap();
    while fed(&mut engine, "feed-a") < 1000 || fed(&mut engine, "feed-b") < 1000 {
        engine.poll();
    }
    engine.stop().unwrap();
    for node in ["on-a", "on-c", "on-engine"] {
        let got = engine
            .with_node(node, |node: &TallyNode| (node.orders.get(), node.ids.get(), node.books.get()))
            .unwrap();
        // The messages that thread a gets from b don't go back into to-others
        assert_eq!(got, (2000, 2 * 999 * 1000 / 2, 200), "{node}");
    }
}

#[test]
fn a_panic_on_a_thread_ends_run() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    for (feed, thread_of) in [("{ orders: 10, panic: true }", "io"), ("{ orders: 10 }", "strategy")] {
        let mut config = FEED.replace("{ orders: 5000 }", feed);
        if thread_of == "strategy" {
            config = config.replace("thread: strategy }", "thread: strategy, params: { panic: true } }");
        }
        let mut engine = engine(&config);
        let panicked = format!("the thread {thread_of} panicked");
        // The strategy may get its first order, and panic, before the start is over: then the start stops the others
        if let Err(e) = engine.start() {
            assert_eq!(e.to_string(), panicked);
            continue;
        }
        assert_eq!(engine.run(|| false).unwrap_err().to_string(), panicked);
        assert_eq!(engine.stop().unwrap_err().to_string(), panicked, "the others stop");
    }
}

#[test]
fn errors() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let nodes = "nodes:\n  - { type: Feed, thread: io }\n  - { type: Strategy, thread: s }\n";
    assert_eq!(
        start_error(nodes),
        "message Book is published on the thread io and subscribed on the thread s, by Strategy: add a node of type \
         Disruptor that carries it"
    );
    let bus = |params: &str| format!("{nodes}  - {{ type: Disruptor, name: bus, params: {{ {params} }} }}\n");
    assert_eq!(
        start_error(
            &(bus("capacity: 8, messages: [Orders, Book]")
                + "  - { type: Disruptor, name: two, params: { capacity: 8, messages: ['/.*/'] } }")
        ),
        "message Book comes to the thread s through two disruptors, bus and two"
    );
    assert_eq!(
        start_error(
            &(bus("capacity: 8, messages: ['/.*/'], threads: [s]")
                + "  - { type: Disruptor, name: two, params: { capacity: 8, messages: ['/.*/'], threads: [engine] } }")
        ),
        "disruptor two: carries no message: no subscriber on another thread than the publisher needs /.*/"
    );
    assert_eq!(
        start_error(&bus("capacity: 8, messages: ['/.*/'], threads: [z]")),
        "a.yaml:4:87: disruptor bus: no node runs on the thread z"
    );
    assert_eq!(
        start_error(
            &(bus("capacity: 8, messages: ['/.*/']")
                + "  - { type: Strategy, name: acks, thread: s, params: { ack: true }, publish: { ack: Acks } }\n  - { type: Strategy, name: back, thread: io, subscribe: { orders: Acks } }")
        ),
        "disruptor bus: the thread io publishes into it and receives from it: when the ring is full, it would wait for \
         itself. Use two disruptors, or the param threads"
    );
    assert_eq!(
        start_error(
            "nodes:\n  - { type: Feed, thread: a }\n  - { type: Feed, name: b, thread: b }\n  - { type: Tally, thread: a }\n  \
             - { type: Tally, name: c, thread: c }\n  - { type: Disruptor, name: bus, params: { capacity: 8, messages: ['/.*/'] } }"
        ),
        "disruptor bus: the thread a publishes into it and receives from it: when the ring is full, it would wait for \
         itself. Use two disruptors, or the param threads"
    );
    assert_eq!(
        start_error(&bus("capacity: 1, messages: [Orders]")),
        "a.yaml:4:55: capacity: from 2 to 2^31 slots"
    );
    assert_eq!(
        start_error(&bus("capacity: 8, messages: ['/(/']")).split(':').take(4).collect::<Vec<_>>().join(":"),
        "a.yaml:4:69: wrong regular expression /(/"
    );
    assert_eq!(
        start_error(&bus("capacity: 8, messages: []")),
        "a.yaml:4:68: messages: at least one message name or /regular expression/"
    );
    assert_eq!(
        start_error(&bus("capacity: 8, messages: [A], shm: true")),
        "a.yaml:4:78: a Disruptor in shared memory is not there yet"
    );
    assert!(start_error(&bus("capacity: 8, messages: [A], size: 1")).contains("unknown field `size`"));
    assert_eq!(
        start_error("nodes: [{ type: Disruptor, thread: a, params: { capacity: 2, messages: [A] } }]"),
        "a.yaml:1:36: a Disruptor has no thread: it is between the threads"
    );
    assert_eq!(
        start_error("threads: [{ name: io }, { name: io, wait: spin }]"),
        "a.yaml:1:25: the thread io is there twice"
    );
    assert!(start_error("threads: [{ name: io, wait: fast }]").contains("unknown variant `fast`"));
    assert_eq!(
        Registry::new().add_node::<FeedNode>("Disruptor").map(drop).unwrap_err().to_string(),
        "node Disruptor is a type of nodenative"
    );
}
