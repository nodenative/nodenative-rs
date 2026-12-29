//! The ring of a node: the messages of the names it matches, from every thread that publishes them

use std::cell::{Cell, RefCell};
use std::io::Write;
use std::sync::{Mutex, MutexGuard, OnceLock};

use nodenative::config::parse_yaml;
use nodenative::latency::cpu_ticks;
use nodenative::{
    Engine, Flex, MsgSymbols, NoSymbol, Node, NodeContext, NodeResult, NodeRing, Publisher, RawRecord,
    Record, Registry, RingStart, SymbolId, element, message,
};
use serde::Deserialize;

#[message("trading.Order", version = 1)]
struct OrderMsg {
    id: u64,
}

#[element]
struct Level {
    price: i64,
}

#[message("md.Book", version = 1, arrays(levels: Level))]
struct BookMsg {
    seq: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FeedParams {
    first: u64,
    count: u64,
    /// Orders published in `start_publish`, before the threads' pollers run: `first` on
    #[serde(default)]
    at_start: u64,
}

/// Publishes orders `first..first + count` for symbol `id % 3`, and a book with `id % 4` levels for every tenth
struct FeedNode {
    params: FeedParams,
    sent: Cell<u64>,
    orders: Publisher<OrderMsg, NoSymbol>,
    books: Publisher<Flex<BookMsg>, NoSymbol>,
    book: RefCell<Box<Flex<BookMsg>>>,
}

impl Node for FeedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.poll(Self::poll);
        Ok(Self {
            params: ctx.params()?,
            sent: Cell::new(0),
            orders: ctx.publisher::<_, NoSymbol>("Orders", &[])?,
            books: ctx.publisher::<_, NoSymbol>("Books", &[4])?,
            book: RefCell::new(BookMsg::boxed(4)),
        })
    }

    fn start_publish(&self) -> NodeResult {
        self.start();
        Ok(())
    }
}

impl FeedNode {
    fn start(&self) {
        for id in self.params.first..self.params.first + self.params.at_start {
            self.orders.publish(SymbolId(id % 3), &OrderMsg { id }).unwrap();
        }
    }

    fn poll(&self) -> bool {
        if self.sent.get() == self.params.count {
            return false;
        }
        let id = self.params.first + self.sent.get();
        self.sent.set(self.sent.get() + 1);
        self.orders.publish(SymbolId(id % 3), &OrderMsg { id }).unwrap();
        if id.is_multiple_of(10) {
            let mut book = self.book.borrow_mut();
            book.clear();
            book.seq = id;
            for price in 0..id % 4 {
                book.array_mut(BookMsg::LEVELS).push(Level { price: price as i64 }).unwrap();
            }
            self.books.publish(SymbolId(id % 3), &book).unwrap();
        }
        true
    }
}

/// Reads its ring: the sum of the order IDs, and of the levels of the books
#[derive(Default)]
struct CollectorNode {
    ring: Option<NodeRing>,
    started: RefCell<Option<RingStart>>,
    /// Of the ring, and their capacities
    names: RefCell<Vec<String>>,
    orders: Cell<u64>,
    ids: Cell<u64>,
    books: Cell<u64>,
    levels: Cell<u64>,
    wrong: Cell<u64>,
    /// `timed: true` in its params: the frames start with the ticks of the publish
    timed: bool,
    /// Of the start: the publishes come after
    start_ticks: Cell<u64>,
    /// Frames whose ticks are between the start and their read
    in_time: Cell<u64>,
}

impl Node for CollectorNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let params = ctx.info().config.get("params").expect("params").clone();
        let capacity = params.get("capacity").map_or(Ok(64), |value| value.to())?;
        let timed = params.get("timed").map_or(Ok(false), |value| value.to())?;
        let messages = params.get("messages").expect("messages");
        ctx.poll_input(Self::poll);
        let ring = if timed {
            ctx.timed_ring(messages, capacity, MsgSymbols::Any)?
        } else {
            ctx.ring(messages, capacity, MsgSymbols::Any)?
        };
        Ok(Self { ring: Some(ring), timed, start_ticks: Cell::new(cpu_ticks()), ..Self::default() })
    }

    fn pre_start_receive(&self) -> NodeResult {
        let started = self.ring.as_ref().unwrap().take().expect("the start created the ring");
        let names =
            started.messages.iter().map(|message| format!("{} {:?}", message.name, message.capacities));
        *self.names.borrow_mut() = names.collect();
        assert!(self.ring.as_ref().unwrap().take().is_none(), "once");
        assert_eq!(started.timed, self.timed);
        *self.started.borrow_mut() = Some(started);
        Ok(())
    }

    fn stop_receive(&self) -> NodeResult {
        while self.poll() {}
        Ok(())
    }
}

impl CollectorNode {
    fn poll(&self) -> bool {
        let mut started = self.started.borrow_mut();
        let RingStart { reader, messages, .. } = started.as_mut().expect("started");
        let taken = reader.poll(64, |frame| {
            let mut bytes = frame.bytes;
            if self.timed {
                let ticks: u64 = bytemuck::pod_read_unaligned(&bytes[..8]);
                if (self.start_ticks.get()..=cpu_ticks()).contains(&ticks) {
                    self.in_time.set(self.in_time.get() + 1);
                }
                bytes = &bytes[8..];
            }
            let symbol: SymbolId = bytemuck::pod_read_unaligned(&bytes[..8]);
            let record = RawRecord::from(&bytes[8..]);
            match messages[frame.kind as usize].name.as_str() {
                "Orders" => {
                    // SAFETY: the ring carries records of the name's version
                    let order = unsafe { record.as_fixed::<OrderMsg>() };
                    self.orders.set(self.orders.get() + 1);
                    self.ids.set(self.ids.get() + order.id);
                    if symbol != SymbolId(order.id % 3) {
                        self.wrong.set(self.wrong.get() + 1);
                    }
                }
                _ => {
                    // SAFETY: the same, with the arrays compacted
                    let book = unsafe { <Flex<BookMsg>>::from_raw(record) };
                    let levels = book.array(BookMsg::LEVELS);
                    self.books.set(self.books.get() + 1);
                    self.levels.set(self.levels.get() + levels.len() as u64);
                    if levels.len() as u64 != book.seq % 4
                        || record.bytes().len() != 8 + 16 + levels.len() * 8
                    {
                        self.wrong.set(self.wrong.get() + 1);
                    }
                }
            }
        });
        taken != 0
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry.add_message::<OrderMsg>().unwrap().add_message::<Flex<BookMsg>>().unwrap();
    registry.add_node::<FeedNode>("Feed").unwrap().add_node::<CollectorNode>("Collector").unwrap();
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

/// The test alone, and the lines logged from now on, by every thread
fn serial() -> MutexGuard<'static, ()> {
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

fn start_error(config: &str) -> String {
    let mut engine = Engine::new(registry());
    match engine.configure(&parse_yaml(config, "a.yaml").unwrap()) {
        Ok(()) => engine.start().unwrap_err().to_string(),
        Err(e) => e.to_string(),
    }
}

#[test]
fn messages_of_all_threads() {
    all_threads(false);
}

/// The same with the ticks of the publish before each frame, for the latency of the ring and the node
#[test]
fn timed_frames() {
    all_threads(true);
}

fn all_threads(timed: bool) {
    let _serial = serial();
    let config = format!(
        "
nodes:
  - {{ type: Feed, name: a, thread: a, params: {{ first: 0, count: 3000 }} }}
  - {{ type: Feed, name: b, thread: b, params: {{ first: 3000, count: 2000 }} }}
  - {{ type: Collector, name: out, thread: out, params: {{ capacity: 16, messages: [Orders, '/Bo.*/'], timed: {timed} \
         }} }}
"
    );
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(&config, "a.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    let sent =
        |engine: &mut Engine, node: &str| engine.with_node(node, |feed: &FeedNode| feed.sent.get()).unwrap();
    while sent(&mut engine, "a") < 3000 || sent(&mut engine, "b") < 2000 {
        std::thread::yield_now();
    }
    engine.stop().unwrap();
    let got = engine
        .with_node("out", |node: &CollectorNode| {
            (node.orders.get(), node.ids.get(), node.books.get(), node.levels.get(), node.wrong.get())
        })
        .unwrap();
    let names = engine.with_node("out", |node: &CollectorNode| node.names.borrow().clone()).unwrap();
    assert_eq!(names, ["Books [4]", "Orders []"], "in the order of the names");
    let levels: u64 = (0..5000).filter(|id: &u64| id.is_multiple_of(10)).map(|id| id % 4).sum();
    assert_eq!(got, (5000, 4999 * 5000 / 2, 500, levels, 0));
    let in_time = engine.with_node("out", |node: &CollectorNode| node.in_time.get()).unwrap();
    assert_eq!(in_time, if timed { 5500 } else { 0 });
}

/// A node that publishes more than the ring holds in its `start_publish`: the ring is read from `start_receive` on, or
/// the start would wait for itself
#[test]
fn a_full_ring_at_the_start() {
    let _serial = serial();
    let config = "
nodes:
  - { type: Feed, name: a, thread: a, params: { first: 0, count: 0, at_start: 1000 } }
  - { type: Collector, name: out, thread: out, params: { capacity: 16, messages: [Orders] } }
";
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(config, "a.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    engine.stop().unwrap();
    let got = engine.with_node("out", |node: &CollectorNode| (node.orders.get(), node.ids.get())).unwrap();
    assert_eq!(got, (1000, 999 * 1000 / 2));
}

/// The column of a text in a line of a config, from 1
fn column(config: &str, line: usize, text: &str) -> usize {
    config.lines().nth(line - 1).unwrap().find(text).unwrap() + 1
}

#[test]
fn errors() {
    let _serial = serial();
    let collector = |thread: &str, messages: &str| {
        format!(
            "nodes:\n  - {{ type: Feed, name: a, thread: a, params: {{ first: 0, count: 1 }} }}\n  - {{ type: \
             Collector, name: out, thread: {thread}, params: {{ messages: {messages} }} }}"
        )
    };
    assert_eq!(
        start_error(&collector("out", "[Trades]")),
        "the ring of node out: no message name with a publisher matches Trades"
    );
    assert_eq!(
        start_error(&collector("a", "['/.*/']")),
        "the ring of node out: the thread a publishes Books and reads the ring: when the ring is full, it would wait \
         for itself. Give the node another thread"
    );
    assert_eq!(
        start_error(&collector("out", "[]")),
        format!(
            "node out, new: a.yaml:3:{}: messages: at least one message name or /regular expression/",
            column(&collector("out", "[]"), 3, "[]")
        )
    );
    let capacity = "nodes:\n  - { type: Collector, name: out, params: { capacity: 1, messages: [Orders] } }";
    assert_eq!(
        start_error(capacity),
        format!(
            "node out, new: a.yaml:2:{}: the capacity of a ring: from 2 to 2^31 messages",
            column(capacity, 2, "[Orders]")
        )
    );
}

/// A name that the ring of a node takes has a subscriber: only the other one is logged as without
#[test]
fn a_ring_is_a_subscriber() {
    let _serial = serial();
    let config = "
nodes:
  - { type: Feed, name: a, thread: a, params: { first: 0, count: 0 } }
  - { type: Collector, name: out, thread: out, params: { capacity: 16, messages: [Books] } }
";
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(config, "a.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    engine.stop().unwrap();
    let log = String::from_utf8(LOG.lock().unwrap().clone()).unwrap();
    let warnings: Vec<&str> =
        log.lines().filter(|line| line.contains("has no subscriber")).map(str::trim).collect();
    assert_eq!(warnings, ["WARN message Orders has no subscriber"]);
}
