//! The cost of `publish()`, in nanoseconds. `bench/cpp/dispatcher.cpp` has the same cases and the same harness for the
//! C++ nodenative; `bench/compare.sh` runs both.

use std::cell::Cell;
use std::hint::black_box;
use std::rc::Rc;
use std::time::Instant;

use nodenative::{
    Dispatcher, Flex, Message, MsgSymbols, NoSymbol, Publisher, RawRecord, SymbolId, element, message,
};

#[message("trading.Order", version = 1)]
#[derive(Default)]
struct OrderMsg {
    order_id: u64,
    price: i64,
    qty: u32,
    _pad0: u32,
}

#[message("trading.Order", version = 2)]
#[derive(Default)]
struct OrderV2Msg {
    order_id: u64,
    price: i64,
    qty: u32,
    _pad0: u32,
    flags: u32,
    _pad1: u32,
}

#[message("trading.UpOrder", version = 1)]
#[derive(Default)]
struct UpOrderMsg {
    order_id: u64,
    price: i64,
    qty: u32,
    _pad0: u32,
}

#[message("trading.UpOrder", version = 2, upgrade)]
struct UpOrderV2Msg {
    order_id: u64,
    price: i64,
    qty: u32,
    _pad0: u32,
    flags: u32,
    _pad1: u32,
}

impl UpOrderV2Msg {
    fn upgrade(&mut self, _from_version: u32) {
        self.flags = 1;
    }
}

#[message("trading.DefOrder", version = 1)]
#[derive(Default)]
struct DefOrderMsg {
    order_id: u64,
    price: i64,
    qty: u32,
    _pad0: u32,
}

/// The conversion copies the default of the new field, where it writes 0 for `OrderV2Msg`
#[message("trading.DefOrder", version = 2)]
struct DefOrderV2Msg {
    order_id: u64,
    price: i64,
    qty: u32,
    _pad0: u32,
    #[default(1)]
    flags: u32,
    _pad1: u32,
}

/// The orders that the cases publish
trait Order: Message + Sized {
    fn new(order_id: u64) -> Self;
    fn set_id(&mut self, order_id: u64);
}

impl Order for OrderMsg {
    fn new(order_id: u64) -> Self {
        Self { order_id, price: 100, qty: 5, ..Default::default() }
    }
    fn set_id(&mut self, order_id: u64) {
        self.order_id = order_id;
    }
}

impl Order for UpOrderMsg {
    fn new(order_id: u64) -> Self {
        Self { order_id, price: 100, qty: 5, ..Default::default() }
    }
    fn set_id(&mut self, order_id: u64) {
        self.order_id = order_id;
    }
}

impl Order for DefOrderMsg {
    fn new(order_id: u64) -> Self {
        Self { order_id, price: 100, qty: 5, ..Default::default() }
    }
    fn set_id(&mut self, order_id: u64) {
        self.order_id = order_id;
    }
}

#[element]
struct Level {
    price: i64,
    qty: u32,
    _pad0: u32,
}

#[element]
struct LevelV2 {
    price: i64,
    qty: u32,
    _pad0: u32,
    orders: u32,
    _pad1: u32,
}

/// `LevelV2` whose new field has a default
#[element]
struct DefLevelV2 {
    price: i64,
    qty: u32,
    _pad0: u32,
    #[default(1)]
    orders: u32,
    _pad1: u32,
}

#[element]
struct Trade {
    price: i64,
    qty: u32,
    side: u32,
}

#[message("md.Book", version = 1, arrays(levels: Level, trades: Trade))]
struct BookMsg {
    instrument_id: u64,
    seq: u64,
}

#[message("md.Book", version = 2, arrays(levels: LevelV2, trades: Trade))]
struct BookV2Msg {
    instrument_id: u64,
    seq: u64,
    flags: u64,
}

/// `BookV2Msg` whose levels have a default in their new field, in a dispatcher of its own
#[message("md.Book", version = 2, arrays(levels: DefLevelV2, trades: Trade))]
struct DefBookV2Msg {
    instrument_id: u64,
    seq: u64,
    flags: u64,
}

/// A subscriber as the engine makes it: the handler has an `Rc` of the node
#[derive(Default)]
struct Node {
    sum: Cell<u64>,
    /// The field with a default of the last converted message
    defaulted: Cell<u32>,
}

impl Node {
    fn add(&self, value: u64) {
        self.sum.set(self.sum.get().wrapping_add(value));
    }
    fn on_order(&self, symbol: SymbolId, order: &OrderMsg) {
        self.add(order.order_id + symbol.0);
    }
    fn on_order_v2(&self, symbol: SymbolId, order: &OrderV2Msg) {
        self.add(order.order_id + symbol.0 + u64::from(order.flags));
    }
    fn on_up_order_v2(&self, symbol: SymbolId, order: &UpOrderV2Msg) {
        self.add(order.order_id + symbol.0 + u64::from(order.flags));
    }
    fn on_def_order_v2(&self, symbol: SymbolId, order: &DefOrderV2Msg) {
        self.add(order.order_id + symbol.0 + u64::from(order.flags));
        self.defaulted.set(order.flags);
    }
    fn on_book(&self, symbol: SymbolId, book: &Flex<BookMsg>) {
        let prices = book.array(BookMsg::LEVELS).iter().map(|level| level.price as u64);
        self.add(prices.sum::<u64>() + symbol.0);
    }
    fn on_book_v2(&self, symbol: SymbolId, book: &Flex<BookV2Msg>) {
        let prices = book.array(BookV2Msg::LEVELS).iter().map(|level| level.price as u64);
        self.add(prices.sum::<u64>() + symbol.0);
    }
    fn on_def_book_v2(&self, symbol: SymbolId, book: &Flex<DefBookV2Msg>) {
        let levels = book.array(DefBookV2Msg::LEVELS);
        self.add(levels.iter().map(|level| level.price as u64).sum::<u64>() + symbol.0);
        self.defaulted.set(levels[0].orders);
    }
}

/// Subscribes as a node that carries the messages for others (a raw subscriber, in the version of the dispatcher): it
/// may be newer than the publisher, and gets its messages converted, with `upgrade()`. `on` is a method, a type of its
/// own: the call is direct, as for the other subscribers.
fn carry<M, F>(dispatcher: &Dispatcher, node: &Rc<Node>, on: F)
where
    M: Message + ?Sized,
    F: Fn(&Node, SymbolId, &M) + 'static,
{
    let node = node.clone();
    let read = move |symbol: SymbolId, raw: RawRecord<'_>| {
        // SAFETY: a raw subscriber gets records of the dispatcher's version, M's
        on(&node, symbol, unsafe { M::from_raw(raw) });
    };
    dispatcher.subscribe_raw(None, MsgSymbols::Any, read).unwrap();
}

const SAMPLES: usize = 501;
const BATCH: u64 = 20_000;

/// Times batches of `publish(i)`, and prints the time of one: the fastest batch, the median and the 99th percentile
///
/// `CASE=...` runs only the cases that contain the text.
fn measure(name: &str, mut publish: impl FnMut(u64)) {
    if std::env::var("CASE").is_ok_and(|case| !name.contains(&case)) {
        return;
    }
    for i in 0..BATCH * 50 {
        publish(i);
    }
    let mut times: Vec<f64> = (0..SAMPLES)
        .map(|_| {
            let start = Instant::now();
            for i in 0..BATCH {
                publish(i);
            }
            start.elapsed().as_nanos() as f64 / BATCH as f64
        })
        .collect();
    times.sort_by(f64::total_cmp);
    println!("{name}\t{:.2}\t{:.2}\t{:.2}", times[0], times[SAMPLES / 2], times[SAMPLES * 99 / 100]);
}

fn publish_orders<M: Order>(name: &str, publisher: &Publisher<M, NoSymbol>) {
    let mut order = M::new(0);
    measure(name, |i| {
        order.set_id(i);
        let result = publisher.publish(SymbolId(i & 63), black_box(&order));
        let _ = black_box(result);
    });
}

fn orders(name: &str, subscribers: usize) {
    let dispatcher = Dispatcher::of::<OrderMsg>("Orders", &[]).unwrap();
    let nodes: Vec<_> = (0..subscribers).map(|_| Rc::new(Node::default())).collect();
    for node in &nodes {
        let node = node.clone();
        dispatcher.subscribe::<_, NoSymbol>(None, move |symbol, order| node.on_order(symbol, order)).unwrap();
    }
    let publisher = dispatcher.publisher::<OrderMsg, NoSymbol>(None).unwrap();
    dispatcher.start().unwrap();
    publish_orders(name, &publisher);
    black_box(nodes);
}

fn converted_order() {
    let dispatcher = Dispatcher::of::<OrderV2Msg>("Orders", &[]).unwrap();
    let node = Rc::new(Node::default());
    carry(&dispatcher, &node, Node::on_order_v2);
    let publisher = dispatcher.publisher::<OrderMsg, NoSymbol>(None).unwrap();
    dispatcher.start().unwrap();
    publish_orders("order v1 to a v2 subscriber (copy)", &publisher);
    black_box(node);
}

fn upgraded_order() {
    let dispatcher = Dispatcher::of::<UpOrderV2Msg>("UpOrders", &[]).unwrap();
    let node = Rc::new(Node::default());
    carry(&dispatcher, &node, Node::on_up_order_v2);
    let publisher = dispatcher.publisher::<UpOrderMsg, NoSymbol>(None).unwrap();
    dispatcher.start().unwrap();
    publish_orders("order v1 to a v2 subscriber with upgrade() (copy)", &publisher);
    black_box(node);
}

fn defaulted_order() {
    let dispatcher = Dispatcher::of::<DefOrderV2Msg>("DefOrders", &[]).unwrap();
    let node = Rc::new(Node::default());
    carry(&dispatcher, &node, Node::on_def_order_v2);
    let publisher = dispatcher.publisher::<DefOrderMsg, NoSymbol>(None).unwrap();
    dispatcher.start().unwrap();
    publisher.publish(SymbolId(0), &DefOrderMsg::new(1)).unwrap();
    assert_eq!(node.defaulted.get(), 1, "the default of the new field");
    publish_orders("order v1 to a v2 subscriber, the new field has a default (copy)", &publisher);
    black_box(node);
}

/// Each node publishes what it gets under the next name: feed -> book -> risk -> ...
fn chain() {
    let last = Rc::new(Node::default());
    let first = Dispatcher::of::<OrderMsg>("Orders0", &[]).unwrap();
    let publisher = first.publisher::<OrderMsg, NoSymbol>(None).unwrap();
    let mut from = first;
    let mut dispatchers = Vec::new();
    for name in ["Orders1", "Orders2"] {
        let to = Dispatcher::of::<OrderMsg>(name, &[]).unwrap();
        let (node, next) = (Rc::new(Node::default()), to.publisher::<OrderMsg, NoSymbol>(None).unwrap());
        let handler = move |symbol, order: &OrderMsg| {
            node.on_order(symbol, order);
            let _ = next.publish(symbol, order);
        };
        from.subscribe::<_, NoSymbol>(None, handler).unwrap();
        dispatchers.push(std::mem::replace(&mut from, to));
    }
    let node = last.clone();
    from.subscribe::<_, NoSymbol>(None, move |symbol, order| node.on_order(symbol, order)).unwrap();
    dispatchers.push(from);
    for dispatcher in &dispatchers {
        dispatcher.start().unwrap();
    }
    publish_orders("order through a chain of 3 nodes", &publisher);
    black_box(last);
}

fn books(name: &str, both_versions: bool) {
    let dispatcher = Dispatcher::of::<Flex<BookV2Msg>>("Book", &[64, 256]).unwrap();
    let node = Rc::new(Node::default());
    let subscriber = node.clone();
    dispatcher.subscribe::<_, NoSymbol>(None, move |symbol, book| subscriber.on_book(symbol, book)).unwrap();
    if both_versions {
        carry(&dispatcher, &node, Node::on_book_v2);
    }
    let publisher = dispatcher.publisher::<Flex<BookMsg>, NoSymbol>(None).unwrap();
    dispatcher.start().unwrap();
    let mut book = BookMsg::boxed(64, 256);
    for price in 0..10 {
        book.array_mut(BookMsg::LEVELS).push(Level { price, qty: 1, _pad0: 0 }).unwrap();
    }
    measure(name, |i| {
        book.seq = i;
        let result = publisher.publish(SymbolId(i & 63), black_box(&*book));
        let _ = black_box(result);
    });
    black_box(node);
}

/// `books` with a v2 subscriber whose levels have a default in their new field
fn defaulted_books() {
    let dispatcher = Dispatcher::of::<Flex<DefBookV2Msg>>("Book", &[64, 256]).unwrap();
    let node = Rc::new(Node::default());
    let subscriber = node.clone();
    dispatcher.subscribe::<_, NoSymbol>(None, move |symbol, book| subscriber.on_book(symbol, book)).unwrap();
    carry(&dispatcher, &node, Node::on_def_book_v2);
    let publisher = dispatcher.publisher::<Flex<BookMsg>, NoSymbol>(None).unwrap();
    dispatcher.start().unwrap();
    let mut book = BookMsg::boxed(64, 256);
    for price in 0..10 {
        book.array_mut(BookMsg::LEVELS).push(Level { price, qty: 1, _pad0: 0 }).unwrap();
    }
    publisher.publish(SymbolId(0), &*book).unwrap();
    assert_eq!(node.defaulted.get(), 1, "the default of the new field of the levels");
    measure("book v1, a v1 and a v2 subscriber, the new field of the levels has a default (copy)", |i| {
        book.seq = i;
        let result = publisher.publish(SymbolId(i & 63), black_box(&*book));
        let _ = black_box(result);
    });
    black_box(node);
}

/// A book of 10 levels built for each publish: `clear()`, then `push()` of each level, to a subscriber of its version
fn built_books() {
    let dispatcher = Dispatcher::of::<Flex<BookMsg>>("Book", &[64, 256]).unwrap();
    let node = Rc::new(Node::default());
    let subscriber = node.clone();
    dispatcher.subscribe::<_, NoSymbol>(None, move |symbol, book| subscriber.on_book(symbol, book)).unwrap();
    let publisher = dispatcher.publisher::<Flex<BookMsg>, NoSymbol>(None).unwrap();
    dispatcher.start().unwrap();
    let mut book = BookMsg::boxed(64, 256);
    measure("book of 10 levels built for each publish, 1 subscriber", |i| {
        book.clear();
        book.seq = i;
        let mut levels = book.array_mut(BookMsg::LEVELS);
        for k in 0..10 {
            levels.push(Level { price: (i + k) as i64, qty: k as u32, ..Level::DEFAULT }).unwrap();
        }
        let result = publisher.publish(SymbolId(i & 63), black_box(&*book));
        let _ = black_box(result);
    });
    black_box(node);
}

fn main() {
    orders("order, no subscriber", 0);
    orders("order, 1 subscriber", 1);
    orders("order, 4 subscribers", 4);
    orders("order, 16 subscribers", 16);
    chain();
    converted_order();
    upgraded_order();
    defaulted_order();
    books("book of 10 levels, 1 subscriber", false);
    books("book v1, a v1 and a v2 subscriber (copy)", true);
    defaulted_books();
    built_books();
}
