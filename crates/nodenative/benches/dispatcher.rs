//! The cost of `publish()`, in nanoseconds. `bench/cpp/dispatcher.cpp` has the same cases and the same harness for the
//! C++ nodenative; `bench/compare.sh` runs both.

use std::cell::Cell;
use std::hint::black_box;
use std::rc::Rc;
use std::time::Instant;

use nodenative::{Dispatcher, Flex, NoSymbol, Publisher, SymbolId, element, message};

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

/// A subscriber as the engine makes it: the handler has an `Rc` of the node
#[derive(Default)]
struct Node {
    sum: Cell<u64>,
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
    fn on_book(&self, symbol: SymbolId, book: &Flex<BookMsg>) {
        let prices = book.array(BookMsg::LEVELS).iter().map(|level| level.price as u64);
        self.add(prices.sum::<u64>() + symbol.0);
    }
    fn on_book_v2(&self, symbol: SymbolId, book: &Flex<BookV2Msg>) {
        let prices = book.array(BookV2Msg::LEVELS).iter().map(|level| level.price as u64);
        self.add(prices.sum::<u64>() + symbol.0);
    }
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

fn publish_orders(name: &str, publisher: &Publisher<OrderMsg>) {
    let mut order = OrderMsg { price: 100, qty: 5, ..Default::default() };
    measure(name, |i| {
        order.order_id = i;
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
    let publisher = dispatcher.publisher::<_, NoSymbol>(None).unwrap();
    dispatcher.start().unwrap();
    publish_orders(name, &publisher);
    black_box(nodes);
}

fn converted_order() {
    let dispatcher = Dispatcher::of::<OrderV2Msg>("Orders", &[]).unwrap();
    let node = Rc::new(Node::default());
    let subscriber = node.clone();
    dispatcher
        .subscribe::<_, NoSymbol>(None, move |symbol, order| subscriber.on_order_v2(symbol, order))
        .unwrap();
    let publisher = dispatcher.publisher::<_, NoSymbol>(None).unwrap();
    dispatcher.start().unwrap();
    publish_orders("order v1 to a v2 subscriber (copy)", &publisher);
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
        let subscriber = node.clone();
        dispatcher
            .subscribe::<_, NoSymbol>(None, move |symbol, book| subscriber.on_book_v2(symbol, book))
            .unwrap();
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

fn main() {
    orders("order, no subscriber", 0);
    orders("order, 1 subscriber", 1);
    orders("order, 4 subscribers", 4);
    orders("order, 16 subscribers", 16);
    chain();
    converted_order();
    books("book of 10 levels, 1 subscriber", false);
    books("book v1, a v1 and a v2 subscriber (copy)", true);
}
