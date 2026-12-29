//! Versions of a message in one process: a subscriber is not newer than a publisher of its thread, and the nodes that
//! carry messages take them in the version of the name, converted with `upgrade()`

use std::cell::RefCell;
use std::time::{Duration, Instant};

use nodenative::config::parse_yaml;
use nodenative::{
    Engine, LvcReader, MainSymbol, Node, NodeContext, NodeResult, Publisher, Registry, SymbolId, SymbolIdOf,
    message,
};
use serde::Deserialize;

#[message("trading.Order", version = 1)]
struct OrderMsg {
    order_id: u64,
    qty: u32,
    _pad0: u32,
}

#[message("trading.Order", version = 2, upgrade)]
struct OrderV2Msg {
    order_id: u64,
    qty: u32,
    _pad0: u32,
    flags: u32,
    _pad1: u32,
}

impl OrderV2Msg {
    /// The default of the new field for an order of version 1
    fn upgrade(&mut self, from_version: u32) {
        if from_version < 2 {
            self.flags = 7;
        }
    }
}

/// Publishes Orders in version 1, when a test asks
struct FeedNode {
    orders: Publisher<OrderMsg, MainSymbol>,
}

impl Node for FeedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        Ok(Self { orders: ctx.publisher::<_, MainSymbol>("Orders", &[])? })
    }
}

impl FeedNode {
    fn order(&self, symbol: u64, order_id: u64) {
        self.orders
            .publish(SymbolIdOf::new(SymbolId(symbol)), &OrderMsg { order_id, qty: 1, _pad0: 0 })
            .unwrap();
    }
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct ReaderParams {
    lvc: bool,
}

/// Gets Orders in version 2, and with `lvc` reads them in the LVC too
struct ReaderNode {
    received: RefCell<Vec<(u64, u32)>>,
    lvc: Option<LvcReader<OrderV2Msg>>,
}

impl Node for ReaderNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let params: ReaderParams = ctx.params()?;
        ctx.subscribe::<_, MainSymbol>("Orders", |node: &Self, _, order: &OrderV2Msg| {
            node.received.borrow_mut().push((order.order_id, order.flags));
        })?;
        let lvc = params.lvc.then(|| ctx.lvc::<_, MainSymbol>("Orders"));
        Ok(Self { received: RefCell::default(), lvc })
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry.add_message::<OrderMsg>().unwrap().add_message::<OrderV2Msg>().unwrap();
    registry.add_node::<FeedNode>("Feed").unwrap().add_node::<ReaderNode>("Reader").unwrap();
    registry
}

fn engine(config: &str) -> Engine {
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(config, "a.yaml").unwrap()).unwrap();
    engine
}

/// What a reader received, once it has `count` messages; panics after 10 s
fn received(engine: &mut Engine, node: &str, count: usize) -> Vec<(u64, u32)> {
    let start = Instant::now();
    loop {
        let received = engine.with_node(node, |node: &ReaderNode| node.received.borrow().clone()).unwrap();
        if received.len() >= count {
            return received;
        }
        assert!(start.elapsed() < Duration::from_secs(10), "{node} received {received:?}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// A node built with a newer struct than a node of its thread publishes would read fields that nothing sets
#[test]
fn a_subscriber_newer_than_a_publisher_of_its_thread() {
    let mut engine = engine(
        "symbols: [{ type: main, capacity: 16 }]
nodes:
  - { type: Feed, name: feed }
  - { type: Reader, name: reader }",
    );
    assert_eq!(
        engine.start().unwrap_err().to_string(),
        "message Orders: subscriber reader reads trading.Order version 2 (24 bytes), newer than publisher feed, \
         trading.Order version 1 (16 bytes): nothing would set its new fields"
    );
}

/// The carriers keep Orders in the version of the name, the newest the process knows: the slots of a ring and the
/// cells of an LVC have its size. A version 1 publisher's messages are converted into it, with upgrade(), before the
/// copy.
#[test]
fn carriers_upgrade() {
    let mut engine = engine(
        "symbols: [{ type: main, capacity: 16 }]
threads: [{ name: feed, wait: spin }, { name: bus, wait: spin }, { name: latest, wait: spin }]
nodes:
  - { type: Feed, name: feed, thread: feed }
  - { type: Disruptor, name: toBus, params: { capacity: 8, messages: [Orders], threads: [bus] } }
  - { type: ConflatedDisruptor, name: toLatest, params: { symbols: main, messages: [Orders], threads: [latest] } }
  - { type: LVC, name: cache, params: { symbols: main, messages: [Orders] } }
  - { type: Reader, name: busReader, thread: bus, params: { lvc: true } }
  - { type: Reader, name: latestReader, thread: latest }",
    );
    engine.start().unwrap();
    engine.with_node("feed", |feed: &FeedNode| feed.order(3, 5)).unwrap();
    assert_eq!(received(&mut engine, "busReader", 1), [(5, 7)], "Disruptor");
    assert_eq!(received(&mut engine, "latestReader", 1), [(5, 7)], "ConflatedDisruptor");
    let cached = engine.with_node("busReader", |reader: &ReaderNode| {
        reader.lvc.as_ref().unwrap().get(SymbolId(3)).map(|(_, order)| (order.order_id, order.flags))
    });
    assert_eq!(cached.unwrap(), Some((5, 7)), "LVC");
    engine.stop().unwrap();
}
