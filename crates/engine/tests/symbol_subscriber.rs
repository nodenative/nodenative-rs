//! The SymbolSubscriber node: the symbols of a message name added to a table, each filled once. The cases of
//! `SymbolSubscriber_test.cpp` of the C++ nodenative.

use std::cell::Cell;
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::Arc;

use nodenative::config::parse_yaml;
use nodenative::{
    Dispatcher, Engine, Flex, MainSymbol, MsgSymbols, NoSymbol, Node, NodeContext, NodeResult, PublishError,
    Publisher, RawPublisher, Record, Registry, Symbol, SymbolId, element, message, symbol,
};
use serde::Deserialize;

#[symbol("ss.Flow", version = 1)]
struct FlowSym {
    #[parent]
    h: MainSymbol,
    desk: u32,
    limit: u32,
}

/// A third level
#[symbol("ss.Limit", version = 1)]
struct LimitSym {
    #[parent]
    h: FlowSym,
    max_qty: i64,
}

/// Another hierarchy
#[symbol("ss.Pair", version = 1)]
#[derive(PartialEq, Eq, Hash)]
struct PairSym {
    base: u32,
    quote: u32,
}

#[element]
struct Venue {
    id: u64,
}

/// Arrays after the parent
#[symbol("ss.Listed", version = 1, arrays(venues: Venue))]
struct ListedSym {
    #[parent]
    h: MainSymbol,
    lot: u32,
    _pad0: u32,
}

/// Not a symbol
#[message("ss.Status", version = 1)]
struct StatusMsg {
    on: u64,
}

#[derive(Deserialize)]
struct FeedParams {
    message: String,
}

/// Publishes the symbols it is given as messages of type `T`, on the name of its params, as a source of rows would
struct Feed<T: Symbol + ?Sized> {
    publisher: RawPublisher,
    _symbol: PhantomData<fn() -> T>,
}

impl<T: Symbol + ?Sized> Node for Feed<T> {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let FeedParams { message } = ctx.params()?;
        let capacities = vec![2; T::INFO.arrays.len()];
        let (_, publisher) = ctx.raw_publisher(&message, T::INFO, MsgSymbols::None, &capacities)?;
        Ok(Self { publisher, _symbol: PhantomData })
    }
}

impl<T: Symbol + ?Sized> Feed<T> {
    fn send(&self, symbol: &T) -> Result<(), PublishError> {
        // SAFETY: a record of T, the type of the name
        unsafe { self.publisher.publish(SymbolId::UNDEFINED, symbol.raw()) }
    }
}

/// Publishes StatusMsg, which is not a symbol
struct StatusFeed {
    _status: Publisher<StatusMsg, NoSymbol>,
}

impl Node for StatusFeed {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let FeedParams { message } = ctx.params()?;
        Ok(Self { _status: ctx.publisher::<StatusMsg, NoSymbol>(&message, &[])? })
    }
}

/// Publishes `count` names on a thread of its own, at its first turns
struct Names {
    publisher: RawPublisher,
    count: u64,
    sent: Cell<u64>,
}

#[derive(Deserialize)]
struct NamesParams {
    message: String,
    count: u64,
}

impl Node for Names {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let NamesParams { message, count } = ctx.params()?;
        let (_, publisher) = ctx.raw_publisher(&message, MainSymbol::INFO, MsgSymbols::None, &[])?;
        ctx.poll(|node: &Self| {
            let sent = node.sent.get();
            if sent == node.count {
                return false;
            }
            let name = MainSymbol::new(&format!("N{}", sent % 100)).unwrap();
            // SAFETY: a MainSymbol, the type of the name
            if unsafe { node.publisher.publish(SymbolId::UNDEFINED, name.raw()) }.is_ok() {
                node.sent.set(sent + 1);
            }
            true
        });
        Ok(Self { publisher, count, sent: Cell::new(0) })
    }
}

/// Counts the messages of the name of its params
struct Tally {
    message: String,
    received: Rc<Cell<u64>>,
}

impl Node for Tally {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let FeedParams { message } = ctx.params()?;
        Ok(Self { message, received: Rc::default() })
    }

    fn on_message_name(&self, ctx: &mut NodeContext<'_, Self>, message: &Rc<Dispatcher>) -> NodeResult {
        if message.name() != self.message {
            return Ok(());
        }
        ctx.subscribe_raw(message, MsgSymbols::None, |node, _, _| node.received.set(node.received.get() + 1))
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry.add_symbol::<LimitSym>().unwrap().add_symbol::<PairSym>().unwrap();
    registry.add_symbol::<Flex<ListedSym>>().unwrap();
    registry.add_message::<StatusMsg>().unwrap();
    registry.add_node::<Feed<FlowSym>>("FlowFeed").unwrap();
    registry.add_node::<Feed<LimitSym>>("LimitFeed").unwrap();
    registry.add_node::<Feed<MainSymbol>>("NameFeed").unwrap();
    registry.add_node::<Feed<PairSym>>("PairFeed").unwrap();
    registry.add_node::<Feed<Flex<ListedSym>>>("ListedFeed").unwrap();
    registry.add_node::<StatusFeed>("StatusFeed").unwrap();
    registry.add_node::<Names>("Names").unwrap().add_node::<Tally>("Tally").unwrap();
    registry
}

const LIMITS: &str = "symbols: [{ type: ss.Limit, capacity: 4 }]\n";

fn started(config: &str) -> Engine {
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(config, "test.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    engine
}

/// A feed of this thread
fn feed<T: Symbol + ?Sized>(engine: &Engine, name: &str) -> Rc<Feed<T>> {
    engine.node(name).unwrap()
}

/// What the node counted: received, dropped, refused
fn counts(engine: &Engine, name: &str) -> (u64, u64, u64) {
    let node = engine.symbol_subscriber(name).unwrap();
    (node.received(), node.dropped(), node.refused())
}

fn name(text: &str) -> MainSymbol {
    MainSymbol::new(text).unwrap()
}

fn limit(name: &str, desk: u32, limit: u32, max_qty: i64) -> LimitSym {
    LimitSym { h: FlowSym { h: self::name(name), desk, limit }, max_qty }
}

#[test]
fn fills_each_symbol_once() {
    let mut engine = started(&format!(
        "{LIMITS}nodes:
  - {{ type: FlowFeed, name: flows, params: {{ message: Flows }} }}
  - {{ type: LimitFeed, name: limitFeed, params: {{ message: Flows2 }} }}
  - {{ type: SymbolSubscriber, name: limits, params: {{ symbols: ss.Limit, message: Flows }} }}
  - {{ type: SymbolSubscriber, name: limits2, params: {{ symbols: ss.Flow, message: Flows2 }} }}
"
    ));
    let table = engine.symbol_table::<LimitSym>().unwrap();
    let store = table.store().clone();
    let (flows, limits) = (feed::<FlowSym>(&engine, "flows"), feed::<LimitSym>(&engine, "limitFeed"));
    let node = engine.symbol_subscriber("limits").unwrap();
    assert_eq!((node.message(), node.store().info().name), ("Flows", "ss.Limit"));
    let limits2 = engine.symbol_subscriber("limits2").unwrap();
    assert!(
        Arc::ptr_eq(node.store(), &store) && Arc::ptr_eq(limits2.store(), &store),
        "ss.Flow: the table of ss.Limit"
    );

    let a = limit("A", 1, 10, 5);
    flows.send(&a.h).unwrap();
    assert_eq!(store.len(), 1, "added");
    let id = SymbolId(0);
    assert_eq!(store.filled(id), Some(size_of::<FlowSym>() as u32), "the level of the message");
    assert_eq!((table.at(id).h.limit, table.at(id).max_qty), (10, 0));
    limits.send(&a).unwrap();
    assert_eq!(
        store.filled(id),
        Some(size_of::<LimitSym>() as u32),
        "the next level, through the other node"
    );
    assert_eq!(table.at(id).max_qty, 5);

    flows.send(&limit("A", 2, 10, 5).h).unwrap();
    assert_eq!(table.at(id).h.desk, 1, "filled once");
    assert_eq!(counts(&engine, "limits"), (2, 1, 0));
    flows.send(&a.h).unwrap();
    assert_eq!(counts(&engine, "limits"), (3, 1, 0), "the same values");
    assert_eq!(counts(&engine, "limits2"), (1, 0, 0));
    engine.stop().unwrap();
}

/// A level whose fields are all 0 is not filled: what a SymbolPublisher writes for the levels not filled yet
#[test]
fn levels_of_zeros_are_not_filled() {
    let mut engine = started(&format!(
        "{LIMITS}nodes:
  - {{ type: LimitFeed, name: feed, params: {{ message: Limits }} }}
  - {{ type: SymbolSubscriber, name: limits, params: {{ symbols: ss.Limit, message: Limits }} }}
"
    ));
    let table = engine.symbol_table::<LimitSym>().unwrap();
    let store = table.store();
    let limits = feed::<LimitSym>(&engine, "feed");
    let filled = |id| store.filled(SymbolId(id)).unwrap() as usize;

    limits.send(&limit("B", 0, 0, 0)).unwrap();
    assert_eq!(filled(0), size_of::<MainSymbol>(), "the identity only");
    limits.send(&limit("B", 3, 4, 5)).unwrap();
    assert_eq!(filled(0), size_of::<LimitSym>());
    assert_eq!(table.at(SymbolId(0)).h.desk, 3);
    assert_eq!(counts(&engine, "limits"), (2, 0, 0));

    limits.send(&limit("C", 0, 0, 7)).unwrap();
    assert_eq!(filled(1), size_of::<LimitSym>(), "a level of zeros before a level with a value: filled");
    limits.send(&limit("D", 0, 6, 0)).unwrap();
    assert_eq!(filled(2), size_of::<FlowSym>());
    engine.stop().unwrap();
}

#[test]
fn levels_and_full_table() {
    let mut engine = started(&format!(
        "{LIMITS}nodes:
  - {{ type: NameFeed, name: names, params: {{ message: Names }} }}
  - {{ type: SymbolSubscriber, name: limits, params: {{ symbols: ss.Flow, message: Names }} }}
"
    ));
    let names = feed::<MainSymbol>(&engine, "names");
    for text in ["A", "B", "C", "D", "E", "A"] {
        names.send(&name(text)).unwrap();
    }
    let store = engine.symbol_table::<LimitSym>().unwrap().store().clone();
    assert_eq!(store.len(), 4);
    assert_eq!(store.filled(SymbolId(3)), Some(size_of::<MainSymbol>() as u32), "a parent's struct");
    assert_eq!(counts(&engine, "limits"), (6, 0, 1), "E: the table is full");
    engine.stop().unwrap();
}

/// A new symbol comes with its arrays, up to the capacities of the table
#[test]
fn arrays() {
    let mut engine = started(
        "
symbols: [{ type: ss.Listed, capacity: 4, maxDims: [3] }]
nodes:
  - { type: ListedFeed, name: feed, params: { message: Listings } }
  - { type: SymbolSubscriber, name: listed, params: { symbols: ss.Listed, message: Listings } }
",
    );
    let listed = feed::<Flex<ListedSym>>(&engine, "feed");
    let mut sent = Flex::<ListedSym>::boxed(&[2]);
    (sent.h, sent.lot) = (name("VOD"), 5);
    for id in [7, 8] {
        sent.array_mut(ListedSym::VENUES).push(Venue { id }).unwrap();
    }
    listed.send(&sent).unwrap();
    let table = engine.symbol_table::<Flex<ListedSym>>().unwrap();
    assert_eq!(table.len(), 1);
    let vod = table.at(SymbolId(0));
    assert_eq!(vod.lot, 5);
    let venues = vod.array(ListedSym::VENUES);
    assert_eq!(venues.iter().map(|venue| venue.id).collect::<Vec<_>>(), [7, 8]);
    let store = table.store();
    assert_eq!(store.info().dim(store.get(SymbolId(0)).unwrap().bytes(), 0).capacity, 3, "of the table");
    assert_eq!(counts(&engine, "listed"), (1, 0, 0), "the descriptors of the arrays are not fields");

    (sent.h, sent.lot) = (name("BP"), 0);
    listed.send(&sent).unwrap();
    assert_eq!(table.len(), 2);
    let bp = SymbolId(1);
    assert_eq!(
        table.store().filled(bp),
        Some(size_of::<MainSymbol>() as u32),
        "a level of zeros: its descriptors are not values"
    );
    assert_eq!(table.at(bp).array(ListedSym::VENUES).len(), 2, "a new symbol's arrays");
    engine.stop().unwrap();
}

/// A name published on two threads, and carried from one to the other: each message is added once, on the thread that
/// published it
#[test]
fn on_the_threads_of_the_publishers() {
    let mut engine = started(&format!(
        "{LIMITS}nodes:
  - {{ type: Names, name: names-a, thread: a, params: {{ message: Names, count: 1000 }} }}
  - {{ type: Names, name: names-b, thread: b, params: {{ message: Names, count: 1000 }} }}
  - {{ type: Tally, name: on-a, thread: a, params: {{ message: Names }} }}
  - {{ type: Disruptor, name: to-a, params: {{ capacity: 16, messages: [Names], threads: [a] }} }}
  - {{ type: SymbolSubscriber, name: limits, params: {{ symbols: ss.Limit, message: Names }} }}
"
    ));
    let tallied =
        |engine: &mut Engine| engine.with_node("on-a", |tally: &Tally| tally.received.get()).unwrap();
    while tallied(&mut engine) < 2000 {
        std::thread::yield_now();
    }
    engine.stop().unwrap();
    // Each name comes 20 times: those of the 4 names that the table has are added or found, the others refused
    assert_eq!(counts(&engine, "limits"), (2000, 0, 2000 - 4 * 20));
    assert_eq!(engine.symbol_table::<LimitSym>().unwrap().len(), 4);
}

fn error(config: &str) -> String {
    let mut engine = Engine::new(registry());
    match engine.configure(&parse_yaml(config, "test.yaml").unwrap()) {
        Ok(()) => engine.start().unwrap_err().to_string(),
        Err(e) => e.to_string(),
    }
}

#[test]
fn errors() {
    let subscriber =
        "  - { type: SymbolSubscriber, name: limits, params: { symbols: ss.Limit, message: X } }\n";
    assert_eq!(
        error(&format!("{LIMITS}nodes:\n{subscriber}")),
        "symbol subscriber limits: message X has no publisher"
    );
    assert_eq!(
        error(&format!(
            "symbols: [{{ type: ss.Limit, capacity: 4 }}, {{ type: ss.Pair, capacity: 4 }}]\nnodes:\n{subscriber}  - \
             {{ type: PairFeed, name: pairs, params: {{ message: X }} }}\n"
        )),
        "symbol subscriber limits: message X of type ss.Pair version 1 (8 bytes) is not a level of the table \
         ss.Limit, or tells its symbols apart with another type"
    );
    assert_eq!(
        error(&format!(
            "{LIMITS}nodes:\n{subscriber}  - {{ type: StatusFeed, name: status, params: {{ message: X }} }}\n"
        )),
        "symbol subscriber limits: message X of type ss.Status version 1 (8 bytes) is not a symbol type: it adds its \
         messages to the table ss.Limit as symbols"
    );

    // Errors of the config have the place of the wrong value
    for (entry, at, expected) in [
        ("params: { message: X }", "{ message", "missing field `symbols`"),
        ("params: { symbols: ss.Limit }", "{ symbols", "missing field `message`"),
        ("params: { symbols: ss.Nope, message: X }", "ss.Nope", "unknown symbol type ss.Nope"),
        ("params: { symbols: ss.Pair, message: X }", "ss.Pair", "symbol type ss.Pair is not activated"),
        (
            "params: { symbols: ss.Limit, message: X, from: here }",
            "from",
            "unknown field `from`, expected `symbols` or `message`",
        ),
        (
            "thread: a, params: { symbols: ss.Limit, message: X }",
            "a,",
            "a SymbolSubscriber has no thread: it adds the symbols on the threads that publish them",
        ),
        ("name: n", "{ type", "a SymbolSubscriber needs params: symbols and message"),
    ] {
        let line = format!("  - {{ type: SymbolSubscriber, {entry} }}");
        let column = line.find(at).unwrap() + 1;
        assert_eq!(error(&format!("{LIMITS}nodes:\n{line}\n")), format!("test.yaml:3:{column}: {expected}"));
    }

    let mut registry = Registry::new();
    assert_eq!(
        registry.add_node::<Tally>("SymbolSubscriber").unwrap_err().to_string(),
        "node SymbolSubscriber is a type of nodenative"
    );
}

/// Where the config names the type of the messages of a name, it may name a symbol type
#[test]
fn message_or_symbol() {
    let registry = registry();
    let found =
        |name, version| registry.message_or_symbol(name, version).map(|info| (info.name, info.version));
    let error = |name, version| registry.message_or_symbol(name, version).unwrap_err().to_string();
    assert_eq!(found("ss.Status", Some(1)).unwrap(), ("ss.Status", 1));
    assert_eq!(found("ss.Limit", None).unwrap(), ("ss.Limit", 1));
    assert_eq!(error("ss.Limit", Some(2)), "symbol type ss.Limit has no version 2");
    assert_eq!(error("ss.Status", Some(2)), "message type ss.Status has no version 2");
    assert_eq!(error("ss.Nope", None), "unknown message type ss.Nope");
}
