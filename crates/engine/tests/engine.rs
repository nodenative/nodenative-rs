//! The phases, names, messages and errors of nodes and of the config

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use nodenative::config::{Value, parse_yaml};
use nodenative::{
    Dispatcher, Engine, Flex, MainSymbol, MsgSymbols, NoSymbol, Node, NodeContext, NodeResult, PublishError,
    Publisher, Registry, SymbolId, SymbolIdOf, element, message, symbol,
};
use serde::Deserialize;

#[message("bool", version = 1)]
#[derive(Default)]
struct BoolMsg {
    value: u64,
}

#[message("bool", version = 2)]
struct BoolV2Msg {
    value: u64,
    since: u64,
}

#[element]
struct Level {
    price: i64,
}

#[message("md.Book", version = 1, arrays(levels: Level, trades: Level))]
struct BookMsg {
    seq: u64,
}

#[symbol("equity.Stock", version = 1)]
struct StockSym {
    #[parent]
    h: MainSymbol,
    currency: u64,
}

thread_local! {
    static PHASES: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

fn phases() -> String {
    PHASES.take().join(" ")
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct FailIn {
    fail: Vec<String>,
}

/// Logs its phases as `name:phase`, and fails in those its params have
struct RecordingNode {
    name: String,
    params: FailIn,
}

impl RecordingNode {
    fn log(&self, phase: &str) -> NodeResult {
        PHASES.with_borrow_mut(|phases| phases.push(format!("{}:{phase}", self.name)));
        if self.params.fail.iter().any(|fail| fail == phase) { Err("boom".into()) } else { Ok(()) }
    }
}

impl Node for RecordingNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        Ok(Self { name: ctx.name().into(), params: ctx.params()? })
    }
    fn init(&self, _: &mut NodeContext<'_, Self>) -> NodeResult {
        self.log("init")
    }
    fn pre_start_receive(&self) -> NodeResult {
        self.log("pre_start_receive")
    }
    fn start_receive(&self) -> NodeResult {
        self.log("start_receive")
    }
    fn pre_start_publish(&self) -> NodeResult {
        self.log("pre_start_publish")
    }
    fn start_publish(&self) -> NodeResult {
        self.log("start_publish")
    }
    fn pre_stop_publish(&self) -> NodeResult {
        self.log("pre_stop_publish")
    }
    fn stop_publish(&self) -> NodeResult {
        self.log("stop_publish")
    }
    fn pre_stop_receive(&self) -> NodeResult {
        self.log("pre_stop_receive")
    }
    fn stop_receive(&self) -> NodeResult {
        self.log("stop_receive")
    }
}

/// Publishes the status of its venue when it starts publishing
struct StatusNode {
    venue: SymbolId,
    status: Publisher<BoolMsg, MainSymbol>,
}

#[derive(Deserialize)]
struct StatusParams {
    venue: String,
}

impl Node for StatusNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let params: StatusParams = ctx.params()?;
        let venues = ctx.symbol_table::<MainSymbol>()?;
        let venue = venues.get_index(&MainSymbol::new(&params.venue)?)?;
        Ok(Self {
            venue,
            status: ctx.publisher::<_, MainSymbol>(&ctx.publish_name("status", "Status")?, &[])?,
        })
    }
    fn start_publish(&self) -> NodeResult {
        Ok(self.status.publish(SymbolIdOf::new(self.venue), &BoolMsg { value: 1 })?)
    }
}

/// Counts the statuses it gets, on two names of one type
#[derive(Default)]
struct WatchNode {
    received: RefCell<Vec<(SymbolId, u64)>>,
    others: Cell<u32>,
}

impl Node for WatchNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe::<_, MainSymbol>(&ctx.subscribe_name("status", "Status")?, Self::on_status)?;
        if ctx.info().config.get("subscribe").is_some_and(|roles| roles.get("other").is_some()) {
            ctx.subscribe::<_, MainSymbol>(
                &ctx.subscribe_name("other", None)?,
                |node: &Self, _, _: &BoolMsg| {
                    node.others.set(node.others.get() + 1);
                },
            )?;
        }
        Ok(Self::default())
    }
}

impl WatchNode {
    fn on_status(&self, symbol: SymbolIdOf<MainSymbol>, status: &BoolMsg) {
        self.received.borrow_mut().push((symbol.id, status.value));
    }
}

/// Subscribes every message name, and publishes one more for the first it hears of
struct EveryNode {
    heard: RefCell<Vec<String>>,
    bytes: Cell<usize>,
}

impl Node for EveryNode {
    fn new(_: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        Ok(Self { heard: RefCell::default(), bytes: Cell::new(0) })
    }
    fn on_message_name(&self, ctx: &mut NodeContext<'_, Self>, message: &Rc<Dispatcher>) -> NodeResult {
        self.heard.borrow_mut().push(message.name().into());
        ctx.publisher::<BoolMsg, NoSymbol>("Heard", &[])?;
        ctx.subscribe_raw(message, MsgSymbols::Any, |node, _, message| {
            node.bytes.set(node.bytes.get() + message.bytes().len())
        })
    }
}

struct BookNode;

impl Node for BookNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.publisher::<Flex<BookMsg>, NoSymbol>("Book", &[4, 8])?;
        Ok(Self)
    }
}

/// Uses a newer version than the registry has
struct NewerNode;

impl Node for NewerNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe::<_, MainSymbol>("Status", |_: &Self, _, _: &BoolV2Msg| ())?;
        Ok(Self)
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry.add_message::<BoolMsg>().unwrap().add_message::<Flex<BookMsg>>().unwrap();
    registry.add_symbol::<StockSym>().unwrap();
    registry.add_node::<RecordingNode>("Recording").unwrap().add_node::<StatusNode>("Status").unwrap();
    registry.add_node::<WatchNode>("Watch").unwrap().add_node::<EveryNode>("Every").unwrap();
    registry.add_node::<BookNode>("Book").unwrap().add_node::<NewerNode>("Newer").unwrap();
    registry
}

fn yaml(text: &str) -> Value {
    parse_yaml(text, "a.yaml").unwrap()
}

fn engine(config: &str) -> Engine {
    let mut engine = Engine::new(registry());
    engine.configure(&yaml(config)).unwrap();
    engine
}

fn config_error(config: &str) -> String {
    Engine::new(registry()).configure(&yaml(config)).unwrap_err().to_string()
}

fn start_error(config: &str) -> String {
    engine(config).start().unwrap_err().to_string()
}

#[test]
fn phases_in_order() {
    let mut engine = engine("nodes: [{ type: Recording, name: a }, { type: Recording }]");
    assert_eq!(engine.node_names().collect::<Vec<_>>(), ["a", "Recording"], "the type without a name");
    assert!(!engine.running());
    engine.start().unwrap();
    assert!(engine.running());
    assert_eq!(
        phases(),
        "a:init Recording:init a:pre_start_receive Recording:pre_start_receive a:start_receive \
         Recording:start_receive a:pre_start_publish Recording:pre_start_publish a:start_publish \
         Recording:start_publish"
    );
    assert_eq!(engine.start().unwrap_err().to_string(), "the engine is already started");
    engine.stop().unwrap();
    assert!(!engine.running());
    assert_eq!(
        phases(),
        "Recording:pre_stop_publish a:pre_stop_publish Recording:stop_publish a:stop_publish \
         Recording:pre_stop_receive a:pre_stop_receive Recording:stop_receive a:stop_receive"
    );
    engine.stop().unwrap();
    assert_eq!(phases(), "", "stop() twice does nothing");
    assert_eq!(engine.start().unwrap_err().to_string(), "a stopped engine can't start again");
}

#[test]
fn a_failed_start_stops_the_sides_that_started() {
    let config = |phase| {
        format!(
            "nodes: [{{ type: Recording, name: a }}, {{ type: Recording, name: b, params: {{ fail: [{phase}] }} }}]"
        )
    };
    assert_eq!(start_error(&config("init")), "node b, init: boom");
    assert_eq!(phases(), "a:init b:init", "nothing to stop");
    assert_eq!(start_error(&config("start_receive")), "node b, start_receive: boom");
    assert!(
        phases()
            .ends_with("b:start_receive b:pre_stop_receive a:pre_stop_receive b:stop_receive a:stop_receive")
    );
    assert_eq!(start_error(&config("pre_start_publish")), "node b, pre_start_publish: boom");
    assert!(phases().contains("b:pre_start_publish b:pre_stop_publish a:pre_stop_publish"));

    assert_eq!(
        start_error(
            "nodes: [{ type: Recording, params: { fail: [pre_start_receive] } }, { type: Recording, name: b }]"
        ),
        "node Recording, pre_start_receive: boom"
    );
    assert!(!phases().contains("b:pre_stop"), "b didn't start");
}

#[test]
fn a_failed_stop_runs_every_phase() {
    let mut engine = engine(
        "nodes: [{ type: Recording, name: a, params: { fail: [stop_receive] } }, \
                 { type: Recording, name: b, params: { fail: [stop_publish] } }]",
    );
    engine.start().unwrap();
    phases();
    assert_eq!(engine.stop().unwrap_err().to_string(), "node b, stop_publish: boom", "the first error");
    assert_eq!(phases().split(' ').count(), 8);
}

#[test]
fn dropping_the_engine_stops_it_and_frees_the_nodes() {
    let mut engine = engine(
        "symbols: [{ type: main, capacity: 4 }]\nnodes: [{ type: Recording }, { type: Status, params: { venue: X } }, { type: Watch }]",
    );
    engine.start().unwrap();
    let watch = engine.node::<WatchNode>("Watch").unwrap();
    let publisher = engine.node::<StatusNode>("Status").unwrap().status.clone();
    phases();
    drop(engine);
    assert!(phases().ends_with("Recording:stop_receive"));
    assert_eq!(Rc::strong_count(&watch), 1, "no cycle keeps the node");
    assert_eq!(
        publisher.publish(SymbolIdOf::new(SymbolId(0)), &BoolMsg::default()),
        Err(PublishError::NotStarted)
    );
}

const STATUS: &str = "
symbols: [{ type: main, capacity: 4 }]
nodes:
  - { type: Watch, name: risk, subscribe: { status: London, other: Paris } }
  - { type: Status, name: london, params: { venue: XLON }, publish: { status: London } }
  - { type: Status, name: paris, params: { venue: XPAR }, publish: { status: Paris } }
  - { type: Watch, name: all, subscribe: { status: Paris } }
";

#[test]
fn messages_between_nodes() {
    let mut engine = engine(STATUS);
    let graph = engine.messages().map(|message| message.to_string()).collect::<Vec<_>>();
    assert_eq!(
        graph,
        [
            "London (bool v1): published by london; subscribed by risk",
            "Paris (bool v1): published by paris; subscribed by risk, all"
        ]
    );
    engine.start().unwrap();
    let venues = engine.symbol_table::<MainSymbol>().unwrap();
    let id = |name: &str| venues.find(&MainSymbol::new(name).unwrap()).unwrap();
    let risk = engine.node::<WatchNode>("risk").unwrap();
    assert_eq!(*risk.received.borrow(), [(id("XLON"), 1)]);
    assert_eq!(risk.others.get(), 1);
    assert_eq!(*engine.node::<WatchNode>("all").unwrap().received.borrow(), [(id("XPAR"), 1)]);
    assert!(engine.node::<StatusNode>("risk").is_none(), "another type");

    let london = engine.dispatcher::<BoolMsg>("London").unwrap();
    london.publish(SymbolId(3), &BoolMsg::default()).unwrap();
    assert_eq!(risk.received.borrow().len(), 2);
    assert!(engine.dispatcher::<Flex<BookMsg>>("London").is_err());
    assert_eq!(
        engine.add_message("Late", "bool", &[], None).unwrap_err().to_string(),
        "message Late is added after the start"
    );
    assert!(engine.add_node(&yaml("{ type: Watch, name: late }")).is_err());
}

#[test]
fn every_node_hears_of_every_name_once() {
    let config = "
symbols: [{ type: main, capacity: 4 }]
nodes:
  - { type: Every, name: first }
  - { type: Status, params: { venue: XLON } }
  - { type: Book }
  - { type: Every, name: last }
";
    let mut engine = engine(config);
    engine.start().unwrap();
    for name in ["first", "last"] {
        let node = engine.node::<EveryNode>(name).unwrap();
        assert_eq!(*node.heard.borrow(), ["Status", "Heard", "Book"], "{name}");
        assert_eq!(node.bytes.get(), 8, "one status");
    }
    assert_eq!(engine.dispatcher::<Flex<BookMsg>>("Book").unwrap().capacities(), [4, 8]);
}

#[test]
fn start_errors() {
    assert_eq!(
        start_error("messages: [{ name: Quiet, type: bool }]\nnodes: [{ type: Watch }]"),
        "no publisher for these messages:\n  Quiet (bool v1)\n  Status (bool v1): subscribed by Watch"
    );
    assert_eq!(
        start_error("nodes:\n  - { type: Watch, subscribe: { stauts: X } }"),
        "node Watch, config: a.yaml:2:41: a node of type Watch has no subscribe role stauts"
    );
    assert_eq!(
        config_error("messages: [{ name: Status, type: md.Book }]\nnodes: [{ type: Watch }]"),
        "node Watch, new: message Status has type md.Book, not bool"
    );
    assert_eq!(
        config_error("messages: [{ name: Status, type: bool }]\nnodes: [{ type: Newer }]"),
        "node Newer, new: node Newer uses bool version 2 (16 bytes), newer than message Status, bool version 1 (8 bytes)"
    );
}

#[test]
fn config_errors() {
    let error = config_error;
    assert!(error("nodse: []").starts_with("a.yaml:1:1: unknown field `nodse`"));
    assert_eq!(error("nodes: 1"), "a.yaml:1:8: expected a list, found an integer");
    assert_eq!(error("nodes: [{ type: Nothing }]"), "a.yaml:1:17: unknown node type Nothing");
    assert_eq!(error("nodes: [{ name: a }]"), "a.yaml:1:9: missing field `type`");
    assert!(error("nodes: [{ type: Watch, tread: 1 }]").starts_with("a.yaml:1:24: unknown field `tread`"));
    assert_eq!(error("nodes: [{ type: Watch, name: '' }]"), "a.yaml:1:30: a node name can't be empty");
    assert_eq!(
        error("nodes: [{ type: Watch }, { type: Recording, name: Watch }]"),
        "a.yaml:1:51: two nodes are named Watch: give each a different name"
    );
    assert!(
        error("nodes: [{ type: Recording, params: { fial: [] } }]")
            .contains("a.yaml:1:38: unknown field `fial`")
    );
    assert_eq!(
        error("symbols: [{ type: main, capacity: 1 }]\nnodes: [{ type: Status }]"),
        "node Status, new: a.yaml:2:9: missing field `venue`"
    );
    assert_eq!(
        error("nodes: [{ type: Status, params: { venue: X } }]"),
        "node Status, new: symbol type main is not activated"
    );
    assert_eq!(error("symbols: [{ type: venue, capacity: 1 }]"), "a.yaml:1:19: unknown symbol type venue");
    assert_eq!(
        error("symbols: [{ type: main, capacity: 1, version: 7 }]"),
        "a.yaml:1:19: symbol type main has no version 7"
    );
    assert_eq!(
        error("symbols: [{ type: main, capacity: 1 }, { type: main, capacity: 1 }]"),
        "a.yaml:1:40: symbol type main is activated twice"
    );
    let book =
        |capacity: &str| error(&format!("messages: [{{ name: Book, type: md.Book, capacity: {capacity} }}]"));
    assert_eq!(book("[1]"), "a.yaml:1:51: md.Book has 2 arrays, 1 capacities given");
    assert_eq!(book("{ levels: 1 }"), "a.yaml:1:51: no capacity for the array trades");
    assert_eq!(book("{ level: 1 }"), "a.yaml:1:60: md.Book has no array level, only: levels, trades");
}

#[test]
fn capacities_and_versions() {
    let book = "messages: [{ name: Book, type: md.Book, capacity: { trades: 2, levels: 64 } }]\nnodes: [{ type: Book }]";
    let mut book = engine(book);
    book.start().unwrap();
    assert_eq!(
        book.dispatcher::<Flex<BookMsg>>("Book").unwrap().capacities(),
        [64, 8],
        "the largest of each"
    );

    let mut both = registry();
    both.add_message::<BoolV2Msg>().unwrap();
    let mut engine = Engine::new(both);
    let newest = engine.add_message("A", "bool", &[], None).unwrap();
    let old = engine.add_message("B", "bool", &[], Some(1)).unwrap();
    assert_eq!((newest.info().version, old.info().version), (2, 1));
    assert_eq!(
        engine.add_message("A", "bool", &[], Some(1)).unwrap_err().to_string(),
        "message A is version 2, not 1"
    );
}

#[test]
fn threads_and_disabled_nodes() {
    let engine = engine(
        "nodes: [{ type: Watch, thread: 3 }, { type: Watch, name: b, thread: io }, { type: Watch, name: c, enabled: false }]",
    );
    assert_eq!(engine.node_info("Watch").unwrap().thread.as_deref(), Some("3"));
    assert_eq!(engine.node_info("b").unwrap().thread.as_deref(), Some("io"));
    assert!(engine.node_info("c").is_none());
}

#[test]
fn a_table_of_a_derived_type() {
    let engine = engine("symbols: [{ type: equity.Stock, capacity: 4 }]");
    let names = engine.symbol_table::<MainSymbol>().unwrap();
    let stocks = engine.symbol_table::<StockSym>().unwrap();
    let aapl = stocks.get_index(&StockSym { h: MainSymbol::new("AAPL").unwrap(), currency: 840 }).unwrap();
    assert_eq!(names.at(aapl).name(), "AAPL");
    assert_eq!(stocks.at(aapl).currency, 840);
}

mod registered {
    use super::*;

    nodenative::register_message!(BoolMsg, Flex<BookMsg>);
    nodenative::register_message!(BoolMsg); // twice is fine
    nodenative::register_symbol!(StockSym);
    nodenative::register_node!(WatchNode, BookNode);
}

#[test]
fn registry_of_the_program() {
    let mut engine = Engine::new(Registry::collect().unwrap());
    engine.configure(&yaml("nodes: [{ type: BookNode }]")).unwrap();
    engine.start().unwrap();
    assert_eq!(engine.registry().symbol("equity.Stock", None).unwrap().size, 72);
    let mut registry = registry();
    assert_eq!(
        registry.add_node::<BookNode>("Watch").unwrap_err().to_string(),
        "node Watch is registered twice, with two types or functions"
    );
    #[message("bool", version = 3)]
    struct ShrunkMsg {
        value: u32,
    }
    assert!(
        registry
            .add_message::<ShrunkMsg>()
            .unwrap_err()
            .to_string()
            .contains("must only add fields at the end")
    );
}
