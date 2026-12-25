//! The SymbolPublisher node: the cases of `SymbolChanges_test.cpp` of the C++ nodenative

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::{Duration, Instant};

use bytemuck::Zeroable;
use nodenative::config::parse_yaml;
use nodenative::{
    Dispatcher, Engine, Flex, MainSymbol, MsgSymbols, Node, NodeContext, NodeResult, Record, Registry,
    SymbolId, SymbolPublisher, SymbolStore, SymbolTable, element, symbol,
};

#[symbol("changes.Stock", version = 1)]
struct ChStockSym {
    #[parent]
    h: MainSymbol,
    currency: u32,
    lot_size: u32,
}

/// A level of 64 bytes: a copy that races with its fill could see some of it
#[symbol("changes.Wide", version = 1)]
struct ChWideSym {
    #[parent]
    h: MainSymbol,
    v: [i64; 8],
}

#[element]
struct Coupon {
    date: i64,
    amount: i64,
}

#[symbol("changes.Bond", version = 1, arrays(coupons: Coupon))]
struct ChBondSym {
    #[parent]
    h: MainSymbol,
    maturity: i64,
}

/// A message of Bonds
#[derive(Clone, Debug, PartialEq)]
struct Received {
    symbol: SymbolId,
    name: String,
    maturity: i64,
    coupons: Vec<i64>,
}

/// Keeps the messages of Bonds
struct BondCollector {
    received: RefCell<Vec<Received>>,
}

impl Node for BondCollector {
    fn new(_: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        Ok(Self { received: RefCell::default() })
    }

    fn on_message_name(&self, ctx: &mut NodeContext<'_, Self>, message: &Rc<Dispatcher>) -> NodeResult {
        if message.name() != "Bonds" {
            return Ok(());
        }
        ctx.subscribe_raw(message, MsgSymbols::of::<Flex<ChBondSym>>(), |node, symbol, record| {
            // SAFETY: Bonds has the type of the table, changes.Bond
            let bond = unsafe { <Flex<ChBondSym> as Record>::from_raw(record) };
            let coupons = bond.array(ChBondSym::COUPONS).iter().map(|coupon| coupon.amount).collect();
            node.received.borrow_mut().push(Received {
                symbol,
                name: bond.h.name().into_owned(),
                maturity: bond.maturity,
                coupons,
            });
        })
    }
}

const WIDES: usize = 20_000;

/// Checks the messages of Wides: the level of each symbol is all there or not at all
struct WideCheck {
    torn: Cell<u64>,
    latest: RefCell<Vec<i64>>,
}

impl Node for WideCheck {
    fn new(_: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        Ok(Self { torn: Cell::new(0), latest: RefCell::new(vec![0; WIDES]) })
    }

    fn on_message_name(&self, ctx: &mut NodeContext<'_, Self>, message: &Rc<Dispatcher>) -> NodeResult {
        if message.name() != "Wides" {
            return Ok(());
        }
        ctx.subscribe_raw(message, MsgSymbols::of::<ChWideSym>(), |node, symbol, record| {
            // SAFETY: Wides has the type of the table, changes.Wide
            let wide = unsafe { ChWideSym::from_raw(record) };
            if wide.v.iter().any(|&v| v != wide.v[0]) {
                node.torn.set(node.torn.get() + 1);
            }
            node.latest.borrow_mut()[symbol.0 as usize] = wide.v[0];
        })
    }
}

/// Adds `SymbolStore::CHANGE_LOG_SIZE + 1` names to the table of Wides when it gets the first message, while the node
/// publishes it
struct WideAdder {
    names: SymbolTable<MainSymbol>,
    received: Cell<u64>,
}

impl Node for WideAdder {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        Ok(Self { names: ctx.symbol_table()?, received: Cell::new(0) })
    }

    fn on_message_name(&self, ctx: &mut NodeContext<'_, Self>, message: &Rc<Dispatcher>) -> NodeResult {
        if message.name() != "Wides" {
            return Ok(());
        }
        ctx.subscribe_raw(message, MsgSymbols::of::<ChWideSym>(), |node, _, _| {
            node.received.set(node.received.get() + 1);
            if node.received.get() == 1 {
                for i in 0..=SymbolStore::CHANGE_LOG_SIZE {
                    node.names.get_index(&MainSymbol::new(&format!("A{i}")).unwrap()).unwrap();
                }
            }
        })
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry.add_symbol::<Flex<ChBondSym>>().unwrap();
    registry.add_symbol::<ChStockSym>().unwrap().add_symbol::<ChWideSym>().unwrap();
    registry.add_node::<BondCollector>("BondCollector").unwrap();
    registry.add_node::<WideCheck>("WideCheck").unwrap().add_node::<WideAdder>("WideAdder").unwrap();
    registry
}

fn bond_config(params: &str, thread: &str) -> String {
    format!(
        "
symbols: [{{ type: changes.Bond, capacity: 8, maxDims: [4] }}]
nodes:
  - {{ name: bonds, type: SymbolPublisher, {thread}params: {params} }}
  - {{ name: collector, type: BondCollector, thread: symbols }}
"
    )
}

const THREAD: &str = "thread: symbols, ";

/// Calls `f` on the thread of the node until it is true, for 2 s at most
fn wait_for<N: 'static>(
    engine: &mut Engine,
    node: &str,
    f: impl Fn(&N) -> bool + Copy + Send + 'static,
) -> bool {
    let end = Instant::now() + Duration::from_secs(2);
    while !engine.with_node(node, f).unwrap() {
        if Instant::now() > end {
            return false;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    true
}

fn received(engine: &mut Engine) -> Vec<Received> {
    engine.with_node("collector", |collector: &BondCollector| collector.received.borrow().clone()).unwrap()
}

fn bond(name: &str, maturity: i64) -> ChBondSym {
    ChBondSym { h: MainSymbol::new(name).unwrap(), maturity, ..Zeroable::zeroed() }
}

#[test]
fn publishes() {
    let mut engine = Engine::new(registry());
    let config = bond_config("{ symbols: changes.Bond, message: Bonds }", THREAD);
    engine.configure(&parse_yaml(&config, "test.yaml").unwrap()).unwrap();
    let bonds = engine.symbol_table::<Flex<ChBondSym>>().unwrap();
    let names = engine.symbol_table::<MainSymbol>().unwrap();
    let de = bonds
        .get_index_with(&bond("DE 2030", 20300815), |bond| {
            bond.array_mut(ChBondSym::COUPONS).push(Coupon { date: 20250815, amount: 25 }).unwrap();
        })
        .unwrap();
    engine.start().unwrap();
    let (message, store) = engine
        .with_node("bonds", |node: &SymbolPublisher| (node.message().to_string(), node.store().info().name))
        .unwrap();
    assert_eq!((message.as_str(), store), ("Bonds", "changes.Bond"));

    assert!(wait_for(&mut engine, "collector", |c: &BondCollector| c.received.borrow().len() == 1));
    let first = Received { symbol: de, name: "DE 2030".into(), maturity: 20300815, coupons: vec![25] };
    assert_eq!(received(&mut engine), [first], "about the symbol itself, with its arrays");

    let us = names.get_index(&MainSymbol::new("US 2034").unwrap()).unwrap(); // the name only
    assert!(wait_for(&mut engine, "collector", |c: &BondCollector| c.received.borrow().len() == 2));
    let named = Received { symbol: us, name: "US 2034".into(), maturity: 0, coupons: vec![] };
    assert_eq!(received(&mut engine)[1], named, "a level not filled: 0");

    names.get_index(&MainSymbol::new("DE 2030").unwrap()).unwrap(); // no change
    bonds.get_index(&bond("US 2034", 20340215)).unwrap();
    assert!(wait_for(&mut engine, "collector", |c: &BondCollector| c.received.borrow().len() == 3));
    assert_eq!(received(&mut engine)[2], Received { maturity: 20340215, ..named }, "again once filled");
    std::thread::sleep(Duration::from_millis(20));
    assert_eq!(received(&mut engine).len(), 3);
    let counts =
        engine.with_node("bonds", |node: &SymbolPublisher| (node.published(), node.rescans())).unwrap();
    assert_eq!(counts, (3, 0));
    engine.stop().unwrap();
}

/// A thread adds symbols by name, then fills their level, while the node publishes them: a message has the whole level
/// or none of it, and the last message of each symbol has it
#[test]
fn fills_while_publishing() {
    let mut engine = Engine::new(registry());
    let config = format!(
        "
threads: [{{ name: symbols, wait: spin }}]
symbols: [{{ type: changes.Wide, capacity: {WIDES} }}]
nodes:
  - {{ name: wides, type: SymbolPublisher, thread: symbols, params: {{ symbols: changes.Wide, message: Wides }} }}
  - {{ name: check, type: WideCheck, thread: symbols }}
"
    );
    engine.configure(&parse_yaml(&config, "test.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    let names = engine.symbol_table::<MainSymbol>().unwrap();
    let wides = engine.symbol_table::<ChWideSym>().unwrap();
    for i in 0..WIDES as i64 {
        let h = MainSymbol::new(&format!("W{i}")).unwrap();
        let id = names.get_index(&h).unwrap();
        assert_eq!(wides.get_index(&ChWideSym { h, v: [i + 1; 8] }), Ok(id));
    }
    let all = |check: &WideCheck| check.latest.borrow().iter().zip(1..).all(|(&latest, i)| latest == i);
    assert!(wait_for(&mut engine, "check", all));
    assert_eq!(engine.with_node("check", |check: &WideCheck| check.torn.get()).unwrap(), 0);
    let counts =
        engine.with_node("wides", |node: &SymbolPublisher| (node.published(), node.rescans())).unwrap();
    println!("published {}, rescans {}", counts.0, counts.1);
    engine.stop().unwrap();
}

/// A subscriber adds more symbols than the log keeps while the node publishes: the node reads the whole table again,
/// and publishes each symbol once
#[test]
fn falls_behind() {
    let mut engine = Engine::new(registry());
    let config = "
symbols: [{ type: changes.Wide, capacity: 8192 }]
nodes:
  - { name: wides, type: SymbolPublisher, thread: symbols, params: { symbols: changes.Wide, message: Wides } }
  - { name: adder, type: WideAdder, thread: symbols }
";
    engine.configure(&parse_yaml(config, "test.yaml").unwrap()).unwrap();
    let names = engine.symbol_table::<MainSymbol>().unwrap();
    names.get_index(&MainSymbol::new("W0").unwrap()).unwrap();
    engine.start().unwrap();
    let all = SymbolStore::CHANGE_LOG_SIZE + 2;
    assert!(wait_for(&mut engine, "adder", move |adder: &WideAdder| adder.received.get() >= all));
    std::thread::sleep(Duration::from_millis(20));
    assert_eq!(engine.with_node("adder", |adder: &WideAdder| adder.received.get()).unwrap(), all);
    let counts =
        engine.with_node("wides", |node: &SymbolPublisher| (node.published(), node.rescans())).unwrap();
    assert_eq!(counts, (all, 1));
    engine.stop().unwrap();
}

fn error(config: &str) -> String {
    let mut engine = Engine::new(registry());
    let configured = engine.configure(&parse_yaml(config, "test.yaml").unwrap());
    configured.and_then(|()| engine.start()).unwrap_err().to_string()
}

/// Errors of the config have the place of the wrong value: the entry of the node, its params, or a value of them
#[test]
fn errors() {
    let params = "{ symbols: changes.Bond, message: Bonds }";
    for (params, thread, at, expected) in [
        (
            params,
            "",
            "{ name: bonds",
            "a SymbolPublisher reads the changes of its table on a thread of its own: give \
          the node a thread",
        ),
        ("{ message: Bonds }", THREAD, "{ message", "missing field `symbols`"),
        (
            "{ symbols: changes.Bill, message: Bonds }",
            THREAD,
            "changes.Bill",
            "unknown symbol type changes.Bill",
        ),
        (
            "{ symbols: changes.Stock, message: Bonds }",
            THREAD,
            "changes.Stock",
            "symbol type changes.Stock is not \
          activated",
        ),
        ("{ symbols: changes.Bond }", THREAD, "{ symbols", "missing field `message`"),
        (
            "{ symbols: changes.Bond, message: Bonds, from: now }",
            THREAD,
            "from",
            "unknown field `from`, expected \
          `symbols` or `message`",
        ),
    ] {
        let config = bond_config(params, thread);
        let (row, line) = config.lines().enumerate().find(|(_, line)| line.contains("name: bonds")).unwrap();
        let column = line.find(at).unwrap() + 1;
        assert_eq!(error(&config), format!("node bonds, new: test.yaml:{}:{column}: {expected}", row + 1));
    }

    // The message name has another type
    let mut engine = Engine::new(registry());
    engine.add_message_info("Bonds", ChStockSym::INFO, &[]).unwrap();
    let config = bond_config(params, THREAD);
    let configured = engine.configure(&parse_yaml(&config, "test.yaml").unwrap());
    assert_eq!(
        configured.and_then(|()| engine.start()).unwrap_err().to_string(),
        "node bonds, new: message Bonds has type changes.Stock, not changes.Bond"
    );
}
