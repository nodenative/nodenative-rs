//! `SymbolIdOf` fields between processes: the IDs of the publisher's tables become the subscriber's, in the messages
//! and in the symbols that name other symbols. The cases of `NetSymbolRef_test.cpp` of the C++ nodenative, over TCP
//! and UDP, and the announcements of symbols filled later.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::io::Write;
use std::net::UdpSocket;
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use nodenative::config::parse_yaml;
use nodenative::net::{
    BenchSource, BenchStream, TcpPublisher, TcpSubscriber, UdpPublisher, UdpSubscriber, add_nodes, wire,
};
use nodenative::{
    Engine, Flex, MainSymbol, NoSymbol, Node, NodeContext, NodeResult, Publisher, Record, Registry, SymbolId,
    SymbolIdOf, element, message, symbol,
};

#[symbol("xref.Stock", version = 1)]
struct StockSym {
    #[parent]
    h: MainSymbol,
    currency: u32,
    lot_size: u32,
}

/// Its symbols name a stock
#[symbol("xref.Option", version = 1)]
#[derive(PartialEq, Eq, Hash)]
struct OptionSym {
    #[parent]
    h: MainSymbol,
    underlying: SymbolIdOf<StockSym>,
    strike: i64,
}

/// Two levels: a link added by name gets its next one in a fill, later, so that links can name each other
#[symbol("xref.Node", version = 1)]
struct NodeSym {
    #[parent]
    h: MainSymbol,
}

/// In the table of links: the only one of a type derived from `NodeSym`
#[symbol("xref.Link", version = 1)]
struct LinkSym {
    #[parent]
    h: NodeSym,
    next: SymbolIdOf<NodeSym>,
}

/// Two tables of a subscriber read the publisher's options, options and weekly options derived from them: the field's
/// type decides. The table of the messages' symbols of a publisher whose fields name options.
#[symbol("xref.Weekly", version = 1)]
struct WeeklySym {
    #[parent]
    h: OptionSym,
    expiry: u32,
    _pad0: u32,
}

/// Options told apart by more than their name: a table of them reads no options of another process
#[symbol("xref.Series", version = 1, own_identity)]
#[derive(PartialEq, Eq, Hash)]
struct SeriesSym {
    #[parent]
    h: OptionSym,
    series: u32,
    _pad0: u32,
}

#[message("xref.Fill", version = 1)]
struct FillMsg {
    qty: u64,
    stock: SymbolIdOf<StockSym>,
    option: SymbolIdOf<OptionSym>,
    legs: [SymbolIdOf<StockSym>; 2],
}

#[element]
struct Leg {
    stock: SymbolIdOf<StockSym>,
    qty: i64,
}

#[message("xref.Basket", version = 1, arrays(legs: Leg))]
struct BasketMsg {
    id: u64,
}

/// On options, whose symbols name a stock
#[message("xref.Quote", version = 1)]
struct QuoteMsg {
    price: i64,
}

#[message("xref.Hop", version = 1)]
struct HopMsg {
    at: SymbolIdOf<NodeSym>,
}

#[message("xref.Order", version = 1)]
struct OrderMsg {
    qty: u64,
}

/// A field that version 1 doesn't have
#[message("xref.Order", version = 2)]
struct OrderV2Msg {
    qty: u64,
    stock: SymbolIdOf<StockSym>,
}

/// What a feed publishes
enum Out {
    Fill(SymbolId, FillMsg),
    Basket(SymbolId, u64, Vec<Leg>),
    Hop(SymbolIdOf<NodeSym>),
    Quote(SymbolId, i64),
    WeeklyFill(SymbolId, FillMsg),
    Order(u64),
}

/// The tests share OUT, LOG, and ports
static SERIAL: Mutex<()> = Mutex::new(());
/// What every thread logs
static LOG: Mutex<Vec<u8>> = Mutex::new(Vec::new());
/// What the feed of the engine that has one publishes next
static OUT: Mutex<VecDeque<Out>> = Mutex::new(VecDeque::new());

fn publish(out: Out) {
    OUT.lock().unwrap().push_back(out);
}

/// Publishes Fills and Baskets on stocks, Hops without symbol, Quotes on options, WeeklyFills on weekly options and
/// Orders, from OUT: those of its `kinds`
struct FeedNode {
    fills: Option<Publisher<FillMsg, StockSym>>,
    baskets: Option<Publisher<Flex<BasketMsg>, StockSym>>,
    basket: RefCell<Box<Flex<BasketMsg>>>,
    hops: Option<Publisher<HopMsg, NoSymbol>>,
    quotes: Option<Publisher<QuoteMsg, OptionSym>>,
    weekly_fills: Option<Publisher<FillMsg, WeeklySym>>,
    orders: Option<Publisher<OrderMsg, NoSymbol>>,
}

impl Node for FeedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let kinds: Vec<String> = ctx.info().config.get("params").unwrap().get("kinds").unwrap().to()?;
        let has = |kind: &str| kinds.iter().any(|k| k == kind);
        ctx.poll(Self::poll);
        Ok(Self {
            fills: has("Fills").then(|| ctx.publisher::<_, StockSym>("Fills", &[])).transpose()?,
            baskets: has("Baskets").then(|| ctx.publisher::<_, StockSym>("Baskets", &[4])).transpose()?,
            basket: RefCell::new(BasketMsg::boxed(4)),
            hops: has("Hops").then(|| ctx.publisher::<_, NoSymbol>("Hops", &[])).transpose()?,
            quotes: has("Quotes").then(|| ctx.publisher::<_, OptionSym>("Quotes", &[])).transpose()?,
            weekly_fills: has("WeeklyFills")
                .then(|| ctx.publisher::<_, WeeklySym>("WeeklyFills", &[]))
                .transpose()?,
            orders: has("Orders").then(|| ctx.publisher::<_, NoSymbol>("Orders", &[])).transpose()?,
        })
    }
}

impl FeedNode {
    fn poll(&self) -> bool {
        let Some(out) = OUT.lock().unwrap().pop_front() else { return false };
        let result = match out {
            Out::Fill(symbol, fill) => self.fills.as_ref().unwrap().publish(SymbolIdOf::new(symbol), &fill),
            Out::Basket(symbol, id, legs) => {
                let mut basket = self.basket.borrow_mut();
                basket.id = id;
                let mut array = basket.array_mut(BasketMsg::LEGS);
                array.clear();
                for leg in legs {
                    array.push(leg).unwrap();
                }
                self.baskets.as_ref().unwrap().publish(SymbolIdOf::new(symbol), &basket)
            }
            Out::Hop(at) => self.hops.as_ref().unwrap().publish(SymbolId::UNDEFINED, &HopMsg { at }),
            Out::Quote(symbol, price) => {
                self.quotes.as_ref().unwrap().publish(SymbolIdOf::new(symbol), &QuoteMsg { price })
            }
            Out::WeeklyFill(symbol, fill) => {
                self.weekly_fills.as_ref().unwrap().publish(SymbolIdOf::new(symbol), &fill)
            }
            Out::Order(qty) => self.orders.as_ref().unwrap().publish(SymbolId::UNDEFINED, &OrderMsg { qty }),
        };
        result.unwrap();
        true
    }
}

/// A message received
#[derive(Clone)]
enum Got {
    Fill(SymbolId, FillMsg),
    Basket(SymbolId, u64, Vec<Leg>),
    Hop(SymbolIdOf<NodeSym>),
    WeeklyFill(SymbolId, FillMsg),
    Order(OrderV2Msg),
}

/// Keeps what it receives of the names of its `kinds`
#[derive(Default)]
struct CollectNode {
    got: RefCell<Vec<Got>>,
}

impl Node for CollectNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let kinds: Vec<String> = ctx.info().config.get("params").unwrap().get("kinds").unwrap().to()?;
        let has = |kind: &str| kinds.iter().any(|k| k == kind);
        let keep = |node: &Self, got| node.got.borrow_mut().push(got);
        if has("Fills") {
            ctx.subscribe::<_, StockSym>("Fills", move |node: &Self, symbol, fill: &FillMsg| {
                keep(node, Got::Fill(symbol.id, *fill));
            })?;
        }
        if has("Baskets") {
            ctx.subscribe::<_, StockSym>("Baskets", move |node: &Self, symbol, basket: &Flex<BasketMsg>| {
                let legs = basket.array(BasketMsg::LEGS).iter().copied().collect();
                keep(node, Got::Basket(symbol.id, basket.id, legs));
            })?;
        }
        if has("Hops") {
            ctx.subscribe::<_, NoSymbol>("Hops", move |node: &Self, _, hop: &HopMsg| {
                keep(node, Got::Hop(hop.at))
            })?;
        }
        if has("WeeklyFills") {
            ctx.subscribe::<_, WeeklySym>("WeeklyFills", move |node: &Self, symbol, fill: &FillMsg| {
                keep(node, Got::WeeklyFill(symbol.id, *fill));
            })?;
        }
        if has("Orders") {
            ctx.subscribe::<_, NoSymbol>("Orders", move |node: &Self, _, order: &OrderV2Msg| {
                keep(node, Got::Order(*order));
            })?;
        }
        Ok(Self::default())
    }
}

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

/// The test alone, with nothing to publish yet, and the lines logged from now on, by every thread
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
    OUT.lock().unwrap().clear();
    serial
}

/// The errors logged since the last call
fn errors() -> Vec<String> {
    let log = std::mem::take(&mut *LOG.lock().unwrap());
    let log = String::from_utf8(log).unwrap();
    log.lines().filter(|line| line.starts_with("ERROR")).map(str::to_owned).collect()
}

/// Links of the publisher's table in `LongChain`
const LINKS: u64 = 20_000;

/// The tables of a publisher, and of a subscriber, which has weekly options too
fn tables(subscriber: bool) -> String {
    let weekly = if subscriber { "\n  - { type: xref.Weekly, capacity: 16 }" } else { "" };
    format!(
        "symbols:
  - {{ type: xref.Stock, capacity: 64 }}
  - {{ type: xref.Option, capacity: 64 }}
  - {{ type: xref.Link, capacity: {} }}{weekly}
",
        LINKS + 16
    )
}

/// An engine of `config`, not started: its registry has the second version of the orders if `newer`
fn configured(config: &str, newer: bool) -> Result<Engine, String> {
    let mut registry = Registry::new();
    registry.add_symbol::<StockSym>().unwrap().add_symbol::<OptionSym>().unwrap();
    registry.add_symbol::<LinkSym>().unwrap().add_symbol::<WeeklySym>().unwrap();
    registry.add_symbol::<SeriesSym>().unwrap();
    registry.add_message::<FillMsg>().unwrap().add_message::<Flex<BasketMsg>>().unwrap();
    registry.add_message::<QuoteMsg>().unwrap().add_message::<HopMsg>().unwrap();
    if newer {
        registry.add_message::<OrderV2Msg>().unwrap();
    } else {
        registry.add_message::<OrderMsg>().unwrap();
    }
    registry.add_node::<FeedNode>("Feed").unwrap().add_node::<CollectNode>("Collect").unwrap();
    add_nodes(&mut registry).unwrap();
    let mut engine = Engine::new(registry);
    engine.configure(&parse_yaml(config, "test.yaml").unwrap()).map_err(|e| e.to_string())?;
    Ok(engine)
}

fn started(config: &str, newer: bool) -> Engine {
    let mut engine = configured(config, newer).unwrap();
    engine.start().unwrap();
    engine
}

/// Waits until `done` is true, at most 20 s
fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "waited 20 s for {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn name(text: &str) -> MainSymbol {
    MainSymbol::new(text).unwrap()
}

fn id<T: nodenative::Symbol + ?Sized>(id: SymbolId) -> SymbolIdOf<T> {
    SymbolIdOf::new(id)
}

/// A fill whose fields name no symbol
fn fill(qty: u64) -> FillMsg {
    let none = SymbolIdOf::default();
    FillMsg { qty, stock: none, option: SymbolIdOf::default(), legs: [none; 2] }
}

fn stock(engine: &Engine, name: &str) -> SymbolId {
    let stock = StockSym { h: self::name(name), currency: 840, lot_size: 0 };
    engine.symbol_table::<StockSym>().unwrap().get_index(&stock).unwrap()
}

fn option(engine: &Engine, name: &str, underlying: SymbolId, strike: i64) -> SymbolId {
    let option = OptionSym { h: self::name(name), underlying: id(underlying), strike };
    engine.symbol_table::<OptionSym>().unwrap().get_index(&option).unwrap()
}

/// A link of the engine's table: by name only (`None`), or with its next one
fn add_link(engine: &Engine, name: &str, next: Option<SymbolId>) -> SymbolId {
    let h = NodeSym { h: self::name(name) };
    match next {
        None => engine.symbol_table::<NodeSym>().unwrap().get_index(&h).unwrap(),
        Some(next) => {
            engine.symbol_table::<LinkSym>().unwrap().get_index(&LinkSym { h, next: id(next) }).unwrap()
        }
    }
}

/// The names of the symbols of an engine's tables
struct Names<'a>(&'a Engine);

impl Names<'_> {
    /// `?` for none
    fn stock(&self, symbol: SymbolId) -> String {
        let table = self.0.symbol_table::<StockSym>().unwrap();
        table.get(symbol).map_or("?".into(), |stock| stock.h.name().into_owned())
    }

    /// `-` for `UNDEFINED`
    fn stock_of(&self, stock: SymbolIdOf<StockSym>) -> String {
        if stock.id == SymbolId::UNDEFINED { "-".into() } else { self.stock(stock.id) }
    }

    fn option_of(&self, option: SymbolIdOf<OptionSym>) -> String {
        if option.id == SymbolId::UNDEFINED {
            return "-".into();
        }
        match self.0.symbol_table::<OptionSym>().unwrap().get(option.id) {
            Some(option) => format!("{}/{}", option.h.name(), self.stock_of(option.underlying)),
            None => "?".into(),
        }
    }

    fn link(&self, link: SymbolIdOf<NodeSym>) -> String {
        let table = self.0.symbol_table::<LinkSym>().unwrap();
        table.get(link.id).map_or("?".into(), |link| link.h.h.name().into_owned())
    }

    /// `AAPL: 1 MSFT AAPL C150/AAPL AAPL,-`, `AAPL: basket 7 MSFTx10 -x20`
    fn text(&self, got: &Got) -> String {
        match got {
            Got::Fill(symbol, fill) => format!(
                "{}: {} {} {} {},{}",
                self.stock(*symbol),
                fill.qty,
                self.stock_of(fill.stock),
                self.option_of(fill.option),
                self.stock_of(fill.legs[0]),
                self.stock_of(fill.legs[1])
            ),
            Got::Basket(symbol, basket, legs) => {
                let legs: String =
                    legs.iter().map(|leg| format!(" {}x{}", self.stock_of(leg.stock), leg.qty)).collect();
                format!("{}: basket {basket}{legs}", self.stock(*symbol))
            }
            Got::Hop(at) => format!("hop {}", self.link(*at)),
            Got::WeeklyFill(symbol, fill) => {
                let weekly = self.0.symbol_table::<WeeklySym>().unwrap();
                let weekly = weekly.get(*symbol).map_or("?".into(), |weekly| weekly.h.h.name().into_owned());
                let option = self.0.symbol_table::<OptionSym>().unwrap();
                let option =
                    option.get(fill.option.id).map_or("?".into(), |option| option.h.name().into_owned());
                format!("{weekly} {option}")
            }
            Got::Order(order) => format!("order {} {}", order.qty, order.stock.id),
        }
    }
}

/// The nodes of a publisher: TCP or UDP, `params` and the messages and symbols it sends
fn publisher(tcp: bool, params: &str, messages: &str, symbols: Option<&str>) -> String {
    let symbols = symbols.map_or(String::new(), |symbols| format!(", symbols: {symbols}"));
    format!(
        "  - {{ type: {}Publisher, name: out, thread: out, params: {{ {params}, messages: [{messages}]{symbols} }} }}
",
        if tcp { "Tcp" } else { "Udp" }
    )
}

/// The nodes of a subscriber, and a collector of its `messages`, a map
fn subscriber(tcp: bool, params: &str, messages: &str, symbols: Option<&str>) -> String {
    let symbols = symbols.map_or(String::new(), |symbols| format!(", symbols: {symbols}"));
    let kinds: Vec<&str> = messages.split(", ").map(|entry| entry.split(':').next().unwrap()).collect();
    let node = if tcp { "TcpSubscriber" } else { "UdpSubscriber" };
    format!(
        "  - {{ type: {node}, name: in, thread: net, params: {{ {params}, messages: {{ {messages} }}{symbols} }} }}
  - {{ type: Collect, name: collector, thread: net, params: {{ kinds: [{}] }} }}
",
        kinds.join(", ")
    )
}

fn feed(kinds: &str) -> String {
    format!("  - {{ type: Feed, name: feed, thread: feed, params: {{ kinds: [{kinds}] }} }}\n")
}

const FILLS: &str = "Fills, Baskets, Hops";
const FILL_TYPES: &str = "Fills: xref.Fill, Baskets: { type: xref.Basket, capacities: [4] }, Hops: xref.Hop";

/// A publishing process and a subscribing one, connected. The subscriber's tables have another symbol first: the IDs
/// differ.
struct Link {
    tcp: bool,
    sender: Engine,
    receiver: Engine,
}

impl Link {
    /// Fills, Baskets and Hops, with the tables of the symbols on each side if `theirs` and `ours`
    fn new(tcp: bool, theirs: bool, ours: bool) -> Self {
        let symbols = |with: bool| with.then_some("xref.Stock");
        Self::of(tcp, FILLS, symbols(theirs), FILL_TYPES, symbols(ours), &tables(true))
    }

    /// Fills, Baskets and Hops, with the tables of the symbols on each side; the subscriber's start empty: the
    /// publisher fills them
    fn same(tcp: bool) -> Self {
        let symbols = Some("xref.Stock");
        Self::connect(tcp, FILLS, symbols, FILL_TYPES, symbols, &tables(true), false)
    }

    /// The messages and symbols of each side; `ours`: the tables of the subscriber
    fn of(
        tcp: bool,
        messages: &str,
        symbols: Option<&str>,
        types: &str,
        their_symbols: Option<&str>,
        ours: &str,
    ) -> Self {
        Self::connect(tcp, messages, symbols, types, their_symbols, ours, true)
    }

    /// [`of`](Self::of), with another symbol first in the subscriber's tables if `other_ids`
    fn connect(
        tcp: bool,
        messages: &str,
        symbols: Option<&str>,
        types: &str,
        their_symbols: Option<&str>,
        ours: &str,
        other_ids: bool,
    ) -> Self {
        let sending = |params: &str| {
            format!(
                "{}nodes:\n{}{}",
                tables(false),
                feed(messages),
                publisher(tcp, params, messages, symbols)
            )
        };
        let receiving =
            |params: &str| format!("{ours}nodes:\n{}", subscriber(tcp, params, types, their_symbols));
        let (sender, receiver) = if tcp {
            let mut sender = started(&sending("listen: '127.0.0.1:0'"), false);
            let port = sender.with_node("out", |node: &TcpPublisher| node.port()).unwrap();
            let receiver =
                started(&receiving(&format!("connect: '127.0.0.1:{port}', reconnect: 10ms")), false);
            (sender, receiver)
        } else {
            // The subscriber first: the frames before the messages, not an announcement
            let mut receiver = started(&receiving("address: '127.0.0.1:0'"), false);
            let port = receiver.with_node("in", |node: &UdpSubscriber| node.port()).unwrap();
            (started(&sending(&format!("address: '127.0.0.1:{port}', announce: 1h")), false), receiver)
        };
        let mut link = Self { tcp, sender, receiver };
        if other_ids {
            others(&link.receiver);
        }
        if tcp {
            link.connected();
        }
        link
    }

    /// Waits until the TCP subscriber is connected
    fn connected(&mut self) {
        wait_for("the connection", || {
            self.receiver.with_node("in", |node: &TcpSubscriber| node.connected()).unwrap()
                && self.sender.with_node("out", |node: &TcpPublisher| node.clients()).unwrap() == 1
        });
    }

    /// Messages the subscriber published, and dropped
    fn counts(&mut self) -> (u64, u64) {
        if self.tcp {
            self.receiver.with_node("in", |node: &TcpSubscriber| (node.received(), node.dropped())).unwrap()
        } else {
            self.receiver.with_node("in", |node: &UdpSubscriber| (node.received(), node.dropped())).unwrap()
        }
    }

    /// Messages the subscriber copied to give their fields its IDs
    fn translated(&mut self) -> u64 {
        if self.tcp {
            self.receiver.with_node("in", |node: &TcpSubscriber| node.translated()).unwrap()
        } else {
            self.receiver.with_node("in", |node: &UdpSubscriber| node.translated()).unwrap()
        }
    }

    /// Waits until the subscriber has published and dropped as many messages
    fn wait(&mut self, counts: (u64, u64)) {
        wait_for("the messages", || self.counts() == counts);
    }

    fn got(&mut self) -> Vec<Got> {
        self.receiver.with_node("collector", |node: &CollectNode| node.got.borrow().clone()).unwrap()
    }

    fn texts(&mut self) -> Vec<String> {
        let got = self.got();
        let names = Names(&self.receiver);
        got.iter().map(|got| names.text(got)).collect()
    }
}

/// Another symbol first in the tables of a subscriber that it has: the IDs differ from the publisher's
fn others(engine: &Engine) {
    if let Ok(stocks) = engine.symbol_table::<StockSym>() {
        stocks.get_index(&StockSym { h: name("OTHER"), currency: 0, lot_size: 0 }).unwrap();
    }
    if let Ok(options) = engine.symbol_table::<OptionSym>() {
        options.get_index(&OptionSym { h: name("OTHER"), ..bytemuck::Zeroable::zeroed() }).unwrap();
    }
    if let Ok(links) = engine.symbol_table::<NodeSym>() {
        links.get_index(&NodeSym { h: name("OTHER") }).unwrap();
    }
}

/// The fields of a message name the subscriber's symbols: in the struct, in a fixed array, in the elements of an
/// array, in the table of the messages' symbols and in another one; a symbol that names another one comes after it.
/// Two tables of the subscriber read the publisher's options (options, and weekly options derived from them): the
/// option's field decides.
#[test]
fn translated() {
    let _serial = serial();
    for tcp in [true, false] {
        let what = if tcp { "TCP" } else { "UDP" };
        let mut link = Link::new(tcp, true, true);
        let sender = &link.sender;
        let (aapl, msft) = (stock(sender, "AAPL"), stock(sender, "MSFT"));
        let call = option(sender, "AAPL C150", aapl, 150);
        let ibm = stock(sender, "IBM"); // named by the option of the second fill only
        let put = option(sender, "IBM P90", ibm, 90);
        publish(Out::Fill(
            aapl,
            FillMsg { stock: id(msft), option: id(call), legs: [id(aapl), SymbolIdOf::default()], ..fill(1) },
        ));
        publish(Out::Fill(msft, FillMsg { option: id(put), legs: [id(aapl), id(msft)], ..fill(2) }));
        let legs = vec![
            Leg { stock: id(msft), qty: 10 },
            Leg { stock: SymbolIdOf::default(), qty: 20 },
            Leg { stock: id(aapl), qty: 30 },
        ];
        publish(Out::Basket(aapl, 7, legs));
        link.wait((3, 0));
        assert_eq!(
            link.texts(),
            [
                "AAPL: 1 MSFT AAPL C150/AAPL AAPL,-",
                "MSFT: 2 - IBM P90/IBM AAPL,MSFT",
                "AAPL: basket 7 MSFTx10 -x20 AAPLx30"
            ],
            "{what}"
        );
        assert_eq!(
            link.receiver.symbol_table::<WeeklySym>().unwrap().len(),
            0,
            "{what}: not the weekly options"
        );
        // Our IDs, not the publisher's
        let ours = link.receiver.symbol_table::<StockSym>().unwrap().find(&StockSym {
            h: name("MSFT"),
            currency: 0,
            lot_size: 0,
        });
        let Got::Fill(_, last) = link.got()[1].clone() else { panic!("{what}: a fill") };
        assert_eq!(Some(last.legs[1].id), ours, "{what}");
        assert_ne!(last.legs[1].id, msft, "{what}");
        assert_eq!(link.translated(), 3, "{what}: each message copied");
        assert_eq!(errors(), Vec::<String>::new(), "{what}");
    }
}

/// A subscriber whose tables only the publisher fills gets its IDs while the symbols come in the order of their IDs:
/// the messages that name only those are published as they came, in the struct and in the elements. A symbol that
/// comes before one with a smaller index ends the count: the messages that name it, or a symbol after it, are copied.
#[test]
fn same_ids() {
    let _serial = serial();
    for tcp in [true, false] {
        let what = if tcp { "TCP" } else { "UDP" };
        let mut link = Link::same(tcp);
        let sender = &link.sender;
        let (aapl, msft) = (stock(sender, "AAPL"), stock(sender, "MSFT"));
        let call = option(sender, "AAPL C150", aapl, 150);
        publish(Out::Fill(
            aapl,
            FillMsg { stock: id(msft), option: id(call), legs: [id(aapl), SymbolIdOf::default()], ..fill(1) },
        ));
        let legs = vec![
            Leg { stock: id(msft), qty: 10 },
            Leg { stock: SymbolIdOf::default(), qty: 20 },
            Leg { stock: id(aapl), qty: 30 },
        ];
        publish(Out::Basket(aapl, 7, legs));
        link.wait((2, 0));
        assert_eq!(link.translated(), 0, "{what}: as they came");

        let (ibm, goog) = (stock(&link.sender, "IBM"), stock(&link.sender, "GOOG"));
        publish(Out::Fill(goog, FillMsg { stock: id(goog), ..fill(2) })); // before IBM, of a smaller index
        publish(Out::Fill(aapl, FillMsg { stock: id(msft), ..fill(3) }));
        publish(Out::Fill(ibm, FillMsg { stock: id(ibm), ..fill(4) }));
        link.wait((5, 0));
        assert_eq!(
            link.texts(),
            [
                "AAPL: 1 MSFT AAPL C150/AAPL AAPL,-",
                "AAPL: basket 7 MSFTx10 -x20 AAPLx30",
                "GOOG: 2 GOOG - -,-",
                "AAPL: 3 MSFT - -,-",
                "IBM: 4 IBM - -,-"
            ],
            "{what}"
        );
        assert_eq!(link.translated(), 2, "{what}: GOOG and IBM have other IDs here");
        assert_eq!(errors(), Vec::<String>::new(), "{what}");
    }
}

/// A symbol sent partly filled, then filled with a SymbolIdOf: sent again after the symbol it names
#[test]
fn symbol_filled_later() {
    let _serial = serial();
    for tcp in [true, false] {
        let what = if tcp { "TCP" } else { "UDP" };
        let mut link = Link::new(tcp, true, true);
        let b = add_link(&link.sender, "B", None); // its name only
        publish(Out::Hop(id(b)));
        link.wait((1, 0));
        let ours = link.receiver.symbol_table::<LinkSym>().unwrap();
        let Got::Hop(our_b) = link.got()[0].clone() else { panic!("{what}: a hop") };
        assert_eq!(Names(&link.receiver).link(our_b), "B", "{what}");
        assert!(!ours.filled(our_b.id), "{what}");

        let c = add_link(&link.sender, "C", Some(SymbolId::UNDEFINED));
        add_link(&link.sender, "B", Some(c)); // fills B
        publish(Out::Hop(id(b)));
        link.wait((2, 0));
        assert!(ours.filled(our_b.id), "{what}");
        assert_eq!(Names(&link.receiver).link(ours.at(our_b.id).next), "C", "{what}");
        assert_ne!(ours.at(our_b.id).next.id, c, "{what}: our ID");
    }
}

/// Symbols that name each other: the one sent first names none, it can't wait for the other
#[test]
fn cycle() {
    let _serial = serial();
    let mut link = Link::new(true, true, true);
    let a = add_link(&link.sender, "A", None);
    let b = add_link(&link.sender, "B", Some(a));
    add_link(&link.sender, "A", Some(b));
    publish(Out::Hop(id(a)));
    link.wait((1, 0));
    let ours = link.receiver.symbol_table::<LinkSym>().unwrap();
    let Got::Hop(our_a) = link.got()[0].clone() else { panic!("a hop") };
    let names = Names(&link.receiver);
    assert_eq!(names.link(our_a), "A");
    let our_b = ours.at(our_a.id).next;
    assert_eq!(names.link(our_b), "B");
    assert_eq!(ours.at(our_b.id).next, SymbolIdOf::default(), "B was sent before A");
}

/// A long chain of symbols, each naming the one before: sent from its end, without recursion
#[test]
fn long_chain() {
    let _serial = serial();
    let mut link = Link::new(true, true, true);
    let mut previous = SymbolId::UNDEFINED;
    for i in 0..LINKS {
        previous = add_link(&link.sender, &format!("L{i}"), Some(previous));
    }
    publish(Out::Hop(id(previous)));
    link.wait((1, 0));
    let ours = link.receiver.symbol_table::<LinkSym>().unwrap();
    let Got::Hop(mut at) = link.got()[0].clone() else { panic!("a hop") };
    let names = Names(&link.receiver);
    let mut count = 0;
    while at.id != SymbolId::UNDEFINED && count <= LINKS {
        assert_eq!(names.link(at), format!("L{}", LINKS - 1 - count));
        at = ours.at(at.id).next;
        count += 1;
    }
    assert_eq!(count, LINKS);
}

/// A message whose SymbolIdOf names a symbol the publisher's table doesn't have is dropped; one that the subscriber
/// can't map either: a publisher without symbols sends its IDs as they are
#[test]
fn dropped() {
    let _serial = serial();
    for tcp in [true, false] {
        let what = if tcp { "TCP" } else { "UDP" };
        let mut link = Link::new(tcp, true, true);
        let aapl = stock(&link.sender, "AAPL");
        let legs = |second| [SymbolIdOf::default(), id(SymbolId(second))];
        publish(Out::Fill(aapl, FillMsg { legs: legs(50), ..fill(1) })); // beyond the symbols, within the capacity
        publish(Out::Fill(aapl, FillMsg { legs: legs(1000), ..fill(2) })); // beyond the capacity
        publish(Out::Fill(aapl, FillMsg { legs: legs(aapl.0), ..fill(3) }));
        link.wait((1, 2));
        assert_eq!(link.texts(), ["AAPL: 3 - - -,AAPL"], "{what}");
        // A symbol added later at an index that a message named before
        for i in 1..=50 {
            stock(&link.sender, &format!("S{i}"));
        }
        publish(Out::Fill(aapl, FillMsg { legs: legs(50), ..fill(4) }));
        link.wait((2, 2));
        assert_eq!(link.texts()[1], "AAPL: 4 - - -,S50", "{what}");
        assert_eq!(errors(), Vec::<String>::new(), "{what}");
    }
    let mut without = Link::new(true, false, true);
    publish(Out::Fill(SymbolId::UNDEFINED, fill(1)));
    let aapl = stock(&without.sender, "AAPL");
    publish(Out::Fill(SymbolId::UNDEFINED, FillMsg { stock: id(aapl), ..fill(2) }));
    without.wait((1, 1));
    assert_eq!(without.texts(), ["?: 1 - - -,-"]);
    assert_eq!(
        errors(),
        [
            "ERROR tcp subscriber in: message Fills of publisher out comes without the tables of its SymbolIdOf fields \
          (the publisher has no symbols, or is older): those that name a symbol are dropped"
        ]
    );
}

/// A subscriber without symbols gets the publisher's IDs, as for the symbols of the messages
#[test]
fn subscriber_without_symbols() {
    let _serial = serial();
    let mut link = Link::new(true, true, false);
    let aapl = stock(&link.sender, "AAPL");
    publish(Out::Fill(aapl, FillMsg { stock: id(aapl), ..fill(1) }));
    link.wait((1, 0));
    let Got::Fill(symbol, fill) = link.got()[0].clone() else { panic!("a fill") };
    assert_eq!((symbol, fill.stock.id), (aapl, aapl));
}

/// A field of our version of a message that the publisher's version doesn't have: it sends no ID there, the message
/// is published with the default of the field
#[test]
fn a_field_of_a_newer_version() {
    let _serial = serial();
    let sending = format!(
        "{}nodes:\n{}{}",
        tables(false),
        feed("Orders"),
        publisher(true, "listen: '127.0.0.1:0'", "Orders", Some("xref.Stock"))
    );
    let mut sender = started(&sending, false);
    let port = sender.with_node("out", |node: &TcpPublisher| node.port()).unwrap();
    let params = format!("connect: '127.0.0.1:{port}', reconnect: 10ms");
    let receiving = format!(
        "{}nodes:\n{}",
        tables(true),
        subscriber(true, &params, "Orders: xref.Order", Some("xref.Stock"))
    );
    let receiver = started(&receiving, true);
    let mut link = Link { tcp: true, sender, receiver };
    link.connected();
    publish(Out::Order(5));
    link.wait((1, 0));
    assert_eq!(
        link.texts(),
        ["order 5 -"],
        "UNDEFINED, the default of a field that the older version doesn't have"
    );
    assert_eq!(errors(), Vec::<String>::new());
}

/// A UDP subscriber that starts later gets the tables and their symbols in the next announcement
#[test]
fn udp_late_subscriber() {
    let _serial = serial();
    let receiving = |port: u16| {
        format!(
            "{}nodes:\n{}",
            tables(true),
            subscriber(false, &format!("address: '127.0.0.1:{port}'"), FILL_TYPES, Some("xref.Stock"))
        )
    };
    let port = started(&receiving(0), false).with_node("in", |node: &UdpSubscriber| node.port()).unwrap();
    let params = format!("address: '127.0.0.1:{port}', announce: 20ms");
    let mut sender = started(
        &format!(
            "{}nodes:\n{}{}",
            tables(false),
            feed(FILLS),
            publisher(false, &params, FILLS, Some("xref.Stock"))
        ),
        false,
    );
    let aapl = stock(&sender, "AAPL");
    let call = option(&sender, "AAPL C150", aapl, 150);
    publish(Out::Fill(SymbolId::UNDEFINED, FillMsg { option: id(call), ..fill(0) })); // nobody receives it
    wait_for("the fill", || sender.with_node("out", |node: &UdpPublisher| node.sent()).unwrap() == 1);

    let mut late = started(&receiving(port), false);
    others(&late);
    wait_for("a fill", || {
        publish(Out::Fill(SymbolId::UNDEFINED, FillMsg { option: id(call), ..fill(0) }));
        std::thread::sleep(Duration::from_millis(5));
        late.with_node("in", |node: &UdpSubscriber| node.received()).unwrap() >= 1
    });
    let mut link = Link { tcp: false, sender, receiver: late };
    assert_eq!(link.texts()[0], "?: 0 - AAPL C150/AAPL -,-");
}

/// A UDP subscriber that starts later gets a symbol filled after its first frame after the symbols that it names
/// then, which went after its first frame: B through a message, D through the announcement
#[test]
fn udp_late_subscriber_of_symbols_filled_later() {
    let _serial = serial();
    let receiving = |port: u16| {
        format!(
            "{}nodes:\n{}",
            tables(true),
            subscriber(false, &format!("address: '127.0.0.1:{port}'"), FILL_TYPES, Some("xref.Stock"))
        )
    };
    let port = started(&receiving(0), false).with_node("in", |node: &UdpSubscriber| node.port()).unwrap();
    let params = format!("address: '127.0.0.1:{port}', announce: 20ms");
    let mut sender = started(
        &format!(
            "{}nodes:\n{}{}",
            tables(false),
            feed(FILLS),
            publisher(false, &params, FILLS, Some("xref.Stock"))
        ),
        false,
    );
    let (b, d) = (add_link(&sender, "B", None), add_link(&sender, "D", None));
    publish(Out::Hop(id(b)));
    publish(Out::Hop(id(d)));
    wait_for("B and D partly", || sender.with_node("out", |node: &UdpPublisher| node.sent()).unwrap() == 2);
    let c = add_link(&sender, "C", Some(SymbolId::UNDEFINED));
    add_link(&sender, "B", Some(c));
    publish(Out::Hop(id(b))); // sends C, then B again
    let e = add_link(&sender, "E", Some(SymbolId::UNDEFINED));
    add_link(&sender, "D", Some(e)); // the next announcement sends E, then D again
    wait_for("the hops", || sender.with_node("out", |node: &UdpPublisher| node.sent()).unwrap() == 3);

    let late = started(&receiving(port), false);
    others(&late);
    let links = late.symbol_table::<LinkSym>().unwrap();
    let filled = |name: &str| {
        let link = links.find(&LinkSym { h: NodeSym { h: self::name(name) }, next: SymbolIdOf::default() });
        link.filter(|&link| links.filled(link))
    };
    wait_for("B and D filled", || filled("B").is_some() && filled("D").is_some());
    let names = Names(&late);
    assert_eq!(names.link(links.at(filled("B").unwrap()).next), "C");
    assert_eq!(names.link(links.at(filled("D").unwrap()).next), "E");
}

/// The tables that SymbolIdOf fields name, of the messages and of the symbols, are there at the start
#[test]
fn start_errors() {
    let _serial = serial();
    let only_stocks = "symbols:\n  - { type: xref.Stock, capacity: 4 }\n";
    let config = format!(
        "{only_stocks}nodes:\n{}{}",
        feed(FILLS),
        publisher(true, "listen: '127.0.0.1:0'", FILLS, Some("xref.Stock"))
    );
    let error = configured(&config, false).unwrap().start().unwrap_err().to_string();
    assert_eq!(
        error,
        "node out, pre_start_receive: the SymbolIdOf fields of message Fills go to other processes by the symbols \
         they name, and symbol type xref.Option is not activated"
    );

    let only_options = "symbols:\n  - { type: xref.Option, capacity: 4 }\n";
    let config = format!(
        "{only_options}nodes:\n{}",
        publisher(true, "listen: '127.0.0.1:0'", "Quotes", Some("xref.Option"))
    );
    let error = configured(&config, false).err().unwrap();
    assert!(
        error.ends_with(
            "the SymbolIdOf fields of symbol type xref.Option go to other processes by the symbols they name, and \
             symbol type xref.Stock is not activated"
        ),
        "{error}"
    );

    let config = format!(
        "symbols:\n  - {{ type: xref.Stock, capacity: 4 }}\n  - {{ type: xref.Option, capacity: 4 }}\nnodes:\n{}",
        subscriber(true, "connect: '127.0.0.1:9'", FILL_TYPES, Some("xref.Stock"))
    );
    let error = configured(&config, false).unwrap().start().unwrap_err().to_string();
    assert_eq!(
        error,
        "node in, pre_start_publish: the SymbolIdOf fields of message Hops come from other processes by the symbols \
         they name, and symbol type xref.Node is not activated"
    );
}

/// Before a Hello, nothing says the table of a Symbol frame: it is not read. A UDP subscriber that starts later gets it
/// again after the Hello of the next announcement.
#[test]
fn symbol_before_hello() {
    let _serial = serial();
    let config = format!(
        "{}nodes:\n{}",
        tables(true),
        subscriber(false, "address: '127.0.0.1:0'", FILL_TYPES, Some("xref.Stock"))
    );
    let mut engine = started(&config, false);
    let port = engine.with_node("in", |node: &UdpSubscriber| node.port()).unwrap();
    let udp = UdpSocket::bind("127.0.0.1:0").unwrap();
    let early = StockSym { h: name("EARLY"), currency: 0, lot_size: 0 };
    let late = StockSym { h: name("LATE"), currency: 0, lot_size: 0 };
    let mut datagram = Vec::new();
    wire::append_symbol(&mut datagram, 0, StockSym::INFO, early.raw().bytes(), 0);
    udp.send_to(&datagram, ("127.0.0.1", port)).unwrap();
    datagram.clear();
    wire::append_hello(&mut datagram, 7, "test", 0, Some(StockSym::INFO));
    wire::append_symbol(&mut datagram, 1, StockSym::INFO, late.raw().bytes(), 0);
    udp.send_to(&datagram, ("127.0.0.1", port)).unwrap();
    let stocks = engine.symbol_table::<StockSym>().unwrap();
    wait_for("LATE", || stocks.find(&late).is_some());
    assert_eq!(stocks.find(&early), None, "read in order: before LATE");
}

/// The symbols of the messages name symbols of another table: the Name frame gives the fields of their table too
#[test]
fn message_symbols_with_refs() {
    let _serial = serial();
    let mut link = Link::of(
        true,
        "Quotes",
        Some("xref.Option"),
        "Quotes: xref.Quote",
        Some("xref.Option"),
        &tables(true),
    );
    let aapl = stock(&link.sender, "AAPL");
    let call = option(&link.sender, "AAPL C150", aapl, 150);
    publish(Out::Quote(call, 7));
    link.wait((1, 0));
    let options = link.receiver.symbol_table::<OptionSym>().unwrap();
    let ours = options.find(&OptionSym { h: name("AAPL C150"), ..bytemuck::Zeroable::zeroed() }).unwrap();
    let underlying = options.at(ours).underlying;
    let stocks = link.receiver.symbol_table::<StockSym>().unwrap();
    assert_eq!((stocks.at(underlying.id).h.name(), stocks.at(underlying.id).currency), ("AAPL".into(), 840));
    assert_ne!(underlying.id, aapl, "our ID");
}

/// The messages' symbols are weekly options, their fields name options: a type the table of the messages' symbols is
/// derived from. The options don't go into the weekly options. An older subscriber reads every Symbol frame as one of
/// the messages' symbols, if its type is ours or one of our parents: the options come in Symbol frames of another
/// type, that it skips.
#[test]
fn message_symbols_of_a_derived_type() {
    let _serial = serial();
    let sending = format!(
        "{}nodes:\n{}{}",
        tables(true),
        feed("WeeklyFills"),
        publisher(true, "listen: '127.0.0.1:0'", "WeeklyFills", Some("xref.Weekly"))
    );
    let mut sender = started(&sending, false);
    let port = sender.with_node("out", |node: &TcpPublisher| node.port()).unwrap();
    let params = format!("connect: '127.0.0.1:{port}', reconnect: 10ms");
    let receiving = format!(
        "{}nodes:\n{}",
        tables(true),
        subscriber(true, &params, "WeeklyFills: xref.Fill", Some("xref.Weekly"))
    );
    let receiver = started(&receiving, false);
    let weekly_other = WeeklySym {
        h: OptionSym { h: name("OTHER"), ..bytemuck::Zeroable::zeroed() },
        ..bytemuck::Zeroable::zeroed()
    };
    receiver.symbol_table::<WeeklySym>().unwrap().get_index(&weekly_other).unwrap();
    others(&receiver);
    let mut link = Link { tcp: true, sender, receiver };
    wait_for("the connection", || {
        link.counts() == (0, 0)
            && link.sender.with_node("out", |node: &TcpPublisher| node.clients()).unwrap() == 1
    });

    // The same indexes in the publisher's two tables
    let weekly = link.sender.symbol_table::<WeeklySym>().unwrap();
    let options = link.sender.symbol_table::<OptionSym>().unwrap();
    let w = |name: &str, expiry| WeeklySym {
        h: OptionSym { h: self::name(name), ..bytemuck::Zeroable::zeroed() },
        expiry,
        _pad0: 0,
    };
    let o = |name: &str, strike| OptionSym { h: self::name(name), underlying: SymbolIdOf::default(), strike };
    let (w0, w1) = (weekly.get_index(&w("W0", 1)).unwrap(), weekly.get_index(&w("W1", 2)).unwrap());
    let (o0, o1) = (options.get_index(&o("O0", 10)).unwrap(), options.get_index(&o("O1", 11)).unwrap());
    assert_eq!(w0, o0);
    publish(Out::WeeklyFill(w1, FillMsg { option: id(o0), ..fill(1) }));
    publish(Out::WeeklyFill(w0, FillMsg { option: id(o1), ..fill(2) }));
    link.wait((2, 0));
    assert_eq!(link.texts(), ["W1 O0", "W0 O1"]);
    assert_eq!(link.receiver.symbol_table::<WeeklySym>().unwrap().len(), 3, "OTHER, W1, W0");
}

/// A field whose symbols no table of ours reads: their table tells symbols apart by another type. Its messages that
/// name one are dropped, said once.
#[test]
fn a_table_that_reads_none() {
    let _serial = serial();
    let ours = "symbols:
  - { type: xref.Stock, capacity: 64 }
  - { type: xref.Series, capacity: 64 }
  - { type: xref.Link, capacity: 64 }
";
    let mut link = Link::of(true, FILLS, Some("xref.Stock"), FILL_TYPES, Some("xref.Stock"), ours);
    let aapl = stock(&link.sender, "AAPL");
    let call = option(&link.sender, "AAPL C150", aapl, 150);
    publish(Out::Fill(aapl, FillMsg { option: id(call), ..fill(1) }));
    publish(Out::Fill(aapl, fill(2)));
    publish(Out::Fill(aapl, FillMsg { option: id(call), ..fill(3) }));
    link.wait((1, 2));
    let Got::Fill(_, fill) = link.got()[0].clone() else { panic!("a fill") };
    assert_eq!(fill.qty, 2);
    assert_eq!(
        errors(),
        [
            "ERROR tcp subscriber in: the SymbolIdOf fields of message Fills from publisher out name symbols of \
          xref.Option that our table xref.Series doesn't read: their table has no type in common with it, tells \
          symbols apart by another type, or goes into another table of ours. Its messages that name one are dropped."
        ]
    );
}

/// A field that names symbols of the publisher's table of the messages' symbols, whose type is not that of ours: that
/// table goes into ours, not into the table of the field's type. Its messages that name one are dropped.
#[test]
fn a_field_of_the_publishers_main_table() {
    let _serial = serial();
    let mut link =
        Link::of(true, "Hops", Some("xref.Link"), "Hops: xref.Hop", Some("xref.Stock"), &tables(true));
    let b = add_link(&link.sender, "B", Some(SymbolId::UNDEFINED));
    publish(Out::Hop(id(b)));
    publish(Out::Hop(SymbolIdOf::default()));
    link.wait((1, 1));
    assert_eq!(link.texts(), ["hop ?"], "the hop without symbol");
    assert_eq!(
        errors(),
        [
            "ERROR tcp subscriber in: the SymbolIdOf fields of message Hops from publisher out name symbols of \
             xref.Node that our table xref.Link doesn't read: their table has no type in common with it, tells \
             symbols apart by another type, or goes into another table of ours. Its messages that name one are \
             dropped."
        ]
    );
}

/// The hooks of the benches: a TcpPublisher encodes messages into a stream of its own, which keeps what it sent from
/// one call to the next; a UdpSubscriber reads its frames with its own IDs
#[test]
fn bench_hooks() {
    let _serial = serial();
    let mut tcp = Link::new(true, true, true);
    let mut udp = Link::new(false, true, true);
    let (aapl, msft) = (stock(&tcp.sender, "AAPL"), stock(&tcp.sender, "MSFT"));
    let fills = [FillMsg { stock: id(msft), ..fill(1) }, FillMsg { legs: [id(aapl), id(msft)], ..fill(2) }];
    let mut words = vec![0u64; size_of_val(&fills) / 8];
    bytemuck::cast_slice_mut::<u64, u8>(&mut words).copy_from_slice(bytemuck::cast_slice(&fills));
    let encode = move |node: &TcpPublisher| {
        let mut stream = BenchStream::default();
        let (records, size) = (bytemuck::cast_slice(&words), size_of::<FillMsg>());
        let unknown = node.time_encode(&mut stream, "Nothing", &[aapl, msft], records, size);
        let mut frames = Vec::new();
        for _ in 0..2 {
            assert!(node.time_encode(&mut stream, "Fills", &[aapl, msft], records, size).is_some());
            let mut aligned = vec![0u64; stream.frames().len() / 8];
            bytemuck::cast_slice_mut::<u64, u8>(&mut aligned).copy_from_slice(stream.frames());
            frames.push(aligned);
        }
        (unknown, frames)
    };
    let (unknown, frames) = tcp.sender.with_node("out", encode).unwrap();
    assert_eq!(unknown, None, "a name it doesn't send");
    let kinds = |frames: &[u64]| {
        let (bytes, mut offset, mut kinds) = (bytemuck::cast_slice::<u64, u8>(frames), 0, Vec::new());
        while let Some(frame) = wire::read_frame(bytes, &mut offset).unwrap() {
            kinds.push(frame.kind);
        }
        kinds
    };
    let (hello, name, symbol, message) =
        (wire::Kind::Hello, wire::Kind::Name, wire::Kind::Symbol, wire::Kind::Message);
    assert_eq!(
        kinds(&frames[0]),
        [hello, name, symbol, symbol, message, message],
        "AAPL, and MSFT that it names"
    );
    assert_eq!(kinds(&frames[1]), [message, message], "the second call: the stream sent the rest");

    let read = move |node: &UdpSubscriber| {
        let mut source = BenchSource::default();
        let read: Vec<_> =
            frames.iter().map(|frames| node.time_read(&mut source, bytemuck::cast_slice(frames))).collect();
        (read, node.time_read(&mut source, &[0; 8]))
    };
    let (read, invalid) = udp.receiver.with_node("in", read).unwrap();
    assert!(read.iter().all(Option::is_some), "{read:?}");
    assert_eq!(invalid, None, "8 bytes: not a frame");
    udp.wait((4, 0));
    let texts = ["AAPL: 1 MSFT - -,-", "MSFT: 2 - - AAPL,MSFT"];
    assert_eq!(udp.texts(), [texts, texts].concat());
}
