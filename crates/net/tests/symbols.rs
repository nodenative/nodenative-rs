//! Symbols between processes: a TcpPublisher sends each symbol before the first message about it, a TcpSubscriber finds
//! it in its own table by its identity

use std::cell::{Cell, RefCell};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use nodenative::config::parse_yaml;
use nodenative::net::{TcpPublisher, TcpSubscriber, add_nodes, wire};
use nodenative::{
    Engine, Flex, MainSymbol, Node, NodeContext, NodeResult, Publisher, Record, Registry, SymbolId,
    SymbolIdOf, element, message, symbol,
};

#[element]
struct Listing {
    venue: u64,
}

#[symbol("test.Stock", version = 1, arrays(listings: Listing))]
struct StockSym {
    #[parent]
    h: MainSymbol,
    currency: u64,
}

#[symbol("test.Stock", version = 2, arrays(listings: Listing))]
struct StockV2Sym {
    #[parent]
    h: MainSymbol,
    currency: u64,
    tick: u64,
}

#[symbol("test.Venue", version = 1)]
#[derive(PartialEq, Eq, Hash)]
struct VenueSym {
    mic: u64,
}

#[message("md.Trade", version = 1)]
struct TradeMsg {
    n: u64,
}

/// The tests share TARGET, and ports
static SERIAL: Mutex<()> = Mutex::new(());
/// The feed publishes trades until it has sent so many
static TARGET: AtomicU64 = AtomicU64::new(0);

/// Symbols that a feed adds, then the one of its trades that has no symbol of the table
const SYMBOLS: u64 = 10;

/// Symbol `S{k}`: currency `100 + k`, `k % 4` listings at venues `10 * k + i`, tick `k`
fn stock(k: u64) -> StockV2Sym {
    StockV2Sym {
        h: MainSymbol::new(&format!("S{k}")).unwrap(),
        currency: 100 + k,
        tick: k,
        ..bytemuck::Zeroable::zeroed()
    }
}

/// Adds the SYMBOLS symbols to its table (version 2), then publishes trades `n` for symbol `S{n % 11}`, or for an ID
/// past the table when `n % 11 == 10`, up to TARGET
struct FeedNode {
    ids: Vec<SymbolId>,
    sent: Cell<u64>,
    trades: Publisher<TradeMsg, MainSymbol>,
}

impl Node for FeedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let table = ctx.symbol_table::<Flex<StockV2Sym>>()?;
        let mut ids = Vec::new();
        for k in 0..SYMBOLS {
            ids.push(table.get_index_with(&stock(k), |symbol| {
                for i in 0..k % 4 {
                    symbol.array_mut(StockV2Sym::LISTINGS).push(Listing { venue: 10 * k + i }).unwrap();
                }
            })?);
        }
        ids.push(SymbolId(50));
        ctx.poll(Self::poll);
        Ok(Self { ids, sent: Cell::new(0), trades: ctx.publisher::<_, MainSymbol>("Trades", &[])? })
    }
}

impl FeedNode {
    fn poll(&self) -> bool {
        if self.sent.get() >= TARGET.load(Ordering::Acquire) {
            return false;
        }
        let n = self.sent.get() + 1;
        self.sent.set(n);
        self.trades
            .publish(SymbolIdOf::new(self.ids[(n % (SYMBOLS + 1)) as usize]), &TradeMsg { n })
            .unwrap();
        true
    }
}

/// As the feed, with its symbols added by their names only: the test fills the other fields later
struct NameFeedNode(FeedNode);

impl Node for NameFeedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let table = ctx.symbol_table::<MainSymbol>()?;
        let mut ids = (0..SYMBOLS).map(|k| table.get_index(&stock(k).h)).collect::<Result<Vec<_>, _>>()?;
        ids.push(SymbolId(50));
        ctx.poll(|node: &Self| node.0.poll());
        Ok(Self(FeedNode { ids, sent: Cell::new(0), trades: ctx.publisher::<_, MainSymbol>("Trades", &[])? }))
    }
}

/// Keeps the trades it gets, with their symbols
#[derive(Default)]
struct RecorderNode {
    trades: RefCell<Vec<(u64, SymbolId)>>,
}

impl Node for RecorderNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe::<_, MainSymbol>("Trades", |node: &Self, symbol, trade: &TradeMsg| {
            node.trades.borrow_mut().push((trade.n, symbol.id));
        })?;
        Ok(Self::default())
    }
}

/// With the symbol types of `version`
fn registry(version: u32) -> Registry {
    let mut registry = Registry::new();
    match version {
        1 => registry.add_symbol::<Flex<StockSym>>().unwrap(),
        _ => registry.add_symbol::<Flex<StockV2Sym>>().unwrap(),
    };
    registry.add_symbol::<VenueSym>().unwrap().add_message::<TradeMsg>().unwrap();
    registry.add_node::<FeedNode>("Feed").unwrap().add_node::<NameFeedNode>("NameFeed").unwrap();
    registry.add_node::<RecorderNode>("Recorder").unwrap();
    add_nodes(&mut registry).unwrap();
    registry
}

/// Configured, and started after `before`
fn engine(version: u32, config: &str, before: impl FnOnce(&Engine)) -> Engine {
    let mut engine = Engine::new(registry(version));
    engine.configure(&parse_yaml(config, "a.yaml").unwrap()).unwrap();
    before(&engine);
    engine.start().unwrap();
    engine
}

fn config_error(config: &str) -> String {
    let mut engine = Engine::new(registry(1));
    engine.configure(&parse_yaml(config, "a.yaml").unwrap()).unwrap_err().to_string()
}

const TABLES: &str = "
symbols:
  - { type: test.Stock, capacity: 20, maxDims: [2] }
  - { type: test.Venue, capacity: 2 }
";

/// A feed, and a TcpPublisher of its trades: its symbols have up to 4 listings
fn publishing() -> String {
    let tables = TABLES.replace("maxDims: [2]", "maxDims: [4]");
    format!(
        "{tables}
nodes:
  - {{ type: Feed, name: feed, thread: feed }}
  - {{ type: TcpPublisher, name: out, thread: out, params: {{ listen: '127.0.0.1:0', messages: [Trades], \
         symbols: test.Stock }} }}
"
    )
}

/// A TcpSubscriber with `symbols`, and a recorder
fn subscribing(port: u16, symbols: &str) -> String {
    format!(
        "{TABLES}
nodes:
  - {{ type: TcpSubscriber, name: in, thread: net, params: {{ connect: '127.0.0.1:{port}', reconnect: 10ms, \
         messages: {{ Trades: md.Trade }} {symbols} }} }}
  - {{ type: Recorder, name: recorder, thread: net }}
"
    )
}

/// Waits until `done` is true, at most 20 s
fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "waited 20 s for {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn clients(engine: &mut Engine) -> usize {
    engine.with_node("out", |node: &TcpPublisher| node.clients()).unwrap()
}

fn connected(engine: &mut Engine) -> bool {
    engine.with_node("in", |node: &TcpSubscriber| node.connected()).unwrap()
}

/// received, dropped
fn counts(engine: &mut Engine) -> (u64, u64) {
    engine.with_node("in", |node: &TcpSubscriber| (node.received(), node.dropped())).unwrap()
}

fn trades(engine: &mut Engine) -> Vec<(u64, SymbolId)> {
    engine.with_node("recorder", |node: &RecorderNode| node.trades.borrow().clone()).unwrap()
}

/// Checks the trades of a subscriber with the table of version 1: each has the symbol of its feed, as this table has
/// it, with at most 2 listings. Symbol `S{named}` was in the table before, by its name: the record fills its fields,
/// but not its listings, which only an add fills.
fn check_by_identity(engine: &mut Engine, first: u64, last: u64, named: Option<u64>) {
    let table = engine.symbol_table::<Flex<StockSym>>().unwrap();
    let trades = trades(engine);
    assert_eq!(trades.iter().map(|&(n, _)| n).collect::<Vec<_>>(), (first..=last).collect::<Vec<_>>());
    for (n, id) in trades {
        let k = n % (SYMBOLS + 1);
        if k == SYMBOLS {
            assert_eq!(id, SymbolId::UNDEFINED, "trade {n}: an ID that is not in the table of the feed");
            continue;
        }
        let symbol = table.at(id);
        let venues: Vec<u64> = symbol.array(StockSym::LISTINGS).iter().map(|listing| listing.venue).collect();
        assert_eq!(symbol.h.name(), format!("S{k}"), "trade {n}");
        assert_eq!(symbol.currency, 100 + k, "trade {n}");
        if named == Some(k) {
            assert_eq!(venues.len(), 0, "trade {n}");
            continue;
        }
        assert_eq!(venues, (0..(k % 4).min(2)).map(|i| 10 * k + i).collect::<Vec<_>>(), "trade {n}");
    }
}

#[test]
fn symbols_by_identity() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TARGET.store(0, Ordering::Release);
    let mut a = engine(2, &publishing(), |_| {});
    let port = a.with_node("out", |node: &TcpPublisher| node.port()).unwrap();
    // Symbols of its own first: S5 has another ID there
    let mut b = engine(1, &subscribing(port, ", symbols: test.Stock"), |engine| {
        let table = engine.symbol_table::<MainSymbol>().unwrap();
        table.get_index(&MainSymbol::new("X").unwrap()).unwrap();
        assert_eq!(table.get_index(&MainSymbol::new("S5").unwrap()), Ok(SymbolId(1)));
    });
    let mut c = engine(1, &subscribing(port, ""), |_| {});
    wait_for("the connections", || clients(&mut a) == 2 && connected(&mut b) && connected(&mut c));
    TARGET.store(1100, Ordering::Release);
    wait_for("the trades", || trades(&mut b).len() == 1100 && trades(&mut c).len() == 1100);
    check_by_identity(&mut b, 1, 1100, Some(5));
    assert_eq!(b.symbol_table::<MainSymbol>().unwrap().len(), 2 + SYMBOLS - 1, "S5 was there");
    assert_eq!(counts(&mut b), (1100, 0));
    // Without a table, the IDs of the feed's table as they are
    for (n, id) in trades(&mut c) {
        let k = n % (SYMBOLS + 1);
        assert_eq!(id, if k == SYMBOLS { SymbolId::UNDEFINED } else { SymbolId(k) }, "trade {n}");
    }

    // A subscriber that connects later gets the symbols too
    let mut d = engine(1, &subscribing(port, ", symbols: test.Stock"), |_| {});
    wait_for("the connection", || clients(&mut a) == 3 && connected(&mut d));
    TARGET.store(2200, Ordering::Release);
    wait_for("the trades", || trades(&mut d).len() == 1100 && trades(&mut b).len() == 2200);
    check_by_identity(&mut d, 1101, 2200, None);
    check_by_identity(&mut b, 1, 2200, Some(5));
    assert_eq!(d.symbol_table::<MainSymbol>().unwrap().len(), SYMBOLS);
}

/// A fake publisher: the frames that a test writes, to one subscriber
struct FakePublisher {
    listener: TcpListener,
    stream: Option<TcpStream>,
}

impl FakePublisher {
    fn new() -> Self {
        Self { listener: TcpListener::bind("127.0.0.1:0").unwrap(), stream: None }
    }

    fn port(&self) -> u16 {
        self.listener.local_addr().unwrap().port()
    }

    fn accept(&mut self) {
        self.stream = Some(self.listener.accept().unwrap().0);
    }

    fn send(&mut self, frames: &[u8]) {
        self.stream.as_mut().unwrap().write_all(frames).unwrap();
    }

    /// Waits until the subscriber closes the connection
    fn closed(&mut self) {
        let stream = self.stream.as_mut().unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        assert_eq!(stream.read(&mut [0; 16]).unwrap(), 0, "closed by the subscriber");
    }
}

/// The Symbol frame of `S{k}`, version 2, with its listings
fn symbol_frame(out: &mut Vec<u8>, index: u64, k: u64) {
    symbol_frame_filled(out, index, k, 0);
}

/// The same, with `filled` bytes of its struct set: the record has all of its fields all the same
fn symbol_frame_filled(out: &mut Vec<u8>, index: u64, k: u64, filled: u32) {
    let mut symbol = StockV2Sym::boxed(4);
    let StockV2Sym { h, currency, tick, .. } = stock(k);
    (symbol.h, symbol.currency, symbol.tick) = (h, currency, tick);
    for i in 0..k % 4 {
        symbol.array_mut(StockV2Sym::LISTINGS).push(Listing { venue: 10 * k + i }).unwrap();
    }
    wire::append_symbol(out, index, <Flex<StockV2Sym>>::INFO, symbol.raw().bytes(), filled);
}

fn trade(out: &mut Vec<u8>, n: u64, symbol: u64) {
    wire::append_message(out, n, 0, symbol, bytemuck::bytes_of(&TradeMsg { n }), 0);
}

#[test]
fn symbols_that_are_refused() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut fake = FakePublisher::new();
    // Only wrong data closes the connection, not a silence
    let config = subscribing(fake.port(), ", symbols: test.Stock, timeout: 60s")
        .replace("capacity: 20", "capacity: 3");
    let mut b = engine(1, &config, |_| {});
    fake.accept();
    let mut out = Vec::new();
    wire::append_hello(&mut out, 7, "fake", 0, None);
    wire::append_name(&mut out, 0, "Trades", TradeMsg::INFO);
    trade(&mut out, 1, 0); // before its Symbol frame
    symbol_frame(&mut out, 0, 0);
    trade(&mut out, 2, 0);
    // A record of the layout of the table, of another type
    let mut other = Vec::new();
    symbol_frame(&mut other, 1, 1);
    let at = size_of::<wire::Header>() + std::mem::offset_of!(wire::Symbol, type_id);
    other[at..at + 8].copy_from_slice(&VenueSym::INFO.id.0.to_ne_bytes());
    out.extend_from_slice(&other);
    trade(&mut out, 3, 1);
    let mut cut = Vec::new();
    symbol_frame(&mut cut, 2, 3);
    let size = size_of::<wire::Header>() + size_of::<wire::Symbol>() + <Flex<StockV2Sym>>::INFO.size as usize;
    cut.truncate(size); // its 3 listings are not in the record
    let at = size_of::<wire::Header>() + std::mem::offset_of!(wire::Symbol, size);
    cut[at..at + 4].copy_from_slice(&<Flex<StockV2Sym>>::INFO.size.to_ne_bytes());
    cut[..4].copy_from_slice(&(size as u32).to_ne_bytes());
    out.extend_from_slice(&cut);
    trade(&mut out, 4, 2);
    symbol_frame(&mut out, 3, 1);
    symbol_frame(&mut out, 4, 2);
    symbol_frame(&mut out, 5, 3); // the table is full
    trade(&mut out, 5, 3);
    trade(&mut out, 6, 5);
    trade(&mut out, 7, wire::NO_SYMBOL);
    fake.send(&out);
    wait_for("the trades", || counts(&mut b) == (3, 4));
    let table = b.symbol_table::<MainSymbol>().unwrap();
    let id = |name: &str| table.find(&MainSymbol::new(name).unwrap()).unwrap();
    assert_eq!(trades(&mut b), [(2, id("S0")), (5, id("S1")), (7, SymbolId::UNDEFINED)]);
    assert_eq!(table.len(), 3, "S0, S1, S2");

    // Another session: its indexes start again
    out.clear();
    wire::append_hello(&mut out, 8, "fake", 0, None);
    wire::append_name(&mut out, 0, "Trades", TradeMsg::INFO);
    trade(&mut out, 1, 0); // index 0 of the last session
    symbol_frame(&mut out, 0, 2);
    trade(&mut out, 2, 0);
    fake.send(&out);
    wait_for("the trades", || counts(&mut b) == (4, 5));
    assert_eq!(trades(&mut b)[3], (2, id("S2")));

    out.clear();
    symbol_frame(&mut out, 1 << 24, 0);
    fake.send(&out);
    fake.closed();
}

/// By the symbols `S0`... of a table: whether its type is filled, the currency and the tick; 0s for one not there
fn filled(engine: &mut Engine) -> Vec<(bool, u64, u64)> {
    let table = engine.symbol_table::<Flex<StockV2Sym>>().unwrap();
    (0..SYMBOLS)
        .map(|k| {
            table.find(&stock(k)).map_or((false, 0, 0), |id| {
                let symbol = table.at(id);
                (table.filled(id), symbol.currency, symbol.tick)
            })
        })
        .collect()
}

/// A symbol that the publisher's table fills after it was sent goes again with its next message, and the subscriber
/// fills it too. A subscriber that connects later gets it filled at once.
#[test]
fn symbols_filled_later() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    TARGET.store(0, Ordering::Release);
    let mut a = engine(2, &publishing().replace("type: Feed", "type: NameFeed"), |_| {});
    let port = a.with_node("out", |node: &TcpPublisher| node.port()).unwrap();
    let mut b = engine(2, &subscribing(port, ", symbols: test.Stock"), |_| {});
    wait_for("the connection", || clients(&mut a) == 1 && connected(&mut b));
    TARGET.store(SYMBOLS + 1, Ordering::Release);
    wait_for("the trades", || trades(&mut b).len() as u64 == SYMBOLS + 1);
    assert_eq!(filled(&mut b), vec![(false, 0, 0); SYMBOLS as usize], "their names only");

    let stocks = a.symbol_table::<Flex<StockV2Sym>>().unwrap();
    for k in [3, 7] {
        stocks.get_index(&stock(k)).unwrap();
    }
    TARGET.store(2 * (SYMBOLS + 1), Ordering::Release);
    wait_for("the trades", || trades(&mut b).len() as u64 == 2 * (SYMBOLS + 1));
    let expected: Vec<_> =
        (0..SYMBOLS).map(|k| if k == 3 || k == 7 { (true, 100 + k, k) } else { (false, 0, 0) }).collect();
    assert_eq!(filled(&mut b), expected);

    let mut d = engine(2, &subscribing(port, ", symbols: test.Stock"), |_| {});
    wait_for("the connection", || clients(&mut a) == 2 && connected(&mut d));
    TARGET.store(3 * (SYMBOLS + 1), Ordering::Release);
    wait_for("the trades", || trades(&mut d).len() as u64 == SYMBOLS + 1);
    assert_eq!(filled(&mut d), expected);
    assert_eq!(counts(&mut d), (SYMBOLS + 1, 0));
}

/// A Symbol frame fills what its `filled` says; one that comes again fills more only if it says more, once
#[test]
fn symbol_frames_fill_what_they_say() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut fake = FakePublisher::new();
    let mut b = engine(2, &subscribing(fake.port(), ", symbols: test.Stock, timeout: 60s"), |_| {});
    fake.accept();
    let main = MainSymbol::INFO.size;
    let mut out = Vec::new();
    wire::append_hello(&mut out, 7, "fake", 0, None);
    wire::append_name(&mut out, 0, "Trades", TradeMsg::INFO);
    symbol_frame_filled(&mut out, 0, 1, main); // S1, its name only
    symbol_frame_filled(&mut out, 1, 2, 0); // S2, whole, as older publishers send it
    trade(&mut out, 1, 0);
    fake.send(&out);
    wait_for("the trade", || trades(&mut b).len() == 1);
    assert_eq!(&filled(&mut b)[1..3], [(false, 0, 0), (true, 102, 2)]);
    assert_eq!(trades(&mut b)[0].1, b.symbol_table::<MainSymbol>().unwrap().find(&stock(1).h).unwrap());

    out.clear();
    symbol_frame_filled(&mut out, 0, 1, main); // the same again: nothing more
    let currency = (std::mem::offset_of!(StockV2Sym, currency) + 8) as u32;
    assert!(currency <= std::mem::offset_of!(StockV2Sym, tick) as u32);
    symbol_frame_filled(&mut out, 0, 1, currency); // up to the currency
    trade(&mut out, 2, 0);
    fake.send(&out);
    wait_for("the trade", || trades(&mut b).len() == 2);
    let table = b.symbol_table::<Flex<StockV2Sym>>().unwrap();
    let s1 = table.find(&stock(1)).unwrap();
    assert_eq!((table.filled(s1), table.at(s1).currency, table.at(s1).tick), (false, 101, 0));

    out.clear();
    symbol_frame_filled(&mut out, 0, 1, 0); // all of it
    trade(&mut out, 3, 0);
    fake.send(&out);
    wait_for("the trade", || trades(&mut b).len() == 3);
    assert_eq!(&filled(&mut b)[1..3], [(true, 101, 1), (true, 102, 2)]);
    assert_eq!(counts(&mut b), (3, 0));
}

#[test]
fn config_errors() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let node = |node_type: &str, params: &str| {
        format!(
            "symbols: [{{ type: test.Venue, capacity: 2 }}]\nnodes:\n  - {{ type: {node_type}, name: n, thread: t, \
             params: {{ {params} }} }}"
        )
    };
    let column = |config: &str, text: &str| config.lines().nth(2).unwrap().find(text).unwrap() + 1;
    let unknown = node("TcpPublisher", "listen: 'localhost:0', messages: [Trades], symbols: test.Nope");
    assert_eq!(
        config_error(&unknown),
        format!(
            "node n, new: a.yaml:3:{}: symbols: unknown symbol type test.Nope",
            column(&unknown, "test.Nope")
        )
    );
    let no_table = node("TcpSubscriber", "connect: 'localhost:9', messages: {}, symbols: test.Stock");
    assert_eq!(
        config_error(&no_table),
        format!(
            "node n, new: a.yaml:3:{}: symbols: symbol type test.Stock is not activated",
            column(&no_table, "test.Stock")
        )
    );
}
