//! Symbols between processes whose tables are of different levels of one hierarchy: the subscriber's table reads the
//! start of the struct that both types have, from the levels in the publisher's Hello. As `SymbolsOfAnotherLevel` of
//! the C++ nodenative's `Net_test.cpp`, over TCP and UDP.

use std::cell::{Cell, RefCell};
use std::io::Write;
use std::net::{TcpListener, TcpStream};
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use nodenative::config::parse_yaml;
use nodenative::net::{TcpPublisher, TcpSubscriber, UdpSubscriber, add_nodes, wire};
use nodenative::{
    Dim, Engine, Flex, MainSymbol, Node, NodeContext, NodeResult, Publisher, Record, RecordInfo, Registry,
    SymbolId, SymbolIdOf, element, message, symbol,
};

#[element]
struct Listing {
    venue: u64,
}

#[symbol("lv.Stock", version = 1, arrays(listings: Listing))]
struct StockSym {
    #[parent]
    h: MainSymbol,
    currency: u32,
    lot_size: u32,
}

/// A third level
#[symbol("lv.Option", version = 1, inherit_arrays)]
struct OptionSym {
    #[parent]
    h: StockSym,
    strike: i64,
}

/// Tells its symbols apart with more than the name
#[symbol("lv.Ticker", version = 1, own_identity)]
#[derive(PartialEq, Eq, Hash)]
struct TickerSym {
    #[parent]
    h: MainSymbol,
    exchange: u32,
    _pad0: u32,
}

#[message("lv.Trade", version = 1)]
struct TradeMsg {
    n: u64,
}

/// The tests share SYMBOLS, LOG, and ports
static SERIAL: Mutex<()> = Mutex::new(());
/// What every thread logs
static LOG: Mutex<Vec<u8>> = Mutex::new(Vec::new());
/// The feed publishes trade `n` for the `n`-th symbol, once each
static SYMBOLS: Mutex<Vec<SymbolId>> = Mutex::new(Vec::new());

/// Publishes a trade for each symbol of SYMBOLS
struct FeedNode {
    sent: Cell<usize>,
    trades: Publisher<TradeMsg, MainSymbol>,
}

impl Node for FeedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.poll(Self::poll);
        Ok(Self { sent: Cell::new(0), trades: ctx.publisher::<_, MainSymbol>("Trades", &[])? })
    }
}

impl FeedNode {
    fn poll(&self) -> bool {
        let n = self.sent.get();
        let Some(&symbol) = SYMBOLS.lock().unwrap().get(n) else { return false };
        self.trades.publish(SymbolIdOf::new(symbol), &TradeMsg { n: n as u64 + 1 }).unwrap();
        self.sent.set(n + 1);
        true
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

/// The errors logged since the last call
fn errors() -> Vec<String> {
    let log = std::mem::take(&mut *LOG.lock().unwrap());
    let log = String::from_utf8(log).unwrap();
    log.lines().filter(|line| line.starts_with("ERROR")).map(str::to_owned).collect()
}

fn engine(config: &str) -> Engine {
    let mut registry = Registry::new();
    registry.add_symbol::<Flex<OptionSym>>().unwrap().add_symbol::<TickerSym>().unwrap();
    registry.add_message::<TradeMsg>().unwrap();
    registry.add_node::<FeedNode>("Feed").unwrap().add_node::<RecorderNode>("Recorder").unwrap();
    add_nodes(&mut registry).unwrap();
    let mut engine = Engine::new(registry);
    engine.configure(&parse_yaml(config, "a.yaml").unwrap()).unwrap();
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

/// A publisher whose table has one type, and a subscriber whose table has another, connected
struct Link {
    tcp: bool,
    publisher: Engine,
    subscriber: Engine,
}

impl Link {
    fn new(tcp: bool, theirs: &str, ours: &str) -> Self {
        SYMBOLS.lock().unwrap().clear();
        let table = |table: &str| {
            let arrays = if table.starts_with("lv.Option") || table.starts_with("lv.Stock") {
                ", maxDims: [4]"
            } else {
                ""
            };
            format!("symbols: [{{ type: {table}, capacity: 16{arrays} }}]")
        };
        let publishing = |params: &str| {
            format!(
                "{}
nodes:
  - {{ type: Feed, name: feed, thread: feed }}
  - {{ type: {}Publisher, name: out, thread: out, params: {{ {params}, messages: [Trades], symbols: {theirs} }} }}
",
                table(theirs),
                if tcp { "Tcp" } else { "Udp" }
            )
        };
        let subscribing = |params: &str| {
            format!(
                "{}
nodes:
  - {{ type: {}Subscriber, name: in, thread: net, params: {{ {params}, messages: {{ Trades: lv.Trade }}, \
                 symbols: {ours} }} }}
  - {{ type: Recorder, name: recorder, thread: net }}
",
                table(ours),
                if tcp { "Tcp" } else { "Udp" }
            )
        };
        if tcp {
            let mut publisher = engine(&publishing("listen: '127.0.0.1:0'"));
            let port = publisher.with_node("out", |node: &TcpPublisher| node.port()).unwrap();
            let mut subscriber =
                engine(&subscribing(&format!("connect: '127.0.0.1:{port}', reconnect: 10ms")));
            wait_for("the connection", || {
                subscriber.with_node("in", |node: &TcpSubscriber| node.connected()).unwrap()
                    && publisher.with_node("out", |node: &TcpPublisher| node.clients()).unwrap() == 1
            });
            Self { tcp, publisher, subscriber }
        } else {
            // The subscriber first: the frames before the messages, not an announcement
            let mut subscriber = engine(&subscribing("address: '127.0.0.1:0'"));
            let port = subscriber.with_node("in", |node: &UdpSubscriber| node.port()).unwrap();
            let publisher = engine(&publishing(&format!("address: '127.0.0.1:{port}', announce: 1h")));
            Self { tcp, publisher, subscriber }
        }
    }

    /// Publishes a trade for each of `symbols` of the publisher's table, and waits until the subscriber has as many
    /// messages, published or dropped
    fn trade(&mut self, symbols: &[SymbolId]) {
        SYMBOLS.lock().unwrap().extend_from_slice(symbols);
        let all = SYMBOLS.lock().unwrap().len() as u64;
        wait_for("the trades", || self.counts().0 + self.counts().1 == all);
    }

    /// Messages the subscriber published, and dropped
    fn counts(&mut self) -> (u64, u64) {
        if self.tcp {
            self.subscriber.with_node("in", |node: &TcpSubscriber| (node.received(), node.dropped())).unwrap()
        } else {
            self.subscriber.with_node("in", |node: &UdpSubscriber| (node.received(), node.dropped())).unwrap()
        }
    }

    fn trades(&mut self) -> Vec<(u64, SymbolId)> {
        self.subscriber.with_node("recorder", |node: &RecorderNode| node.trades.borrow().clone()).unwrap()
    }
}

fn name(text: &str) -> MainSymbol {
    MainSymbol::new(text).unwrap()
}

/// AAPL, with listings at the venues 7 and 8
fn add_stock(engine: &Engine) -> SymbolId {
    let stock = StockSym { h: name("AAPL"), currency: 840, lot_size: 100, ..bytemuck::Zeroable::zeroed() };
    let table = engine.symbol_table::<Flex<StockSym>>().unwrap();
    table
        .get_index_with(&stock, |symbol| {
            for venue in [7, 8] {
                symbol.array_mut(StockSym::LISTINGS).push(Listing { venue }).unwrap();
            }
        })
        .unwrap()
}

/// The venues of a symbol of a table
fn venues(table: &nodenative::SymbolTable<Flex<StockSym>>, id: SymbolId) -> Vec<u64> {
    table.at(id).array(StockSym::LISTINGS).iter().map(|listing| listing.venue).collect()
}

/// A subscriber whose table is a parent of the publisher's reads the start of its symbols; one whose table is derived
/// from it fills the levels the publisher has, and the others stay to fill
#[test]
fn symbols_of_another_level() {
    let _serial = serial();
    for tcp in [true, false] {
        for detailed_publisher in [true, false] {
            let what = format!(
                "{}, {}",
                if tcp { "TCP" } else { "UDP" },
                if detailed_publisher { "options to stocks" } else { "stocks to options" }
            );
            let (theirs, ours) =
                if detailed_publisher { ("lv.Option", "lv.Stock") } else { ("lv.Stock", "lv.Option") };
            let mut link = Link::new(tcp, theirs, ours);
            let id = add_stock(&link.publisher);
            if detailed_publisher {
                let option = OptionSym {
                    h: StockSym {
                        h: name("AAPL"),
                        currency: 840,
                        lot_size: 100,
                        ..bytemuck::Zeroable::zeroed()
                    },
                    strike: 150,
                };
                let options = link.publisher.symbol_table::<Flex<OptionSym>>().unwrap();
                assert_eq!(options.get_index(&option), Ok(id), "{what}");
            }
            link.trade(&[id]);
            let stocks = link.subscriber.symbol_table::<Flex<StockSym>>().unwrap();
            let ours = stocks.find(&StockSym { h: name("AAPL"), ..bytemuck::Zeroable::zeroed() }).unwrap();
            assert_eq!(link.trades(), [(1, ours)], "{what}: the message has the symbol");
            assert!(stocks.filled(ours), "{what}");
            assert_eq!((stocks.at(ours).currency, stocks.at(ours).lot_size), (840, 100), "{what}");
            assert_eq!(venues(&stocks, ours), [7, 8], "{what}: the arrays of the stock");
            if !detailed_publisher {
                let options = link.subscriber.symbol_table::<Flex<OptionSym>>().unwrap();
                assert!(!options.filled(ours), "{what}: the publisher has no strike");
                assert_eq!(options.at(ours).strike, 0, "{what}");
                let option = OptionSym { h: **stocks.at(ours), strike: 155 }; // a node here fills it
                assert_eq!(options.get_index(&option), Ok(ours));
                assert_eq!(options.at(ours).strike, 155, "{what}");
            }
        }
    }
}

/// A table of names sends no descriptors of arrays: the stock here has its name, and its arrays stay empty
#[test]
fn names_to_a_table_with_arrays() {
    let _serial = serial();
    for tcp in [true, false] {
        let mut link = Link::new(tcp, "main", "lv.Stock");
        let id = link.publisher.symbol_table::<MainSymbol>().unwrap().get_index(&name("VOD")).unwrap();
        link.trade(&[id]);
        let stocks = link.subscriber.symbol_table::<Flex<StockSym>>().unwrap();
        let ours = stocks.find(&StockSym { h: name("VOD"), ..bytemuck::Zeroable::zeroed() }).unwrap();
        assert_eq!(link.trades(), [(1, ours)]);
        assert!(!stocks.filled(ours));
        assert!(venues(&stocks, ours).is_empty());
        let info = stocks.store().info();
        assert_eq!(info.dim(stocks.store().get(ours).unwrap().bytes(), 0).capacity, 4, "of the table");
    }
}

/// Tables that tell symbols apart with other types don't read each other's symbols: the messages with symbols are
/// dropped, those without go
#[test]
fn another_identity() {
    let _serial = serial();
    for tcp in [true, false] {
        let mut link = Link::new(tcp, "lv.Ticker", "lv.Stock");
        let ticker = TickerSym { h: name("AAPL"), exchange: 3, _pad0: 0 };
        let id = link.publisher.symbol_table::<TickerSym>().unwrap().get_index(&ticker).unwrap();
        link.trade(&[id, SymbolId(50)]); // the second, for an ID that is not in its table, has no symbol
        assert_eq!(link.counts(), (1, 1));
        assert_eq!(link.trades(), [(2, SymbolId::UNDEFINED)]);
        let kind = if tcp { "tcp" } else { "udp" };
        assert_eq!(
            errors(),
            [format!(
                "ERROR {kind} subscriber in: the symbols of publisher out have no type in common with table \
                 lv.Stock, or another identity: its messages with symbols are dropped"
            )]
        );
        assert_eq!(link.subscriber.symbol_table::<MainSymbol>().unwrap().len(), 0);
    }
}

/// A fake publisher: the frames that a test writes, to one subscriber
struct FakePublisher {
    stream: TcpStream,
    subscriber: Engine,
}

impl FakePublisher {
    /// With a TcpSubscriber whose table is of options
    fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let subscriber = engine(&format!(
            "
symbols: [{{ type: lv.Option, capacity: 16, maxDims: [4] }}]
nodes:
  - {{ type: TcpSubscriber, name: in, thread: net, params: {{ connect: '127.0.0.1:{port}', timeout: 60s, \
             messages: {{ Trades: lv.Trade }}, symbols: lv.Option }} }}
  - {{ type: Recorder, name: recorder, thread: net }}
"
        ));
        Self { stream: listener.accept().unwrap().0, subscriber }
    }

    /// Sends the frames, then waits until the subscriber has published and dropped so many messages
    fn send(&mut self, frames: &[u8], counts: (u64, u64)) {
        self.stream.write_all(frames).unwrap();
        wait_for("the trades", || {
            self.subscriber.with_node("in", |node: &TcpSubscriber| (node.received(), node.dropped())).unwrap()
                == counts
        });
    }

    /// Whether the subscriber's table has the symbol, and its currency there
    fn currency(&mut self, symbol: &str) -> Option<u32> {
        let stocks = self.subscriber.symbol_table::<Flex<StockSym>>().unwrap();
        stocks
            .find(&StockSym { h: name(symbol), ..bytemuck::Zeroable::zeroed() })
            .map(|id| stocks.at(id).currency)
    }
}

/// An option `symbol`, with currency 978, strike 150, and listings at venue 7 up to its capacity
fn option(symbol: &str, listings: u32) -> Box<Flex<OptionSym>> {
    let mut option = Flex::<OptionSym>::boxed(&[listings]);
    (option.h.h, option.h.currency, option.strike) = (name(symbol), 978, 150);
    for _ in 0..listings {
        option.array_mut(StockSym::LISTINGS).push(Listing { venue: 7 }).unwrap();
    }
    option
}

fn trade(out: &mut Vec<u8>, n: u64, symbol: u64) {
    wire::append_message(out, n, 0, symbol, bytemuck::bytes_of(&TradeMsg { n }), 0);
}

/// From an older publisher, the type of each Symbol frame alone: read when it is the type of the table or one of its
/// parents. From a newer one, the levels of its Hello, for the frames of that type; those of other types are of the
/// tables that `SymbolIdOf` fields name, none here.
#[test]
fn levels_of_the_hello_or_types_of_the_frames() {
    let _serial = serial();
    let mut fake = FakePublisher::new();
    let mut out = Vec::new();
    wire::append_hello(&mut out, 7, "older", 0, None);
    wire::append_name(&mut out, 0, "Trades", TradeMsg::INFO);
    // A stock: the type of a parent of the table
    let mut stock = StockSym::boxed(1);
    (stock.h, stock.currency) = (name("S0"), 840);
    wire::append_symbol(&mut out, 0, <Flex<StockSym>>::INFO, stock.raw().bytes(), 0);
    trade(&mut out, 1, 0);
    // A ticker: none of the levels of the table
    let ticker = TickerSym { h: name("S1"), exchange: 1, _pad0: 0 };
    wire::append_symbol(&mut out, 1, TickerSym::INFO, bytemuck::bytes_of(&ticker), 0);
    trade(&mut out, 2, 1);
    fake.send(&out, (1, 1));
    let refused = |index: u32, publisher: &str| {
        format!(
            "ERROR tcp subscriber in: symbol {index} of publisher {publisher}: of another type, version 1, that a \
             table lv.Option version 1 ({} bytes) doesn't read; its messages are dropped, and the next refused \
             symbols are not logged",
            <Flex<OptionSym>>::INFO.size
        )
    };
    assert_eq!(errors(), [refused(1, "older")]);
    assert_eq!((fake.currency("S0"), fake.currency("S1")), (Some(840), None));

    // A newer publisher of options
    let info = <Flex<OptionSym>>::INFO;
    out.clear();
    wire::append_hello(&mut out, 8, "options", 0, Some(info));
    wire::append_name(&mut out, 0, "Trades", TradeMsg::INFO);
    wire::append_symbol(&mut out, 0, info, option("S2", 1).raw().bytes(), 0);
    trade(&mut out, 1, 0);
    // A frame of the type of its Hello with a smaller struct, the stock's, and its empty array after it: the record
    // has no more, whatever the Hello said
    let stock_size = <Flex<StockSym>>::INFO.size;
    let mut short = option("S3", 0).raw().bytes()[..stock_size as usize].to_vec();
    let at = info.dims_offset as usize + std::mem::offset_of!(Dim, offset);
    short[at..at + 4].copy_from_slice(&stock_size.to_le_bytes());
    wire::append_symbol(&mut out, 1, &RecordInfo { size: stock_size, ..*info }, &short, 0);
    trade(&mut out, 2, 1);
    // A frame of another type than the Hello's, a ticker: not of the table of the messages' symbols
    wire::append_symbol(&mut out, 2, TickerSym::INFO, bytemuck::bytes_of(&ticker), 0);
    trade(&mut out, 3, 2);
    fake.send(&out, (3, 2));
    assert_eq!(errors(), Vec::<String>::new(), "not read: not refused");
    assert_eq!((fake.currency("S2"), fake.currency("S3"), fake.currency("S1")), (Some(978), Some(978), None));
    let options = fake.subscriber.symbol_table::<Flex<OptionSym>>().unwrap();
    let find = |symbol: &str| options.find(&**option(symbol, 0)).unwrap();
    let (s2, s3) = (find("S2"), find("S3"));
    assert_eq!((options.filled(s2), options.at(s2).strike), (true, 150));
    assert_eq!(options.at(s2).array(StockSym::LISTINGS).len(), 1);
    assert_eq!((options.filled(s3), options.at(s3).strike), (false, 0));
    assert_eq!(options.at(s3).array(StockSym::LISTINGS).len(), 0);

    // A publisher of tickers: its symbols are not read, the Hello says it once
    out.clear();
    wire::append_hello(&mut out, 9, "tickers", 0, Some(TickerSym::INFO));
    wire::append_name(&mut out, 0, "Trades", TradeMsg::INFO);
    wire::append_symbol(&mut out, 0, TickerSym::INFO, bytemuck::bytes_of(&ticker), 0);
    trade(&mut out, 1, 0);
    fake.send(&out, (3, 3));
    assert_eq!(
        errors(),
        [
            "ERROR tcp subscriber in: the symbols of publisher tickers have no type in common with table lv.Option, or \
          another identity: its messages with symbols are dropped"
        ],
        "once, at the Hello"
    );
}

/// The SymbolPublisher of a process sends its table over TCP, and a SymbolSubscriber of another adds its symbols to its
/// own table: messages of a symbol type, whose levels fill as they come, arrays included
#[test]
fn into_a_symbol_subscriber() {
    let _serial = serial();
    let table = "symbols: [{ type: lv.Option, capacity: 16, maxDims: [4] }]";
    let mut publisher = engine(&format!(
        "{table}
nodes:
  - {{ type: SymbolPublisher, name: changes, thread: symbols, params: {{ symbols: lv.Option, message: Options }} }}
  - {{ type: TcpPublisher, name: out, thread: out, params: {{ listen: '127.0.0.1:0', messages: [Options] }} }}
"
    ));
    let port = publisher.with_node("out", |node: &TcpPublisher| node.port()).unwrap();
    let mut subscriber = engine(&format!(
        "{table}
nodes:
  - {{ type: TcpSubscriber, name: in, thread: net, params: {{ connect: '127.0.0.1:{port}', reconnect: 10ms, \
         messages: {{ Options: {{ type: lv.Option, capacities: [4] }} }} }} }}
  - {{ type: SymbolSubscriber, name: options, params: {{ symbols: lv.Option, message: Options }} }}
"
    ));
    wait_for("the connection", || {
        subscriber.with_node("in", |node: &TcpSubscriber| node.connected()).unwrap()
            && publisher.with_node("out", |node: &TcpPublisher| node.clients()).unwrap() == 1
    });
    // A stock with its listings and a name, then the option's level of the stock
    let aapl = add_stock(&publisher);
    publisher.symbol_table::<MainSymbol>().unwrap().get_index(&name("VOD")).unwrap();
    let node = subscriber.symbol_subscriber("options").unwrap();
    wait_for("the stock and the name", || node.received() == 2);
    let options = publisher.symbol_table::<Flex<OptionSym>>().unwrap();
    let option = OptionSym { h: options.at(aapl).h, strike: 150 };
    assert_eq!(options.get_index(&option), Ok(aapl));
    wait_for("the option's level", || node.received() == 3);
    assert_eq!((node.dropped(), node.refused()), (0, 0));
    let ours = subscriber.symbol_table::<Flex<OptionSym>>().unwrap();
    let aapl =
        ours.find(&OptionSym { h: StockSym { h: name("AAPL"), ..bytemuck::Zeroable::zeroed() }, strike: 0 });
    let aapl = aapl.unwrap();
    let stock = &ours.at(aapl).h;
    assert_eq!((stock.currency, stock.lot_size, ours.at(aapl).strike), (840, 100, 150));
    let stocks = subscriber.symbol_table::<Flex<StockSym>>().unwrap();
    assert_eq!(venues(&stocks, aapl), [7, 8]);
    let vod =
        ours.find(&OptionSym { h: StockSym { h: name("VOD"), ..bytemuck::Zeroable::zeroed() }, strike: 0 });
    let filled = |id| ours.store().filled(id).unwrap() as usize;
    assert_eq!((filled(aapl), filled(vod.unwrap())), (size_of::<OptionSym>(), size_of::<MainSymbol>()));
}
