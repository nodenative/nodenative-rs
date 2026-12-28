//! The symbol type that each publisher, subscriber and reader of a message names, checked at the start

use std::marker::PhantomData;

use nodenative::config::parse_yaml;
use nodenative::{
    Engine, LvcReader, MainSymbol, MsgSymbol, MsgSymbols, NoSymbol, Node, NodeContext, NodeResult, NodeRing,
    Publisher, Registry, message, symbol,
};

#[message("bool", version = 1)]
struct BoolMsg {
    value: u64,
}

#[symbol("ms.Stock", version = 1)]
struct StockSym {
    #[parent]
    h: MainSymbol,
    currency: u32,
    lot_size: u32,
}

#[symbol("ms.Stock", version = 2)]
struct StockV2Sym {
    #[parent]
    h: MainSymbol,
    currency: u32,
    lot_size: u32,
    tick_size: f64,
}

/// A third level
#[symbol("ms.Option", version = 1)]
struct OptionSym {
    #[parent]
    h: StockSym,
    strike: i64,
}

/// A sibling of StockSym
#[symbol("ms.Future", version = 1)]
struct FutureSym {
    #[parent]
    h: MainSymbol,
    expiry: u64,
}

/// Publishes Book about symbols of type S
struct BookFeed<S> {
    _book: Publisher<BoolMsg, S>,
    symbols: PhantomData<S>,
}

impl<S: MsgSymbol + 'static> Node for BookFeed<S> {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let book = ctx.publisher::<_, S>(&ctx.publish_name("book", Some("Book"))?, &[])?;
        Ok(Self { _book: book, symbols: PhantomData })
    }
}

/// Subscribes to Book with symbols of type S
struct BookWatch<S>(PhantomData<S>);

impl<S: MsgSymbol + 'static> Node for BookWatch<S> {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe::<_, S>(&ctx.subscribe_name("book", "Book")?, Self::on_book)?;
        Ok(Self(PhantomData))
    }
}

impl<S: MsgSymbol> BookWatch<S> {
    fn on_book(&self, _: S::Id, _: &BoolMsg) {}
}

/// Takes Book from a ring of its own, with symbols of type S
struct RingReader<S> {
    _ring: NodeRing,
    symbols: PhantomData<S>,
}

impl<S: MsgSymbol + 'static> Node for RingReader<S> {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let ring = ctx.ring(&parse_yaml("[Book]", "ring.yaml")?, 8, MsgSymbols::of::<S>())?;
        Ok(Self { _ring: ring, symbols: PhantomData })
    }
}

/// Reads Book from an LVC node, with symbols of type S
struct LvcWatch<S> {
    _book: LvcReader<BoolMsg>,
    symbols: PhantomData<S>,
}

impl<S: MsgSymbol + 'static> Node for LvcWatch<S> {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        Ok(Self { _book: ctx.lvc::<_, S>("Book"), symbols: PhantomData })
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry.add_symbol::<StockSym>().unwrap().add_symbol::<StockV2Sym>().unwrap();
    registry.add_symbol::<OptionSym>().unwrap().add_symbol::<FutureSym>().unwrap();
    registry.add_message::<BoolMsg>().unwrap();
    registry.add_node::<BookFeed<StockSym>>("FeedStock").unwrap();
    registry.add_node::<BookFeed<FutureSym>>("FeedFuture").unwrap();
    registry.add_node::<BookFeed<MainSymbol>>("FeedMain").unwrap();
    registry.add_node::<BookFeed<NoSymbol>>("FeedNone").unwrap();
    registry.add_node::<BookWatch<StockSym>>("WatchStock").unwrap();
    registry.add_node::<BookWatch<StockV2Sym>>("WatchStockV2").unwrap();
    registry.add_node::<BookWatch<OptionSym>>("WatchOption").unwrap();
    registry.add_node::<BookWatch<FutureSym>>("WatchFuture").unwrap();
    registry.add_node::<BookWatch<MainSymbol>>("WatchMain").unwrap();
    registry.add_node::<BookWatch<NoSymbol>>("WatchNone").unwrap();
    registry.add_node::<RingReader<StockSym>>("RingStock").unwrap();
    registry.add_node::<RingReader<FutureSym>>("RingFuture").unwrap();
    registry.add_node::<LvcWatch<FutureSym>>("LvcFuture").unwrap();
    registry
}

/// Configures an engine with a YAML config and starts it: the error, or "no error"
fn start_error(config: &str) -> String {
    let mut engine = Engine::new(registry());
    if let Err(e) = engine.configure(&parse_yaml(config, "a.yaml").unwrap()) {
        return format!("config: {e}");
    }
    match engine.start() {
        Ok(()) => "no error".into(),
        Err(e) => e.to_string(),
    }
}

const HEADER: &str = "the publishers, subscribers and readers of these messages name symbols that don't fit together, \
                      one table (any of its levels and versions) or NoSymbol:";

#[test]
fn levels_and_versions_fit() {
    assert_eq!(
        start_error(
            "symbols: [{ type: ms.Option, capacity: 4 }]
nodes:
  - { name: feed, type: FeedStock }
  - { name: main, type: WatchMain }
  - { name: v2, type: WatchStockV2 }
  - { name: option, type: WatchOption }"
        ),
        "no error",
        "the table of the most derived type, Option: its levels Stock and Main, any version"
    );
    assert_eq!(
        start_error("nodes:\n  - { name: feed, type: FeedNone }\n  - { name: watch, type: WatchNone }"),
        "no error",
        "about no symbol, without tables"
    );
}

#[test]
fn conflicts() {
    assert_eq!(
        start_error(
            "symbols: [{ type: ms.Stock, capacity: 4 }, { type: ms.Future, capacity: 4 }]
nodes:
  - { name: feed, type: FeedStock }
  - { name: a, type: WatchFuture }
  - { name: b, type: WatchStock }
  - { name: c, type: WatchMain }"
        ),
        format!(
            "{HEADER}\n  Book: ms.Stock for publisher feed, subscriber b; ms.Future for subscriber a; main for subscriber c"
        ),
        "Future is not a level of Stock"
    );
    assert_eq!(
        start_error(
            "symbols: [{ type: ms.Stock, capacity: 4 }]
nodes:
  - { name: feed, type: FeedNone }
  - { name: watch, type: WatchStock }"
        ),
        format!("{HEADER}\n  Book: none for publisher feed; ms.Stock for subscriber watch")
    );
    assert_eq!(
        start_error("nodes:\n  - { name: feed, type: FeedStock }\n  - { name: watch, type: WatchMain }"),
        format!("{HEADER}\n  Book: symbol type ms.Stock is not activated")
    );
    assert_eq!(
        start_error(
            "symbols: [{ type: ms.Stock, capacity: 4 }, { type: ms.Future, capacity: 4 }]
nodes:
  - { name: feed, type: FeedMain }
  - { name: watch, type: WatchMain }"
        ),
        format!(
            "{HEADER}\n  Book: symbol type main is the parent of two tables, ms.Stock and ms.Future: use their types"
        )
    );
    assert_eq!(
        start_error(
            "symbols: [{ type: main, capacity: 4 }, { type: ms.Stock, capacity: 4 }]
nodes:
  - { name: feed, type: FeedStock }
  - { name: watch, type: WatchMain }"
        ),
        format!("{HEADER}\n  Book: the table ms.Stock; main for subscriber watch"),
        "main has a table of its own"
    );
}

#[test]
fn every_name_in_one_error() {
    assert_eq!(
        start_error(
            "symbols: [{ type: ms.Stock, capacity: 4 }, { type: ms.Future, capacity: 4 }]
nodes:
  - { name: feed, type: FeedStock }
  - { name: watch, type: WatchFuture }
  - { name: status, type: FeedNone, publish: { book: Status } }
  - { name: statusWatch, type: WatchStock, subscribe: { book: Status } }"
        ),
        format!(
            "{HEADER}\n  Book: ms.Stock for publisher feed; ms.Future for subscriber watch\n  Status: none for publisher \
             status; ms.Stock for subscriber statusWatch"
        )
    );
}

/// Publishers and subscribers of all threads name their symbols, and the readers of rings and LVCs
#[test]
fn threads_and_readers() {
    let tables = "symbols: [{ type: ms.Stock, capacity: 4 }, { type: ms.Future, capacity: 4 }]\n";
    let threads = "  - { name: bus, type: Disruptor, params: { capacity: 8, messages: [Book] } }
  - { name: feed, type: FeedStock, thread: a }\n";
    assert_eq!(
        start_error(&format!("{tables}nodes:\n{threads}  - {{ name: watch, type: WatchStock }}")),
        "no error"
    );
    assert_eq!(
        start_error(&format!("{tables}nodes:\n{threads}  - {{ name: watch, type: WatchFuture }}")),
        format!("{HEADER}\n  Book: ms.Stock for publisher feed; ms.Future for subscriber watch"),
        "the publisher of another thread"
    );
    assert_eq!(
        start_error(&format!(
            "{tables}nodes:
  - {{ name: bus, type: Disruptor, params: {{ capacity: 8, messages: [Book] }} }}
  - {{ name: feed, type: FeedStock }}
  - {{ name: watch, type: WatchFuture, thread: b }}"
        )),
        format!("{HEADER}\n  Book: ms.Stock for publisher feed; ms.Future for subscriber watch"),
        "the subscriber of another thread"
    );
    assert_eq!(
        start_error(&format!(
            "{tables}nodes:\n  - {{ name: feed, type: FeedStock }}\n  - {{ name: r, type: RingStock, thread: t }}"
        )),
        "no error"
    );
    assert_eq!(
        start_error(&format!(
            "{tables}nodes:\n  - {{ name: feed, type: FeedStock }}\n  - {{ name: r, type: RingFuture, thread: t }}"
        )),
        format!("{HEADER}\n  Book: ms.Stock for publisher feed; ms.Future for subscriber r")
    );
    assert_eq!(
        start_error(&format!(
            "{tables}nodes:
  - {{ name: lvc, type: LVC, params: {{ symbols: ms.Stock, messages: [Book] }} }}
  - {{ name: feed, type: FeedStock }}
  - {{ name: reader, type: LvcFuture }}"
        )),
        format!(
            "{HEADER}\n  Book: ms.Stock for publisher feed; ms.Stock or none for subscriber lvc; ms.Future for reader \
             reader"
        )
    );

    // A reader of code outside the nodes
    let mut engine = Engine::new(registry());
    let config = format!(
        "{tables}nodes:
  - {{ name: lvc, type: LVC, params: {{ symbols: ms.Stock, messages: [Book] }} }}
  - {{ name: feed, type: FeedStock }}"
    );
    engine.configure(&parse_yaml(&config, "a.yaml").unwrap()).unwrap();
    let _reader = engine.lvc_reader::<BoolMsg, FutureSym>("Book").unwrap();
    assert_eq!(
        engine.start().unwrap_err().to_string(),
        format!(
            "{HEADER}\n  Book: ms.Stock for publisher feed; ms.Stock or none for subscriber lvc; ms.Future for reader \
             engine"
        ),
    );
}

#[test]
fn messages_of_the_config() {
    let tables = "symbols: [{ type: ms.Stock, capacity: 4 }, { type: ms.Future, capacity: 4 }]\n";
    assert_eq!(
        start_error(&format!(
            "{tables}messages: [{{ name: Book, type: bool, symbols: ms.Future }}]\nnodes:\n  - {{ name: feed, type: \
             FeedStock }}"
        )),
        format!("{HEADER}\n  Book: ms.Stock for publisher feed; ms.Future for the config")
    );
    assert_eq!(
        start_error(
            "messages: [{ name: Book, type: bool, symbols: none }]\nnodes:\n  - { name: feed, type: FeedNone }"
        ),
        "no error"
    );
    assert_eq!(
        start_error(
            "messages: [{ name: Book, type: bool, symbols: none }]\nnodes:\n  - { name: feed, type: FeedMain }"
        ),
        format!("{HEADER}\n  Book: main for publisher feed; none for the config")
    );
    let config = "messages: [{ name: Book, type: bool, symbols: ms.Nope }]";
    assert_eq!(
        start_error(config),
        format!("config: a.yaml:1:{}: unknown symbol type ms.Nope", config.find("ms.Nope").unwrap() + 1)
    );
}

/// A node with the symbols of a table takes the names about no symbol too, and refuses another table
#[test]
fn carriers_of_the_config() {
    let tables = "symbols: [{ type: main, capacity: 4 }, { type: ms.Future, capacity: 4 }]\n";
    assert_eq!(
        start_error(&format!(
            "{tables}nodes:
  - {{ name: printer, type: MsgPrinter, thread: p, params: {{ symbols: main, messages: [Book, Status] }} }}
  - {{ name: feed, type: FeedMain }}
  - {{ name: status, type: FeedNone, publish: {{ book: Status }} }}
  - {{ name: watch, type: WatchNone, subscribe: {{ book: Status }} }}"
        )),
        "no error"
    );
    assert_eq!(
        start_error(&format!(
            "{tables}nodes:
  - {{ name: lvc, type: LVC, params: {{ symbols: main, messages: [Book] }} }}
  - {{ name: feed, type: FeedFuture }}"
        )),
        format!("{HEADER}\n  Book: the table ms.Future; main for subscriber lvc")
    );
    assert_eq!(
        start_error(&format!(
            "{tables}nodes:
  - {{ name: printer, type: MsgPrinter, thread: p, params: {{ messages: [Book], symbols: main }} }}
  - {{ name: feed, type: FeedFuture }}"
        )),
        format!("{HEADER}\n  Book: the table ms.Future; main for subscriber printer")
    );
    assert_eq!(
        start_error(&format!(
            "{tables}nodes:
  - {{ name: printer, type: MsgPrinter, thread: p, params: {{ messages: [Book] }} }}
  - {{ name: feed, type: FeedFuture }}"
        )),
        "no error",
        "without symbols: any"
    );
    assert_eq!(
        start_error(&format!(
            "{tables}nodes:
  - {{ name: prices, type: ConflatedDisruptor, params: {{ symbols: main, messages: [Book] }} }}
  - {{ name: feed, type: FeedFuture, thread: a }}
  - {{ name: watch, type: WatchFuture }}"
        )),
        format!("{HEADER}\n  Book: the table ms.Future; main for subscriber prices"),
        "a Disruptor node with symbols"
    );
}
