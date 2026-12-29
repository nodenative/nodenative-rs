//! SymbolIdOf fields with the tables of an engine: the cases of `SymbolIdOf_test.cpp` of the C++ nodenative

use nodenative::config::parse_yaml;
use nodenative::{
    Engine, MainSymbol, MsgPrinter, Node, NodeContext, NodeResult, Publisher, Record, Registry, SymbolId,
    SymbolIdOf, message, symbol,
};

#[symbol("ref.Stock", version = 1)]
struct RefStockSym {
    #[parent]
    h: MainSymbol,
    currency: u32,
    lot_size: u32,
}

#[symbol("ref.Option", version = 1)]
struct RefOptionSym {
    #[parent]
    h: MainSymbol,
    underlying: SymbolIdOf<RefStockSym>,
    strike: i64,
}

#[message("ref.Fill", version = 1)]
struct FillMsg {
    qty: u64,
    stock: SymbolIdOf<RefStockSym>,
    option: SymbolIdOf<RefOptionSym>,
    legs: [SymbolIdOf<RefStockSym>; 2],
}

/// Publishes Fills, for the printer
struct FillFeed {
    _fills: Publisher<FillMsg, RefStockSym>,
}

impl Node for FillFeed {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        Ok(Self { _fills: ctx.publisher::<_, RefStockSym>("Fills", &[])? })
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry.add_symbol::<RefStockSym>().unwrap().add_symbol::<RefOptionSym>().unwrap();
    registry.add_message::<FillMsg>().unwrap().add_node::<FillFeed>("FillFeed").unwrap();
    registry
}

fn stock(name: &str) -> RefStockSym {
    RefStockSym { h: MainSymbol::new(name).unwrap(), currency: 840, lot_size: 100 }
}

/// The table of a type, or the only one of a type derived from it, those added later too
#[test]
fn engine_tables() {
    let mut engine = Engine::new(registry());
    let tables = engine.symbol_tables();
    assert!(tables.find(RefStockSym::INFO).is_none());
    engine.add_symbol_table("ref.Stock", 4, &[], None).unwrap();
    let found = |info| tables.find(info).map(|store| store.info().name);
    assert_eq!(found(RefStockSym::INFO), Some("ref.Stock"), "added after");
    assert_eq!(found(MainSymbol::INFO), Some("ref.Stock"), "the only one derived from main");
    assert_eq!(found(RefOptionSym::INFO), None);
    engine.add_symbol_table("ref.Option", 4, &[], None).unwrap();
    assert_eq!(found(RefOptionSym::INFO), Some("ref.Option"));
    assert_eq!(found(MainSymbol::INFO), None, "both derive from main");
}

const TABLES: &str = "
tables:
  - name: stocks
    rows:
      - { name: AAPL, currency: 840, lot_size: 100 }
      - { name: MSFT, currency: 840, lot_size: 100 }
  - name: options
    rows:
      - { name: MSFT P300, underlying: MSFT, strike: 300 }
      - { name: AAPL C150, underlying: AAPL, strike: 150 }
      - { name: SPX C5000, strike: 5000 }
";

/// A table of reference data names the symbols of another by their text, in the order of the config
#[test]
fn symbols_of_tables() {
    let mut engine = Engine::new(registry());
    let config = format!(
        "{TABLES}symbols:
  - {{ type: ref.Stock, capacity: 8, table: stocks }}
  - {{ type: ref.Option, capacity: 8, table: options }}
"
    );
    engine.configure(&parse_yaml(&config, "test.yaml").unwrap()).unwrap();
    let options = engine.symbol_table::<RefOptionSym>().unwrap();
    let stocks = engine.symbol_table::<RefStockSym>().unwrap();
    assert_eq!(options.len(), 3);
    assert_eq!(options.at(SymbolId(0)).underlying.id, stocks.find(&stock("MSFT")).unwrap());
    assert_eq!(options.at(SymbolId(1)).underlying.id, stocks.find(&stock("AAPL")).unwrap());
    assert_eq!(options.at(SymbolId(2)).underlying, SymbolIdOf::default(), "a null cell");
    assert_eq!(options.at(SymbolId(2)).strike, 5000);

    let mut reversed = Engine::new(registry());
    let config = format!(
        "{TABLES}symbols:
  - {{ type: ref.Option, capacity: 8, table: options }}
  - {{ type: ref.Stock, capacity: 8, table: stocks }}
"
    );
    let error = reversed.configure(&parse_yaml(&config, "test.yaml").unwrap()).unwrap_err().to_string();
    let line = "  - { type: ref.Option, capacity: 8, table: options }";
    let row = config.lines().position(|known| known == line).unwrap() + 1;
    let at = format!("test.yaml:{row}:{}", line.find("options").unwrap() + 1);
    assert_eq!(
        error,
        format!(
            "{at}: table options, row 1, column underlying: MSFT is not the ID of a symbol ref.Stock, and there is no \
             table for its text"
        )
    );
}

/// The printer writes the text of the symbols of SymbolIdOf fields
#[test]
fn printer() {
    let mut engine = Engine::new(registry());
    let config = "
symbols: [{ type: ref.Stock, capacity: 8 }, { type: ref.Option, capacity: 8 }]
nodes:
  - { type: FillFeed, name: feed, thread: feed }
  - { type: MsgPrinter, name: printer, params: { messages: [Fills], symbols: ref.Stock } }
";
    engine.configure(&parse_yaml(config, "test.yaml").unwrap()).unwrap();
    let stocks = engine.symbol_table::<RefStockSym>().unwrap();
    let aapl = stocks.get_index(&stock("AAPL")).unwrap();
    let msft = stocks.get_index(&stock("MSFT")).unwrap();
    engine.start().unwrap();
    let fill = FillMsg {
        qty: 3,
        stock: SymbolIdOf::new(aapl),
        option: SymbolIdOf::default(),
        legs: [SymbolIdOf::default(); 2],
    };
    let format = move |printer: &MsgPrinter| printer.format("Fills", msft, fill.raw().bytes());
    assert_eq!(
        engine.with_node("printer", format).unwrap().unwrap(),
        r#"Fills MSFT: ref.Fill{qty: 3, stock: "AAPL", option: undefined, legs: [undefined, undefined]}"#
    );
    engine.stop().unwrap();
}
