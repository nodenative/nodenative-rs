//! SymbolIdOf: a field that names a symbol of a table. The cases of `SymbolIdOf_test.cpp` of the C++ nodenative.

extern crate nodenative_core as nodenative;

use std::sync::Arc;

use bytemuck::Zeroable;
use nodenative::table::{Cell, RowReader, Table, add_symbols, parse_json_rows};
use nodenative::text::{self, TextError};
use nodenative::{
    FieldType, MainSymbol, Record, SymbolId, SymbolIdOf, SymbolStore, SymbolTable, SymbolTables, message,
    symbol,
};

#[symbol("ref.Stock", version = 1)]
struct RefStockSym {
    #[parent]
    h: MainSymbol,
    currency: u32,
    lot_size: u32,
}

/// A second table of the same base, whose symbols name a stock
#[symbol("ref.Option", version = 1)]
struct RefOptionSym {
    #[parent]
    h: MainSymbol,
    underlying: SymbolIdOf<RefStockSym>,
    strike: i64,
}

/// A symbol that names its own table
#[symbol("ref.Node", version = 1)]
struct RefNodeSym {
    #[parent]
    h: MainSymbol,
    next: SymbolIdOf<RefNodeSym>,
}

#[message("ref.Fill", version = 1)]
struct FillMsg {
    qty: u64,
    stock: SymbolIdOf<RefStockSym>,
    option: SymbolIdOf<RefOptionSym>,
    legs: [SymbolIdOf<RefStockSym>; 2],
}

fn stock(name: &str) -> RefStockSym {
    RefStockSym { h: MainSymbol::new(name).unwrap(), currency: 840, lot_size: 100 }
}

/// Stocks AAPL and MSFT, and the option "AAPL C150" on AAPL
struct Tables {
    all: Vec<Arc<SymbolStore>>,
    options: SymbolTable<RefOptionSym>,
    aapl: SymbolId,
    msft: SymbolId,
    call: SymbolId,
}

impl Tables {
    fn new() -> Self {
        let stocks = SymbolTable::<RefStockSym>::new(store(RefStockSym::INFO)).unwrap();
        let options = SymbolTable::<RefOptionSym>::new(store(RefOptionSym::INFO)).unwrap();
        let aapl = stocks.get_index(&stock("AAPL")).unwrap();
        let msft = stocks.get_index(&stock("MSFT")).unwrap();
        let option = RefOptionSym {
            h: MainSymbol::new("AAPL C150").unwrap(),
            underlying: SymbolIdOf::new(aapl),
            strike: 150,
        };
        let call = options.get_index(&option).unwrap();
        Self { all: vec![stocks.store().clone(), options.store().clone()], options, aapl, msft, call }
    }

    fn tables(&self) -> Option<&dyn SymbolTables> {
        Some(&self.all)
    }
}

fn store(info: &'static nodenative::RecordInfo) -> Arc<SymbolStore> {
    Arc::new(SymbolStore::new(info, 8, &[]).unwrap())
}

#[test]
fn value() {
    type Ref = SymbolIdOf<RefStockSym>;
    assert_eq!(size_of::<Ref>(), 8);
    assert_eq!(Ref::default().id, SymbolId::UNDEFINED, "UNDEFINED by default");
    assert_eq!(Ref::zeroed().id, SymbolId(0), "the bytes as they are");
    let (zero, one) = (Ref::new(SymbolId(0)), Ref::new(SymbolId(1)));
    assert!(zero != Ref::default() && zero < one && one == Ref::new(SymbolId(1)), "the ID, compared");
    let fill =
        FillMsg { qty: 3, stock: Ref::new(SymbolId(2)), option: SymbolIdOf::default(), legs: [one; 2] };
    assert_eq!(fill.stock.id, SymbolId(2));
    assert_eq!(format!("{:?}", fill.stock), "SymbolIdOf(#2)");

    // From bytes it is their value, as the other fields; an older version without the field gives it its default
    let mut converted = FillMsg::zeroed();
    let older = std::mem::offset_of!(FillMsg, stock) as u32;
    FillMsg::INFO.convert_from(older, 1, bytemuck::bytes_of(&fill), bytemuck::bytes_of_mut(&mut converted));
    assert_eq!((converted.qty, converted.stock), (3, Ref::default()));
    assert_eq!((converted.option, converted.legs), (SymbolIdOf::default(), [Ref::default(); 2]));

    let field = &FillMsg::INFO.fields[1];
    assert_eq!((field.name, field.size, field.count), ("stock", 8, 1));
    assert!(matches!(field.ty, FieldType::SymbolIdOf(_)));
    assert_eq!(field.symbol().map(|info| info.name), Some("ref.Stock"));
    assert_eq!(FillMsg::INFO.fields[3].count, 2, "an array of them");
    assert_eq!(FillMsg::INFO.fields[1].ty, FillMsg::INFO.fields[3].ty, "of one type");
    assert_ne!(FillMsg::INFO.fields[1].ty, FillMsg::INFO.fields[2].ty, "of another type");
    assert_ne!(FillMsg::INFO.fields[0].ty, FillMsg::INFO.fields[1].ty);
    assert_eq!(FillMsg::INFO.fields[0].symbol().map(|info| info.name), None);
    assert_eq!(RefNodeSym::INFO.fields[1].symbol().map(|info| info.name), Some("ref.Node"), "its own table");
    assert_eq!(
        RefOptionSym::INFO.fields[1].symbol().map(|info| info.name),
        Some("ref.Stock"),
        "a symbol names one"
    );
}

/// Without tables a SymbolIdOf is its ID, with them the text of its symbol: both read back
#[test]
fn text() {
    let t = Tables::new();
    let info = FillMsg::INFO;
    let fill = FillMsg {
        qty: 3,
        stock: SymbolIdOf::new(t.msft),
        option: SymbolIdOf::new(t.call),
        legs: [SymbolIdOf::new(t.aapl), SymbolIdOf::default()],
    };
    let bytes = bytemuck::bytes_of(&fill);

    assert_eq!(fill.to_json(), r#"{"qty":3,"stock":1,"option":0,"legs":[0,null]}"#);
    assert_eq!(fill.pretty(), "ref.Fill{qty: 3, stock: 1, option: 0, legs: [0, undefined]}");
    assert_eq!(fill.to_csv(), "3,1,0,0,");
    assert_eq!(bytemuck::bytes_of(&FillMsg::from_json(&fill.to_json()).unwrap()), bytes);
    assert_eq!(bytemuck::bytes_of(&FillMsg::from_csv(&fill.to_csv()).unwrap()), bytes);

    let tables = t.tables();
    let json = text::to_json(info, bytes, tables);
    assert_eq!(json, r#"{"qty":3,"stock":"MSFT","option":"AAPL C150","legs":["AAPL",null]}"#);
    assert_eq!(
        text::pretty(info, bytes, tables),
        r#"ref.Fill{qty: 3, stock: "MSFT", option: "AAPL C150", legs: ["AAPL", undefined]}"#
    );
    let csv = text::to_csv(info, bytes, tables);
    assert_eq!(csv, "3,MSFT,AAPL C150,AAPL,");
    let mut back = FillMsg::zeroed();
    text::from_json(info, &json, bytemuck::bytes_of_mut(&mut back), tables).unwrap();
    assert_eq!(bytemuck::bytes_of(&back), bytes);
    back = FillMsg::zeroed();
    text::from_csv(info, &csv, bytemuck::bytes_of_mut(&mut back), tables).unwrap();
    assert_eq!(bytemuck::bytes_of(&back), bytes);
    let json = r#"{"stock":0,"option":null,"legs":[1]}"#;
    text::from_json(info, json, bytemuck::bytes_of_mut(&mut back), tables).unwrap();
    assert_eq!(back.stock.id, t.aapl, "an ID");
    assert_eq!(back.option, SymbolIdOf::default(), "null");
    assert_eq!(back.legs[0].id, t.msft);
    assert_eq!(back.legs[1], SymbolIdOf::default(), "missing: its default, as the other fields");

    // A symbol that names another
    let call = bytemuck::bytes_of(t.options.at(t.call));
    let json = text::to_json(RefOptionSym::INFO, call, tables);
    assert_eq!(json, r#"{"h":{"name":"AAPL C150"},"underlying":"AAPL","strike":150}"#);
    // An ID beyond its table: the ID
    let beyond = FillMsg { stock: SymbolIdOf::new(SymbolId(7)), ..fill };
    assert_eq!(text::to_csv(info, bytemuck::bytes_of(&beyond), tables), "3,7,AAPL C150,AAPL,");
    assert_eq!(text::to_json(info, bytemuck::bytes_of(&beyond), tables), json_with_stock("7"));
}

fn json_with_stock(stock: &str) -> String {
    format!(r#"{{"qty":3,"stock":{stock},"option":"AAPL C150","legs":["AAPL",null]}}"#)
}

/// A record read from JSON, or the error
fn json(text: &str, tables: Option<&dyn SymbolTables>) -> Result<FillMsg, String> {
    let mut fill = FillMsg::zeroed();
    let read = text::from_json(FillMsg::INFO, text, bytemuck::bytes_of_mut(&mut fill), tables);
    read.map(|()| fill).map_err(|e: TextError| e.to_string())
}

/// A record read from a line of CSV, or the error
fn csv(line: &str, tables: Option<&dyn SymbolTables>) -> Result<FillMsg, String> {
    let mut fill = FillMsg::zeroed();
    let read = text::from_csv(FillMsg::INFO, line, bytemuck::bytes_of_mut(&mut fill), tables);
    read.map(|()| fill).map_err(|e: TextError| e.to_string())
}

#[test]
fn text_errors() {
    let t = Tables::new();
    let error = |text: &str, tables| json(text, tables).map(|_| ()).unwrap_err();
    assert_eq!(
        error(r#"{"stock":"AAPL"}"#, None),
        "stock: AAPL is not the ID of a symbol ref.Stock, and there is no table for its text"
    );
    let tables = t.tables();
    assert_eq!(error(r#"{"stock":"IBM"}"#, tables), "stock: no symbol IBM in the table ref.Stock");
    assert_eq!(
        error(r#"{"stock":2}"#, tables),
        "stock: no symbol 2 in the table ref.Stock",
        "AAPL and MSFT only"
    );
    assert_eq!(
        error(r#"{"stock":true}"#, tables),
        "stock: a boolean is not a symbol: its text, its ID or null"
    );
    assert_eq!(
        error(r#"{"stock":""}"#, tables),
        r#"stock: the text "" is not a symbol: its text, its ID or null"#
    );
    assert_eq!(error(r#"{"stock":-1}"#, tables), "stock: -1 is not a symbol: its text, its ID or null");
    assert_eq!(error(r#"{"stock":1.5}"#, tables), "stock: 1.5 is not a symbol: its text, its ID or null");
    assert_eq!(
        error(r#"{"stock":[1]}"#, tables),
        "stock: an array is not a symbol: its text, its ID or null"
    );
    assert_eq!(error(r#"{"legs":["AAPL","IBM"]}"#, tables), "legs[1]: no symbol IBM in the table ref.Stock");
    assert_eq!(
        error(r#"{"stock":18446744073709551615}"#, tables),
        "stock: no symbol 18446744073709551615 in the table ref.Stock",
        "above i64::MAX too"
    );
    let undefined = json(r#"{"stock":18446744073709551615}"#, None).unwrap();
    assert_eq!(undefined.stock, SymbolIdOf::default(), "UNDEFINED as a number, without tables");
    assert_eq!(json(r#"{"stock":1}"#, tables).unwrap().stock.id, t.msft, "an ID in the table");

    let error = |line: &str, tables| csv(line, tables).map(|_| ()).unwrap_err();
    assert_eq!(error("1,IBM,,,", tables), "stock: no symbol IBM in the table ref.Stock");
    assert_eq!(
        error("1,18446744073709551615,,,", tables),
        "stock: no symbol 18446744073709551615 in the table ref.Stock"
    );
    let why = "stock: +5 is not the ID of a symbol ref.Stock, and there is no table for its text";
    assert_eq!(error("1,+5,,,", None), why);
    let undefined = csv("1,18446744073709551615,,,", None).unwrap();
    assert_eq!(undefined.stock, SymbolIdOf::default(), "UNDEFINED as a number, without tables");
    assert_eq!(undefined.option, SymbolIdOf::default(), "an empty cell");
    assert_eq!(csv("1,5,,,", None).unwrap().stock.id, SymbolId(5), "an ID, without tables");
}

/// A row whose column `stock` has the cell, read into a FillMsg: the stock, or the error
fn cell(cell: Cell<'_>, tables: Option<&dyn SymbolTables>) -> Result<SymbolId, String> {
    let mut table = Table::new("t");
    table.add_row();
    for column in ["qty", "stock", "option", "legs.0", "legs.1"] {
        let index =
            table.add_column(column, cell.column_type().unwrap_or(nodenative::table::ColumnType::String));
        if column == "stock" {
            table.set(0, index.unwrap(), cell).unwrap();
        }
    }
    let mut fill = FillMsg::zeroed();
    let reader = RowReader::new(&table, FillMsg::INFO).unwrap();
    reader.read(0, bytemuck::bytes_of_mut(&mut fill), tables).map_err(|e| e.to_string())?;
    assert_eq!(fill.option, SymbolIdOf::default(), "a null cell");
    Ok(fill.stock.id)
}

/// The cells of a table, of each type, as C++ `setField*`
#[test]
fn cells() {
    let t = Tables::new();
    let wrong =
        |value, why: &str| assert_eq!(cell(value, None), Err(format!("table t, row 1, column stock: {why}")));
    wrong(Cell::Int(-1), "-1 is not the ID of a symbol");
    wrong(Cell::Bool(true), "true is not the ID of a symbol");
    wrong(Cell::Float(1.5), "1.5 is not an integer");
    wrong(Cell::Float(-1.0), "-1 is not the ID of a symbol");
    wrong(Cell::Duration(0), "0s is not the ID of a symbol");
    wrong(Cell::Timestamp(0), "1970-01-01T00:00:00Z is not the ID of a symbol");
    wrong(Cell::Text("x"), "x is not the ID of a symbol ref.Stock, and there is no table for its text");
    assert_eq!(cell(Cell::Float(2.0), None), Ok(SymbolId(2)));
    assert_eq!(cell(Cell::Float(9_223_372_036_854_775_808.0), None), Ok(SymbolId(1 << 63)));
    assert_eq!(cell(Cell::Int(3), None), Ok(SymbolId(3)));
    assert_eq!(cell(Cell::UInt(u64::MAX), None), Ok(SymbolId::UNDEFINED));
    assert_eq!(cell(Cell::UInt(0), None), Ok(SymbolId(0)));
    assert_eq!(cell(Cell::Null, None), Ok(SymbolId::UNDEFINED), "null, as JSON");
    assert_eq!(cell(Cell::Text("7"), None), Ok(SymbolId(7)));
    // A number is an ID, not checked against the table, as in C++
    assert_eq!(cell(Cell::UInt(7), t.tables()), Ok(SymbolId(7)));
    assert_eq!(cell(Cell::Text("MSFT"), t.tables()), Ok(t.msft));
    assert_eq!(cell(Cell::Text(""), t.tables()), Ok(SymbolId::UNDEFINED));
}

/// The table of a type, or the only one of a type derived from it
#[test]
fn tables() {
    let t = Tables::new();
    let found = |info: &nodenative::RecordInfo| t.all.find(info).map(|store| store.info().name);
    assert_eq!(found(RefStockSym::INFO), Some("ref.Stock"));
    assert_eq!(found(RefOptionSym::INFO), Some("ref.Option"));
    assert_eq!(found(MainSymbol::INFO), None, "both derive from main");
    assert_eq!(found(RefNodeSym::INFO), None);

    let both = vec![store(RefStockSym::INFO), store(MainSymbol::INFO)];
    assert_eq!(both.find(MainSymbol::INFO).map(|store| store.info().name), Some("main"), "its own first");

    let one = vec![store(RefStockSym::INFO)];
    let ibm = SymbolTable::<RefStockSym>::new(one[0].clone()).unwrap().get_index(&stock("IBM")).unwrap();
    assert_eq!(one.find(MainSymbol::INFO).map(|store| store.info().name), Some("ref.Stock"));
    assert_eq!(one.find(RefOptionSym::INFO).map(|store| store.info().name), None);

    #[message("ref.Named", version = 1)]
    struct NamedMsg {
        name: SymbolIdOf<MainSymbol>,
        option: SymbolIdOf<RefOptionSym>,
    }
    let named = NamedMsg { name: SymbolIdOf::new(ibm), option: SymbolIdOf::new(SymbolId(1)) };
    assert_eq!(
        text::to_json(NamedMsg::INFO, bytemuck::bytes_of(&named), Some(&one)),
        r#"{"name":"IBM","option":1}"#,
        "a level of a table; a type without a table: its ID"
    );
}

/// A table of reference data names the symbols of another by their text, from a table added before
#[test]
fn symbols_of_tables() {
    let stocks = store(RefStockSym::INFO);
    let options = store(RefOptionSym::INFO);
    let rows = |json: &str, name: &str| parse_json_rows(name, json, "test").unwrap();
    let stock_rows =
        rows(r#"[{"name": "AAPL", "currency": 840, "lot_size": 100}, {"name": "MSFT"}]"#, "stocks");
    let option_rows = rows(
        r#"[{"name": "MSFT P300", "underlying": "MSFT", "strike": 300},
            {"name": "AAPL C150", "underlying": "AAPL", "strike": 150},
            {"name": "SPX C5000", "underlying": null, "strike": 5000}]"#,
        "options",
    );
    let reversed = add_symbols(&options, &option_rows, Some(&vec![options.clone()])).unwrap_err();
    assert_eq!(
        reversed.to_string(),
        "table options, row 1, column underlying: MSFT is not the ID of a symbol ref.Stock, and there is no table \
         for its text"
    );
    let all = vec![stocks.clone(), options.clone()];
    assert_eq!(add_symbols(&stocks, &stock_rows, Some(&all)), Ok(2));
    assert_eq!(add_symbols(&options, &option_rows, Some(&all)), Ok(3));
    let options = SymbolTable::<RefOptionSym>::new(options).unwrap();
    let stocks = SymbolTable::<RefStockSym>::new(stocks).unwrap();
    assert_eq!(options.at(SymbolId(0)).underlying.id, stocks.find(&stock("MSFT")).unwrap());
    assert_eq!(options.at(SymbolId(1)).underlying.id, stocks.find(&stock("AAPL")).unwrap());
    assert_eq!(options.at(SymbolId(2)).underlying, SymbolIdOf::default(), "a null cell");
    assert_eq!(options.at(SymbolId(2)).strike, 5000);
}
