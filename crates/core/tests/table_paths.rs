//! Paths in a record: through its arrays and the symbols that its `SymbolIdOf` fields name, into the columns of a
//! table. The cases `Paths` of `RecordSchema_test.cpp` of the C++ nodenative, with its records of `PathRecords.hpp`.

extern crate nodenative_core as nodenative;

use std::sync::Arc;

use bytemuck::Zeroable;
use nodenative::table::{ColumnType, FieldPath, RecordSchema, SchemaRow, Table, TableError};
use nodenative::{
    Flex, MainSymbol, Record, SymbolId, SymbolIdOf, SymbolStore, SymbolTable, SymbolTables, element, message,
    symbol,
};

#[symbol("pathtest.Stock", version = 1)]
struct StockSym {
    #[parent]
    h: MainSymbol,
    lot_size: u32,
    #[text]
    venue: [u8; 4],
}

#[element]
struct Limit {
    qty: i64,
    #[text]
    book: [u8; 8],
    stock: SymbolIdOf<StockSym>,
    prices: [i32; 2],
}

/// A name first, its limits later; its arrays are written after it
#[symbol("pathtest.Flow", version = 1, arrays(limits: Limit))]
struct FlowSym {
    #[parent]
    h: MainSymbol,
    max_qty: i64,
    stock: SymbolIdOf<StockSym>,
}

#[element]
struct Leg {
    stock: SymbolIdOf<StockSym>,
    qty: i64,
    #[text]
    tag: [u8; 8],
}

#[message("pathtest.Order", version = 1, arrays(legs: Leg))]
struct OrderMsg {
    id: u64,
    flow: SymbolIdOf<Flex<FlowSym>>,
    stocks: [SymbolIdOf<StockSym>; 2],
    levels: [i32; 3],
    #[text]
    note: [u8; 12],
}

const UNDEFINED: SymbolId = SymbolId::UNDEFINED;

fn name(text: &str) -> MainSymbol {
    MainSymbol::new(text).unwrap()
}

fn text<const N: usize>(text: &str) -> [u8; N] {
    let mut bytes = [0; N];
    bytes[..text.len()].copy_from_slice(text.as_bytes());
    bytes
}

/// An order whose paths lead through its arrays and the symbols it names
struct Paths {
    stocks: Arc<SymbolStore>,
    flows: Arc<SymbolStore>,
    f2: SymbolId,
    order: Box<Flex<OrderMsg>>,
}

fn paths() -> Paths {
    let stocks = Arc::new(SymbolStore::new(StockSym::INFO, 8, &[]).unwrap());
    let flows = Arc::new(SymbolStore::new(<Flex<FlowSym>>::INFO, 8, &[4]).unwrap());
    let stock_table = SymbolTable::<StockSym>::new(stocks.clone()).unwrap();
    let aapl = stock_table.get_index(&StockSym { h: name("AAPL"), lot_size: 100, venue: *b"XNAS" }).unwrap();
    let msft = stock_table.get_index(&StockSym { h: name("MSFT"), lot_size: 10, venue: *b"BATS" }).unwrap();
    let flow_table = SymbolTable::<Flex<FlowSym>>::new(flows.clone()).unwrap();
    let key = FlowSym { h: name("F1"), max_qty: 500, stock: SymbolIdOf::new(msft), ..Zeroable::zeroed() };
    let f1 = flow_table.get_index_with(&key, |flow| {
        let mut limits = flow.array_mut(FlowSym::LIMITS);
        let stock = SymbolIdOf::new(aapl);
        limits.push(Limit { qty: 7, book: text("a\"b"), stock, prices: [1, 2] }).unwrap();
        let stock = SymbolIdOf::new(UNDEFINED);
        limits.push(Limit { qty: 8, book: text("c\\d"), stock, prices: [3, 4] }).unwrap();
    });
    let f1 = f1.unwrap();
    // Its name only
    let f2 = SymbolTable::<MainSymbol>::new(flows.clone()).unwrap().get_index(&name("F2")).unwrap();
    let mut order = OrderMsg::boxed(4);
    order.id = 9;
    order.flow = SymbolIdOf::new(f1);
    order.stocks = [SymbolIdOf::new(aapl), SymbolIdOf::new(UNDEFINED)];
    order.levels = [1, 2, 3];
    order.note = text("n,1");
    let mut legs = order.array_mut(OrderMsg::LEGS);
    legs.push(Leg { stock: SymbolIdOf::new(msft), qty: 20, tag: text("x") }).unwrap();
    legs.push(Leg { stock: SymbolIdOf::new(UNDEFINED), qty: 30, tag: text("y z") }).unwrap();
    Paths { stocks, flows, f2, order }
}

/// The text of a cell, `null` for null
fn cell(table: &Table, row: usize, column: &str) -> String {
    let Some(c) = table.find(column) else { return format!("no column {column}") };
    if table.is_null(row, c) { "null".into() } else { table.to_text(row, c) }
}

fn error_in(path: &str, tables: &dyn SymbolTables) -> String {
    match FieldPath::new(<Flex<OrderMsg>>::INFO, path, tables) {
        Ok(_) => "no error".into(),
        Err(error) => error.to_string(),
    }
}

impl Paths {
    fn tables(&self) -> Vec<Arc<SymbolStore>> {
        vec![self.stocks.clone(), self.flows.clone()]
    }

    fn schema(&self, columns: &[(&str, &str)], symbol: Option<&str>) -> RecordSchema {
        RecordSchema::new(<Flex<OrderMsg>>::INFO, columns, &self.tables(), "message Order", symbol).unwrap()
    }

    /// The cell of a path in a row of the order, in its column c, from the first `size` bytes of the order
    fn value_in(&self, path: &str, size: usize) -> String {
        let schema = self.schema(&[(path, "c")], None);
        let mut table = schema.table("t");
        schema.append(&mut table, &[SchemaRow { symbol: None, record: &self.order.raw().bytes()[..size] }]);
        cell(&table, 0, "c")
    }

    fn value(&self, path: &str) -> String {
        self.value_in(path, self.order.raw().bytes().len())
    }

    fn type_of(&self, path: &str) -> String {
        let schema = self.schema(&[(path, "c")], None);
        let column = schema.columns().iter().find(|column| column.name() == "c");
        column.map_or("no column".into(), |column| column.column_type().to_string())
    }

    fn error(&self, path: &str) -> String {
        error_in(path, &self.tables())
    }
}

/// Fields and the elements of fixed arrays: null past their end. A path that names a field, levels[1], renames it.
#[test]
fn fields() {
    let p = paths();
    assert_eq!(p.value("id"), "9");
    assert_eq!(p.value("note"), "n,1");
    assert_eq!(p.value("levels[1]"), "2");
    assert_eq!(p.value("levels.1"), "2", "as the column of a CSV");
    assert_eq!(p.value("levels[3]"), "null", "past the array");
    assert_eq!(p.value("levels[]"), "[1,2,3]", "a JSON array");
    assert_eq!(p.type_of("id"), "uint");
    assert_eq!(p.type_of("note"), "string");
    assert_eq!(p.type_of("levels[2]"), "int");
    assert_eq!(p.type_of("levels[]"), "string");
    assert_eq!(p.type_of("levels[7]"), "int");
}

/// A SymbolIdOf at the end is the name of its symbol; through it, the fields of the symbol, also those of its parent
#[test]
fn symbols() {
    let p = paths();
    assert_eq!(p.value("flow"), "F1");
    assert_eq!(p.type_of("flow"), "string");
    assert_eq!(p.value("flow.max_qty"), "500");
    assert_eq!(p.value("flow.name"), "F1", "a field of h");
    assert_eq!(p.value("flow.h.name"), "F1");
    assert_eq!(p.value("flow.stock"), "MSFT");
    assert_eq!(p.value("flow.stock.lot_size"), "10", "a chain");
    assert_eq!(p.value("flow.stock.venue"), "BATS");
    assert_eq!(p.value("stocks[0]"), "AAPL");
    assert_eq!(p.value("stocks.0.lot_size"), "100");
    assert_eq!(p.value("stocks[1]"), "null", "SymbolId::UNDEFINED");
    assert_eq!(p.value("stocks[1].lot_size"), "null");
    assert_eq!(p.value("stocks[2].lot_size"), "null", "past the array");
    assert_eq!(p.value("stocks[]"), r#"["AAPL",null]"#);
    assert_eq!(p.value("stocks[].lot_size"), "[100,null]");
    assert_eq!(p.type_of("stocks[].lot_size"), "string");
    assert_eq!(p.type_of("flow.stock.lot_size"), "uint");
}

/// The fields of a level that the symbol doesn't have filled yet are null, until a key fills them; the name is there
/// from the start
#[test]
fn level_not_filled() {
    let mut p = paths();
    p.order.flow = SymbolIdOf::new(p.f2);
    assert_eq!(p.value("flow"), "F2");
    assert_eq!(p.value("flow.name"), "F2");
    assert_eq!(p.value("flow.max_qty"), "null");
    assert_eq!(p.value("flow.stock"), "null");
    assert_eq!(p.value("flow.stock.lot_size"), "null");
    assert_eq!(p.value("flow.limits[0].qty"), "null", "no element");
    assert_eq!(p.value("flow.limits[].qty"), "[]");
    // Filled now: the version of the fill
    let flows = SymbolTable::<Flex<FlowSym>>::new(p.flows.clone()).unwrap();
    let key = FlowSym { h: name("F2"), max_qty: 50, stock: SymbolIdOf::new(UNDEFINED), ..Zeroable::zeroed() };
    assert_eq!(flows.get_index(&key), Ok(p.f2));
    assert_eq!(p.value("flow.max_qty"), "50");
    assert_eq!(p.value("flow.stock"), "null", "filled, with no symbol");
    // A field right after the level that is filled
    let ibm = SymbolTable::<MainSymbol>::new(p.stocks.clone()).unwrap().get_index(&name("IBM")).unwrap();
    p.order.stocks[1] = SymbolIdOf::new(ibm);
    assert_eq!(p.value("stocks[1]"), "IBM");
    assert_eq!(p.value("stocks[1].lot_size"), "null");

    p.order.flow = SymbolIdOf::new(UNDEFINED);
    assert_eq!(p.value("flow"), "null");
    assert_eq!(p.value("flow.name"), "null");
    assert_eq!(p.value("flow.limits[].qty"), "null", "a null before the array: no array");
    p.order.flow = SymbolIdOf::new(SymbolId(8));
    assert_eq!(p.value("flow"), "null", "an ID past the table");
    assert_eq!(p.value("flow.max_qty"), "null");
    p.order.flow = SymbolIdOf::new(SymbolId(p.flows.len())); // the next one
    assert_eq!(p.value("flow"), "null");
    assert_eq!(p.value("flow.limits[].qty"), "null", "reads no field of the symbol");
}

/// The arrays of a vector message and of a vector symbol: null past the elements they have
#[test]
fn arrays() {
    let p = paths();
    assert_eq!(p.value("legs[0].qty"), "20");
    assert_eq!(p.value("legs[1].tag"), "y z");
    assert_eq!(p.value("legs[2].qty"), "null", "two elements");
    assert_eq!(p.value("legs[0].stock"), "MSFT");
    assert_eq!(p.value("legs[0].stock.venue"), "BATS");
    assert_eq!(p.value("legs[1].stock.venue"), "null");
    assert_eq!(p.value("legs[].qty"), "[20,30]");
    assert_eq!(p.value("legs[].tag"), r#"["x","y z"]"#);
    assert_eq!(p.value("legs[].stock.lot_size"), "[10,null]");
    assert_eq!(p.value("flow.limits[0].qty"), "7");
    assert_eq!(p.value("flow.limits[1].prices[1]"), "4");
    assert_eq!(p.value("flow.limits[1].prices[2]"), "null");
    assert_eq!(p.value("flow.limits[2].qty"), "null");
    assert_eq!(p.value("flow.limits[].qty"), "[7,8]");
    assert_eq!(p.value("flow.limits[0].prices[]"), "[1,2]");
    assert_eq!(p.value("flow.limits[].stock"), r#"["AAPL",null]"#);
    assert_eq!(p.value("flow.limits[].stock.lot_size"), "[100,null]");
    assert_eq!(p.value("flow.limits[].book"), r#"["a\"b","c\\d"]"#);
    assert_eq!(p.value("flow.limits[1].book"), r"c\d");
    assert_eq!(p.value("flow.h.limits[0].qty"), "7", "the parent keeps the arrays of the symbol");
}

/// A message cut before its arrays end: the elements past the bytes are null
#[test]
fn short_message() {
    let p = paths();
    let dim = <Flex<OrderMsg>>::INFO.dim(p.order.raw().bytes(), 0);
    let end = (dim.offset + dim.elem_size) as usize; // the first element only
    assert_eq!(p.value_in("legs[0].qty", end), "20");
    assert_eq!(p.value_in("legs[1].qty", end), "null");
    assert_eq!(p.value_in("legs[].qty", end), "[]");
    assert_eq!(p.value_in("legs[].qty", end - 1), "[]");
}

/// The paths that the order doesn't have
#[test]
fn errors() {
    let p = paths();
    assert_eq!(p.error(""), "an empty path");
    assert_eq!(p.error("nope"), "no field nope");
    assert_eq!(p.error("id.x"), "id is a value: it has no field x");
    assert_eq!(p.error("id[1]"), "id is not an array");
    assert_eq!(p.error("id..x"), "id..x: an empty field");
    assert_eq!(p.error("id."), "id.: an empty field");
    assert_eq!(p.error("levels"), "levels is an array: name an element, levels[1], or all of them, levels[]");
    assert_eq!(
        p.error("levels.x"),
        "levels is an array: name an element, levels[1], or all of them, levels[]"
    );
    assert_eq!(p.error("levels[x]"), "levels: x is not an index");
    assert_eq!(p.error("levels[-1]"), "levels: -1 is not an index");
    assert_eq!(p.error("levels[+1]"), "levels: +1 is not an index");
    assert_eq!(p.error("levels[4294967296]"), "levels: 4294967296 is not an index", "past u32");
    assert_eq!(p.error("levels[1"), "levels[1: a segment is name, name[i] or name[]");
    assert_eq!(p.error("levels[1][2]"), "levels[1][2]: a segment is name, name[i] or name[]");
    assert_eq!(p.error("[1]"), "[1]: a segment is name, name[i] or name[]");
    assert_eq!(p.error("2"), "2: 2 is not a field");
    assert_eq!(p.error("levels.1[2]"), "levels.1[2]: 1 is not a field");
    assert_eq!(p.error("flow.nope"), "flow has no field nope");
    assert_eq!(
        p.error("flow.limits"),
        "flow.limits is an array: name an element, flow.limits[1], or all of them, flow.limits[]"
    );
    assert_eq!(p.error("flow.limits[1]"), "flow.limits[1] is a struct: name one of its fields");
    assert_eq!(p.error("flow.limits[].prices[]"), "flow.limits[].prices: one [] in a path");
    assert_eq!(p.error("legs"), "legs is an array: name an element, legs[1], or all of them, legs[]");
    assert_eq!(p.error("legs[0].nope"), "legs[0] has no field nope");
    assert_eq!(p.error("flow.max_qty.x"), "flow.max_qty is a value: it has no field x");
    assert_eq!(p.error("flow.legs[0].qty"), "flow has no field legs", "the arrays of the message");
    assert_eq!(p.error("legs[0].limits[0].qty"), "legs[0] has no field limits");
    let flows_only = vec![p.flows.clone()];
    assert_eq!(
        error_in("stocks[0]", &flows_only),
        "stocks[0] names symbols of pathtest.Stock, which have no table here"
    );
    assert_eq!(
        error_in("flow.stock.lot_size", &flows_only),
        "flow.stock names symbols of pathtest.Stock, which have no table here"
    );
    assert_eq!(error_in("flow.max_qty", &flows_only), "no error");
    assert_eq!(
        error_in("flow", &Vec::new()),
        "flow names symbols of pathtest.Flow, which have no table here"
    );
}

/// The columns of a schema: the symbol's, the fields renamed by the config in their order, then the paths it adds
#[test]
fn columns() {
    let mut p = paths();
    let mut s =
        p.schema(&[("id", "order_id"), ("flow.max_qty", "max_qty"), ("legs[].qty", "qtys")], Some("symbol"));
    let names: String = s
        .columns()
        .iter()
        .map(|c| {
            format!("{}={}:{}{} ", c.name(), c.source(), c.column_type(), if c.added() { "+" } else { "" })
        })
        .collect();
    assert_eq!(
        names,
        "order_id=id:uint flow=flow:string stocks.0=stocks.0:string stocks.1=stocks.1:string levels.0=levels.0:int \
         levels.1=levels.1:int levels.2=levels.2:int note=note:string max_qty=flow.max_qty:int+ \
         qtys=legs[].qty:string+ "
    );
    assert_eq!(s.columns()[0].describe(), "the field id (u64)");
    assert_eq!(s.columns()[9].describe(), "legs[].qty (i64[])");
    assert_eq!(
        s.set_type(9, ColumnType::Int).unwrap_err(),
        TableError::CantTake {
            column: "qtys".into(),
            to: ColumnType::Int,
            what: "legs[].qty (i64[])".into()
        }
    );
    s.set_type(8, ColumnType::Float).unwrap();

    let mut table = s.table("orders");
    assert_eq!(table.columns().len(), 11);
    assert_eq!((table.columns()[0].name(), table.columns()[0].column_type()), ("symbol", ColumnType::String));
    s.append(&mut table, &[SchemaRow { symbol: Some("S1"), record: p.order.raw().bytes() }]);
    p.order.id = 10;
    p.order.flow = SymbolIdOf::new(UNDEFINED);
    s.append(&mut table, &[SchemaRow { symbol: None, record: p.order.raw().bytes() }]);
    assert_eq!(table.len(), 2);
    assert_eq!(cell(&table, 0, "symbol"), "S1");
    assert_eq!(cell(&table, 0, "order_id"), "9");
    assert_eq!(cell(&table, 0, "max_qty"), "500");
    assert_eq!(table.columns()[9].column_type(), ColumnType::Float);
    assert_eq!(cell(&table, 0, "qtys"), "[20,30]");
    assert_eq!(cell(&table, 1, "symbol"), "null", "no symbol");
    assert_eq!(cell(&table, 1, "order_id"), "10");
    assert_eq!(cell(&table, 1, "flow"), "null");
    assert_eq!(cell(&table, 1, "max_qty"), "null");

    let plain = p.schema(&[], None);
    assert_eq!(plain.columns().len(), 8, "without a map: the fields, without the arrays of the message");
    assert_eq!(plain.table("t").columns()[0].name(), "id", "no symbol column");
}

/// The config names a path the order doesn't have, or symbols without a table
#[test]
fn config_errors() {
    let p = paths();
    let error = |columns: &[(&str, &str)], tables: &Vec<Arc<SymbolStore>>| {
        RecordSchema::new(<Flex<OrderMsg>>::INFO, columns, tables, "message Order", None)
            .unwrap_err()
            .to_string()
    };
    assert_eq!(error(&[("nope.x", "c")], &p.tables()), "columns: message Order: no field nope");
    assert_eq!(
        error(&[("flow.max_qty", "id")], &p.tables()),
        "columns: two fields of message Order have the column id"
    );
    let flows_only = vec![p.flows.clone()];
    assert_eq!(
        error(&[], &flows_only),
        "message Order: the column stocks.0 names symbols of pathtest.Stock, which have no table here"
    );
    assert_eq!(
        error(&[("flow.stock", "c")], &flows_only),
        "columns: message Order: flow.stock names symbols of pathtest.Stock, which have no table here",
        "a path first"
    );
}

/// A third level: an option of a stock
#[symbol("pathtest.Option", version = 1)]
struct OptionSym {
    #[parent]
    h: StockSym,
    strike: i64,
}

#[message("pathtest.Trade", version = 1)]
struct TradeMsg {
    option: SymbolIdOf<OptionSym>,
}

/// The fields of each parent of a symbol go without the parents' names; a parent by its name has its own fields
#[test]
fn parents() {
    let store = Arc::new(SymbolStore::new(OptionSym::INFO, 2, &[]).unwrap());
    let key = OptionSym { h: StockSym { h: name("MSFT 90P"), lot_size: 100, venue: *b"XCBO" }, strike: 90 };
    let id = SymbolTable::<OptionSym>::new(store.clone()).unwrap().get_index(&key).unwrap();
    let trade = TradeMsg { option: SymbolIdOf::new(id) };
    let tables = vec![store];
    let value = |path: &str| {
        let schema =
            RecordSchema::new(TradeMsg::INFO, &[(path, "c")], &tables, "message Trade", None).unwrap();
        let mut table = schema.table("t");
        schema.append(&mut table, &[SchemaRow { symbol: None, record: bytemuck::bytes_of(&trade) }]);
        cell(&table, 0, "c")
    };
    assert_eq!(value("option.strike"), "90");
    assert_eq!(value("option.lot_size"), "100", "of its parent");
    assert_eq!(value("option.name"), "MSFT 90P", "of the parent of its parent");
    assert_eq!(value("option.h.lot_size"), "100");
    assert_eq!(value("option.h.name"), "MSFT 90P");
    assert_eq!(value("option.h.h.name"), "MSFT 90P");
    let error = FieldPath::new(TradeMsg::INFO, "option.h.strike", &tables).unwrap_err();
    assert_eq!(error.to_string(), "option.h has no field strike");
}

/// A field of each type, as `test.Kinds` of `table_schema.rs`, in a symbol
#[symbol("pathtest.Kinds", version = 1)]
struct KindsSym {
    #[parent]
    h: MainSymbol,
    small: u32,
    delta: i16,
    _pad0: u16,
    big: u64,
    ratio: f32,
    #[text]
    code: [u8; 4],
    #[timestamp]
    at: i64,
    #[duration]
    wait: i64,
}

/// The same fields in a message
#[message("pathtest.KindsMsg", version = 1)]
struct KindsMsg {
    small: u32,
    delta: i16,
    _pad0: u16,
    big: u64,
    ratio: f32,
    #[text]
    code: [u8; 4],
    #[timestamp]
    at: i64,
    #[duration]
    wait: i64,
}

#[message("pathtest.Kinded", version = 1)]
struct KindedMsg {
    kinds: SymbolIdOf<KindsSym>,
}

/// A value through a path takes the types of columns that its field takes, and gives the same cells: one at a time
/// where the fields of the record are filled column by column
#[test]
fn each_type_through_a_path() {
    let store = Arc::new(SymbolStore::new(KindsSym::INFO, 1, &[]).unwrap());
    let (small, delta, big, ratio, code, at, wait) =
        (7, -3, u64::MAX, 0.1, *b"AB\0\0", 1_500_000_000, 2_500_000_000);
    let symbol = KindsSym { h: name("K"), small, delta, _pad0: 0, big, ratio, code, at, wait };
    let id = SymbolTable::<KindsSym>::new(store.clone()).unwrap().get_index(&symbol).unwrap();
    let kinds = KindsMsg { small, delta, _pad0: 0, big, ratio, code, at, wait };
    let kinded = KindedMsg { kinds: SymbolIdOf::new(id) };
    let tables = vec![store];
    let mut cells = 0;
    for (k, field) in ["small", "delta", "big", "ratio", "code", "at", "wait"].into_iter().enumerate() {
        for to in ColumnType::ALL {
            let mut direct = RecordSchema::new(KindsMsg::INFO, &[], &tables, "message Kinds", None).unwrap();
            let path = format!("kinds.{field}");
            let mut walked =
                RecordSchema::new(KindedMsg::INFO, &[(&path, "c")], &tables, "message Kinded", None).unwrap();
            let takes = direct.set_type(k, to).is_ok();
            assert_eq!(walked.set_type(1, to).is_ok(), takes, "{field} into {to}");
            if !takes {
                continue;
            }
            let (mut a, mut b) = (direct.table("a"), walked.table("b"));
            direct.append(&mut a, &[SchemaRow { symbol: None, record: bytemuck::bytes_of(&kinds) }]);
            walked.append(&mut b, &[SchemaRow { symbol: None, record: bytemuck::bytes_of(&kinded) }]);
            assert_eq!(b.to_text(0, 1), a.to_text(0, k), "{field} into {to}");
            cells += 1;
        }
    }
    assert_eq!(cells, 19, "the y of the matrix of columns_of_other_types");
}
