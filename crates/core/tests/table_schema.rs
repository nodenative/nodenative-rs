//! Records into a table: the columns of their type, renamed, of other types, and their values. The cases of
//! `RecordSchema_test.cpp` of the C++ nodenative but its paths, which `table_paths.rs` has.

extern crate nodenative_core as nodenative;

use std::sync::Arc;

use nodenative::table::{
    Cell, ColumnType, RecordSchema, SchemaRow, Table, TableError, add_symbols, parse_csv,
};
use nodenative::{MainSymbol, SymbolId, SymbolIdOf, SymbolStore, element, message, symbol};

#[symbol("test.Venue", version = 1)]
struct VenueSym {
    #[parent]
    h: MainSymbol,
    lot: u32,
    _pad0: u32,
}

#[element]
struct Inner {
    x: i32,
    y: i32,
}

#[message("test.Order", version = 1)]
struct OrderMsg {
    id: u64,
    venue: SymbolIdOf<VenueSym>,
    levels: [i32; 3],
    #[text]
    note: [u8; 8],
    _pad0: u32,
    inner: Inner,
}

/// A field of each type, and the columns of other types that take them: `Kinds` of the C++ test, without its bool
#[message("test.Kinds", version = 1)]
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

fn no_tables() -> Vec<Arc<SymbolStore>> {
    Vec::new()
}

/// The table of venues: XNAS and XLON. In its `Arc` before it is filled, as the engine makes them.
fn venues() -> Vec<Arc<SymbolStore>> {
    let store = Arc::new(SymbolStore::new(<VenueSym as nodenative::Record>::INFO, 4, &[]).unwrap());
    let table = parse_csv("venues", "name,lot\nXNAS,100\nXLON,1\n", b',', "venues.csv").unwrap();
    add_symbols(&store, &table, None).unwrap();
    vec![store]
}

fn order(id: u64, venue: u64) -> OrderMsg {
    let mut note = [0; 8];
    note[..3].copy_from_slice(b"n,1");
    OrderMsg {
        id,
        venue: SymbolIdOf::new(SymbolId(venue)),
        levels: [1, 2, 3],
        note,
        _pad0: 0,
        inner: Inner { x: -4, y: 5 },
    }
}

fn row<'a>(symbol: Option<&'a str>, order: &'a OrderMsg) -> SchemaRow<'a> {
    SchemaRow { symbol, record: bytemuck::bytes_of(order) }
}

fn schema(renames: &[(&str, &str)], symbol: Option<&str>) -> Result<RecordSchema, TableError> {
    RecordSchema::new(<OrderMsg as nodenative::Record>::INFO, renames, &venues(), "message Order", symbol)
}

/// The text of a cell, `null` for a null one
fn cell(table: &Table, row: usize, column: &str) -> String {
    match table.find(column) {
        Some(c) if table.is_null(row, c) => "null".into(),
        Some(c) => table.to_text(row, c),
        None => format!("no column {column}"),
    }
}

/// The columns of a record as in a CSV, renamed all at once, by the name of a CSV or of a config
#[test]
fn columns_of_a_record() {
    let plain = schema(&[], None).unwrap();
    let names: Vec<String> =
        plain.columns().iter().map(|c| format!("{}={}:{}", c.name(), c.source(), c.column_type())).collect();
    assert_eq!(
        names,
        [
            "id=id:uint",
            "venue=venue:string",
            "levels.0=levels.0:int",
            "levels.1=levels.1:int",
            "levels.2=levels.2:int",
            "note=note:string",
            "inner.x=inner.x:int",
            "inner.y=inner.y:int",
        ]
    );
    assert_eq!(plain.symbol_column(), None);
    assert_eq!(plain.table("t").columns()[0].name(), "id", "no symbol column");
    assert_eq!(plain.columns()[0].describe(), "the field id (u64)");
    assert_eq!(plain.columns()[1].describe(), "the field venue (SymbolIdOf<test.Venue>)");
    assert_eq!(plain.columns()[5].describe(), "the field note ([u8; 8])");

    let renamed = schema(
        &[("id", "order_id"), ("levels[1]", "second"), ("inner.x", "x"), ("note", "y"), ("inner.y", "note")],
        None,
    )
    .unwrap();
    let names: Vec<&str> = renamed.columns().iter().map(|c| c.name()).collect();
    assert_eq!(names, ["order_id", "venue", "levels.0", "second", "levels.2", "y", "x", "note"]);
    assert_eq!(renamed.columns()[3].source(), "levels.1", "the field of the column");

    // A field of the parent of a symbol by its short name
    let names = |renames: &[(&str, &str)]| {
        let schema = RecordSchema::new(
            <VenueSym as nodenative::Record>::INFO,
            renames,
            &no_tables(),
            "symbol Venue",
            None,
        );
        schema.unwrap().columns().iter().map(|c| c.name().to_owned()).collect::<Vec<_>>()
    };
    assert_eq!(names(&[]), ["h.name", "lot"]);
    assert_eq!(names(&[("name", "venue")]), ["venue", "lot"]);
    assert_eq!(names(&[("h.name", "venue")]), ["venue", "lot"]);
}

/// The column of the symbol's name first, then a row for each record, with its values
#[test]
fn records_into_a_table() {
    let schema = schema(&[("id", "order_id")], Some("symbol")).unwrap();
    assert_eq!(schema.symbol_column(), Some("symbol"));
    let mut table = schema.table("orders");
    assert_eq!(table.name(), "orders");
    assert_eq!(table.columns().len(), 9);
    assert_eq!((table.columns()[0].name(), table.columns()[0].column_type()), ("symbol", ColumnType::String));
    let (first, second, third) = (order(9, 1), order(10, SymbolId::UNDEFINED.0), order(11, 2));
    schema.append(&mut table, &[row(Some("S1"), &first)]);
    schema.append(&mut table, &[row(None, &second), row(Some("S3"), &third)]);
    assert_eq!(table.len(), 3);
    let at = |row: usize| -> Vec<String> {
        ["symbol", "order_id", "venue", "levels.2", "note", "inner.x"]
            .iter()
            .map(|c| cell(&table, row, c))
            .collect()
    };
    assert_eq!(at(0), ["S1", "9", "XLON", "3", "n,1", "-4"]);
    assert_eq!(at(1), ["null", "10", "null", "3", "n,1", "-4"], "no symbol, UndefinedSymbol");
    assert_eq!(at(2), ["S3", "11", "null", "3", "n,1", "-4"], "a symbol that its table doesn't have");
    assert_eq!(table.cell(0, 1), Cell::UInt(9));
    assert_eq!(table.cell(0, table.find("levels.2").unwrap()), Cell::Int(3));

    // The IDs of the symbols in a uint column
    let mut ids = self::schema(&[], None).unwrap();
    ids.set_type(1, ColumnType::UInt).unwrap();
    let mut table = ids.table("t");
    ids.append(&mut table, &[row(None, &first), row(None, &second), row(None, &third)]);
    assert_eq!([0, 1, 2].map(|row| table.cell(row, 1)), [Cell::UInt(1), Cell::Null, Cell::Null]);
    ids.append(&mut table, &[]);
    assert_eq!(table.len(), 3);

    // A text that is not UTF-8: the bytes that are not, replaced
    let mut wrong = order(12, 1);
    wrong.note = [b'a', 0xff, b'b', 0, b'x', 0, 0, 0];
    let mut table = schema.table("t");
    schema.append(&mut table, &[row(None, &wrong)]);
    assert_eq!(cell(&table, 0, "note"), "a\u{fffd}b", "up to the first 0");
}

/// What each type of column takes, and the values converted: `RecordSchema.Types` of the C++ test
#[test]
fn columns_of_other_types() {
    let info = <KindsMsg as nodenative::Record>::INFO;
    let mut schema = RecordSchema::new(info, &[], &no_tables(), "message Kinds", None).unwrap();
    let types: Vec<String> = schema.columns().iter().map(|c| c.column_type().to_string()).collect();
    assert_eq!(types, ["uint", "int", "uint", "float", "string", "timestamp", "duration"]);
    // A row of y or n for the fields of Kinds
    let takes: Vec<String> = ColumnType::ALL
        .iter()
        .map(|&to| {
            schema
                .columns()
                .iter()
                .map(|c| if RecordSchema::takes(to, c.field(), false) { 'y' } else { 'n' })
                .collect()
        })
        .collect();
    //               small delta big ratio code at wait
    assert_eq!(takes, ["nnnnnnn", "yynnnyy", "ynynnnn", "yyyynnn", "yyyyyyy", "nnnnnyn", "nnnnnny"]);
    // With [], a JSON array: a string only
    let delta = schema.columns()[1].field();
    let of = |many| RecordSchema::type_of(delta, many);
    assert_eq!((of(false), of(true)), (ColumnType::Int, ColumnType::String));
    let many: Vec<bool> = ColumnType::ALL.iter().map(|&to| RecordSchema::takes(to, delta, true)).collect();
    assert_eq!(many, ColumnType::ALL.map(|to| to == ColumnType::String));

    let kinds = KindsMsg {
        small: 7,
        delta: -3,
        _pad0: 0,
        big: u64::MAX,
        ratio: 0.1,
        code: *b"AB\0\0",
        at: 1_500_000_000,
        wait: 2_500_000_000,
    };
    // Their own types
    let mut table = schema.table("t");
    schema.append(&mut table, &[SchemaRow { symbol: None, record: bytemuck::bytes_of(&kinds) }]);
    let cells: Vec<Cell<'_>> = (0..7).map(|c| table.cell(0, c)).collect();
    assert_eq!(
        cells,
        [
            Cell::UInt(7),
            Cell::Int(-3),
            Cell::UInt(u64::MAX),
            Cell::Float(f64::from(0.1_f32)),
            Cell::Text("AB"),
            Cell::Timestamp(1_500_000_000),
            Cell::Duration(2_500_000_000),
        ]
    );

    let error = |schema: &mut RecordSchema, column, to| schema.set_type(column, to).unwrap_err().to_string();
    assert_eq!(error(&mut schema, 2, ColumnType::Int), "the column big (int) can't take the field big (u64)");
    assert_eq!(
        error(&mut schema, 4, ColumnType::Float),
        "the column code (float) can't take the field code ([u8; 4])"
    );
    assert_eq!(
        error(&mut schema, 0, ColumnType::Bool),
        "the column small (bool) can't take the field small (u32)"
    );
    assert_eq!(
        error(&mut schema, 5, ColumnType::Duration),
        "the column at (duration) can't take the field at (#[timestamp] i64)"
    );
    for (column, to) in [
        (0, ColumnType::Int),
        (1, ColumnType::Float),
        (2, ColumnType::Float),
        (3, ColumnType::String),
        (5, ColumnType::Int),
        (6, ColumnType::String),
    ] {
        schema.set_type(column, to).unwrap();
    }
    let mut table = schema.table("t");
    schema.append(&mut table, &[SchemaRow { symbol: None, record: bytemuck::bytes_of(&kinds) }]);
    let cells: Vec<Cell<'_>> = (0..7).map(|c| table.cell(0, c)).collect();
    assert_eq!(
        cells,
        [
            Cell::Int(7),
            Cell::Float(-3.0),
            Cell::Float(18_446_744_073_709_551_615.0),
            Cell::Text("0.1"), // the shortest text of the f32
            Cell::Text("AB"),
            Cell::Int(1_500_000_000),
            Cell::Text("2.5s"),
        ]
    );

    // As texts, all
    let mut texts = RecordSchema::new(info, &[], &no_tables(), "message Kinds", None).unwrap();
    for column in 0..7 {
        texts.set_type(column, ColumnType::String).unwrap();
    }
    let mut table = texts.table("t");
    texts.append(&mut table, &[SchemaRow { symbol: None, record: bytemuck::bytes_of(&kinds) }]);
    let cells: Vec<String> = (0..7).map(|c| table.to_text(0, c)).collect();
    assert_eq!(cells, ["7", "-3", "18446744073709551615", "0.1", "AB", "1970-01-01T00:00:01.5Z", "2.5s"]);
}

/// A map that names a field or a path the records don't have, or one field twice, or two fields with one column
#[test]
fn errors_of_the_map() {
    let error = |renames: &[(&str, &str)], symbol| schema(renames, symbol).unwrap_err().to_string();
    assert_eq!(error(&[("nope", "c")], None), "columns: message Order: no field nope");
    assert_eq!(error(&[("nope.x", "c")], None), "columns: message Order: no field nope");
    assert_eq!(error(&[("venue.nope", "c")], None), "columns: message Order: venue has no field nope");
    assert_eq!(error(&[("id", "")], None), "columns: id: an empty column");
    assert_eq!(error(&[("venue.lot", "")], None), "columns: venue.lot: an empty column", "a path too");
    assert_eq!(
        error(&[("venue.lot", "id")], None),
        "columns: two fields of message Order have the column id"
    );
    assert_eq!(
        error(&[("venue.lot", "lot"), ("venue.name", "lot")], None),
        "columns: two fields of message Order have the column lot"
    );
    assert_eq!(
        error(&[("levels.1", "a"), ("levels[1]", "b")], None),
        "columns: the field levels.1 is named twice"
    );
    assert_eq!(error(&[("id", "note")], None), "columns: two fields of message Order have the column note");
    assert_eq!(
        error(&[("id", "symbol")], Some("symbol")),
        "message Order: the column symbol is the symbol's name: give the field another column with columns, or the \
         symbol's column another name with symbol"
    );
    assert_eq!(
        RecordSchema::new(<OrderMsg as nodenative::Record>::INFO, &[], &no_tables(), "message Order", None)
            .unwrap_err(),
        TableError::NoSymbolTable {
            what: "message Order".into(),
            column: "venue".into(),
            symbols: "test.Venue"
        }
    );
    assert_eq!(
        RecordSchema::new(<OrderMsg as nodenative::Record>::INFO, &[], &no_tables(), "message Order", None)
            .unwrap_err()
            .to_string(),
        "message Order: the column venue names symbols of test.Venue, which have no table here"
    );
    // Found by their own names: a field renamed to the name of another that is renamed too
    assert!(schema(&[("id", "note"), ("note", "id")], None).is_ok());
}
