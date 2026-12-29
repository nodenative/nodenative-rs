//! Rows of tables as records, and symbol tables from them

extern crate nodenative_core as nodenative;

mod common;

use common::BookMsg;
use nodenative::table::{Cell, ColumnType, RowReader, Table, add_symbols, parse_csv};
use nodenative::{MainSymbol, Record, SymbolStore, element, message, symbol};

#[element]
#[derive(Debug, Default)]
struct Price {
    mantissa: i64,
    exponent: i8,
    _pad0: [u8; 7],
}

/// Every type of field
#[message("test.Row", version = 1)]
#[derive(Debug)]
struct RowMsg {
    i8: i8,
    _pad0: u8,
    u16: u16,
    i32: i32,
    u64: u64,
    f: f32,
    _pad1: u32,
    d: f64,
    #[text]
    name: [u8; 8],
    #[timestamp]
    time: i64,
    #[duration]
    ttl: i64,
    price: Price,
    levels: [i32; 2],
}

const COLUMNS: [&str; 13] = [
    "i8",
    "u16",
    "i32",
    "u64",
    "f",
    "d",
    "name",
    "time",
    "ttl",
    "price.mantissa",
    "price.exponent",
    "levels.0",
    "levels.1",
];

#[symbol("test.Venue", version = 1)]
struct VenueSym {
    #[parent]
    h: MainSymbol,
    lot: u32,
    _pad0: u32,
}

/// A field of the type of its parent that is not the parent
#[symbol("test.Pair", version = 1)]
#[derive(Debug)]
struct PairSym {
    #[parent]
    h: MainSymbol,
    other: MainSymbol,
}

#[symbol("test.Listing", version = 1)]
struct ListingSym {
    #[parent]
    h: VenueSym,
    tick: f64,
}

fn text(bytes: &[u8]) -> &str {
    std::str::from_utf8(bytes).unwrap().trim_end_matches('\0')
}

#[test]
fn rows_as_records() {
    let csv = "levels.1,ignored,i8,u16,i32,u64,f,d,name,time,ttl,price.mantissa,price.exponent,levels.0\n\
               -2,x,-8,65535,-32,18446744073709551615,0.5,0.1,ab,2025-12-20T10:00:00.5Z,1.5s,12345,-2,1\n\
               ,,,,,,,,,,,,,\n";
    let table = parse_csv("t", csv, b',', "t.csv").unwrap();
    let rows: Vec<RowMsg> = table.rows().unwrap();
    let row = &rows[0];
    assert_eq!((row.i8, row.u16, row.i32, row.u64), (-8, 65535, -32, u64::MAX));
    assert_eq!((row.f, row.d, text(&row.name)), (0.5, 0.1, "ab"));
    assert_eq!((row.time, row.ttl), (1_766_224_800_500_000_000, 1_500_000_000));
    assert_eq!((row.price.mantissa, row.price.exponent, row.levels), (12345, -2, [1, -2]));
    assert_eq!(bytemuck::bytes_of(&rows[1]), [0; size_of::<RowMsg>()], "null cells leave 0");

    let reader = RowReader::new(&table, RowMsg::INFO).unwrap();
    let mut record = vec![0x5A_u8; size_of::<RowMsg>() + 3];
    reader.read(1, &mut record, None).unwrap();
    assert_eq!(record[..size_of::<RowMsg>()], [0; size_of::<RowMsg>()], "the struct is cleared first");
    assert_eq!(record[size_of::<RowMsg>()..], [0x5A; 3], "and only the struct");
}

/// A row of `RowMsg` whose column `field` has the cell, the others null: the record, or the error
fn one(field: &str, cell: Cell<'_>) -> Result<RowMsg, String> {
    let mut table = Table::new("t");
    table.add_row();
    for column in COLUMNS {
        let column_type = if column == field { cell.column_type().unwrap() } else { ColumnType::String };
        let index = table.add_column(column, column_type).unwrap();
        if column == field {
            table.set(0, index, cell).unwrap();
        }
    }
    let rows: Result<Vec<RowMsg>, _> = table.rows();
    rows.map(|mut rows| rows.remove(0)).map_err(|e| e.to_string())
}

fn wrong(field: &str, cell: Cell<'_>) -> String {
    let error = one(field, cell).expect_err("an error");
    let prefix = format!("table t, row 1, column {field}: ");
    error.strip_prefix(&prefix).unwrap_or_else(|| panic!("{error}")).to_owned()
}

#[test]
fn cells_into_fields_of_other_types() {
    // Powers of 2 by casts, not powi: Miri makes powi inexact on purpose
    let (two63, two64) = (-(i64::MIN as f64), u64::MAX as f64);
    // Booleans
    assert_eq!(one("i32", Cell::Bool(true)).unwrap().i32, 1);
    assert_eq!(one("u64", Cell::Bool(true)).unwrap().u64, 1);
    assert_eq!(text(&one("name", Cell::Bool(false)).unwrap().name), "false");
    assert_eq!(wrong("d", Cell::Bool(true)), "true is not a number");
    assert_eq!(wrong("time", Cell::Bool(false)), "false is not a number");
    // Integers
    assert_eq!(one("i8", Cell::Int(-5)).unwrap().i8, -5);
    assert_eq!(wrong("i8", Cell::Int(200)), "200 doesn't fit in 1 byte");
    assert_eq!(one("u16", Cell::Int(7)).unwrap().u16, 7);
    assert_eq!(wrong("u16", Cell::Int(-1)), "-1 is not an unsigned integer");
    assert_eq!(wrong("u16", Cell::Int(65536)), "65536 doesn't fit in 2 bytes");
    assert_eq!(one("f", Cell::Int(3)).unwrap().f, 3.0);
    assert_eq!(text(&one("name", Cell::Int(-12)).unwrap().name), "-12");
    assert_eq!(wrong("name", Cell::Int(-123_456_789)), "a text of 10 bytes, at most 8");
    assert_eq!(one("time", Cell::Int(5)).unwrap().time, 5);
    assert_eq!(one("ttl", Cell::Int(-5)).unwrap().ttl, -5);
    // Unsigned
    assert_eq!(one("u64", Cell::UInt(u64::MAX)).unwrap().u64, u64::MAX);
    assert_eq!(one("d", Cell::UInt(u64::MAX)).unwrap().d, two64);
    assert_eq!(text(&one("name", Cell::UInt(12_345_678)).unwrap().name), "12345678");
    assert_eq!(one("i32", Cell::UInt(5)).unwrap().i32, 5);
    assert_eq!(one("ttl", Cell::UInt(5)).unwrap().ttl, 5);
    assert_eq!(wrong("i32", Cell::UInt(u64::MAX)), "18446744073709551615 doesn't fit in 8 bytes");
    assert_eq!(wrong("i8", Cell::UInt(300)), "300 doesn't fit in 1 byte");
    // Floats
    assert_eq!(one("d", Cell::Float(0.5)).unwrap().d, 0.5);
    assert_eq!(one("f", Cell::Float(0.1)).unwrap().f, 0.1_f32);
    assert_eq!(text(&one("name", Cell::Float(1e21)).unwrap().name), "1e+21");
    assert_eq!(text(&one("name", Cell::Float(f64::NEG_INFINITY)).unwrap().name), "-inf");
    assert_eq!(one("i32", Cell::Float(-3.0)).unwrap().i32, -3);
    assert_eq!(one("u64", Cell::Float(two63)).unwrap().u64, 1 << 63);
    assert_eq!(one("u64", Cell::Float(0.0)).unwrap().u64, 0);
    assert_eq!(wrong("i32", Cell::Float(two63)), "9223372036854775808 doesn't fit in 8 bytes");
    assert_eq!(wrong("i32", Cell::Float(-two63)), "-9223372036854775808 doesn't fit in 4 bytes");
    assert_eq!(wrong("u16", Cell::Float(-1.0)), "-1 is not an unsigned integer");
    assert_eq!(wrong("i32", Cell::Float(1.5)), "1.5 is not an integer");
    assert_eq!(wrong("u64", Cell::Float(two64)), "18446744073709551616 is not an integer");
    assert_eq!(wrong("i32", Cell::Float(f64::NAN)), "nan is not an integer");
    assert_eq!(wrong("time", Cell::Float(1.0)), "1 is not a time");
    assert_eq!(wrong("ttl", Cell::Float(1.5)), "1.5 is not a duration");
    // Texts, as in a CSV
    assert_eq!(one("i32", Cell::Text("12")).unwrap().i32, 12);
    assert_eq!(one("ttl", Cell::Text("1.5s")).unwrap().ttl, 1_500_000_000);
    assert_eq!(one("i32", Cell::Text("")).unwrap().i32, 0);
    assert_eq!(wrong("i32", Cell::Text("x")), "x is not an integer");
    // Times and durations
    assert_eq!(one("time", Cell::Timestamp(7)).unwrap().time, 7);
    assert_eq!(one("ttl", Cell::Duration(7)).unwrap().ttl, 7);
    assert_eq!(one("u64", Cell::Timestamp(5)).unwrap().u64, 5);
    assert_eq!(one("i32", Cell::Duration(-5)).unwrap().i32, -5);
    assert_eq!(text(&one("name", Cell::Duration(1_000_000_000)).unwrap().name), "1s");
    assert_eq!(wrong("name", Cell::Timestamp(0)), "a text of 20 bytes, at most 8");
    assert_eq!(wrong("ttl", Cell::Timestamp(0)), "1970-01-01T00:00:00Z is not a duration");
    assert_eq!(wrong("time", Cell::Duration(1)), "1ns is not a time");
    assert_eq!(wrong("u16", Cell::Duration(-1)), "-1 is not an unsigned integer");
    assert_eq!(wrong("d", Cell::Duration(1_000_000_000)), "1s is not a number");
    assert_eq!(wrong("f", Cell::Timestamp(0)), "1970-01-01T00:00:00Z is not a number");
}

#[test]
fn fields_of_the_parents_of_a_symbol() {
    let listing = |csv: &str| {
        let table = parse_csv("t", csv, b',', "t.csv").unwrap();
        table.rows::<ListingSym>().map(|rows| (rows[0].h.h.name().into_owned(), rows[0].h.lot, rows[0].tick))
    };
    // Without the field of the parent, or with it
    assert_eq!(listing("name,lot,tick\nXNAS,100,0.01\n").unwrap(), ("XNAS".into(), 100, 0.01));
    assert_eq!(listing("h.h.name,h.lot,tick\nXNAS,100,0.01\n").unwrap(), ("XNAS".into(), 100, 0.01));
    // The full name first
    assert_eq!(listing("h.h.name,name,lot,tick\nXNAS,XLON,100,0.01\n").unwrap().0, "XNAS");
    let error = listing("tick\n1\n").unwrap_err();
    assert_eq!(error.to_string(), "table t has no column name, lot for test.Listing");
    let error = listing("h.name,h.h.lot,tick\nXNAS,1,1\n").unwrap_err();
    assert_eq!(error.to_string(), "table t has no column name, lot for test.Listing", "not other prefixes");
    let pair = parse_csv("t", "name,other.name\nA,B\n", b',', "t.csv").unwrap().rows::<PairSym>().unwrap();
    assert_eq!((&*pair[0].h.name(), &*pair[0].other.name()), ("A", "B"));
    let error = parse_csv("t", "name\nA\n", b',', "t.csv").unwrap().rows::<PairSym>().unwrap_err();
    assert_eq!(error.to_string(), "table t has no column other.name for test.Pair");
    // A struct that is not the parent keeps its name
    let table = parse_csv("t", "mantissa,exponent,i8\n1,2,3\n", b',', "t.csv").unwrap();
    let error = table.rows::<RowMsg>().unwrap_err().to_string();
    assert!(error.contains("price.mantissa, price.exponent"), "{error}");
}

#[test]
fn records_that_a_table_doesnt_fill() {
    let table = parse_csv("t", "instrument_id\n1\n", b',', "t.csv").unwrap();
    let error = RowReader::new(&table, <nodenative::Flex<BookMsg> as Record>::INFO).unwrap_err();
    assert_eq!(error.to_string(), "table t: md.Book is a vector record, which a table doesn't fill");
}

#[test]
#[should_panic(expected = "bytes are not a record test.Row")]
fn a_record_too_short() {
    let table = parse_csv("t", &format!("{}\n", COLUMNS.join(",")), b',', "t.csv").unwrap();
    let mut table = table;
    table.add_row();
    RowReader::new(&table, RowMsg::INFO).unwrap().read(0, &mut [0; 8], None).unwrap();
}

fn venues(csv: &str) -> Table {
    parse_csv("venues", csv, b',', "venues.csv").unwrap()
}

#[test]
fn the_place_of_an_error() {
    // The place is made once a cell fails: its row and its column, past the first of each
    let error = |csv: &str| venues(csv).rows::<VenueSym>().err().unwrap().to_string();
    assert_eq!(
        error("note,name,lot\nA,XNAS,100\nB,XLON,1\nC,XPAR,-1\n"),
        "table venues, row 3, column lot: -1 is not an unsigned integer"
    );
    let long = "x".repeat(70);
    assert_eq!(
        error(&format!("lot,name\n1,XNAS\n2,{long}\n")),
        "table venues, row 2, column name: a text of 70 bytes, at most 64"
    );
}

#[test]
fn symbols_from_a_table() {
    let store = SymbolStore::new(VenueSym::INFO, 4, &[]).unwrap();
    assert_eq!(add_symbols(&store, &venues("name,lot\nXNAS,100\nXLON,1\n"), None).unwrap(), 2);
    assert_eq!(store.len(), 2);
    let xlon = store.find_text("XLON").unwrap();
    let symbol: &VenueSym = bytemuck::from_bytes(&store.get(xlon).unwrap().bytes()[..size_of::<VenueSym>()]);
    assert_eq!(symbol.lot, 1);
    assert_eq!(add_symbols(&store, &venues("name,lot\n"), None).unwrap(), 0);

    // Each case on a table with XNAS and XLON: the rows before an error stay
    let error = |csv: &str| {
        let store = SymbolStore::new(VenueSym::INFO, 4, &[]).unwrap();
        add_symbols(&store, &venues("name,lot\nXNAS,100\nXLON,1\n"), None).unwrap();
        add_symbols(&store, &venues(csv), None).unwrap_err().to_string()
    };
    assert_eq!(error("name,lot\nXPAR,1\nXNAS,2\n"), "table venues, row 2: symbol XNAS is there already");
    assert_eq!(
        error("name,lot\nXETR,1\nXETR,2\n"),
        "table venues, row 2: symbol XETR is there already, in row 1"
    );
    assert_eq!(
        error("name,lot\nA,1\nB,1\nC,1\n"),
        "table venues has 3 symbols, the symbol table test.Venue has room for 2"
    );
    // Nothing added then
    let store = SymbolStore::new(VenueSym::INFO, 2, &[]).unwrap();
    add_symbols(&store, &venues("name,lot\nA,1\nB,1\nC,1\n"), None).unwrap_err();
    assert_eq!(store.len(), 0);
    assert_eq!(error("name\nA\n"), "table venues has no column lot for test.Venue");
    assert_eq!(error("name,lot\nA,x\n"), "table venues, row 1, column lot: x is not an unsigned integer");
}
