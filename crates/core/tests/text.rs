//! Text forms of records: the cases of `RecordText_test.cpp` of the C++ nodenative

extern crate nodenative_core as nodenative;

mod common;

use bytemuck::Zeroable;
use common::{BookMsg, BoolMsg, OrderMsg};
use nodenative::latency::LatencyMsg;
use nodenative::text::{self, TextError};
use nodenative::{Flex, MainSymbol, Record, SymbolId, element, message, symbol};

#[element]
#[derive(Debug, Default)]
struct Price {
    mantissa: i64,
    exponent: i8,
    _pad0: [u8; 7],
}

/// Every type of field
#[message("test.AllTypes", version = 1)]
#[derive(Debug)]
struct AllTypes {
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
    side: u8,
    _pad2: [u8; 7],
    #[timestamp]
    time: i64,
    #[duration]
    ttl: i64,
    price: Price,
    levels: [i32; 3],
    _pad3: u32,
    legs: [Price; 2],
}

fn sample() -> AllTypes {
    let mut all = AllTypes::zeroed();
    all.i8 = -8;
    all.u16 = 65535;
    all.i32 = -32;
    all.u64 = u64::MAX;
    all.f = 0.1;
    all.d = 0.1;
    all.name[..5].copy_from_slice(b"a\"b,c");
    all.side = 2;
    all.time = 1_766_224_800_500_000_000; // 2025-12-20T10:00:00.5Z
    all.ttl = 1_500_000_000;
    all.price = Price { mantissa: 12345, exponent: -2, ..Default::default() };
    all.levels = [1, -2, 0];
    all.legs[1] = Price { mantissa: 7, exponent: 1, ..Default::default() };
    all
}

/// Bytes that are not those of `sample()` anywhere, padding included
fn garbage() -> AllTypes {
    let mut record = AllTypes::zeroed();
    bytemuck::bytes_of_mut(&mut record).fill(0x5A);
    record
}

fn book(levels: &[(i64, u32)]) -> Box<Flex<BookMsg>> {
    let mut book = BookMsg::boxed(4, 2);
    for &(price, qty) in levels {
        let level = common::BookLevel { price, qty, ..Default::default() };
        book.array_mut(BookMsg::LEVELS).push(level).unwrap();
    }
    book
}

#[test]
fn pretty() {
    let order = OrderMsg { order_id: 7, price: -70, qty: 3, _pad0: 0 };
    assert_eq!(order.pretty(), "trading.Order{order_id: 7, price: -70, qty: 3}");
    assert_eq!(
        text::pretty(<OrderMsg as Record>::INFO, order.raw().bytes(), None),
        order.pretty(),
        "from the info alone"
    );
    assert_eq!(
        sample().pretty(),
        "test.AllTypes{i8: -8, u16: 65535, i32: -32, u64: 18446744073709551615, f: 0.1, d: 0.1, name: \"a\\\"b,c\", \
         side: 2, time: 2025-12-20T10:00:00.5Z, ttl: 1.5s, price: {mantissa: 12345, exponent: -2}, \
         levels: [1, -2, 0], legs: [{mantissa: 0, exponent: 0}, {mantissa: 7, exponent: 1}]}"
    );
    let mut book = book(&[(100, 5), (99, 6)]);
    book.instrument_id = 1;
    book.seq = 2;
    assert_eq!(
        book.pretty(),
        "md.Book{instrument_id: 1, seq: 2, levels: [{price: 100, qty: 5}, {price: 99, qty: 6}], trades: []}"
    );
    assert_eq!(BoolMsg::ON.pretty(), "bool{value: 1}", "the fields that start with _ are not in the text");
}

#[test]
fn json() {
    let all = sample();
    let json = all.to_json();
    assert_eq!(
        json,
        r#"{"i8":-8,"u16":65535,"i32":-32,"u64":18446744073709551615,"f":0.1,"d":0.1,"name":"a\"b,c","side":2,"#
            .to_owned()
            + r#""time":"2025-12-20T10:00:00.5Z","ttl":"1.5s","price":{"mantissa":12345,"exponent":-2},"#
            + r#""levels":[1,-2,0],"legs":[{"mantissa":0,"exponent":0},{"mantissa":7,"exponent":1}]}"#
    );
    let mut back = garbage();
    back.read_json(&json).unwrap();
    assert_eq!(bytemuck::bytes_of(&back), bytemuck::bytes_of(&all), "the same bytes, padding included");
    assert_eq!(bytemuck::bytes_of(&AllTypes::from_json(&json).unwrap()), bytemuck::bytes_of(&all));

    // Missing fields are 0; times and durations also as nanoseconds
    back.read_json(r#"{"i8":1,"time":1000000000,"ttl":5,"levels":[4],"price":{"exponent":3}}"#).unwrap();
    assert_eq!(
        back.pretty(),
        "test.AllTypes{i8: 1, u16: 0, i32: 0, u64: 0, f: 0, d: 0, name: \"\", side: 0, time: 1970-01-01T00:00:01Z, \
         ttl: 5ns, price: {mantissa: 0, exponent: 3}, levels: [4, 0, 0], \
         legs: [{mantissa: 0, exponent: 0}, {mantissa: 0, exponent: 0}]}"
    );

    let mut odd = AllTypes::zeroed();
    odd.name[..6].copy_from_slice(b"\x01\t\n\r\\\x1f");
    odd.d = f64::NAN;
    odd.f = f32::NEG_INFINITY;
    let odd = odd.to_json();
    assert!(odd.contains(r#""f":"-inf","d":"nan","name":"\u0001\t\n\r\\\u001f""#), "{odd}");
    back.read_json(&odd).unwrap();
    assert_eq!(&back.name[..7], b"\x01\t\n\r\\\x1f\0", "control characters escaped");
    assert!(back.d.is_nan());
    assert_eq!(back.f, f32::NEG_INFINITY);
    back.read_json(r#"{"f":"inf","d":-2.5e-3,"u64":5}"#).unwrap();
    assert_eq!((back.f, back.d), (f32::INFINITY, -0.0025));
    back.read_json(r#"{"f":7,"d":18446744073709551615}"#).unwrap();
    assert_eq!((back.f, back.d), (7.0, 18446744073709551615.0), "integers into floats");

    let mut book = book(&[(100, 5)]);
    book.instrument_id = 1;
    let trade = common::TradeItem { price: 101, qty: 1, side: 2 };
    book.array_mut(BookMsg::TRADES).push(trade).unwrap();
    let json = book.to_json();
    assert_eq!(
        json,
        r#"{"instrument_id":1,"seq":0,"levels":[{"price":100,"qty":5}],"trades":[{"price":101,"qty":1,"side":2}]}"#
    );
    let mut other = self::book(&[(1, 1), (2, 2)]);
    other.read_json(&json).unwrap();
    assert_eq!(other.to_json(), json, "the arrays are replaced");
    assert_eq!(other.array_mut(BookMsg::LEVELS).capacity(), 4);
    other.read_json(r#"{"levels":[{"price":7}]}"#).unwrap();
    assert_eq!(other.array(BookMsg::LEVELS)[0].qty, 0, "an element read is 0 first");
    other.read_json("{}").unwrap();
    assert_eq!(other.to_json(), r#"{"instrument_id":0,"seq":0,"levels":[],"trades":[]}"#, "and emptied");
}

fn error(result: Result<(), TextError>) -> String {
    result.expect_err("an error").to_string()
}

#[test]
fn json_errors() {
    let mut all = AllTypes::zeroed();
    let mut read = |json: &str| error(all.read_json(json));
    for (json, why) in [
        ("{", "wrong JSON at 1: expected a name in quotes"),
        ("[]", "an array is not an object"),
        (r#"{"color":1}"#, "color: no such field in test.AllTypes"),
        (r#"{"_pad0":1}"#, "_pad0: no such field in test.AllTypes"),
        (r#"{"price":{"cents":1}}"#, "price.cents: no such field in Price"),
        (r#"{"i8":128}"#, "i8: 128 doesn't fit in 1 byte"),
        (r#"{"i8":-129}"#, "i8: -129 doesn't fit in 1 byte"),
        (r#"{"u16":65536}"#, "u16: 65536 doesn't fit in 2 bytes"),
        (r#"{"u16":-1}"#, "u16: -1 is not an unsigned integer"),
        (r#"{"u16":1e2}"#, "u16: 100 is not an unsigned integer"),
        (r#"{"u64":18446744073709551616}"#, "u64: 18446744073709551616 is not an unsigned integer"),
        (r#"{"i32":1.5}"#, "i32: 1.5 is not an integer"),
        (r#"{"i32":null}"#, "i32: null is not an integer"),
        (r#"{"f":true}"#, "f: a boolean is not a number"),
        (r#"{"d":"1"}"#, "d: the text \"1\" is not a number"),
        // Not a double: an error, not a panic, also where the error writes the number
        (r#"{"d":1e999}"#, "wrong JSON at 5: a number too large for a double"),
        (r#"{"i32":-1e999}"#, "wrong JSON at 7: a number too large for a double"),
        (r#"{"name":"123456789"}"#, "name: a text of 9 bytes, at most 8"),
        (r#"{"name":1}"#, "name: 1 is not a text"),
        (r#"{"price":[]}"#, "price: an array is not an object"),
        (r#"{"levels":[1,2,3,4]}"#, "levels: 4 values, at most 3"),
        (r#"{"levels":{}}"#, "levels: an object is not an array"),
        (r#"{"levels":[1,"2"]}"#, "levels[1]: the text \"2\" is not an integer"),
        (r#"{"legs":[{},{"exponent":"x"}]}"#, "legs[1].exponent: the text \"x\" is not an integer"),
        (r#"{"time":"yesterday"}"#, "time: time yesterday: not a time, e.g. 2025-12-20T10:00:00.123456789Z"),
        (r#"{"time":1.5}"#, "time: 1.5 is not a time"),
        (r#"{"ttl":true}"#, "ttl: a boolean is not a duration"),
        (r#"{"ttl":"5"}"#, "ttl: duration 5: no unit: ns, us, ms, s, m, h, d, w, M, Y"),
    ] {
        assert_eq!(read(json), why, "{json}");
    }

    let mut book = BookMsg::boxed(1, 1);
    let mut read = |json: &str| error(book.read_json(json));
    assert_eq!(read(r#"{"levels":[{},{}]}"#), "levels: 2 elements, the capacity is 1");
    assert_eq!(read(r#"{"trades":[{"qty":-1}]}"#), "trades[0].qty: -1 is not an unsigned integer");
    assert_eq!(read(r#"{"levels":[1]}"#), "levels[0]: 1 is not an object");
    assert_eq!(read(r#"{"levels":{}}"#), "levels: an object is not an array");
    assert_eq!(read(r#"{"trade":[]}"#), "trade: no such field in md.Book");
}

#[test]
fn csv() {
    let header = "i8,u16,i32,u64,f,d,name,side,time,ttl,price.mantissa,price.exponent,levels.0,levels.1,levels.2,\
                  legs.0.mantissa,legs.0.exponent,legs.1.mantissa,legs.1.exponent";
    assert_eq!(AllTypes::csv_header(), header);
    let all = sample();
    let line = all.to_csv();
    assert_eq!(
        line,
        "-8,65535,-32,18446744073709551615,0.1,0.1,\"a\"\"b,c\",2,2025-12-20T10:00:00.5Z,1.5s,12345,-2,1,-2,0,0,0,7,1"
    );
    let mut back = garbage();
    back.read_csv(&(line.clone() + "\r\n")).unwrap();
    assert_eq!(bytemuck::bytes_of(&back), bytemuck::bytes_of(&all));
    assert_eq!(bytemuck::bytes_of(&AllTypes::from_csv(&line).unwrap()), bytemuck::bytes_of(&all));
    back.read_csv(&",".repeat(18)).unwrap();
    assert_eq!(bytemuck::bytes_of(&back), bytemuck::bytes_of(&AllTypes::zeroed()), "empty cells are 0");
    back.read_csv(",,,,nan,-inf,,,,,,,,,,,,,").unwrap();
    assert!(back.f.is_nan());
    assert_eq!(back.d, f64::NEG_INFINITY);

    assert_eq!(Flex::<BookMsg>::csv_header(), "instrument_id,seq,levels,trades");
    let mut book = book(&[(100, 5)]);
    book.instrument_id = 1;
    let line = book.to_csv();
    assert_eq!(line, r#"1,0,"[{""price"":100,""qty"":5}]",[]"#);
    let mut other = BookMsg::boxed(4, 2);
    other.read_csv(&line).unwrap();
    assert_eq!(other.to_csv(), line);
    other.read_csv("1,0,,").unwrap();
    assert_eq!(other.to_csv(), "1,0,[],[]", "an empty cell has no element");

    let mut read = |line: &str| error(back.read_csv(line));
    assert_eq!(read("true,1"), format!("2 cells, test.AllTypes has 19 columns: {header}"));
    assert_eq!(read(&",".repeat(19)), format!("20 cells, test.AllTypes has 19 columns: {header}"));
    for (at, cell, why) in [
        (0, "x", "i8: x is not an integer"),
        (0, "+1", "i8: +1 is not an integer"),
        (0, "200", "i8: 200 doesn't fit in 1 byte"),
        (1, "-1", "u16: -1 is not an unsigned integer"),
        (4, "abc", "f: abc is not a number"),
        (4, "1.", "f: 1. is not a number"),
        (5, "Infinity", "d: Infinity is not a number"),
        (5, "1e999", "d: 1e999 is not a number"),
        (4, "-1e309", "f: -1e309 is not a number"),
        (6, "123456789", "name: a text of 9 bytes, at most 8"),
        (8, "x", "time: time x: not a time, e.g. 2025-12-20T10:00:00.123456789Z"),
        (9, "5", "ttl: duration 5: no unit: ns, us, ms, s, m, h, d, w, M, Y"),
        (16, "x", "legs.0.exponent: x is not an integer"),
    ] {
        let mut cells = vec![""; 19];
        cells[at] = cell;
        assert_eq!(read(&cells.join(",")), why, "{cell}");
    }
    assert_eq!(read(",,,,,,\"ab,,,,,,,,,,,,,"), "a quoted cell has no end quote");
    assert_eq!(read(",,,,,,\"ab\"c,,,,,,,,,,,,"), "text after the end quote of a cell");
    let mut read = |line: &str| error(other.read_csv(line));
    assert_eq!(read(r#"1,2,"[{""price"":1}]",x"#), "trades: wrong JSON at 0: expected a value");
    assert_eq!(read(r#"1,2,"[{},{},{},{},{}]",[]"#), "levels: 5 elements, the capacity is 4");
}

#[symbol("rt.Stock", version = 1)]
struct StockSym {
    #[parent]
    h: MainSymbol,
    currency: u32,
    lot_size: u32,
}

#[element]
struct Listing {
    venue: SymbolId,
    lot_size: u64,
}

#[symbol("rt.Listed", version = 1, arrays(listings: Listing))]
struct ListedSym {
    #[parent]
    h: MainSymbol,
    currency: u64,
}

#[symbol("rt.Option", version = 1, inherit_arrays)]
struct OptionSym {
    #[parent]
    h: ListedSym,
    strike: i64,
}

/// A symbol that is not a MainSymbol
#[symbol("rt.Venue", version = 1)]
#[derive(PartialEq, Eq, Hash)]
struct VenueSym {
    #[text]
    mic: [u8; 8],
}

#[test]
fn symbols() {
    let stock = StockSym { h: MainSymbol::new("AAPL").unwrap(), currency: 840, lot_size: 100 };
    assert_eq!(stock.pretty(), r#"rt.Stock{h: {name: "AAPL"}, currency: 840, lot_size: 100}"#);
    assert_eq!(stock.to_json(), r#"{"h":{"name":"AAPL"},"currency":840,"lot_size":100}"#);
    assert_eq!(StockSym::csv_header(), "h.name,currency,lot_size");
    assert_eq!(MainSymbol::new("MSFT").unwrap().pretty(), r#"main{name: "MSFT"}"#);
    let back = StockSym::from_csv(&stock.to_csv()).unwrap();
    assert!(back.h == stock.h);
    assert_eq!(back.lot_size, 100);
    let name = "x".repeat(64);
    let long = MainSymbol::from_json(&format!(r#"{{"name":"{name}"}}"#)).unwrap();
    assert_eq!(long.name(), name, "a text may fill its field, without a 0 at the end");
    assert_eq!(
        error(MainSymbol::from_json(&format!(r#"{{"name":"{name}y"}}"#)).map(|_| ())),
        "name: a text of 65 bytes, at most 64"
    );

    // A parent, its arrays, and a child that inherits them
    let mut option = Flex::<OptionSym>::boxed(&[2]);
    option.h.h = MainSymbol::new("AAPL 250C").unwrap();
    option.h.currency = 840;
    option.strike = 250;
    option.array_mut(ListedSym::LISTINGS).push(Listing { venue: SymbolId(3), lot_size: 100 }).unwrap();
    let pretty = r#"rt.Option{h: {h: {name: "AAPL 250C"}, currency: 840}, strike: 250, listings: [{venue: 3, lot_size: 100}]}"#;
    assert_eq!(option.pretty(), pretty);
    assert_eq!(Flex::<OptionSym>::csv_header(), "h.h.name,h.currency,strike,listings");
    let mut back = Flex::<OptionSym>::boxed(&[2]);
    back.read_json(&option.to_json()).unwrap();
    assert_eq!(back.pretty(), pretty);
    back.read_csv(&option.to_csv()).unwrap();
    assert_eq!(back.pretty(), pretty);

    // Names for logs
    let msft = MainSymbol::new("MSFT").unwrap();
    assert_eq!(text::symbol_name(<MainSymbol as Record>::INFO, msft.raw().bytes()), "MSFT");
    assert_eq!(text::symbol_name(<StockSym as Record>::INFO, stock.raw().bytes()), "AAPL");
    assert_eq!(text::symbol_name(<Flex<OptionSym> as Record>::INFO, option.raw().bytes()), "AAPL 250C");
    let venue = VenueSym { mic: *b"XNAS\0\0\0\0" };
    assert_eq!(text::symbol_name(<VenueSym as Record>::INFO, venue.raw().bytes()), r#"{"mic":"XNAS"}"#);
}

#[test]
fn latency_message() {
    let mut message = LatencyMsg::zeroed();
    message.time = 1_000_000_000;
    message.interval = 1_000_000_000;
    message.count = 3;
    message.p50 = 1_500;
    message.node[0] = b'n';
    message.stage[..2].copy_from_slice(b"st");
    let json = message.to_json();
    assert!(json.starts_with(r#"{"time":"1970-01-01T00:00:01Z","interval":"1s","count":3,"#), "{json}");
    assert!(json.contains(r#""p50":"1.5us""#), "{json}");
    assert!(json.ends_with(r#""mean":"0s","node":"n","stage":"st"}"#), "{json}");
}

/// Bytes from elsewhere that are not a record of the type
#[test]
#[should_panic(expected = "the descriptor of an array doesn't fit its record")]
fn wrong_descriptor() {
    let mut book = book(&[(100, 5)]);
    let bytes = book.bytes_mut();
    // The count of levels, past the capacity
    bytes[4..8].copy_from_slice(&9_u32.to_le_bytes());
    let _ = book.to_json();
}

#[test]
#[should_panic(expected = "the descriptor of an array doesn't fit its record")]
fn elements_too_small() {
    let mut book = book(&[(100, 5)]);
    // The element size of levels: an older version, without qty
    book.bytes_mut()[12..16].copy_from_slice(&8_u32.to_le_bytes());
    let _ = book.to_json();
}

/// A buffer for a record of a type that the code knows only when it runs: as the record of the type
#[test]
fn init_record() {
    let info = <Flex<BookMsg> as Record>::INFO;
    let size = info.required_size(&[4, 2]).unwrap();
    let mut buffer = vec![u64::MAX; size / 8 + 1];
    let record: &mut [u8] = bytemuck::cast_slice_mut(&mut buffer);
    info.init_record(record, &[4, 2]);
    assert_eq!(&record[..size], book(&[]).raw().bytes());
    assert!(record[size..].iter().all(|&byte| byte == 0), "the whole buffer");
}

#[test]
#[should_panic(expected = "a capacity for each array")]
fn init_record_without_capacities() {
    <Flex<BookMsg> as Record>::INFO.init_record(&mut [0; 1024], &[4]);
}

#[test]
#[should_panic(expected = "64 bytes, a record md.Book version 1 (48 bytes) needs 144")]
fn init_record_too_small() {
    <Flex<BookMsg> as Record>::INFO.init_record(&mut [0; 64], &[4, 2]);
}

/// A body of one record, or of an array of them
#[test]
fn json_records() {
    let info = <OrderMsg as Record>::INFO;
    let mut order = [0u64; 3];
    let one = text::JsonRecords::parse(r#"{"order_id": 7, "qty": 3}"#).unwrap();
    assert_eq!((one.len(), one.is_array(), one.is_empty()), (1, false, false));
    one.read(0, info, bytemuck::cast_slice_mut(&mut order), None).unwrap();
    assert_eq!(
        text::to_json(info, bytemuck::cast_slice(&order), None),
        r#"{"order_id":7,"price":0,"qty":3}"#
    );

    let two = text::JsonRecords::parse(r#" [{"price": 1}, {"qty": 2}] "#).unwrap();
    assert_eq!((two.len(), two.is_array()), (2, true));
    two.read(1, info, bytemuck::cast_slice_mut(&mut order), None).unwrap();
    assert_eq!(
        text::to_json(info, bytemuck::cast_slice(&order), None),
        r#"{"order_id":0,"price":0,"qty":2}"#,
        "cleared"
    );
    let none = text::JsonRecords::parse("[]").unwrap();
    assert_eq!((none.len(), none.is_array(), none.is_empty()), (0, true, true));

    let refused = |json: &str| text::JsonRecords::parse(json).unwrap_err().to_string();
    assert_eq!(refused("7"), "7 is neither an object nor an array");
    assert_eq!(refused(r#""x""#), r#"the text "x" is neither an object nor an array"#);
    assert_eq!(refused("[{}, [], {}]"), "[1]: an array is not an object");
    assert_eq!(refused("[{}"), "wrong JSON at 3: expected , or ]");
    let wrong = text::JsonRecords::parse(r#"[{"qty": 1}, {"qty": 1.5}]"#).unwrap();
    wrong.read(0, info, bytemuck::cast_slice_mut(&mut order), None).unwrap();
    assert_eq!(
        error(wrong.read(1, info, bytemuck::cast_slice_mut(&mut order), None)),
        "qty: 1.5 is not an unsigned integer"
    );
}

#[test]
#[should_panic(expected = "8 bytes are not a record trading.Order version 1 (24 bytes)")]
fn json_records_into_too_few_bytes() {
    let _ = text::JsonRecords::parse("{}").unwrap().read(0, <OrderMsg as Record>::INFO, &mut [0; 8], None);
}

#[test]
fn json_strings() {
    let mut out = String::from("x");
    text::write_json_string(&mut out, "a\"b\\c\n\r\t\u{1}\u{1f}é ");
    assert_eq!(out, r#"x"a\"b\\c\n\r\t\u0001\u001fé ""#);
}

#[test]
#[should_panic(expected = "8 bytes are not a record test.AllTypes version 1 (128 bytes)")]
fn too_few_bytes() {
    let _ = text::to_json(<AllTypes as Record>::INFO, &[0; 8], None);
}
