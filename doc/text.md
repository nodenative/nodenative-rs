# Text forms of records

A record can be written as text and read back: a pretty print for logs and tests, JSON and CSV. They are for tools,
tests, configs and replays, not for the hot path: the binary record is what goes between threads and processes.

```rust
use nodenative::{Record, message};

#[message("trading.Order", version = 1)]
struct OrderMsg {
    order_id: u64,
    price: i64,
    qty: u32,
    _pad0: u32,
}

let order = OrderMsg { order_id: 7, price: 70, qty: 7, _pad0: 0 };
assert_eq!(order.pretty(), "trading.Order{order_id: 7, price: 70, qty: 7}");
assert_eq!(order.to_json(), r#"{"order_id":7,"price":70,"qty":7}"#);
assert_eq!(OrderMsg::csv_header(), "order_id,price,qty");
assert_eq!(order.to_csv(), "7,70,7");

let back = OrderMsg::from_json(r#"{"order_id":8,"qty":2}"#)?;
assert_eq!((back.order_id, back.price, back.qty), (8, 0, 2));
# Ok::<(), nodenative::text::TextError>(())
```

## Fields

The macros (`#[message]`, `#[symbol]`, `#[element]`) describe every field of the struct, in its order, except those
whose name starts with `_`: padding. `RecordInfo::fields` has them, and `ArrayInfo::fields` those of the elements.

| Field | Text | Example |
|---|---|---|
| `i8` to `i64`, `u8` to `u64`, `SymbolId` | the number | `-70` |
| `SymbolIdOf<T>` ([symbols](symbols.md#a-symbol-in-a-field-symbolidof)) | the text of its symbol with the tables of an engine, else its ID; `null`, an empty cell or `undefined` for none | `"AAPL"`, `3` |
| `f32`, `f64` | the shortest text that reads back as the number; `nan`, `inf`, `-inf` | `0.1`, `1e+21` |
| `#[text]` on a `[u8; N]` | UTF-8 up to its first 0, in quotes | `"AAPL"` |
| `#[timestamp]` on an `i64` of nanoseconds since 1970 | ISO 8601 in UTC, with the decimals it needs | `2025-12-20T10:00:00.5Z` |
| `#[duration]` on an `i64` of nanoseconds | the largest unit that shows it exactly, as in the config | `1.5s`, `100ms` |
| a struct declared with `#[element]` | an object | `{mantissa: 5, exponent: -2}` |
| an array of one of them | a list | `[1, -2, 0]` |
| an array of a `Flex` record | a list of objects, after the fields | `levels: [{price: 100, qty: 5}]` |

A plain `[u8; N]` is an array of numbers. A field of another type doesn't compile: give its struct `#[element]`, or
start its name with `_`.

```rust
use nodenative::{Record, element, message};

#[element]
struct Price {
    mantissa: i64,
    exponent: i8,
    _pad0: [u8; 7],
}

#[message("md.Quote", version = 1)]
struct QuoteMsg {
    #[timestamp]
    time: i64,
    #[duration]
    ttl: i64,
    #[text]
    venue: [u8; 8],
    bid: Price,
    sizes: [u32; 2],
}

let mut quote = QuoteMsg::from_json(
    r#"{"time":"2025-12-20T10:00:00.5Z","ttl":"1.5s","venue":"XNAS","bid":{"mantissa":12345,"exponent":-2}}"#,
)?;
quote.sizes = [100, 200];
assert_eq!(
    quote.pretty(),
    r#"md.Quote{time: 2025-12-20T10:00:00.5Z, ttl: 1.5s, venue: "XNAS", bid: {mantissa: 12345, exponent: -2}, sizes: [100, 200]}"#
);
assert_eq!(QuoteMsg::csv_header(), "time,ttl,venue,bid.mantissa,bid.exponent,sizes.0,sizes.1");
assert_eq!(quote.to_csv(), "2025-12-20T10:00:00.5Z,1.5s,XNAS,12345,-2,100,200");
# Ok::<(), nodenative::text::TextError>(())
```

## Reading

`read_json` and `read_csv` set every field of a record: those that a JSON text doesn't have get their defaults
([versions](records.md#versions)), in the struct and in the elements of its arrays, padding is 0. A symbol has no
defaults: its fields are 0 there. A CSV line has every field. A record with arrays keeps their places and capacities:
its elements are read up to them. `from_json` and `from_csv` make a record without arrays.

```rust
use nodenative::{Flex, Record, element, message};

#[element]
struct BookLevel { price: i64, qty: u64 }

#[message("md.Book", version = 1, arrays(levels: BookLevel))]
struct BookMsg { instrument_id: u64 }

let mut book = BookMsg::boxed(4);
book.read_json(r#"{"instrument_id":1,"levels":[{"price":100,"qty":5},{"price":99,"qty":6}]}"#)?;
assert_eq!(book.array(BookMsg::LEVELS)[1].qty, 6);
assert_eq!(book.to_csv(), r#"1,"[{""price"":100,""qty"":5},{""price"":99,""qty"":6}]""#);

let error = book.read_json(r#"{"levels":[{"price":1.5}]}"#).unwrap_err();
assert_eq!(error.to_string(), "levels[0].price: 1.5 is not an integer");
assert_eq!(book.read_json(r#"{"level":[]}"#).unwrap_err().to_string(), "level: no such field in md.Book");
# Ok::<(), nodenative::text::TextError>(())
```

| In | Read |
|---|---|
| JSON | Strict JSON (RFC 8259), an object. Keys that are not fields are refused. A time or a duration is a text, or an integer of nanoseconds. A float also reads an integer, and `"nan"`, `"inf"`, `"-inf"`. |
| CSV | One line, as `to_csv` writes it: the columns of `csv_header`, cells in quotes when they hold a comma, a quote or a line break (RFC 4180). An empty cell is 0, or no element. A line break at the end is ignored. |

Errors are a `TextError`: the path of the field and why, such as
`levels[2].price: 1.5 is not an integer`, `legs.0.exponent: x is not an integer` in a CSV, `i8: 128 doesn't fit in 1 byte`
or `name: a text of 9 bytes, at most 8`.

## Without the type

A node that sees records of any type, as `RawRecord`, has their `RecordInfo`: the functions of `nodenative::text` take
it with the bytes, and the symbol tables for the `SymbolIdOf` fields: `Some(&*ctx.symbol_tables())`, or `None` for IDs.
`format_duration`, `parse_duration`, `format_timestamp` and `parse_timestamp` are there too.

```rust
use nodenative::{Record, message, text};

#[message("md.Trade", version = 1)]
struct TradeMsg { price: i64, qty: u64 }

let trade = TradeMsg { price: 101, qty: 3 };
let (info, bytes) = (TradeMsg::INFO, trade.raw().bytes());
assert_eq!(text::pretty(info, bytes, None), "md.Trade{price: 101, qty: 3}");
assert_eq!(text::format_duration(90_000_000_000), "1.5m");
assert_eq!(text::parse_timestamp("1970-01-02"), Ok(86_400_000_000_000));
```

To read records of such a type, `RecordInfo::init_record(buffer, capacities)` makes an empty one in a buffer, with the
places and capacities of its arrays. `JsonRecords::parse(text)` reads a text of one record or of an array of them, once:
a request may bring either.

```rust
use nodenative::{Record, message, text};

#[message("md.Trade", version = 1)]
struct TradeMsg { price: i64, qty: u64 }

let records = text::JsonRecords::parse(r#"[{"price": 101}, {"qty": 1.5}]"#)?;
let info = TradeMsg::INFO;
let mut buffer = vec![0u64; info.required_size(&[]).unwrap() / 8];
let bytes: &mut [u8] = bytemuck::cast_slice_mut(&mut buffer);
info.init_record(bytes, &[]);
records.read(0, info, bytes, None)?;
assert_eq!(text::to_json(info, bytes, None), r#"{"price":101,"qty":0}"#);
assert_eq!(records.read(1, info, bytes, None).unwrap_err().to_string(), "qty: 1.5 is not an unsigned integer");
# Ok::<(), nodenative::text::TextError>(())
```

## MsgPrinter

A node of the engine that logs each message of some names on one line, in its text form: to watch a feed, or debug.

```yaml
nodes:
  - type: MsgPrinter
    name: printTrades
    thread: printer
    params:
      messages: [Trades, "/Book.*/"]
      format: json
      symbols: main
```

```text
INFO msg printer printTrades: BookUS, Trades (json)
INFO printTrades Trades AAPL: {"price":101,"qty":3}
INFO printTrades BookUS MSFT: {"instrument_id":1,"levels":[{"price":100,"qty":5}]}
```

| Param | Value |
|---|---|
| `messages` | message names, or regular expressions between slashes, as in a Disruptor |
| `format` | optional: `pretty` (default) or `json` |
| `symbols` | optional: the symbol table of the messages, to log the name of a symbol (`AAPL`) instead of its ID (`#12`). `-` is a message without symbol. A symbol that is not a `main` nor derived from it is logged as JSON. |
| `capacity` | optional: of its ring, in messages (default 4096) |

The publishers write each message into a ring, and the node formats and logs them on its thread, which publishes none
of these names: a publisher pays a copy, and waits only if the ring is full. The messages still in the ring at the stop
are logged. The start fails if no message name with a publisher matches. The level `INFO` of the target
`nodenative_engine::printer` turns the log off: the node then formats nothing.

`MsgPrinter::printed()` counts the messages taken from the ring, and `format(name, symbol, record)` gives the text of
a line, for tests.

## What doesn't compile

A field without a text form:

```compile_fail
use nodenative::message;

#[message("test.Wrong", version = 1)]
struct WrongMsg {
    price: u128,
}
```

`#[text]` on anything but a `[u8; N]`, `#[timestamp]` or `#[duration]` on anything but an `i64`:

```compile_fail
use nodenative::message;

#[message("test.Wrong", version = 1)]
struct WrongMsg {
    #[timestamp]
    time: u64,
}
```

An attribute on a field that has no text form:

```compile_fail
use nodenative::message;

#[message("test.Wrong", version = 1)]
struct WrongMsg {
    #[text]
    _name: [u8; 8],
}
```

## Different from the C++ version

| C++ | Rust | Why |
|---|---|---|
| `NN_FIELDS(OrderMsg, orderId, price, qty)` | Every field but those whose name starts with `_` | The macro sees the fields: none is forgotten, none is listed twice. |
| `char name[8]`, `NanoTimestamp`, `NanoDuration` | `#[text] [u8; 8]`, `#[timestamp] i64`, `#[duration] i64` | The fields stay numbers and bytes, as the layout is. |
| `bool`, enums | `u8`, `u32` | A record is `Pod`: not every byte is a valid `bool` or enum. |
| `OrderMsg::PrettyPrint(order)`, `FromJson(json, order)` | `order.pretty()`, `order.read_json(json)`, `OrderMsg::from_json(json)` | Methods of `Record`. |
| `std::invalid_argument` | `Result<_, TextError>`, with the path and the reason apart | |
| MsgPrinter formats on the thread that publishes | It formats on its own thread, from a ring | Logging costs a publisher a copy into the ring, not the text and the log. |
| MsgPrinter: a message without `NN_FIELDS` logs its size | Every record has a text form | The macros describe the fields. |
| `wrong JSON at 1: Missing a name for object member.` (rapidjson) | `wrong JSON at 1: expected a name in quotes` | Its own small reader: numbers stay text until the type of their field reads them. |
| The struct name in errors: `no such field in BookMsg` | The record's: `no such field in md.Book` | The name that configs and logs show. Elements and nested structs have their Rust name in both. |

The same: the texts of numbers (as `std::to_chars`: the shortest that reads back, ties to even, `1e+21`), of times and
durations, the order of the fields, the CSV columns and their quotes, which values are refused, and the reasons.
