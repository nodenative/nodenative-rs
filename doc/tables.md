# Tables of reference data

Reference data is what an application reads at its start and doesn't change while it runs: venues, instruments, fees,
limits. The config loads it into tables, before the symbol tables and the nodes. A symbol table can take its symbols
from a table, and nodes read the tables from any thread.

```yaml
tables:
  - { name: venues, csv: ref/venues.csv }               # relative to the config file
  - { name: fees, json: ref/fees.jsonl, types: { fee: float } }
  - { name: mics, csv: ref/mics.csv, delimiter: ';', columns: { name: MIC, country: ISO } }
  - name: limits
    rows:                                               # in the config
      - { symbol: AAPL, max: 100, window: 1s }
      - { symbol: MSFT, max: 50 }
symbols:
  - { type: venue, capacity: 64, table: venues }        # a symbol per row
```

Each entry has a `name` and one format key. The reader of the format reads the key's value: a path, or the rows.
`columns` renames some columns, and `types` gives the type of some. The formats are in the registry: `csv`, `json`,
`rows`, `parquet` and `sql` are built in, the last two with [DuckDB](#sql-and-parquet), and an application adds others
(below).

## Formats

| Key | Value | Options |
|---|---|---|
| `csv` | A file: a header with the names of the columns, then a row per line. RFC 4180: a quoted cell may have the delimiter, `""` for a quote, and line breaks. An empty cell is null. | `delimiter`: one character, default `,` |
| `json` | A file: an array of objects, or an object per line (JSON lines). A key is a column. An object inside gives the columns `key.inner`, an array `key.0`, `key.1`... `null` and missing keys are null. | |
| `rows` | A list of maps in the config, read like the objects of `json` | |
| `parquet` | A Parquet file, read by DuckDB | |
| `sql` | A query of DuckDB over the tables above it, and files relative to the config file | |

## Columns and their types

A table has named columns, each of one type, and rows. A cell may be null. The types are `bool`, `int` (`i64`), `uint`
(`u64`, for the values above `i64::MAX`), `float` (`f64`), `string`, `timestamp` and `duration` (nanoseconds, `i64`).

A reader that doesn't know the types, such as `csv`, gives each column the type of its values (`TableBuilder`):

- Integers make an `int` column, or `uint` above `i64::MAX`. With a number that is not an integer, the column is
  `float`.
- `true` and `false` make a `bool` column.
- Anything else makes a `string` column, where the numbers keep their text.
- A cell of a CSV is a number when it has the form of one, without a leading 0: `007` stays a text. A text of JSON or of
  the config (quoted in YAML) stays a text.

`columns: { field: column }`, optional, renames columns after the reader, for a file whose header someone else chose:
`{ price: px }` names the column `px` `price`. The others keep their name. The map applies at once, so `{ a: b, b: a }`
swaps two names. A column that the table doesn't have, or two columns of one name after it, fail the start. `types`
sees the new names.

`types: { column: type }` converts a column after the reader and `columns`. Texts are parsed (`2025-12-20T10:00:00Z`,
`1.5s`), and numbers are converted when they fit. A cell that doesn't convert fails the start, with its row and column:

```text
engine.yaml:3:55: table fees, row 3, column fee: n/a doesn't convert to float
engine.yaml:2:26: table venues: ref/venues.csv:7: 2 cells, the header has 3
```

## Reading a table

The tables don't change after the start, so any thread reads them without a lock. `ctx.table("limits")` in a node, or
`engine.table("limits")`, gives an `Arc<Table>`. `cell(row, column)` gives a `Cell` of the type of its column, and
`to_text()` its text as in a CSV. Over HTTP, the plugin [Table](http.md#table) answers the queries of its config.

```rust
use nodenative::config::parse_yaml;
use nodenative::table::{Cell, ColumnType};
use nodenative::{Engine, Registry};

let config = parse_yaml(
    "tables:
       - name: limits
         rows:
           - { symbol: AAPL, max: 100, window: 1s }
           - { symbol: MSFT, max: 50 }
         types: { window: duration }",
    "engine.yaml",
)?;
let mut engine = Engine::new(Registry::new());
engine.configure(&config)?;
let limits = engine.table("limits")?;
let window = limits.find("window").unwrap();
assert_eq!(limits.columns()[window].column_type(), ColumnType::Duration);
assert_eq!(limits.cell(0, window), Cell::Duration(1_000_000_000));
assert_eq!(limits.cell(1, window), Cell::Null);
assert_eq!(limits.to_text(1, limits.find("max").unwrap()), "50");
# Ok::<(), Box<dyn std::error::Error>>(())
```

### Kept by column

A table keeps its cells by column. A column is a vector of the type it keeps, and a bit per row for its null cells:

| Column | Keeps |
|---|---|
| `bool` | `bool`, 1 byte |
| `int`, `timestamp`, `duration` | `i64`: the nanoseconds of a `timestamp` or a `duration` |
| `uint` | `u64` |
| `float` | `f64` |
| `string` | the bytes of its texts one after the other, and where each starts and ends |

A text costs its bytes and 16: no `String`, and no allocation of its own.

`cells::<T>(column)` gives the cells of a column in the type it keeps: a slice, or `TextCells` for `str`. It refuses
another type. `null_count(column)` counts the null cells, and `validity(column)` gives their bits: 1 for a value, as in
Arrow and DuckDB, and empty when the column has no null. A null cell has `false`, 0 or `""`.

```rust
use nodenative::table::parse_csv;

let trades = parse_csv("trades", "price,qty,venue\n1.5,10,XNAS\n2.5,,XLON\n", b',', "trades.csv")?;
let prices = trades.cells::<f64>(trades.find("price").unwrap())?;
assert_eq!(prices.iter().sum::<f64>(), 4.0);
let qty = trades.find("qty").unwrap();
assert_eq!(trades.cells::<i64>(qty)?, [10, 0]);
assert_eq!((trades.null_count(qty), trades.validity(qty)), (1, &[0b01][..])); // row 1 is null
let venues = trades.cells::<str>(trades.find("venue").unwrap())?;
assert_eq!(venues.iter().collect::<Vec<_>>(), ["XNAS", "XLON"]);
assert_eq!(
    trades.cells::<f64>(qty).unwrap_err().to_string(),
    "table trades: column qty is int, not kept as f64"
);
# Ok::<(), Box<dyn std::error::Error>>(())
```

A reader of a format kept by column fills a table the same way: `add_rows(count)`, then
`set_cells::<T>(column, first, values, valid)` copies a run of cells and their bits
([benchmarks](benchmarks.md#tables)).

## Rows as records

`table.rows::<T>()` reads the rows into records, with a `RowReader`. Each field comes from the column of its name in a
CSV: `price`, `inner.x`, `levels.0`. In a symbol, the fields of its parents also go without the name of the parent's
field: `name` for `h.name`, also for a parent of a parent. The cell is converted to the type of the field: a text is
parsed as in a CSV, and a number must fit. A null cell leaves the default of the field: 0 in a symbol, which has no
defaults ([versions](records.md#versions)), `SymbolId::UNDEFINED` in a `SymbolIdOf`. Columns without a field are
ignored; a field without a column is an error. Records with arrays are refused. A wrong cell gives its place: table,
row and column. A row of 8 columns takes about 100 ns, as in C++ ([benchmarks](benchmarks.md#tables)).

```rust
use nodenative::config::parse_yaml;
use nodenative::{Engine, MainSymbol, Registry, message, symbol};

#[message("risk.Limit", version = 1)]
struct LimitMsg {
    #[text]
    symbol: [u8; 8],
    max: i64,
    #[duration]
    window: i64,
}

#[symbol("venue", version = 1)]
struct VenueSym {
    #[parent]
    h: MainSymbol,
    lot_size: u32,
    _pad0: u32,
}

let config = parse_yaml(
    "tables:\n\
     - { name: limits, rows: [{ symbol: AAPL, max: 100, window: 1s }, { symbol: MSFT, max: 50 }] }\n\
     - { name: venues, rows: [{ name: XNAS, lot_size: 100 }, { name: XLON, lot_size: 1 }] }\n\
     symbols:\n\
     - { type: venue, capacity: 64, table: venues }",
    "engine.yaml",
)?;
let mut registry = Registry::new();
registry.add_symbol::<VenueSym>()?;
let mut engine = Engine::new(registry);
engine.configure(&config)?;

let limits: Vec<LimitMsg> = engine.table("limits")?.rows()?;
assert_eq!((limits[0].max, limits[0].window, limits[1].window), (100, 1_000_000_000, 0));

let venues = engine.symbol_table::<VenueSym>()?;
let xlon = venues.store().find_text("XLON").unwrap();
assert_eq!(venues.at(xlon).lot_size, 1);
# Ok::<(), Box<dyn std::error::Error>>(())
```

## Records into a table

The way back: `RecordSchema` gives the columns that the records of a type fill in a table, for the nodes that write
records into the tables of other formats (PostgreSQL, DuckDB, kdb+). First a column of the symbol's name, if the node
has one; then a column for each value of the record, as in a CSV (`price`, `inner.x`, `levels.2`, without the arrays of
a vector record). The map `columns: {field: column}` of the node renames them, all at once: `{a: b, b: a}` swaps two
columns. A field of a symbol's parent goes by its short name too, and an element by `levels[2]` or `levels.2`.

A column has the type of its values: `int` or `uint`, by the sign of the field; `float`; `string` for a text and for the
name of the symbol of a `SymbolIdOf`; `timestamp`; `duration`. `set_type()` gives it another type that takes them
converted: a `string` any value (its text, as in a CSV), a `float` a number, an `int` an unsigned integer of up to 4
bytes, a time or a duration (nanoseconds), a `uint` the ID of a symbol. Another type can't take them: `the column big
(int) can't take the field big (u64)`.

`append(&mut table, rows)` adds a row for each record, then sets their cells column by column: a loop for each column,
without a call for each cell ([benchmarks](benchmarks.md#records-into-a-table)). A `SymbolIdOf` of
`SymbolId::UNDEFINED`, or of a symbol that its table doesn't have, is null. Each symbol type of a `SymbolIdOf` field
needs a table: `message Order: the column venue names symbols of test.Venue, which have no table here`.

```rust
use nodenative::table::{Cell, ColumnType, RecordSchema, SchemaRow};
use nodenative::{Record, message};

#[message("md.Trade", version = 1)]
struct TradeMsg {
    #[text]
    venue: [u8; 8],
    qty: u32,
    _pad0: u32,
    price: f64,
}

let mut schema =
    RecordSchema::new(TradeMsg::INFO, &[("qty", "quantity")], &Vec::new(), "message md.Trade", Some("symbol"))?;
schema.set_type(1, ColumnType::Int)?; // quantity: a u32 fits an int
let mut table = schema.table("trades");
let trade = TradeMsg { venue: *b"XNAS\0\0\0\0", qty: 100, _pad0: 0, price: 1.5 };
let record = bytemuck::bytes_of(&trade);
schema.append(&mut table, &[SchemaRow { symbol: Some("AAPL"), record }, SchemaRow { symbol: None, record }]);
assert_eq!(table.columns().iter().map(|c| c.name()).collect::<Vec<_>>(), ["symbol", "venue", "quantity", "price"]);
assert_eq!((table.cell(0, 0), table.cell(1, 0)), (Cell::Text("AAPL"), Cell::Null));
assert_eq!(table.cell(1, 2), Cell::Int(100));
# Ok::<(), Box<dyn std::error::Error>>(())
```

### Paths

A key of `columns` that is not a field is a path (`FieldPath`). It adds a column after those of the fields, in the order
of the map:

- a field of a struct, `inner.x`, or an element of a fixed array, `levels[2]`;
- an element of an array of a vector record, `legs[1].qty`;
- a field of the symbol that a `SymbolIdOf` names, `flow.max_qty`, through several, `option.underlying.lot_size`, and
  in the arrays of the symbol, `flow.limits[1].qty`; the fields of its parents go without their names, `flow.name`;
- all the elements of one array, `legs[].qty`: a JSON array in a `string` column, `[20,30]`.

A path is null where its value isn't there: an index past the elements of the array, a `SymbolIdOf` without a symbol,
a field of a level that the symbol hasn't filled yet. In a JSON array, such an element is `null`. A path that the
records don't have fails: `columns: message trading.Basket: flow has no field nope`.

A path reads the version of a symbol that is there when it gets to it: a version never changes, so `append()` can run
on any thread while others fill the symbols. Records with 2 columns and 3 paths take about 280 ns a row
([benchmarks](benchmarks.md#paths)).

```rust
use std::sync::Arc;

use nodenative::table::{Cell, RecordSchema, SchemaRow};
use nodenative::{Flex, MainSymbol, Record, SymbolIdOf, SymbolStore, SymbolTable, element, message, symbol};

#[symbol("risk.Flow", version = 1)]
struct FlowSym {
    #[parent]
    h: MainSymbol,
    max_qty: i64,
}

#[element]
struct Leg {
    qty: i64,
}

#[message("trading.Basket", version = 1, arrays(legs: Leg))]
struct BasketMsg {
    flow: SymbolIdOf<FlowSym>,
}

let flows = Arc::new(SymbolStore::new(FlowSym::INFO, 16, &[])?);
let f1 = SymbolTable::<FlowSym>::new(flows.clone())?.get_index(&FlowSym { h: MainSymbol::new("F1")?, max_qty: 500 })?;
let mut basket = BasketMsg::boxed(4);
basket.flow = SymbolIdOf::new(f1);
basket.array_mut(BasketMsg::LEGS).push(Leg { qty: 20 }).unwrap();
basket.array_mut(BasketMsg::LEGS).push(Leg { qty: 30 }).unwrap();

let columns = [("flow.max_qty", "max_qty"), ("legs[].qty", "qtys")];
let tables = vec![flows];
let schema = RecordSchema::new(<Flex<BasketMsg>>::INFO, &columns, &tables, "message trading.Basket", None)?;
let mut table = schema.table("baskets");
schema.append(&mut table, &[SchemaRow { symbol: None, record: basket.raw().bytes() }]);
assert_eq!(table.columns().iter().map(|c| c.name()).collect::<Vec<_>>(), ["flow", "max_qty", "qtys"]);
assert_eq!((table.cell(0, 0), table.cell(0, 1)), (Cell::Text("F1"), Cell::Int(500)));
assert_eq!(table.cell(0, 2), Cell::Text("[20,30]"));
let nope = [("flow.nope", "c")];
let error = RecordSchema::new(<Flex<BasketMsg>>::INFO, &nope, &tables, "message trading.Basket", None).unwrap_err();
assert_eq!(error.to_string(), "columns: message trading.Basket: flow has no field nope");
# Ok::<(), Box<dyn std::error::Error>>(())
```

## Symbols from a table

`table:` in a symbol table of the config adds a symbol for each row, with `RowReader`: `name` gives the name of a
`MainSymbol`. Two rows of one symbol, or more rows than the capacity, fail the start. Symbol types with arrays can't
come from a table yet. In code, `add_symbols(&store, &table, tables)` does the same.

A [`SymbolIdOf`](symbols.md#a-symbol-in-a-field-symbolidof) column names a symbol of a table declared before it, by its
text: an option names its underlying stock by name, from a table loaded after the stocks. A number is an ID, and a null
cell is `SymbolId::UNDEFINED`.

## In code

`engine.add_table(table)` adds a table made in code: with `parse_csv()`, `parse_json_rows()`, a `TableBuilder`, or a
`Table` filled cell by cell. `engine.load_table(entry)` reads an entry of the config, and `table_from_config()` is the
reader of `rows`.

```rust
use nodenative::table::{Cell, parse_csv};
use nodenative::{Engine, Registry};

let mut engine = Engine::new(Registry::new());
engine.add_table(parse_csv("venues", "mic,tick\nXNAS,0.01\nXLON,0.5\n", b',', "venues.csv")?)?;
assert_eq!(engine.table("venues")?.cell(1, 1), Cell::Float(0.5));
assert_eq!(engine.table("fees").unwrap_err().to_string(), "no table fees: the tables are venues");
# Ok::<(), Box<dyn std::error::Error>>(())
```

## SQL and Parquet

With [DuckDB](duckdb.md#in-the-engine) in the registry, every table is also a table of DuckDB, under its name. A query
reads them, and files with the functions of DuckDB (`read_parquet`, `read_csv`, `read_json`). Its relative paths are
relative to the config file:

```yaml
tables:
  - { name: venues, csv: ref/venues.csv }
  - { name: ticks, parquet: ref/ticks.parquet }
  - name: listed                    # from the two tables above
    sql: >
      SELECT v.name, v.lotSize, t.tick FROM venues v JOIN ticks t ON t.venue = v.name
      WHERE v.country <> 'FR'
symbols:
  - { type: venue, capacity: 64, table: listed }
```

- **The database** is that of the registry: `nodenative::duckdb::add_to(&mut registry)`, or `Registry::collect()` in a
  program with the feature `duckdb` of `nodenative`, on by default. Without one, the `parquet` and `sql` tables and
  `Engine::query()` fail: `SQL and Parquet need DuckDB: ...`.
- **The first query opens it**, with the tables there are. A table added later goes in too, or fails `add_table()` if
  DuckDB refuses it: DuckDB's names are not case-sensitive, so the columns `a` and `A` are one too many.
- **`engine.query(sql, dir, params)`** gives the result of a query as a table without a name, which is not added.
  `params` are the values of `$1`, `$2`...: texts that DuckDB casts, never SQL.
- **A node** queries with `ctx.queries()`: a `Queries` that any thread may use, one query at a time. Queries are for
  the start and for tools, not for the path of messages.

## Adding a format

A format is a reader, registered with the key that names it in an entry, and the other keys of the entry it reads:

```rust
use std::error::Error;
use nodenative::config::parse_yaml;
use nodenative::table::{Table, TableBuilder};
use nodenative::{Engine, Registry, TableSource};

/// `{ name: words, words: ref/words.txt, column: word }`: a row per word of a file
fn read_words(source: &TableSource<'_>) -> Result<Table, Box<dyn Error + Send + Sync>> {
    let column: String = source.entry.get("column").map_or(Ok("word".into()), |value| value.to())?;
    let text = "a b"; // source.read_file()?: the value as a path, relative to the config file
    let mut builder = TableBuilder::new(source.name);
    for word in text.split_whitespace() {
        let mut row = builder.add_row();
        let index = row.column(&column);
        row.set_text(index, word);
    }
    Ok(builder.finish())
}

let mut registry = Registry::new();
registry.add_table_format("words", read_words, &["column"])?; // or register_table_format!("words", read_words, ["column"]);
let mut engine = Engine::new(registry);
engine.configure(&parse_yaml("tables: [{ name: w, words: ref/w.txt, column: x }]", "engine.yaml")?)?;
assert_eq!(engine.table("w")?.len(), 2);
# Ok::<(), Box<dyn std::error::Error>>(())
```

An error of the reader fails the start, with the location of the format's value in the config and the name of the
table. A `ConfigError` keeps its own location: the reader found the wrong value.

## Different from the C++ version

| C++ | Rust | Why |
|---|---|---|
| `boolean()`, `integer()`, `number()`, `text()` | `cell()`, a `Cell` enum | One getter, and a `match` that the compiler checks. |
| `setInt()`... throw for another type | `set(row, column, Cell)` returns a `Result` | Also sets a cell to null. |
| `TableBuilder::setInt(column, v)` | `builder.add_row()` gives a `RowBuilder` | A cell set before the first row doesn't compile. |
| `RecordSchema(info, columns, tables, what, location, symbolColumn)` takes the map of the config, and throws a `ConfigError` with its place | `RecordSchema::new(info, &[(field, column)], &tables, what, symbol_column)` returns a `TableError` | The core has no config: the node that reads the map adds the place. |
| `FieldPath` copies the symbols it reads into buffers of its own: `append()` from one thread at a time | It reads the version of a symbol, which never changes: any thread | A fill writes a new version of the symbol ([symbols](symbols.md#filling-the-levels)). |
| In a path, the parent of a symbol is its field `h`: `flow.name` for `flow.h.name` | The parent is the first field of a derived symbol, whatever its name | As `RowReader`. |
| The C++ types in the errors: `uint64_t`, `char[4]`, `NanoTimestamp` | The Rust types: `u64`, `[u8; 4]`, `#[timestamp] i64` | |
| A `bool` field, and the columns that take it | No `bool` field: a record has a `u8` | |
| `cells<T>(column)` gives a `ColumnCells<T>`, read with loads that need no alignment | `cells::<T>(column)?` gives a `&[T]`, or `TextCells` for `str` | A slice: its loops lose their bounds checks. A column that keeps the bytes of a kdb+ message can come with kdb+. |
| `cells<T>()`, `setCells<T>()` throw `std::logic_error` for another type | They return `TableError::NotKeptAs` | |
| Texts are `std::string_view`s of blocks of 64 KiB | The texts of a column in one `String`, and the start and end of each; copied to their size once a reader is done | Positions, not pointers: a table moves without fixing them. A `realloc` to less keeps the whole block on macOS. |
| `engine().query()` from any thread | `engine.query()` on the engine's thread; `ctx.queries()` on any | An `Engine` stays on its thread: a node keeps a `Queries`. |
| A build without DuckDB (`-DNNATIVE_DUCKDB=OFF`) | A registry without a database: `nodenative::duckdb::add_to()` or `Registry::collect()` adds DuckDB | The engine has no FFI: the crate of DuckDB registers itself, as the nodes of `nodenative-net` do. |
| `RowReader(table, info)`, `table.rows<T>()` | `RowReader::new(&table, info)?`, `table.rows::<T>()?` | The fields of any parent go by their short name, the parent's field needs no name `h`. |
| `NN_REGISTER_TABLE_FORMAT(xml, &readXml, "root")` | `register_table_format!("xml", read_xml, ["root"])` | The readers return a `Result`. |
| Formats in the order they are registered | By name | The linker decides the order of the registrations: the errors list the formats in the same order everywhere. |
| JSON errors of rapidjson: `Invalid value. (offset 10)` | `wrong JSON at 10: expected a value` | The JSON reader of `nodenative-core`. |
| A format may be named `columns` | Refused when registered | `name`, `columns` and `types` are keys of every table. |
