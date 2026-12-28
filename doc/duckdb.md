# DuckDB

The crate `nodenative-duckdb` holds [tables](tables.md) in a database of [DuckDB](https://duckdb.org), and runs SQL over
them: `Database::add()` puts a table in, and `Database::query()` gives the result of a query as a table. It is the C API
of DuckDB 2.0.1, as in C++ nodenative: a database in memory, on one thread, that installs and loads no extension on its
own. `nodenative` has it as `nodenative::duckdb`, with the feature `duckdb`, on by default. In an engine, it holds the
tables of the config, and runs `Engine::query()` and the `sql` and `parquet` tables ([below](#in-the-engine)). The
node DuckDbPublisher writes messages into its tables ([Publisher](#publisher)).

```rust
use std::path::Path;

use nodenative::duckdb::Database;
use nodenative::table::parse_csv;

let mut database = Database::new()?;
database.add(&parse_csv("venues", "name,country\nXLON,GB\nXNYS,US\nXPAR,FR\n", b',', "venues.csv")?)?;
database.add(&parse_csv("fees", "venue,fee\nXLON,1.5\nXNYS,2\n", b',', "fees.csv")?)?;
let joined = database.query(
    "SELECT v.name, f.fee FROM venues v LEFT JOIN fees f ON f.venue = v.name WHERE v.country <> $1 ORDER BY v.name",
    Path::new(""),
    &["US"],
)?;
assert_eq!(joined.len(), 2);
assert_eq!((joined.to_text(0, 0), joined.to_text(0, 1)), ("XLON".to_owned(), "1.5".to_owned()));
assert!(joined.is_null(1, 1)); // XPAR has no fee
# Ok::<(), Box<dyn std::error::Error>>(())
```

- **`add(table)`** creates the table under its name, with `CREATE OR REPLACE TABLE`: a table of the same name is
  replaced. A table without columns is not added, since DuckDB has none.
- **`query(sql, dir, params)`** runs the SQL, its statements one after the other, and gives the result of the last one:
  a table without a name.
- **`dir`** is the folder of the relative paths of the files that the query reads (`read_csv('venues.csv')`,
  `'ticks.parquet'`). An empty path is the current folder. A file that the query writes (`COPY ... TO`) is relative to
  the current folder. It is DuckDB's `file_search_path`, set when `dir` changes, so that the ROLLBACK of a transaction
  that a statement aborted runs, with the `dir` of the statements before it: DuckDB runs nothing else then.
- **`params`** are the values of `$1`, `$2`...: texts that DuckDB casts to the types the query gives them. They are
  values, never SQL. Their count must be that of the query.
- **One thread at a time**: the methods take `&mut self`. A `Database` is `Send`, not `Sync`.

## In the engine

`add_to(&mut registry)` makes DuckDB the database of the engines of a registry, and `Registry::collect()` does it too
in a program that links the crate: through `nodenative` with the feature `duckdb`, or with `use nodenative_duckdb as
_;`. The first query opens a `Database` with the engine's tables, and a table added later goes in too. The `sql` and
`parquet` tables of the config are queries ([tables](tables.md#sql-and-parquet)):

```rust
use std::path::Path;

use nodenative::config::parse_yaml;
use nodenative::table::parse_csv;
use nodenative::{Engine, Registry};

let mut registry = Registry::new();
nodenative::duckdb::add_to(&mut registry)?; // Registry::collect() has it too
let mut engine = Engine::new(registry);
engine.add_table(parse_csv("venues", "name,country\nXLON,GB\nXNYS,US\n", b',', "venues.csv")?)?;
let config = "tables: [{ name: us, sql: \"SELECT name FROM venues WHERE country = 'US'\" }]";
engine.configure(&parse_yaml(config, "engine.yaml")?)?;
assert_eq!(engine.table("us")?.to_text(0, 0), "XNYS");
let gb = engine.query("SELECT name FROM venues WHERE country = $1", Path::new(""), &["GB"])?;
assert_eq!(gb.to_text(0, 0), "XLON");
# Ok::<(), Box<dyn std::error::Error>>(())
```

`Engine::query()` runs on the engine's thread. A node gets a `Queries` from `ctx.queries()`, which runs them from any
thread, one at a time, through a lock: queries are for the start and for tools, not for the path of messages.

## Publisher

The node `DuckDbPublisher` writes the messages of its names into tables of the engine's database: every message
(`append`), or the latest of each symbol (`latest`). `add_to()` registers it with the database. `Engine::query()` and
the `Queries` of the nodes read what it committed.

```yaml
threads:
  - { name: duck }                     # the node's own thread: it writes, the publishers don't wait
nodes:
  - type: DuckDbPublisher
    name: toDuck
    thread: duck                       # required
    params:
      messages:
        Executions: { mode: append }
        Positions: { table: md.positions, mode: latest }
        Fills: { table: fills, symbol: ticker, columns: { price: px, flow.max_qty: max_qty } }
      file: data/store.duckdb
      files: { path: 'data/{table}/{date}/{table}-{time}.parquet', every: 1h }
```

| Param | Does |
|---|---|
| `messages` | required: a map of message names to `{table, mode, symbol, columns}` |
| `table` | `name` or `schema.name`; the message name in lower case by default |
| `mode` | `append` (by default) or `latest` |
| `symbol` | the column of the symbol's name, `symbol` by default |
| `columns` | renames fields and adds [paths](tables.md#paths), as in [records into a table](tables.md#records-into-a-table) |
| `file` | a file of DuckDB, relative to the folder of the config, attached under its name without its extension: `store.positions`; the engine's database by default |
| `symbols` | the symbol table that names the symbols, `main` by default if the engine has it |
| `create` | creates the schemas and the tables that are not there (default true) |
| `capacity` | messages in the ring (default 4096) |
| `files` | the tables rolled into files of Parquet, CSV or JSON ([Files](#files)) |

The columns are those of a `RecordSchema`: the symbol's name, then a column for each value of the record (`price`,
`inner.x`, `levels.0`), then one for each path. A table that the node creates has the types of
[Types](#types) (`BIGINT`, `UBIGINT`, `DOUBLE`, `VARCHAR`, `TIMESTAMP_NS`, `INTERVAL`), and a `VARCHAR` for the
symbol: its primary key with `latest`, null without a symbol.

A table that exists may have its columns in another order, and more columns, which get their default. Its types may
differ too. A value goes into a `VARCHAR` as its text, and DuckDB casts the others: a signed integer into a `SMALLINT`
or a `HUGEINT`, an unsigned one into a `UINTEGER`, a number into a `DECIMAL` or a `FLOAT`, a time into a `TIMESTAMP` or
a `DATE`, a text into an `ENUM` that has it. The start fails, with the place of the message in the config, for:

- a column that is missing: `table trades has no column qty for message Trades`;
- a type that can't take its value: `table t: the column p (BLOB) can't take the field price (i64) of message
  Trades`. A list, a struct or a blob takes none, and a signed column no unsigned field: `the column id (INTEGER)
  can't take the field id (u64)`;
- a symbol column that is not a `VARCHAR`;
- a table of `latest` without a primary key, a unique constraint or a unique index of the symbol's column alone.

The node needs a thread of its own: its messages go into a ring on the threads of their publishers. On its thread it
takes what the ring has, puts the rows of each table into a batch by column, and hands the batch to an appender of
DuckDB by [chunks](#by-chunks). Then it commits. While it writes, the next batch gathers in the ring: batches grow when
DuckDB is slow, and a publisher only waits for a full ring.

- **append** writes every message, a row each.
- **latest** writes the latest message of each symbol in the batch with `INSERT ... ON CONFLICT (symbol) DO UPDATE`.
  This is an appender of DuckDB that runs that query over its rows. A message without a symbol has no row; it is
  counted in `dropped()`.
- **Each table** commits its batch on its own: a batch of two tables is two commits.
- **A batch that DuckDB refuses** is not written at all: a value beyond the range of its column, a constraint. It is
  logged once until another error, and its rows are counted in `failed()`. The next batch goes on.
- **The name of a symbol** is its `MainSymbol` name, when the table of `symbols` is that of `MainSymbol` or of a type
  derived from it. Otherwise it is the decimal ID, as for an ID that is not in the table.
- **`file`** is created if it is not there. Its tables last: a process that runs again appends to them. A file that the
  database has already, from a `sql` table for example, is taken as it is.
- **At the stop**, the node writes what is still in the ring.

`counters()` gives a `DuckDbCounters`, which any thread reads: `written()` (rows committed), `commits()`, `failed()`,
`dropped()`, and `files()` and `file_errors()` of [Files](#files). Read `written()` first: the others are then at least
those of the same batch. Not there yet, refused by the config: `fullDisruptorReport` and `fullDisruptorInterval`.

A commit costs DuckDB about 0.7 ms whatever the size of the batch, and about 3 ms with `latest`. A trade alone is in
its table about 0.8 ms after its publish. A batch of 4096 rows takes about 0.53 µs a row with `append`, and 1.3 µs
with `latest`: as C++ ([benchmarks](benchmarks.md#duckdb-publisher)). DuckDB is for the history and the queries, not
for the path of the messages: the node is on a thread of its own, and its batches grow under load.

### Files

`files` rolls the tables into files of Parquet, CSV or JSON, which other tools read without the engine:

```yaml
      files:
        path: data/{table}/{date}/{table}-{time}.parquet   # relative to the folder of the config
        every: 1h            # a file at the end of each hour of UTC: any duration, 15m, 1d
        rows: 1000000        # and one when a table has that many rows since its last file
        format: parquet      # parquet, csv or json; by default the extension of path (.jsonl, .ndjson: json)
```

- **The rows wait in their table** between two files. `append` writes all of them into a file and empties its table,
  in one transaction. `latest` writes all its rows, the latest value of each symbol, and keeps them. A table writes a
  file only when rows were written into it since its last file: no empty file, and no snapshot that didn't change.
- **The path** has `{table}` (required when the node writes several tables), `{date}` (`2026-12-28`) and `{time}`
  (`103000`): the start of the file, in UTC. With `every`, it is the start of its period: the file of the hour 10 is
  `...-100000.parquet`. Without, it is the time of its first row. A file is written as `path.tmp`, then renamed: a
  reader that lists `*.parquet` never sees a part of one. A name that is taken, by a file of an earlier run or another
  file of the same period, gets `-1`, `-2`... before its extension: no file is written over.
- **When**: at the end of each period of `every`, when a table has `rows` rows or more after a batch (a batch isn't
  split), and at the stop. Periods count from 1970-01-01 in UTC: `1h` ends at each hour, `1d` at midnight UTC. The
  node reads the clock 10 times a period, at most once a second and at least once a millisecond. With neither `every`
  nor `rows`, the only file of a table is the one of the stop.
- **A file that fails** is undone: a folder that can't be made, a full disk. The rows stay in the table, the error is
  logged once and counted in `file_errors()`, and the next file takes them. With `file`, the tables are in the .duckdb
  file: rows that a run couldn't write go into the first file of the next run.
- **Types**: Parquet's `INTERVAL` has milliseconds and none below 0, so a duration goes into Parquet as its
  nanoseconds, a `BIGINT`. CSV and JSON have DuckDB's text of an interval (`00:00:01.5`). A `TIMESTAMP_NS` keeps its
  nanoseconds in all three. A JSON file has an object per line.
- **Its cost**: the node's thread writes the file, and the messages wait in the ring meanwhile. A row costs about
  0.5 µs into Parquet, 0.7 µs into CSV and 0.9 µs into JSON: 51 ms, 74 ms and 93 ms for 102,400 trades of 12 columns
  ([benchmarks](benchmarks.md#duckdb-publisher)), as in C++. Give the ring the messages of a roll (`capacity`), or
  roll more often: at 100,000 messages a second, 5,100 messages gather while 100,000 rows go into Parquet.

The files are read back with DuckDB too: a `sql` table or `Engine::query()` with
`SELECT * FROM read_parquet('data/trades/*/*.parquet')`.

## Types

| Table | Into DuckDB | From DuckDB |
|---|---|---|
| `bool` | `BOOLEAN` | `BOOLEAN` |
| `int` | `BIGINT` | `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`, `UTINYINT`, `USMALLINT`, `UINTEGER` |
| `uint` | `UBIGINT` | `UBIGINT` |
| `float` | `DOUBLE` | `FLOAT`, `DOUBLE`, `HUGEINT`, `UHUGEINT`, `DECIMAL` |
| `string` | `VARCHAR` | `VARCHAR`, `ENUM` |
| `timestamp` | `TIMESTAMP_NS` | `TIMESTAMP`, `TIMESTAMP_S`, `TIMESTAMP_MS`, `TIMESTAMP_NS`, `TIMESTAMPTZ`, `DATE` (its midnight) |
| `duration` | `INTERVAL`, in microseconds | `INTERVAL` without months, `TIME` (since midnight) |

- **A duration loses its nanoseconds** below the microsecond, toward 0: DuckDB keeps microseconds.
- **A `HUGEINT` or a wide `DECIMAL`** becomes the closest `f64`: `DECIMAL(38, 1)` of `12345678901234567890.5` is
  `12345678901234569216`.
- **Other types** are refused: a list, a struct, a blob... A query casts them, to `VARCHAR` for example.
- **Two columns of one name** in a result are refused: `AS` renames one.

```rust
use std::path::Path;

use nodenative::duckdb::{Database, DuckError};

let mut database = Database::new()?;
let row = database.query("SELECT 12.34::DECIMAL(10, 2) AS d, TIME '10:00:01.5' AS t", Path::new(""), &[])?;
assert_eq!((row.to_text(0, 0), row.to_text(0, 1)), ("12.34".to_owned(), "600.025m".to_owned()));
let error = database.query("SELECT [1, 2] AS l", Path::new(""), &[]).unwrap_err();
assert!(matches!(error, DuckError::ColumnType(ref column) if column == "l"));
let error = database.query("SELECT DATE '3000-01-01' AS d", Path::new(""), &[]).unwrap_err();
assert_eq!(error.to_string(), "column d, row 1: more nanoseconds than an i64 holds");
# Ok::<(), Box<dyn std::error::Error>>(())
```

## Errors

`DuckError` names the table, the column or the row (from 1) of each error:

| Error | When |
|---|---|
| `Query` | DuckDB refuses the query: `Parser Error: ...`, `Catalog Error: Table with name none does not exist!` |
| `Add` | DuckDB refuses a table: `table v: Catalog Error: ...` (a view of its name) |
| `Params`, `Bind` | `the query has 2 parameters, and 1 values are given` |
| `ColumnType`, `TwoColumns` | A column of a result that a table can't have |
| `Months` | `column m, row 3001: an interval of months has no fixed duration` |
| `TooFar` | A timestamp before 1677 or after 2262, a date or an interval of more nanoseconds than an `i64` holds |
| `NotUtf8` | A text of a result that is not UTF-8 |
| `Nul`, `Folder` | A NUL in the SQL, in a name or in the folder; a folder that is not UTF-8 |
| `Open` | DuckDB doesn't open |

## By chunks

The rows go by chunks of DuckDB's vectors, 2048 rows, a column at a time, both ways. A column that DuckDB keeps as the
table does is copied as it is: `BIGINT`, `UBIGINT`, `DOUBLE` and `TIMESTAMP_NS` cells, and their bits of null, which
have the layout of [`validity()`](tables.md#kept-by-column). The others are converted cell by cell. A null cell of a
result is never read: DuckDB leaves anything in it. A table of 200000 rows takes about 300 ns a row each way: `add` as
fast as C++, `query` about 10% slower, because it checks that the texts are UTF-8
([benchmarks](benchmarks.md#duckdb)).

## The library

The crate `libduckdb-sys` downloads the shared library of DuckDB 2.0.1 from DuckDB's releases as it builds, once
per target folder (`target/duckdb-download`). `cargo run`, `cargo test` and `cargo bench` find it.

| Variable | Does |
|---|---|
| `DUCKDB_LIB_DIR`, `DUCKDB_INCLUDE_DIR` | The library of the system instead: its folder, and that of `duckdb.h` |
| `DUCKDB_DOWNLOAD_LIB=0` | No download: the library of `pkg-config` or `vcpkg` |
| `DUCKDB_STATIC` | Links a static library of `DUCKDB_LIB_DIR` |

A program run without cargo finds the library as the system's loader does: `DYLD_LIBRARY_PATH` on macOS,
`LD_LIBRARY_PATH` on Linux, the program's folder or `PATH` on Windows. On macOS, the build script of the program can
give it the folder of the program, where the library is copied:

```rust,no_run
// build.rs of the program
fn main() {
    println!("cargo:rustc-link-arg=-Wl,-rpath,@executable_path");
}
```

## Different from the C++ version

| C++ | Rust | Why |
|---|---|---|
| `Registry::setTableDatabase(factory)`, called by a build with DuckDB | `Registry::set_table_database::<Database>()`: `add_to()`, or `Registry::collect()` when the program links the crate | The engine has no FFI: the crate of DuckDB registers itself, as the nodes of `nodenative-net` do. |
| `engine().query()` from any thread | `Engine::query()` on the engine's thread; `ctx.queries()`, a `Queries` that any thread may use | An `Engine` stays on its thread. |
| `-DNNATIVE_DUCKDB=ON` (by default) | The feature `duckdb` of `nodenative` (by default) | A program without it neither downloads nor links DuckDB. |
| CMake downloads the library and checks its SHA-256 | `libduckdb-sys` downloads it from install.duckdb.org, without a check; `DUCKDB_LIB_DIR` takes one of the system | The archive of 2026-12-28 had the SHA-256 that GitHub gives for the release. |
| A text that is not UTF-8 refused as it goes into DuckDB: `table bad, row 2, column s: ...`; the texts of a result not checked | No check going in: a `String` is UTF-8. The texts of a result are checked: `column s, row 2: a text that is not UTF-8` | DuckDB's texts are UTF-8 only if those that the C API wrote were, and a `&str` that is not is undefined behaviour in Rust. An ASCII text is checked inline: 10 to 20 ns a row of 3 texts ([benchmarks](benchmarks.md#duckdb)). |
| A timestamp after 2262, a date or an interval too far overflows an `int64_t` (nodenative issue 112) | Refused: `column d, row 1: more nanoseconds than an i64 holds` | An overflow is undefined behaviour in C++, and a wrong timestamp. |
| `HUGEINT`: `upper * 2^64 + lower`, in `double` | `i128` to `f64` | Rounded once. |
| The `BIGINT`, `DOUBLE` and `BOOLEAN` vectors of a result copied whole | The cells of the rows with a value only | A null cell may hold anything: a `bool` that is not 0 or 1 is undefined behaviour in Rust. |
| A `CREATE` that fails: the error of DuckDB | `table t: ` before it | The error names the table. |
| `std::invalid_argument` | `DuckError`, a variant for each error | |
| `query(sql, dir, params)` of `std::string` | `query(&str, &Path, &[&str])` | A NUL in a text is refused: C strings end there. |
| `DuckDbPublisherNode`, in the engine's library | `DuckDbPublisher` of `nodenative-duckdb`, registered by `add_to()` or `Registry::collect()` | The engine has no FFI. |
| `written()`, `commits()`, `failed()`, `dropped()` of the node | The same of `counters()`, a handle | The node stays on its thread; the handle goes to any. |
| `latest` keeps a record for each ID in a vector of that length, and the IDs of changed symbols as `uint32_t` (nodenative issue 114) | By ID below the capacity of the table, other IDs in a map | Without a table an ID can be any number: `1 << 40` filled the memory, and an ID of 2^32 or more read another symbol's record. |
| A text field that is not UTF-8 fails its batch | Its bytes that are not UTF-8 become U+FFFD, and the row is written | A text of a record is read as `String::from_utf8_lossy` reads it ([records](records.md)). |
| The name of a symbol beyond the table: null | Its decimal ID | The row keeps its symbol. |
| A `symbols` table whose type has no `name` field is refused | Its decimal IDs | As without a table. |
| `fileErrors()` | `file_errors()` of `counters()` | Rust names. |
| Errors with C++ names: `maxQty`, `uint64_t` | Rust names: `max_qty`, `u64` | The names of the records. |
