# DuckDB

The crate `nodenative-duckdb` holds [tables](tables.md) in a database of [DuckDB](https://duckdb.org), and runs SQL over
them: `Database::add()` puts a table in, and `Database::query()` gives the result of a query as a table. It is the C API
of DuckDB 2.0.1, as in C++ nodenative: a database in memory, on one thread, that installs and loads no extension on its
own. `nodenative` has it as `nodenative::duckdb`, with the feature `duckdb`, on by default. In an engine, it holds the
tables of the config, and runs `Engine::query()` and the `sql` and `parquet` tables ([below](#in-the-engine)).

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
  the current folder.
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
