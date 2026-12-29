//! SQL over the tables of nodenative, in DuckDB: a [`Database`] keeps tables ([`Database::add`]), and runs queries
//! over them whose results are tables ([`Database::query`]). It is the C API of DuckDB 2.0.1, as in C++ nodenative:
//! in memory, on one thread, and no extension installed or loaded on its own.
//!
//! The cells go by chunks of DuckDB's vectors, 2048 rows, a column at a time: those that DuckDB keeps as a table does
//! are copied as they are.
//!
//! | Table | Into DuckDB | From DuckDB |
//! |---|---|---|
//! | `bool` | BOOLEAN | BOOLEAN |
//! | `int` | BIGINT | TINYINT, SMALLINT, INTEGER, BIGINT, UTINYINT, USMALLINT, UINTEGER |
//! | `uint` | UBIGINT | UBIGINT |
//! | `float` | DOUBLE | FLOAT, DOUBLE, HUGEINT, UHUGEINT, DECIMAL |
//! | `string` | VARCHAR | VARCHAR, ENUM |
//! | `timestamp` | TIMESTAMP_NS | TIMESTAMP (and `_S`, `_MS`, `_NS`, `_TZ`), DATE (its midnight) |
//! | `duration` | INTERVAL, in microseconds | INTERVAL without months, TIME (since midnight) |
//!
//! Other types (a list, a struct, a blob...) are refused: a query casts them, to VARCHAR for example.
//!
//! [`add_to`] makes it the database of an engine's queries, and of its `sql` and `parquet` tables, as
//! `Registry::collect` does when a program names this crate (`use nodenative_duckdb as _;`). It registers the node
//! [`DuckDbPublisher`] too, which writes messages into the tables of that database.

mod append;
mod ffi;
mod files;
mod publisher;
mod result;

use std::error::Error;
use std::fmt;
use std::path::Path;
use std::sync::Arc;

use nodenative_core::table::Table;
use nodenative_engine::{Registry, RegistryError, TableDatabase};

pub use publisher::{DuckDbCounters, DuckDbPublisher};

/// What can go wrong with a [`Database`]: each error names the table, the column or the row
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DuckError {
    /// DuckDB doesn't open
    #[error("DuckDB: {0}")]
    Open(String),
    /// A table that doesn't go into DuckDB, with the error of DuckDB
    #[error("table {table}: {reason}")]
    Add { table: String, reason: String },
    /// The error of DuckDB for a query: `Parser Error: ...`, `Catalog Error: ...`
    #[error("{0}")]
    Query(String),
    /// A text that the C API can't take: `what` is `the query`, `the name of table t`...
    #[error("{what} has a NUL character")]
    Nul { what: String },
    /// A folder of [`Database::query`] that is not UTF-8
    #[error("the folder {0} is not UTF-8")]
    Folder(String),
    #[error("the query has {wanted} parameters, and {given} values are given")]
    Params { wanted: u64, given: usize },
    /// A parameter, from 1, that doesn't take its value
    #[error("can't bind the value of ${0}")]
    Bind(usize),
    /// A column of a result of a type that a table doesn't have
    #[error(
        "column {0} has a type that a table doesn't have (a list, a struct, a blob...): cast it, to VARCHAR for example"
    )]
    ColumnType(String),
    #[error("two columns {0} in the result: rename one (AS)")]
    TwoColumns(String),
    /// The row counts from 1
    #[error("column {column}, row {row}: an interval of months has no fixed duration")]
    Months { column: String, row: usize },
    /// A timestamp or a duration of more nanoseconds than an `i64` holds: before 1677 or after 2262. The row counts
    /// from 1.
    #[error("column {column}, row {row}: more nanoseconds than an i64 holds")]
    TooFar { column: String, row: usize },
    /// A text of a result that is not UTF-8. The row counts from 1.
    #[error("column {column}, row {row}: a text that is not UTF-8")]
    NotUtf8 { column: String, row: usize },
}

/// Tables in DuckDB, and the queries over them. See the [crate].
///
/// ```
/// use nodenative_core::table::parse_csv;
/// use nodenative_duckdb::Database;
///
/// let mut database = Database::new()?;
/// database.add(&parse_csv("venues", "name,country\nXLON,GB\nXNYS,US\n", b',', "venues.csv")?)?;
/// let us = database.query("SELECT name FROM venues WHERE country = $1", "".as_ref(), &["US"])?;
/// assert_eq!((us.len(), us.to_text(0, 0)), (1, "XNYS".to_owned()));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub struct Database {
    // Dropped in this order: the connection before its database, which other connections may share
    connection: ffi::Connection,
    database: Arc<ffi::Db>,
    /// The `file_search_path` that `query` set last on this connection (each connection has its own): set again for
    /// another folder only. In a transaction that a statement aborted, DuckDB runs nothing but its ROLLBACK.
    search: Option<String>,
}

// SAFETY: a database of DuckDB and its connection may be used by any thread, one at a time: the methods take
// `&mut self`
unsafe impl Send for Database {}

impl fmt::Debug for Database {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Database").finish_non_exhaustive()
    }
}

impl Database {
    /// An empty database, in memory
    pub fn new() -> Result<Self, DuckError> {
        let database = Arc::new(ffi::Db::open()?);
        Ok(Self { connection: ffi::Connection::new(&database)?, database, search: None })
    }

    /// Another connection to the same database, for another thread: it sees the same tables, and what the other
    /// commits
    pub fn connect(&self) -> Result<Self, DuckError> {
        let connection = ffi::Connection::new(&self.database)?;
        Ok(Self { connection, database: self.database.clone(), search: None })
    }

    /// Adds a table, by its name: one of this name is replaced. A table without columns is not added: DuckDB has none.
    pub fn add(&mut self, table: &Table) -> Result<(), DuckError> {
        append::add(&mut self.connection, table)
    }

    /// Runs a query, and returns its result, a table without a name. The relative paths of the files it reads are
    /// relative to `dir` (empty: the current folder); those of the files it writes (`COPY ... TO`) to the current
    /// folder. `params` are the values of its parameters `$1`, `$2`...: texts that DuckDB casts to the
    /// types the query gives them, values and never SQL.
    ///
    /// The folder is DuckDB's `file_search_path`, set when it changes: a query that sets it itself changes it for the
    /// next queries of the same `dir` too. In a transaction that a statement aborted, the ROLLBACK runs with the
    /// `dir` of the statements before it: DuckDB runs nothing else then.
    pub fn query(&mut self, sql: &str, dir: &Path, params: &[&str]) -> Result<Table, DuckError> {
        let dir = dir.to_str().ok_or_else(|| DuckError::Folder(dir.display().to_string()))?;
        if self.search.as_deref() != Some(dir) {
            let search = format!("SET file_search_path = {}", append::sql_quoted(dir, '\''));
            let search = ffi::c_text(&search, || format!("the folder {dir}"))?;
            self.connection.query(&search).map_err(DuckError::Query)?;
            self.search = Some(dir.to_owned());
        }
        if params.is_empty() {
            return self.execute(sql);
        }
        let sql = ffi::c_text(sql, || "the query".to_owned())?;
        let mut statement = self.connection.prepare(&sql).map_err(DuckError::Query)?;
        let wanted = statement.params();
        if wanted != params.len() as u64 {
            return Err(DuckError::Params { wanted, given: params.len() });
        }
        for (k, value) in params.iter().enumerate() {
            if !statement.bind_text(k as u64 + 1, value) {
                return Err(DuckError::Bind(k + 1));
            }
        }
        result::table_of(statement.execute().map_err(DuckError::Query)?)
    }

    /// Runs statements without parameters and without a folder of their own: the result of the last one
    pub(crate) fn execute(&mut self, sql: &str) -> Result<Table, DuckError> {
        let sql = ffi::c_text(sql, || "the query".to_owned())?;
        result::table_of(self.connection.query(&sql).map_err(DuckError::Query)?)
    }
}

/// The database of an engine
impl TableDatabase for Database {
    fn open() -> Result<Self, Box<dyn Error + Send + Sync>> {
        Ok(Self::new()?)
    }

    fn add(&mut self, table: &Table) -> Result<(), Box<dyn Error + Send + Sync>> {
        Ok(Self::add(self, table)?)
    }

    fn query(
        &mut self,
        sql: &str,
        dir: &Path,
        params: &[&str],
    ) -> Result<Table, Box<dyn Error + Send + Sync>> {
        Ok(Self::query(self, sql, dir, params)?)
    }
}

nodenative_engine::register_table_database!(Database);
nodenative_engine::register_node!(DuckDbPublisher);

/// Makes [`Database`] the database of the engines of a registry: of `Engine::query()`, and of the `sql` and `parquet`
/// tables; and adds the node type [`DuckDbPublisher`]
pub fn add_to(registry: &mut Registry) -> Result<&mut Registry, RegistryError> {
    registry.set_table_database::<Database>()?.add_node::<DuckDbPublisher>("DuckDbPublisher")
}
