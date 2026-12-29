//! DuckDbPublisher: the messages of some names into tables of DuckDB, by chunks, on a thread of its own. See
//! `doc/duckdb.md`.

use std::any::Any;
use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::CStr;
use std::fmt::{self, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use nodenative_config::{ConfigError, Kind, Value};
use nodenative_core::table::{ColumnType, RecordSchema, SchemaRow, Table};
use nodenative_core::{MainSymbol, MsgSymbols, Record, SymbolId, SymbolStore, SymbolTables};
use nodenative_engine::{Node, NodeContext, NodeResult, NodeRing, Queries, RingMessage, RingStart};
use serde::Deserialize;
use serde::de::IgnoredAny;
use tracing::{info, warn};

use crate::Database;
use crate::append::{append_rows, chunk_of, sql_quoted, sql_type, type_id};
use crate::ffi::{Appender, Chunk, c_text};
use crate::files::{Clock, Files};

/// The rows of a query appender, in its SQL
const ROWS: &CStr = c"nn_rows";

/// Writes the messages of its names into tables of DuckDB: every message (`append`), or the latest of each symbol
/// (`latest`). The tables are in the engine's database, where `Engine::query()` reads them, or in a file attached to
/// it. A message goes into a ring on the thread of its publisher; the node's thread takes what the ring has, puts the
/// rows of each table into a batch by the columns of a [`RecordSchema`], hands the batch to an appender of DuckDB by
/// chunks, and commits it. With `files`, the tables roll into files of Parquet, CSV or JSON. See `doc/duckdb.md`.
///
/// ```yaml
/// - type: DuckDbPublisher
///   name: toDuck
///   thread: duck                         # required
///   params:
///     messages:
///       Executions: { mode: append }     # table: the name in lower case
///       Positions: { table: md.positions, mode: latest, symbol: ticker, columns: { price: px } }
///     file: data/store.duckdb            # optional: the tables in this file, attached as `store`
///     symbols: main                      # optional: the symbol table that names the rows
///     create: true                       # optional: creates the tables that are not there
///     capacity: 4096                     # optional: messages in the ring
///     files: { path: 'data/{table}/{date}/{table}-{time}.parquet', every: 1h, rows: 1000000 }   # optional
/// ```
pub struct DuckDbPublisher {
    name: String,
    thread: String,
    entries: Vec<Entry>,
    file: Option<AttachedFile>,
    files: Option<Files>,
    create: bool,
    capacity: usize,
    /// That names the symbols of the rows, if the type is that of `MainSymbol`, else the IDs
    store: Option<Arc<SymbolStore>>,
    tables: Arc<dyn SymbolTables + Send + Sync>,
    ring: NodeRing,
    queries: Queries,
    /// From the start to the stop
    running: RefCell<Option<Writer>>,
    counters: DuckDbCounters,
    /// Logged once until another
    last_error: RefCell<String>,
}

/// The counters of a [`DuckDbPublisher`], which any thread may read: from [`DuckDbPublisher::counters`]. The node's
/// thread adds to them after each batch.
#[derive(Clone, Debug, Default)]
pub struct DuckDbCounters(Arc<Counts>);

/// On a cache line of their own: the node's thread writes them, other threads read them
#[derive(Debug, Default)]
#[repr(align(128))]
struct Counts {
    written: AtomicU64,
    commits: AtomicU64,
    failed: AtomicU64,
    dropped: AtomicU64,
    files: AtomicU64,
    file_errors: AtomicU64,
}

impl DuckDbCounters {
    /// Rows committed. Read first: then the other counters are at least those of the same batch.
    pub fn written(&self) -> u64 {
        self.0.written.load(Ordering::Acquire)
    }

    /// Batches committed: one for each table of a batch
    pub fn commits(&self) -> u64 {
        self.0.commits.load(Ordering::Acquire)
    }

    /// Rows of the batches that DuckDB refused
    pub fn failed(&self) -> u64 {
        self.0.failed.load(Ordering::Acquire)
    }

    /// Messages of `latest` without a symbol: no row
    pub fn dropped(&self) -> u64 {
        self.0.dropped.load(Ordering::Acquire)
    }

    /// Files written: one for each table that rolled
    pub fn files(&self) -> u64 {
        self.0.files.load(Ordering::Acquire)
    }

    /// Rolls that failed: their rows wait for the next one
    pub fn file_errors(&self) -> u64 {
        self.0.file_errors.load(Ordering::Acquire)
    }

    /// A batch of `rows` committed: `written` last
    fn committed(&self, rows: u64) {
        add(&self.0.commits, 1);
        add(&self.0.written, rows);
    }
}

/// Adds to a counter that only the node's thread writes: no read-modify-write
fn add(counter: &AtomicU64, count: u64) {
    counter.store(counter.load(Ordering::Relaxed) + count, Ordering::Release);
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    #[serde(rename = "messages")]
    _messages: IgnoredAny,
    #[serde(rename = "file", default)]
    _file: Option<IgnoredAny>,
    #[serde(rename = "files", default)]
    _files: Option<IgnoredAny>,
    symbols: Option<String>,
    #[serde(default = "yes")]
    create: bool,
    #[serde(default = "default_capacity")]
    capacity: usize,
}

fn yes() -> bool {
    true
}

fn default_capacity() -> usize {
    4096
}

/// `mode` of a message
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Mode {
    /// Every message, a row each
    #[default]
    Append,
    /// The latest message of each symbol
    Latest,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EntryParams {
    table: Option<String>,
    #[serde(default)]
    mode: Mode,
    symbol: Option<String>,
    #[serde(rename = "columns", default)]
    _columns: Option<IgnoredAny>,
}

/// A message of `messages`, and its table
struct Entry {
    message: String,
    /// Its entry in the config, for the errors
    value: Value,
    /// As configured: `md.positions`
    table: String,
    /// Empty: `main`
    schema: String,
    relation: String,
    mode: Mode,
    symbol: String,
    /// `columns: {field: column}`, in its order
    columns: Vec<(String, String)>,
}

/// `file`: a file of DuckDB, attached to the engine's database
struct AttachedFile {
    path: PathBuf,
    /// The name of the file without its extension: its tables are `catalog.table`
    catalog: String,
    value: Value,
}

/// What the node runs from the start to the stop. Its drop drops the appenders of the tables before the connection
/// that they use.
struct Writer {
    ring: RingStart,
    /// By kind of frame
    tables: Vec<TableWriter>,
    /// The names of the symbols of a batch
    names: String,
    database: Database,
    /// With `files` and `every`
    clock: Option<Clock>,
}

/// The table of a message, and the rows that wait for the next batch
struct TableWriter {
    target: Target,
    columns: RecordSchema,
    /// The rows of a batch, by column
    batch: Table,
    chunk: Chunk,
    /// `None` after a batch that failed: another one for the next batch
    appender: Option<Appender>,
    // append: the records of the batch, each from a word, as the ring gives them, and the symbol of each
    words: Vec<u64>,
    staged: Vec<Staged>,
    latest: Latest,
    // files: the rows committed since the last file, the start of the next file, the columns that COPY takes
    unrolled: u64,
    file_start: i64,
    copied: String,
}

/// latest: the record of each symbol, and the symbols that changed since the last batch
struct Latest {
    /// By ID, below `by_id`: the IDs of the node's table, from 0 to its capacity
    cells: Vec<Kept>,
    by_id: u64,
    /// Those of the other IDs: without a table, an ID can be any number
    others: HashMap<u64, Kept>,
    dirty: Vec<SymbolId>,
}

/// The latest record of a symbol
#[derive(Default)]
struct Kept {
    words: Vec<u64>,
    size: usize,
    dirty: bool,
}

impl Drop for Writer {
    fn drop(&mut self) {
        self.tables.clear();
    }
}

struct Staged {
    word: usize,
    size: usize,
    symbol: SymbolId,
}

/// Where the rows of a message go
struct Target {
    message: String,
    /// As configured
    table: String,
    /// `"catalog"."schema"."relation"`
    quoted: String,
    /// Empty: the engine's database
    catalog: String,
    /// Empty: `main`
    schema: String,
    relation: String,
    mode: Mode,
    symbol: String,
}

impl Node for DuckDbPublisher {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let info = ctx.info().clone();
        let Some(thread) = info.thread.clone() else {
            let error = format!(
                "a {} writes from a thread of its own, not one that publishes its messages: give the node a thread",
                info.node_type
            );
            return Err(info.config.error(error).into());
        };
        let params =
            info.config.get("params").cloned().unwrap_or_else(|| Value::new(Kind::Map(Vec::new()), None));
        for later in ["fullDisruptorReport", "fullDisruptorInterval"] {
            if let Some(value) = params.get(later) {
                return Err(value.error(format!("{later} is not there yet")).into());
            }
        }
        let messages = params.get("messages").ok_or_else(|| params.error("messages: the names to write"))?;
        let Params { symbols, create, capacity, .. } = params.to()?;
        let entries = entries(messages)?;
        let file = params.get("file").map(attached).transpose()?;
        let files = params.get("files").map(|files| Files::new(files, entries.len())).transpose()?;
        let store = match &symbols {
            Some(name) => Some(ctx.symbol_store(name)?),
            None => ctx.symbol_store(MainSymbol::INFO.name).ok(),
        };
        let names =
            entries.iter().map(|entry| Value::new(Kind::String(entry.message.clone()), None)).collect();
        let names = Value::new(Kind::List(names), messages.location.clone());
        let ring = ctx.ring(&names, capacity, MsgSymbols::table_or_any(store.as_ref()))?;
        ctx.poll_input_due(Self::step, Self::next_tick);
        Ok(Self {
            name: info.name.clone(),
            thread,
            entries,
            file,
            files,
            create,
            capacity,
            store,
            tables: ctx.symbol_tables(),
            ring,
            queries: ctx.queries(),
            running: RefCell::new(None),
            counters: DuckDbCounters::default(),
            last_error: RefCell::new(String::new()),
        })
    }

    /// On the node's thread, as the writes: a table that can't take its messages fails the start
    fn pre_start_receive(&self) -> NodeResult {
        let ring = self.ring.take().ok_or("the start gives the ring")?;
        for entry in &self.entries {
            if !ring.messages.iter().any(|message| message.name == entry.message) {
                warn!(
                    "duckdb publisher {}: message {} has no publisher: nothing is written into its table",
                    self.name, entry.message
                );
            }
        }
        let database = self.queries.with_database(|database| {
            let database: &dyn Any = &*database;
            database.downcast_ref::<Database>().map(Database::connect)
        })?;
        let mut database = database.ok_or("the database of the engine is not that of DuckDB")??;
        let catalog = match &self.file {
            Some(file) => {
                let attach = format!(
                    "ATTACH IF NOT EXISTS {} AS {}",
                    sql_quoted(&file.path.to_string_lossy(), '\''),
                    sql_quoted(&file.catalog, '"')
                );
                execute(&mut database, &attach)
                    .map_err(|e| file.value.error(format!("file {}: {e}", file.path.display())))?;
                file.catalog.as_str()
            }
            None => "",
        };
        // Dropped before the database if a table fails: declared after it
        let mut tables = Vec::with_capacity(ring.messages.len());
        for message in &ring.messages {
            let entry = self.entries.iter().find(|entry| entry.message == message.name);
            let entry = entry.expect("the ring carries the messages of the entries");
            tables.push(self.table_writer(entry, message, catalog, &mut database)?);
        }
        info!("{}", describe(self, &tables));
        let clock = self.files.as_ref().and_then(Clock::new);
        *self.running.borrow_mut() = Some(Writer { ring, tables, names: String::new(), database, clock });
        Ok(())
    }

    /// The engine took what was in the ring before this phase: the stop drains the input pollers. With `files`, the
    /// last files.
    fn stop_receive(&self) -> NodeResult {
        let Some(mut running) = self.running.borrow_mut().take() else { return Ok(()) };
        if let Some(files) = &self.files {
            let Writer { tables, database, .. } = &mut running;
            for table in tables.iter_mut().filter(|table| table.unrolled != 0) {
                self.roll(files, table, database);
            }
        }
        Ok(())
    }
}

impl DuckDbPublisher {
    /// Its counters, for any thread
    pub fn counters(&self) -> DuckDbCounters {
        self.counters.clone()
    }

    /// The table of a message: created if `create`, then checked, with an appender
    fn table_writer(
        &self,
        entry: &Entry,
        message: &RingMessage,
        catalog: &str,
        database: &mut Database,
    ) -> Result<TableWriter, ConfigError> {
        let fail = |why: String| entry.value.error(why);
        let name = &entry.table;
        let renames: Vec<(&str, &str)> =
            entry.columns.iter().map(|(field, column)| (field.as_str(), column.as_str())).collect();
        let what = format!("message {}", entry.message);
        let mut columns =
            RecordSchema::new(message.info, &renames, &*self.tables, &what, Some(&entry.symbol))
                .map_err(|e| fail(e.to_string()))?;
        let quoted: Vec<String> = [catalog, &entry.schema, &entry.relation]
            .into_iter()
            .filter(|part| !part.is_empty())
            .map(|part| sql_quoted(part, '"'))
            .collect();
        let quoted = quoted.join(".");
        let symbol = sql_quoted(&entry.symbol, '"');
        if self.create {
            if !entry.schema.is_empty() {
                let schema = [catalog, &entry.schema].into_iter().filter(|part| !part.is_empty());
                let schema: Vec<String> = schema.map(|part| sql_quoted(part, '"')).collect();
                execute(database, &format!("CREATE SCHEMA IF NOT EXISTS {}", schema.join(".")))
                    .map_err(|e| fail(format!("table {name}: {e}")))?;
            }
            let key = if entry.mode == Mode::Latest { " PRIMARY KEY" } else { "" };
            let mut create = format!("CREATE TABLE IF NOT EXISTS {quoted} ({symbol} VARCHAR{key}");
            for column in columns.columns() {
                let _ =
                    write!(create, ", {} {}", sql_quoted(column.name(), '"'), sql_type(column.column_type()));
            }
            create.push(')');
            execute(database, &create).map_err(|e| fail(format!("table {name}: {e}")))?;
        }
        // The columns it has: those of the records may be of other types, which DuckDB casts to
        let describe = format!("SELECT column_name, column_type FROM (DESCRIBE {quoted})");
        let present = execute(database, &describe).map_err(|e| {
            fail(format!("table {name}{}: {e}", if self.create { "" } else { " (create: false)" }))
        })?;
        let present: Vec<(String, String)> =
            (0..present.len()).map(|row| (present.to_text(row, 0), present.to_text(row, 1))).collect();
        let type_of =
            |column: &str| present.iter().find(|(name, _)| name == column).map(|(_, sql)| sql.as_str());
        let names = std::iter::once(entry.symbol.as_str()).chain(columns.columns().iter().map(|c| c.name()));
        let missing: Vec<&str> = names.filter(|column| type_of(column).is_none()).collect();
        if !missing.is_empty() {
            let missing = missing.join(", ");
            return Err(fail(format!("table {name} has no column {missing} for message {}", entry.message)));
        }
        let symbol_type = type_of(&entry.symbol).expect("not missing");
        if symbol_type != "VARCHAR" {
            return Err(fail(format!(
                "table {name}: the column {} ({symbol_type}) is not a VARCHAR, for the names of the symbols",
                entry.symbol
            )));
        }
        for index in 0..columns.columns().len() {
            let column = &columns.columns()[index];
            let sql = type_of(column.name()).expect("not missing");
            let cant = || {
                format!(
                    "table {name}: the column {} ({sql}) can't take {} of message {}",
                    column.name(),
                    column.describe(),
                    entry.message
                )
            };
            let taken = taken_type(sql).ok_or_else(|| fail(cant()))?;
            if taken != column.column_type() {
                let error = cant();
                columns.set_type(index, taken).map_err(|_| fail(error))?;
            }
        }
        if entry.mode == Mode::Latest {
            // INSERT ... ON CONFLICT (symbol) needs a primary key, a unique constraint or a unique index of the column
            // alone: DuckDB checks it when it binds such an INSERT, of no row here
            let check = format!(
                "INSERT INTO {quoted} ({symbol}) SELECT {symbol} FROM {quoted} WHERE false ON CONFLICT ({symbol}) DO \
                 NOTHING"
            );
            execute(database, &check).map_err(|_| {
                fail(format!(
                    "table {name} has no primary key, unique constraint or unique index of the column {} alone, \
                     which mode latest needs",
                    entry.symbol
                ))
            })?;
        }
        let target = Target {
            message: entry.message.clone(),
            table: name.clone(),
            quoted,
            catalog: catalog.to_owned(),
            schema: entry.schema.clone(),
            relation: entry.relation.clone(),
            mode: entry.mode,
            symbol: entry.symbol.clone(),
        };
        let (mut unrolled, mut file_start, mut copied) = (0, 0, String::new());
        if let Some(files) = &self.files {
            copied = files.columns(&present);
            if entry.mode == Mode::Append {
                // In a file, rows of an earlier run that its files didn't take: in the next file
                let count = execute(database, &format!("SELECT count(*)::UBIGINT FROM {}", target.quoted))
                    .map_err(|e| fail(format!("table {name}: {e}")))?;
                unrolled = count.cells::<u64>(0).map_or(0, |cells| cells[0]);
                file_start = files.start();
            }
        }
        let batch = columns.table(name.as_str());
        let appender = target.open(&batch, database).map_err(&fail)?;
        let by_id = self.store.as_ref().map_or(0, |store| store.capacity());
        Ok(TableWriter {
            target,
            chunk: chunk_of(&batch),
            columns,
            batch,
            appender: Some(appender),
            words: Vec::new(),
            staged: Vec::new(),
            latest: Latest { cells: Vec::new(), by_id, others: HashMap::new(), dirty: Vec::new() },
            unrolled,
            file_start,
            copied,
        })
    }

    /// Takes what is in the ring, and writes the batch of each table that has rows. With `files`, rolls a table that
    /// has `rows` rows, and all those with rows at the end of a period.
    fn step(&self) -> bool {
        let mut running = self.running.borrow_mut();
        let Some(Writer { ring, tables, names, database, clock }) = running.as_mut() else { return false };
        let taken = ring.reader.poll(self.capacity, |frame| {
            let (symbol, record) = frame.bytes.split_at(size_of::<SymbolId>());
            let symbol: SymbolId = bytemuck::pod_read_unaligned(symbol);
            let table = &mut tables[frame.kind as usize];
            if table.target.mode == Mode::Latest && symbol == SymbolId::UNDEFINED {
                add(&self.counters.0.dropped, 1);
                self.warn_once(format!(
                    "table {} (latest): a message {} without a symbol has no row",
                    table.target.table, table.target.message
                ));
                return;
            }
            table.stage(symbol, record);
        });
        let mut did = taken != 0;
        for table in tables.iter_mut().filter(|table| table.waiting() != 0) {
            self.write(table, names, database);
            did = true;
            if let Some(files) = &self.files
                && files.rows() != 0
                && table.unrolled >= files.rows()
            {
                self.roll(files, table, database);
            }
        }
        if let (Some(files), Some(clock)) = (&self.files, clock)
            && clock.due(files, Instant::now())
        {
            for table in tables.iter_mut().filter(|table| table.unrolled != 0) {
                self.roll(files, table, database);
                did = true;
            }
        }
        did
    }

    /// When the thread looks at the clock of `every` next
    fn next_tick(&self) -> Option<Instant> {
        self.running.borrow().as_ref()?.clock.as_ref().map(Clock::next_tick)
    }

    /// A table into its file: the rows wait in the table if it fails
    fn roll(&self, files: &Files, table: &mut TableWriter, database: &mut Database) {
        let target = &table.target;
        let delete = target.mode == Mode::Append;
        match files.roll(database, &target.table, &target.quoted, &table.copied, table.file_start, delete) {
            Ok(_) => {
                table.unrolled = 0;
                add(&self.counters.0.files, 1);
            }
            Err((path, why)) => {
                add(&self.counters.0.file_errors, 1);
                let why = format!(
                    "table {}: the file {} failed, its rows wait: {why}",
                    target.table,
                    path.display()
                );
                self.warn_once(why);
            }
        }
    }

    /// Writes the rows that wait into the table, in a batch that DuckDB takes whole or not at all
    fn write(&self, table: &mut TableWriter, names: &mut String, database: &mut Database) {
        let count = table.waiting();
        let TableWriter {
            target,
            columns,
            batch,
            chunk,
            appender,
            words,
            staged,
            latest,
            unrolled,
            file_start,
            ..
        } = table;
        let records: Vec<(SymbolId, &[u8])> = match target.mode {
            Mode::Append => staged
                .iter()
                .map(|staged| (staged.symbol, &bytemuck::cast_slice(&words[staged.word..])[..staged.size]))
                .collect(),
            Mode::Latest => latest.take(),
        };
        // The names first, in one text, then the rows that point into it
        names.clear();
        let mut spans = Vec::with_capacity(count);
        for &(symbol, _) in &records {
            let start = names.len();
            let named = self.symbol_name(symbol, names);
            spans.push(named.then_some(start..names.len()));
        }
        let rows: Vec<SchemaRow<'_>> = records
            .iter()
            .zip(&spans)
            .map(|(&(_, record), span)| SchemaRow { symbol: span.clone().map(|span| &names[span]), record })
            .collect();
        columns.append(batch, &rows);
        let written = (|| {
            let appender = match appender {
                Some(appender) => appender,
                None => appender.insert(target.open(batch, database)?), // after a batch that failed
            };
            append_rows(appender, batch, chunk)?;
            appender.flush()
        })();
        match written {
            Ok(()) => {
                self.counters.committed(count as u64);
                self.last_error.borrow_mut().clear();
                if let Some(files) = &self.files {
                    if *unrolled == 0 {
                        *file_start = files.start();
                    }
                    *unrolled += count as u64;
                }
            }
            Err(error) => {
                add(&self.counters.0.failed, count as u64);
                self.warn_once(format!("a batch of {count} rows failed: table {}: {error}", target.table));
                // Without the chunks of the batch it kept; DuckDB may also have invalidated it: another one next time
                *appender = None;
            }
        }
        batch.clear_rows();
        words.clear();
        staged.clear();
        latest.dirty.clear();
    }

    /// Appends the name of a symbol to `names`: that of its `MainSymbol` with a table of that type, else its ID.
    /// False without a symbol.
    fn symbol_name(&self, symbol: SymbolId, names: &mut String) -> bool {
        if symbol == SymbolId::UNDEFINED {
            return false;
        }
        if let Some(store) = &self.store
            && store.info().identity == Some(<MainSymbol as Record>::INFO.id)
            && let Some(record) = store.get(symbol)
        {
            // MainSymbol is the first field of the symbols derived from it
            let main: &MainSymbol = bytemuck::from_bytes(&record.bytes()[..size_of::<MainSymbol>()]);
            names.push_str(&main.name());
            return true;
        }
        let _ = write!(names, "{}", symbol.0);
        true
    }

    fn warn_once(&self, why: String) {
        let mut last = self.last_error.borrow_mut();
        if *last != why {
            warn!("duckdb publisher {}: {why}", self.name);
            *last = why;
        }
    }
}

impl TableWriter {
    /// Rows waiting for the next batch
    fn waiting(&self) -> usize {
        match self.target.mode {
            Mode::Append => self.staged.len(),
            Mode::Latest => self.latest.dirty.len(),
        }
    }

    /// Copies a record out of the ring, until the next batch
    fn stage(&mut self, symbol: SymbolId, record: &[u8]) {
        let words = record.len().div_ceil(8);
        match self.target.mode {
            Mode::Append => {
                let word = self.words.len();
                self.words.resize(word + words, 0);
                bytemuck::cast_slice_mut::<u64, u8>(&mut self.words[word..])[..record.len()]
                    .copy_from_slice(record);
                self.staged.push(Staged { word, size: record.len(), symbol });
            }
            Mode::Latest => {
                let kept = self.latest.kept(symbol);
                kept.words.resize(words, 0);
                bytemuck::cast_slice_mut::<u64, u8>(&mut kept.words)[..record.len()].copy_from_slice(record);
                kept.size = record.len();
                if !std::mem::replace(&mut kept.dirty, true) {
                    self.latest.dirty.push(symbol);
                }
            }
        }
    }
}

impl Latest {
    /// The record of a symbol, empty the first time
    fn kept(&mut self, symbol: SymbolId) -> &mut Kept {
        if symbol.0 < self.by_id {
            let index = symbol.0 as usize;
            if self.cells.len() <= index {
                self.cells.resize_with(index + 1, Kept::default);
            }
            return &mut self.cells[index];
        }
        self.others.entry(symbol.0).or_default()
    }

    /// The records of the symbols that changed since the last batch, their marks cleared: the caller clears `dirty`
    /// once it wrote them.
    fn take(&mut self) -> Vec<(SymbolId, &[u8])> {
        for index in 0..self.dirty.len() {
            let symbol = self.dirty[index];
            self.kept(symbol).dirty = false;
        }
        let record = |symbol: SymbolId| {
            let kept =
                if symbol.0 < self.by_id { &self.cells[symbol.0 as usize] } else { &self.others[&symbol.0] };
            (symbol, &bytemuck::cast_slice(&kept.words)[..kept.size])
        };
        self.dirty.iter().map(|&symbol| record(symbol)).collect()
    }
}

impl Target {
    /// An appender of the rows of `batch`: into the table by the names of its columns (`append`), or through
    /// `INSERT ... ON CONFLICT (symbol) DO UPDATE` (`latest`). It uses the connection of `database`, which it must not
    /// outlive: a [`Writer`] drops its tables first.
    fn open(&self, batch: &Table, database: &mut Database) -> Result<Appender, String> {
        let text = |text: &str| c_text(text, || format!("the name {text}")).map_err(|e| e.to_string());
        let names: Vec<_> =
            batch.columns().iter().map(|column| text(column.name())).collect::<Result<_, _>>()?;
        let connection = &mut database.connection;
        if self.mode == Mode::Append {
            let (catalog, schema, relation) =
                (text(&self.catalog)?, text(&self.schema)?, text(&self.relation)?);
            fn part(part: &CStr) -> Option<&CStr> {
                (!part.is_empty()).then_some(part)
            }
            // SAFETY: the appender goes into a TableWriter of the Writer that has the connection, and drops before it
            let mut appender = unsafe { connection.appender(part(&catalog), part(&schema), &relation) }?;
            // The columns it fills, by name: the table may have others, in another order
            for name in &names {
                appender.add_column(name)?;
            }
            return Ok(appender);
        }
        let quote = |name: &str| sql_quoted(name, '"');
        let list: Vec<String> = batch.columns().iter().map(|column| quote(column.name())).collect();
        let set: Vec<String> = batch
            .columns()
            .iter()
            .filter(|column| column.name() != self.symbol)
            .map(|column| format!("{0} = EXCLUDED.{0}", quote(column.name())))
            .collect();
        let update =
            if set.is_empty() { "NOTHING".to_owned() } else { format!("UPDATE SET {}", set.join(", ")) };
        let list = list.join(", ");
        let sql = format!(
            "INSERT INTO {} ({list}) SELECT {list} FROM {} ON CONFLICT ({}) DO {update}",
            self.quoted,
            ROWS.to_string_lossy(),
            quote(&self.symbol)
        );
        let columns: Vec<_> = names
            .iter()
            .zip(batch.columns())
            .map(|(name, column)| (name.as_c_str(), type_id(column.column_type())))
            .collect();
        // SAFETY: the appender goes into a TableWriter of the Writer that has the connection, and drops before it
        unsafe { connection.query_appender(&text(&sql)?, ROWS, &columns) }
    }
}

/// `messages`: a map of the names to their tables
fn entries(messages: &Value) -> Result<Vec<Entry>, ConfigError> {
    let example =
        "messages: a map of message names to {table, mode}, e.g. Fills: {table: fills, mode: append}";
    let Kind::Map(map) = &messages.kind else { return Err(messages.error(example)) };
    if map.is_empty() {
        return Err(messages.error(example));
    }
    map.iter().map(|entry| self::entry(&entry.key, &entry.value)).collect()
}

fn entry(message: &str, value: &Value) -> Result<Entry, ConfigError> {
    if !matches!(value.kind, Kind::Map(_)) {
        return Err(value.error(format!(
            "messages: {message}: {{table, mode, symbol, columns}}, e.g. {{table: executions, mode: append}}"
        )));
    }
    let EntryParams { table, mode, symbol, .. } = value.to()?;
    let table = table.unwrap_or_else(|| message.to_lowercase());
    let (schema, relation) = table.split_once('.').unwrap_or(("", &table));
    if relation.is_empty() || relation.contains('.') || table.starts_with('.') {
        let at = value.get("table").unwrap_or(value);
        return Err(at.error(format!("table: a name, or schema.name: {table}")));
    }
    let symbol = symbol.unwrap_or_else(|| "symbol".to_owned());
    if symbol.is_empty() {
        return Err(value.get("symbol").unwrap_or(value).error("symbol: the name of a column"));
    }
    let mut columns = Vec::new();
    if let Some(map) = value.get("columns") {
        let Kind::Map(renames) = &map.kind else {
            return Err(map.error("columns: a map of fields and their columns, e.g. {price: px}"));
        };
        for rename in renames {
            columns.push((rename.key.clone(), rename.value.to::<String>()?));
        }
    }
    Ok(Entry {
        message: message.to_owned(),
        value: value.clone(),
        schema: schema.to_owned(),
        relation: relation.to_owned(),
        table,
        mode,
        symbol,
        columns,
    })
}

/// `file`: relative to the folder of the config
fn attached(value: &Value) -> Result<AttachedFile, ConfigError> {
    let path = value.path()?;
    let catalog = path.file_stem().map(|stem| stem.to_string_lossy().into_owned()).unwrap_or_default();
    if catalog.is_empty() {
        return Err(value.error("file: a .duckdb file, e.g. data/trades.duckdb"));
    }
    Ok(AttachedFile { path, catalog, value: value.clone() })
}

/// The type of the values that a column of DuckDB takes, by the name of its type (`DESCRIBE`): none for a type that no
/// value of a record becomes (a list, a struct, a blob...). DuckDB casts them when they differ: a `BIGINT` into an
/// `INTEGER` if it fits, a `TIMESTAMP_NS` into a `TIMESTAMP` (microseconds).
fn taken_type(sql: &str) -> Option<ColumnType> {
    Some(match sql {
        "BOOLEAN" => ColumnType::Bool,
        "TINYINT" | "SMALLINT" | "INTEGER" | "BIGINT" | "HUGEINT" => ColumnType::Int,
        "UTINYINT" | "USMALLINT" | "UINTEGER" | "UBIGINT" | "UHUGEINT" => ColumnType::UInt,
        "FLOAT" | "DOUBLE" => ColumnType::Float,
        "VARCHAR" => ColumnType::String,
        "DATE" => ColumnType::Timestamp,
        "INTERVAL" => ColumnType::Duration,
        _ if sql.starts_with("DECIMAL(") => ColumnType::Float,
        _ if sql.starts_with("ENUM(") => ColumnType::String,
        _ if sql.starts_with("TIMESTAMP") => ColumnType::Timestamp,
        _ => return None,
    })
}

/// A statement of the node's connection: its result, or the error of DuckDB
fn execute(database: &mut Database, sql: &str) -> Result<Table, String> {
    database.execute(sql).map_err(|e| e.to_string())
}

/// `duckdb publisher toDuck: Trades -> trades (append), Positions -> positions (latest); files ...; file f; thread db`
fn describe(node: &DuckDbPublisher, tables: &[TableWriter]) -> String {
    let mut text = format!("duckdb publisher {}:", node.name);
    for (k, table) in tables.iter().map(|table| &table.target).enumerate() {
        let mode = if table.mode == Mode::Latest { "latest" } else { "append" };
        let _ =
            write!(text, "{} {} -> {} ({mode})", if k == 0 { "" } else { "," }, table.message, table.table);
    }
    if let Some(files) = &node.files {
        let _ = write!(text, "; files {}", files.describe());
    }
    if let Some(file) = &node.file {
        let _ = write!(text, "; file {}", file.path.display());
    }
    let _ = write!(text, "; thread {}", node.thread);
    text
}

impl fmt::Debug for DuckDbPublisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DuckDbPublisher").field("name", &self.name).finish_non_exhaustive()
    }
}
