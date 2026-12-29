//! The `tables` section of the config: tables of reference data, read by the formats of the registry. See
//! `doc/tables.md`.

use std::any::Any;
use std::error::Error;
use std::path::{Path, PathBuf};

use nodenative_config::{ConfigError, Kind, Value};
use nodenative_core::table::{
    ColumnType, RowBuilder, Table, TableBuilder, check_delimiter, parse_csv, parse_json_rows,
};
use serde::Deserialize;

use crate::engine::Engine;

/// Where a table of the config comes from, for the reader of its format
#[derive(Clone, Copy, Debug)]
pub struct TableSource<'a> {
    /// Of the table
    pub name: &'a str,
    pub format: &'a str,
    /// The entry of the table in the config, with the options of the format
    pub entry: &'a Value,
    /// The value of the format's key: a path, or the rows
    pub value: &'a Value,
    /// That reads the table: for [`Engine::query`], over the tables above it
    pub engine: &'a Engine,
}

impl<'a> TableSource<'a> {
    /// The value as a path: a relative one is relative to the folder of the config file
    pub fn path(&self) -> Result<PathBuf, ConfigError> {
        self.value.path()
    }

    /// The folder of the config file: empty if the config has no file
    pub fn dir(&self) -> &'a Path {
        let file = self.value.location.as_ref().map(|location| Path::new(&*location.file));
        file.and_then(Path::parent).unwrap_or(Path::new(""))
    }

    /// The text of the file that the value names
    pub fn read_file(&self) -> Result<(PathBuf, String), Box<dyn Error + Send + Sync>> {
        let path = self.path()?;
        let text =
            std::fs::read_to_string(&path).map_err(|e| format!("can't read {}: {e}", path.display()))?;
        Ok((path, text))
    }
}

/// A database of SQL over the tables of an engine, for [`Engine::query`] and the `sql` and `parquet` tables:
/// [`Registry::set_table_database`](crate::Registry::set_table_database). DuckDB with the crate `nodenative-duckdb`.
/// One thread uses it at a time. A node reaches the database itself with
/// [`Queries::with_database`](crate::Queries::with_database), and its type with a downcast.
pub trait TableDatabase: Any + Send {
    /// An empty database: the first query of an engine opens it
    fn open() -> Result<Self, Box<dyn Error + Send + Sync>>
    where
        Self: Sized;

    /// Adds a table under its name; one of that name is replaced
    fn add(&mut self, table: &Table) -> Result<(), Box<dyn Error + Send + Sync>>;

    /// Runs a query, whose relative paths are relative to `dir` (empty: the current folder), and gives its result.
    /// `params` are the values of `$1`, `$2`...: texts, never SQL.
    fn query(
        &mut self,
        sql: &str,
        dir: &Path,
        params: &[&str],
    ) -> Result<Table, Box<dyn Error + Send + Sync>>;
}

/// Reads a table of a format: [`Registry::add_table_format`](crate::Registry::add_table_format). A [`ConfigError`]
/// is reported as it is; another error gets the location of the format's value and the name of the table:
/// `engine.yaml:4:28: table venues: ref/venues.csv:3: 2 cells, the header has 3`.
pub type TableReader = fn(&TableSource<'_>) -> Result<Table, Box<dyn Error + Send + Sync>>;

/// A format of the registry
#[derive(Clone, Debug)]
pub(crate) struct TableFormat {
    pub name: String,
    pub reader: TableReader,
    /// The keys of its options in the entry of a table
    pub options: Vec<String>,
}

/// csv: a header, then a row per line; the option `delimiter`, `,` if not given
pub(crate) fn read_csv(source: &TableSource<'_>) -> Result<Table, Box<dyn Error + Send + Sync>> {
    let delimiter = match source.entry.get("delimiter") {
        None => b',',
        Some(value) => check_delimiter(&value.to::<String>()?).map_err(|e| value.error(e.to_string()))?,
    };
    let (path, text) = source.read_file()?;
    Ok(parse_csv(source.name, &text, delimiter, &path.display().to_string())?)
}

/// json: an array of objects, or JSON lines
pub(crate) fn read_json(source: &TableSource<'_>) -> Result<Table, Box<dyn Error + Send + Sync>> {
    let (path, text) = source.read_file()?;
    Ok(parse_json_rows(source.name, &text, &path.display().to_string())?)
}

/// rows: the rows in the config
pub(crate) fn read_rows(source: &TableSource<'_>) -> Result<Table, Box<dyn Error + Send + Sync>> {
    Ok(table_from_config(source.name, source.value)?)
}

/// parquet: a file, read by the database of the queries
pub(crate) fn read_parquet(source: &TableSource<'_>) -> Result<Table, Box<dyn Error + Send + Sync>> {
    // The folder of the config and the value are texts: the path is UTF-8, and the error of the query names it
    let path = source.path()?;
    let sql = format!("SELECT * FROM read_parquet({})", sql_text(&path.to_string_lossy()));
    Ok(source.engine.query(&sql, Path::new(""), &[])?)
}

/// sql: a query over the tables above it, and files relative to the folder of the config
pub(crate) fn read_sql(source: &TableSource<'_>) -> Result<Table, Box<dyn Error + Send + Sync>> {
    Ok(source.engine.query(&source.value.to::<String>()?, source.dir(), &[])?)
}

/// A text of SQL, between single quotes: those inside are doubled
fn sql_text(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// A table from a list of maps of the config, one per row. A key is a column; a map inside gives columns `key.inner`, a
/// list `key.0`, `key.1`...
pub fn table_from_config(name: &str, rows: &Value) -> Result<Table, ConfigError> {
    let Kind::List(rows) = &rows.kind else { return Err(rows.error("rows: a list of maps, one per row")) };
    let mut builder = TableBuilder::new(name);
    for row in rows {
        let Kind::Map(entries) = &row.kind else { return Err(row.error("a row is a map of its columns")) };
        let mut cells = builder.add_row();
        for entry in entries {
            add_value(&mut cells, &entry.key, &entry.value);
        }
    }
    Ok(builder.finish())
}

fn add_value(row: &mut RowBuilder<'_>, column: &str, value: &Value) {
    match &value.kind {
        Kind::Null => {}
        Kind::Bool(value) => {
            let column = row.column(column);
            row.set_bool(column, *value);
        }
        Kind::Int(value) => {
            let column = row.column(column);
            row.set_int(column, *value);
        }
        Kind::Float(value) => {
            let column = row.column(column);
            row.set_float(column, *value);
        }
        Kind::String(text) => {
            let column = row.column(column);
            row.set_text(column, text);
        }
        Kind::List(items) => {
            for (index, item) in items.iter().enumerate() {
                add_value(row, &format!("{column}.{index}"), item);
            }
        }
        Kind::Map(entries) => {
            for entry in entries {
                add_value(row, &format!("{column}.{}", entry.key), &entry.value);
            }
        }
    }
}

#[derive(Deserialize)]
struct Named {
    name: String,
}

/// Whether a map has a key, also with a null value
fn has(entry: &Value, key: &str) -> bool {
    matches!(&entry.kind, Kind::Map(entries) if entries.iter().any(|known| known.key == key))
}

/// The value of a key, also a null one: for errors
fn at<'a>(entry: &'a Value, key: &str) -> &'a Value {
    let Kind::Map(entries) = &entry.kind else { return entry };
    entries.iter().find(|known| known.key == key).map_or(entry, |known| &known.value)
}

/// See [`Engine::load_table`]
pub(crate) fn load(engine: &Engine, entry: &Value) -> Result<Table, ConfigError> {
    let Kind::Map(entries) = &entry.kind else {
        return Err(entry.error("a table is a map: {name: venues, csv: ref/venues.csv}"));
    };
    let name = entry.to::<Named>()?.name;
    let formats = &engine.registry().table_formats;
    let mut found = formats.values().filter(|format| has(entry, &format.name));
    let Some(format) = found.next() else {
        let names: Vec<_> = formats.keys().map(String::as_str).collect();
        return Err(entry.error(format!("table {name} has no format: {}", names.join(", "))));
    };
    if let Some(second) = found.next() {
        let error = format!("table {name} has two formats, {} and {}", format.name, second.name);
        return Err(at(entry, &second.name).error(error));
    }
    let known = |key: &str| {
        ["name", "columns", "types", &format.name].contains(&key) || format.options.iter().any(|o| o == key)
    };
    if let Some(unknown) = entries.iter().find(|known_entry| !known(&known_entry.key)) {
        let options = format.options.iter().map(|option| format!(", {option}")).collect::<String>();
        let error = format!(
            "unknown key {} in table {name}: name, {}{options}, columns, types",
            unknown.key, format.name
        );
        return Err(unknown.value.error(error));
    }
    let value = at(entry, &format.name);
    let source = TableSource { name: &name, format: &format.name, entry, value, engine };
    let mut table = (format.reader)(&source).map_err(|error| match error.downcast::<ConfigError>() {
        Ok(error) => *error,
        Err(error) => value.error(format!("table {name}: {error}")),
    })?;
    table.set_name(name.as_str());
    if let Some(columns) = entry.get("columns") {
        rename(&mut table, columns)?;
    }
    if let Some(types) = entry.get("types") {
        convert(&mut table, types)?;
    }
    Ok(table)
}

/// `columns: {field: column}`: renames the columns all at once, before the types
fn rename(table: &mut Table, columns: &Value) -> Result<(), ConfigError> {
    let Kind::Map(entries) = &columns.kind else {
        return Err(columns.error("columns: a map of fields and their columns, e.g. {price: px}"));
    };
    let mut names = Vec::new();
    for entry in entries {
        let column: String = entry.value.to()?;
        let Some(index) = table.find(&column) else {
            return Err(entry.value.error(format!("table {} has no column {column}", table.name())));
        };
        names.push((index, entry.key.clone()));
    }
    table.rename(&names).map_err(|e| columns.error(e.to_string()))
}

/// `types: {column: type}`
fn convert(table: &mut Table, types: &Value) -> Result<(), ConfigError> {
    let Kind::Map(entries) = &types.kind else {
        return Err(types.error("types: a map of columns and their types, e.g. {price: float}"));
    };
    for entry in entries {
        let name: String = entry.value.to()?;
        let Some(column_type) = ColumnType::parse(&name) else {
            let names: Vec<_> = ColumnType::ALL.iter().map(|known| known.name()).collect();
            return Err(entry.value.error(format!("unknown type {name}: {}", names.join(", "))));
        };
        let Some(index) = table.find(&entry.key) else {
            return Err(entry.value.error(format!("table {} has no column {}", table.name(), entry.key)));
        };
        table.convert(index, column_type).map_err(|e| entry.value.error(e.to_string()))?;
    }
    Ok(())
}
