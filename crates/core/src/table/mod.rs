//! Tables of reference data: venues, instruments, fees, limits. A table has named columns of one type each, and rows;
//! a cell may be null. The engine loads them from its config before the symbols and the nodes, and they don't change
//! after: any thread reads them.
//!
//! [`TableBuilder`] makes a table from cells whose types are not known before, and gives each column the type of its
//! values. [`parse_csv`] and [`parse_json_rows`] read the two formats of files.
//!
//! A table keeps its cells by column, each in a vector of the type it keeps ([`Kept`]), and a bit per row for the null
//! cells: [`Table::cells`] reads a column without a call per cell.

mod builder;
mod columns;
mod csv;
mod json;
mod path;
mod rows;
mod schema;

use std::fmt;

pub use builder::{RowBuilder, TableBuilder};
pub use columns::{Kept, TextCells};
pub use csv::{check_delimiter, parse_csv};
pub use json::parse_json_rows;
pub use path::{FieldPath, PathError};
pub use rows::{RowReader, add_symbols};
pub use schema::{RecordSchema, SchemaColumn, SchemaRow};

use self::columns::Data;
use crate::text::json::number_end;
use crate::text::{format_duration, format_float, format_timestamp, parse_duration, parse_timestamp};

/// The type of the cells of a column
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ColumnType {
    Bool,
    /// `i64`
    Int,
    /// `u64`, for the values above `i64::MAX`
    UInt,
    /// `f64`
    Float,
    /// A text of any length
    String,
    /// Nanoseconds since the Unix epoch, an `i64`
    Timestamp,
    /// Nanoseconds, an `i64`
    Duration,
}

impl ColumnType {
    /// In the order of their names in errors
    pub const ALL: [Self; 7] =
        [Self::Bool, Self::Int, Self::UInt, Self::Float, Self::String, Self::Timestamp, Self::Duration];

    /// `bool`, `int`, `uint`, `float`, `string`, `timestamp`, `duration`
    pub const fn name(self) -> &'static str {
        match self {
            Self::Bool => "bool",
            Self::Int => "int",
            Self::UInt => "uint",
            Self::Float => "float",
            Self::String => "string",
            Self::Timestamp => "timestamp",
            Self::Duration => "duration",
        }
    }

    /// The type of a name of [`name`](Self::name)
    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|known| known.name() == name)
    }
}

impl fmt::Display for ColumnType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// A cell of a table, to read or to set
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Cell<'a> {
    Null,
    Bool(bool),
    Int(i64),
    UInt(u64),
    Float(f64),
    Text(&'a str),
    /// Nanoseconds since the Unix epoch
    Timestamp(i64),
    /// Nanoseconds
    Duration(i64),
}

impl Cell<'_> {
    /// The type of a column that holds it, `None` for null
    pub fn column_type(&self) -> Option<ColumnType> {
        Some(match self {
            Self::Null => return None,
            Self::Bool(_) => ColumnType::Bool,
            Self::Int(_) => ColumnType::Int,
            Self::UInt(_) => ColumnType::UInt,
            Self::Float(_) => ColumnType::Float,
            Self::Text(_) => ColumnType::String,
            Self::Timestamp(_) => ColumnType::Timestamp,
            Self::Duration(_) => ColumnType::Duration,
        })
    }
}

/// What can go wrong with a table: each error names it
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TableError {
    #[error("table {table} has two columns {column}")]
    TwoColumns { table: String, column: String },
    #[error("table {table}: column {column} is {is}, not {not}")]
    WrongType { table: String, column: String, is: ColumnType, not: ColumnType },
    /// `kept` is a type of [`Kept`]: `i64`, `texts`
    #[error("table {table}: column {column} is {is}, not kept as {kept}")]
    NotKeptAs { table: String, column: String, is: ColumnType, kept: &'static str },
    /// The rows from `first` to `end` (not included) of [`Table::set_cells`], past the last one
    #[error("table {table}: rows {first} to {end} of {rows}")]
    RowsPast { table: String, first: usize, end: usize, rows: usize },
    /// The row counts from 1, as in a file
    #[error("table {table}, row {row}, column {column}: {text} doesn't convert to {to}")]
    Convert { table: String, row: usize, column: String, text: String, to: ColumnType },
    #[error("table {table}: the column {column} is renamed twice")]
    RenamedTwice { table: String, column: String },
    #[error("table {table} would have two columns {column}")]
    WouldHaveTwo { table: String, column: String },
    /// A file that doesn't read: `at` is `file:line`, or the file
    #[error("{at}: {why}")]
    Read { at: String, why: String },
    #[error("delimiter: one character, not a quote or a line break")]
    Delimiter,
    #[error("table {table}: {record} is a vector record, which a table doesn't fill")]
    VectorRecord { table: String, record: &'static str },
    #[error("table {table} has no column {columns} for {record}")]
    NoColumns { table: String, columns: String, record: &'static str },
    /// A cell that doesn't fit its field, with the row and the column
    #[error(transparent)]
    Field(#[from] crate::text::TextError),
    #[error("table {table} has {rows} symbols, the symbol table {record} has room for {room}")]
    NoRoom { table: String, rows: usize, record: &'static str, room: u64 },
    /// `first` is `, in row 2` when the symbol comes from an earlier row
    #[error("table {table}, row {row}: symbol {symbol} is there already{first}")]
    SymbolTwice { table: String, row: usize, symbol: String, first: String },
    /// A field or a path of a [`RecordSchema`] that the records don't have ([`FieldPath`]). `what`: `message Order`.
    #[error("columns: {what}: {reason}")]
    NoPath { what: String, reason: PathError },
    #[error("columns: {field}: an empty column")]
    EmptyColumn { field: String },
    #[error("columns: the field {field} is named twice")]
    NamedTwice { field: String },
    #[error(
        "{what}: the column {column} is the symbol's name: give the field another column with columns, or the \
         symbol's column another name with symbol"
    )]
    SymbolsColumn { what: String, column: String },
    #[error("columns: two fields of {what} have the column {column}")]
    OneColumnTwice { what: String, column: String },
    /// `symbols`: the name of their type
    #[error("{what}: the column {column} names symbols of {symbols}, which have no table here")]
    NoSymbolTable { what: String, column: String, symbols: &'static str },
    /// `what`: [`SchemaColumn::describe`]
    #[error("the column {column} ({to}) can't take {what}")]
    CantTake { column: String, to: ColumnType, what: String },
}

/// A column: its name and the type of its cells
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    name: String,
    column_type: ColumnType,
}

impl Column {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn column_type(&self) -> ColumnType {
        self.column_type
    }
}

/// A table of reference data: named columns of one type each, and rows, kept by column. See the [module](self).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Table {
    name: String,
    columns: Vec<Column>,
    /// By column
    data: Vec<Data>,
    rows: usize,
}

impl Table {
    /// A table without columns or rows
    pub fn new(name: impl Into<String>) -> Self {
        Self { name: name.into(), ..Self::default() }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn set_name(&mut self, name: impl Into<String>) {
        self.name = name.into();
    }

    /// The number of rows
    pub fn len(&self) -> usize {
        self.rows
    }

    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    pub fn columns(&self) -> &[Column] {
        &self.columns
    }

    /// The index of a column
    pub fn find(&self, column: &str) -> Option<usize> {
        self.columns.iter().position(|known| known.name == column)
    }

    /// Gives columns other names, all at once: `[(0, "b"), (1, "a")]` swaps the names of `a` and `b`. Refuses a column
    /// renamed twice, and two columns of one name.
    ///
    /// # Panics
    ///
    /// For a column that is not there.
    pub fn rename(&mut self, names: &[(usize, String)]) -> Result<(), TableError> {
        let mut after: Vec<&str> = self.columns.iter().map(|column| column.name.as_str()).collect();
        let mut renamed = vec![false; after.len()];
        for (column, name) in names {
            if std::mem::replace(&mut renamed[*column], true) {
                let column = self.columns[*column].name.clone();
                return Err(TableError::RenamedTwice { table: self.name.clone(), column });
            }
            after[*column] = name;
        }
        for (i, name) in after.iter().enumerate() {
            if after[i + 1..].contains(name) {
                return Err(TableError::WouldHaveTwo { table: self.name.clone(), column: name.to_string() });
            }
        }
        let after: Vec<String> = after.into_iter().map(str::to_owned).collect();
        for (column, name) in self.columns.iter_mut().zip(after) {
            column.name = name;
        }
        Ok(())
    }

    /// A cell, in the type of its column
    ///
    /// # Panics
    ///
    /// For a row or a column that is not there.
    #[inline(always)] // in the loops of `rows::<T>()`, monomorphized in the caller's crate
    pub fn cell(&self, row: usize, column: usize) -> Cell<'_> {
        let data = &self.data[column];
        let cell = data.values.cell(row); // the bounds checked
        if data.is_null(row) { Cell::Null } else { cell }
    }

    /// Whether a cell is null
    ///
    /// # Panics
    ///
    /// For a row or a column that is not there.
    pub fn is_null(&self, row: usize, column: usize) -> bool {
        assert!(row < self.rows, "row {row} of {} in table {}", self.rows, self.name);
        self.data[column].is_null(row)
    }

    /// The text of a cell, as in a CSV: `""` for null, `true`, `1.5`, `2025-12-20T10:00:00Z`, `100ms`
    ///
    /// # Panics
    ///
    /// For a row or a column that is not there.
    pub fn to_text(&self, row: usize, column: usize) -> String {
        match self.cell(row, column) {
            Cell::Null => String::new(),
            Cell::Bool(value) => value.to_string(),
            Cell::Int(value) => value.to_string(),
            Cell::UInt(value) => value.to_string(),
            Cell::Float(value) => float_text(value),
            Cell::Text(text) => text.to_owned(),
            Cell::Timestamp(nanos) => format_timestamp(nanos),
            Cell::Duration(nanos) => format_duration(nanos),
        }
    }

    // Building, for the readers of formats

    /// Adds a column, null in the rows already there: its index. Refuses a name that is there.
    pub fn add_column(
        &mut self,
        name: impl Into<String>,
        column_type: ColumnType,
    ) -> Result<usize, TableError> {
        let name = name.into();
        if self.find(&name).is_some() {
            return Err(TableError::TwoColumns { table: self.name.clone(), column: name });
        }
        self.data.push(Data::new(column_type, self.rows));
        self.columns.push(Column { name, column_type });
        Ok(self.columns.len() - 1)
    }

    /// Adds a row of null cells: its index
    pub fn add_row(&mut self) -> usize {
        self.add_rows(1)
    }

    /// Sets a cell to a value of the type of its column, or to null. Refuses another type.
    ///
    /// # Panics
    ///
    /// For a row or a column that is not there.
    pub fn set(&mut self, row: usize, column: usize, cell: Cell<'_>) -> Result<(), TableError> {
        let is = self.columns[column].column_type;
        match cell.column_type() {
            None => self.data[column].set_null(row),
            Some(not) if not != is => {
                let column = self.columns[column].name.clone();
                return Err(TableError::WrongType { table: self.name.clone(), column, is, not });
            }
            Some(_) => self.put(row, column, cell),
        }
        Ok(())
    }

    /// Sets a cell that is not null, whose type is the one of its column
    fn put(&mut self, row: usize, column: usize, cell: Cell<'_>) {
        self.data[column].put(row, cell);
    }

    /// Gives the texts the room they take, no more: the readers call it once they are done
    fn shrink(&mut self) {
        self.data.iter_mut().for_each(Data::shrink);
    }

    /// Converts a column to another type: texts are parsed, numbers converted when they fit. Refuses a cell that
    /// doesn't convert, with its row and its column.
    ///
    /// - `bool`: `true`, `1`, `false`, `0`
    /// - `int`, `uint`: a whole number, or a float without a fraction that fits
    /// - `float`: a number, `nan`, `inf` or `-inf`
    /// - `timestamp`, `duration`: an `int` of nanoseconds, or a text that
    ///   [`parse_timestamp`] or [`parse_duration`] reads
    /// - `string`: the text of [`to_text`](Self::to_text)
    ///
    /// # Panics
    ///
    /// For a column that is not there.
    pub fn convert(&mut self, column: usize, to: ColumnType) -> Result<(), TableError> {
        let from = self.columns[column].column_type;
        if from == to {
            return Ok(());
        }
        let mut data = Data::new(to, self.rows);
        for row in 0..self.rows {
            let cell = self.cell(row, column);
            if matches!(cell, Cell::Null) {
                continue;
            }
            let text = self.to_text(row, column);
            match convert(cell, &text, to) {
                Some(converted) => data.put(row, converted),
                None => {
                    let (table, column) = (self.name.clone(), self.columns[column].name.clone());
                    return Err(TableError::Convert { table, row: row + 1, column, text, to });
                }
            }
        }
        data.shrink();
        self.data[column] = data;
        self.columns[column].column_type = to;
        Ok(())
    }
}

/// A cell that is not null in the type `to`, from the cell and its text
fn convert<'a>(cell: Cell<'_>, text: &'a str, to: ColumnType) -> Option<Cell<'a>> {
    let in_range = |value: f64, min: f64, end: f64| value == value.trunc() && value >= min && value < end;
    match (to, cell) {
        (ColumnType::Bool, _) => match text {
            "true" | "1" => Some(Cell::Bool(true)),
            "false" | "0" => Some(Cell::Bool(false)),
            _ => None,
        },
        (ColumnType::Int, Cell::Float(value)) => {
            in_range(value, -9_223_372_036_854_775_808.0, 9_223_372_036_854_775_808.0)
                .then_some(Cell::Int(value as i64))
        }
        (ColumnType::Int, _) => parse_whole(text).map(Cell::Int),
        (ColumnType::UInt, Cell::Float(value)) => {
            in_range(value, 0.0, 18_446_744_073_709_551_616.0).then_some(Cell::UInt(value as u64))
        }
        (ColumnType::UInt, _) => parse_whole(text).map(Cell::UInt),
        (ColumnType::Float, _) => parse_float(text).map(Cell::Float),
        (ColumnType::String, _) => Some(Cell::Text(text)),
        (ColumnType::Timestamp, Cell::Int(nanos)) => Some(Cell::Timestamp(nanos)),
        (ColumnType::Duration, Cell::Int(nanos)) => Some(Cell::Duration(nanos)),
        (ColumnType::Timestamp, Cell::Text(text)) => parse_timestamp(text).ok().map(Cell::Timestamp),
        (ColumnType::Duration, Cell::Text(text)) => parse_duration(text).ok().map(Cell::Duration),
        (ColumnType::Timestamp | ColumnType::Duration, _) => None,
    }
}

/// The shortest text that reads back as the number, as C++ writes it: `0.1`, `1e+21`, `nan`, `inf`, `-inf`
fn float_text(value: f64) -> String {
    match value {
        _ if value.is_nan() => "nan".into(),
        f64::INFINITY => "inf".into(),
        f64::NEG_INFINITY => "-inf".into(),
        _ => format_float(value),
    }
}

/// A whole number, with a `-` or no sign, as C++ `std::from_chars` reads it
fn parse_whole<T: std::str::FromStr>(text: &str) -> Option<T> {
    if text.starts_with('+') {
        return None;
    }
    text.parse().ok()
}

/// A number of JSON that fits a `f64`, or `nan`, `inf`, `-inf`
fn parse_float(text: &str) -> Option<f64> {
    match text {
        "nan" => Some(f64::NAN),
        "inf" => Some(f64::INFINITY),
        "-inf" => Some(f64::NEG_INFINITY),
        _ if number_end(text.as_bytes(), 0) == Some(text.len()) => {
            text.parse().ok().filter(|v: &f64| v.is_finite())
        }
        _ => None,
    }
}
