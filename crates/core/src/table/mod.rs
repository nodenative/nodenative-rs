//! Tables of reference data: venues, instruments, fees, limits. A table has named columns of one type each, and rows;
//! a cell may be null. The engine loads them from its config before the symbols and the nodes, and they don't change
//! after: any thread reads them.
//!
//! [`TableBuilder`] makes a table from cells whose types are not known before, and gives each column the type of its
//! values. [`parse_csv`] and [`parse_json_rows`] read the two formats of files.

mod builder;
mod csv;
mod json;
mod rows;

use std::fmt;

pub use builder::{RowBuilder, TableBuilder};
pub use csv::{check_delimiter, parse_csv};
pub use json::parse_json_rows;
pub use rows::{RowReader, add_symbols};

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

/// The cells of a column
#[derive(Clone, Debug, PartialEq)]
enum Values {
    /// The bits of the values: all but String
    Bits(Vec<u64>),
    Texts(Vec<String>),
}

impl Values {
    fn new(column_type: ColumnType, rows: usize) -> Self {
        match column_type {
            ColumnType::String => Self::Texts(vec![String::new(); rows]),
            _ => Self::Bits(vec![0; rows]),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
struct Data {
    values: Values,
    nulls: Vec<bool>,
}

/// A table of reference data: named columns of one type each, and rows. See the [module](self).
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
    #[inline]
    pub fn cell(&self, row: usize, column: usize) -> Cell<'_> {
        let data = &self.data[column];
        if data.nulls[row] {
            return Cell::Null;
        }
        let bits = match &data.values {
            Values::Texts(texts) => return Cell::Text(&texts[row]),
            Values::Bits(bits) => bits[row],
        };
        match self.columns[column].column_type {
            ColumnType::Bool => Cell::Bool(bits != 0),
            ColumnType::Int => Cell::Int(bits as i64),
            ColumnType::UInt => Cell::UInt(bits),
            ColumnType::Float => Cell::Float(f64::from_bits(bits)),
            ColumnType::Timestamp => Cell::Timestamp(bits as i64),
            ColumnType::Duration => Cell::Duration(bits as i64),
            ColumnType::String => unreachable!("a String column has texts"),
        }
    }

    /// Whether a cell is null
    ///
    /// # Panics
    ///
    /// For a row or a column that is not there.
    pub fn is_null(&self, row: usize, column: usize) -> bool {
        self.data[column].nulls[row]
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
        self.data.push(Data { values: Values::new(column_type, self.rows), nulls: vec![true; self.rows] });
        self.columns.push(Column { name, column_type });
        Ok(self.columns.len() - 1)
    }

    /// Adds a row of null cells: its index
    pub fn add_row(&mut self) -> usize {
        for data in &mut self.data {
            match &mut data.values {
                Values::Bits(bits) => bits.push(0),
                Values::Texts(texts) => texts.push(String::new()),
            }
            data.nulls.push(true);
        }
        self.rows += 1;
        self.rows - 1
    }

    /// Sets a cell to a value of the type of its column, or to null. Refuses another type.
    ///
    /// # Panics
    ///
    /// For a row or a column that is not there.
    pub fn set(&mut self, row: usize, column: usize, cell: Cell<'_>) -> Result<(), TableError> {
        let is = self.columns[column].column_type;
        match cell.column_type() {
            None => self.data[column].nulls[row] = true,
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
        let data = &mut self.data[column];
        data.nulls[row] = false;
        let bits = match (&mut data.values, cell) {
            (Values::Texts(texts), Cell::Text(text)) => return text.clone_into(&mut texts[row]),
            (Values::Bits(bits), _) => &mut bits[row],
            (Values::Texts(_), _) => unreachable!("a String column takes texts"),
        };
        *bits = match cell {
            Cell::Bool(value) => u64::from(value),
            Cell::Int(value) | Cell::Timestamp(value) | Cell::Duration(value) => value as u64,
            Cell::UInt(value) => value,
            Cell::Float(value) => value.to_bits(),
            Cell::Null | Cell::Text(_) => unreachable!("a cell with bits"),
        };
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
        let mut values = Values::new(to, self.rows);
        for row in 0..self.rows {
            let cell = self.cell(row, column);
            if cell == Cell::Null {
                continue;
            }
            let text = self.to_text(row, column);
            match &mut values {
                Values::Texts(texts) => texts[row] = text,
                Values::Bits(bits) => match convert(cell, &text, to) {
                    Some(converted) => bits[row] = converted,
                    None => {
                        let (table, column) = (self.name.clone(), self.columns[column].name.clone());
                        return Err(TableError::Convert { table, row: row + 1, column, text, to });
                    }
                },
            }
        }
        self.data[column].values = values;
        self.columns[column].column_type = to;
        Ok(())
    }
}

/// The bits of a cell that is not null in a type that is not String, from the cell and its text
fn convert(cell: Cell<'_>, text: &str, to: ColumnType) -> Option<u64> {
    let in_range = |value: f64, min: f64, end: f64| value == value.trunc() && value >= min && value < end;
    match (to, cell) {
        (ColumnType::Bool, _) => match text {
            "true" | "1" => Some(1),
            "false" | "0" => Some(0),
            _ => None,
        },
        (ColumnType::Int, Cell::Float(value)) => {
            in_range(value, -9_223_372_036_854_775_808.0, 9_223_372_036_854_775_808.0)
                .then_some(value as i64 as u64)
        }
        (ColumnType::Int, _) => parse_whole::<i64>(text).map(|value| value as u64),
        (ColumnType::UInt, Cell::Float(value)) => {
            in_range(value, 0.0, 18_446_744_073_709_551_616.0).then_some(value as u64)
        }
        (ColumnType::UInt, _) => parse_whole::<u64>(text),
        (ColumnType::Float, _) => parse_float(text).map(f64::to_bits),
        (ColumnType::Timestamp | ColumnType::Duration, Cell::Int(nanos)) => Some(nanos as u64),
        (ColumnType::Timestamp, Cell::Text(text)) => parse_timestamp(text).ok().map(|nanos| nanos as u64),
        (ColumnType::Duration, Cell::Text(text)) => parse_duration(text).ok().map(|nanos| nanos as u64),
        (ColumnType::Timestamp | ColumnType::Duration, _) => None,
        (ColumnType::String, _) => unreachable!("a String column has texts"),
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
