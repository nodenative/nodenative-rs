//! A table from cells whose types are not known before

use super::{Cell, ColumnType, Table, float_text, parse_whole};
use crate::text::json::number_end;

/// A cell before the type of its column is known
#[derive(Clone, Debug, Default, PartialEq)]
enum Pending {
    #[default]
    Null,
    Bool(bool),
    Int(i64),
    /// Above `i64::MAX`
    UInt(u64),
    /// With the text it came with, empty if none
    Float(f64, String),
    Text(String),
}

/// Builds a table from cells whose types are not known before: CSV texts, JSON values, the values of a config. Each
/// column takes the type of its values:
///
/// | Values | Type |
/// |---|---|
/// | Integers | `int`, `uint` if one is above `i64::MAX` |
/// | Integers and other numbers, or a negative integer and one above `i64::MAX` | `float` |
/// | `true` and `false` | `bool` |
/// | Texts, or booleans with numbers | `string`, where the other values keep their text |
/// | Only nulls | `int` |
///
/// ```
/// use nodenative_core::table::{Cell, ColumnType, TableBuilder};
///
/// let mut builder = TableBuilder::new("fees");
/// let mut row = builder.add_row();
/// let (venue, fee) = (row.column("venue"), row.column("fee"));
/// row.set_text(venue, "XNAS");
/// row.set_int(fee, 1);
/// let mut row = builder.add_row();
/// row.set_csv(venue, "XLON");
/// row.set_csv(fee, "0.5");
/// let table = builder.finish();
/// assert_eq!(table.columns()[1].column_type(), ColumnType::Float);
/// assert_eq!(table.cell(0, 1), Cell::Float(1.0));
/// ```
#[derive(Clone, Debug, Default)]
pub struct TableBuilder {
    name: String,
    columns: Vec<String>,
    rows: Vec<Vec<Pending>>,
}

impl TableBuilder {
    pub fn new(name: impl Into<String>) -> Self {
        Self { name: name.into(), ..Self::default() }
    }

    /// The index of a column, added if new
    pub fn column(&mut self, name: &str) -> usize {
        match self.columns.iter().position(|known| known == name) {
            Some(index) => index,
            None => {
                self.columns.push(name.into());
                self.columns.len() - 1
            }
        }
    }

    /// Starts a row: the cells not set are null
    pub fn add_row(&mut self) -> RowBuilder<'_> {
        self.rows.push(Vec::new());
        RowBuilder { builder: self }
    }

    /// The table, with a type for each column
    pub fn finish(self) -> Table {
        let mut table = Table::new(self.name);
        for _ in &self.rows {
            table.add_row();
        }
        for (column, name) in self.columns.into_iter().enumerate() {
            let column_type = column_type(self.rows.iter().filter_map(|row| row.get(column)));
            let index =
                table.add_column(name, column_type).expect("the builder's columns have one name each");
            for (row, cells) in self.rows.iter().enumerate() {
                if let Some(cell) = cells.get(column) {
                    put(&mut table, row, index, cell, column_type);
                }
            }
        }
        table
    }
}

/// The type of a column, from its cells
fn column_type<'a>(cells: impl Iterator<Item = &'a Pending>) -> ColumnType {
    let (mut bool, mut int, mut uint, mut float, mut text, mut negative) =
        (false, false, false, false, false, false);
    for cell in cells {
        match cell {
            Pending::Null => {}
            Pending::Bool(_) => bool = true,
            Pending::Int(value) => (int, negative) = (true, negative || *value < 0),
            Pending::UInt(_) => uint = true,
            Pending::Float(..) => float = true,
            Pending::Text(_) => text = true,
        }
    }
    match () {
        _ if text || (bool && (int || uint || float)) => ColumnType::String,
        _ if bool => ColumnType::Bool,
        _ if float || (uint && negative) => ColumnType::Float,
        _ if uint => ColumnType::UInt,
        _ => ColumnType::Int,
    }
}

/// Sets a cell of a column of a type that its cells allow
fn put(table: &mut Table, row: usize, column: usize, cell: &Pending, column_type: ColumnType) {
    let text;
    let cell = match (cell, column_type) {
        (Pending::Null, _) => return,
        (Pending::Bool(value), ColumnType::String) => Cell::Text(if *value { "true" } else { "false" }),
        (Pending::Bool(value), _) => Cell::Bool(*value),
        (Pending::Int(value), ColumnType::String) => {
            text = value.to_string();
            Cell::Text(&text)
        }
        (Pending::Int(value), ColumnType::Float) => Cell::Float(*value as f64),
        (Pending::Int(value), ColumnType::UInt) => Cell::UInt(*value as u64),
        (Pending::Int(value), _) => Cell::Int(*value),
        (Pending::UInt(value), ColumnType::String) => {
            text = value.to_string();
            Cell::Text(&text)
        }
        (Pending::UInt(value), ColumnType::Float) => Cell::Float(*value as f64),
        (Pending::UInt(value), _) => Cell::UInt(*value),
        (Pending::Float(value, given), ColumnType::String) => {
            text = if given.is_empty() { float_text(*value) } else { given.clone() };
            Cell::Text(&text)
        }
        (Pending::Float(value, _), _) => Cell::Float(*value),
        (Pending::Text(value), _) => Cell::Text(value),
    };
    table.put(row, column, cell);
}

/// The last row of a [`TableBuilder`], to set its cells
#[derive(Debug)]
pub struct RowBuilder<'a> {
    builder: &'a mut TableBuilder,
}

impl RowBuilder<'_> {
    /// The index of a column, added if new
    pub fn column(&mut self, name: &str) -> usize {
        self.builder.column(name)
    }

    /// # Panics
    ///
    /// For a column that [`column`](Self::column) didn't give.
    fn cell(&mut self, column: usize) -> &mut Pending {
        assert!(column < self.builder.columns.len(), "column {column} of {} is not there", self.builder.name);
        let row = self.builder.rows.last_mut().expect("a RowBuilder has a row");
        if row.len() <= column {
            row.resize(column + 1, Pending::Null);
        }
        &mut row[column]
    }

    /// A cell from a CSV: `""` is null, `true` and `false` a boolean, a text with the form of a JSON number a number
    /// (`007` stays a text), anything else a text
    ///
    /// # Panics
    ///
    /// For a column that [`column`](Self::column) didn't give, as all setters.
    pub fn set_csv(&mut self, column: usize, text: &str) {
        let number = || {
            let integer = !text.contains(['.', 'e', 'E']);
            if integer && let Some(value) = parse_whole::<i64>(text) {
                return Pending::Int(value);
            }
            if integer && let Some(value) = parse_whole::<u64>(text) {
                return Pending::UInt(value);
            }
            match text.parse::<f64>() {
                Ok(value) if value.is_finite() => Pending::Float(value, text.into()),
                _ => Pending::Text(text.into()),
            }
        };
        *self.cell(column) = match text {
            "" => Pending::Null,
            "true" | "false" => Pending::Bool(text == "true"),
            _ if number_end(text.as_bytes(), 0) == Some(text.len()) => number(),
            _ => Pending::Text(text.into()),
        };
    }

    /// A text, which stays one
    pub fn set_text(&mut self, column: usize, text: &str) {
        *self.cell(column) = Pending::Text(text.into());
    }

    pub fn set_bool(&mut self, column: usize, value: bool) {
        *self.cell(column) = Pending::Bool(value);
    }

    pub fn set_int(&mut self, column: usize, value: i64) {
        *self.cell(column) = Pending::Int(value);
    }

    /// An `int` up to `i64::MAX`
    pub fn set_uint(&mut self, column: usize, value: u64) {
        *self.cell(column) = match i64::try_from(value) {
            Ok(value) => Pending::Int(value),
            Err(_) => Pending::UInt(value),
        };
    }

    pub fn set_float(&mut self, column: usize, value: f64) {
        *self.cell(column) = Pending::Float(value, String::new());
    }
}
