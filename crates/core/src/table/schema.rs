//! Records into a table: the columns that the records of a type give to the tables of other formats

use std::sync::Arc;

use super::rows::{RecordColumn, record_columns};
use super::{Cell, ColumnType, Table, TableError, float_text};
use crate::record::{Field, FieldType, RecordInfo};
use crate::symbol::{SymbolId, SymbolStore, SymbolTables};
use crate::text::{
    format_duration, format_float, format_timestamp, load_float, load_int, load_uint, text_at,
};

/// The columns of a table that the records of a type fill, as C++ `RecordSchema`: the column of the name of their
/// symbol, if there is one, then a column for each value of the record as in a CSV (`price`, `inner.x`, `levels.2`,
/// without the arrays of a vector record), renamed by the map `columns: {field: column}` of a config. The nodes that
/// write records into the tables of other formats take their columns from it.
///
/// In a [`Table`] ([`table`](Self::table), [`append`](Self::append)), a column has the type of its values
/// ([`type_of`](Self::type_of)), unless [`set_type`](Self::set_type) changes it. A [`SymbolIdOf`](crate::SymbolIdOf) is
/// the name of its symbol.
///
/// ```
/// # extern crate nodenative_core as nodenative;
/// use nodenative::table::{Cell, RecordSchema, SchemaRow};
/// use nodenative::{Record, message};
///
/// #[message("risk.Limit", version = 1)]
/// struct LimitMsg {
///     #[text]
///     symbol: [u8; 8],
///     max: i64,
/// }
///
/// let schema = RecordSchema::new(LimitMsg::INFO, &[("max", "max_qty")], &Vec::new(), "message risk.Limit", None)?;
/// let mut table = schema.table("limits");
/// let limit = LimitMsg { symbol: *b"AAPL\0\0\0\0", max: 100 };
/// schema.append(&mut table, &[SchemaRow { symbol: None, record: bytemuck::bytes_of(&limit) }]);
/// assert_eq!(table.cell(0, table.find("max_qty").unwrap()), Cell::Int(100));
/// assert_eq!(table.to_text(0, 0), "AAPL");
/// # Ok::<(), nodenative_core::table::TableError>(())
/// ```
#[derive(Clone, Debug)]
pub struct RecordSchema {
    symbol_column: Option<String>,
    columns: Vec<SchemaColumn>,
}

/// A column of a [`RecordSchema`]
#[derive(Clone, Debug)]
pub struct SchemaColumn {
    name: String,
    /// Its field in the config, for the errors: `price`, `inner.x`
    source: String,
    column_type: ColumnType,
    field: &'static Field,
    /// Of the value in the record
    at: usize,
    /// The symbols of a [`SymbolIdOf`](crate::SymbolIdOf)
    names: Option<Arc<SymbolStore>>,
}

impl SchemaColumn {
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Its field: `price`, `inner.x`
    pub fn source(&self) -> &str {
        &self.source
    }

    /// The type of its cells in a [`Table`]
    pub fn column_type(&self) -> ColumnType {
        self.column_type
    }

    pub fn field(&self) -> &'static Field {
        self.field
    }

    /// What it takes, for the errors: `the field price (i64)`
    pub fn describe(&self) -> String {
        format!("the field {} ({})", self.source, type_name(self.field))
    }
}

/// A record to [`append`](RecordSchema::append) to a table
#[derive(Clone, Copy, Debug)]
pub struct SchemaRow<'a> {
    /// The name of its symbol, null if `None`
    pub symbol: Option<&'a str>,
    /// Its bytes
    pub record: &'a [u8],
}

impl RecordSchema {
    /// The columns of the records of `info`. `renames`: the map `columns: {field: column}` of a config, all at once:
    /// `[("a", "b"), ("b", "a")]` swaps two columns; a field of a symbol's parent goes by its short name too, `name`
    /// for `h.name`, and an element by `levels[2]` or `levels.2`. `tables` give the names of the symbols of the
    /// [`SymbolIdOf`](crate::SymbolIdOf) fields. `what`: the records, for the errors: `message Order`.
    /// `symbol_column`: the column of the symbol's name, first. Refuses a field that the records don't have, two
    /// fields of one column, and a [`SymbolIdOf`](crate::SymbolIdOf) whose symbols have no table.
    pub fn new(
        info: &'static RecordInfo,
        renames: &[(&str, &str)],
        tables: &dyn SymbolTables,
        what: &str,
        symbol_column: Option<&str>,
    ) -> Result<Self, TableError> {
        let mut fields = record_columns(info);
        let sources: Vec<String> = fields.iter().map(|field| field.name.clone()).collect();
        rename(&mut fields, renames, what)?;
        for (i, field) in fields.iter().enumerate() {
            let name = &field.name;
            if symbol_column == Some(name.as_str()) {
                return Err(TableError::SymbolsColumn { what: what.into(), column: name.clone() });
            }
            if fields[i + 1..].iter().any(|other| other.name == *name) {
                return Err(TableError::OneColumnTwice { what: what.into(), column: name.clone() });
            }
        }
        let columns = fields
            .into_iter()
            .zip(sources)
            .map(|(RecordColumn { name, field, at, .. }, source)| {
                let names = match field.ty {
                    FieldType::SymbolIdOf(symbol_type) => {
                        let symbols = symbol_type().name;
                        let column = name.clone();
                        let none = || TableError::NoSymbolTable { what: what.into(), column, symbols };
                        Some(tables.find(symbol_type()).ok_or_else(none)?)
                    }
                    _ => None,
                };
                Ok(SchemaColumn { name, source, column_type: Self::type_of(field), field, at, names })
            })
            .collect::<Result<_, TableError>>()?;
        Ok(Self { symbol_column: symbol_column.map(str::to_owned), columns })
    }

    /// The column of the symbol's name
    pub fn symbol_column(&self) -> Option<&str> {
        self.symbol_column.as_deref()
    }

    /// Without the symbol's
    pub fn columns(&self) -> &[SchemaColumn] {
        &self.columns
    }

    /// The type of the values of a field in a [`Table`]: the field's own, `string` for a text and for a
    /// [`SymbolIdOf`](crate::SymbolIdOf) (the name of its symbol)
    pub fn type_of(field: &Field) -> ColumnType {
        match field.ty {
            FieldType::Int => ColumnType::Int,
            FieldType::UInt => ColumnType::UInt,
            FieldType::Float => ColumnType::Float,
            FieldType::Timestamp => ColumnType::Timestamp,
            FieldType::Duration => ColumnType::Duration,
            FieldType::Text | FieldType::SymbolIdOf(_) | FieldType::Record(_) => ColumnType::String,
        }
    }

    /// Whether a column of type `to` takes the values of a field: the type of [`type_of`](Self::type_of); a `string`
    /// any (their text, as in a CSV); a `float` a number; an `int` an unsigned integer of up to 4 bytes, a time or a
    /// duration (nanoseconds); a `uint` the ID of a symbol
    pub fn takes(to: ColumnType, field: &Field) -> bool {
        to == ColumnType::String
            || to == Self::type_of(field)
            || match to {
                ColumnType::Float => matches!(field.ty, FieldType::Int | FieldType::UInt),
                ColumnType::Int => {
                    (field.ty == FieldType::UInt && field.size <= 4)
                        || matches!(field.ty, FieldType::Timestamp | FieldType::Duration)
                }
                ColumnType::UInt => matches!(field.ty, FieldType::SymbolIdOf(_)),
                _ => false,
            }
    }

    /// Changes the type of a column (an index of [`columns`](Self::columns)) in a [`Table`]. Refuses a type that
    /// doesn't take its values ([`takes`](Self::takes)).
    ///
    /// # Panics
    ///
    /// For a column that is not there.
    pub fn set_type(&mut self, column: usize, to: ColumnType) -> Result<(), TableError> {
        let column = &mut self.columns[column];
        if !Self::takes(to, column.field) {
            return Err(TableError::CantTake { column: column.name.clone(), to, what: column.describe() });
        }
        column.column_type = to;
        Ok(())
    }

    /// An empty table of these columns, that of the symbol's name first (`string`)
    pub fn table(&self, name: impl Into<String>) -> Table {
        let mut table = Table::new(name);
        let columns = self.symbol_column.iter().map(|column| (column.as_str(), ColumnType::String));
        for (name, column_type) in
            columns.chain(self.columns.iter().map(|c| (c.name.as_str(), c.column_type)))
        {
            table.add_column(name, column_type).expect("the columns of a schema have one name each");
        }
        table
    }

    /// Appends a row for each record to a table of [`table`](Self::table): the name of its symbol, then the value of
    /// each column. The rows are added at once, then their cells column by column.
    ///
    /// # Panics
    ///
    /// For a table of other columns, or a record shorter than the type.
    pub fn append(&self, table: &mut Table, rows: &[SchemaRow<'_>]) {
        let first = table.add_rows(rows.len());
        let mut c = 0;
        if self.symbol_column.is_some() {
            for (r, row) in rows.iter().enumerate() {
                if let Some(symbol) = row.symbol {
                    table.put(first + r, 0, Cell::Text(symbol));
                }
            }
            c = 1;
        }
        let mut text = String::new();
        for column in &self.columns {
            if !fill(table, first, c, column, rows) {
                for (r, row) in rows.iter().enumerate() {
                    set(table, first + r, c, column, row.record, &mut text);
                }
            }
            c += 1;
        }
    }
}

/// Renames the columns of `fields` by the map of a config, all at once: the fields are found by their own names
fn rename(fields: &mut [RecordColumn], renames: &[(&str, &str)], what: &str) -> Result<(), TableError> {
    let names: Vec<(String, String)> =
        fields.iter().map(|field| (field.name.clone(), field.alias.clone())).collect();
    let mut renamed = vec![false; fields.len()];
    for &(field, column) in renames {
        let name = csv_name(field);
        let found =
            names.iter().position(|(own, alias)| *own == name || (!alias.is_empty() && *alias == name));
        let Some(index) = found else {
            return Err(TableError::NoField { what: what.into(), field: field.into() });
        };
        if column.is_empty() {
            return Err(TableError::EmptyColumn { field: field.into() });
        }
        if std::mem::replace(&mut renamed[index], true) {
            return Err(TableError::NamedTwice { field: names[index].0.clone() });
        }
        fields[index].name = column.into();
    }
    Ok(())
}

/// The name of the column of a CSV for a field of a config: `levels.2` for `levels[2]`
fn csv_name(field: &str) -> String {
    let mut name = String::with_capacity(field.len());
    let mut rest = field;
    while let Some(open) = rest.find('[') {
        let close = rest[open..].find(']').map(|close| open + close);
        match close {
            Some(close) if close > open + 1 && rest[open + 1..close].bytes().all(|c| c.is_ascii_digit()) => {
                name.push_str(&rest[..open]);
                name.push('.');
                name.push_str(&rest[open + 1..close]);
                rest = &rest[close + 1..];
            }
            _ => {
                name.push_str(&rest[..=open]);
                rest = &rest[open + 1..];
            }
        }
    }
    name.push_str(rest);
    name
}

/// The Rust type of a field, for the errors: `i64`, `u32`, `f32`, `[u8; 8]`, `#[timestamp] i64`,
/// `SymbolIdOf<risk.Flow>`
fn type_name(field: &Field) -> String {
    let bits = field.size * 8;
    match field.ty {
        FieldType::Int => format!("i{bits}"),
        FieldType::UInt => format!("u{bits}"),
        FieldType::Float => format!("f{bits}"),
        FieldType::Text => format!("[u8; {}]", field.size),
        FieldType::Timestamp => "#[timestamp] i64".into(),
        FieldType::Duration => "#[duration] i64".into(),
        FieldType::SymbolIdOf(symbol_type) => format!("SymbolIdOf<{}>", symbol_type().name),
        FieldType::Record(_) => "a struct".into(),
    }
}

/// Sets the cells of a column from the rows at once, in a loop for its type, if all have a value: false for a
/// [`SymbolIdOf`](crate::SymbolIdOf) and the texts of values, which [`set`] sets one at a time
fn fill(table: &mut Table, first: usize, c: usize, column: &SchemaColumn, rows: &[SchemaRow<'_>]) -> bool {
    let SchemaColumn { field, at, column_type: to, .. } = *column;
    let size = field.size;
    let data = &mut table.data[c];
    let records = rows.iter().map(|row| row.record);
    match (field.ty, to) {
        (FieldType::Int, ColumnType::Int) => data.fill(first, records.map(|r| load_int(r, at, size))),
        (FieldType::Int, ColumnType::Float) => {
            data.fill(first, records.map(|r| load_int(r, at, size) as f64))
        }
        (FieldType::UInt, ColumnType::UInt) => data.fill(first, records.map(|r| load_uint(r, at, size))),
        // Up to 4 bytes (takes)
        (FieldType::UInt, ColumnType::Int) => {
            data.fill(first, records.map(|r| load_uint(r, at, size) as i64))
        }
        (FieldType::UInt, ColumnType::Float) => {
            data.fill(first, records.map(|r| load_uint(r, at, size) as f64))
        }
        (FieldType::Float, ColumnType::Float) => data.fill(first, records.map(|r| load_float(r, at, size))),
        (
            FieldType::Timestamp | FieldType::Duration,
            ColumnType::Timestamp | ColumnType::Duration | ColumnType::Int,
        ) => data.fill(first, records.map(|r| load_int(r, at, 8))),
        (FieldType::Text, _) => {
            let texts = data.texts_mut().expect("a string column");
            for (r, record) in records.enumerate() {
                texts.set(first + r, &text_at(record, at, size));
            }
            data.mark_valid(first, rows.len());
        }
        _ => return false,
    }
    true
}

/// Sets the cell of a column that [`fill`] doesn't: a [`SymbolIdOf`](crate::SymbolIdOf), null without a symbol, or the
/// text of a value in a `string` column, as in a CSV. `text`: room for that text.
fn set(table: &mut Table, row: usize, c: usize, column: &SchemaColumn, record: &[u8], text: &mut String) {
    let SchemaColumn { field, at, column_type: to, .. } = *column;
    let size = field.size;
    match field.ty {
        FieldType::SymbolIdOf(_) => {
            let (id, names) =
                (load_uint(record, at, 8), column.names.as_ref().expect("a table of its symbols"));
            if id == SymbolId::UNDEFINED.0 || id >= names.len() {
                return; // null: no symbol, or none of its table
            }
            if to == ColumnType::UInt {
                return table.put(row, c, Cell::UInt(id));
            }
            table.put(row, c, Cell::Text(&names.text(SymbolId(id))));
        }
        FieldType::Int => put_text(table, row, c, text, load_int(record, at, size)),
        FieldType::UInt => put_text(table, row, c, text, load_uint(record, at, size)),
        FieldType::Float => {
            let value = load_float(record, at, size);
            let value =
                if size == 4 && value.is_finite() { format_float(value as f32) } else { float_text(value) };
            table.put(row, c, Cell::Text(&value));
        }
        FieldType::Timestamp => table.put(row, c, Cell::Text(&format_timestamp(load_int(record, at, 8)))),
        FieldType::Duration => table.put(row, c, Cell::Text(&format_duration(load_int(record, at, 8)))),
        FieldType::Text | FieldType::Record(_) => unreachable!("filled at once, or columns of its own"),
    }
}

/// A number as the text of a `string` cell
fn put_text(table: &mut Table, row: usize, c: usize, text: &mut String, value: impl std::fmt::Display) {
    use std::fmt::Write;
    text.clear();
    let _ = write!(text, "{value}");
    table.put(row, c, Cell::Text(text));
}
