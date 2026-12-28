//! Rows of a table as records, and symbols from them

use super::{Cell, Table, TableError, float_text};
use crate::record::{Field, FieldType, RecordInfo};
use crate::symbol::{SymbolId, SymbolStore, SymbolTables};
use crate::text::{
    TextError, fail, format_duration, format_timestamp, parse_scalar, store_float, store_int, store_nanos,
    store_symbol_id_of, store_text, store_uint, symbol_name,
};

/// A value of a record as a column of a CSV
#[derive(Clone, Debug)]
pub(super) struct RecordColumn {
    /// `price`, `inner.x`, `values.2`, `h.name`
    pub(super) name: String,
    /// In a symbol, the name without the field of its parent: `name` for `h.name`. Else the name.
    pub(super) alias: String,
    pub(super) field: &'static Field,
    /// Of the value in the record
    pub(super) at: usize,
}

/// The columns of a record, in the order of its CSV, without its arrays
pub(super) fn record_columns(info: &RecordInfo) -> Vec<RecordColumn> {
    let mut columns = Vec::new();
    add_columns(&mut columns, info.fields, "", "", info.parent, 0);
    columns
}

/// The columns of the fields of a struct at `base`. `parent` is the parent of the struct if it is a symbol: its first
/// field, which the aliases skip.
fn add_columns(
    columns: &mut Vec<RecordColumn>,
    fields: &'static [Field],
    prefix: &str,
    alias: &str,
    parent: Option<&'static RecordInfo>,
    base: usize,
) {
    for field in fields {
        // The parent of a derived symbol is its first field
        let of_parent = parent.filter(|_| field.offset == 0 && matches!(field.ty, FieldType::Record(_)));
        for i in 0..field.count as usize {
            let suffix = if field.count == 1 { String::new() } else { format!(".{i}") };
            let name = format!("{prefix}{}{suffix}", field.name);
            let at = base + field.offset as usize + i * field.size as usize;
            let alias = match of_parent {
                Some(_) => alias.to_owned(),
                None => format!("{alias}{}{suffix}", field.name),
            };
            match field.ty {
                FieldType::Record(inner) => {
                    let alias = if of_parent.is_some() { alias } else { alias + "." };
                    let parent = of_parent.and_then(|parent| parent.parent);
                    add_columns(columns, inner.fields, &format!("{name}."), &alias, parent, at);
                }
                _ => columns.push(RecordColumn { alias, name, field, at }),
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Binding {
    field: &'static Field,
    at: usize,
    column: usize,
}

/// Reads the rows of a table as records of one type. Each field comes from the column of its name in a CSV: `price`,
/// `inner.x`, `values.2`. In a symbol, the fields of its parent also go without the name of the parent's field:
/// `name` for `h.name`. The cell is converted to the type of the field: a text is parsed, and a number must fit. A null
/// cell leaves the default of the field ([`RecordInfo::set_defaults`]: 0 in a symbol), or [`SymbolId::UNDEFINED`] in a
/// [`SymbolIdOf`](crate::SymbolIdOf). Columns without a field are ignored.
///
/// ```
/// use nodenative_core::table::{RowReader, parse_csv};
/// use nodenative_core::{MainSymbol, Record};
///
/// let table = parse_csv("venues", "name,country\nXNAS,US\n", b',', "venues.csv")?;
/// let venues: Vec<MainSymbol> = table.rows()?;
/// assert_eq!(venues[0].name(), "XNAS");
///
/// let mut record = vec![0u8; MainSymbol::INFO.size as usize];
/// RowReader::new(&table, MainSymbol::INFO)?.read(0, &mut record, None)?;
/// # Ok::<(), nodenative_core::table::TableError>(())
/// ```
#[derive(Clone, Debug)]
pub struct RowReader<'a> {
    table: &'a Table,
    info: &'static RecordInfo,
    bindings: Vec<Binding>,
}

impl<'a> RowReader<'a> {
    /// Refuses a record with arrays, and a field without a column
    pub fn new(table: &'a Table, info: &'static RecordInfo) -> Result<Self, TableError> {
        if !info.arrays.is_empty() {
            return Err(TableError::VectorRecord { table: table.name().into(), record: info.name });
        }
        let (mut bindings, mut missing) = (Vec::new(), Vec::new());
        for column in record_columns(info) {
            match table.find(&column.name).or_else(|| table.find(&column.alias)) {
                Some(index) => bindings.push(Binding { field: column.field, at: column.at, column: index }),
                None => missing.push(column.alias),
            }
        }
        if !missing.is_empty() {
            let (table, columns) = (table.name().into(), missing.join(", "));
            return Err(TableError::NoColumns { table, columns, record: info.name });
        }
        Ok(Self { table, info, bindings })
    }

    /// Gives the struct of the record the defaults of its fields, then sets its fields from a row. The error names the
    /// row and the column: `table venues, row 3, column tick: x is not a number`. A text in a
    /// [`SymbolIdOf`](crate::SymbolIdOf) is the text of a symbol of `tables`, looked up: without them, an ID.
    ///
    /// # Panics
    ///
    /// For a row that is not there, or a record shorter than the struct.
    pub fn read(
        &self,
        row: usize,
        record: &mut [u8],
        tables: Option<&dyn SymbolTables>,
    ) -> Result<(), TableError> {
        let size = self.info.size as usize;
        assert!(record.len() >= size, "{} bytes are not a record {}", record.len(), self.info);
        self.info.set_defaults(record);
        for binding in &self.bindings {
            let cell = self.table.cell(row, binding.column);
            if cell == Cell::Null {
                if binding.field.symbol().is_some() {
                    store_symbol_id_of(record, binding.at, SymbolId::UNDEFINED);
                }
                continue;
            }
            // The place only in an error: a text per cell made the rows 24 times slower in C++
            set_field(binding.field, record, binding.at, cell, "", tables).map_err(|mut error| {
                let column = self.table.columns()[binding.column].name();
                error.path = format!("table {}, row {}, column {column}", self.table.name(), row + 1);
                error
            })?;
        }
        Ok(())
    }
}

impl Table {
    /// The rows as records of `T`, with a [`RowReader`]
    pub fn rows<T: crate::Record + bytemuck::Pod>(&self) -> Result<Vec<T>, TableError> {
        let reader = RowReader::new(self, T::INFO)?;
        let mut records = vec![T::zeroed(); self.len()];
        for (row, record) in records.iter_mut().enumerate() {
            reader.read(row, bytemuck::bytes_of_mut(record), None)?;
        }
        Ok(records)
    }
}

/// Sets the field at `at` from a cell that is not null, as C++ `setField*`: a text is parsed as in a CSV, a number
/// must fit, a time or a duration is in nanoseconds in an integer field. A number is the ID of a symbol in a
/// [`SymbolIdOf`](crate::SymbolIdOf), not checked against its table. `path` is the place in the errors: the caller
/// may give it there instead.
fn set_field(
    field: &Field,
    record: &mut [u8],
    at: usize,
    cell: Cell<'_>,
    path: &str,
    tables: Option<&dyn SymbolTables>,
) -> Result<(), TextError> {
    let size = field.size;
    let float = |record: &mut [u8], value: f64| {
        store_float(record, at, size, value);
        Ok(())
    };
    let set_nanos = |record: &mut [u8], value: i64| {
        store_nanos(record, at, value);
        Ok(())
    };
    let symbol_id = |record: &mut [u8], id: u64| {
        store_symbol_id_of(record, at, SymbolId(id));
        Ok(())
    };
    match (cell, field.ty) {
        (_, FieldType::Record(_)) => unreachable!("a column is a value, not a struct"),
        (Cell::Null, _) => unreachable!("RowReader::read skips the null cells"),
        (Cell::Text(text), _) => parse_scalar(text, field, record, at, path, tables),
        (Cell::Bool(value), FieldType::Int | FieldType::UInt) => {
            set_field(field, record, at, Cell::Int(i64::from(value)), path, tables)
        }
        (Cell::Bool(value), FieldType::SymbolIdOf(_)) => {
            fail(path, format!("{value} is not the ID of a symbol"))
        }
        (Cell::Bool(value), FieldType::Text) => store_text(record, at, size, &value.to_string(), path),
        (Cell::Bool(value), _) => fail(path, format!("{value} is not a number")),
        (Cell::Int(value), FieldType::Int) => store_int(record, at, size, value, path),
        (Cell::Int(value), FieldType::UInt) if value < 0 => {
            fail(path, format!("{value} is not an unsigned integer"))
        }
        (Cell::Int(value), FieldType::UInt) => store_uint(record, at, size, value as u64, path),
        (Cell::Int(value), FieldType::Float) => float(record, value as f64),
        (Cell::Int(value), FieldType::Text) => store_text(record, at, size, &value.to_string(), path),
        (Cell::Int(value), FieldType::Timestamp | FieldType::Duration) => set_nanos(record, value),
        (Cell::Int(value), FieldType::SymbolIdOf(_)) if value < 0 => {
            fail(path, format!("{value} is not the ID of a symbol"))
        }
        (Cell::Int(value), FieldType::SymbolIdOf(_)) => symbol_id(record, value as u64),
        (Cell::UInt(value), FieldType::UInt) => store_uint(record, at, size, value, path),
        (Cell::UInt(value), FieldType::SymbolIdOf(_)) => symbol_id(record, value),
        (Cell::UInt(value), FieldType::Float) => float(record, value as f64),
        (Cell::UInt(value), FieldType::Text) => store_text(record, at, size, &value.to_string(), path),
        (Cell::UInt(value), _) => match i64::try_from(value) {
            Ok(value) => set_field(field, record, at, Cell::Int(value), path, tables),
            Err(_) => fail(path, format!("{value} doesn't fit in 8 bytes")),
        },
        (Cell::Float(value), FieldType::Float) => float(record, value),
        (Cell::Float(value), FieldType::Text) => store_text(record, at, size, &float_text(value), path),
        (Cell::Float(value), FieldType::Int | FieldType::UInt | FieldType::SymbolIdOf(_)) => {
            // 2^63 is the first double above i64::MAX
            let integer = value == value.trunc()
                && (-9_223_372_036_854_775_808.0..18_446_744_073_709_551_616.0).contains(&value);
            match () {
                _ if !integer => fail(path, format!("{} is not an integer", float_text(value))),
                _ if value >= 9_223_372_036_854_775_808.0 => {
                    set_field(field, record, at, Cell::UInt(value as u64), path, tables)
                }
                _ => set_field(field, record, at, Cell::Int(value as i64), path, tables),
            }
        }
        (Cell::Float(value), FieldType::Timestamp) => {
            fail(path, format!("{} is not a time", float_text(value)))
        }
        (Cell::Float(value), _) => fail(path, format!("{} is not a duration", float_text(value))),
        (Cell::Timestamp(nanos) | Cell::Duration(nanos), _) => {
            let timestamp = matches!(cell, Cell::Timestamp(_));
            // Only for a text field and the errors
            let text = || if timestamp { format_timestamp(nanos) } else { format_duration(nanos) };
            match field.ty {
                FieldType::Timestamp if timestamp => set_nanos(record, nanos),
                FieldType::Duration if !timestamp => set_nanos(record, nanos),
                FieldType::Timestamp => fail(path, format!("{} is not a time", text())),
                FieldType::Duration => fail(path, format!("{} is not a duration", text())),
                FieldType::Int | FieldType::UInt => {
                    set_field(field, record, at, Cell::Int(nanos), path, tables)
                }
                FieldType::Text => store_text(record, at, size, &text(), path),
                FieldType::SymbolIdOf(_) => fail(path, format!("{} is not the ID of a symbol", text())),
                _ => fail(path, format!("{} is not a number", text())),
            }
        }
    }
}

/// Adds a symbol to the store for each row, read by a [`RowReader`] with `tables`: the number added. Refuses more rows
/// than the room left, and two rows of one symbol, or a row of a symbol that is there already. Not for symbols with
/// arrays.
pub fn add_symbols(
    store: &SymbolStore,
    table: &Table,
    tables: Option<&dyn SymbolTables>,
) -> Result<usize, TableError> {
    let info = store.info();
    let reader = RowReader::new(table, info)?;
    let room = store.capacity() - store.len();
    let no_room =
        || TableError::NoRoom { table: table.name().into(), rows: table.len(), record: info.name, room };
    if table.len() as u64 > room {
        return Err(no_room());
    }
    let before = store.len();
    let size = info.size as usize;
    let (mut record, mut key) = (vec![0u64; size.div_ceil(8)], Vec::new());
    for row in 0..table.len() {
        let bytes = &mut bytemuck::cast_slice_mut::<u64, u8>(&mut record)[..size];
        reader.read(row, bytes, tables)?;
        let id = store.intern_received(info.size, info.size, bytes, &mut key).map_err(|_| no_room())?;
        if id.0 < before + row as u64 {
            let first =
                id.0.checked_sub(before).map_or(String::new(), |first| format!(", in row {}", first + 1));
            let (table, symbol) = (table.name().into(), symbol_name(info, bytes));
            return Err(TableError::SymbolTwice { table, row: row + 1, symbol, first });
        }
    }
    Ok(table.len())
}
