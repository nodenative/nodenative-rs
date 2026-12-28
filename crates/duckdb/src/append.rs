//! A table into DuckDB: `CREATE OR REPLACE TABLE`, then its rows by chunks of vectors, a column at a time

use std::fmt::Write;

use libduckdb_sys as sys;
use nodenative_core::table::{ColumnType, Kept, Table};

use crate::DuckError;
use crate::ffi::{Appender, Chunk, ColumnMut, Connection, c_text, vector_size};

/// `text` in quotes, those inside doubled: an identifier with `"`, a literal with `'`
pub(crate) fn sql_quoted(text: &str, quote: char) -> String {
    let mut quoted = String::with_capacity(text.len() + 2);
    quoted.push(quote);
    for c in text.chars() {
        quoted.push(c);
        if c == quote {
            quoted.push(c);
        }
    }
    quoted.push(quote);
    quoted
}

/// The type of DuckDB that keeps the cells of a column: BIGINT, VARCHAR, TIMESTAMP_NS, INTERVAL...
pub(crate) fn sql_type(column_type: ColumnType) -> &'static str {
    match column_type {
        ColumnType::Bool => "BOOLEAN",
        ColumnType::Int => "BIGINT",
        ColumnType::UInt => "UBIGINT",
        ColumnType::Float => "DOUBLE",
        ColumnType::String => "VARCHAR",
        ColumnType::Timestamp => "TIMESTAMP_NS",
        ColumnType::Duration => "INTERVAL",
    }
}

/// The id of [`sql_type`]
pub(crate) fn type_id(column_type: ColumnType) -> sys::duckdb_type {
    match column_type {
        ColumnType::Bool => sys::DUCKDB_TYPE_DUCKDB_TYPE_BOOLEAN,
        ColumnType::Int => sys::DUCKDB_TYPE_DUCKDB_TYPE_BIGINT,
        ColumnType::UInt => sys::DUCKDB_TYPE_DUCKDB_TYPE_UBIGINT,
        ColumnType::Float => sys::DUCKDB_TYPE_DUCKDB_TYPE_DOUBLE,
        ColumnType::String => sys::DUCKDB_TYPE_DUCKDB_TYPE_VARCHAR,
        ColumnType::Timestamp => sys::DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_NS,
        ColumnType::Duration => sys::DUCKDB_TYPE_DUCKDB_TYPE_INTERVAL,
    }
}

/// Creates the table in DuckDB, or replaces the one of its name, and appends its rows. A table without columns is not
/// added: DuckDB has none.
pub(crate) fn add(connection: &mut Connection, table: &Table) -> Result<(), DuckError> {
    if table.columns().is_empty() {
        return Ok(());
    }
    let fail = |reason| DuckError::Add { table: table.name().to_owned(), reason };
    let name = c_text(table.name(), || format!("the name of table {}", table.name()))?;
    let mut create = format!("CREATE OR REPLACE TABLE {} (", sql_quoted(table.name(), '"'));
    for (k, column) in table.columns().iter().enumerate() {
        let separator = if k == 0 { "" } else { ", " };
        let (quoted, sql) = (sql_quoted(column.name(), '"'), sql_type(column.column_type()));
        write!(create, "{separator}{quoted} {sql}").expect("a String takes any text");
    }
    create.push(')');
    let create = c_text(&create, || format!("a column name of table {}", table.name()))?;
    connection.query(&create).map_err(fail)?;
    // SAFETY: the appender is dropped in this function, before the connection that it borrows
    let mut appender = unsafe { connection.appender(None, None, &name) }.map_err(fail)?;
    append_rows(&mut appender, table, &mut chunk_of(table)).map_err(fail)?;
    appender.close().map_err(fail)
}

/// An empty chunk of the types of the columns of a table, in DuckDB
pub(crate) fn chunk_of(table: &Table) -> Chunk {
    let types: Vec<sys::duckdb_type> =
        table.columns().iter().map(|column| type_id(column.column_type())).collect();
    Chunk::new(&types)
}

/// Appends the rows of a table, by chunks of columns: the cells of the types that DuckDB keeps as the table does are
/// copied as they are. `chunk`: from [`chunk_of`] a table of the same columns. Gives the error of DuckDB.
pub(crate) fn append_rows(appender: &mut Appender, table: &Table, chunk: &mut Chunk) -> Result<(), String> {
    let capacity = vector_size();
    assert_eq!(capacity % 64, 0, "a chunk of whole words of bits: {capacity} rows");
    for first in (0..table.len()).step_by(capacity) {
        let rows = capacity.min(table.len() - first);
        chunk.reset();
        for column in 0..table.columns().len() {
            fill(table, column, first, rows, chunk.column_mut(column));
        }
        chunk.set_len(rows);
        appender.append(chunk)?;
    }
    Ok(())
}

/// The cells of a column in the type it keeps
fn kept<T: Kept + ?Sized>(table: &Table, column: usize) -> T::Cells<'_> {
    table.cells::<T>(column).expect("the type that the column keeps")
}

/// The cells of the rows `first..first + rows` of a column into a vector of a chunk: as they are, but the durations
/// (microseconds in DuckDB). `first` is a multiple of 64: the bits of validity are copied by words.
fn fill(table: &Table, column: usize, first: usize, rows: usize, mut vector: ColumnMut<'_>) {
    let end = first + rows;
    // SAFETY: the vectors of the chunk have the types of `type_id`: BOOLEAN keeps a bool, BIGINT and TIMESTAMP_NS an
    // i64, UBIGINT a u64, DOUBLE an f64, INTERVAL a duckdb_interval, and VARCHAR takes bytes
    unsafe {
        match table.columns()[column].column_type() {
            ColumnType::Bool => vector.write(&kept::<bool>(table, column)[first..end]),
            ColumnType::Int | ColumnType::Timestamp => vector.write(&kept::<i64>(table, column)[first..end]),
            ColumnType::UInt => vector.write(&kept::<u64>(table, column)[first..end]),
            ColumnType::Float => vector.write(&kept::<f64>(table, column)[first..end]),
            ColumnType::Duration => {
                let nanos = &kept::<i64>(table, column)[first..end];
                let micros = |&nanos: &i64| sys::duckdb_interval { months: 0, days: 0, micros: nanos / 1000 };
                vector.write_each(nanos.iter().map(micros));
            }
            ColumnType::String => {
                let texts = kept::<str>(table, column);
                for row in 0..rows {
                    if !table.is_null(first + row, column) {
                        vector.write_bytes(row, texts.get(first + row).as_bytes());
                    }
                }
            }
        }
    }
    let valid = table.validity(column);
    if !valid.is_empty() {
        vector.write_valid(&valid[first / 64..end.div_ceil(64)]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quotes_are_doubled() {
        assert_eq!(sql_quoted("it's", '\''), "'it''s'");
        assert_eq!(sql_quoted("a \"b\"", '"'), "\"a \"\"b\"\"\"");
        assert_eq!(sql_quoted("", '"'), "\"\"");
    }
}
