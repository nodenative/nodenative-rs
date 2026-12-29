//! The result of a query into a table: a column per column of the result, of the type that keeps its values

use libduckdb_sys::{
    DUCKDB_TYPE_DUCKDB_TYPE_BIGINT as BIGINT, DUCKDB_TYPE_DUCKDB_TYPE_BOOLEAN as BOOLEAN,
    DUCKDB_TYPE_DUCKDB_TYPE_DATE as DATE, DUCKDB_TYPE_DUCKDB_TYPE_DECIMAL as DECIMAL,
    DUCKDB_TYPE_DUCKDB_TYPE_DOUBLE as DOUBLE, DUCKDB_TYPE_DUCKDB_TYPE_ENUM as ENUM,
    DUCKDB_TYPE_DUCKDB_TYPE_FLOAT as FLOAT, DUCKDB_TYPE_DUCKDB_TYPE_HUGEINT as HUGEINT,
    DUCKDB_TYPE_DUCKDB_TYPE_INTEGER as INTEGER, DUCKDB_TYPE_DUCKDB_TYPE_INTERVAL as INTERVAL,
    DUCKDB_TYPE_DUCKDB_TYPE_INVALID as INVALID, DUCKDB_TYPE_DUCKDB_TYPE_SMALLINT as SMALLINT,
    DUCKDB_TYPE_DUCKDB_TYPE_TIME as TIME, DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP as TIMESTAMP,
    DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_MS as TIMESTAMP_MS,
    DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_NS as TIMESTAMP_NS, DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_S as TIMESTAMP_S,
    DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_TZ as TIMESTAMP_TZ, DUCKDB_TYPE_DUCKDB_TYPE_TINYINT as TINYINT,
    DUCKDB_TYPE_DUCKDB_TYPE_UBIGINT as UBIGINT, DUCKDB_TYPE_DUCKDB_TYPE_UHUGEINT as UHUGEINT,
    DUCKDB_TYPE_DUCKDB_TYPE_UINTEGER as UINTEGER, DUCKDB_TYPE_DUCKDB_TYPE_USMALLINT as USMALLINT,
    DUCKDB_TYPE_DUCKDB_TYPE_UTINYINT as UTINYINT, DUCKDB_TYPE_DUCKDB_TYPE_VARCHAR as VARCHAR, duckdb_hugeint,
    duckdb_interval, duckdb_type, duckdb_uhugeint,
};
use nodenative_core::table::{ColumnType, Kept, Table};

use crate::DuckError;
use crate::ffi::{Column, LogicalType, QueryResult};

const NANOS_PER_DAY: i64 = 86_400 * 1_000_000_000;

/// A column of a result: its name, and its type in DuckDB and in the table
#[derive(Debug)]
struct ResultColumn {
    name: String,
    id: duckdb_type,
    column_type: ColumnType,
    /// The integer type of a DECIMAL or an ENUM
    internal: duckdb_type,
    /// What the integer of a DECIMAL is divided by: 10 to the power of its scale
    divisor: f64,
    /// The texts of an ENUM, by code
    dictionary: Vec<String>,
}

/// The column of a type of DuckDB; refuses one that a table doesn't have
fn column_of(name: String, logical: &LogicalType) -> Result<ResultColumn, DuckError> {
    let id = logical.id();
    let mut column = ResultColumn {
        name,
        id,
        column_type: ColumnType::Int,
        internal: INVALID,
        divisor: 1.0,
        dictionary: vec![],
    };
    column.column_type = match id {
        BOOLEAN => ColumnType::Bool,
        TINYINT | SMALLINT | INTEGER | BIGINT | UTINYINT | USMALLINT | UINTEGER => ColumnType::Int,
        UBIGINT => ColumnType::UInt,
        FLOAT | DOUBLE | HUGEINT | UHUGEINT => ColumnType::Float,
        DECIMAL => {
            let scale;
            (column.internal, scale) = logical.decimal();
            column.divisor = (0..scale).fold(1.0, |divisor, _| divisor * 10.0);
            ColumnType::Float
        }
        VARCHAR => ColumnType::String,
        ENUM => {
            (column.internal, column.dictionary) = logical.enumeration();
            ColumnType::String
        }
        TIMESTAMP | TIMESTAMP_S | TIMESTAMP_MS | TIMESTAMP_NS | TIMESTAMP_TZ | DATE => ColumnType::Timestamp,
        TIME | INTERVAL => ColumnType::Duration,
        _ => return Err(DuckError::ColumnType(column.name)),
    };
    Ok(column)
}

/// The table of a result, without a name
pub(crate) fn table_of(mut result: QueryResult) -> Result<Table, DuckError> {
    let mut table = Table::new("");
    let mut columns = Vec::new();
    for k in 0..result.column_count() {
        let column = column_of(result.column_name(k), &result.column_type(k))?;
        let two = |_| DuckError::TwoColumns(column.name.clone());
        table.add_column(column.name.clone(), column.column_type).map_err(two)?;
        columns.push(column);
    }
    let mut scratch = Scratch::default();
    while let Some(chunk) = result.next_chunk() {
        let first = table.add_rows(chunk.len());
        for (k, column) in columns.iter().enumerate() {
            set_column(&mut table, first, k, column, &chunk.column(k), &mut scratch)?;
        }
    }
    Ok(table)
}

/// What the cells of a chunk become before they go into the table, when DuckDB doesn't keep them as the table does
#[derive(Default)]
struct Scratch {
    bools: Vec<bool>,
    integers: Vec<i64>,
    unsigned: Vec<u64>,
    numbers: Vec<f64>,
}

/// The cells of a column of a chunk into the table, from the row `first`: as they are when DuckDB keeps them as the
/// table does (BIGINT, UBIGINT, DOUBLE, TIMESTAMP_NS) and none is null, else converted. A null cell is not read:
/// DuckDB leaves anything in it.
fn set_column(
    table: &mut Table,
    first: usize,
    index: usize,
    column: &ResultColumn,
    cells: &Column<'_>,
    scratch: &mut Scratch,
) -> Result<(), DuckError> {
    let valid = cells.valid();
    // The row of an error, from 1
    let too_far = |row: usize| DuckError::TooFar { column: column.name.clone(), row: first + row + 1 };
    // Nanoseconds of a count of a unit
    let nanos = |row: usize, count: i64, unit: i64| count.checked_mul(unit).ok_or_else(|| too_far(row));
    // SAFETY: the type in which DuckDB keeps the cells of each type of column: an i8 for a TINYINT, a u8 of 0 or 1 for
    // a BOOLEAN... (`id`; `internal` for a DECIMAL or an ENUM), read in the rows with a value only
    unsafe {
        match column.id {
            BOOLEAN => {
                // A null cell may hold any byte, which is no bool: a u8 of the cells with a value
                let bools = gather(&mut scratch.bools, cells, |row| Ok(cells.at::<u8>(row) != 0))?;
                put::<bool>(table, index, first, bools, valid);
            }
            BIGINT | TIMESTAMP_NS => {
                put::<i64>(table, index, first, same(&mut scratch.integers, cells)?, valid)
            }
            UBIGINT => put::<u64>(table, index, first, same(&mut scratch.unsigned, cells)?, valid),
            DOUBLE => put::<f64>(table, index, first, same(&mut scratch.numbers, cells)?, valid),
            TINYINT | SMALLINT | INTEGER | UTINYINT | USMALLINT | UINTEGER => {
                let integers =
                    gather(&mut scratch.integers, cells, |row| Ok(integer(column.id, cells, row)))?;
                put::<i64>(table, index, first, integers, valid);
            }
            FLOAT | HUGEINT | UHUGEINT | DECIMAL => {
                let number = |row| match (column.id, column.internal) {
                    (FLOAT, _) => f64::from(cells.at::<f32>(row)),
                    (HUGEINT, _) | (DECIMAL, HUGEINT) => hugeint(cells.at(row)) as f64 / column.divisor,
                    (UHUGEINT, _) => uhugeint(cells.at(row)) as f64,
                    _ => integer(column.internal, cells, row) as f64 / column.divisor,
                };
                let numbers = gather(&mut scratch.numbers, cells, |row| Ok(number(row)))?;
                put::<f64>(table, index, first, numbers, valid);
            }
            VARCHAR => {
                let texts = texts_of(cells).map_err(|row| DuckError::NotUtf8 {
                    column: column.name.clone(),
                    row: first + row + 1,
                })?;
                put::<str>(table, index, first, &texts, valid);
            }
            ENUM => {
                let mut texts = Vec::with_capacity(cells.rows());
                for row in 0..cells.rows() {
                    texts.push(if cells.has(row) {
                        // A code that the dictionary doesn't have: none
                        let code = integer(column.internal, cells, row) as u64;
                        column.dictionary.get(code as usize).map_or("", String::as_str)
                    } else {
                        ""
                    });
                }
                put::<str>(table, index, first, &texts, valid);
            }
            TIMESTAMP | TIMESTAMP_TZ | TIMESTAMP_S | TIMESTAMP_MS | DATE | TIME | INTERVAL => {
                let integers = gather(&mut scratch.integers, cells, |row| match column.id {
                    TIMESTAMP | TIMESTAMP_TZ | TIME => nanos(row, cells.at(row), 1_000),
                    TIMESTAMP_S => nanos(row, cells.at(row), 1_000_000_000),
                    TIMESTAMP_MS => nanos(row, cells.at(row), 1_000_000),
                    DATE => nanos(row, i64::from(cells.at::<i32>(row)), NANOS_PER_DAY),
                    _ => {
                        let interval: duckdb_interval = cells.at(row);
                        if interval.months != 0 {
                            return Err(DuckError::Months {
                                column: column.name.clone(),
                                row: first + row + 1,
                            });
                        }
                        let days = nanos(row, i64::from(interval.days), NANOS_PER_DAY)?;
                        days.checked_add(nanos(row, interval.micros, 1_000)?).ok_or_else(|| too_far(row))
                    }
                })?;
                put::<i64>(table, index, first, integers, valid);
            }
            _ => unreachable!("a column of column_of()"),
        }
    }
    Ok(())
}

/// The texts of a VARCHAR column, `""` for a null cell; refuses a text that is not UTF-8, with its row. DuckDB's texts
/// are UTF-8 only if those that the C API wrote were. An ASCII text is checked inline: a `from_utf8` call for each
/// short text cost 30 to 50 ns a row of 3 texts, `is_ascii()` 10 to 20 (doc/benchmarks.md, DuckDB).
///
/// # Safety
///
/// The column is a VARCHAR.
unsafe fn texts_of<'a>(cells: &Column<'a>) -> Result<Vec<&'a str>, usize> {
    let mut texts = Vec::with_capacity(cells.rows());
    for row in 0..cells.rows() {
        if !cells.has(row) {
            texts.push("");
            continue;
        }
        // SAFETY: a VARCHAR, as the caller says, in a row with a value
        let bytes = unsafe { cells.bytes(row) };
        texts.push(if bytes.is_ascii() {
            // SAFETY: ASCII is UTF-8
            unsafe { str::from_utf8_unchecked(bytes) }
        } else {
            str::from_utf8(bytes).map_err(|_| row)?
        });
    }
    Ok(texts)
}

/// Sets the cells of a column from the row `first`, whose type is that of the column, in rows that are there
fn put<T: Kept + ?Sized>(
    table: &mut Table,
    index: usize,
    first: usize,
    cells: &[T::Value<'_>],
    valid: Option<&[u64]>,
) {
    table
        .set_cells::<T>(index, first, cells, valid)
        .expect("rows of the type of the column, added for the chunk");
}

/// The cells of a column: `of(row)` in the rows with a value, the default in the others
fn gather<'a, T: Copy + Default>(
    out: &'a mut Vec<T>,
    cells: &Column<'_>,
    mut of: impl FnMut(usize) -> Result<T, DuckError>,
) -> Result<&'a [T], DuckError> {
    out.clear();
    for row in 0..cells.rows() {
        out.push(if cells.has(row) { of(row)? } else { T::default() });
    }
    Ok(out)
}

/// The cells of a column that DuckDB keeps as `T`: those of the chunk when all have a value, else copied
///
/// # Safety
///
/// DuckDB keeps the cells of the column as `T`.
unsafe fn same<'a, T: Copy + Default>(out: &'a mut Vec<T>, cells: &Column<'a>) -> Result<&'a [T], DuckError> {
    match cells.valid() {
        // SAFETY: cells of T, as the caller says, all with a value
        None => Ok(unsafe { cells.all() }),
        // SAFETY: cells of T, as the caller says, in a row with a value
        Some(_) => gather(out, cells, |row| Ok(unsafe { cells.at(row) })),
    }
}

/// The value of a cell of an integer type of 8 to 64 bits but UBIGINT: TINYINT, UINTEGER, BIGINT...
///
/// # Safety
///
/// `id` is the type of the cells of the column, and the row has a value.
unsafe fn integer(id: duckdb_type, cells: &Column<'_>, row: usize) -> i64 {
    // SAFETY: cells of the type of `id`, as the caller says, in a row with a value
    unsafe {
        match id {
            TINYINT => i64::from(cells.at::<i8>(row)),
            SMALLINT => i64::from(cells.at::<i16>(row)),
            INTEGER => i64::from(cells.at::<i32>(row)),
            UTINYINT => i64::from(cells.at::<u8>(row)),
            USMALLINT => i64::from(cells.at::<u16>(row)),
            UINTEGER => i64::from(cells.at::<u32>(row)),
            _ => cells.at::<i64>(row),
        }
    }
}

fn hugeint(value: duckdb_hugeint) -> i128 {
    i128::from(value.upper) << 64 | i128::from(value.lower)
}

fn uhugeint(value: duckdb_uhugeint) -> u128 {
    u128::from(value.upper) << 64 | u128::from(value.lower)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ffi::Chunk;

    /// The texts of a chunk written through the C API, which DuckDB doesn't check, into rows from 2048: the table, or
    /// the error
    fn texts(written: &[&[u8]]) -> Result<Table, String> {
        let mut chunk = Chunk::new(&[VARCHAR]);
        {
            let mut column = chunk.column_mut(0);
            for (row, bytes) in written.iter().enumerate() {
                // SAFETY: a VARCHAR column
                unsafe { column.write_bytes(row, bytes) };
            }
        }
        chunk.set_len(written.len());
        let mut table = Table::new("");
        table.add_column("s", ColumnType::String).unwrap();
        let first = table.add_rows(2048 + written.len()) + 2048;
        let column = ResultColumn {
            name: "s".into(),
            id: VARCHAR,
            column_type: ColumnType::String,
            internal: INVALID,
            divisor: 1.0,
            dictionary: vec![],
        };
        let mut scratch = Scratch::default();
        match set_column(&mut table, first, 0, &column, &chunk.column(0), &mut scratch) {
            Ok(()) => Ok(table),
            Err(error) => Err(error.to_string()),
        }
    }

    /// DuckDB checks the texts that it reads, not those that the C API writes as they are: they may not be UTF-8
    #[test]
    fn texts_that_are_not_utf8() {
        let table = texts(&[b"fine", b"", "\u{e9}t\u{e9}".as_bytes(), b"0123456789abcdef"]).unwrap();
        let back: Vec<&str> = table.cells::<str>(0).unwrap().iter().skip(2048).collect();
        assert_eq!(back, ["fine", "", "\u{e9}t\u{e9}", "0123456789abcdef"]);
        assert_eq!(
            texts(&[b"fine", b"not \xff UTF-8"]).unwrap_err(),
            "column s, row 2050: a text that is not UTF-8"
        );
        assert_eq!(texts(&[b"\xff", b"fine"]).unwrap_err(), "column s, row 2049: a text that is not UTF-8");
        assert_eq!(texts(&[b"fine", b"\xc3"]).unwrap_err(), "column s, row 2050: a text that is not UTF-8");
        // Two halves of a character: the whole is UTF-8, not each
        assert_eq!(texts(&[b"a\xc3", b"\xa9"]).unwrap_err(), "column s, row 2049: a text that is not UTF-8");
        assert_eq!(
            texts(&[b"a", b"\xc3", b"\xa9b"]).unwrap_err(),
            "column s, row 2050: a text that is not UTF-8"
        );
    }
}
