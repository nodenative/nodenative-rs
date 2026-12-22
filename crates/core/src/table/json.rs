//! The json format of tables: an array of objects, or JSON lines

use super::{RowBuilder, Table, TableBuilder, TableError};
use crate::text::json::{Number, Value, parse};

/// Reads rows of JSON: an array of objects, or an object per line (JSON lines). A key is a column; an object inside
/// gives columns `key.inner`, an array `key.0`, `key.1`... A null and a missing key are null. `at` names the text in
/// errors: `at: why`, or `at:line: why` for JSON lines.
///
/// ```
/// use nodenative_core::table::{Cell, parse_json_rows};
///
/// let table = parse_json_rows("fees", r#"{"venue": "XNAS", "fee": {"maker": -0.2}}"#, "fees.json")?;
/// assert_eq!(table.columns()[1].name(), "fee.maker");
/// assert_eq!(table.cell(0, 1), Cell::Float(-0.2));
/// # Ok::<(), nodenative_core::table::TableError>(())
/// ```
pub fn parse_json_rows(name: impl Into<String>, text: &str, at: &str) -> Result<Table, TableError> {
    let mut builder = TableBuilder::new(name);
    if text.trim_start_matches([' ', '\t', '\r', '\n']).starts_with('[') {
        let read = |why: String| TableError::Read { at: at.into(), why };
        if let Value::Array(rows) = parse(text).map_err(read)? {
            for row in &rows {
                add_row(&mut builder, row, at)?;
            }
        }
        return Ok(builder.finish());
    }
    for (index, row) in text.split('\n').enumerate() {
        if row.trim_matches([' ', '\t', '\r']).is_empty() {
            continue;
        }
        let at = format!("{at}:{}", index + 1);
        let row = parse(row).map_err(|why| TableError::Read { at: at.clone(), why })?;
        add_row(&mut builder, &row, &at)?;
    }
    Ok(builder.finish())
}

fn add_row(builder: &mut TableBuilder, row: &Value<'_>, at: &str) -> Result<(), TableError> {
    if !matches!(row, Value::Object(_)) {
        return Err(TableError::Read { at: at.into(), why: "a row is an object".into() });
    }
    add(&mut builder.add_row(), "", row);
    Ok(())
}

/// A value under the name of its column, or the values inside it
fn add(row: &mut RowBuilder<'_>, column: &str, value: &Value<'_>) {
    match value {
        Value::Null => {}
        Value::Bool(value) => {
            let column = row.column(column);
            row.set_bool(column, *value);
        }
        Value::Number(text) => {
            let column = row.column(column);
            match Number::of(text) {
                Number::Int(value) => row.set_int(column, value),
                Number::UInt(value) => row.set_uint(column, value),
                Number::Float(value) => row.set_float(column, value),
            }
        }
        Value::Text(text) => {
            let column = row.column(column);
            row.set_text(column, text);
        }
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                add(row, &format!("{column}.{index}"), item);
            }
        }
        Value::Object(members) => {
            for (key, value) in members {
                match column {
                    "" => add(row, key, value),
                    _ => add(row, &format!("{column}.{key}"), value),
                }
            }
        }
    }
}
