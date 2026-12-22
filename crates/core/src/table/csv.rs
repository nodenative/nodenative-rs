//! The csv format of tables (RFC 4180)

use super::{Table, TableBuilder, TableError};

/// The delimiter of a CSV from its text in a config: one character, not a quote or a line break
pub fn check_delimiter(text: &str) -> Result<u8, TableError> {
    match text.as_bytes() {
        [delimiter] if !matches!(delimiter, b'"' | b'\n' | b'\r') => Ok(*delimiter),
        _ => Err(TableError::Delimiter),
    }
}

/// Reads a CSV: a header with the names of the columns, then a row per line. Quoted cells may have the delimiter, `""`
/// for a quote, and line breaks. An empty cell is null, an empty line is skipped, and a UTF-8 byte order mark at the
/// start too. The cells take types as [`RowBuilder::set_csv`](super::RowBuilder::set_csv) says. `at` names the text
/// in errors: `at:line: why`.
///
/// ```
/// use nodenative_core::table::{Cell, parse_csv};
///
/// let table = parse_csv("venues", "mic,name,tick\nXNAS,\"Nasdaq, Inc\",0.01\n", b',', "venues.csv")?;
/// assert_eq!(table.cell(0, 1), Cell::Text("Nasdaq, Inc"));
///
/// let error = parse_csv("venues", "mic,name\nXNAS\n", b',', "venues.csv").unwrap_err();
/// assert_eq!(error.to_string(), "venues.csv:2: 1 cell, the header has 2");
/// # Ok::<(), nodenative_core::table::TableError>(())
/// ```
pub fn parse_csv(name: impl Into<String>, text: &str, delimiter: u8, at: &str) -> Result<Table, TableError> {
    // The cells are slices of the text between ASCII bytes, so whole characters
    if !delimiter.is_ascii() || matches!(delimiter, b'"' | b'\n' | b'\r') {
        return Err(TableError::Delimiter);
    }
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let bytes = text.as_bytes();
    let fail = |line: usize, why: String| TableError::Read { at: format!("{at}:{line}"), why };
    let end_of = |from: usize, stop: &dyn Fn(u8) -> bool| {
        bytes[from..].iter().position(|&b| stop(b)).map_or(bytes.len(), |n| from + n)
    };
    let mut builder = TableBuilder::new(name);
    let mut cells: Vec<String> = Vec::new();
    let (mut line, mut i, mut columns, mut header) = (1, 0, 0, true);
    while i < bytes.len() {
        // One record: cells to the end of a line that is not in quotes
        let first = line;
        cells.clear();
        cells.push(String::new());
        let mut quoted = false;
        while let Some(&c) = bytes.get(i) {
            let cell = cells.last_mut().expect("a record has a cell");
            if c == b'\n' || c == b'\r' {
                i += if c == b'\r' && bytes.get(i + 1) == Some(&b'\n') { 2 } else { 1 };
                line += 1;
                break;
            }
            if c == delimiter {
                cells.push(String::new());
                quoted = false;
                i += 1;
            } else if c == b'"' && cell.is_empty() && !quoted {
                quoted = true;
                i += 1;
                loop {
                    match bytes.get(i) {
                        None => return Err(fail(first, "a quoted cell has no end quote".into())),
                        Some(b'"') if bytes.get(i + 1) == Some(&b'"') => {
                            cell.push('"');
                            i += 2;
                        }
                        Some(b'"') => {
                            i += 1;
                            break;
                        }
                        Some(_) => {
                            let end = end_of(i, &|b| b == b'"');
                            line += bytes[i..end].iter().filter(|&&b| b == b'\n').count();
                            cell.push_str(&text[i..end]);
                            i = end;
                        }
                    }
                }
                if bytes.get(i).is_some_and(|&b| b != delimiter && b != b'\n' && b != b'\r') {
                    return Err(fail(line, "text after the end quote of a cell".into()));
                }
            } else {
                let end = end_of(i, &|b| b == delimiter || b == b'\n' || b == b'\r');
                cell.push_str(&text[i..end]);
                i = end;
            }
        }
        if cells.len() == 1 && cells[0].is_empty() && !quoted {
            continue; // an empty line
        }
        if header {
            for cell in &cells {
                if cell.is_empty() {
                    return Err(fail(first, "a column without a name".into()));
                }
                if builder.column(cell) != columns {
                    return Err(fail(first, format!("two columns {cell}")));
                }
                columns += 1;
            }
            header = false;
            continue;
        }
        if cells.len() != columns {
            let n = cells.len();
            let unit = if n == 1 { "cell" } else { "cells" };
            return Err(fail(first, format!("{n} {unit}, the header has {columns}")));
        }
        let mut row = builder.add_row();
        for (column, cell) in cells.iter().enumerate() {
            row.set_csv(column, cell);
        }
    }
    if header {
        return Err(TableError::Read { at: at.into(), why: "no header".into() });
    }
    Ok(builder.finish())
}
