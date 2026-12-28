//! Text forms of records: a pretty print for logs and tests, JSON and CSV, both ways. See `doc/text.md`.
//!
//! They are for tools, tests, configs and replays, not for the hot path: the binary record is what goes between
//! threads and processes. The fields are those that the macros describe ([`Field`]); a field whose name starts with
//! `_` has no text form.

pub(crate) mod json;
mod time;

use std::borrow::Cow;
use std::fmt::{self, Write};

use crate::record::{Dim, Field, FieldType, Fields, Record, RecordInfo};
use crate::symbol::{MainSymbol, SymbolId, SymbolStore, SymbolTables};
use json::{Number, Value};
pub use time::{format_duration, format_timestamp, parse_duration, parse_timestamp};

/// A text that isn't a record of the type: the path of the field and the reason, e.g.
/// `levels[2].price: 1.5 is not an integer`
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextError {
    /// `price`, `levels[2].price`, `legs.0.qty` in a CSV; empty for the whole text
    pub path: String,
    pub reason: String,
}

impl fmt::Display for TextError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.path.is_empty() {
            f.write_str(&self.reason)
        } else {
            write!(f, "{}: {}", self.path, self.reason)
        }
    }
}

impl std::error::Error for TextError {}

pub(crate) fn fail<T>(path: &str, reason: impl Into<String>) -> Result<T, TextError> {
    Err(TextError { path: path.into(), reason: reason.into() })
}

fn join(path: &str, name: &str) -> String {
    if path.is_empty() { name.into() } else { format!("{path}.{name}") }
}

#[derive(Clone, Copy, PartialEq)]
enum Style {
    Pretty,
    Json,
    Csv,
}

impl Style {
    fn separator(self) -> &'static str {
        if self == Self::Pretty { ", " } else { "," }
    }
}

/// How values are written: the style, and the tables that give the text of the symbols of [`SymbolIdOf`] fields
///
/// [`SymbolIdOf`]: crate::SymbolIdOf
#[derive(Clone, Copy)]
struct Form<'t> {
    style: Style,
    tables: Option<&'t dyn SymbolTables>,
}

// Values in memory: little endian, `size` bytes at `at`

/// A copy of a known size for 1, 2, 4 and 8 bytes, not a call of `memmove`: the mirror of [`store_int`]'s. Always
/// inline: in the loops of `RecordSchema::append`, the size of a column is the same for each row.
#[inline(always)]
pub(crate) fn load_uint(record: &[u8], at: usize, size: u32) -> u64 {
    match size {
        1 => u64::from(record[at]),
        2 => u64::from(u16::from_le_bytes([record[at], record[at + 1]])),
        4 => u64::from(u32::from_le_bytes(record[at..at + 4].try_into().expect("4 bytes"))),
        8 => u64::from_le_bytes(record[at..at + 8].try_into().expect("8 bytes")),
        _ => {
            let mut bytes = [0; 8];
            bytes[..size as usize].copy_from_slice(&record[at..at + size as usize]);
            u64::from_le_bytes(bytes)
        }
    }
}

#[inline]
pub(crate) fn load_int(record: &[u8], at: usize, size: u32) -> i64 {
    let shift = 64 - size * 8;
    // Sign extension of the low bytes
    ((load_uint(record, at, size) << shift) as i64) >> shift
}

#[inline]
pub(crate) fn load_float(record: &[u8], at: usize, size: u32) -> f64 {
    let bits = load_uint(record, at, size);
    if size == 4 { f64::from(f32::from_bits(bits as u32)) } else { f64::from_bits(bits) }
}

/// A text field up to its first 0, borrowed when it is UTF-8. `from_utf8` first: the chunks of `from_utf8_lossy` took
/// a fifth of the time of a batch of `RecordSchema::append`.
#[inline]
pub(crate) fn text_at(record: &[u8], at: usize, size: u32) -> Cow<'_, str> {
    let bytes = &record[at..at + size as usize];
    let bytes = &bytes[..bytes.iter().position(|&byte| byte == 0).unwrap_or(bytes.len())];
    match std::str::from_utf8(bytes) {
        Ok(text) => Cow::Borrowed(text),
        Err(_) => String::from_utf8_lossy(bytes),
    }
}

fn load_text(record: &[u8], at: usize, size: u32) -> String {
    text_at(record, at, size).into_owned()
}

fn bytes(size: u32) -> String {
    if size == 1 { "1 byte".into() } else { format!("{size} bytes") }
}

pub(crate) fn store_int(
    record: &mut [u8],
    at: usize,
    size: u32,
    value: i64,
    path: &str,
) -> Result<(), TextError> {
    let bits = size * 8;
    if bits < 64 && !(-(1_i64 << (bits - 1))..1_i64 << (bits - 1)).contains(&value) {
        return fail(path, format!("{value} doesn't fit in {}", bytes(size)));
    }
    store_bits(record, at, size, value as u64);
    Ok(())
}

/// The low `size` bytes of `bits`: a copy of a known size for 1, 2, 4 and 8, not a call of `memmove`
#[inline]
fn store_bits(record: &mut [u8], at: usize, size: u32, bits: u64) {
    let bytes = bits.to_le_bytes();
    match size {
        1 => record[at] = bytes[0],
        2 => record[at..at + 2].copy_from_slice(&bytes[..2]),
        4 => record[at..at + 4].copy_from_slice(&bytes[..4]),
        8 => record[at..at + 8].copy_from_slice(&bytes),
        _ => record[at..at + size as usize].copy_from_slice(&bytes[..size as usize]),
    }
}

pub(crate) fn store_uint(
    record: &mut [u8],
    at: usize,
    size: u32,
    value: u64,
    path: &str,
) -> Result<(), TextError> {
    if size < 8 && value >> (size * 8) != 0 {
        return fail(path, format!("{value} doesn't fit in {}", bytes(size)));
    }
    store_bits(record, at, size, value);
    Ok(())
}

pub(crate) fn store_float(record: &mut [u8], at: usize, size: u32, value: f64) {
    if size == 4 {
        record[at..at + 4].copy_from_slice(&(value as f32).to_le_bytes());
    } else {
        record[at..at + 8].copy_from_slice(&value.to_le_bytes());
    }
}

pub(crate) fn store_text(
    record: &mut [u8],
    at: usize,
    size: u32,
    text: &str,
    path: &str,
) -> Result<(), TextError> {
    if text.len() > size as usize {
        return fail(path, format!("a text of {} bytes, at most {size}", text.len()));
    }
    let field = &mut record[at..at + size as usize];
    field.fill(0);
    field[..text.len()].copy_from_slice(text.as_bytes());
    Ok(())
}

pub(crate) fn store_nanos(record: &mut [u8], at: usize, nanos: i64) {
    record[at..at + 8].copy_from_slice(&nanos.to_le_bytes());
}

/// The ID of a symbol in a [`SymbolIdOf`](crate::SymbolIdOf) field
pub(crate) fn store_symbol_id_of(record: &mut [u8], at: usize, id: SymbolId) {
    record[at..at + 8].copy_from_slice(&id.0.to_le_bytes());
}

/// A symbol by its ID: in its table, if there are tables
fn store_symbol_id(
    symbol_type: fn() -> &'static RecordInfo,
    record: &mut [u8],
    at: usize,
    id: u64,
    path: &str,
    tables: Option<&dyn SymbolTables>,
) -> Result<(), TextError> {
    if let Some(store) = tables.and_then(|tables| tables.find(symbol_type()))
        && id >= store.len()
    {
        return fail(path, format!("no symbol {id} in the table {}", store.info().name));
    }
    store_symbol_id_of(record, at, SymbolId(id));
    Ok(())
}

/// A symbol by its text in its table ([`SymbolStore::find_text`](crate::SymbolStore::find_text)), else by its ID;
/// [`SymbolId::UNDEFINED`] for an empty text
fn parse_symbol_id_of(
    text: &str,
    symbol_type: fn() -> &'static RecordInfo,
    record: &mut [u8],
    at: usize,
    path: &str,
    tables: Option<&dyn SymbolTables>,
) -> Result<(), TextError> {
    let id = match tables.and_then(|tables| tables.find(symbol_type())) {
        _ if text.is_empty() => SymbolId::UNDEFINED,
        Some(store) => match store.find_text(text) {
            Some(id) => id,
            None => return fail(path, format!("no symbol {text} in the table {}", store.info().name)),
        },
        None => match parse_integer(text) {
            Some(id) => SymbolId(id),
            None => {
                let name = symbol_type().name;
                return fail(
                    path,
                    format!("{text} is not the ID of a symbol {name}, and there is no table for its text"),
                );
            }
        },
    };
    store_symbol_id_of(record, at, id);
    Ok(())
}

/// Array `k` of a record, checked: its elements, `count` of them, are in the record and at least as large as those
/// of `info`. Panics if not, as [`Flex::array`](crate::Flex::array).
fn dim_of(info: &RecordInfo, record: &[u8], k: usize, count: impl Fn(&Dim) -> u32) -> Dim {
    let dim = info.dim(record, k);
    let fits = dim.count <= dim.capacity
        && dim.elem_size >= info.arrays[k].elem_size
        && u64::from(dim.offset) + u64::from(count(&dim)) * u64::from(dim.elem_size) <= record.len() as u64;
    assert!(fits, "the descriptor of an array doesn't fit its record: {dim:?}");
    dim
}

/// Panics for bytes fewer than the struct of the record
fn check_size(info: &RecordInfo, record: &[u8]) {
    assert!(record.len() >= info.size as usize, "{} bytes are not a record {info}", record.len());
}

// Writing

/// The shortest text that reads back as the same number, as C++ `std::to_chars` writes it: the digits closest to the
/// number (ties to even), in the shorter of the fixed and the scientific notation, the fixed one if they are as long:
/// `0.1`, `10000`, `1e+05`, `1e-07`. In the fixed notation an integer has all its digits, `18446744073709551616`.
pub(crate) fn format_float<T>(value: T) -> String
where
    T: Copy + PartialEq + fmt::Display + fmt::LowerExp + std::str::FromStr,
{
    let shortest = format!("{value:e}");
    let count = shortest.split('e').next().expect("a mantissa").bytes().filter(u8::is_ascii_digit).count();
    // Rust rounds a tie up in the last digit, C++ to the even one. Next to a power of 2 the closest digits may not
    // read back: then both write the shortest ones.
    let closest = format!("{value:.*e}", count - 1);
    let scientific = if closest.parse::<T>().is_ok_and(|back| back == value) { closest } else { shortest };
    let (mantissa, exponent) = scientific.split_once('e').expect("{:e} has an exponent");
    let exponent: i32 = exponent.parse().expect("an exponent");
    let (sign, digits) = match mantissa.strip_prefix('-') {
        Some(digits) => ("-", digits.replace('.', "")),
        None => ("", mantissa.replace('.', "")),
    };
    let fixed = if exponent >= count as i32 - 1 {
        // An integer, with all its digits
        format!("{value:.0}")
    } else if exponent >= 0 {
        let (whole, fraction) = digits.split_at(exponent as usize + 1);
        format!("{sign}{whole}.{fraction}")
    } else {
        format!("{sign}0.{}{digits}", "0".repeat(exponent.unsigned_abs() as usize - 1))
    };
    // C++ writes 1e+21 and 1e-07, Rust 1e21 and 1e-7
    let scientific =
        format!("{mantissa}e{}{:02}", if exponent < 0 { '-' } else { '+' }, exponent.unsigned_abs());
    if scientific.len() < fixed.len() { scientific } else { fixed }
}

/// Appends a text as a JSON string, quoted and escaped: `"a \"b\""`
pub fn write_json_string(out: &mut String, text: &str) {
    out.push('"');
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if u32::from(c) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", u32::from(c));
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// A value in words: quoted in JSON, and in a pretty print for a [`Text`](FieldType::Text) (`quote_pretty`)
fn write_words(out: &mut String, text: &str, style: Style, quote_pretty: bool) {
    if style == Style::Json || (style == Style::Pretty && quote_pretty) {
        write_json_string(out, text);
    } else {
        out.push_str(text);
    }
}

/// One value of a field that is not a record, at `at`
fn write_scalar(out: &mut String, field: &Field, record: &[u8], at: usize, form: Form<'_>) {
    let style = form.style;
    match field.ty {
        FieldType::Int => {
            let _ = write!(out, "{}", load_int(record, at, field.size));
        }
        FieldType::UInt => {
            let _ = write!(out, "{}", load_uint(record, at, field.size));
        }
        FieldType::Float => {
            let value = load_float(record, at, field.size);
            if value.is_nan() {
                write_words(out, "nan", style, false); // JSON has no NaN
            } else if value.is_infinite() {
                write_words(out, if value > 0.0 { "inf" } else { "-inf" }, style, false);
            } else if field.size == 4 {
                out.push_str(&format_float(value as f32)); // the shortest text of the f32, not of the f64
            } else {
                out.push_str(&format_float(value));
            }
        }
        FieldType::Text => write_words(out, &load_text(record, at, field.size), style, true),
        FieldType::Timestamp => {
            write_words(out, &format_timestamp(load_int(record, at, 8)), style, false);
        }
        FieldType::Duration => write_words(out, &format_duration(load_int(record, at, 8)), style, false),
        FieldType::SymbolIdOf(symbol_type) => {
            write_symbol_id_of(out, symbol_type, load_uint(record, at, 8), form)
        }
        FieldType::Record(_) => unreachable!("not a scalar"),
    }
}

/// A [`SymbolIdOf`](crate::SymbolIdOf): null for [`SymbolId::UNDEFINED`], the text of its symbol
/// ([`SymbolStore::text`](crate::SymbolStore::text)) with its table, else its ID
fn write_symbol_id_of(out: &mut String, symbol_type: fn() -> &'static RecordInfo, id: u64, form: Form<'_>) {
    if id == SymbolId::UNDEFINED.0 {
        out.push_str(match form.style {
            Style::Json => "null",
            Style::Pretty => "undefined",
            Style::Csv => "",
        });
        return;
    }
    write_symbol(out, id, form.tables.and_then(|tables| tables.find(symbol_type())).as_deref(), form.style);
}

/// The text of a symbol of `store`, else its ID
fn write_symbol(out: &mut String, id: u64, store: Option<&SymbolStore>, style: Style) {
    match store {
        Some(store) if id < store.len() => write_words(out, &store.text(SymbolId(id)), style, true),
        _ => {
            let _ = write!(out, "{id}");
        }
    }
}

/// The JSON of a value that is not a struct, at `at` in `record`, as [`to_json`] writes it: a
/// [`SymbolIdOf`](crate::SymbolIdOf) is the text of its symbol in `names`, else its ID; null for none
pub(crate) fn write_json_value(
    out: &mut String,
    field: &Field,
    record: &[u8],
    at: usize,
    names: Option<&SymbolStore>,
) {
    match field.ty {
        FieldType::SymbolIdOf(_) => match load_uint(record, at, 8) {
            id if id == SymbolId::UNDEFINED.0 => out.push_str("null"),
            id => write_symbol(out, id, names, Style::Json),
        },
        _ => write_scalar(out, field, record, at, Form { style: Style::Json, tables: None }),
    }
}

fn write_key(out: &mut String, name: &str, style: Style, first: bool) {
    if !first {
        out.push_str(style.separator());
    }
    if style == Style::Pretty {
        out.push_str(name);
        out.push_str(": ");
    } else {
        write_json_string(out, name);
        out.push(':');
    }
}

/// The elements of array `k` of a record
fn write_elements(out: &mut String, info: &RecordInfo, k: usize, record: &[u8], form: Form<'_>) {
    let dim = dim_of(info, record, k, |dim| dim.count);
    out.push('[');
    for i in 0..dim.count as usize {
        if i != 0 {
            out.push_str(form.style.separator());
        }
        let at = dim.offset as usize + i * dim.elem_size as usize;
        write_object(out, info.arrays[k].fields.fields, record, at, form, None);
    }
    out.push(']');
}

/// The struct at `base`, and the arrays of `with_arrays`
fn write_object(
    out: &mut String,
    fields: &[Field],
    record: &[u8],
    base: usize,
    form: Form<'_>,
    with_arrays: Option<&RecordInfo>,
) {
    let style = form.style;
    out.push('{');
    let mut first = true;
    for field in fields {
        write_key(out, field.name, style, first);
        first = false;
        let at = base + field.offset as usize;
        let value = |out: &mut String, at| match field.ty {
            FieldType::Record(inner) => write_object(out, inner.fields, record, at, form, None),
            _ => write_scalar(out, field, record, at, form),
        };
        if field.count == 1 {
            value(out, at);
            continue;
        }
        out.push('[');
        for i in 0..field.count as usize {
            if i != 0 {
                out.push_str(style.separator());
            }
            value(out, at + i * field.size as usize);
        }
        out.push(']');
    }
    for (k, array) in with_arrays.map_or(&[][..], |info| info.arrays).iter().enumerate() {
        write_key(out, array.name, style, first);
        first = false;
        write_elements(out, with_arrays.expect("arrays"), k, record, form);
    }
    out.push('}');
}

/// Field names and values: `trading.Order{order_id: 7, price: 70, qty: 7}`. Texts are quoted, times and durations
/// are not. A [`SymbolIdOf`](crate::SymbolIdOf) is the text of its symbol with `tables`, else its ID; `undefined` for
/// none. Panics for bytes that are not a record of `info`.
pub fn pretty(info: &RecordInfo, record: &[u8], tables: Option<&dyn SymbolTables>) -> String {
    check_size(info, record);
    let mut out = info.name.to_string();
    write_object(&mut out, info.fields, record, 0, Form { style: Style::Pretty, tables }, Some(info));
    out
}

/// The text of a symbol for logs and tools: the name of a [`MainSymbol`] or of a type derived from
/// it, else its JSON. Panics for bytes that are not a symbol of `info`.
pub fn symbol_name(info: &RecordInfo, symbol: &[u8]) -> String {
    if info.level(<MainSymbol as Record>::INFO.id).is_some() {
        // MainSymbol is the first field of every symbol derived from it
        let main: MainSymbol = bytemuck::pod_read_unaligned(&symbol[..size_of::<MainSymbol>()]);
        return main.name().into_owned();
    }
    to_json(info, symbol, None)
}

/// `{"order_id":7,"price":70,"qty":7}`. A [`SymbolIdOf`](crate::SymbolIdOf) is the text of its symbol with `tables`,
/// else its ID; `null` for none. Panics for bytes that are not a record of `info`.
pub fn to_json(info: &RecordInfo, record: &[u8], tables: Option<&dyn SymbolTables>) -> String {
    check_size(info, record);
    let mut out = String::new();
    write_object(&mut out, info.fields, record, 0, Form { style: Style::Json, tables }, Some(info));
    out
}

// CSV

/// RFC 4180: quoted when it holds a comma, a quote or a line break
fn write_cell(out: &mut String, text: &str) {
    if !text.contains([',', '"', '\r', '\n']) {
        out.push_str(text);
        return;
    }
    out.push('"');
    for c in text.chars() {
        if c == '"' {
            out.push('"');
        }
        out.push(c);
    }
    out.push('"');
}

/// Calls `cell(name, field, at)` for each column but the arrays of the record: a nested struct gives `field.inner`,
/// an array of values `field.0`, `field.1`...
fn for_each_column(fields: &[Field], prefix: &str, base: usize, cell: &mut impl FnMut(&str, &Field, usize)) {
    for field in fields {
        let name = format!("{prefix}{}", field.name);
        for i in 0..field.count as usize {
            let column = if field.count == 1 { name.clone() } else { format!("{name}.{i}") };
            let at = base + field.offset as usize + i * field.size as usize;
            match field.ty {
                FieldType::Record(inner) => for_each_column(inner.fields, &format!("{column}."), at, cell),
                _ => cell(&column, field, at),
            }
        }
    }
}

/// The names of the columns: `order_id,price,qty`, `price.mantissa`, `levels.0`, and one for each array
pub fn csv_header(info: &RecordInfo) -> String {
    let mut out = String::new();
    for_each_column(info.fields, "", 0, &mut |column, _, _| {
        if !out.is_empty() {
            out.push(',');
        }
        write_cell(&mut out, column);
    });
    for array in info.arrays {
        if !out.is_empty() {
            out.push(',');
        }
        write_cell(&mut out, array.name);
    }
    out
}

/// A line of CSV, without its line break: `7,70,7`. An array of the record is a cell with a JSON array of its
/// elements. A [`SymbolIdOf`](crate::SymbolIdOf) is the text of its symbol with `tables`, else its ID; an empty cell
/// for none. Panics for bytes that are not a record of `info`.
pub fn to_csv(info: &RecordInfo, record: &[u8], tables: Option<&dyn SymbolTables>) -> String {
    check_size(info, record);
    let mut out = String::new();
    let mut cell = String::new();
    let mut first = true;
    let mut next = |out: &mut String, cell: &str| {
        if !first {
            out.push(',');
        }
        first = false;
        write_cell(out, cell);
    };
    for_each_column(info.fields, "", 0, &mut |_, field, at| {
        cell.clear();
        write_scalar(&mut cell, field, record, at, Form { style: Style::Csv, tables });
        next(&mut out, &cell);
    });
    for k in 0..info.arrays.len() {
        cell.clear();
        write_elements(&mut cell, info, k, record, Form { style: Style::Json, tables });
        next(&mut out, &cell);
    }
    out
}

/// The cells of a line: separated by commas, in quotes when they hold one, `""` for a quote
fn split_csv(line: &str) -> Result<Vec<String>, TextError> {
    let line = line.strip_suffix('\n').unwrap_or(line);
    let line = line.strip_suffix('\r').unwrap_or(line);
    let mut cells = vec![String::new()];
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        let cell = cells.last_mut().expect("a cell");
        match c {
            ',' => cells.push(String::new()),
            '"' if cell.is_empty() => {
                loop {
                    match chars.next() {
                        None => return fail("", "a quoted cell has no end quote"),
                        Some('"') if chars.peek() == Some(&'"') => {
                            chars.next();
                            cell.push('"');
                        }
                        Some('"') => break,
                        Some(c) => cell.push(c),
                    }
                }
                if chars.peek().is_some_and(|&c| c != ',') {
                    return fail("", "text after the end quote of a cell");
                }
            }
            c => cell.push(c),
        }
    }
    Ok(cells)
}

// Reading

/// A number as JSON writes it that a double holds, `nan`, `inf` or `-inf`; 0 for an empty text
fn parse_float(text: &str, path: &str) -> Result<f64, TextError> {
    let number =
        || (json::number_end(text.as_bytes(), 0) == Some(text.len())).then(|| Number::of(text).as_f64());
    match text {
        "" => Ok(0.0),
        "nan" => Ok(f64::NAN),
        "inf" => Ok(f64::INFINITY),
        "-inf" => Ok(f64::NEG_INFINITY),
        _ => match number() {
            Some(value) if value.is_finite() => Ok(value),
            _ => fail(path, format!("{text} is not a number")),
        },
    }
}

/// An integer: 0 for an empty text, no + as C++ `std::from_chars`
fn parse_integer<T: std::str::FromStr + Default>(text: &str) -> Option<T> {
    match text {
        "" => Some(T::default()),
        _ if text.starts_with('+') => None,
        _ => text.parse().ok(),
    }
}

/// A value from its text, in a CSV cell. An empty text is 0, or [`SymbolId::UNDEFINED`] for a
/// [`SymbolIdOf`](crate::SymbolIdOf).
pub(crate) fn parse_scalar(
    text: &str,
    field: &Field,
    record: &mut [u8],
    at: usize,
    path: &str,
    tables: Option<&dyn SymbolTables>,
) -> Result<(), TextError> {
    match field.ty {
        FieldType::Int => {
            let Some(value) = parse_integer(text) else {
                return fail(path, format!("{text} is not an integer"));
            };
            store_int(record, at, field.size, value, path)
        }
        FieldType::UInt => {
            let Some(value) = parse_integer(text) else {
                return fail(path, format!("{text} is not an unsigned integer"));
            };
            store_uint(record, at, field.size, value, path)
        }
        FieldType::Float => {
            store_float(record, at, field.size, parse_float(text, path)?);
            Ok(())
        }
        FieldType::Text => store_text(record, at, field.size, text, path),
        FieldType::Timestamp | FieldType::Duration => {
            let nanos = match (text.is_empty(), field.ty) {
                (true, _) => Ok(0),
                (false, FieldType::Timestamp) => parse_timestamp(text),
                (false, _) => parse_duration(text),
            };
            store_nanos(record, at, nanos.or_else(|why| fail(path, why))?);
            Ok(())
        }
        FieldType::SymbolIdOf(symbol_type) => parse_symbol_id_of(text, symbol_type, record, at, path, tables),
        FieldType::Record(_) => unreachable!("not a scalar"),
    }
}

/// One value of a field from JSON
fn read_value(
    json: &Value<'_>,
    field: &Field,
    record: &mut [u8],
    at: usize,
    path: &str,
    tables: Option<&dyn SymbolTables>,
) -> Result<(), TextError> {
    let wrong = |expected: &str| fail(path, format!("{} is not {expected}", json.describe()));
    let number = match json {
        Value::Number(text) => Some(Number::of(text)),
        _ => None,
    };
    match field.ty {
        FieldType::Int => match number {
            Some(Number::Int(value)) => store_int(record, at, field.size, value, path),
            _ => wrong("an integer"),
        },
        FieldType::UInt => match number {
            Some(Number::Int(value)) if value >= 0 => store_uint(record, at, field.size, value as u64, path),
            Some(Number::UInt(value)) => store_uint(record, at, field.size, value, path),
            _ => wrong("an unsigned integer"),
        },
        FieldType::Float => match (number, json) {
            (Some(number), _) => {
                store_float(record, at, field.size, number.as_f64());
                Ok(())
            }
            (None, Value::Text(text)) if matches!(&**text, "nan" | "inf" | "-inf") => {
                parse_scalar(text, field, record, at, path, tables)
            }
            _ => wrong("a number"),
        },
        FieldType::Text => match json {
            Value::Text(text) => store_text(record, at, field.size, text, path),
            _ => wrong("a text"),
        },
        FieldType::Timestamp | FieldType::Duration => match (number, json) {
            (Some(Number::Int(nanos)), _) => {
                store_nanos(record, at, nanos);
                Ok(())
            }
            (None, Value::Text(text)) => parse_scalar(text, field, record, at, path, tables),
            _ if field.ty == FieldType::Timestamp => wrong("a time"),
            _ => wrong("a duration"),
        },
        FieldType::SymbolIdOf(symbol_type) => match (number, json) {
            (_, Value::Null) => {
                store_symbol_id_of(record, at, SymbolId::UNDEFINED);
                Ok(())
            }
            (Some(Number::Int(id)), _) if id >= 0 => {
                store_symbol_id(symbol_type, record, at, id as u64, path, tables)
            }
            (Some(Number::UInt(id)), _) => store_symbol_id(symbol_type, record, at, id, path, tables),
            (None, Value::Text(text)) if !text.is_empty() => {
                parse_symbol_id_of(text, symbol_type, record, at, path, tables)
            }
            _ => wrong("a symbol: its text, its ID or null"),
        },
        FieldType::Record(inner) => match json {
            Value::Object(members) => read_object(members, inner, record, at, path, None, tables),
            _ => wrong("an object"),
        },
    }
}

/// The elements of array `k` from JSON: they replace those of the record, up to its capacity
fn read_elements(
    json: &Value<'_>,
    info: &RecordInfo,
    k: usize,
    record: &mut [u8],
    path: &str,
    tables: Option<&dyn SymbolTables>,
) -> Result<(), TextError> {
    let Value::Array(values) = json else {
        return fail(path, format!("{} is not an array", json.describe()));
    };
    let dim = dim_of(info, record, k, |dim| dim.capacity);
    if values.len() > dim.capacity as usize {
        return fail(path, format!("{} elements, the capacity is {}", values.len(), dim.capacity));
    }
    let elements = info.arrays[k].fields;
    let defaults = info.element_defaults(k).unwrap_or_default();
    for (i, value) in values.iter().enumerate() {
        let at = dim.offset as usize + i * dim.elem_size as usize;
        // The defaults that the element's version has, 0 in the fields of a newer one
        let (known, newer) =
            record[at..at + dim.elem_size as usize].split_at_mut(defaults.len().min(dim.elem_size as usize));
        known.copy_from_slice(&defaults[..known.len()]);
        newer.fill(0);
        let path = format!("{path}[{i}]");
        let Value::Object(members) = value else {
            return fail(&path, format!("{} is not an object", value.describe()));
        };
        read_object(members, elements, record, at, &path, None, tables)?;
        // The count grows with each element read: a record with an error has those before it
        set_count(info, record, k, i as u32 + 1);
    }
    Ok(())
}

fn set_count(info: &RecordInfo, record: &mut [u8], k: usize, count: u32) {
    let at = info.dims_offset as usize + k * size_of::<Dim>() + std::mem::offset_of!(Dim, count);
    record[at..at + 4].copy_from_slice(&count.to_le_bytes());
}

/// The members of a JSON object into the struct at `base`, and the arrays of `with_arrays`
fn read_object(
    members: &[(std::borrow::Cow<'_, str>, Value<'_>)],
    of: &Fields,
    record: &mut [u8],
    base: usize,
    path: &str,
    with_arrays: Option<&RecordInfo>,
    tables: Option<&dyn SymbolTables>,
) -> Result<(), TextError> {
    for (key, value) in members {
        let path = join(path, key);
        if let Some(field) = of.fields.iter().find(|field| field.name == key) {
            let at = base + field.offset as usize;
            if field.count == 1 {
                read_value(value, field, record, at, &path, tables)?;
                continue;
            }
            let Value::Array(values) = value else {
                return fail(&path, format!("{} is not an array", value.describe()));
            };
            if values.len() > field.count as usize {
                return fail(&path, format!("{} values, at most {}", values.len(), field.count));
            }
            for (i, value) in values.iter().enumerate() {
                read_value(
                    value,
                    field,
                    record,
                    at + i * field.size as usize,
                    &format!("{path}[{i}]"),
                    tables,
                )?;
            }
            continue;
        }
        let array = with_arrays.and_then(|info| info.arrays.iter().position(|array| array.name == key));
        match (array, with_arrays) {
            (Some(k), Some(info)) => read_elements(value, info, k, record, &path, tables)?,
            _ => return fail(&path, format!("no such field in {}", of.name)),
        }
    }
    Ok(())
}

/// Gives the struct the defaults of its fields ([`RecordInfo::set_defaults`]), but keeps the places and capacities of
/// its arrays, empty
fn clear(info: &RecordInfo, record: &mut [u8]) {
    let dims: Vec<Dim> = (0..info.arrays.len()).map(|k| info.dim(record, k)).collect();
    info.set_defaults(record);
    for (k, dim) in dims.into_iter().enumerate() {
        let at = info.dims_offset as usize + k * size_of::<Dim>();
        record[at..at + size_of::<Dim>()].copy_from_slice(bytemuck::bytes_of(&Dim { count: 0, ..dim }));
    }
}

/// Reads a record from JSON. Every field is set: those missing get their defaults, in the struct and in the elements
/// ([`RecordInfo::set_defaults`], [`RecordInfo::element_defaults`]: 0 in a symbol), and fields whose name starts with
/// `_` too. The arrays of the record keep their capacity: their elements are read up to it. Times and durations are
/// texts, or nanoseconds. A [`SymbolIdOf`](crate::SymbolIdOf) is an ID, the text of a symbol of `tables` (looked up,
/// never added), or `null` for none. Keys that are not fields are refused. Panics for bytes that are not a record of
/// `info`.
pub fn from_json(
    info: &RecordInfo,
    json: &str,
    record: &mut [u8],
    tables: Option<&dyn SymbolTables>,
) -> Result<(), TextError> {
    check_size(info, record);
    let json = json::parse(json).or_else(|why| fail("", why))?;
    read_json_value(info, &json, record, tables)
}

fn read_json_value(
    info: &RecordInfo,
    json: &Value<'_>,
    record: &mut [u8],
    tables: Option<&dyn SymbolTables>,
) -> Result<(), TextError> {
    let Value::Object(members) = json else {
        return fail("", format!("{} is not an object", json.describe()));
    };
    clear(info, record);
    let of = Fields { name: info.name, fields: info.fields, defaults: info.defaults };
    read_object(members, &of, record, 0, "", Some(info), tables)
}

/// A JSON text of records, read once: an object, or an array of objects. For a body that brings one message or
/// several.
///
/// ```
/// use nodenative_core::text::JsonRecords;
///
/// let records = JsonRecords::parse(r#"[{"qty": 1}, {"qty": 2}]"#)?;
/// assert_eq!((records.len(), records.is_array()), (2, true));
/// assert!(JsonRecords::parse("[1]").is_err());
/// # Ok::<(), nodenative_core::text::TextError>(())
/// ```
#[derive(Debug)]
pub struct JsonRecords<'a> {
    items: Vec<Value<'a>>,
    array: bool,
}

impl<'a> JsonRecords<'a> {
    /// Refuses a text that is not JSON, or another value than an object or an array of objects. The path of the error
    /// is `[i]` for an item.
    pub fn parse(text: &'a str) -> Result<Self, TextError> {
        match json::parse(text).or_else(|why| fail("", why))? {
            Value::Array(items) => {
                if let Some(at) = items.iter().position(|item| !matches!(item, Value::Object(_))) {
                    return fail(&format!("[{at}]"), format!("{} is not an object", items[at].describe()));
                }
                Ok(Self { items, array: true })
            }
            object @ Value::Object(_) => Ok(Self { items: vec![object], array: false }),
            other => fail("", format!("{} is neither an object nor an array", other.describe())),
        }
    }

    /// How many records: 1 for an object
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// An empty array
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// The text is an array
    pub fn is_array(&self) -> bool {
        self.array
    }

    /// Reads the record `index` as [`from_json`] does. Panics for an index beyond [`len`](Self::len), or bytes that are
    /// not a record of `info`.
    pub fn read(
        &self,
        index: usize,
        info: &RecordInfo,
        record: &mut [u8],
        tables: Option<&dyn SymbolTables>,
    ) -> Result<(), TextError> {
        check_size(info, record);
        read_json_value(info, &self.items[index], record, tables)
    }

    /// The bytes of the struct of `info` up to the end of the last field that the record `index` names, its arrays
    /// aside: 0 for none. A field of a parent counts as the parent, whole. For a symbol, the levels it sets: a key of
    /// `SymbolStore::intern_received`. Panics for an index beyond [`len`](Self::len).
    ///
    /// ```
    /// use nodenative_core::text::JsonRecords;
    /// use nodenative_core::{MainSymbol, Record};
    ///
    /// let records = JsonRecords::parse(r#"[{"name": "AAPL"}, {}]"#)?;
    /// assert_eq!(records.named_end(0, MainSymbol::INFO), MainSymbol::INFO.size);
    /// assert_eq!(records.named_end(1, MainSymbol::INFO), 0);
    /// # Ok::<(), nodenative_core::text::TextError>(())
    /// ```
    pub fn named_end(&self, index: usize, info: &RecordInfo) -> u32 {
        let Value::Object(members) = &self.items[index] else { return 0 };
        members
            .iter()
            .filter_map(|(key, _)| info.fields.iter().find(|field| field.name == key))
            .map(|field| field.offset + field.size * field.count)
            .max()
            .unwrap_or(0)
    }
}

/// Reads a record from a line of CSV, with a line break at the end or not. An empty cell is 0, or no element for an
/// array. A [`SymbolIdOf`](crate::SymbolIdOf) is the text of a symbol of `tables` (looked up, never added), else an ID;
/// an empty cell for none. Panics for bytes that are not a record of `info`.
pub fn from_csv(
    info: &RecordInfo,
    line: &str,
    record: &mut [u8],
    tables: Option<&dyn SymbolTables>,
) -> Result<(), TextError> {
    check_size(info, record);
    let cells = split_csv(line)?;
    let mut columns = info.arrays.len();
    for_each_column(info.fields, "", 0, &mut |_, _, _| columns += 1);
    if cells.len() != columns {
        let header = csv_header(info);
        return fail("", format!("{} cells, {} has {columns} columns: {header}", cells.len(), info.name));
    }
    clear(info, record);
    let mut cells = cells.iter();
    let mut result = Ok(());
    for_each_column(info.fields, "", 0, &mut |column, field, at| {
        let cell = cells.next().expect("a cell for each column");
        if result.is_ok() {
            result = parse_scalar(cell, field, record, at, column, tables);
        }
    });
    result?;
    for (k, (array, cell)) in info.arrays.iter().zip(cells).enumerate() {
        if !cell.is_empty() {
            let json = json::parse(cell).or_else(|why| fail(array.name, why))?;
            read_elements(&json, info, k, record, array.name, tables)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What `std::to_chars` of libc++ writes (Apple clang 17)
    #[test]
    #[allow(clippy::excessive_precision, reason = "the exact values of the ties")]
    fn floats_as_cpp_writes_them() {
        for (value, text) in [
            (0.1, "0.1"),
            (0.0, "0"),
            (-0.0, "-0"),
            (100000.0, "1e+05"),
            (1e21, "1e+21"),
            (1e300, "1e+300"),
            (1e-7, "1e-07"),
            (1.5e-7, "1.5e-07"),
            (0.001, "0.001"),
            (123456789012.0, "123456789012"),
            (1e15, "1e+15"),
            (1234e10, "1.234e+13"),
            (f64::MAX, "1.7976931348623157e+308"),
            (5e-324, "5e-324"),
            (10000.0, "10000"),
            (1e16, "1e+16"),
            (0.0001, "1e-04"),
            // As long in both: the fixed one
            (0.00012, "0.00012"),
            (18446744073709551616.0, "18446744073709551616"),
            (1e20, "1e+20"),
            (123e18, "1.23e+20"),
        ] {
            assert_eq!(format_float(value), text, "{value:e}");
        }
        assert_eq!(format_float(0.1_f32), "0.1");
        assert_eq!(format_float(3.4028235e38_f32), "3.4028235e+38");
        // Ties: Rust writes the last digit up, C++ to the even one
        assert_eq!(format_float(1176967.25_f32), "1176967.2");
        assert_eq!(format_float(-278941866246323.125), "-278941866246323.12");
        // Next to a power of 2: the closest digits, 7.120236347223044e-307, read back as another number. From bits:
        // Miri makes powi inexact on purpose.
        assert_eq!(format_float(f64::from_bits((1023 - 1017) << 52)), "7.120236347223045e-307");
        assert_eq!(format_float(f32::from_bits((127 - 96) << 23)), "1.2621775e-29");
    }

    /// The sizes of the fields of Rust types, and another that a `Field` made by hand may have
    #[test]
    fn integers_of_each_size() {
        let mut record = [0xAA_u8; 10];
        store_int(&mut record, 1, 1, -2, "").unwrap();
        store_uint(&mut record, 2, 2, 0x0102, "").unwrap();
        assert_eq!(record[..5], [0xAA, 0xFE, 0x02, 0x01, 0xAA]);
        store_int(&mut record, 0, 4, -2, "").unwrap();
        assert_eq!(record[..5], [0xFE, 0xFF, 0xFF, 0xFF, 0xAA]);
        store_uint(&mut record, 1, 8, 0x0102_0304_0506_0708, "").unwrap();
        assert_eq!(record, [0xFE, 8, 7, 6, 5, 4, 3, 2, 1, 0xAA]);
        store_uint(&mut record, 0, 3, 0x0A_0B0C, "").unwrap();
        store_int(&mut record, 3, 3, -2, "").unwrap();
        assert_eq!(record, [0x0C, 0x0B, 0x0A, 0xFE, 0xFF, 0xFF, 3, 2, 1, 0xAA]);
        assert_eq!(
            store_uint(&mut record, 0, 3, 1 << 24, "f").unwrap_err().to_string(),
            "f: 16777216 doesn't fit in 3 bytes"
        );
    }

    #[test]
    fn csv_cells() {
        assert_eq!(split_csv("a,\"b,c\",\"d\"\"e\",,f\r\n").unwrap(), ["a", "b,c", "d\"e", "", "f"]);
        assert_eq!(split_csv("").unwrap(), [""]);
        assert_eq!(split_csv("x\"y\"").unwrap(), ["x\"y\""]);
        assert_eq!(split_csv("\"ab").unwrap_err().to_string(), "a quoted cell has no end quote");
        assert_eq!(split_csv("\"ab\"c").unwrap_err().to_string(), "text after the end quote of a cell");
        let mut line = String::new();
        write_cell(&mut line, "a\"b,c");
        assert_eq!(line, "\"a\"\"b,c\"");
    }
}
