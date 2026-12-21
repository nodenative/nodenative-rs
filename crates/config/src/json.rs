use std::sync::Arc;

use jsonc_parser::ast;
use jsonc_parser::common::Ranged;
use jsonc_parser::{CollectOptions, ParseOptions, parse_to_ast};

use crate::value::insert;
use crate::{ConfigError, Entry, Kind, Location, Value, scalar};

/// JSON with comments and commas at the end, nothing else
const OPTIONS: ParseOptions = ParseOptions {
    allow_comments: true,
    allow_trailing_commas: true,
    allow_loose_object_property_names: false,
    allow_missing_commas: false,
    allow_single_quoted_strings: false,
    allow_hexadecimal_numbers: false,
    allow_unary_plus_numbers: false,
    allow_bare_decimal_point_numbers: false,
    allow_non_finite_numbers: false,
    allow_extended_string_escapes: false,
};

/// Reads a config in JSON, with `//` and `/* */` comments and commas at the end
pub fn parse_json(text: &str, file: &str) -> Result<Value, ConfigError> {
    let file: Arc<str> = file.into();
    let parsed = parse_to_ast(text, &CollectOptions::default(), &OPTIONS).map_err(|e| {
        let location =
            Location { file: file.clone(), line: e.line_display() as u32, column: e.column_display() as u32 };
        ConfigError::new(e.kind().to_string()).or_at(Some(&location))
    })?;
    let starts = std::iter::once(0).chain(text.match_indices('\n').map(|(at, _)| at + 1)).collect();
    let reader = Reader { text, file, line_starts: starts };
    match parsed.value {
        Some(value) => reader.value(value),
        None => Ok(Value::new(Kind::Null, Some(Location { line: 0, column: 0, file: reader.file }))),
    }
}

struct Reader<'a> {
    text: &'a str,
    file: Arc<str>,
    line_starts: Vec<usize>,
}

impl Reader<'_> {
    fn at(&self, ranged: &impl Ranged) -> Location {
        let start = ranged.range().start;
        let line = self.line_starts.partition_point(|&at| at <= start);
        let column = self.text[self.line_starts[line - 1]..start].chars().count() + 1;
        Location { file: self.file.clone(), line: line as u32, column: column as u32 }
    }

    fn value(&self, value: ast::Value<'_>) -> Result<Value, ConfigError> {
        let location = self.at(&value);
        let kind = match value {
            ast::Value::NullKeyword(_) => Kind::Null,
            ast::Value::BooleanLit(value) => Kind::Bool(value.value),
            ast::Value::NumberLit(value) => scalar(value.value).map_err(|e| e.or_at(Some(&location)))?,
            ast::Value::StringLit(value) => Kind::String(value.value.into_owned()),
            ast::Value::Array(array) => {
                Kind::List(array.elements.into_iter().map(|item| self.value(item)).collect::<Result<_, _>>()?)
            }
            ast::Value::Object(object) => {
                let mut entries = Vec::new();
                for property in object.properties {
                    let key_location = Some(self.at(&property));
                    let entry = Entry {
                        key: property.name.into_string(),
                        key_location,
                        value: self.value(property.value)?,
                    };
                    insert(&mut entries, entry)?;
                }
                Kind::Map(entries)
            }
        };
        Ok(Value::new(kind, Some(location)))
    }
}
