//! A config against a JSON Schema, as `--schema FILE` of the main checks it. See `doc/config.md`.

use jsonschema::ValidationError;
use jsonschema::error::ValidationErrorKind;
use serde_json::{Number, Value as Json};

use crate::{ConfigError, Kind, Value};

/// Checks `config` against a JSON Schema, itself read from YAML or JSON. Its `$schema` gives the draft: 4, 6, 7,
/// 2019-09 or 2020-12, the last without. A `$ref` names a place in the schema, not another file nor a URL. The error
/// is the first in the config, with the location of the value that doesn't match, or of the key that the schema
/// doesn't allow:
///
/// ```text
/// engine.yaml:3:1: doesn't match the schema at /node: Additional properties are not allowed ('node' was unexpected)
/// ```
pub fn validate(config: &Value, schema: &Value) -> Result<(), ConfigError> {
    let validator = jsonschema::validator_for(&json(schema))
        .map_err(|e| schema.error(format!("not a JSON Schema: {e}")))?;
    let instance = json(config);
    // The validator goes through the keys of a map sorted, not in the order of the config
    let first = validator.iter_errors(&instance).map(|error| placed(config, &error)).min_by_key(|error| {
        let location = error.location();
        (location.is_none(), location.map(|at| (at.line, at.column)))
    });
    first.map_or(Ok(()), Err)
}

/// The error, at the value of the config that it is about
fn placed(config: &Value, error: &ValidationError<'_>) -> ConfigError {
    let mut path = error.instance_path().as_str().to_owned();
    let at = value_at(config, &path);
    let mut location = at.location.as_ref();
    // The first key in the config, rather than its map
    if let ValidationErrorKind::AdditionalProperties { unexpected } = error.kind()
        && let Kind::Map(entries) = &at.kind
        && let Some(entry) = entries.iter().find(|entry| unexpected.contains(&entry.key))
    {
        path = format!("{path}/{}", entry.key.replace('~', "~0").replace('/', "~1"));
        location = entry.key_location.as_ref().or(location);
    }
    let path = if path.is_empty() { "/" } else { &path };
    ConfigError::new(format!("doesn't match the schema at {path}: {error}")).or_at(location)
}

/// The value as JSON. JSON has no infinite numbers: the largest finite ones stand for them, and 0 for NaN.
fn json(value: &Value) -> Json {
    match &value.kind {
        Kind::Null => Json::Null,
        Kind::Bool(value) => Json::Bool(*value),
        Kind::Int(value) => Json::from(*value),
        Kind::Float(value) => {
            let finite = if value.is_nan() { 0.0 } else { value.clamp(f64::MIN, f64::MAX) };
            Json::Number(Number::from_f64(finite).expect("a finite number"))
        }
        Kind::String(text) => Json::String(text.clone()),
        Kind::List(items) => Json::Array(items.iter().map(json).collect()),
        Kind::Map(entries) => {
            Json::Object(entries.iter().map(|entry| (entry.key.clone(), json(&entry.value))).collect())
        }
    }
}

/// The value at a JSON pointer (RFC 6901) of `config`: `/nodes/0/params`
fn value_at<'a>(config: &'a Value, pointer: &str) -> &'a Value {
    let mut at = config;
    for segment in pointer.split('/').skip(1) {
        let segment = segment.replace("~1", "/").replace("~0", "~");
        let next = match &at.kind {
            Kind::Map(entries) => entries.iter().find(|entry| entry.key == segment).map(|entry| &entry.value),
            Kind::List(items) => segment.parse().ok().and_then(|index: usize| items.get(index)),
            _ => None,
        };
        // The deepest value found, should the pointer name none
        let Some(next) = next else { break };
        at = next;
    }
    at
}
