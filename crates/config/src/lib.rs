//! The config of nodenative: files in YAML or JSON with comments, read into a tree that knows where each value comes
//! from. See `doc/config.md`.
//!
//! - [`load`], [`parse_yaml`], [`parse_json`]: files into a [`Value`]
//! - [`Interpolation`]: `${env:HOME}` and other providers in the texts of a config
//! - [`Value::to`]: any type with `serde::Deserialize`; its errors have the file, line and column
//! - [`duration`]: `100ms`, `1.5s`
//! - [`validate`]: a config against a JSON Schema, with the feature `schema`

mod de;
pub mod duration;
mod error;
mod interpolation;
mod json;
mod scalar;
#[cfg(feature = "schema")]
mod schema;
mod value;
mod yaml;

use std::path::Path;

pub use error::{ConfigError, Location};
pub use interpolation::Interpolation;
pub use json::parse_json;
pub use scalar::scalar;
#[cfg(feature = "schema")]
pub use schema::validate;
pub use value::{Entry, Kind, Value};
pub use yaml::parse_yaml;

/// Reads a config file: YAML (`.yaml`, `.yml`) or JSON with comments (`.json`, `.jsonc`)
pub fn load(path: impl AsRef<Path>) -> Result<Value, ConfigError> {
    let path = path.as_ref();
    let file = path.display().to_string();
    let error = |message: String| ConfigError::new(message).or_at(Some(&Location::file(&file)));
    let text = std::fs::read_to_string(path).map_err(|e| error(format!("can't read the file: {e}")))?;
    match path.extension().and_then(|extension| extension.to_str()) {
        Some("yaml" | "yml") => parse_yaml(&text, &file),
        Some("json" | "jsonc") => parse_json(&text, &file),
        _ => Err(error("unknown format: .yaml, .yml, .json or .jsonc".into())),
    }
}
