use std::path::PathBuf;

use serde::de::DeserializeOwned;

use crate::{ConfigError, Location};

/// A value of the config, with where it comes from. Only read at startup, never on the hot path.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Value {
    pub kind: Kind,
    pub location: Option<Location>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub enum Kind {
    #[default]
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
    List(Vec<Value>),
    /// In the order of the config, each key once
    Map(Vec<Entry>),
}

/// A key of a map and its value
#[derive(Clone, Debug, PartialEq)]
pub struct Entry {
    pub key: String,
    pub key_location: Option<Location>,
    pub value: Value,
}

impl Value {
    pub fn new(kind: Kind, location: Option<Location>) -> Self {
        Self { kind, location }
    }

    pub fn is_null(&self) -> bool {
        matches!(self.kind, Kind::Null)
    }

    /// `a list`, for errors
    pub fn kind_name(&self) -> &'static str {
        match self.kind {
            Kind::Null => "null",
            Kind::Bool(_) => "a boolean",
            Kind::Int(_) => "an integer",
            Kind::Float(_) => "a number",
            Kind::String(_) => "a text",
            Kind::List(_) => "a list",
            Kind::Map(_) => "a map",
        }
    }

    /// The value of a key of a map. `None` if the map doesn't have it, or it is null, or this is not a map.
    pub fn get(&self, key: &str) -> Option<&Value> {
        let Kind::Map(entries) = &self.kind else { return None };
        entries
            .iter()
            .find(|entry| entry.key == key)
            .map(|entry| &entry.value)
            .filter(|value| !value.is_null())
    }

    /// The items of a list; none for null
    pub fn items(&self) -> Result<&[Value], ConfigError> {
        match &self.kind {
            Kind::List(items) => Ok(items),
            Kind::Null => Ok(&[]),
            _ => Err(self.error(format!("expected a list, found {}", self.kind_name()))),
        }
    }

    /// The value as a Rust type. Its errors have the location of the wrong value.
    pub fn to<T: DeserializeOwned>(&self) -> Result<T, ConfigError> {
        T::deserialize(self)
    }

    /// An error about this value
    pub fn error(&self, message: impl Into<String>) -> ConfigError {
        ConfigError::new(message).or_at(self.location.as_ref())
    }

    /// The path that a text of the config names: a relative one is relative to the folder of its config file
    pub fn path(&self) -> Result<PathBuf, ConfigError> {
        let path: PathBuf = self.to::<String>()?.into();
        let folder = self.location.as_ref().and_then(|l| std::path::Path::new(&*l.file).parent());
        // join() takes an absolute path as it is
        Ok(folder.map_or_else(|| path.clone(), |folder| folder.join(&path)))
    }
}

impl From<Kind> for Value {
    fn from(kind: Kind) -> Self {
        Self::new(kind, None)
    }
}

/// Adds an entry to a map: a key twice is an error
pub(crate) fn insert(entries: &mut Vec<Entry>, entry: Entry) -> Result<(), ConfigError> {
    if entries.iter().any(|known| known.key == entry.key) {
        let error = ConfigError::new(format!("the key {} is there twice", entry.key));
        return Err(error.or_at(entry.key_location.as_ref()));
    }
    entries.push(entry);
    Ok(())
}
