use std::fmt;
use std::sync::Arc;

/// Where a value of the config is: `engine.yaml:12:11`
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Location {
    pub file: Arc<str>,
    /// Counted from 1. 0: the whole file
    pub line: u32,
    /// In characters, counted from 1
    pub column: u32,
}

impl Location {
    pub fn file(file: &str) -> Self {
        Self { file: file.into(), line: 0, column: 0 }
    }
}

impl fmt::Display for Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.line {
            0 => f.write_str(&self.file),
            _ => write!(f, "{}:{}:{}", self.file, self.line, self.column),
        }
    }
}

/// An error in the config, with where the value comes from: `engine.yaml:12:11: unknown node type PrinterNod`
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigError {
    // Boxed: errors are rare, and a Result with a large one is slow to return
    inner: Box<(Option<Location>, String)>,
}

impl ConfigError {
    pub fn new(message: impl Into<String>) -> Self {
        Self { inner: Box::new((None, message.into())) }
    }

    /// Gives the error a location, unless it already has a more precise one
    pub fn or_at(mut self, location: Option<&Location>) -> Self {
        if self.inner.0.is_none() {
            self.inner.0 = location.cloned();
        }
        self
    }

    pub fn location(&self) -> Option<&Location> {
        self.inner.0.as_ref()
    }

    pub fn message(&self) -> &str {
        &self.inner.1
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.location() {
            Some(location) => write!(f, "{location}: {}", self.message()),
            None => f.write_str(self.message()),
        }
    }
}

impl std::error::Error for ConfigError {}

impl serde::de::Error for ConfigError {
    fn custom<T: fmt::Display>(message: T) -> Self {
        Self::new(message.to_string())
    }
}
