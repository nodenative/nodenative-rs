//! The message names of the params of a `Disruptor`, a `ThrottleDisruptor` or an `LVC`

use std::fmt;

use nodenative_config::{ConfigError, Kind, Value};
use regex_lite::Regex;

/// A list of message names. An entry between slashes is a regular expression for the whole name.
#[derive(Debug)]
pub(crate) struct Filter(Vec<Pattern>);

#[derive(Debug)]
enum Pattern {
    Name(String),
    Regex(Regex, String),
}

impl Pattern {
    /// `at` is where the errors are
    fn new(text: String, at: &Value) -> Result<Self, ConfigError> {
        let Some(regex) = text.strip_prefix('/').and_then(|text| text.strip_suffix('/')) else {
            return if text.is_empty() {
                Err(at.error("a message name can't be empty"))
            } else {
                Ok(Pattern::Name(text))
            };
        };
        match Regex::new(&format!("^(?:{regex})$")) {
            Ok(regex) => Ok(Pattern::Regex(regex, text)),
            Err(e) => Err(at.error(format!("wrong regular expression {text}: {e}"))),
        }
    }

    fn matches(&self, name: &str) -> bool {
        match self {
            Pattern::Name(known) => known == name,
            Pattern::Regex(regex, _) => regex.is_match(name),
        }
    }
}

impl Filter {
    /// A list of names
    pub(crate) fn new(messages: &Value) -> Result<Self, ConfigError> {
        let pattern = |value: &Value| Pattern::new(value.to()?, value);
        let patterns = messages.items()?.iter().map(pattern).collect::<Result<Vec<_>, _>>()?;
        if patterns.is_empty() {
            return Err(messages.error("messages: at least one message name or /regular expression/"));
        }
        Ok(Self(patterns))
    }

    /// The keys of a map, and their values: `{ Quotes: 100ms, "/Book.*/": 1s }`. `error` when it is not a map, or an
    /// empty one.
    pub(crate) fn of_map<'a>(
        messages: &'a Value,
        error: &str,
    ) -> Result<(Self, Vec<&'a Value>), ConfigError> {
        let entries = match &messages.kind {
            Kind::Map(entries) if !entries.is_empty() => entries,
            _ => return Err(messages.error(error)),
        };
        let mut patterns = Vec::new();
        for entry in entries {
            let at =
                Value::new(Kind::Null, entry.key_location.clone().or_else(|| entry.value.location.clone()));
            patterns.push(Pattern::new(entry.key.clone(), &at)?);
        }
        Ok((Self(patterns), entries.iter().map(|entry| &entry.value).collect()))
    }

    pub(crate) fn matches(&self, name: &str) -> bool {
        self.0.iter().any(|pattern| pattern.matches(name))
    }

    /// The first entry that matches a name
    pub(crate) fn position(&self, name: &str) -> Option<usize> {
        self.0.iter().position(|pattern| pattern.matches(name))
    }
}

impl fmt::Display for Filter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, pattern) in self.0.iter().enumerate() {
            let (Pattern::Name(text) | Pattern::Regex(_, text)) = pattern;
            write!(f, "{}{text}", if i == 0 { "" } else { ", " })?;
        }
        Ok(())
    }
}
