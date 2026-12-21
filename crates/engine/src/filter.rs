//! The message names of the params of a `Disruptor` or an `LVC`

use std::fmt;

use nodenative_config::{ConfigError, Value};
use regex_lite::Regex;

/// A list of message names. An entry between slashes is a regular expression for the whole name.
#[derive(Debug)]
pub(crate) struct Filter(Vec<Pattern>);

#[derive(Debug)]
enum Pattern {
    Name(String),
    Regex(Regex, String),
}

impl Filter {
    pub(crate) fn new(messages: &Value) -> Result<Self, ConfigError> {
        let pattern = |value: &Value| {
            let text: String = value.to()?;
            let Some(regex) = text.strip_prefix('/').and_then(|text| text.strip_suffix('/')) else {
                return if text.is_empty() {
                    Err(value.error("a message name can't be empty"))
                } else {
                    Ok(Pattern::Name(text))
                };
            };
            match Regex::new(&format!("^(?:{regex})$")) {
                Ok(regex) => Ok(Pattern::Regex(regex, text)),
                Err(e) => Err(value.error(format!("wrong regular expression {text}: {e}"))),
            }
        };
        let patterns = messages.items()?.iter().map(pattern).collect::<Result<Vec<_>, _>>()?;
        if patterns.is_empty() {
            return Err(messages.error("messages: at least one message name or /regular expression/"));
        }
        Ok(Self(patterns))
    }

    pub(crate) fn matches(&self, name: &str) -> bool {
        self.0.iter().any(|pattern| match pattern {
            Pattern::Name(known) => known == name,
            Pattern::Regex(regex, _) => regex.is_match(name),
        })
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
