use std::collections::BTreeMap;
use std::fmt;

use crate::{ConfigError, Entry, Kind, Value, scalar};

type Provider = Box<dyn Fn(&str) -> Option<String>>;

/// Replaces `${provider:key}` in the texts of a config. `${provider:key:-default}` has a default, `$${` is a `${` that
/// is not replaced. A value that is only `${...}` gets its type after the replacement (`port: ${env:PORT}` is an
/// integer), a value with text around is a text. Keys of maps are not replaced.
///
/// The provider `env`, environment variables, is there from the start.
pub struct Interpolation {
    providers: BTreeMap<String, Provider>,
}

impl Default for Interpolation {
    fn default() -> Self {
        Self::new()
    }
}

impl Interpolation {
    pub fn new() -> Self {
        Self { providers: BTreeMap::new() }.provider("env", |key| std::env::var(key).ok())
    }

    /// Adds a provider: a function from a key to its value
    pub fn provider(
        mut self,
        name: impl Into<String>,
        get: impl Fn(&str) -> Option<String> + 'static,
    ) -> Self {
        self.providers.insert(name.into(), Box::new(get));
        self
    }

    /// Adds a provider of fixed values, e.g. `arg` or `var`
    pub fn values(self, name: impl Into<String>, values: BTreeMap<String, String>) -> Self {
        self.provider(name, move |key| values.get(key).cloned())
    }

    /// The value with its texts replaced
    pub fn apply(&self, value: &Value) -> Result<Value, ConfigError> {
        let kind = match &value.kind {
            Kind::String(text) if text.contains("${") => {
                self.replace(text).map_err(|e| e.or_at(value.location.as_ref()))?
            }
            Kind::List(items) => {
                Kind::List(items.iter().map(|item| self.apply(item)).collect::<Result<_, _>>()?)
            }
            Kind::Map(entries) => {
                let entry = |entry: &Entry| Ok(Entry { value: self.apply(&entry.value)?, ..entry.clone() });
                Kind::Map(entries.iter().map(entry).collect::<Result<_, ConfigError>>()?)
            }
            kind => kind.clone(),
        };
        Ok(Value::new(kind, value.location.clone()))
    }

    fn replace(&self, text: &str) -> Result<Kind, ConfigError> {
        let mut out = String::new();
        let mut rest = text;
        while let Some(at) = rest.find("${") {
            let after = &rest[at + 2..];
            if let Some(before) = rest[..at].strip_suffix('$') {
                out += before;
                out += "${";
                rest = after;
                continue;
            }
            out += &rest[..at];
            let end = after.find('}').ok_or_else(|| ConfigError::new(format!("${{ without }} in {text}")))?;
            let value = self.value_of(&after[..end])?;
            rest = &after[end + 1..];
            if at == 0 && rest.is_empty() && text.len() == end + 3 {
                return scalar(&value); // the whole text is this expression
            }
            out += &value;
        }
        out += rest;
        Ok(Kind::String(out))
    }

    /// `provider:key` or `provider:key:-default`
    fn value_of(&self, expression: &str) -> Result<String, ConfigError> {
        let error = |message: String| Err(ConfigError::new(message));
        let Some((provider, key)) = expression.split_once(':') else {
            return error(format!("${{{expression}}} has no provider: ${{provider:key}}"));
        };
        let (key, default) = match key.split_once(":-") {
            Some((key, default)) => (key, Some(default)),
            None => (key, None),
        };
        let Some(get) = self.providers.get(provider) else {
            return error(format!("unknown provider {provider} in ${{{expression}}}"));
        };
        match get(key).or_else(|| default.map(String::from)) {
            Some(value) => Ok(value),
            None => error(format!("no value for ${{{expression}}}")),
        }
    }
}

impl fmt::Debug for Interpolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Interpolation").field(&self.providers.keys()).finish()
    }
}
