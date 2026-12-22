use std::borrow::Cow;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::str::FromStr;

use nodenative_macros::symbol;

/// The usual base symbol: a name of up to 64 bytes, which tells symbols apart. In every registry.
#[symbol("main", version = 1)]
pub struct MainSymbol {
    /// Ends at its first 0, or after 64 bytes
    #[text]
    name: [u8; 64],
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a symbol name has 64 bytes at most: {0}")]
pub struct NameTooLong(pub String);

impl MainSymbol {
    pub fn new(name: &str) -> Result<Self, NameTooLong> {
        let mut symbol = Self { name: [0; 64] };
        symbol
            .name
            .get_mut(..name.len())
            .ok_or_else(|| NameTooLong(name.into()))?
            .copy_from_slice(name.as_bytes());
        Ok(symbol)
    }

    pub fn name_bytes(&self) -> &[u8] {
        let end = self.name.iter().position(|&byte| byte == 0).unwrap_or(self.name.len());
        &self.name[..end]
    }

    /// The name; bytes from another process that are not UTF-8 are replaced
    pub fn name(&self) -> Cow<'_, str> {
        String::from_utf8_lossy(self.name_bytes())
    }
}

impl FromStr for MainSymbol {
    type Err = NameTooLong;
    fn from_str(name: &str) -> Result<Self, NameTooLong> {
        Self::new(name)
    }
}

impl PartialEq for MainSymbol {
    fn eq(&self, other: &Self) -> bool {
        self.name_bytes() == other.name_bytes()
    }
}
impl Eq for MainSymbol {}

impl Hash for MainSymbol {
    fn hash<S: Hasher>(&self, state: &mut S) {
        self.name_bytes().hash(state);
    }
}

impl fmt::Display for MainSymbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.name())
    }
}

impl fmt::Debug for MainSymbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MainSymbol({:?})", self.name())
    }
}
