//! Symbols: records kept in a table for the whole run, e.g. instruments or venues. See `doc/symbols.md`.

mod changes;
mod key;
mod main_symbol;
mod messages;
mod mirror;
mod store;
mod symbol_id_of;
mod table;

use std::fmt;
use std::hash::Hash;

use bytemuck::{Pod, Zeroable};

pub use changes::{SymbolChange, SymbolChanges};
pub use key::SymbolKey;
pub use main_symbol::{MainSymbol, NameTooLong};
pub use messages::{MsgSymbol, MsgSymbols, NoSymbol};
pub use mirror::SymbolMirror;
pub use store::{Interned, SymbolStore, TableFull};
pub use symbol_id_of::{SymbolIdOf, SymbolTables};
pub use table::SymbolTable;

use crate::record::{ArrayHeader, Flex, Record, RecordId, RecordInfo};

/// The index of a symbol in its table, counted from 0. Plain data, so a message can have one as a field.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Pod, Zeroable)]
pub struct SymbolId(pub u64);

impl SymbolId {
    /// No symbol: for messages that are about none
    pub const UNDEFINED: Self = Self(u64::MAX);

    pub const fn is_defined(self) -> bool {
        self.0 != u64::MAX
    }
}

/// `#7`, or `-` for [`SymbolId::UNDEFINED`]
impl fmt::Display for SymbolId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_defined() { write!(f, "#{}", self.0) } else { f.write_str("-") }
    }
}

impl fmt::Debug for SymbolId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SymbolId({self})")
    }
}

/// The struct of a symbol, with what tells symbols apart: the `Eq` and `Hash` of `Identity`, which is the type itself
/// or one of its parents. The macro implements it.
pub trait SymbolHeader: Pod {
    type Identity: Eq + Hash;
    /// The type of `Identity`
    const IDENTITY: RecordId;
    const HEADER_INFO: &'static RecordInfo;

    fn identity(&self) -> &Self::Identity;
}

/// A symbol type: a struct declared with `#[symbol]`, or `Flex<T>` of one with arrays
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a symbol",
    note = "declare it with `#[symbol(\"name\", version = 1)]`; a symbol with arrays is `Flex<{Self}>`"
)]
pub trait Symbol: Record<Header: SymbolHeader> {}

/// The struct of a symbol with arrays, its own or those of a parent
pub trait SymbolArrays: ArrayHeader + SymbolHeader {}

impl<H: SymbolArrays> Symbol for Flex<H> {}

/// A wrong symbol table, or a view of one with a type that can't read it
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SymbolError {
    #[error("symbol type {name} has {arrays} arrays, max_dims has {given} values")]
    MaxDims { name: &'static str, arrays: usize, given: usize },
    #[error("symbol table {0} is too large")]
    TooLarge(&'static str),
    #[error("{0} is not a symbol type: declare it with #[symbol]")]
    NotASymbol(&'static str),
    #[error("{table} is not a {view}")]
    NotA { table: &'static str, view: &'static str },
    #[error("{view} is newer than the version of the table, {table}")]
    Newer { view: String, table: String },
    #[error("{table} tells its symbols apart with the identity of {identity}, {view} with another")]
    Identity { table: &'static str, identity: &'static str, view: &'static str },
    #[error(
        "symbol table {table} has room for {capacity} symbols of {slot_size} bytes, its mirror for \
         {mirror_capacity} of {mirror_slot_size}"
    )]
    Mirror {
        table: &'static str,
        capacity: u64,
        slot_size: usize,
        mirror_capacity: u64,
        mirror_slot_size: usize,
    },
}
