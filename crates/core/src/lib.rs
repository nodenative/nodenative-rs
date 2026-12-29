//! The hot path of nodenative: what nodes exchange, and how it gets from one to the others.
//!
//! - [`RecordInfo`], [`Record`], [`Flex`]: plain data with a stable layout, versions and arrays
//! - [`Message`], [`Dispatcher`], [`Publisher`]: records sent between nodes, by name
//! - [`Symbol`], [`SymbolTable`]: records kept for the whole run, found by their identity
//! - [`text`]: records as text, in a pretty print, JSON and CSV
//! - [`table`]: tables of reference data, read from CSV and JSON
//! - [`latency`]: the clock of the CPU, and latencies that one thread records and another collects
//!
//! This crate knows nothing of configs, nodes or logs: see `nodenative-engine`.

// The macros generate `::nodenative::...` paths, also in this crate
extern crate self as nodenative;

mod dispatcher;
pub mod latency;
mod message;
mod record;
mod symbol;
pub mod table;
pub mod text;

pub use dispatcher::{DispatchError, Dispatcher, Endpoint, PublishError, Publisher, RawPublisher};
pub use message::{Message, MessageHeader};
pub use nodenative_macros::{element, message, symbol};
pub use record::{
    ArrayFull, ArrayHeader, ArrayInfo, ArrayIter, ArrayKey, ArrayMut, ArrayRef, Dim, Field, FieldType,
    Fields, Flex, MAX_ARRAYS, MAX_SYMBOL_LEVELS, RawRecord, Record, RecordId, RecordInfo, SymbolIdPlace,
    SymbolLevel, TextForm, Upgrade,
};
pub use symbol::{
    Interned, MainSymbol, MsgSymbol, MsgSymbols, NameTooLong, NoSymbol, Symbol, SymbolArrays, SymbolChange,
    SymbolChanges, SymbolError, SymbolHeader, SymbolId, SymbolIdOf, SymbolKey, SymbolMirror, SymbolStore,
    SymbolTable, SymbolTables, TableFull,
};

/// For the code the macros generate
#[doc(hidden)]
pub mod __private {
    pub use bytemuck;

    pub use crate::record::defaults::{defaults, from_bytes, nonzero, to_bytes};

    pub trait Layout {
        const INFO: &'static crate::RecordInfo;
    }
}
