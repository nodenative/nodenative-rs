//! Records: the data of messages and symbols. See `doc/records.md`.

mod convert;
pub(crate) mod defaults;
mod fields;
mod flex;
mod info;
mod raw;
mod symbol_ids;

pub use fields::{Field, FieldType, Fields, TextForm};
pub(crate) use flex::init_dims;
pub use flex::{ArrayFull, ArrayHeader, ArrayIter, ArrayKey, ArrayMut, ArrayRef, Flex};
pub use info::{ArrayInfo, Dim, MAX_ARRAYS, MAX_SYMBOL_LEVELS, RecordId, RecordInfo, SymbolLevel, Upgrade};
pub use raw::{RawRecord, Record};
pub use symbol_ids::SymbolIdPlace;

#[cfg(not(target_endian = "little"))]
compile_error!("records are sent as they are in memory: little endian");
