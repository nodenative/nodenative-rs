//! Records: the data of messages and symbols. See `doc/records.md`.

mod convert;
mod fields;
mod flex;
mod info;
mod raw;

pub(crate) use convert::convert;
pub use fields::{Field, FieldType, Fields, TextForm};
pub(crate) use flex::init_dims;
pub use flex::{ArrayFull, ArrayHeader, ArrayIter, ArrayKey, ArrayMut, ArrayRef, Flex};
pub use info::{ArrayInfo, Dim, MAX_ARRAYS, RecordId, RecordInfo};
pub use raw::{RawRecord, Record};

#[cfg(not(target_endian = "little"))]
compile_error!("records are sent as they are in memory: little endian");
