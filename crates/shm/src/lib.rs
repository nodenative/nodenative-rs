//! Shared memory: an engine instance puts its symbol tables, and the containers of the nodes that ask for it, in files
//! mapped in memory, which tools and other processes on the host read without slowing the engine down. See
//! `doc/shm.md`.
//!
//! [`SharedMemory`]: the folder of an instance and its lock, which a second process of the instance can't take.
//!
//! [`ShmSegment`]: a file of the folder, a [`ShmHeader`] and a payload, which the engine writes; [`ShmReader`] maps
//! one read only.
//!
//! [`symbol_segment`]: the segment where a symbol table copies its symbols; [`ShmSymbols`] reads one.
//!
//! [`list_shared_memory`], [`find_shared_memory`] and [`shared_memory_running`]: the instances of a folder, as tools
//! see them.
//!
//! The folders, the locks and the headers are those of the C++ version: the tools of each list the instances of the
//! other, and an instance runs in one process, of either.

mod error;
mod file;
mod header;
mod memory;
mod symbols;

pub use error::ShmError;
pub use file::MappedFile;
pub use header::{ShmHeader, ShmKind, ShmState, set_text};
pub use memory::{
    CACHE_LINE, SharedMemory, ShmInstance, ShmReader, ShmSegment, find_shared_memory, list_shared_memory,
    shared_memory_running,
};
pub use symbols::{ShmSymbols, symbol_segment};
