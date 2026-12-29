//! The header of a segment: the first 4 KiB of its file, as the C++ version writes them

use std::borrow::Cow;
use std::mem::offset_of;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering, fence};

use nodenative_core::{MAX_ARRAYS, RecordInfo};

use crate::ShmError;

/// What a segment holds. The [`params`](ShmHeader::params) and [`counters`](ShmHeader::counters) of its header
/// depend on it.
#[repr(u32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShmKind {
    /// A symbol table
    Symbols = 1,
    /// The cells of one message name of an LVC node
    Lvc = 2,
    /// The ring of a Disruptor node
    Disruptor = 3,
    /// The cells and the ring of keys of a ConflatedDisruptor node
    ConflatedDisruptor = 4,
}

impl ShmKind {
    /// `symbols`, `lvc`, `disruptor` or `conflated disruptor`
    pub fn name(self) -> &'static str {
        match self {
            Self::Symbols => "symbols",
            Self::Lvc => "lvc",
            Self::Disruptor => "disruptor",
            Self::ConflatedDisruptor => "conflated disruptor",
        }
    }

    fn of(kind: u32) -> Option<Self> {
        [Self::Symbols, Self::Lvc, Self::Disruptor, Self::ConflatedDisruptor]
            .into_iter()
            .find(|k| *k as u32 == kind)
    }
}

/// Where the engine is with a segment
#[repr(u32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShmState {
    /// The engine fills the segment: a reader waits for `Running` before it reads more than the first fields
    Starting = 0,
    Running = 1,
    /// The engine stopped: what a reader still maps doesn't change anymore
    Stopped = 2,
}

/// The first [`ShmHeader::SIZE`] bytes of a segment: what a reader needs to check and read the rest, the payload. The
/// layout of the C++ version, byte for byte: the tools of each list the instances of the other.
///
/// Every bit pattern is a valid header, so that a reader can map any file. The engine writes the fields before the
/// segment is [`Running`](ShmState::Running), except [`state`](Self::state) and [`counters`](Self::counters), which
/// it changes later, through atomics.
#[repr(C)]
#[derive(Debug)]
pub struct ShmHeader {
    pub magic: [u8; 8],
    pub layout: u32,
    /// A [`ShmKind`]: [`kind()`](Self::kind)
    pub kind: u32,
    pub file_size: u64,
    pub pid: i64,
    /// Nanoseconds since 1970
    pub created: i64,
    /// The cache line of the engine: the layout of the payload depends on it
    pub cache_line: u32,
    /// A [`ShmState`]: [`state()`](Self::state)
    pub state: AtomicU32,
    /// The records: the symbols of a table, the messages of an LVC
    pub type_id: u64,
    pub version: u32,
    /// `RecordInfo::size`, to tell another layout of the same version
    pub record_size: u32,
    pub dims: u32,
    /// The capacities of the arrays
    pub max_dims: [u32; MAX_ARRAYS],
    /// Of the symbols of an LVC's cells
    pub symbol_type: u64,
    pub params: [u64; 8],
    /// The engine stores them (release), a reader reads them with [`counter()`](Self::counter)
    pub counters: [AtomicU64; 8],
    pub instance: [u8; 64],
    pub node: [u8; 64],
    /// The message name of an LVC, the symbol type of a table
    pub name: [u8; 128],
    pub type_name: [u8; 128],
    pub symbol_type_name: [u8; 128],
}

// The offsets of the C++ version (offsetof of `ShmHeader`, in `SharedMemory.hpp`)
const _: () = {
    assert!(offset_of!(ShmHeader, layout) == 8 && offset_of!(ShmHeader, kind) == 12);
    assert!(offset_of!(ShmHeader, file_size) == 16 && offset_of!(ShmHeader, pid) == 24);
    assert!(offset_of!(ShmHeader, created) == 32 && offset_of!(ShmHeader, cache_line) == 40);
    assert!(offset_of!(ShmHeader, state) == 44 && offset_of!(ShmHeader, type_id) == 48);
    assert!(offset_of!(ShmHeader, version) == 56 && offset_of!(ShmHeader, record_size) == 60);
    assert!(offset_of!(ShmHeader, dims) == 64 && offset_of!(ShmHeader, max_dims) == 68);
    assert!(offset_of!(ShmHeader, symbol_type) == 104 && offset_of!(ShmHeader, params) == 112);
    assert!(offset_of!(ShmHeader, counters) == 176 && offset_of!(ShmHeader, instance) == 240);
    assert!(offset_of!(ShmHeader, node) == 304 && offset_of!(ShmHeader, name) == 368);
    assert!(offset_of!(ShmHeader, type_name) == 496 && offset_of!(ShmHeader, symbol_type_name) == 624);
    assert!(size_of::<ShmHeader>() == 752 && align_of::<ShmHeader>() == 8);
};

impl ShmHeader {
    /// Of the header: the payload starts there
    pub const SIZE: u64 = 4096;
    /// Of the header and of the payloads that this program writes and reads
    pub const LAYOUT: u32 = 1;
    pub const MAGIC: [u8; 8] = *b"nnshm\0\0\x01";

    /// `None` for a kind that this program doesn't know
    pub fn kind(&self) -> Option<ShmKind> {
        ShmKind::of(self.kind)
    }

    /// Acquire: once [`Running`](ShmState::Running), the fields that the engine wrote before are there. `None` for a
    /// state that this program doesn't know.
    pub fn state(&self) -> Option<ShmState> {
        // A relaxed load, then the fence: a reader maps the file read only, where std promises relaxed loads only
        // to work
        let state = self.state.load(Ordering::Relaxed);
        fence(Ordering::Acquire);
        match state {
            0 => Some(ShmState::Starting),
            1 => Some(ShmState::Running),
            2 => Some(ShmState::Stopped),
            _ => None,
        }
    }

    /// One of the [`counters`](Self::counters), with acquire: what the engine wrote before is there. As
    /// [`state()`](Self::state), a relaxed load and a fence, which a read-only map takes. Panics past the 8 counters.
    pub fn counter(&self, index: usize) -> u64 {
        let value = self.counters[index].load(Ordering::Relaxed);
        fence(Ordering::Acquire);
        value
    }

    pub fn instance(&self) -> Cow<'_, str> {
        text(&self.instance)
    }

    pub fn node(&self) -> Cow<'_, str> {
        text(&self.node)
    }

    pub fn name(&self) -> Cow<'_, str> {
        text(&self.name)
    }

    pub fn type_name(&self) -> Cow<'_, str> {
        text(&self.type_name)
    }

    pub fn symbol_type_name(&self) -> Cow<'_, str> {
        text(&self.symbol_type_name)
    }

    /// Sets `type_id`, `version`, `record_size`, `dims`, `max_dims` and `type_name`. `capacities`: of the arrays of
    /// the record, in their order.
    pub fn set_record(&mut self, info: &RecordInfo, capacities: &[u32]) -> Result<(), ShmError> {
        assert_eq!(capacities.len(), info.arrays.len(), "a capacity for each array of {}", info.name);
        self.type_id = info.id.0;
        self.version = info.version;
        self.record_size = info.size;
        self.dims = capacities.len() as u32;
        self.max_dims[..capacities.len()].copy_from_slice(capacities);
        set_text(&mut self.type_name, info.name)
    }
}

/// The text of a field: its bytes before the first 0
fn text(field: &[u8]) -> Cow<'_, str> {
    let end = field.iter().position(|&byte| byte == 0).unwrap_or(field.len());
    String::from_utf8_lossy(&field[..end])
}

/// Writes `text` and a 0 in `field`. An error if it doesn't fit.
pub fn set_text(field: &mut [u8], text: &str) -> Result<(), ShmError> {
    if text.len() >= field.len() {
        return Err(ShmError::TooLong { text: text.into(), most: field.len() - 1 });
    }
    field[..text.len()].copy_from_slice(text.as_bytes());
    field[text.len()] = 0;
    Ok(())
}
