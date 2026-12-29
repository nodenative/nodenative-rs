//! Symbol tables in shared memory, in the layout of the C++ version

use std::path::{Path, PathBuf};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering, fence};

use nodenative_core::{MAX_SYMBOL_LEVELS, SymbolLevel, SymbolMirror, SymbolStore};

use crate::{SharedMemory, ShmError, ShmHeader, ShmKind, ShmReader, ShmState, set_text};

/// A segment for the symbols of `store`, `symbols.<type>`, where the store copies them
/// ([`set_mirror`](SymbolStore::set_mirror)), in the layout of the C++ store: a slot per symbol, then the bytes of the
/// struct that each symbol filled, a `u32` each, then the [`SymbolLevel`]s of its type, for a table of another level.
/// The header has the record of the table, the type as its name, and in its params the capacity, the size of a slot,
/// the offsets of what they filled and of the levels, the number of levels and the index of the identity's. Its first
/// counter is the number of symbols. The segment runs at once, and goes with the mirror.
pub fn symbol_segment(memory: &SharedMemory, store: &SymbolStore) -> Result<SymbolMirror, ShmError> {
    let info = store.info();
    let (capacity, slot_size) = (store.capacity(), store.slot_size());
    // The store has these bytes: no overflow
    let filled = capacity * slot_size as u64;
    let levels = info.symbol_levels();
    let levels_at = filled + (capacity * 4).next_multiple_of(8);
    let payload = levels_at + size_of_val(levels.as_slice()) as u64;
    let file = SharedMemory::file_name(&["symbols", info.name]);
    let mut segment = memory.create(&file, ShmKind::Symbols, payload)?;
    let header = segment.header_mut();
    header.set_record(info, store.max_dims())?;
    set_text(&mut header.name, info.name)?;
    let params =
        [capacity, slot_size as u64, filled, levels_at, levels.len() as u64, info.identity_level().into()];
    header.params[..params.len()].copy_from_slice(&params);
    let data = segment.payload();
    let len = NonNull::from(&segment.header().counters[0]).cast();
    // SAFETY: the payload has the levels at levels_at, a multiple of 8, and nobody reads it before ready()
    unsafe {
        let to = data.add(levels_at as usize).cast::<SymbolLevel>();
        to.as_ptr().copy_from_nonoverlapping(levels.as_ptr(), levels.len());
    }
    segment.ready();
    // SAFETY: the payload, aligned to a page, has the slots at 0, and what they filled at `filled`, a multiple of 8;
    // the counter is aligned to 8. The segment keeps them mapped, and only the mirror writes them.
    Ok(unsafe {
        SymbolMirror::new(data, data.add(filled as usize), len, capacity, slot_size, Box::new(segment))
    })
}

/// The symbols of a table that another process shares, from its segment: as [`symbol_segment`] and the C++ store write
/// them
#[derive(Debug)]
pub struct ShmSymbols {
    reader: ShmReader,
    capacity: u64,
    slot_size: usize,
    /// Offset of what the symbols filled
    filled: usize,
    levels: Vec<SymbolLevel>,
}

impl ShmSymbols {
    /// Maps a segment of symbols, and checks that its slots, what they filled and its levels are in its payload. One
    /// that is still starting is refused: its header may not be written yet.
    pub fn open(path: impl Into<PathBuf>) -> Result<Self, ShmError> {
        let reader = ShmReader::open(path)?;
        let wrong = |why: String| ShmError::Segment { path: reader.path().into(), why };
        let header = reader.header();
        match header.kind() {
            Some(ShmKind::Symbols) => {}
            Some(kind) => return Err(wrong(format!("a segment of {}, not of symbols", kind.name()))),
            None => return Err(wrong(format!("a segment of kind {}, not of symbols", header.kind))),
        }
        if header.state() == Some(ShmState::Starting) {
            return Err(wrong("still starting".into()));
        }
        let [capacity, slot_size, filled, levels_at, levels, ..] = header.params;
        let size = reader.payload_size();
        let end = (|| {
            let filled_size = capacity.checked_mul(4)?.checked_next_multiple_of(8)?;
            let ok = slot_size > 0
                && slot_size.is_multiple_of(8)
                && filled == capacity.checked_mul(slot_size)?
                && levels_at == filled.checked_add(filled_size)?
                && levels <= MAX_SYMBOL_LEVELS as u64;
            levels_at.checked_add(levels * size_of::<SymbolLevel>() as u64).filter(|_| ok)
        })();
        if end.is_none_or(|end| end > size) {
            return Err(wrong(format!(
                "{capacity} symbols of {slot_size} bytes at 0, what they filled at {filled} and {levels} levels at \
                 {levels_at} don't fit in a payload of {size} bytes"
            )));
        }
        // SAFETY: in the payload, which doesn't change after the start: a multiple of 8 from a page
        let levels = unsafe {
            let from = reader.payload().add(levels_at as usize).cast::<SymbolLevel>();
            std::slice::from_raw_parts(from.as_ptr(), levels as usize).to_vec()
        };
        Ok(Self { reader, capacity, slot_size: slot_size as usize, filled: filled as usize, levels })
    }

    pub fn header(&self) -> &ShmHeader {
        self.reader.header()
    }

    pub fn path(&self) -> &Path {
        self.reader.path()
    }

    /// The symbols it has room for
    pub fn capacity(&self) -> u64 {
        self.capacity
    }

    /// Bytes of a symbol, with its arrays
    pub fn slot_size(&self) -> usize {
        self.slot_size
    }

    /// The symbols written so far (acquire): [`read`](Self::read) gets them
    pub fn len(&self) -> u64 {
        self.header().counter(0).min(self.capacity)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The levels of the type of the table, from itself to the root: a table of another level reads the start of its
    /// symbols, [`common_prefix`](nodenative_core::RecordInfo::common_prefix)
    pub fn levels(&self) -> &[SymbolLevel] {
        &self.levels
    }

    /// The index in [`levels`](Self::levels) of the type that tells the symbols apart
    pub fn identity_level(&self) -> u32 {
        self.header().params[5] as u32
    }

    /// Copies the symbol `id` into `out`, as many words of its slot as `out` has, and gives the bytes of its struct
    /// that are filled: up to there, the copy has the fields, which don't change anymore. `None` for an ID that isn't
    /// there yet.
    pub fn read(&self, id: u64, out: &mut [u64]) -> Option<u32> {
        if id >= self.len() {
            return None;
        }
        let data = self.reader.payload();
        // SAFETY: below the capacity, whose `filled` and slots open() checked; atomics, which a read-only map takes
        // with relaxed loads
        unsafe {
            let filled =
                data.add(self.filled + id as usize * 4).cast::<AtomicU32>().as_ref().load(Ordering::Relaxed);
            // Then the fields up to filled are there
            fence(Ordering::Acquire);
            let slot = data.add(id as usize * self.slot_size).cast::<AtomicU64>();
            for (k, word) in out.iter_mut().take(self.slot_size / 8).enumerate() {
                *word = slot.add(k).as_ref().load(Ordering::Relaxed);
            }
            Some(filled)
        }
    }
}
