use std::fmt;
use std::ops::Range;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

/// Memory where a [`SymbolStore`](super::SymbolStore) copies its symbols as it adds and fills them
/// ([`set_mirror`](super::SymbolStore::set_mirror)), for other processes: a segment of shared memory. In the layout of
/// the C++ store in shared memory: a slot per symbol, of the store's size, the bytes of the struct that each symbol
/// filled, a `u32` each, and the number of symbols.
///
/// The store writes them through atomics, under the mutex of its adds: the bytes of a symbol, then what it filled
/// (release), then for a new symbol the number (release). A reader that reads the number (acquire) reads the slots
/// below it, and that reads what a symbol filled (acquire) reads its fields up to there, which don't change anymore.
pub struct SymbolMirror {
    slots: NonNull<AtomicU64>,
    filled: NonNull<AtomicU32>,
    len: NonNull<AtomicU64>,
    capacity: u64,
    slot_words: usize,
    /// What keeps the memory, dropped with the mirror
    _memory: Box<dyn Send + Sync>,
}

// SAFETY: atomics in memory that `_memory` keeps, which is Send and Sync
unsafe impl Send for SymbolMirror {}
// SAFETY: the same; only the store writes them, under its mutex
unsafe impl Sync for SymbolMirror {}

/// So that the store stays `UnwindSafe`: its writes are atomics, which no panic leaves half done, and the memory is
/// freed as the mirror goes
impl std::panic::UnwindSafe for SymbolMirror {}

impl fmt::Debug for SymbolMirror {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SymbolMirror({} symbols of {} bytes)", self.capacity, self.slot_size())
    }
}

impl SymbolMirror {
    /// A mirror of a store of `capacity` symbols of `slot_size` bytes, a multiple of 8
    ///
    /// # Safety
    /// `slots` has `capacity * slot_size` bytes and `filled` `capacity` `u32`, `len` is a `u64`, aligned to 8, 4 and 8.
    /// `memory` keeps them valid until it is dropped. In this process, only the mirror accesses them.
    pub unsafe fn new(
        slots: NonNull<u8>,
        filled: NonNull<u8>,
        len: NonNull<u8>,
        capacity: u64,
        slot_size: usize,
        memory: Box<dyn Send + Sync>,
    ) -> Self {
        debug_assert!(slot_size.is_multiple_of(8));
        Self {
            slots: slots.cast(),
            filled: filled.cast(),
            len: len.cast(),
            capacity,
            slot_words: slot_size / 8,
            _memory: memory,
        }
    }

    /// The symbols it has room for
    pub fn capacity(&self) -> u64 {
        self.capacity
    }

    /// Bytes of a symbol, with its arrays
    pub fn slot_size(&self) -> usize {
        self.slot_words * 8
    }

    /// Copies the `words` of a symbol that changed, then what it filled (release): the others are those of its version
    /// before
    ///
    /// # Safety
    /// `id` is below the capacity, and `words` in a slot. `from` has the bytes of a slot, aligned to 8, that nobody
    /// writes meanwhile. One thread writes the mirror at a time.
    #[inline]
    pub(super) unsafe fn write(&self, id: u64, from: *const u8, words: Range<usize>, filled: u32) {
        debug_assert!(words.end <= self.slot_words);
        let from = from.cast::<u64>();
        // SAFETY: the slot of id is in the memory, below the capacity
        let to = unsafe { self.slots.add(id as usize * self.slot_words) };
        for i in words {
            // SAFETY: both have slot_words words; the mirror's are atomics, which only this thread writes
            unsafe { to.add(i).as_ref().store(from.add(i).read(), Ordering::Relaxed) };
        }
        // SAFETY: below the capacity
        unsafe { self.filled.add(id as usize).as_ref() }.store(filled, Ordering::Release);
    }

    /// The number of symbols, after their slots (release)
    #[inline]
    pub(super) fn set_len(&self, len: u64) {
        // SAFETY: valid while the mirror is
        unsafe { self.len.as_ref() }.store(len, Ordering::Release);
    }
}
