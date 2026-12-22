use std::cell::UnsafeCell;
use std::fmt;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;

use super::{MainSymbol, SymbolError, SymbolId, SymbolKey};
use crate::record::{Dim, RawRecord, Record, RecordInfo};

/// `SymbolId::UNDEFINED`, for an entry of the index without symbol
const EMPTY: u64 = u64::MAX;

/// The table has as many symbols as its capacity
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the symbol table {0} is full")]
pub struct TableFull(pub &'static str);

struct Entry {
    hash: AtomicU64,
    id: AtomicU64,
}

/// The symbols of one type, allocated once: `capacity` slots of the same size. [`SymbolTable`](super::SymbolTable) is
/// its typed view.
///
/// Any thread can add symbols and look them up. Looking up a symbol that is there takes no lock: the index never grows
/// and loses no entry, and an entry gets its ID (release) after the symbol and its hash are written. Adding a symbol
/// takes a mutex, which only the threads that add symbols wait for. A symbol never changes after it got its ID.
pub struct SymbolStore {
    info: &'static RecordInfo,
    key: SymbolKey,
    max_dims: Box<[u32]>,
    capacity: u64,
    slot_size: usize,
    /// Symbols with an ID: each of them is fully written
    size: AtomicU64,
    slots: Box<[UnsafeCell<u64>]>,
    /// Open addressing, hash -> ID, at most half full
    index: Box<[Entry]>,
    adding: Mutex<()>,
}

// SAFETY: a slot is written by one thread, under the mutex, before its ID is visible (release), and only read after an
// ID or the size that covers it was read (acquire).
unsafe impl Sync for SymbolStore {}

/// Where the search for a key ended
struct Probe<'a> {
    /// The entry of the key, or the empty one where it would go. `None`: the index is full.
    entry: Option<&'a Entry>,
    id: Option<SymbolId>,
}

impl SymbolStore {
    /// `max_dims` has the capacities of the arrays of each symbol
    pub fn new(info: &'static RecordInfo, capacity: u64, max_dims: &[u32]) -> Result<Self, SymbolError> {
        let key = info.key.ok_or(SymbolError::NotASymbol(info.name))?;
        if max_dims.len() != info.arrays.len() {
            return Err(SymbolError::MaxDims {
                name: info.name,
                arrays: info.arrays.len(),
                given: max_dims.len(),
            });
        }
        let too_large = || SymbolError::TooLarge(info.name);
        let slot_size = info.required_size(max_dims).ok_or_else(too_large)?;
        let words = usize::try_from(capacity)
            .ok()
            .and_then(|n| n.checked_mul(slot_size / 8))
            .ok_or_else(too_large)?;
        let index_size = capacity.checked_mul(2).and_then(|n| n.max(8).checked_next_power_of_two());
        let index_size = index_size.and_then(|n| usize::try_from(n).ok()).ok_or_else(too_large)?;
        // An allocation can't have more than isize::MAX bytes
        if words > isize::MAX as usize / 8 || index_size > isize::MAX as usize / size_of::<Entry>() {
            return Err(too_large());
        }
        // SAFETY: zeros are a valid u64, so also a valid UnsafeCell<u64>
        let slots = unsafe { Box::<[UnsafeCell<u64>]>::new_zeroed_slice(words).assume_init() };
        let index =
            (0..index_size).map(|_| Entry { hash: AtomicU64::new(0), id: AtomicU64::new(EMPTY) }).collect();
        Ok(Self {
            info,
            key,
            max_dims: max_dims.into(),
            capacity,
            slot_size,
            size: AtomicU64::new(0),
            slots,
            index,
            adding: Mutex::new(()),
        })
    }

    pub fn info(&self) -> &'static RecordInfo {
        self.info
    }

    pub fn len(&self) -> u64 {
        self.size.load(Ordering::Acquire)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn capacity(&self) -> u64 {
        self.capacity
    }

    /// Bytes of a symbol, with its arrays
    pub fn slot_size(&self) -> usize {
        self.slot_size
    }

    pub fn max_dims(&self) -> &[u32] {
        &self.max_dims
    }

    /// The bytes of a symbol, in the layout of [`info`](Self::info)
    #[inline]
    pub fn get(&self, id: SymbolId) -> Option<RawRecord<'_>> {
        // SAFETY: the symbol has an ID, so it is fully written, and never changes
        (id.0 < self.len()).then(|| unsafe { self.slot(id.0) })
    }

    #[inline]
    fn slot_ptr(&self, index: u64) -> NonNull<u8> {
        let word = index as usize * (self.slot_size / 8);
        // From the whole slice, so that the pointer covers the slot
        debug_assert!(word + self.slot_size / 8 <= self.slots.len());
        // SAFETY: index is less than the capacity: the callers check it, or read it in the index
        unsafe { NonNull::new_unchecked(UnsafeCell::raw_get(self.slots.as_ptr().add(word)).cast()) }
    }

    /// # Safety
    /// The symbol has an ID, that this thread read with acquire.
    #[inline]
    unsafe fn slot(&self, index: u64) -> RawRecord<'_> {
        // SAFETY: nobody writes a slot after its ID is visible
        unsafe { RawRecord::from_parts(self.slot_ptr(index), self.slot_size) }
    }

    #[inline]
    fn probe(&self, hash: u64, equal: impl Fn(RawRecord<'_>) -> bool) -> Probe<'_> {
        let mask = self.index.len() - 1;
        let mut at = hash as usize & mask;
        for _ in 0..=mask {
            let entry = &self.index[at];
            // Read once: another thread may fill an empty entry right after, with another symbol
            let id = entry.id.load(Ordering::Acquire); // then its symbol and hash are written
            if id == EMPTY {
                return Probe { entry: Some(entry), id: None };
            }
            // SAFETY: the ID was read with acquire
            if entry.hash.load(Ordering::Relaxed) == hash && equal(unsafe { self.slot(id) }) {
                return Probe { entry: Some(entry), id: Some(SymbolId(id)) };
            }
            at = (at + 1) & mask;
        }
        Probe { entry: None, id: None }
    }

    /// The ID of the symbol with this hash that is `equal`
    #[inline]
    pub(super) fn find(&self, hash: u64, equal: impl Fn(RawRecord<'_>) -> bool) -> Option<SymbolId> {
        self.probe(hash, equal).id
    }

    /// The same, added if there is none: `key` is its struct, maybe in an older version or of a parent type, whose
    /// missing fields are 0. `fill` completes the new symbol before its ID is visible.
    pub(super) fn intern(
        &self,
        key: &[u8],
        hash: u64,
        equal: impl Fn(RawRecord<'_>) -> bool,
        fill: impl FnOnce(*mut u8, usize),
    ) -> Result<SymbolId, TableFull> {
        if let Some(id) = self.find(hash, &equal) {
            return Ok(id);
        }
        let _adding = self.adding.lock();
        // Another thread may have added it meanwhile: entries change only under the lock
        let probe = self.probe(hash, equal);
        if let Some(id) = probe.id {
            return Ok(id);
        }
        let id = self.size.load(Ordering::Relaxed);
        let entry = probe.entry.filter(|_| id < self.capacity).ok_or(TableFull(self.info.name))?;

        let slot = self.slot_ptr(id).as_ptr();
        // The fields come from the key, but the descriptors have the capacities of the table
        let copied = key.len().min(self.info.size as usize);
        let dims = self.info.dims_offset as usize;
        let dims_end = dims + self.info.arrays.len() * size_of::<Dim>();
        // SAFETY: the slot has no ID and we hold the lock, so nothing else accesses its slot_size bytes. It may have
        // the rest of a symbol whose fill panicked: cleared first.
        unsafe {
            slot.write_bytes(0, self.slot_size);
            slot.copy_from_nonoverlapping(key.as_ptr(), copied);
            debug_assert!(dims_end <= self.info.size as usize);
            crate::record::init_dims(self.info, slot, &self.max_dims);
        }
        fill(slot, self.slot_size);

        // The size before the entry: a thread that finds the ID also finds it below len()
        self.size.store(id + 1, Ordering::Release);
        entry.hash.store(hash, Ordering::Relaxed);
        entry.id.store(id, Ordering::Release);
        Ok(SymbolId(id))
    }

    /// The ID of the symbol that `record` tells apart: its bytes start with the struct of the table's type, aligned to
    /// 8 (panics otherwise). `None` if there is none.
    pub fn find_record(&self, record: &[u8]) -> Option<SymbolId> {
        self.find(self.key.hash(record), |raw| self.key.equal(raw.bytes(), record))
    }

    /// The ID of a symbol from its text, e.g. in a URL: the name of a [`MainSymbol`] in a table whose symbols
    /// `MainSymbol` tells apart (`main`, or a type derived from it), else the ID in decimal. `None` if there is none.
    pub fn find_text(&self, text: &str) -> Option<SymbolId> {
        if self.info.identity == Some(<MainSymbol as Record>::INFO.id) {
            let main = MainSymbol::new(text).ok()?;
            // The other fields don't tell symbols apart: zeros
            let mut key = vec![0u64; (self.info.size as usize).div_ceil(8)];
            let bytes: &mut [u8] = bytemuck::cast_slice_mut(&mut key);
            bytes[..size_of::<MainSymbol>()].copy_from_slice(bytemuck::bytes_of(&main));
            return self.find_record(bytes);
        }
        let digits = !text.is_empty() && text.bytes().all(|c| c.is_ascii_digit());
        let id = text.parse().ok().filter(|&id| digits && id < self.len())?;
        Some(SymbolId(id))
    }

    /// The text that [`find_text`](Self::find_text) reads back: the name, else the ID in decimal
    pub fn text(&self, id: SymbolId) -> String {
        match self.get(id) {
            Some(symbol) if self.info.identity == Some(<MainSymbol as Record>::INFO.id) => {
                // MainSymbol is the first field of the symbols derived from it
                let main: &MainSymbol = bytemuck::from_bytes(&symbol.bytes()[..size_of::<MainSymbol>()]);
                main.name().into_owned()
            }
            _ => id.0.to_string(),
        }
    }

    /// The ID of a symbol of the type of the table that comes from another process, added if there is none.
    /// [`check_received`](RecordInfo::check_received) of [`info`](Self::info) accepted `record`: a struct of
    /// `from_size` bytes, maybe of another version, then its arrays. Fields the table's version doesn't have are dropped,
    /// those `record` doesn't have are 0. The arrays of a new symbol are copied up to the capacities of the table.
    /// `key` is a buffer for the struct in the table's version. As `internRecord` of the C++ nodenative.
    pub fn intern_received(
        &self,
        from_size: u32,
        record: &[u8],
        key: &mut Vec<u64>,
    ) -> Result<SymbolId, TableFull> {
        let info = self.info;
        let size = info.size as usize;
        key.clear();
        key.resize(size.div_ceil(8), 0);
        let key = &mut bytemuck::cast_slice_mut::<u64, u8>(key)[..size];
        let copied = size.min(from_size as usize);
        key[..copied].copy_from_slice(&record[..copied]);
        let key = &*key;
        let hash = self.key.hash(key);
        self.intern(
            key,
            hash,
            |raw| self.key.equal(raw.bytes(), key),
            |slot, len| {
                // SAFETY: intern() gives the only access to the len bytes of the slot
                let slot = unsafe { std::slice::from_raw_parts_mut(slot, len) };
                copy_arrays(info, record, slot);
            },
        )
    }
}

/// The arrays of a received symbol into its new slot, up to the capacities of the slot. Its elements are 0.
fn copy_arrays(info: &RecordInfo, record: &[u8], slot: &mut [u8]) {
    for k in 0..info.arrays.len() {
        let mut into = info.dim(slot, k);
        let from = info.dim(record, k);
        let count = from.count.min(into.capacity) as usize;
        let copied = from.elem_size.min(into.elem_size) as usize;
        for i in 0..count {
            let to = into.offset as usize + i * into.elem_size as usize;
            let at = from.offset as usize + i * from.elem_size as usize;
            slot[to..to + copied].copy_from_slice(&record[at..at + copied]);
        }
        into.count = count as u32;
        let at = info.dims_offset as usize + k * size_of::<Dim>();
        slot[at..at + size_of::<Dim>()].copy_from_slice(bytemuck::bytes_of(&into));
    }
}

impl fmt::Debug for SymbolStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SymbolStore({}, {} of {})", self.info, self.len(), self.capacity)
    }
}
