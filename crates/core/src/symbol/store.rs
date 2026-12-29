use std::cell::UnsafeCell;
use std::fmt;
use std::ops::Range;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicPtr, AtomicU8, AtomicU32, AtomicU64, Ordering};

use crossbeam_utils::CachePadded;
use parking_lot::Mutex;
use tracing::warn;

use super::{MainSymbol, SymbolError, SymbolId, SymbolKey, SymbolMirror};
use crate::record::{Dim, RawRecord, Record, RecordInfo};

/// `SymbolId::UNDEFINED`, for an entry of the index without symbol
const EMPTY: u64 = u64::MAX;

/// The table has as many symbols as its capacity
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the symbol table {0} is full")]
pub struct TableFull(pub &'static str);

/// A symbol that [`SymbolStore::intern_received_if_same`] found or added
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Interned {
    pub id: SymbolId,
    /// The record had other values for fields that the symbol had filled: it filled nothing
    pub differs: bool,
}

struct Entry {
    hash: AtomicU64,
    id: AtomicU64,
}

/// The symbols of one type, allocated once: `capacity` slots of the same size. [`SymbolTable`](super::SymbolTable) is
/// its typed view.
///
/// Any thread can add symbols and look them up. Looking up a symbol that is there takes no lock: the index never grows
/// and loses no entry, and an entry gets its ID (release) after the symbol and its hash are written. Adding a symbol
/// takes a mutex, which only the threads that add symbols wait for.
///
/// The fields of a symbol are filled level by level. A parent is the first field, and a version adds fields at the end:
/// a key of a parent type, or of an older version, is a shorter start of the struct. The first key that is longer than
/// what a symbol has filled fills the rest, under the mutex; later keys keep the first values, and one with other
/// values for filled fields is logged, once per symbol and level. A fill writes a new version of the symbol, a copy,
/// then publishes it (release): a version never changes, so a reference to a symbol stays valid, with the values it
/// had. The versions that fills replaced are freed with the store.
///
/// The store keeps a log of its changes, which [`SymbolChanges`](super::SymbolChanges) reads: the ID of each symbol
/// added or filled, in a ring of the last [`CHANGE_LOG_SIZE`](Self::CHANGE_LOG_SIZE). The threads that add and fill
/// symbols write it under the mutex they take anyway; lookups don't see it. They also copy the symbols into a
/// [`SymbolMirror`], when the store has one, for other processes.
pub struct SymbolStore {
    info: &'static RecordInfo,
    key: SymbolKey,
    max_dims: Box<[u32]>,
    capacity: u64,
    slot_size: usize,
    /// Symbols with an ID: each of them is fully written
    size: AtomicU64,
    /// The first version of each symbol, which has its identity: lookups compare it
    slots: Words,
    /// The version of each symbol that readers get: its slot, or the copy of its last fill
    versions: Box<[AtomicPtr<u8>]>,
    /// Bytes of the struct of each symbol that keys filled, stored (release) after its version
    filled: Box<[AtomicU32]>,
    /// The smallest of `filled`: a key no longer than it fills nothing. Only decreases, before the ID of the symbol
    /// that lowers it is visible.
    min_filled: AtomicU32,
    /// Bytes of the struct of the identity: a key no longer than it has nothing to fill or compare
    identity_size: u32,
    /// By symbol, the levels whose other values were logged: bit `depth` from the base, bit 7 for the deeper ones
    warned: Box<[AtomicU8]>,
    /// Open addressing, hash -> ID, at most half full
    index: Box<[Entry]>,
    /// The IDs of the last changes: change `n` at `n % CHANGE_LOG_SIZE`, written under the mutex
    change_log: Box<[AtomicU64; CHANGE_LOG_SIZE as usize]>,
    /// The threads that add or fill a symbol. On its own cache line: lookups don't write it.
    adding: CachePadded<Adding>,
}

/// What the threads that add or fill a symbol write
struct Adding {
    /// The mutex they take, and the versions the fills made
    versions: Mutex<Versions>,
    /// Written under the mutex: the changes in the log, whose symbols and fills are written
    changes: AtomicU64,
    /// Written under the mutex: the change being made, whose entry may have replaced one that a reader reads
    claim: AtomicU64,
    /// Where the symbols and their fills are copied, under the mutex
    mirror: Option<SymbolMirror>,
}

/// See [`SymbolStore::CHANGE_LOG_SIZE`]. Under Miri, which runs the tests that go around the log a hundred times
/// slower, 64.
const CHANGE_LOG_SIZE: u64 = if cfg!(miri) { 64 } else { 4096 };

// SAFETY: a slot, or the version of a fill, is written by one thread, under the mutex, before its ID or its pointer is
// visible (release), and only read after an ID, the size that covers it or the pointer was read (acquire). Neither
// changes after.
unsafe impl Sync for SymbolStore {}

/// Words allocated once, zeroed, and freed with the store. Not a `Box`: `versions` keeps pointers into the slots, and a
/// move of a `Box` claims its memory for the box alone, which ends the pointers taken before (Stacked Borrows: Miri
/// reports a read through them).
struct Words(NonNull<[UnsafeCell<u64>]>);

// SAFETY: the store owns the words, as it would own a Box<[UnsafeCell<u64>]>, which is Send
unsafe impl Send for Words {}

/// As a `Box<[UnsafeCell<u64>]>`: a raw pointer to cells is not, and the store would stop being `UnwindSafe`
impl std::panic::UnwindSafe for Words {}

impl Words {
    fn zeroed(len: usize) -> Self {
        // SAFETY: zeros are a valid u64, so also a valid UnsafeCell<u64>
        let words = unsafe { Box::<[UnsafeCell<u64>]>::new_zeroed_slice(len).assume_init() };
        // SAFETY: from into_raw, so not null
        Self(unsafe { NonNull::new_unchecked(Box::into_raw(words)) })
    }

    #[inline]
    fn len(&self) -> usize {
        self.0.len()
    }

    #[inline]
    fn as_ptr(&self) -> *const UnsafeCell<u64> {
        self.0.as_ptr().cast()
    }
}

impl Drop for Words {
    fn drop(&mut self) {
        // SAFETY: a Box from into_raw(), freed once; the store goes, so no reference to a slot is left
        drop(unsafe { Box::from_raw(self.0.as_ptr()) });
    }
}

/// The versions of symbols that fills make, in chunks of words that the store frees with it
#[derive(Default)]
struct Versions {
    /// Each chunk, from `Box::into_raw`, and its words
    chunks: Vec<(NonNull<u64>, usize)>,
    /// Words given from the last chunk
    used: usize,
}

// SAFETY: words that the store owns and frees once, in its drop; nobody writes a version after its publication
unsafe impl Send for Versions {}

/// Words of a chunk of versions: 64 KiB, or one version if it is larger
const CHUNK_WORDS: usize = 8 << 10;

impl Versions {
    /// `words` words for a new version: from the last chunk if it has room, else from a new one, twice as large as the
    /// last (4 versions first)
    fn allocate(&mut self, words: usize) -> NonNull<u64> {
        if let Some(&(chunk, size)) = self.chunks.last()
            && size - self.used >= words
        {
            let at = self.used;
            self.used += words;
            // SAFETY: inside the chunk
            return unsafe { chunk.add(at) };
        }
        let size = self.chunks.last().map_or(4 * words, |&(_, size)| (2 * size).min(CHUNK_WORDS)).max(words);
        let chunk = Box::into_raw(Box::<[u64]>::new_uninit_slice(size)).cast::<u64>();
        // SAFETY: from into_raw, so not null
        let chunk = unsafe { NonNull::new_unchecked(chunk) };
        self.chunks.push((chunk, size));
        self.used = words;
        chunk
    }
}

impl Drop for Versions {
    fn drop(&mut self) {
        for &(chunk, size) in &self.chunks {
            let words =
                std::ptr::slice_from_raw_parts_mut(chunk.as_ptr().cast::<std::mem::MaybeUninit<u64>>(), size);
            // SAFETY: a Box of `size` words from into_raw(), freed once; the store goes, so no reference to it is left
            drop(unsafe { Box::from_raw(words) });
        }
    }
}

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
        // Each slot has a word at least: the arrays per symbol have fewer bytes than the slots
        let symbols = capacity as usize;
        let slots = Words::zeroed(words);
        // SAFETY: zeros are a valid AtomicPtr (null), AtomicU32 and AtomicU8
        let (versions, filled, warned) = unsafe {
            (
                Box::<[AtomicPtr<u8>]>::new_zeroed_slice(symbols).assume_init(),
                Box::<[AtomicU32]>::new_zeroed_slice(symbols).assume_init(),
                Box::<[AtomicU8]>::new_zeroed_slice(symbols).assume_init(),
            )
        };
        let index =
            (0..index_size).map(|_| Entry { hash: AtomicU64::new(0), id: AtomicU64::new(EMPTY) }).collect();
        let identity = info.identity.and_then(|id| info.level(id)).map_or(info.size, |level| level.size);
        let change_log = (0..CHANGE_LOG_SIZE).map(|_| AtomicU64::new(0)).collect::<Box<[_]>>();
        Ok(Self {
            info,
            key,
            max_dims: max_dims.into(),
            capacity,
            slot_size,
            size: AtomicU64::new(0),
            slots,
            versions,
            filled,
            min_filled: AtomicU32::new(info.size),
            identity_size: identity,
            warned,
            index,
            change_log: change_log.try_into().expect("CHANGE_LOG_SIZE entries"),
            adding: CachePadded::new(Adding {
                versions: Mutex::new(Versions::default()),
                changes: AtomicU64::new(0),
                claim: AtomicU64::new(0),
                mirror: None,
            }),
        })
    }

    /// The changes that [`SymbolChanges`](super::SymbolChanges) reads from the log, 4096: a reader further behind
    /// reads the whole table again
    pub const CHANGE_LOG_SIZE: u64 = CHANGE_LOG_SIZE;

    /// Symbols added and fills so far: each is a change, and the log keeps the IDs of the last
    /// [`CHANGE_LOG_SIZE`](Self::CHANGE_LOG_SIZE) of them. From any thread.
    #[inline]
    pub fn changes(&self) -> u64 {
        // Acquire: the symbols and fills of these changes are written
        self.adding.changes.load(Ordering::Acquire)
    }

    /// The ID of a change in the log: of `change` if no later change replaced it, which
    /// [`change_claim`](Self::change_claim) tells
    #[inline]
    pub(super) fn logged(&self, change: u64) -> u64 {
        // Acquire: a later change that replaced the entry claimed it first
        self.change_log[(change & (CHANGE_LOG_SIZE - 1)) as usize].load(Ordering::Acquire)
    }

    /// The change being made, or the last one: an entry read before it whose change is more than the log older was
    /// replaced
    #[inline]
    pub(super) fn change_claim(&self) -> u64 {
        self.adding.claim.load(Ordering::Relaxed)
    }

    /// A change of a symbol, an add or a fill: its ID in the log, before the change. Under the mutex, whose content is
    /// `_locked`.
    #[inline]
    fn begin_change(&self, _locked: &mut Versions, id: u64) {
        let n = self.adding.changes.load(Ordering::Relaxed);
        // The claim, then the entry: a reader that reads the new entry (acquire) sees the claim, and knows that the
        // change the entry had, n - CHANGE_LOG_SIZE, is gone. Readers read the entries of the changes before n only.
        self.adding.claim.store(n + 1, Ordering::Relaxed);
        self.change_log[(n & (CHANGE_LOG_SIZE - 1)) as usize].store(id, Ordering::Release);
    }

    /// After the change: readers read its entry
    #[inline]
    fn end_change(&self, _locked: &mut Versions) {
        let n = self.adding.changes.load(Ordering::Relaxed);
        self.adding.changes.store(n + 1, Ordering::Release);
    }

    pub fn info(&self) -> &'static RecordInfo {
        self.info
    }

    #[inline]
    pub fn len(&self) -> u64 {
        self.size.load(Ordering::Acquire)
    }

    #[inline]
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

    /// Copies the symbols into `mirror`, those there and those added or filled later, for other processes: a segment of
    /// shared memory. It has room for as many symbols as the table, of the same size. A mirror set before is dropped.
    pub fn set_mirror(&mut self, mirror: SymbolMirror) -> Result<(), SymbolError> {
        if (mirror.capacity(), mirror.slot_size()) != (self.capacity, self.slot_size) {
            return Err(SymbolError::Mirror {
                table: self.info.name,
                capacity: self.capacity,
                slot_size: self.slot_size,
                mirror_capacity: mirror.capacity(),
                mirror_slot_size: mirror.slot_size(),
            });
        }
        let len = self.len();
        for id in 0..len {
            // SAFETY: below the size, so below the capacity; nobody writes the store, which is &mut
            unsafe {
                let filled = self.filled[id as usize].load(Ordering::Relaxed);
                mirror.write(id, self.version(id).as_ptr().as_ptr(), 0..self.slot_size / 8, filled);
            }
        }
        mirror.set_len(len);
        self.adding.mirror = Some(mirror);
        Ok(())
    }

    /// The bytes of a symbol, in the layout of [`info`](Self::info): its last version. The fields that no key filled
    /// yet are 0; they stay so in these bytes, and a later `get` gives them once they are filled.
    #[inline]
    pub fn get(&self, id: SymbolId) -> Option<RawRecord<'_>> {
        // SAFETY: below the size, read with acquire
        (id.0 < self.len()).then(|| unsafe { self.version(id.0) })
    }

    /// Bytes of the struct of a symbol that keys filled: its fields up to there are set, and don't change anymore. The
    /// table's type has [`info().size`](RecordInfo::size) bytes. `None` for an ID that is not in the table.
    #[inline]
    pub fn filled(&self, id: SymbolId) -> Option<u32> {
        // Acquire: then a get() has the version with these fields
        (id.0 < self.len()).then(|| self.filled[id.0 as usize].load(Ordering::Acquire))
    }

    #[inline]
    fn slot_ptr(&self, index: u64) -> NonNull<u8> {
        let word = index as usize * (self.slot_size / 8);
        // From the whole slice, so that the pointer covers the slot
        debug_assert!(word + self.slot_size / 8 <= self.slots.len());
        // SAFETY: index is less than the capacity: the callers check it, or read it in the index
        unsafe { NonNull::new_unchecked(UnsafeCell::raw_get(self.slots.as_ptr().add(word)).cast()) }
    }

    /// The first version of a symbol, which keeps its identity
    ///
    /// # Safety
    /// The symbol has an ID, that this thread read with acquire.
    #[inline]
    unsafe fn slot(&self, index: u64) -> RawRecord<'_> {
        // SAFETY: nobody writes a slot after its ID is visible
        unsafe { RawRecord::from_parts(self.slot_ptr(index), self.slot_size) }
    }

    /// The last version of a symbol
    ///
    /// # Safety
    /// The symbol has an ID, that this thread read with acquire.
    #[inline]
    unsafe fn version(&self, index: u64) -> RawRecord<'_> {
        // SAFETY: index is below the size, so below the capacity
        let version = unsafe { self.versions.get_unchecked(index as usize) };
        // Acquire: the version of a fill is written before its pointer
        let ptr = version.load(Ordering::Acquire);
        // SAFETY: the slot, set before the ID was visible, or a version of a fill: neither changes after it is
        // visible, and both live as long as the store
        unsafe { RawRecord::from_parts(NonNull::new_unchecked(ptr), self.slot_size) }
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

    /// The same, added if there is none: `key` is the start of its struct, maybe in an older version or of a parent
    /// type, whose missing fields are 0 and not filled. A symbol that is there gets the fields it didn't have filled.
    /// `fill` completes a new symbol before its ID is visible.
    pub(super) fn intern(
        &self,
        key: &[u8],
        hash: u64,
        equal: impl Fn(RawRecord<'_>) -> bool,
        fill: impl FnOnce(*mut u8, usize),
    ) -> Result<SymbolId, TableFull> {
        self.intern_key::<false>(key, hash, equal, fill).map(|(id, _)| id)
    }

    /// The same, and whether `key` had other values for fields that the symbol had filled. With `IF_SAME`, such a key
    /// fills nothing.
    #[inline(always)]
    fn intern_key<const IF_SAME: bool>(
        &self,
        key: &[u8],
        hash: u64,
        equal: impl Fn(RawRecord<'_>) -> bool,
        fill: impl FnOnce(*mut u8, usize),
    ) -> Result<(SymbolId, bool), TableFull> {
        let key = &key[..key.len().min(self.info.size as usize)];
        if let Some(id) = self.find(hash, &equal) {
            return Ok((id, self.fill_known::<IF_SAME>(id, key)));
        }
        let mut versions = self.adding.versions.lock();
        // Another thread may have added it meanwhile: entries change only under the lock
        let probe = self.probe(hash, equal);
        if let Some(id) = probe.id {
            return Ok((id, self.fill_locked::<IF_SAME>(&mut versions, id, key)));
        }
        let id = self.size.load(Ordering::Relaxed);
        let entry = probe.entry.filter(|_| id < self.capacity).ok_or(TableFull(self.info.name))?;

        self.begin_change(&mut versions, id);
        let slot = self.slot_ptr(id).as_ptr();
        // SAFETY: the slot has no ID and we hold the lock, so nothing else accesses its slot_size bytes. It may have
        // the rest of a symbol whose fill panicked: cleared first.
        unsafe {
            slot.write_bytes(0, self.slot_size);
            // The fields come from the key, but the descriptors have the capacities of the table
            slot.copy_from_nonoverlapping(key.as_ptr(), key.len());
            crate::record::init_dims(self.info, slot, &self.max_dims);
        }
        fill(slot, self.slot_size);

        // Its version and what it filled, published with the size and the entry (release)
        let index = id as usize;
        self.versions[index].store(slot, Ordering::Relaxed);
        let filled = key.len() as u32; // at most info.size
        self.filled[index].store(filled, Ordering::Relaxed);
        if filled < self.min_filled.load(Ordering::Relaxed) {
            self.min_filled.store(filled, Ordering::Relaxed);
        }
        if let Some(mirror) = &self.adding.mirror {
            // SAFETY: id is below the capacity; its slot is written, and we hold the lock
            unsafe { mirror.write(id, slot, 0..self.slot_size / 8, filled) };
            mirror.set_len(id + 1);
        }
        // The size before the entry: a thread that finds the ID also finds it below len()
        self.size.store(id + 1, Ordering::Release);
        entry.hash.store(hash, Ordering::Relaxed);
        entry.id.store(id, Ordering::Release);
        self.end_change(&mut versions);
        Ok((SymbolId(id), false))
    }

    /// A key of a symbol that is there: fills the fields it doesn't have, and logs other values for those it has.
    /// Whether it has other values.
    #[inline(always)]
    fn fill_known<const IF_SAME: bool>(&self, id: SymbolId, key: &[u8]) -> bool {
        if key.len() <= self.identity_size as usize {
            return false; // its identity, which is the same: a table of names pays this compare only
        }
        if key.len() <= self.min_filled.load(Ordering::Relaxed) as usize {
            // Every symbol had these fields at its add: its first version has them, as the later ones. The lookup
            // just read it.
            // SAFETY: the caller found its ID, with acquire
            let slot = unsafe { self.slot(id.0) };
            self.check_values(id, key, slot.bytes(), key.len())
        } else {
            self.fill_or_check::<IF_SAME>(id, key)
        }
    }

    /// The same, in a table whose symbols were added at several levels
    #[inline(never)]
    fn fill_or_check<const IF_SAME: bool>(&self, id: SymbolId, key: &[u8]) -> bool {
        let filled = self.filled[id.0 as usize].load(Ordering::Acquire) as usize;
        if key.len() > filled {
            let mut versions = self.adding.versions.lock();
            self.fill_locked::<IF_SAME>(&mut versions, id, key)
        } else {
            // SAFETY: the caller found its ID, with acquire; its version has the fields up to filled (acquire)
            let version = unsafe { self.version(id.0) };
            self.check_values(id, key, version.bytes(), key.len())
        }
    }

    /// Fills the fields of a symbol from what it has to the end of `key`, in a new version, and logs other values of
    /// the key for the fields it has: whether it has some. With `IF_SAME`, a key with other values fills nothing. Under
    /// the mutex, whose content is `versions`.
    #[cold]
    fn fill_locked<const IF_SAME: bool>(&self, versions: &mut Versions, id: SymbolId, key: &[u8]) -> bool {
        let index = id.0 as usize;
        let filled = self.filled[index].load(Ordering::Relaxed) as usize; // written under the mutex only
        // SAFETY: the caller found its ID, with acquire; its versions change under the mutex only
        let current = unsafe { self.version(id.0) };
        let differs = self.check_values(id, key, current.bytes(), filled.min(key.len()));
        if key.len() <= filled || (IF_SAME && differs) {
            return differs;
        }
        self.begin_change(versions, id.0);
        let to = versions.allocate(self.slot_size / 8).as_ptr().cast::<u8>();
        // SAFETY: slot_size new bytes that only this thread sees, written whole before they are read: the current
        // version, then the fields of the key
        unsafe {
            to.copy_from_nonoverlapping(current.as_ptr().as_ptr(), self.slot_size);
            for range in self.fields(filled, key.len()) {
                to.add(range.start).copy_from_nonoverlapping(key[range.clone()].as_ptr(), range.len());
            }
        }
        // The version, then its size: a thread that reads the size (acquire) gets this version or a later one
        self.versions[index].store(to, Ordering::Release);
        self.filled[index].store(key.len() as u32, Ordering::Release);
        if let Some(mirror) = &self.adding.mirror {
            // The words of the new fields, as C++ writes them in its slot: the others are in the mirror already
            let words = filled / 8..key.len().div_ceil(8);
            // SAFETY: the ID is below the capacity, the words in the struct, the version doesn't change anymore, and
            // we hold the lock
            unsafe { mirror.write(id.0, to, words, key.len() as u32) };
        }
        self.end_change(versions);
        differs
    }

    /// The bytes of the fields from `begin` to `end` of the struct, without the descriptors of the arrays: theirs are
    /// those of the table
    #[inline]
    fn fields(&self, begin: usize, end: usize) -> [Range<usize>; 2] {
        let end = end.max(begin);
        let dims = self.info.dims_offset as usize;
        let dims_end = dims + self.info.arrays.len() * size_of::<Dim>();
        [begin..dims.clamp(begin, end), dims_end.clamp(begin, end)..end]
    }

    /// Logs, once per symbol and level, a key whose fields from the identity to `end` differ from the symbol's:
    /// whether they do
    #[inline(always)]
    fn check_values(&self, id: SymbolId, key: &[u8], symbol: &[u8], end: usize) -> bool {
        let fields = self.fields(self.identity_size as usize, end);
        let differs = !fields.iter().all(|range| same(&key[range.clone()], &symbol[range.clone()]));
        if differs {
            self.warn_values(id, key, symbol, fields);
        }
        differs
    }

    #[cold]
    fn warn_values(&self, id: SymbolId, key: &[u8], symbol: &[u8], fields: [Range<usize>; 2]) {
        let Some(at) = fields.into_iter().flatten().find(|&at| key[at] != symbol[at]) else { return };
        // The level of the field: the first one from the base that has the byte
        let mut levels: Vec<&RecordInfo> =
            std::iter::successors(Some(self.info), |info| info.parent).collect();
        levels.reverse();
        let depth = levels.iter().position(|level| level.size as usize > at).unwrap_or(levels.len() - 1);
        let bit = 1u8 << depth.min(7);
        if self.warned[id.0 as usize].fetch_or(bit, Ordering::Relaxed) & bit == 0 {
            warn!(
                "symbol table {}: symbol {}: a key has other values for the fields of {}, filled before: they keep \
                 the first ones",
                self.info.name,
                self.text(id),
                levels[depth].name
            );
        }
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

    /// The ID of a symbol that comes from another process, added if there is none. It may be of another version, or of
    /// another level of the hierarchy: its first `from_size` bytes are those of the table's type (all of its struct for
    /// the same type, else [`common_prefix`](RecordInfo::common_prefix)), and its first `filled` bytes are set. They
    /// fill the symbol, as a key of [`get_index`](super::SymbolTable::get_index) does, and the identity counts as set.
    /// Fields the table's version doesn't have are dropped, those `record` doesn't have or didn't set are 0 and not
    /// filled. When the `from_size` bytes hold the descriptors of the arrays ([`has_descriptors`]), the arrays of a new
    /// symbol are copied up to the capacities of the table, and [`check_received`](RecordInfo::check_received) of
    /// [`info`](Self::info) accepted `record`; a symbol that is there keeps its own. Otherwise `record` has at least
    /// `from_size` bytes.
    /// `key` is a buffer for the struct in the table's version. As `internRecord` of the C++ nodenative.
    ///
    /// [`has_descriptors`]: RecordInfo::has_descriptors
    pub fn intern_received(
        &self,
        from_size: u32,
        filled: u32,
        record: &[u8],
        key: &mut Vec<u64>,
    ) -> Result<SymbolId, TableFull> {
        self.received::<false>(from_size, filled, record, key).map(|(id, _)| id)
    }

    /// The same, but a record with other values for fields that its symbol filled fills nothing: each field of a
    /// symbol is filled once. As `internRecordIfSame` of the C++ nodenative, for the SymbolSubscriber node.
    pub fn intern_received_if_same(
        &self,
        from_size: u32,
        filled: u32,
        record: &[u8],
        key: &mut Vec<u64>,
    ) -> Result<Interned, TableFull> {
        let (id, differs) = self.received::<true>(from_size, filled, record, key)?;
        Ok(Interned { id, differs })
    }

    fn received<const IF_SAME: bool>(
        &self,
        from_size: u32,
        filled: u32,
        record: &[u8],
        key: &mut Vec<u64>,
    ) -> Result<(SymbolId, bool), TableFull> {
        let info = self.info;
        let size = info.size as usize;
        key.clear();
        key.resize(size.div_ceil(8), 0);
        let key = &mut bytemuck::cast_slice_mut::<u64, u8>(key)[..size];
        let copied = size.min(from_size as usize);
        key[..copied].copy_from_slice(&record[..copied]);
        let key = &*key;
        let hash = self.key.hash(key);
        // The fields that the record has and set: the others are not filled
        let filled = (filled as usize).max(self.identity_size as usize).min(copied);
        // The arrays come with the struct of the type that declares them, or of one derived from it
        let arrays = info.has_descriptors(from_size);
        self.intern_key::<IF_SAME>(
            &key[..filled],
            hash,
            |raw| self.key.equal(raw.bytes(), key),
            |slot, len| {
                if arrays {
                    // SAFETY: intern() gives the only access to the len bytes of the slot
                    let slot = unsafe { std::slice::from_raw_parts_mut(slot, len) };
                    copy_arrays(info, record, slot);
                }
            },
        )
    }
}

/// Whether two slices of the same length have the same bytes: by words, inline, where `==` calls `memcmp`. The fields
/// of a level are a few words.
#[inline(always)]
fn same(a: &[u8], b: &[u8]) -> bool {
    let ((a, a_rest), (b, b_rest)) = (a.as_chunks::<8>(), b.as_chunks::<8>());
    a.iter().zip(b).all(|(x, y)| u64::from_ne_bytes(*x) == u64::from_ne_bytes(*y))
        && a_rest.iter().zip(b_rest).all(|(x, y)| x == y)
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
