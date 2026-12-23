//! [`LvcLocal`]: the latest value of each cell, for the one thread that sets and reads them. The same design as
//! `native::util::LvcLocal` in C++.

use std::fmt;
use std::marker::PhantomData;
use std::ptr::NonNull;

use crate::lvc::LvcError;
use crate::memory::{CACHE_LINE, Memory};

/// A cell of an [`LvcLocal`]: its version, then its value
#[repr(C)]
struct Entry<T> {
    version: u64,
    value: T,
}

/// The latest value of each of a fixed number of cells, kept by the thread that reads them: a plain table, without
/// atomics or copies between threads. The thread feeds it from what reaches it, for example the frames of a
/// [`Disruptor`](crate::Disruptor) it drains at the start of each cycle of its loop; its calculation then reads its
/// own memory only.
///
/// ```
/// use nodenative_channel::{Disruptor, LvcLocal};
///
/// let (_ring, mut publishers, mut subscribers) =
///     Disruptor::builder(1024, 16).publisher("feed").subscriber("strategy").build()?;
/// let mut claim = publishers[0].claim(42, 16)?; // a quote of the symbol 42: bid, ask
/// claim.copy_from_slice(bytemuck::bytes_of(&[1.5_f64, 1.7]));
/// claim.commit();
///
/// let mut mids = LvcLocal::<f64>::new(1000)?; // on the thread of the strategy
/// subscribers[0].poll(1024, |frame| {
///     let [bid, ask]: [f64; 2] = bytemuck::pod_read_unaligned(frame.bytes);
///     mids.set(frame.kind as usize, (bid + ask) / 2.0);
/// });
/// assert_eq!(*mids.get(42), 1.6);
/// assert_eq!(mids.version(42), 1); // the number of set()
/// assert_eq!(mids.version(7), 0); // never set: T::default()
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// It is the push side of a choice: a thread that drains a ring into it handles every value that arrived, then reads
/// local memory, and the ring's publisher waits when the ring is full. An [`LvcCycleCache`](crate::LvcCycleCache) over
/// a [`LastValueCache`](crate::LastValueCache) pulls instead: each cycle loads the state of each cell it reads, and the
/// writer never waits. `doc/lvc.md` says which is faster when.
///
/// The cells start on a cache line, and no other data shares their lines: `cells * size_of::<(u64, T)>()` bytes,
/// rounded up to a cache line. A cell beyond the table panics.
pub struct LvcLocal<T> {
    entries: NonNull<Entry<T>>,
    cells: usize,
    /// Owns the entries
    _memory: Memory,
    _values: PhantomData<T>,
}

// SAFETY: the table owns its values, as a `Vec<T>` does: it moves to another thread with them
unsafe impl<T: Send> Send for LvcLocal<T> {}
// SAFETY: `&LvcLocal` only reads, as `&Vec<T>` does
unsafe impl<T: Sync> Sync for LvcLocal<T> {}

impl<T: Copy + Default> LvcLocal<T> {
    /// A table of `cells` cells (from 1 to 2^32, as a [`LastValueCache`](crate::LastValueCache)), each
    /// `T::default()` at version 0
    pub fn new(cells: usize) -> Result<Self, LvcError> {
        const { assert!(align_of::<Entry<T>>() <= CACHE_LINE, "values aligned to more than a cache line") };
        if !(1..=1 << 32).contains(&cells) {
            return Err(LvcError::Cells(cells));
        }
        let too_large = LvcError::TooLarge { cells, value_size: size_of::<T>() };
        let memory = cells.checked_mul(size_of::<Entry<T>>()).and_then(Memory::zeroed).ok_or(too_large)?;
        let entries = memory.ptr().cast::<Entry<T>>();
        // SAFETY: the memory has `cells` entries, aligned to a cache line (asserted above), which nobody has yet
        unsafe { fill(entries, cells) };
        Ok(Self { entries, cells, _memory: memory, _values: PhantomData })
    }
}

/// Writes `T::default()` at version 0 into each entry. Apart from `new()`, whose frame then holds no `T`: a `T` too
/// large for the stack gets its error from `new()`.
///
/// # Safety
///
/// `entries` points to memory for `cells` entries, which nobody else accesses.
#[inline(never)]
unsafe fn fill<T: Copy + Default>(entries: NonNull<Entry<T>>, cells: usize) {
    for cell in 0..cells {
        // SAFETY: below `cells`, as the caller says
        unsafe { entries.add(cell).write(Entry { version: 0, value: T::default() }) };
    }
}

impl<T> LvcLocal<T> {
    #[inline(always)]
    pub fn cells(&self) -> usize {
        self.cells
    }

    /// The entry of a cell, or a panic
    #[inline(always)]
    fn entry(&self, cell: usize) -> NonNull<Entry<T>> {
        if cell >= self.cells {
            beyond(cell, self.cells);
        }
        // SAFETY: below `cells`, so in the memory, and initialized by `new()`
        unsafe { self.entries.add(cell) }
    }

    /// Replaces the value of a cell, and increments its version
    #[inline(always)]
    pub fn set(&mut self, cell: usize, value: T) {
        let mut entry = self.entry(cell);
        // SAFETY: `&mut self`: nobody else reads or writes the table
        let entry = unsafe { entry.as_mut() };
        entry.value = value;
        entry.version += 1;
    }

    /// The value of a cell: `T::default()` when it was never set
    #[inline(always)]
    pub fn get(&self, cell: usize) -> &T {
        // SAFETY: `&self`: nobody writes the table while the value is borrowed
        unsafe { &self.entry(cell).as_ref().value }
    }

    /// The number of [`set`](Self::set) of a cell: compare it with one kept to know if the cell changed
    #[inline(always)]
    pub fn version(&self, cell: usize) -> u64 {
        // SAFETY: as in get()
        unsafe { self.entry(cell).as_ref().version }
    }
}

#[cold]
#[inline(never)]
fn beyond(cell: usize, cells: usize) -> ! {
    panic!("cell {cell} of an LvcLocal of {cells} cells")
}

impl<T> fmt::Debug for LvcLocal<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LvcLocal").field("cells", &self.cells).finish_non_exhaustive()
    }
}
