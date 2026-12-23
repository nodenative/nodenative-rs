//! [`LvcCycleCache`] and [`LvcCycleTransform`]: the cells of a [`LastValueCache`] as one thread sees them during one
//! cycle of its loop. The same design as `native::util::LvcCycleCache` and `LvcCycleTransform` in C++.

use std::cell::{Cell, UnsafeCell};
use std::fmt;
use std::ptr::NonNull;
use std::slice;
use std::sync::Arc;

use bytemuck::{AnyBitPattern, Pod};

use crate::lvc::{LastValueCache, LvcError};
use crate::memory::Memory;

/// The words of an entry of an [`LvcCycleCache`] before its value
#[repr(C)]
struct Header {
    /// The last cycle that read the cell; 0: none yet, the cycles start at 1
    cycle: u64,
    /// Of the value below
    version: u64,
    /// The version before the last cycle that read the cell
    previous: u64,
    /// Of the value below
    size: u64,
}

const HEADER_WORDS: usize = size_of::<Header>() / 8;

/// The cells of a [`LastValueCache`] as one thread sees them during one cycle of its loop: one round of a busy loop,
/// one calculation. The first read of a cell in a cycle reads the cache, the next ones return the same value from this
/// thread's own memory: a calculation that reads a cell in several places sees one value, and pays for one read. That
/// first read copies the value only if its version changed since this cache last read the cell
/// ([`read_changed`](LastValueCache::read_changed)): a cell that didn't change costs a load of its state.
///
/// ```
/// use nodenative_channel::{LastValueCache, LvcCycleCache};
///
/// let (prices, mut writers) = LastValueCache::new(1000, 16, 2, 1)?; // 1000 cells of 16 bytes
/// writers[0].write(42, bytemuck::bytes_of(&[1.5_f64, 1.6]));
///
/// let mut cached = LvcCycleCache::new(prices); // on the thread of the cycles
/// let cycle = cached.begin(); // the cycle ends when it is dropped
/// let price: &[f64; 2] = cycle.get(42); // reads the cache
/// writers[0].write(42, bytemuck::bytes_of(&[2.5_f64, 2.6]));
/// assert_eq!(cycle.get::<[f64; 2]>(42), price); // the same value, not read again
/// assert!(cycle.changed(42));
/// drop(cycle);
/// assert_eq!(cached.begin().get::<[f64; 2]>(42)[0], 2.5); // the next cycle reads it
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// The cells are read when they are first asked for, at different moments: values that must agree with each other
/// belong in one cell. A cycle borrows the cache, so only one is open at a time, and nothing it returns outlives it.
/// Reads wait for a writer in the middle of a write, as [`LastValueCache::read`] does.
///
/// One thread uses it (it is not `Sync`). It holds a copy of each cell: `cells * (32 + value_size rounded up to 8)`
/// bytes. To keep less, what a function makes of each value: [`LvcCycleTransform`].
#[repr(align(128))] // what it writes at each read is not on a line that other threads read
pub struct LvcCycleCache {
    cache: Arc<LastValueCache>,
    /// The entries: a [`Header`], then the value, in `stride` words each. Zeroed: cycle 0, version 0, empty values.
    entries: Memory,
    stride: usize,
    /// Of the cache, for the cycles: they copy them, and the number of the cycle
    cells: usize,
    value_size: usize,
    cycle: u64,
    copies: Cell<u64>,
    unchanged: Cell<u64>,
}

impl LvcCycleCache {
    pub fn new(cache: Arc<LastValueCache>) -> Self {
        let stride = HEADER_WORDS + cache.value_size().div_ceil(8);
        // Smaller than the cache's own memory, which has at least the same words per cell
        let entries = Memory::zeroed(cache.cells() * stride * 8).expect("smaller than the cache");
        let (cells, value_size) = (cache.cells(), cache.value_size());
        Self {
            cache,
            entries,
            stride,
            cells,
            value_size,
            cycle: 1,
            copies: Cell::new(0),
            unchanged: Cell::new(0),
        }
    }

    /// Starts a cycle, which ends when it is dropped
    #[inline]
    pub fn begin(&mut self) -> Cycle<'_> {
        Cycle {
            entries: self.entries.ptr().cast(),
            stride: self.stride,
            cells: self.cells,
            value_size: self.value_size,
            cycle: self.cycle,
            cache: self,
        }
    }

    pub fn cells(&self) -> usize {
        self.cache.cells()
    }

    pub fn value_size(&self) -> usize {
        self.cache.value_size()
    }

    /// The first reads of a cell in a cycle that found it changed, and copied it
    pub fn copies(&self) -> u64 {
        self.copies.get()
    }

    /// The first reads of a cell in a cycle that found it unchanged
    pub fn unchanged(&self) -> u64 {
        self.unchanged.get()
    }

    /// Reads a cell into its entry, the first time a cycle reads it
    ///
    /// # Safety
    /// `entry` is the one of `cell`. The entries are this cache's only, and it is not Sync: this thread alone accesses
    /// them. What a cycle returned of an entry it read stays unchanged until the cycle ends: only the entries it didn't
    /// read yet change, as this one.
    #[inline(always)]
    unsafe fn refresh(&self, entry: *mut Header, cell: usize, cycle: u64) {
        // SAFETY: the caller's
        unsafe {
            (*entry).cycle = cycle;
            let version = (*entry).version;
            (*entry).previous = version;
            let out = slice::from_raw_parts_mut(entry.add(1).cast::<u8>(), self.value_size);
            let value = self.cache.read_changed(cell, out, version);
            if value.version != version {
                (*entry).version = value.version;
                (*entry).size = value.size as u64;
                self.copies.set(self.copies.get() + 1);
            } else {
                self.unchanged.set(self.unchanged.get() + 1);
            }
        }
    }
}

/// A cell that isn't there. Its values, not references to them: a reference to a field of a cycle would keep the
/// cycle in memory, where LLVM reads its fields again after each write of an entry.
#[cold]
#[inline(never)]
fn beyond(cell: usize, cells: usize) -> ! {
    panic!("cell {cell} of a cycle cache of {cells} cells")
}

#[cold]
#[inline(never)]
fn too_large(size: usize, value_size: usize) -> ! {
    panic!("a value of {size} bytes, cells of {value_size}")
}

impl fmt::Debug for LvcCycleCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LvcCycleCache({:?})", self.cache)
    }
}

/// A cell as a cycle saw it
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct View<'a> {
    /// The bytes published, aligned to 8; empty when the cell was never published
    pub value: &'a [u8],
    /// 0 when the cell was never published
    pub version: u64,
}

/// One cycle of an [`LvcCycleCache`], until it is dropped. A second one doesn't compile while it is open:
///
/// ```compile_fail
/// # let (prices, _writers) = nodenative_channel::LastValueCache::new(2, 8, 2, 1).unwrap();
/// let mut cached = nodenative_channel::LvcCycleCache::new(prices);
/// let cycle = cached.begin();
/// let other = cached.begin(); // a cycle while one is open
/// cycle.version(0);
/// ```
pub struct Cycle<'a> {
    // Copies of the cache's: a cycle is a variable of its caller, which LLVM keeps in registers, unlike the cache,
    // which the writes of the entries might change for all it knows
    entries: NonNull<u64>,
    stride: usize,
    cells: usize,
    value_size: usize,
    cycle: u64,
    cache: &'a mut LvcCycleCache,
}

impl Cycle<'_> {
    /// The entry of a cell, read in this cycle. Panics for a cell that isn't there.
    #[inline(always)]
    fn fresh(&self, cell: usize) -> *mut Header {
        if cell >= self.cells {
            beyond(cell, self.cells);
        }
        // SAFETY: inside the entries, which have `cells` times `stride` words
        let entry = unsafe { self.entries.add(cell * self.stride) }.as_ptr().cast::<Header>();
        // SAFETY: an entry of the cache, which only this thread accesses (`refresh`)
        if unsafe { (*entry).cycle } != self.cycle {
            // SAFETY: the entry of the cell
            unsafe { self.cache.refresh(entry, cell, self.cycle) };
        }
        entry
    }

    /// The value of a cell in this cycle, as it was published
    #[inline(always)]
    pub fn view(&self, cell: usize) -> View<'_> {
        let entry = self.fresh(cell);
        // SAFETY: the value follows the header, and has `size` bytes (at most value_size) that stay unchanged until
        // this cycle ends (`fresh`)
        unsafe {
            let size = (*entry).size as usize;
            View { value: slice::from_raw_parts(entry.add(1).cast::<u8>(), size), version: (*entry).version }
        }
    }

    /// The value of a cell in this cycle, as a `T`: zeros for a cell never published, and after a value shorter than
    /// a `T` what a longer one left. Panics when a `T` is larger than the cells, or aligned to more than 8.
    #[inline(always)]
    pub fn get<T: AnyBitPattern>(&self, cell: usize) -> &T {
        const { assert!(align_of::<T>() <= 8, "values are aligned to 8 bytes") };
        if size_of::<T>() > self.value_size {
            too_large(size_of::<T>(), self.value_size);
        }
        let entry = self.fresh(cell);
        // SAFETY: the value follows the header, aligned to 8, with value_size bytes, all initialized (the entries are
        // zeroed), which a T may hold (`AnyBitPattern`). They stay unchanged until this cycle ends (`fresh`).
        unsafe { &*entry.add(1).cast::<T>() }
    }

    /// The version of the value of this cycle, 0 when the cell was never published
    #[inline(always)]
    pub fn version(&self, cell: usize) -> u64 {
        // SAFETY: an entry of the cache (`fresh`)
        unsafe { (*self.fresh(cell)).version }
    }

    /// Whether the value of this cycle is newer than the one of the last cycle that read the cell (true at the first
    /// read of a published cell)
    #[inline(always)]
    pub fn changed(&self, cell: usize) -> bool {
        let entry = self.fresh(cell);
        // SAFETY: an entry of the cache (`fresh`)
        unsafe { (*entry).version != (*entry).previous }
    }
}

impl fmt::Debug for Cycle<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Cycle {} of {:?}", self.cycle, self.cache)
    }
}

impl Drop for Cycle<'_> {
    fn drop(&mut self) {
        self.cache.cycle += 1;
    }
}

/// An entry of an [`LvcCycleTransform`]
#[derive(Default)]
struct Entry<Out> {
    /// The last cycle that read the cell; 0: none yet, the cycles start at 1
    cycle: u64,
    /// Of the value the result was made of
    version: u64,
    /// The version before the last cycle that read the cell
    previous: u64,
    value: Out,
}

/// An [`LvcCycleCache`] that keeps, for each cell, what a function makes of its value instead of the value: a quote's
/// mid price instead of the quote, with its timestamps and status. The function runs once per new value of a cell, at
/// its first read in a cycle; an unchanged cell keeps its result, without a read of its value or a call. A cell never
/// published has the version 0 and the value `Out::default()`.
///
/// ```
/// use nodenative_channel::{LastValueCache, LvcCycleTransform};
///
/// #[derive(Clone, Copy, bytemuck::Pod, bytemuck::Zeroable)]
/// #[repr(C)]
/// struct Quote {
///     bid: f64,
///     ask: f64,
///     time: u64,
/// }
///
/// let (quotes, mut writers) = LastValueCache::new(1000, size_of::<Quote>(), 2, 1)?;
/// writers[0].write(42, bytemuck::bytes_of(&Quote { bid: 1.0, ask: 2.0, time: 7 }));
///
/// let mut mids = LvcCycleTransform::new(quotes, |_cell, quote: &Quote| (quote.bid + quote.ask) / 2.0)?;
/// let cycle = mids.begin();
/// assert_eq!(*cycle.get(42), 1.5);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// The function takes the cell and the value, and runs on this thread. A value published shorter than `In` reaches it
/// with zeros after its size. If it panics, the panic leaves `get()` and the cell keeps its last result: the next
/// `get()` calls it again. It may not read the cycle that calls it: that panics. The cache holds `cells` entries of
/// `24 + size_of::<Out>()` bytes (aligned), and one `In`.
#[repr(align(128))] // what it writes at each read is not on a line that other threads read
pub struct LvcCycleTransform<In, Out, F> {
    cache: Arc<LastValueCache>,
    entries: Box<[UnsafeCell<Entry<Out>>]>,
    transform: UnsafeCell<F>,
    /// The value read, before the function
    input: UnsafeCell<In>,
    /// While the function runs: a read of its cycle from it would change what it reads
    transforming: Cell<bool>,
    cycle: u64,
    copies: Cell<u64>,
    unchanged: Cell<u64>,
}

impl<In: Pod, Out: Default, F: FnMut(usize, &In) -> Out> LvcCycleTransform<In, Out, F> {
    /// Fails when an `In` is larger than the values of the cache
    pub fn new(cache: Arc<LastValueCache>, transform: F) -> Result<Self, LvcError> {
        if size_of::<In>() > cache.value_size() {
            return Err(LvcError::LargerThanCells { size: size_of::<In>(), value_size: cache.value_size() });
        }
        let entries = (0..cache.cells()).map(|_| UnsafeCell::default()).collect();
        Ok(Self {
            cache,
            entries,
            transform: UnsafeCell::new(transform),
            input: UnsafeCell::new(bytemuck::Zeroable::zeroed()),
            transforming: Cell::new(false),
            cycle: 1,
            copies: Cell::new(0),
            unchanged: Cell::new(0),
        })
    }

    /// Starts a cycle, which ends when it is dropped
    #[inline]
    pub fn begin(&mut self) -> TransformCycle<'_, In, Out, F> {
        TransformCycle {
            entries: NonNull::from(&*self.entries).cast(),
            cells: self.entries.len(),
            cycle: self.cycle,
            cache: self,
        }
    }

    pub fn cells(&self) -> usize {
        self.cache.cells()
    }

    /// The first reads of a cell in a cycle that found it changed, and called the function
    pub fn copies(&self) -> u64 {
        self.copies.get()
    }

    /// The first reads of a cell in a cycle that found it unchanged
    pub fn unchanged(&self) -> u64 {
        self.unchanged.get()
    }

    /// Reads a cell, and calls the function if it changed, the first time a cycle reads it
    ///
    /// # Safety
    /// `entry` is the one of `cell`. The entries, the function and the input are this cache's only, and it is not
    /// Sync: this thread alone accesses them. What a cycle returned of an entry it read stays unchanged until the cycle
    /// ends: only the entries it didn't read yet change, as this one. The function can't reach them: `transforming`
    /// refuses a read from it.
    #[inline(always)]
    unsafe fn refresh(&self, entry: *mut Entry<Out>, cell: usize, cycle: u64) {
        if self.transforming.get() {
            reentered(); // before the input is borrowed: the function reads it
        }
        // SAFETY: the caller's
        unsafe {
            let version = (*entry).version;
            let input = bytemuck::bytes_of_mut(&mut *self.input.get());
            let value = self.cache.read_changed(cell, input, version);
            if value.version != version {
                if value.size < input.len() {
                    input[value.size..].fill(0);
                }
                // The result first: if the function panics, the entry is as it was
                let result = self.transform(cell);
                (*entry).value = result;
                (*entry).previous = version;
                (*entry).version = value.version;
                self.copies.set(self.copies.get() + 1);
            } else {
                (*entry).previous = version;
                self.unchanged.set(self.unchanged.get() + 1);
            }
            (*entry).cycle = cycle;
        }
    }

    /// Calls the function with the input
    ///
    /// # Safety
    /// Nothing else borrows the function or the input: `refresh` refuses a read from the function
    #[inline(always)]
    unsafe fn transform(&self, cell: usize) -> Out {
        self.transforming.set(true);
        let _done = Done(&self.transforming);
        // SAFETY: the caller's
        unsafe { (*self.transform.get())(cell, &*self.input.get()) }
    }
}

/// Clears `transforming` after the function, also when it panics
struct Done<'a>(&'a Cell<bool>);

impl Drop for Done<'_> {
    fn drop(&mut self) {
        self.0.set(false);
    }
}

#[cold]
#[inline(never)]
fn reentered() -> ! {
    panic!("the function of an LvcCycleTransform reads its own cycle")
}

impl<In, Out, F> fmt::Debug for LvcCycleTransform<In, Out, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LvcCycleTransform({:?})", self.cache)
    }
}

/// One cycle of an [`LvcCycleTransform`], until it is dropped
pub struct TransformCycle<'a, In, Out, F> {
    // Copies of the cache's, as in a `Cycle`
    entries: NonNull<UnsafeCell<Entry<Out>>>,
    cells: usize,
    cycle: u64,
    cache: &'a mut LvcCycleTransform<In, Out, F>,
}

impl<In: Pod, Out: Default, F: FnMut(usize, &In) -> Out> TransformCycle<'_, In, Out, F> {
    /// The entry of a cell, read in this cycle. Panics for a cell that isn't there.
    #[inline(always)]
    fn fresh(&self, cell: usize) -> &Entry<Out> {
        if cell >= self.cells {
            beyond(cell, self.cells);
        }
        // SAFETY: one of the `cells` entries, which live as long as the cache that this cycle borrows
        let entry = unsafe { self.entries.add(cell).as_ref() }.get();
        // SAFETY: an entry of the cache, which only this thread accesses (`refresh`); it stays unchanged until the
        // cycle ends once read
        unsafe {
            if (*entry).cycle != self.cycle {
                self.cache.refresh(entry, cell, self.cycle);
            }
            &*entry
        }
    }

    /// What the function made of the value of this cycle
    #[inline(always)]
    pub fn get(&self, cell: usize) -> &Out {
        &self.fresh(cell).value
    }

    /// The version of the value of this cycle, 0 when the cell was never published
    #[inline(always)]
    pub fn version(&self, cell: usize) -> u64 {
        self.fresh(cell).version
    }

    /// Whether the value of this cycle is newer than the one of the last cycle that read the cell
    #[inline(always)]
    pub fn changed(&self, cell: usize) -> bool {
        let entry = self.fresh(cell);
        entry.version != entry.previous
    }
}

impl<In, Out, F> fmt::Debug for TransformCycle<'_, In, Out, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TransformCycle {} of {:?}", self.cycle, self.cache)
    }
}

impl<In, Out, F> Drop for TransformCycle<'_, In, Out, F> {
    fn drop(&mut self) {
        self.cache.cycle += 1;
    }
}
