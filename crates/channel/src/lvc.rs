use std::fmt;
use std::hint::spin_loop;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::memory::{CACHE_LINE, Memory};

/// A cell: its state and its lock, then its copies
const CELL_WORDS: usize = 2;
/// A copy: its sequence and size, then the value
const COPY_WORDS: usize = 2;

/// A wrong [`LastValueCache`]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum LvcError {
    #[error("{0} copies of a value: from 1 to 4")]
    Copies(usize),
    #[error("{0} cells: from 1 to 2^32")]
    Cells(usize),
    #[error("values of {0} bytes: from 1 byte to 1 GiB")]
    ValueSize(usize),
    #[error("{cells} cells of {value_size} bytes are too large")]
    TooLarge { cells: usize, value_size: usize },
    #[error("a value of {size} bytes, cells of {value_size}")]
    LargerThanCells { size: usize, value_size: usize },
    #[error("no writer")]
    NoWriter,
}

/// What a read found
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Value {
    /// Increases with each value of the cell; 0 when it never had one
    pub version: u64,
    /// Bytes of the value
    pub size: usize,
}

/// The last value of each of a fixed number of cells, e.g. one for each symbol. Writers replace it; readers get the
/// latest, never wait for a writer, and never write: they miss the values that were replaced before they read. For
/// prices, states, settings; not for events.
///
/// ```
/// use nodenative_channel::LastValueCache;
///
/// let (prices, mut writers) = LastValueCache::new(1000, 8, 2, 1)?; // 1000 cells of 8 bytes, 2 copies, 1 writer
/// let mut feed = writers.remove(0);
/// feed.write(42, &100_i64.to_ne_bytes()); // on the thread of the feed
///
/// let mut price = [0; 8]; // on any thread
/// let value = prices.read(42, &mut price);
/// assert_eq!((value.version, i64::from_ne_bytes(price)), (1, 100));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// # How
/// Each cell has 1 to 4 copies of its value, and a state: the version of the latest value, and the copy that has it. A
/// writer writes the next copy, then switches the state to it, so readers of the latest copy are undisturbed. Each copy
/// has a sequence, twice the version of its value, odd while it is written: a reader that finds another sequence before
/// or after its copy reads again. That happens only when more than `copies - 1` values come during one read. The
/// value is copied in words, with atomic loads and stores, so a read that overlaps a write is no data race: plain moves
/// on x86, `ldar` and `stlr` on arm64.
///
/// With one writer nothing is locked; with several, the writers of a cell take its lock. Cells are cache lines apart,
/// so writing one doesn't slow the readers of another. The same design as `native::util::LastValueCache` in C++.
pub struct LastValueCache {
    memory: Memory,
    cells: usize,
    value_size: usize,
    copies: usize,
    /// Words, from a cell to the next, and from a copy to the next
    cell_stride: usize,
    copy_stride: usize,
    locking: bool,
}

impl LastValueCache {
    /// `cells` of `value_size` bytes each, with `copies` from 1 to 4, and the handles of `writers`
    pub fn new(
        cells: usize,
        value_size: usize,
        copies: usize,
        writers: usize,
    ) -> Result<(Arc<Self>, Vec<Writer>), LvcError> {
        if !(1..=4).contains(&copies) {
            return Err(LvcError::Copies(copies));
        }
        if !(1..=1 << 32).contains(&cells) {
            return Err(LvcError::Cells(cells));
        }
        if !(1..=1 << 30).contains(&value_size) {
            return Err(LvcError::ValueSize(value_size));
        }
        if writers == 0 {
            return Err(LvcError::NoWriter);
        }
        let copy_stride = COPY_WORDS + value_size.div_ceil(8);
        let cell_stride = (CELL_WORDS + copies * copy_stride).next_multiple_of(CACHE_LINE / 8);
        let too_large = LvcError::TooLarge { cells, value_size };
        let memory = cells.checked_mul(cell_stride * 8).and_then(Memory::zeroed).ok_or(too_large)?;
        let cache = Arc::new(Self {
            memory,
            cells,
            value_size,
            copies,
            cell_stride,
            copy_stride,
            locking: writers > 1,
        });
        let writers = (0..writers).map(|_| Writer { cache: cache.clone() }).collect();
        Ok((cache, writers))
    }

    pub fn cells(&self) -> usize {
        self.cells
    }

    pub fn value_size(&self) -> usize {
        self.value_size
    }

    pub fn copies(&self) -> usize {
        self.copies
    }

    /// The words of a cell: its state, its lock, then its copies. Panics for a cell that isn't there.
    #[inline(always)]
    fn cell(&self, cell: usize) -> Words {
        assert!(cell < self.cells, "cell {cell} of {}", self.cells);
        // SAFETY: inside the memory, which has `cells` times `cell_stride` words
        Words(unsafe { self.memory.ptr().cast::<AtomicU64>().add(cell * self.cell_stride) })
    }

    /// A copy of a cell: its sequence, its size, then the words of the value
    #[inline(always)]
    fn copy(&self, cell: Words, copy: u64) -> Words {
        debug_assert!(copy < self.copies as u64);
        // SAFETY: the copies of a cell are inside it. `copy` comes from a state, which only writers store, with a
        // copy below `copies`.
        Words(unsafe { cell.0.add(CELL_WORDS + copy as usize * self.copy_stride) })
    }

    /// Copies the latest value of a cell into `out`, at most its length. Panics for a cell that isn't there.
    // Always: with `#[inline]`, the ConflatedDisruptor's receive and the HTTP Lvc plugin called it, even with fat LTO
    #[inline(always)]
    pub fn read(&self, cell: usize, out: &mut [u8]) -> Value {
        // A version has 62 bits: LLVM removes the comparison with `known`
        self.read_unless(cell, out, u64::MAX)
    }

    /// [`read`](Self::read), unless the cell is still at the version `known`, the one of a value already read into
    /// `out`: then it returns `known` and the size 0 at once, without loading the value, and `out` is unchanged. A cell
    /// that didn't change costs a load of its state.
    #[inline(always)]
    pub fn read_changed(&self, cell: usize, out: &mut [u8], known: u64) -> Value {
        self.read_unless(cell, out, known)
    }

    #[inline(always)]
    fn read_unless(&self, cell: usize, out: &mut [u8], known: u64) -> Value {
        let cell = self.cell(cell);
        loop {
            let state = cell.at(0).load(Ordering::Acquire);
            if state == 0 {
                return Value { version: 0, size: 0 };
            }
            if state >> 2 == known {
                return Value { version: known, size: 0 };
            }
            let copy = self.copy(cell, state & 3);
            let sequence = copy.at(0).load(Ordering::Acquire);
            // Odd while written; newer when a writer came around to the copy since the state was read. Returning that
            // version could make the next read, which finds the older state, go back to an older version.
            if sequence != (state >> 2) * 2 {
                spin_loop();
                continue;
            }
            // At most value_size: a writer checks the sizes it stores
            let size = copy.at(1).load(Ordering::Acquire) as usize;
            let length = size.min(out.len());
            // By index: LLVM unrolls this loop and drops the bounds checks, not one over `as_chunks_mut` (6.0 ns per
            // read of 32 bytes, now 3.5)
            let full = length / 8;
            for i in 0..full {
                let word = copy.at(COPY_WORDS + i).load(Ordering::Acquire);
                out[i * 8..i * 8 + 8].copy_from_slice(&word.to_ne_bytes());
            }
            let rest = length % 8;
            if rest != 0 {
                let word = copy.at(COPY_WORDS + full).load(Ordering::Acquire).to_ne_bytes();
                out[full * 8..length].copy_from_slice(&word[..rest]);
            }
            // A word of a newer value would have come with its odd sequence (acquire): then this one differs
            if copy.at(0).load(Ordering::Relaxed) == sequence {
                return Value { version: sequence / 2, size };
            }
            spin_loop();
        }
    }

    /// The version of the latest value of a cell, 0 if none: whether it changed since the last read
    #[inline]
    pub fn version(&self, cell: usize) -> u64 {
        self.cell(cell).at(0).load(Ordering::Acquire) >> 2
    }
}

impl fmt::Debug for LastValueCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LastValueCache")
            .field("cells", &self.cells)
            .field("value_size", &self.value_size)
            .field("copies", &self.copies)
            .finish()
    }
}

/// Words of the memory of a cache, from a cell or a copy. `LastValueCache::new` sizes the cells, so that the words of a
/// cell and of its copies are inside the memory: the offsets are not checked again.
#[derive(Clone, Copy)]
struct Words(NonNull<AtomicU64>);

impl Words {
    #[inline(always)]
    fn at<'a>(self, word: usize) -> &'a AtomicU64 {
        // SAFETY: inside the memory (above), which lives as long as the cache that gave the words, and the callers
        // don't keep them longer. It is zeroed, which is a valid AtomicU64, and only accessed through atomics.
        unsafe { self.0.add(word).as_ref() }
    }
}

/// Writes the values of a [`LastValueCache`], on one thread at a time
#[repr(align(128))]
pub struct Writer {
    cache: Arc<LastValueCache>,
}

impl Writer {
    /// Replaces the value of a cell. Panics for a cell that isn't there, or a value larger than the cells.
    // Always: with `#[inline]`, the writers of the LVC nodes and of the ConflatedDisruptor called it, even with fat LTO,
    // as clang did with the C++ one at -O2 (nodenative PR 43)
    #[inline(always)]
    pub fn write(&mut self, cell: usize, value: &[u8]) {
        let cache = &*self.cache;
        assert!(
            value.len() <= cache.value_size,
            "a value of {} bytes, at most {}",
            value.len(),
            cache.value_size
        );
        let cell = cache.cell(cell);
        let lock = cell.at(1);
        if cache.locking && lock.swap(1, Ordering::Acquire) != 0 {
            lock_slow(lock);
        }
        let state = cell.at(0).load(Ordering::Relaxed);
        // Not `% copies`: a division takes longer than the rest of a small write
        let next = match (state & 3) + 1 {
            next if next == cache.copies as u64 => 0,
            next => next,
        };
        let version = (state >> 2) + 1;
        let copy = cache.copy(cell, next);
        copy.at(0).store(2 * version - 1, Ordering::Relaxed);
        copy.at(1).store(value.len() as u64, Ordering::Release);
        let (words, rest) = value.as_chunks::<8>();
        for (i, word) in words.iter().enumerate() {
            copy.at(COPY_WORDS + i).store(u64::from_ne_bytes(*word), Ordering::Release);
        }
        if !rest.is_empty() {
            let mut word = [0; 8];
            word[..rest.len()].copy_from_slice(rest);
            copy.at(COPY_WORDS + words.len()).store(u64::from_ne_bytes(word), Ordering::Release);
        }
        copy.at(0).store(2 * version, Ordering::Release);
        cell.at(0).store(version << 2 | next, Ordering::Release);
        if cache.locking {
            lock.store(0, Ordering::Release);
        }
    }

    pub fn cache(&self) -> &Arc<LastValueCache> {
        &self.cache
    }
}

/// Waits by reading: the line stays shared by the writers that wait until the holder writes it. A swap in the loop would
/// take the line from the holder each time. Pauses twice as long each round, up to 64 pauses, and yields after 16
/// rounds, as the `SpinWait` of the C++ nodenative: a thread that waits takes the lock soon after it is free.
#[cold]
#[inline(never)]
fn lock_slow(lock: &AtomicU64) {
    let (mut pauses, mut round) = (1, 0);
    loop {
        while lock.load(Ordering::Relaxed) != 0 {
            if round >= 16 {
                std::thread::yield_now();
                continue;
            }
            for _ in 0..pauses {
                spin_loop();
            }
            if pauses < 64 {
                pauses *= 2;
            }
            round += 1;
        }
        if lock.swap(1, Ordering::Acquire) == 0 {
            return;
        }
    }
}

impl fmt::Debug for Writer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Writer({:?})", self.cache)
    }
}
