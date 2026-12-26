//! The two ends of a `ConflatedDisruptor` on the threads: a publishing thread writes the latest message of each name
//! and symbol in a cell, and queues its key for each thread that receives the name, unless it is queued already; a
//! receiving thread takes the keys, and publishes the message of each cell that it didn't publish yet. See
//! `doc/threads.md`.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use nodenative_channel as channel;
use nodenative_core::{RawPublisher, RawRecord, RecordInfo, SymbolId};
use tracing::error;

use crate::thread::Readers;

/// The keys a receiving thread takes at once. A key is queued at most once, but a batch keeps its slots until it ends:
/// a ring of `keys + BATCH` slots never fills.
pub(crate) const BATCH: usize = 256;

/// The cells of each message name: the symbols of a table of this capacity, then one that those outside it share. At
/// most 2^30, as in C++.
pub(crate) fn cells(capacity: u64) -> Result<u64, &'static str> {
    if capacity >= 1 << 30 {
        return Err("a ConflatedDisruptor tracks at most 2^30 symbols");
    }
    Ok(capacity + 1)
}

/// The slots of the ring of keys of a thread: one for each key it may get, and a batch more. Below 2^31.
pub(crate) fn ring_slots(keys: u64) -> Result<usize, String> {
    if keys + BATCH as u64 > 1 << 31 {
        return Err(format!("{keys} keys (message names x symbols): at most 2^31 - {BATCH}"));
    }
    Ok((keys as usize + BATCH).next_power_of_two())
}

/// A key: the index of the message name in the node, and the cell
#[inline(always)]
fn key(name: u32, cell: u64) -> u64 {
    u64::from(name) << 32 | cell
}

/// A thread that receives a message name, seen from a thread that publishes it
pub(crate) struct Target {
    /// By key of the node: it is in the ring of the thread
    pub queued: Arc<[AtomicU8]>,
    /// The publisher of this thread in the ring of keys of the receiving thread
    pub ring: usize,
    /// The receiving thread, if it sleeps when it has nothing to do: a queued key wakes it
    pub reader: Readers,
}

/// A message name that a thread writes into a ConflatedDisruptor
pub(crate) struct Output {
    pub name: String,
    /// Of the name in the node
    pub index: u32,
    pub writer: channel::Writer,
    /// Cells for each name: the symbols of the table, then one for those outside it
    pub keys_per_name: u64,
    pub targets: Vec<Target>,
}

/// What a thread that publishes a name does for each message: in `subscribe_forward`
pub(crate) struct Forward {
    info: &'static RecordInfo,
    index: u32,
    keys_per_name: u64,
    targets: Vec<Target>,
    /// The writer of the cells, and the value: the symbol, then the compact record
    state: RefCell<(channel::Writer, Vec<u64>)>,
    /// The publishers of this thread in the rings of keys, by receiving thread
    rings: Rc<RefCell<Vec<channel::Publisher>>>,
}

impl Forward {
    pub(crate) fn new(
        output: Output,
        info: &'static RecordInfo,
        rings: Rc<RefCell<Vec<channel::Publisher>>>,
    ) -> Self {
        let words = output.writer.cache().value_size().div_ceil(8);
        Self {
            info,
            index: output.index,
            keys_per_name: output.keys_per_name,
            targets: output.targets,
            state: RefCell::new((output.writer, vec![0; words])),
            rings,
        }
    }

    /// Writes the message in the cell of its symbol, then queues the key for the threads that don't have it queued.
    /// The swap pairs with the one of the receiving thread: if this one finds the flag set, that thread clears it later
    /// and then reads the message just written.
    #[inline]
    pub(crate) fn write(&self, symbol: SymbolId, record: RawRecord<'_>) {
        let record = record.bytes();
        let cell = symbol.0.min(self.keys_per_name - 1);
        {
            let (writer, value) = &mut *self.state.borrow_mut();
            let value: &mut [u8] = bytemuck::cast_slice_mut(value);
            let size = size_of::<SymbolId>() + self.info.compact_size(record);
            let (head, rest) = value[..size].split_at_mut(size_of::<SymbolId>());
            head.copy_from_slice(bytemuck::bytes_of(&symbol));
            self.info.compact(record, rest);
            writer.write(cell as usize, &value[..size]);
        }
        let flag = (u64::from(self.index) * self.keys_per_name + cell) as usize;
        for target in &self.targets {
            if target.queued[flag].swap(1, Ordering::AcqRel) == 0 {
                let mut rings = self.rings.borrow_mut();
                // An error: the thread is gone, so nobody misses the key. Never full: a key is queued once at most.
                let Ok(mut claim) = rings[target.ring].claim(0, size_of::<u64>()) else { continue };
                claim[..size_of::<u64>()].copy_from_slice(&key(self.index, cell).to_ne_bytes());
                claim.commit();
                target.reader.wake();
            }
        }
    }
}

/// A message name that a thread receives from a ConflatedDisruptor
pub(crate) struct Source {
    pub cache: Arc<channel::LastValueCache>,
    /// Publishes on this thread, skipping the forwarders
    pub target: RawPublisher,
}

/// The ring of keys of a receiving thread, and the cells it reads
pub(crate) struct Input {
    keys: channel::Subscriber,
    /// By index of the message name in the node: `None` for those that this thread doesn't receive
    sources: Box<[Option<Source>]>,
    /// By key: it is in the ring
    queued: Arc<[AtomicU8]>,
    /// By key: the version of the cell published last on this thread
    delivered: Box<[u64]>,
    keys_per_name: u64,
    /// The value of a cell: its symbol, then its record
    buffer: Vec<u64>,
    pub batch: usize,
}

impl Input {
    pub(crate) fn new(
        keys: channel::Subscriber,
        sources: Box<[Option<Source>]>,
        queued: Arc<[AtomicU8]>,
        keys_per_name: u64,
    ) -> Self {
        let largest = sources.iter().flatten().map(|source| source.cache.value_size()).max().unwrap_or(0);
        let delivered = vec![0; queued.len()].into_boxed_slice();
        Self {
            keys,
            sources,
            queued,
            delivered,
            keys_per_name,
            buffer: vec![0; largest.div_ceil(8)],
            batch: BATCH,
        }
    }

    /// The slots of its ring
    pub(crate) fn slots(&self) -> usize {
        self.keys.slots()
    }

    /// Publishes the latest message of the keys that are there, up to a batch, on this thread
    #[inline]
    pub(crate) fn receive(&mut self) -> usize {
        let Self { keys, sources, queued, delivered, keys_per_name, buffer, batch } = self;
        keys.poll(*batch, |frame| {
            let key = u64::from_ne_bytes(frame.bytes[..size_of::<u64>()].try_into().expect("8 bytes"));
            let (name, cell) = ((key >> 32) as usize, key & 0xFFFF_FFFF);
            let flag = (name as u64 * *keys_per_name + cell) as usize;
            queued[flag].swap(0, Ordering::AcqRel);
            let Some(source) = &sources[name] else { return };
            let value: &mut [u8] = bytemuck::cast_slice_mut(buffer);
            let read = source.cache.read(cell as usize, value);
            // Read already: a writer queued the key again between the clear and the read of the last time
            if read.version == delivered[flag] {
                return;
            }
            delivered[flag] = read.version;
            let (symbol, record) = value[..read.size].split_at(size_of::<SymbolId>());
            // SAFETY: Forward::write() writes the symbol, then a compact record with the layout of the message name.
            // The name has one RecordInfo on all threads (Shared). The buffer is aligned to 8, and so is the record.
            let result = unsafe {
                source.target.publish(bytemuck::pod_read_unaligned(symbol), RawRecord::from(record))
            };
            if let Err(e) = result {
                error!("a message from another thread: {e}");
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The engine's tests can't reach them: a table of 2^30 symbols takes 24 GB
    #[test]
    fn limits() {
        assert_eq!(cells(0), Ok(1));
        assert_eq!(cells((1 << 30) - 1), Ok(1 << 30));
        assert_eq!(cells(1 << 30), Err("a ConflatedDisruptor tracks at most 2^30 symbols"));
        assert_eq!(ring_slots(0), Ok(256));
        assert_eq!(ring_slots(1), Ok(512));
        assert_eq!(ring_slots(256), Ok(512));
        assert_eq!(ring_slots((1 << 31) - 256), Ok(1 << 31));
        let error = "2147483393 keys (message names x symbols): at most 2^31 - 256";
        assert_eq!(ring_slots((1 << 31) - 255), Err(error.into()));
    }
}
