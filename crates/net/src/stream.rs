//! What the publishers share: the messages they take from their ring, and the frames of a stream, which go to one TCP
//! subscriber or into the datagrams of UDP

use std::ops::Range;

use nodenative_channel as channel;
use nodenative_core::latency::{LatencyRecorder, cpu_ticks};
use nodenative_core::{SymbolId, SymbolStore};
use nodenative_engine::{RingMessage, RingStart};

use crate::wire;

/// Messages taken from the ring in one step, before the sockets
const BATCH: usize = 256;

/// The reader of a publisher's ring, which numbers the messages 1, 2, 3...
pub(crate) struct Feed {
    reader: channel::Subscriber,
    /// By kind of the ring frames
    pub(crate) messages: Vec<RingMessage>,
    /// Of the last message
    pub(crate) sequence: u64,
    /// Timed frames, with `latency`: the `cpu_ticks` of the publish of each message taken in this step
    starts: Option<Vec<u64>>,
    /// A symbol, its arrays compacted
    pub(crate) symbol: Vec<u64>,
}

/// A message taken from the ring
pub(crate) struct Taken<'a> {
    /// Its name, the kind of its frame in the ring
    pub(crate) kind: u32,
    pub(crate) message: &'a RingMessage,
    pub(crate) symbol: SymbolId,
    pub(crate) record: &'a [u8],
    pub(crate) sequence: u64,
}

impl Feed {
    /// The reader of the ring, once the node starts. Fails for a name that a Name frame can't hold.
    pub(crate) fn new(start: RingStart) -> Result<Self, String> {
        let RingStart { reader, messages, timed } = start;
        if let Some(long) = messages.iter().find(|message| message.name.len() > usize::from(u16::MAX)) {
            return Err(format!("the message name {}... is longer than 64 KiB", &long.name[..64]));
        }
        let starts = timed.then(|| Vec::with_capacity(BATCH));
        Ok(Self { reader, messages, sequence: 0, starts, symbol: Vec::new() })
    }

    /// Takes the messages in the ring, at most a batch, and numbers them. Returns how many it took.
    pub(crate) fn take(&mut self, mut each: impl FnMut(Taken<'_>, &mut Vec<u64>)) -> usize {
        let Self { reader, messages, sequence, starts, symbol: buffer } = self;
        reader.poll(BATCH, |frame| {
            *sequence += 1;
            let mut bytes = frame.bytes;
            if let Some(starts) = starts {
                let (start, rest) = bytes.split_at(size_of::<u64>());
                starts.push(bytemuck::pod_read_unaligned(start)); // at most BATCH: no allocation
                bytes = rest;
            }
            let (symbol, record) = bytes.split_at(size_of::<SymbolId>());
            let symbol: SymbolId = bytemuck::pod_read_unaligned(symbol);
            let message = &messages[frame.kind as usize];
            each(Taken { kind: frame.kind, message, symbol, record, sequence: *sequence }, buffer);
        })
    }

    /// With `latency`: the messages taken since the last call are in the sockets now
    pub(crate) fn sent(&mut self, latency: Option<&LatencyRecorder>) {
        let (Some(latency), Some(starts)) = (latency, &mut self.starts) else { return };
        if starts.is_empty() {
            return;
        }
        let now = cpu_ticks();
        for &start in starts.iter() {
            latency.record(now.saturating_sub(start));
        }
        starts.clear();
    }
}

/// The frames that wait to be sent, and the names and symbols already sent: each goes before the first message with it
#[derive(Default)]
pub(crate) struct Stream {
    pub(crate) out: Vec<u8>,
    /// By kind of the ring: its Name frame was sent
    names: Vec<bool>,
    /// By symbol of the table: its Symbol frame was sent
    symbols: Vec<bool>,
    /// With announcements: the Symbol frames sent, in their order. A symbol never changes once in its table, and its
    /// frame neither.
    symbol_frames: Option<Vec<u8>>,
    /// The Symbol frames of the announcement that goes on, in `symbol_frames`
    announcing: Range<usize>,
}

impl Stream {
    /// For the names of a ring, starting with a Hello
    pub(crate) fn new(names: usize, session: u64, publisher: &str, recovery_port: u16) -> Self {
        let mut stream = Self { names: vec![false; names], ..Self::default() };
        wire::append_hello(&mut stream.out, session, publisher, recovery_port);
        stream
    }

    /// For a stream that announces itself again (UDP): it keeps the Symbol frames it sends
    pub(crate) fn with_announcements(
        names: usize,
        session: u64,
        publisher: &str,
        recovery_port: u16,
    ) -> Self {
        Self { symbol_frames: Some(Vec::new()), ..Self::new(names, session, publisher, recovery_port) }
    }

    /// Appends a message, after the Name of its name and the Symbol of its symbol the first time
    pub(crate) fn encode(&mut self, taken: &Taken<'_>, table: Option<&SymbolStore>, buffer: &mut Vec<u64>) {
        let symbol = self.symbol(table, taken.symbol, buffer);
        let kind = taken.kind as usize;
        if !self.names[kind] {
            wire::append_name(&mut self.out, taken.kind, &taken.message.name, taken.message.info);
            self.names[kind] = true;
        }
        wire::append_message(&mut self.out, taken.sequence, taken.kind, symbol, taken.record, 0);
    }

    /// Starts an announcement, for the UDP subscribers that started later, or lost frames: the Hello and the Names
    /// sent so far, now, then the Symbols sent so far, a part at each `announce_more`
    pub(crate) fn announce(
        &mut self,
        session: u64,
        publisher: &str,
        recovery_port: u16,
        messages: &[RingMessage],
    ) {
        wire::append_hello(&mut self.out, session, publisher, recovery_port);
        for (kind, message) in messages.iter().enumerate() {
            if self.names[kind] {
                wire::append_name(&mut self.out, kind as u32, &message.name, message.info);
            }
        }
        self.announcing = 0..self.symbol_frames.as_ref().map_or(0, Vec::len);
    }

    /// The announcement goes on: its Symbols are not all sent yet
    pub(crate) fn announcing(&self) -> bool {
        !self.announcing.is_empty()
    }

    /// Appends the next Symbols of the announcement: whole frames, at most `bytes`, or one larger frame. Nothing once
    /// the announcement ended.
    pub(crate) fn announce_more(&mut self, bytes: usize) {
        let Some(frames) = &self.symbol_frames else { return };
        let Range { start, end: last } = self.announcing;
        let mut end = start;
        while end < last {
            let size = wire::frame_size(&frames[end..]);
            if end > start && end + size - start > bytes {
                break;
            }
            end += size;
        }
        self.out.extend_from_slice(&frames[start..end]);
        self.announcing.start = end;
    }

    /// The symbol of a message on the wire. With a table, its Symbol frame goes first, the first time: the symbol is
    /// in the table before a message about it goes into the ring. Not one of the table: `NO_SYMBOL`.
    fn symbol(&mut self, table: Option<&SymbolStore>, symbol: SymbolId, buffer: &mut Vec<u64>) -> u64 {
        let Some(table) = table else { return symbol.0 }; // as it is; SymbolId::UNDEFINED is NO_SYMBOL
        if table.get(symbol).is_none() {
            return wire::NO_SYMBOL;
        }
        let at = symbol.0 as usize; // less than the capacity of the table, which is in memory
        if self.symbols.get(at) != Some(&true) {
            if self.symbols.len() <= at {
                self.symbols.resize(at + 1, false);
            }
            let start = self.out.len();
            append_symbol(&mut self.out, table, symbol, buffer);
            if let Some(frames) = &mut self.symbol_frames {
                frames.extend_from_slice(&self.out[start..]);
            }
            self.symbols[at] = true;
        }
        symbol.0
    }
}

/// The Symbol frame of a symbol of the table, with its arrays compacted
fn append_symbol(out: &mut Vec<u8>, table: &SymbolStore, symbol: SymbolId, buffer: &mut Vec<u64>) {
    let Some(record) = table.get(symbol) else { return }; // symbols stay in their table
    let info = table.info();
    let size = info.compact_size(record.bytes());
    buffer.resize(size.div_ceil(8), 0);
    let compact = &mut bytemuck::cast_slice_mut::<u64, u8>(buffer)[..size];
    info.compact(record.bytes(), compact);
    wire::append_symbol(out, symbol.0, info, compact);
}
