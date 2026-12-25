//! What the publishers share: the messages they take from their ring, and the frames of a stream, which go to one TCP
//! subscriber or into the datagrams of UDP

use std::collections::HashMap;
use std::ops::Range;

use nodenative_channel as channel;
use nodenative_core::latency::{LatencyRecorder, cpu_ticks};
use nodenative_core::{RecordInfo, SymbolId, SymbolStore};
use nodenative_engine::{RingMessage, RingStart};

use crate::wire;

/// Messages taken from the ring in one step, before the sockets
const BATCH: usize = 256;
/// Symbols from `SLOTS - 1` on have no latest value kept: their messages go as usual
const SLOTS: u64 = 1 << 24;
/// Bytes of a part of a snapshot: about 20 µs of the publisher's thread in C++, which the other subscribers wait
pub(crate) const PART: usize = 64 << 10;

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

    /// What the frames of its messages need, with the symbols of `table`
    pub(crate) fn names<'a>(&'a mut self, table: Option<&'a SymbolStore>) -> Names<'a> {
        Names { messages: &self.messages, table, buffer: &mut self.symbol }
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

/// What the Hello frames of a publisher say
#[derive(Clone, Copy, Debug)]
pub(crate) struct Hello<'a> {
    /// Random, new at each start
    pub(crate) session: u64,
    pub(crate) publisher: &'a str,
    /// UDP: the TCP port of the recovery, 0 for none
    pub(crate) recovery_port: u16,
    /// The type of the publisher's symbol table, whose levels the Hello gives
    pub(crate) table: Option<&'static RecordInfo>,
}

impl Hello<'_> {
    fn append(&self, out: &mut Vec<u8>) {
        wire::append_hello(out, self.session, self.publisher, self.recovery_port, self.table);
    }
}

/// The frames that wait to be sent, and the names and symbols already sent: each goes before the first message with it
#[derive(Default)]
pub(crate) struct Stream {
    pub(crate) out: Vec<u8>,
    /// By kind of the ring: its Name frame was sent
    names: Vec<bool>,
    /// By symbol of the table: what its Symbol frame had
    symbols: Vec<Sent>,
    /// The symbols sent partly filled, which go again once their table filled more
    partly: HashMap<u64, Partly>,
    /// With announcements: the Symbol frames sent, in their order. The frame of a symbol sent partly filled is
    /// replaced when it goes again: its size stays, as the arrays of a symbol don't change.
    symbol_frames: Option<Vec<u8>>,
    /// The Symbol frames of the announcement that goes on, in `symbol_frames`
    announcing: Range<usize>,
}

/// What a stream sent of a symbol
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Sent {
    #[default]
    Nothing,
    /// Its Symbol frame, with all of its struct filled
    Whole,
    /// Its Symbol frame, partly filled: in `partly`
    Part,
}

/// A symbol sent partly filled
#[derive(Clone, Copy, Debug)]
struct Partly {
    /// Bytes of its struct that were filled
    filled: u32,
    /// With announcements: where its frame is in `symbol_frames`
    frame: usize,
}

impl Stream {
    /// For the names of a ring, starting with a Hello
    pub(crate) fn new(names: usize, hello: Hello<'_>) -> Self {
        let mut stream = Self { names: vec![false; names], ..Self::default() };
        hello.append(&mut stream.out);
        stream
    }

    /// For a stream that announces itself again (UDP): it keeps the Symbol frames it sends
    pub(crate) fn with_announcements(names: usize, hello: Hello<'_>) -> Self {
        Self { symbol_frames: Some(Vec::new()), ..Self::new(names, hello) }
    }

    /// Appends a message, after the Name of its name and the Symbol of its symbol the first time
    pub(crate) fn encode(&mut self, taken: &Taken<'_>, table: Option<&SymbolStore>, buffer: &mut Vec<u64>) {
        self.encode_flagged(taken, table, buffer, 0);
    }

    /// The same, with these flags in its header
    fn encode_flagged(
        &mut self,
        taken: &Taken<'_>,
        table: Option<&SymbolStore>,
        buffer: &mut Vec<u64>,
        flags: u16,
    ) {
        let symbol = self.symbol(table, taken.symbol, buffer);
        let kind = taken.kind as usize;
        if !self.names[kind] {
            wire::append_name(&mut self.out, taken.kind, &taken.message.name, taken.message.info);
            self.names[kind] = true;
        }
        wire::append_message(&mut self.out, taken.sequence, taken.kind, symbol, taken.record, flags);
    }

    /// Starts an announcement, for the UDP subscribers that started later, or lost frames: the Hello and the Names
    /// sent so far, now, then the Symbols sent so far, a part at each `announce_more`. Those sent partly filled that
    /// `names.table` filled more since go as they are now.
    pub(crate) fn announce(&mut self, hello: Hello<'_>, names: &mut Names<'_>) {
        hello.append(&mut self.out);
        for (kind, message) in names.messages.iter().enumerate() {
            if self.names[kind] {
                wire::append_name(&mut self.out, kind as u32, &message.name, message.info);
            }
        }
        if let Some(table) = names.table {
            self.refresh(table, names.buffer);
        }
        self.announcing = 0..self.symbol_frames.as_ref().map_or(0, Vec::len);
    }

    /// The kept frames of the symbols sent partly filled that `table` filled more since: encoded again, in place
    fn refresh(&mut self, table: &SymbolStore, buffer: &mut Vec<u64>) {
        let Self { out, symbols, partly, symbol_frames: Some(frames), .. } = self else { return };
        partly.retain(|&symbol, sent| {
            let filled = table.filled(SymbolId(symbol)).unwrap_or(0); // symbols stay in their table
            if filled <= sent.filled {
                return true;
            }
            // Through `out`, which keeps what it had
            let start = out.len();
            append_symbol(out, table, SymbolId(symbol), filled, buffer);
            frames[sent.frame..sent.frame + out.len() - start].copy_from_slice(&out[start..]);
            out.truncate(start);
            sent.filled = filled;
            let whole = filled >= table.info().size;
            if whole {
                symbols[symbol as usize] = Sent::Whole;
            }
            !whole
        });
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

    /// The symbol of a message on the wire. With a table, its Symbol frame goes first, the first time, and again
    /// when it was sent partly filled and the table filled more: the symbol is in the table, and the fields filled,
    /// before a message about it goes into the ring. Not one of the table: `NO_SYMBOL`.
    fn symbol(&mut self, table: Option<&SymbolStore>, symbol: SymbolId, buffer: &mut Vec<u64>) -> u64 {
        let Some(table) = table else { return symbol.0 }; // as it is; SymbolId::UNDEFINED is NO_SYMBOL
        if symbol.0 >= table.len() {
            return wire::NO_SYMBOL;
        }
        if self.symbols.get(symbol.0 as usize) != Some(&Sent::Whole) {
            self.send_symbol(table, symbol, buffer);
        }
        symbol.0
    }

    /// Appends the Symbol frame of a symbol of the table that wasn't sent, or was sent partly filled and was filled
    /// more since
    #[inline(never)]
    fn send_symbol(&mut self, table: &SymbolStore, symbol: SymbolId, buffer: &mut Vec<u64>) {
        let at = symbol.0 as usize; // less than the capacity of the table, which is in memory
        if self.symbols.len() <= at {
            self.symbols.resize(at + 1, Sent::Nothing);
        }
        let partly = (self.symbols[at] == Sent::Part).then(|| self.partly[&symbol.0]);
        let filled = table.filled(symbol).unwrap_or(0); // symbols stay in their table
        if partly.is_some_and(|sent| filled <= sent.filled) {
            return;
        }
        let start = self.out.len();
        append_symbol(&mut self.out, table, symbol, filled, buffer);
        let frame = match (&mut self.symbol_frames, partly) {
            (None, _) => 0,
            (Some(frames), None) => {
                frames.extend_from_slice(&self.out[start..]);
                frames.len() - (self.out.len() - start)
            }
            (Some(frames), Some(sent)) => {
                frames[sent.frame..sent.frame + self.out.len() - start].copy_from_slice(&self.out[start..]);
                sent.frame
            }
        };
        if filled >= table.info().size {
            self.symbols[at] = Sent::Whole;
            if partly.is_some() {
                self.partly.remove(&symbol.0);
            }
        } else {
            self.symbols[at] = Sent::Part;
            self.partly.insert(symbol.0, Partly { filled, frame });
        }
    }
}

/// The Symbol frame of a symbol of the table, with its arrays compacted, and `filled`, read before its record: the
/// record may have more filled, which the frame doesn't tell
fn append_symbol(
    out: &mut Vec<u8>,
    table: &SymbolStore,
    symbol: SymbolId,
    filled: u32,
    buffer: &mut Vec<u64>,
) {
    let Some(record) = table.get(symbol) else { return }; // symbols stay in their table
    let info = table.info();
    let size = info.compact_size(record.bytes());
    buffer.resize(size.div_ceil(8), 0);
    let compact = &mut bytemuck::cast_slice_mut::<u64, u8>(buffer)[..size];
    info.compact(record.bytes(), compact);
    wire::append_symbol(out, symbol.0, info, compact, filled);
}

/// A name and a symbol, whose latest message is kept: the kind of the name, and the slot of the symbol, 0 without
/// symbol, else the symbol + 1
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Key {
    pub(crate) kind: u32,
    pub(crate) slot: u32,
}

impl Key {
    /// None for a symbol from `SLOTS - 1` on: its messages aren't kept
    pub(crate) fn of(kind: u32, symbol: SymbolId) -> Option<Self> {
        if symbol == SymbolId::UNDEFINED {
            return Some(Self { kind, slot: 0 });
        }
        (symbol.0 < SLOTS - 1).then(|| Self { kind, slot: symbol.0 as u32 + 1 })
    }

    fn symbol(self) -> SymbolId {
        match self.slot {
            0 => SymbolId::UNDEFINED,
            slot => SymbolId(u64::from(slot) - 1),
        }
    }
}

/// The latest message of each name and symbol, for the subscribers that fall behind (TCP `conflate`) or ask for them
/// (`snapshot`). One copy of each, on the publisher's thread.
pub(crate) struct Latest {
    /// By kind, then slot
    values: Vec<Vec<Value>>,
}

/// A latest message
#[derive(Default)]
struct Value {
    record: Vec<u8>,
    /// Its sequence; 0: none yet
    sequence: u64,
}

impl Latest {
    /// For the names of a ring
    pub(crate) fn new(names: usize) -> Self {
        Self { values: (0..names).map(|_| Vec::new()).collect() }
    }

    /// Keeps a message, the latest of its name and symbol. Returns its key; none for a symbol that isn't kept. Allocates
    /// only for a new key, or a larger record.
    pub(crate) fn store(&mut self, taken: &Taken<'_>) -> Option<Key> {
        let key = Key::of(taken.kind, taken.symbol)?;
        let slots = &mut self.values[taken.kind as usize];
        let slot = key.slot as usize;
        if slots.len() <= slot {
            slots.resize_with((slot + 1).max(slots.len() * 2), Value::default);
        }
        let value = &mut slots[slot];
        value.record.clear();
        value.record.extend_from_slice(taken.record);
        value.sequence = taken.sequence;
        Some(key)
    }

    /// Appends the latest message of each key, with the flag [`CONFLATED`](wire::CONFLATED) and the sequence it had,
    /// then a Heartbeat with the flag and `last_sequence`: the subscriber has the latest values up to it. Returns how
    /// many messages it appended.
    pub(crate) fn encode(
        &self,
        stream: &mut Stream,
        keys: impl Iterator<Item = Key>,
        names: &mut Names<'_>,
        last_sequence: u64,
    ) -> usize {
        let mut count = 0;
        for key in keys {
            if let Some(value) = self.values[key.kind as usize].get(key.slot as usize) {
                count += usize::from(value.encode(stream, key, names));
            }
        }
        wire::append_heartbeat(&mut stream.out, last_sequence, wire::CONFLATED);
        count
    }

    /// Appends the next part of a snapshot: the latest values of the next keys, until the stream grew by `part` bytes
    /// or more. After the last one, a Heartbeat with the flag [`CONFLATED`](wire::CONFLATED) and the sequence of the
    /// start of the snapshot: a message lost after it is a gap after it. Returns whether the snapshot ended.
    pub(crate) fn encode_part(
        &self,
        stream: &mut Stream,
        snapshot: &mut Snapshot,
        part: usize,
        names: &mut Names<'_>,
    ) -> bool {
        let start = stream.out.len();
        while let Some(slots) = self.values.get(snapshot.kind) {
            while let Some(value) = slots.get(snapshot.slot) {
                if stream.out.len() - start >= part {
                    snapshot.bytes += stream.out.len() - start;
                    return false;
                }
                let key = Key { kind: snapshot.kind as u32, slot: snapshot.slot as u32 };
                snapshot.values += usize::from(value.encode(stream, key, names));
                snapshot.slot += 1;
            }
            snapshot.kind += 1;
            snapshot.slot = 0;
        }
        wire::append_heartbeat(&mut stream.out, snapshot.up_to, wire::CONFLATED);
        snapshot.bytes += stream.out.len() - start;
        true
    }
}

impl Value {
    /// Appends it, with the flag [`CONFLATED`](wire::CONFLATED) and the sequence it had. Returns whether there was one.
    fn encode(&self, stream: &mut Stream, key: Key, names: &mut Names<'_>) -> bool {
        if self.sequence == 0 {
            return false;
        }
        let taken = Taken {
            kind: key.kind,
            message: &names.messages[key.kind as usize],
            symbol: key.symbol(),
            record: &self.record,
            sequence: self.sequence,
        };
        stream.encode_flagged(&taken, names.table, names.buffer, wire::CONFLATED);
        true
    }
}

/// What the frames of a message need besides it: the names of the ring, the table of the symbols, and a buffer for a
/// symbol's record
pub(crate) struct Names<'a> {
    pub(crate) messages: &'a [RingMessage],
    pub(crate) table: Option<&'a SymbolStore>,
    pub(crate) buffer: &'a mut Vec<u64>,
}

/// A snapshot that goes on: the latest value of every name and symbol, sent in parts
#[derive(Debug)]
pub(crate) struct Snapshot {
    /// The next key
    kind: usize,
    slot: usize,
    /// The sequence when it started: its values are at least that recent
    pub(crate) up_to: u64,
    /// Bytes, and latest values, appended so far
    pub(crate) bytes: usize,
    pub(crate) values: usize,
}

impl Snapshot {
    /// A snapshot from the first key, of the values up to the message `sequence`
    pub(crate) fn new(sequence: u64) -> Self {
        Self { kind: 0, slot: 0, up_to: sequence, bytes: 0, values: 0 }
    }
}

/// The keys that changed while a subscriber conflates, each once
#[derive(Default)]
pub(crate) struct Changes {
    keys: Vec<Key>,
    /// By kind, then slot: in `keys`
    marked: Vec<Vec<bool>>,
}

impl Changes {
    /// Notes that the latest message of this key changed
    pub(crate) fn mark(&mut self, key: Key) {
        let kind = key.kind as usize;
        if self.marked.len() <= kind {
            self.marked.resize_with(kind + 1, Vec::new);
        }
        let marked = &mut self.marked[kind];
        let slot = key.slot as usize;
        if marked.len() <= slot {
            marked.resize((slot + 1).max(marked.len() * 2), false);
        }
        if !marked[slot] {
            marked[slot] = true;
            self.keys.push(key);
        }
    }

    /// The keys marked, in their order, each forgotten as it goes: the next ones are only those marked after. Keeps
    /// the memory.
    pub(crate) fn drain(&mut self) -> impl Iterator<Item = Key> + '_ {
        let Self { keys, marked } = self;
        keys.drain(..).inspect(|key| marked[key.kind as usize][key.slot as usize] = false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_of_symbols() {
        assert_eq!(Key::of(2, SymbolId::UNDEFINED), Some(Key { kind: 2, slot: 0 }));
        assert_eq!(Key::of(2, SymbolId(0)), Some(Key { kind: 2, slot: 1 }));
        let last = Key::of(2, SymbolId(SLOTS - 2)).unwrap();
        assert_eq!(last, Key { kind: 2, slot: (SLOTS - 1) as u32 });
        assert_eq!(Key::of(2, SymbolId(SLOTS - 1)), None, "beyond the slots: not kept");
        for symbol in [SymbolId::UNDEFINED, SymbolId(0), SymbolId(SLOTS - 2)] {
            assert_eq!(Key::of(2, symbol).unwrap().symbol(), symbol);
        }
    }

    /// A key marked twice is noted once; once drained, a key is noted again, and only the keys marked since
    #[test]
    fn changes_once_each() {
        let (a, b, c) = (Key { kind: 0, slot: 3 }, Key { kind: 1, slot: 0 }, Key { kind: 0, slot: 40 });
        let mut changes = Changes::default();
        for key in [a, b, a, c, b] {
            changes.mark(key);
        }
        assert_eq!(changes.drain().collect::<Vec<_>>(), [a, b, c]);
        assert_eq!(changes.drain().count(), 0);
        changes.mark(c);
        changes.mark(c);
        assert_eq!(changes.drain().collect::<Vec<_>>(), [c]);
    }
}
