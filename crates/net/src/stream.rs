//! What the publishers share: the messages they take from their ring, and the frames of a stream, which go to one TCP
//! subscriber or into the datagrams of UDP

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use nodenative_channel as channel;
use nodenative_config::{self as config, ConfigError};
use nodenative_core::latency::{LatencyRecorder, cpu_ticks};
use nodenative_core::{RecordInfo, SymbolId, SymbolIdPlace, SymbolStore};
use nodenative_engine::{Node, NodeContext, RingMessage, RingStart};

use crate::tables::{RefTable, RefTables};
use crate::wire::{self, NameRef, NameRefsOut, NameTable};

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
    /// With `symbols`
    tables: Option<Tables>,
    /// A symbol, its arrays compacted
    symbol: Vec<u64>,
}

/// For the benches: the stream of a TcpPublisher's `time_encode`, which keeps what it sent from one call to the next
#[doc(hidden)]
#[derive(Default)]
pub struct BenchStream {
    pub(crate) stream: Option<Stream>,
    pub(crate) sequence: u64,
}

impl BenchStream {
    /// The frames of the last call
    pub fn frames(&self) -> &[u8] {
        self.stream.as_ref().map_or(&[], |stream| &stream.out)
    }
}

impl std::fmt::Debug for BenchStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BenchStream").field("sequence", &self.sequence).finish_non_exhaustive()
    }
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
    /// The reader of the ring, once the node starts, with the `tables` of a publisher with `symbols`, to which it adds
    /// those that the `SymbolIdOf` fields of the messages name. Fails for a name that a Name frame can't hold, or such
    /// a field whose table the engine doesn't have.
    pub(crate) fn new(start: RingStart, tables: Option<Tables>) -> Result<Self, String> {
        let RingStart { reader, messages, timed } = start;
        if let Some(long) = messages.iter().find(|message| message.name.len() > usize::from(u16::MAX)) {
            return Err(format!("the message name {}... is longer than 64 KiB", &long.name[..64]));
        }
        let tables = tables.map(|mut tables| tables.add_messages(&messages).map(|()| tables)).transpose()?;
        let starts = timed.then(|| Vec::with_capacity(BATCH));
        Ok(Self { reader, messages, sequence: 0, starts, tables, symbol: Vec::new() })
    }

    /// Takes the messages in the ring, at most a batch, and numbers them. Returns how many it took.
    pub(crate) fn take(&mut self, mut each: impl FnMut(Taken<'_>, &mut Names<'_>)) -> usize {
        let Self { reader, messages, sequence, starts, tables, symbol: buffer } = self;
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
            let mut names = Names { messages, tables: tables.as_ref(), buffer };
            each(Taken { kind: frame.kind, message, symbol, record, sequence: *sequence }, &mut names);
        })
    }

    /// What the frames of its messages need
    pub(crate) fn names(&mut self) -> Names<'_> {
        Names { messages: &self.messages, tables: self.tables.as_ref(), buffer: &mut self.symbol }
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

/// The symbol tables of a publisher with `symbols`, and the `SymbolIdOf` fields of its messages: the table that each
/// names, and what the Name frames say of them. See `doc/network.md`.
pub(crate) struct Tables {
    tables: RefTables,
    /// By kind of the ring, from the start
    messages: Vec<MessageRefs>,
}

/// The `SymbolIdOf` fields of a message name
#[derive(Default)]
struct MessageRefs {
    places: Vec<SymbolIdPlace>,
    /// By place: the index of its table
    tables: Vec<u32>,
    /// What its Name frame says: no table if neither the message nor the symbols have `SymbolIdOf` fields
    out: NameRefsOut,
}

impl Tables {
    /// With `symbols` in the params: its table, and those that the `SymbolIdOf` fields of its symbols name
    pub(crate) fn of_params<N: Node>(
        ctx: &NodeContext<'_, N>,
        params: &config::Value,
    ) -> Result<Option<Self>, ConfigError> {
        let tables = RefTables::of_params(ctx, params, "go to")?;
        Ok(tables.map(|tables| Self { tables, messages: Vec::new() }))
    }

    /// The table of the messages' symbols
    pub(crate) fn main(&self) -> &Arc<SymbolStore> {
        self.tables.main()
    }

    fn table(&self, index: u32) -> &RefTable {
        &self.tables.tables[index as usize]
    }

    /// The `SymbolIdOf` fields of the names of a ring, and the tables they name
    fn add_messages(&mut self, messages: &[RingMessage]) -> Result<(), String> {
        for message in messages {
            let refs = self.message_refs(message)?;
            self.messages.push(refs);
        }
        Ok(())
    }

    fn message_refs(&mut self, message: &RingMessage) -> Result<MessageRefs, String> {
        let (places, tables) = self.tables.places_of(message.info, &format!("message {}", message.name))?;
        if places.is_empty() && self.table(0).places.is_empty() {
            return Ok(MessageRefs::default());
        }
        // The tables of its Name frame: those its fields name, the one of the messages' symbols if they have fields,
        // then those that the fields of their symbols name
        let mut named: Vec<u32> = Vec::new();
        let index_of = |named: &mut Vec<u32>, table: u32| match named.iter().position(|&t| t == table) {
            Some(at) => at as u32,
            None => {
                named.push(table);
                named.len() as u32 - 1
            }
        };
        let name_ref = |place: &SymbolIdPlace, table| NameRef {
            offset: place.offset,
            count: place.count,
            dim: place.array.map_or(-1, |k| k as i32),
            table,
        };
        let mut out = NameRefsOut::default();
        for (place, &table) in places.iter().zip(&tables) {
            out.refs.push(name_ref(place, index_of(&mut named, table)));
        }
        if !self.table(0).places.is_empty() {
            index_of(&mut named, 0);
        }
        let mut i = 0;
        while let Some(&index) = named.get(i) {
            // named grows
            let table = self.table(index);
            let info = table.store.info();
            let levels = info.symbol_levels();
            out.tables.push(NameTable {
                frames: if index == 0 { info.id.0 } else { wire::ref_frames_type(info.id) },
                first_level: out.levels.len() as u32,
                level_count: levels.len() as u16,
                identity: info.identity_level() as u16,
                first_ref: out.table_refs.len() as u32,
                ref_count: table.places.len() as u32,
            });
            out.levels.extend(levels);
            for (place, &refs) in table.places.iter().zip(&table.refs) {
                out.table_refs.push(name_ref(place, index_of(&mut named, refs)));
            }
            i += 1;
        }
        Ok(MessageRefs { places, tables, out })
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

/// The frames that wait to be sent, and the names and symbols already sent: each goes before the first message with it,
/// and a symbol after those that its `SymbolIdOf` fields name
#[derive(Default)]
pub(crate) struct Stream {
    pub(crate) out: Vec<u8>,
    /// By kind of the ring: its Name frame was sent
    names: Vec<bool>,
    /// What it sent of the table of the messages' symbols
    symbols: TableSent,
    /// Of the other tables, by their index in `Tables` - 1, up to the last one it sent a symbol of
    refs: Vec<TableSent>,
    /// The symbols to send, after those they name (`send_symbol`)
    pending: Vec<Pending>,
    /// With announcements: the Symbol frames sent, in their order. The frame of a symbol sent partly filled is
    /// replaced when it goes again: its size stays, as the arrays of a symbol don't change. In a table whose symbols
    /// have `SymbolIdOf` fields, a new frame goes at the end instead, after those of the symbols it names now.
    symbol_frames: Option<Vec<u8>>,
    /// The Symbol frames of the announcement that goes on, in `symbol_frames`
    announcing: Range<usize>,
}

/// What a stream sent of a table
#[derive(Default)]
struct TableSent {
    /// By symbol: what its Symbol frame had
    states: Vec<Sent>,
    /// The symbols sent partly filled, which go again once their table filled more
    partly: HashMap<u64, Partly>,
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
    /// In `pending`: its frame goes after those of the symbols it names, and a symbol that names it back doesn't wait
    /// for it
    Sending,
}

/// A symbol to send
#[derive(Clone, Copy, Debug)]
struct Pending {
    table: u32,
    symbol: SymbolId,
    /// Bytes of its struct filled, read once: the fields up to there don't change anymore
    filled: u32,
    /// What the stream had of it
    was: Sent,
    /// The symbols it names are pending
    walked: bool,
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

    /// Appends a message, after the Name of its name, the Symbol of its symbol and those of the symbols its
    /// `SymbolIdOf` fields name the first time
    #[inline]
    pub(crate) fn encode(&mut self, taken: &Taken<'_>, names: &mut Names<'_>) {
        self.encode_flagged(taken, names.tables, names.buffer, 0);
    }

    /// The same, with these flags in its header
    #[inline]
    fn encode_flagged(
        &mut self,
        taken: &Taken<'_>,
        tables: Option<&Tables>,
        buffer: &mut Vec<u64>,
        flags: u16,
    ) {
        let kind = taken.kind as usize;
        if !self.names[kind] {
            // First: it tells the tables that the fields of the symbols name
            append_name(&mut self.out, taken.kind, taken.message, tables);
            self.names[kind] = true;
        }
        let symbol = self.symbol(tables, taken.symbol, buffer);
        if let Some(tables) = tables
            && let Some(refs) = tables.messages.get(kind)
            && !refs.places.is_empty()
        {
            self.send_refs(tables, refs, taken, buffer);
        }
        wire::append_message(&mut self.out, taken.sequence, taken.kind, symbol, taken.record, flags);
    }

    /// Starts an announcement, for the UDP subscribers that started later, or lost frames: the Hello and the Names
    /// sent so far, now, then the Symbols sent so far, a part at each `announce_more`. Those sent partly filled that
    /// their table filled more since go as they are now.
    pub(crate) fn announce(&mut self, hello: Hello<'_>, names: &mut Names<'_>) {
        hello.append(&mut self.out);
        for (kind, message) in names.messages.iter().enumerate() {
            if self.names[kind] {
                append_name(&mut self.out, kind as u32, message, names.tables);
            }
        }
        if let Some(tables) = names.tables {
            self.refresh(tables, names.buffer);
        }
        self.announcing = 0..self.symbol_frames.as_ref().map_or(0, Vec::len);
    }

    /// The symbols sent partly filled that their table filled more since: their frames go again, and those of the
    /// symbols they name now
    fn refresh(&mut self, tables: &Tables, buffer: &mut Vec<u64>) {
        let mut grown = Vec::new();
        for (index, table) in (0..).zip(&tables.tables.tables) {
            // The stream sent no symbol of a table that `refs` doesn't have yet
            let sent = if index == 0 { Some(&self.symbols) } else { self.refs.get(index as usize - 1) };
            let Some(sent) = sent else { break };
            for (&symbol, partly) in &sent.partly {
                // Symbols stay in their table
                if table.store.filled(SymbolId(symbol)).unwrap_or(0) > partly.filled {
                    grown.push((index, SymbolId(symbol)));
                }
            }
        }
        grown.sort_unstable_by_key(|&(table, symbol)| (table, symbol.0)); // not in the order of a HashMap
        for (table, symbol) in grown {
            self.send_symbol(tables, table, symbol, buffer);
        }
    }

    /// The symbols that the `SymbolIdOf` fields of a message name, that the stream lacks: their frames go first. One
    /// that its table doesn't have goes as it is, and the subscriber drops the message.
    #[inline(never)]
    fn send_refs(&mut self, tables: &Tables, refs: &MessageRefs, taken: &Taken<'_>, buffer: &mut Vec<u64>) {
        let info = taken.message.info;
        info.symbol_ids(&refs.places, taken.record, info.size, |place, symbol| {
            let table = refs.tables[place];
            if symbol.0 >= tables.table(table).store.capacity() {
                return; // SymbolId::UNDEFINED, or one the subscriber drops the message of
            }
            // Read only: the stream has what it sent of a table once it sends one of its symbols (send_symbol)
            let sent = if table == 0 { Some(&self.symbols) } else { self.refs.get(table as usize - 1) };
            if sent.and_then(|sent| sent.states.get(symbol.0 as usize)) != Some(&Sent::Whole) {
                self.send_symbol(tables, table, symbol, buffer);
            }
        });
    }

    /// What it sent of a table
    fn sent(&mut self, table: u32) -> &mut TableSent {
        if table == 0 {
            return &mut self.symbols;
        }
        let at = table as usize - 1;
        if self.refs.len() <= at {
            self.refs.resize_with(at + 1, TableSent::default);
        }
        &mut self.refs[at]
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
    #[inline(always)]
    fn symbol(&mut self, tables: Option<&Tables>, symbol: SymbolId, buffer: &mut Vec<u64>) -> u64 {
        let Some(tables) = tables else { return symbol.0 }; // as it is; SymbolId::UNDEFINED is NO_SYMBOL
        if symbol.0 >= tables.main().len() {
            return wire::NO_SYMBOL;
        }
        if self.symbols.states.get(symbol.0 as usize) != Some(&Sent::Whole) {
            self.send_symbol(tables, 0, symbol, buffer);
        }
        symbol.0
    }

    /// Appends the Symbol frame of a symbol of a table if the stream lacks it, or has less of it filled, after those
    /// of the symbols its `SymbolIdOf` fields name that the stream lacks. Depth first, without recursion: a chain of
    /// them may be long. In a cycle, the symbol sent first names none: it can't wait for the other.
    #[inline(never)]
    fn send_symbol(&mut self, tables: &Tables, table: u32, symbol: SymbolId, buffer: &mut Vec<u64>) {
        self.pending.clear();
        self.push(tables, table, symbol);
        while let Some(top) = self.pending.last_mut() {
            if !top.walked {
                top.walked = true;
                let item = *top; // push() may move it
                let named = tables.table(item.table);
                if !named.places.is_empty() {
                    let Some(record) = named.store.get(item.symbol) else { continue }; // symbols stay in their table
                    let info = named.store.info();
                    info.symbol_ids(&named.places, record.bytes(), item.filled, |place, id| {
                        let table = named.refs[place];
                        if id.0 < tables.table(table).store.capacity() {
                            self.push(tables, table, id); // not SymbolId::UNDEFINED
                        }
                    });
                    continue;
                }
            }
            let item = self.pending.pop().expect("the loop has one");
            self.encode_symbol(tables.table(item.table), item, buffer);
        }
    }

    /// A symbol goes into `pending` if the stream lacks it, or has less of it filled than its table now
    fn push(&mut self, tables: &Tables, table: u32, symbol: SymbolId) {
        let store = &tables.table(table).store;
        let sent = self.sent(table);
        let at = symbol.0 as usize; // less than the capacity of the table, which is in memory
        if sent.states.len() <= at {
            sent.states.resize(at + 1, Sent::Nothing);
        }
        let was = sent.states[at];
        let filled = match was {
            Sent::Whole | Sent::Sending => return, // a symbol pending, or one that names it back
            Sent::Nothing if symbol.0 >= store.len() => return, // not in the table: the subscriber has none for it
            Sent::Nothing => store.filled(symbol).unwrap_or(0),
            Sent::Part => {
                let filled = store.filled(symbol).unwrap_or(0); // symbols stay in their table
                if filled <= sent.partly[&symbol.0].filled {
                    return;
                }
                filled
            }
        };
        sent.states[at] = Sent::Sending;
        self.pending.push(Pending { table, symbol, filled, was, walked: false });
    }

    /// Appends the Symbol frame of a pending symbol, and keeps it for the announcements
    fn encode_symbol(&mut self, table: &RefTable, item: Pending, buffer: &mut Vec<u64>) {
        let start = self.out.len();
        append_symbol(&mut self.out, &table.store, item.table != 0, item.symbol, item.filled, buffer);
        let size = self.out.len() - start;
        let Self { out, symbols, refs, symbol_frames, .. } = self;
        let sent = if item.table == 0 { symbols } else { &mut refs[item.table as usize - 1] };
        // A symbol that names others now goes after them
        let replace =
            (item.was == Sent::Part && table.places.is_empty()).then(|| sent.partly[&item.symbol.0].frame);
        let frame = match (symbol_frames, replace) {
            (None, _) => 0,
            (Some(frames), None) => {
                frames.extend_from_slice(&out[start..]);
                frames.len() - size
            }
            (Some(frames), Some(at)) => {
                frames[at..at + size].copy_from_slice(&out[start..]);
                at
            }
        };
        let at = item.symbol.0 as usize;
        if item.filled >= table.store.info().size {
            sent.states[at] = Sent::Whole;
            sent.partly.remove(&item.symbol.0);
        } else {
            sent.states[at] = Sent::Part;
            sent.partly.insert(item.symbol.0, Partly { filled: item.filled, frame });
        }
    }
}

/// The Name frame of a name of the ring, with the tables of the `SymbolIdOf` fields
fn append_name(out: &mut Vec<u8>, kind: u32, message: &RingMessage, tables: Option<&Tables>) {
    match tables.and_then(|tables| tables.messages.get(kind as usize)) {
        Some(refs) => wire::append_name_refs(out, kind, &message.name, message.info, &refs.out),
        None => wire::append_name(out, kind, &message.name, message.info),
    }
}

/// The Symbol frame of a symbol of a table, with its arrays compacted, and `filled`, read before its record: the
/// record may have more filled, which the frame doesn't tell. `named`: of a table that only `SymbolIdOf` fields name.
fn append_symbol(
    out: &mut Vec<u8>,
    table: &SymbolStore,
    named: bool,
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
    if named {
        wire::append_ref_symbol(out, symbol.0, info, compact, filled);
    } else {
        wire::append_symbol(out, symbol.0, info, compact, filled);
    }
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
        stream.encode_flagged(&taken, names.tables, names.buffer, wire::CONFLATED);
        true
    }
}

/// What the frames of a message need besides it: the names of the ring, the tables of the symbols, and a buffer for a
/// symbol's record
pub(crate) struct Names<'a> {
    pub(crate) messages: &'a [RingMessage],
    pub(crate) tables: Option<&'a Tables>,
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
