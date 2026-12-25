//! What the subscribers share: the names they publish, and the frames of a publisher

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::fmt;
use std::rc::Rc;
use std::sync::Arc;

use nodenative_config::Value;
use nodenative_core::latency::{LatencyRecorder, cpu_ticks};
use nodenative_core::{
    MsgSymbols, PublishError, RawRecord, RecordId, RecordInfo, SymbolId, SymbolLevel, SymbolStore,
};
use nodenative_engine::{NamedPublisher, Node, NodeContext, NodeResult};
use tracing::{error, info, warn};

use crate::params::symbol_store;
use crate::wire::{self, CONFLATED, Frame, WireError};

/// The largest name number of a publisher
const MAX_NAMES: u32 = 1 << 16;
/// Symbol indexes of a publisher: a vector maps them to ours
const MAX_SYMBOLS: u64 = 1 << 24;

/// Publishes the messages of the frames it is given, for a subscriber node: checks the type of each name, each record
/// and the sequence of the messages, and counts what it does
pub(crate) struct Decoder {
    /// `tcp subscriber`, for the log
    kind: &'static str,
    name: String,
    symbols: Option<Arc<SymbolStore>>,
    names: Vec<NamedPublisher>,
    latency: Option<Rc<LatencyRecorder>>,
    /// With `latency`: the `cpu_ticks` of the last read of the socket
    read_ticks: Cell<u64>,
    /// By name, from the start
    locals: RefCell<Vec<Started>>,
    pub(crate) received: Cell<u64>,
    pub(crate) dropped: Cell<u64>,
    pub(crate) gaps: Cell<u64>,
    pub(crate) conflated: Cell<u64>,
    /// Heartbeats that came with the live messages: not those that end latest values
    pub(crate) heartbeats: Cell<u64>,
    /// With `snapshot` or `recover`: the latest values and the live messages meet, and only a newer message of a name
    /// and symbol is published
    track_keys: bool,
}

/// Where the frames of a publisher come from
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Origin {
    /// Its stream: its messages in their order, with the latest values a TcpPublisher sends in it
    Live,
    /// A UDP recovery: the latest values, on a connection of their own, until a Heartbeat with the flag CONFLATED
    Recovery,
}

struct Started {
    /// The version of the dispatchers
    info: &'static RecordInfo,
    /// Holds a record of that version with the capacities of the name
    converted: Vec<u64>,
}

/// What a publisher told: its session, names and sequence
#[derive(Default)]
pub(crate) struct Source {
    session: u64,
    pub(crate) publisher: String,
    /// By the publisher's number
    names: Vec<RemoteName>,
    /// Of the next message, 0 before the first
    next_sequence: u64,
    /// By the publisher's index: the ID in our table, `UNDEFINED` for one not there
    symbols: Vec<SymbolId>,
    /// The publisher's indexes of the symbols received partly filled: the bytes filled so far
    partly: HashMap<u64, u32>,
    /// A received symbol in the version of our table
    symbol_key: Vec<u64>,
    /// A symbol was refused: said once
    refused_symbol: bool,
    /// From its Hello, with our table: the levels of the type of its table. `None` from an older publisher.
    levels: Option<Levels>,
    /// Runs of latest values received, which a Heartbeat with the flag CONFLATED ends
    pub(crate) latest_runs: u64,
    /// The latest values are up to this message
    pub(crate) latest_up_to: u64,
    /// Messages were lost up to this one: a recovery gets them back when it is after `latest_up_to`
    pub(crate) lost_up_to: u64,
    /// The port of the publisher's recovery, from its Hello; 0 for none
    pub(crate) recovery_port: u16,
    /// The Heartbeat that ends a recovery came: the rest of its connection is not read
    pub(crate) recovered: bool,
    /// A session of the publisher started, or the subscriber came during one: its latest values are due, for a
    /// UdpSubscriber with `snapshot`
    pub(crate) snapshot_due: bool,
    /// With `track_keys`: by the publisher's number of a name, then its symbol's index + 1 (0 without symbol), the
    /// sequence of the last message published
    last: Vec<Vec<u64>>,
    /// The frame that comes in Part frames
    part: Assembly,
}

/// What our table reads of the symbols of a publisher, from the levels of the type of its table
#[derive(Clone, Copy, Debug)]
struct Levels {
    /// Of the publisher's table
    type_id: u64,
    /// The bytes of its symbols that our table reads ([`RecordInfo::common_prefix`]), 0 for none
    prefix: u32,
}

/// A frame larger than a datagram, put together from its Part frames
#[derive(Default)]
struct Assembly {
    /// The publisher's number of the frame
    id: u64,
    /// Bytes of the frame
    total: u32,
    /// Bytes put together so far
    filled: u32,
    /// A piece was lost: the next pieces of the frame are not read
    done: bool,
    /// Aligned to 8, as the records in it
    data: Vec<u64>,
}

#[derive(Clone, Copy, Default)]
struct RemoteName {
    known: bool,
    /// Index in `names` of the node, `None` for a name it doesn't publish or of another type
    local: Option<usize>,
    /// Of the publisher's struct
    fixed_size: u32,
    version: u32,
}

impl Decoder {
    /// The names of `messages`, the table of `symbols`, and `latency` (the stage `publish`), of the params of a
    /// subscriber node
    pub(crate) fn new<N: Node>(
        ctx: &mut NodeContext<'_, N>,
        params: &Value,
        kind: &'static str,
    ) -> NodeResult<Self> {
        let symbols = symbol_store(ctx, params)?;
        let messages =
            params.get("messages").ok_or_else(|| params.error("messages: the names to publish"))?;
        // Without symbols, those of the publisher's messages, whatever their table
        let names = ctx.raw_publishers(messages, MsgSymbols::table_or_any(symbols.as_ref()))?;
        let latency = ctx.latency_param("publish")?;
        Ok(Self {
            kind,
            name: ctx.info().name.clone(),
            symbols,
            names,
            latency,
            read_ticks: Cell::new(0),
            locals: RefCell::default(),
            received: Cell::new(0),
            dropped: Cell::new(0),
            gaps: Cell::new(0),
            conflated: Cell::new(0),
            heartbeats: Cell::new(0),
            track_keys: false,
        })
    }

    /// Publishes a message only if it is newer than the last one of its name and symbol: for `snapshot`, whose latest
    /// values meet the live messages
    pub(crate) fn track_keys(&mut self) {
        self.track_keys = true;
    }

    /// At the start: the versions and capacities of the dispatchers are known
    pub(crate) fn start(&self) {
        *self.locals.borrow_mut() = self
            .names
            .iter()
            .map(|local| {
                let (info, capacities) = (local.dispatcher.info(), local.dispatcher.capacities());
                let size = info.required_size(&capacities).expect("the dispatcher checked the capacities");
                Started { info, converted: vec![0; size.div_ceil(8)] }
            })
            .collect();
    }

    /// The socket was read: with `latency`, the messages in what it read are measured from now
    pub(crate) fn read_now(&self) {
        if self.latency.is_some() {
            self.read_ticks.set(cpu_ticks());
        }
    }

    /// Handles a frame of a source: a message is published, the others tell what the next messages are
    pub(crate) fn handle(
        &self,
        source: &mut Source,
        frame: Frame<'_>,
        origin: Origin,
    ) -> Result<(), WireError> {
        match frame.kind {
            wire::Kind::Hello => {
                let hello = frame.hello()?;
                if origin == Origin::Recovery && hello.session != source.session {
                    return Err(WireError("the publisher started again".into()));
                }
                source.recovery_port = hello.recovery_port;
                if hello.session != source.session {
                    // A new publisher, or the same one started again: its numbers start again
                    *source = Source {
                        session: hello.session,
                        publisher: hello.publisher.into(),
                        recovery_port: hello.recovery_port,
                        snapshot_due: true,
                        ..Source::default()
                    };
                    info!(
                        "{} {}: publisher {}, session {:016x}",
                        self.kind, self.name, source.publisher, hello.session
                    );
                    if let Some(table) = &self.symbols
                        && hello.levels().len() != 0
                    {
                        self.read_levels(table.info(), source, &hello);
                    }
                }
            }
            wire::Kind::Name => {
                let view = frame.name()?;
                let id = view.name.name_id;
                if id >= MAX_NAMES {
                    return Err(WireError(format!("message name number {id}, at most {}", MAX_NAMES - 1)));
                }
                if source.names.len() <= id as usize {
                    source.names.resize(id as usize + 1, RemoteName::default());
                }
                let first = !source.names[id as usize].known;
                let (fixed_size, version) = (view.name.fixed_size, view.name.version);
                let mut remote = RemoteName { known: true, local: None, fixed_size, version };
                if let Some(at) = self.names.iter().position(|local| local.name == view.text) {
                    let info = self.locals.borrow()[at].info;
                    let same = view.name.type_id == info.id.0
                        && view.name.dims as usize == info.arrays.len()
                        && (info.arrays.is_empty() || view.name.dims_offset == info.dims_offset);
                    if same {
                        remote.local = Some(at);
                    } else if first {
                        error!(
                            "{} {}: message {} of publisher {} has type {} version {}, not {info}: not published",
                            self.kind,
                            self.name,
                            view.text,
                            source.publisher,
                            view.type_name,
                            view.name.version
                        );
                    }
                }
                source.names[id as usize] = remote;
            }
            wire::Kind::Symbol => {
                let view = frame.symbol()?;
                if let Some(table) = &self.symbols {
                    let index = view.symbol.index;
                    if index >= MAX_SYMBOLS {
                        return Err(WireError(format!("symbol index {index}, at most {}", MAX_SYMBOLS - 1)));
                    }
                    if source.symbols.len() <= index as usize {
                        source.symbols.resize(index as usize + 1, SymbolId::UNDEFINED);
                    }
                    // Within a session an index keeps its symbol: a UDP announcement sends the Symbol frames
                    // again, and only an index without a symbol yet needs the lookup by identity. One received
                    // partly filled is filled when it comes with more.
                    let local = source.symbols[index as usize];
                    if !local.is_defined() {
                        let prefix = prefix_of(table.info(), source, &view.symbol);
                        let filled = view.filled().min(prefix);
                        let local = self.add_symbol(table, source, &view, prefix);
                        source.symbols[index as usize] = local;
                        if local.is_defined() && filled < prefix {
                            source.partly.insert(index, filled);
                        }
                    } else if !source.partly.is_empty() {
                        self.fill_symbol(table, source, &view, local);
                    }
                }
            }
            wire::Kind::Message => self.handle_message(source, frame, origin)?,
            wire::Kind::Heartbeat => {
                let heartbeat = frame.heartbeat()?;
                let last = heartbeat.last_sequence;
                if frame.header.flags & CONFLATED != 0 {
                    // The end of latest values
                    source.latest_up_to = source.latest_up_to.max(last);
                    if origin == Origin::Recovery {
                        source.recovered = true; // the live messages go on as they did
                    } else {
                        source.next_sequence = source.next_sequence.max(last + 1); // TCP: they go on after it
                        source.latest_runs += 1;
                    }
                } else if origin == Origin::Live {
                    self.heartbeats.set(self.heartbeats.get() + 1);
                    if source.next_sequence != 0 && last >= source.next_sequence {
                        self.gaps.set(self.gaps.get() + last - source.next_sequence + 1);
                        source.lost_up_to = last;
                        source.next_sequence = last + 1;
                    }
                }
            }
            wire::Kind::Snapshot => {
                return Err(WireError("a Snapshot frame, which only subscribers send".into()));
            }
            wire::Kind::Part => self.handle_part(source, frame, origin)?,
        }
        Ok(())
    }

    /// A piece of a frame larger than a datagram: put together with the pieces before it, and the frame handled once
    /// all of them came, in order. A piece lost or out of order loses the frame; the pieces of the next frame start
    /// another one.
    fn handle_part(&self, source: &mut Source, frame: Frame<'_>, origin: Origin) -> Result<(), WireError> {
        let view = frame.part()?;
        let wire::Part { id, total, offset } = view.part;
        let part = &mut source.part;
        if id != part.id {
            // The next frame in parts: the one before is given up if it didn't end
            *part = Assembly { id, total, filled: 0, done: false, data: std::mem::take(&mut part.data) };
            let words = total as usize / 8;
            if part.data.len() < words {
                part.data = vec![0; words];
            }
        } else if total != part.total {
            return Err(WireError(format!("Part frames of one frame with sizes {} and {total}", part.total)));
        }
        if part.done {
            return Ok(());
        }
        if offset != part.filled {
            part.done = true; // a piece lost or out of order: the frame is lost (a Message: the next one shows the gap)
            return Ok(());
        }
        let at = offset as usize;
        bytemuck::cast_slice_mut::<u64, u8>(&mut part.data)[at..at + view.bytes.len()]
            .copy_from_slice(view.bytes);
        part.filled += view.bytes.len() as u32;
        if part.filled < total {
            return Ok(()); // once all came, no piece is at `filled`: a piece is inside its frame
        }
        // The frame's own Hello may start the source again: its bytes are taken out until it is handled
        let whole = std::mem::take(&mut part.data);
        let bytes = &bytemuck::cast_slice::<u64, u8>(&whole)[..total as usize];
        let header: wire::Header = bytemuck::pod_read_unaligned(&bytes[..size_of::<wire::Header>()]);
        let result = if header.size != total || header.kind == wire::Kind::Part as u16 {
            Err(WireError(format!("Part frames of {total} bytes that don't make one frame")))
        } else {
            // All of the frame is there: never `None`
            wire::read_frame(bytes, &mut 0)
                .and_then(|inner| inner.map_or(Ok(()), |inner| self.handle(source, inner, origin)))
        };
        if source.part.data.is_empty() {
            source.part.data = whole;
        }
        result
    }

    /// The levels of the type of the publisher's table, from its Hello: what our table reads of its symbols, for the
    /// whole session. Nothing: an error, said here, and the messages with symbols are dropped.
    #[cold]
    fn read_levels(&self, ours: &RecordInfo, source: &mut Source, hello: &wire::HelloView<'_>) {
        let levels: Vec<SymbolLevel> = hello.levels().collect();
        let identity = levels[hello.identity as usize].type_id; // the Hello checked it
        let prefix = ours.common_prefix(&levels, Some(identity));
        source.levels = Some(Levels { type_id: levels[0].type_id.0, prefix });
        if prefix == 0 {
            source.refused_symbol = true; // said once, here
            error!(
                "{} {}: the symbols of publisher {} have no type in common with table {}, or another identity: its \
                 messages with symbols are dropped",
                self.kind, self.name, source.publisher, ours.name
            );
        }
    }

    /// The ID in our table of a symbol of the publisher, added if it is not there; `UNDEFINED` for one that our table
    /// doesn't read (`prefix` 0), a wrong record, or a full table
    fn add_symbol(
        &self,
        table: &SymbolStore,
        source: &mut Source,
        view: &wire::SymbolView<'_>,
        prefix: u32,
    ) -> SymbolId {
        let info = table.info();
        let header = &view.symbol;
        // The arrays come with the struct of the type that declares them, or of one derived from it
        let valid = if info.has_descriptors(prefix) {
            info.check_received(header.fixed_size, view.record)
        } else {
            view.record.len() >= header.fixed_size as usize
        };
        let refused = if prefix == 0 {
            format!("of another type, version {}, that a table {info} doesn't read", header.version)
        } else if !valid {
            "a record shorter than its struct, or whose arrays go past its end".into()
        } else {
            match table.intern_received(prefix, view.filled(), view.record, &mut source.symbol_key) {
                Ok(id) => return id,
                Err(full) => full.to_string(),
            }
        };
        if !source.refused_symbol {
            source.refused_symbol = true;
            error!(
                "{} {}: symbol {} of publisher {}: {refused}; its messages are dropped, and the next refused symbols \
                 are not logged",
                self.kind, self.name, header.index, source.publisher
            );
        }
        SymbolId::UNDEFINED
    }

    /// A symbol received partly filled comes again: fills what it has more
    #[cold]
    fn fill_symbol(
        &self,
        table: &SymbolStore,
        source: &mut Source,
        view: &wire::SymbolView<'_>,
        local: SymbolId,
    ) {
        let index = view.symbol.index;
        let Some(&before) = source.partly.get(&index) else { return };
        let prefix = prefix_of(table.info(), source, &view.symbol);
        let filled = view.filled().min(prefix);
        if filled <= before || self.add_symbol(table, source, view, prefix) != local {
            return;
        }
        if filled < prefix {
            source.partly.insert(index, filled);
        } else {
            source.partly.remove(&index);
        }
    }

    fn handle_message(&self, source: &mut Source, frame: Frame<'_>, origin: Origin) -> Result<(), WireError> {
        let view = frame.message()?;
        let drop = || self.dropped.set(self.dropped.get() + 1);
        let sequence = frame.header.sequence;
        let conflated = frame.header.flags & CONFLATED != 0;
        if !conflated && origin == Origin::Live {
            if source.next_sequence != 0 {
                if sequence < source.next_sequence {
                    drop(); // late, or twice
                    return Ok(());
                }
                if sequence > source.next_sequence {
                    self.gaps.set(self.gaps.get() + sequence - source.next_sequence);
                    source.lost_up_to = sequence - 1;
                }
            }
            source.next_sequence = sequence + 1;
        }
        let remote = source.names.get(view.message.name_id as usize).copied().unwrap_or_default();
        if !remote.known {
            drop(); // its Name frame didn't come
            return Ok(());
        }
        let Some(at) = remote.local else { return Ok(()) }; // not one of ours
        let symbol = match (&self.symbols, view.message.symbol) {
            (_, wire::NO_SYMBOL) => SymbolId::UNDEFINED,
            (None, index) => SymbolId(index),
            (Some(_), index) => match source.symbols.get(index as usize) {
                Some(&id) if id.is_defined() => id,
                _ => {
                    drop(); // its Symbol frame didn't come, or the symbol is not in our table
                    return Ok(());
                }
            },
        };
        if self.track_keys {
            let index = view.message.symbol;
            if index != wire::NO_SYMBOL && index >= MAX_SYMBOLS {
                drop(); // beyond the symbols whose last message is kept
                return Ok(());
            }
            if !source.newest(view.message.name_id, index, sequence) {
                return Ok(()); // we have this message, or a newer one of its name and symbol
            }
        }
        let mut locals = self.locals.borrow_mut();
        let Started { info, converted, .. } = &mut locals[at];
        let record = view.record;
        if !info.check_received(remote.fixed_size, record) {
            drop();
            return Ok(());
        }
        let message = if info.read_as_is(remote.fixed_size, record) {
            record
        } else {
            let out: &mut [u8] = bytemuck::cast_slice_mut(converted);
            // With the upgrade() of our version if the publisher's is older
            let size = info.convert_from(remote.fixed_size, remote.version, record, out);
            &out[..size]
        };
        // SAFETY: a record of the dispatcher's version, aligned to 8: the publisher's record, which check_received()
        // found aligned and whole, read as it is by this version; or its conversion, in a buffer of u64
        let published = unsafe { self.names[at].publisher.publish(symbol, RawRecord::from(message)) };
        match published {
            Ok(()) => {
                if let Some(latency) = &self.latency
                    && origin == Origin::Live
                {
                    latency.record_since(self.read_ticks.get());
                }
                self.received.set(self.received.get() + 1);
                if conflated {
                    self.conflated.set(self.conflated.get() + 1);
                }
            }
            // Arrays beyond the capacities of the config, which size the dispatchers and rings
            Err(PublishError::Invalid) => drop(),
            Err(e) => {
                warn!("{} {}: message {}: {e}", self.kind, self.name, self.names[at].name);
                drop();
            }
        }
        Ok(())
    }
}

impl Source {
    /// Whether a message is newer than the last one published of its name and symbol, which it then is. A name number
    /// below `MAX_NAMES`, whose Name frame came, and an index below `MAX_SYMBOLS`, or `NO_SYMBOL`.
    fn newest(&mut self, name: u32, symbol: u64, sequence: u64) -> bool {
        let slot = if symbol == wire::NO_SYMBOL { 0 } else { symbol as usize + 1 };
        let name = name as usize;
        if self.last.len() <= name {
            self.last.resize_with(name + 1, Vec::new);
        }
        let last = &mut self.last[name];
        if last.len() <= slot {
            last.resize((slot + 1).max(last.len() * 2), 0);
        }
        if sequence <= last[slot] {
            return false;
        }
        last[slot] = sequence;
        true
    }
}

/// The bytes of a symbol of the publisher that our table reads: those of the most detailed type both have, 0 for none
fn prefix_of(ours: &RecordInfo, source: &Source, symbol: &wire::Symbol) -> u32 {
    match source.levels {
        // The record has no more, whatever the Hello said
        Some(levels) if levels.type_id == symbol.type_id => levels.prefix.min(symbol.fixed_size),
        // An older publisher, without levels in its Hello: its type, if it is ours or one of our parents
        _ => {
            let level = SymbolLevel {
                type_id: RecordId(symbol.type_id),
                version: symbol.version,
                size: symbol.fixed_size,
            };
            ours.common_prefix(&[level], None)
        }
    }
}

/// `messages Books, Quotes; symbols main`
impl fmt::Display for Decoder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&str> = self.names.iter().map(|local| local.name.as_str()).collect();
        write!(f, "messages {}", names.join(", "))?;
        match &self.symbols {
            Some(table) => write!(f, "; symbols {}", table.info().name),
            None => f.write_str("; symbols as they are"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A decoder of no message name, for the frames that publish nothing
    fn decoder() -> Decoder {
        Decoder {
            kind: "udp subscriber",
            name: "in".into(),
            symbols: None,
            names: Vec::new(),
            latency: None,
            read_ticks: Cell::new(0),
            locals: RefCell::default(),
            received: Cell::new(0),
            dropped: Cell::new(0),
            gaps: Cell::new(0),
            conflated: Cell::new(0),
            heartbeats: Cell::new(0),
            track_keys: false,
        }
    }

    fn hello(session: u64, publisher: &str) -> Vec<u8> {
        let mut out = Vec::new();
        wire::append_hello(&mut out, session, publisher, 0, None);
        out
    }

    /// The Part frames of `whole` numbered `id`, of 48 bytes: 16 bytes of it in each
    fn parts(whole: &[u8], id: u64) -> Vec<Vec<u8>> {
        let mut parts = Vec::new();
        let mut offset = 0;
        while (offset as usize) < whole.len() {
            let mut part = Vec::new();
            offset += wire::append_part(&mut part, id, whole, offset, 48);
            parts.push(part);
        }
        parts
    }

    fn handle(decoder: &Decoder, source: &mut Source, frame: &[u8]) -> Result<(), String> {
        let frame = wire::read_frame(frame, &mut 0).unwrap().unwrap();
        decoder.handle(source, frame, Origin::Live).map_err(|e| e.0)
    }

    /// The pieces of a frame make it once all came in order; one lost or out of order loses it
    #[test]
    fn a_frame_in_parts() {
        let decoder = decoder();
        let mut source = Source::default();
        let mut handle =
            |frame: &[u8]| handle(&decoder, &mut source, frame).map(|()| source.publisher.clone());
        let first = parts(&hello(7, "the first"), 1); // 56 bytes: the last piece has 8
        assert_eq!(first.len(), 4);
        for piece in &first[..3] {
            assert_eq!(handle(piece).unwrap(), "");
        }
        assert_eq!(handle(&first[3]).unwrap(), "the first");
        assert_eq!(handle(&first[3]).unwrap(), "the first", "a piece again: not read");

        let second = parts(&hello(8, "second"), 2);
        handle(&second[0]).unwrap();
        handle(&second[2]).unwrap(); // the second piece lost
        handle(&second[1]).unwrap(); // too late
        assert_eq!(handle(&second[2]).unwrap(), "the first", "lost, even when its pieces come again");
        let third = parts(&hello(9, "third"), 3);
        handle(&third[1]).unwrap(); // out of order
        handle(&third[0]).unwrap();
        assert_eq!(handle(&third[2]).unwrap(), "the first");

        let fourth = parts(&hello(10, "fourth"), 4);
        handle(&first[0]).unwrap(); // a piece of a frame before: starts it again, alone
        for part in &fourth {
            handle(part).unwrap();
        }
        assert_eq!(source.publisher, "fourth");
        assert_eq!(source.part.data.len(), 7, "the Hello started the source again, and kept the buffer");
    }

    #[test]
    fn wrong_parts() {
        let decoder = decoder();
        let mut source = Source::default();
        let mut handle = |frame: &[u8]| handle(&decoder, &mut source, frame);
        let whole = hello(7, "first");
        let pieces = parts(&whole, 1);
        handle(&pieces[0]).unwrap();
        let mut other = pieces[1].clone();
        other[24..28].copy_from_slice(&56u32.to_le_bytes());
        assert_eq!(handle(&other).unwrap_err(), "Part frames of one frame with sizes 48 and 56");
        let mut empty = pieces[1][..32].to_vec();
        empty[..4].copy_from_slice(&32u32.to_le_bytes());
        assert_eq!(handle(&empty).unwrap_err(), "Part frame without bytes", "the Part's own errors");

        // Parts that make a Part, or not one frame of their size, or a frame that is wrong
        let mut nested = Vec::new();
        wire::append_part(&mut nested, 9, &pieces[0], 0, 4096);
        let mut longer = whole.clone();
        longer[..4].copy_from_slice(&56u32.to_le_bytes());
        let mut shorter = whole.clone();
        shorter[..4].copy_from_slice(&40u32.to_le_bytes());
        let mut unknown = whole.clone();
        unknown[4..6].copy_from_slice(&9u16.to_le_bytes());
        let cases = [
            (nested, "Part frames of 80 bytes that don't make one frame"),
            (longer, "Part frames of 48 bytes that don't make one frame"),
            (shorter, "Part frames of 48 bytes that don't make one frame"),
            (unknown, "a frame of unknown kind 9"),
        ];
        for (id, (frame, error)) in (2..).zip(cases) {
            let pieces = parts(&frame, id);
            for piece in &pieces[..pieces.len() - 1] {
                handle(piece).unwrap();
            }
            assert_eq!(handle(pieces.last().unwrap()).unwrap_err(), error);
        }
        for piece in parts(&whole, 20) {
            handle(&piece).unwrap();
        }
        assert_eq!(source.publisher, "first", "the next frame is read");
    }
}
