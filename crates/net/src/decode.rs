//! What the subscribers share: the names they publish, and the frames of a publisher

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::fmt;
use std::rc::Rc;
use std::sync::Arc;

use nodenative_config::Value;
use nodenative_core::latency::{LatencyRecorder, cpu_ticks};
use nodenative_core::{
    MsgSymbols, PublishError, RawRecord, RecordId, RecordInfo, SymbolId, SymbolIdPlace, SymbolLevel,
    SymbolStore,
};
use nodenative_engine::{NamedPublisher, Node, NodeContext, NodeResult};
use tracing::{error, info, warn};

use crate::tables::RefTables;
use crate::wire::{self, CONFLATED, Frame, NameView, WireError};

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
    /// With `symbols`: our tables, and from the start those that the `SymbolIdOf` fields of the messages name
    tables: RefCell<Option<RefTables>>,
    /// For a received symbol
    buffers: RefCell<Buffers>,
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
    /// Messages copied to give their `SymbolIdOf` fields our IDs
    pub(crate) translated: Cell<u64>,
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
    /// With `symbols`: the `SymbolIdOf` fields of that version, and the index of our table of each
    refs: Vec<SymbolIdPlace>,
    ref_tables: Vec<u32>,
}

/// Buffers for the records that come with the publisher's IDs, which become ours
#[derive(Default)]
struct Buffers {
    /// A received symbol in the version of our table
    key: Vec<u64>,
    /// A copy of a record, aligned to 8
    copy: Vec<u64>,
}

/// Where the IDs of a `SymbolIdOf` field of the publisher go
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Map {
    /// Nowhere: our table doesn't read the publisher's
    #[default]
    None,
    /// To the table of the messages' symbols
    Main,
    /// `ref_maps[i]` of the source
    Table(u32),
}

/// A table of the publisher that only `SymbolIdOf` fields name, and the one of ours that reads it
struct RefMap {
    /// The type of its Symbol frames
    frames: u64,
    /// Our table, and the bytes of its symbols it reads ([`RecordInfo::common_prefix`]); `None` for none
    table: Option<(u32, u32)>,
    symbols: IdMap,
    /// The publisher's indexes of the symbols received partly filled: the bytes filled so far
    partly: HashMap<u64, u32>,
    /// The map of each `SymbolIdOf` field of our table's symbols, once `described`
    refs: Vec<Map>,
    described: bool,
}

impl RefMap {
    fn new(frames: u64, table: Option<(u32, u32)>) -> Self {
        Self {
            frames,
            table,
            symbols: IdMap::default(),
            partly: HashMap::new(),
            refs: Vec::new(),
            described: false,
        }
    }
}

/// The IDs of the symbols of a table of the publisher in ours
#[derive(Default)]
struct IdMap {
    /// By the publisher's index: the ID in our table, `UNDEFINED` for one not there
    ours: Vec<SymbolId>,
    /// The publisher's indexes below it have the same ID in our table. A table that only this subscriber fills gets
    /// the publisher's IDs when the symbols come in the order of their IDs, as from a feed whose table grows as it
    /// publishes: each new symbol goes before its first message.
    same: u64,
}

impl IdMap {
    /// Our ID of the publisher's `index`, once its Symbol frame came
    fn set(&mut self, index: usize, id: SymbolId) {
        self.ours[index] = id;
        while let Some(&id) = self.ours.get(self.same as usize)
            && id == SymbolId(self.same)
        {
            self.same += 1;
        }
    }
}

/// The maps of the `SymbolIdOf` fields of a name of the publisher, by field of our version of its message
#[derive(Default)]
struct FieldMaps {
    maps: Vec<Map>,
    /// The [`IdMap::same`] of the map of each field, kept as the maps grow: a message whose IDs are below them, or
    /// `UNDEFINED`, is ours as it came
    same: Vec<u64>,
    /// When all the fields are in the struct: each ID, with the `same` of its field. A loop over them costs less than
    /// one over the fields, which checks the sizes of an older version.
    ids: Vec<IdLimit>,
    /// The bytes of the struct that `ids` need; `u32::MAX` when a field is in the elements of an array
    ids_end: u32,
}

/// An ID in the struct of a message, and the [`IdMap::same`] of its field
#[derive(Clone, Copy)]
struct IdLimit {
    offset: u32,
    field: u32,
    same: u64,
}

impl FieldMaps {
    /// The maps of the fields at `places`. Their `same` is 0 until [`Source::refresh_same`].
    fn new(maps: Vec<Map>, places: &[SymbolIdPlace]) -> Self {
        let mut ids = Vec::new();
        let mut ids_end = 0;
        for (field, place) in (0..).zip(places) {
            if place.array.is_some() {
                ids_end = u32::MAX;
                continue;
            }
            for i in 0..place.count {
                ids.push(IdLimit { offset: place.offset + i * 8, field, same: 0 });
            }
            ids_end = ids_end.max(place.offset + place.count * 8);
        }
        Self { same: vec![0; maps.len()], maps, ids, ids_end }
    }

    /// Whether the `SymbolIdOf` fields of a record of the publisher name only symbols that have the same ID here, or
    /// none. `fixed_size`: the bytes of its struct, at most ours.
    #[inline]
    fn same_ids(&self, info: &RecordInfo, places: &[SymbolIdPlace], record: &[u8], fixed_size: u32) -> bool {
        // UNDEFINED + 1 is 0
        if fixed_size >= self.ids_end {
            return self.ids.iter().all(|id| {
                let at = id.offset as usize;
                u64::from_ne_bytes(record[at..at + 8].try_into().unwrap()).wrapping_add(1) <= id.same
            });
        }
        info.all_symbol_ids(places, record, fixed_size, |place, id| {
            id.0.wrapping_add(1) <= self.same.get(place).copied().unwrap_or(0)
        })
    }
}

/// Of a name whose Name frame didn't come
static NO_FIELDS: FieldMaps =
    FieldMaps { maps: Vec::new(), same: Vec::new(), ids: Vec::new(), ids_end: u32::MAX };

/// What a publisher told: its session, names and sequence
#[derive(Default)]
pub(crate) struct Source {
    session: u64,
    pub(crate) publisher: String,
    /// By the publisher's number
    names: Vec<RemoteName>,
    /// Of the next message, 0 before the first
    next_sequence: u64,
    /// Of the table of the messages' symbols
    symbols: IdMap,
    /// A map of the publisher's tables has an index with the same ID in ours: the fields of the messages are compared
    /// before they are copied. A subscriber whose tables have symbols of their own first pays nothing.
    any_same: bool,
    /// The publisher's indexes of the symbols received partly filled: the bytes filled so far
    partly: HashMap<u64, u32>,
    /// By the publisher's number of a name: the map of each `SymbolIdOf` field of our version of its message
    name_maps: Vec<FieldMaps>,
    /// The map of each `SymbolIdOf` field of the symbols of our table, once `main_described`
    main_refs: Vec<Map>,
    main_described: bool,
    /// The publisher's tables that only `SymbolIdOf` fields name, from its Names
    ref_maps: Vec<RefMap>,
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
        let tables = RefTables::of_params(ctx, params, "come from")?;
        let symbols = tables.as_ref().map(|tables| tables.main().clone());
        let messages =
            params.get("messages").ok_or_else(|| params.error("messages: the names to publish"))?;
        // Without symbols, those of the publisher's messages, whatever their table
        let names = ctx.raw_publishers(messages, MsgSymbols::table_or_any(symbols.as_ref()))?;
        let latency = ctx.latency_param("publish")?;
        Ok(Self {
            kind,
            name: ctx.info().name.clone(),
            symbols,
            tables: RefCell::new(tables),
            buffers: RefCell::default(),
            names,
            latency,
            read_ticks: Cell::new(0),
            locals: RefCell::default(),
            received: Cell::new(0),
            dropped: Cell::new(0),
            gaps: Cell::new(0),
            conflated: Cell::new(0),
            heartbeats: Cell::new(0),
            translated: Cell::new(0),
            track_keys: false,
        })
    }

    /// Publishes a message only if it is newer than the last one of its name and symbol: for `snapshot`, whose latest
    /// values meet the live messages
    pub(crate) fn track_keys(&mut self) {
        self.track_keys = true;
    }

    /// At the start: the versions and capacities of the dispatchers are known. With `symbols`, an error for a
    /// `SymbolIdOf` field whose table the engine doesn't have.
    pub(crate) fn start(&self) -> Result<(), String> {
        let mut tables = self.tables.borrow_mut();
        let mut locals = Vec::with_capacity(self.names.len());
        for local in &self.names {
            let (info, capacities) = (local.dispatcher.info(), local.dispatcher.capacities());
            let size = info.required_size(&capacities).expect("the dispatcher checked the capacities");
            // The IDs of its SymbolIdOf fields are the publisher's: each names a table of ours
            let (refs, ref_tables) = match tables.as_mut() {
                Some(tables) => tables.places_of(info, &format!("message {}", local.name))?,
                None => (Vec::new(), Vec::new()),
            };
            locals.push(Started { info, converted: vec![0; size.div_ceil(8)], refs, ref_tables });
        }
        *self.locals.borrow_mut() = locals;
        Ok(())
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
                let refs = remote.local.is_some_and(|at| !self.locals.borrow()[at].refs.is_empty());
                if self.symbols.is_some() && (view.refs.counts.tables != 0 || refs) {
                    self.map_refs(source, &remote, &view, first);
                }
            }
            wire::Kind::Symbol => {
                let view = frame.symbol()?;
                if let Some(table) = &self.symbols {
                    let index = view.symbol.index;
                    if index >= MAX_SYMBOLS {
                        return Err(WireError(format!("symbol index {index}, at most {}", MAX_SYMBOLS - 1)));
                    }
                    // The table of the messages' symbols, or one that SymbolIdOf fields name: its type tells (an
                    // older publisher has only the first, and no levels in its Hello). Before the Hello nothing
                    // tells: a UDP subscriber that started later gets them again after the Hello of the next
                    // announcement.
                    let main = source.levels.is_none_or(|levels| levels.type_id == view.symbol.type_id);
                    // A symbol that our table has whole costs a load: the lookup and the part to read are for the
                    // others
                    if source.session != 0 && main && !source.known(index) {
                        let prefix = prefix_of(table.info(), source, &view.symbol);
                        self.receive_symbol(source, None, prefix, &view);
                    }
                    for m in 0..source.ref_maps.len() {
                        let map = &source.ref_maps[m];
                        if let Some((_, prefix)) = map.table
                            && map.frames == view.symbol.type_id
                        {
                            self.receive_symbol(source, Some(m), prefix.min(view.symbol.fixed_size), &view);
                        }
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

    /// A symbol of the publisher, into our table of the messages' symbols (`map` `None`) or the one of a `RefMap`. An
    /// index is the same symbol for the whole session of the publisher: a symbol announced again is known, and costs no
    /// lookup. One that failed (our table full, a record not valid) is tried again. One received partly filled is
    /// filled when it comes with more. `prefix`: the bytes of the publisher's struct that our table reads.
    fn receive_symbol(
        &self,
        source: &mut Source,
        map: Option<usize>,
        prefix: u32,
        view: &wire::SymbolView<'_>,
    ) {
        let index = view.symbol.index; // below MAX_SYMBOLS
        let filled = view.filled().min(prefix);
        let (symbols, partly) = source.symbols_of(map);
        if symbols.ours.len() <= index as usize {
            symbols.ours.resize(index as usize + 1, SymbolId::UNDEFINED);
        }
        let local = symbols.ours[index as usize];
        if !local.is_defined() {
            let id = self.intern_symbol(source, map, prefix, view);
            let (symbols, partly) = source.symbols_of(map);
            let before = symbols.same;
            symbols.set(index as usize, id);
            let grew = symbols.same != before;
            if id.is_defined() && filled < prefix {
                partly.insert(index, filled);
            }
            if grew {
                source.any_same = true;
                source.refresh_same();
            }
        } else if let Some(&before) = partly.get(&index)
            && filled > before
            && self.intern_symbol(source, map, prefix, view) == local
        {
            let (_, partly) = source.symbols_of(map);
            if filled < prefix {
                partly.insert(index, filled);
            } else {
                partly.remove(&index);
            }
        }
    }

    /// The ID in our table of a symbol of the publisher, added if it is not there; `UNDEFINED` for one that our table
    /// doesn't read (`prefix` 0), a wrong record, or a full table: said once
    fn intern_symbol(
        &self,
        source: &mut Source,
        map: Option<usize>,
        prefix: u32,
        view: &wire::SymbolView<'_>,
    ) -> SymbolId {
        match self.intern(source, map, prefix, view) {
            Ok(id) => id,
            Err(refused) => {
                if !source.refused_symbol {
                    source.refused_symbol = true;
                    error!(
                        "{} {}: symbol {} of publisher {}: {refused}; its messages are dropped, and the next refused \
                         symbols are not logged",
                        self.kind, self.name, view.symbol.index, source.publisher
                    );
                }
                SymbolId::UNDEFINED
            }
        }
    }

    fn intern(
        &self,
        source: &Source,
        map: Option<usize>,
        prefix: u32,
        view: &wire::SymbolView<'_>,
    ) -> Result<SymbolId, String> {
        let tables = self.tables.borrow();
        let tables = tables.as_ref().expect("a subscriber with symbols has tables");
        let (table, refs) = match map {
            None => (0, &source.main_refs),
            Some(m) => (source.ref_maps[m].table.map_or(0, |(table, _)| table), &source.ref_maps[m].refs),
        };
        let ours = &tables.tables[table as usize];
        let info = ours.store.info();
        let header = &view.symbol;
        // The arrays come with the struct of the type that declares them, or of one derived from it
        let valid = if info.has_descriptors(prefix) {
            info.check_received(header.fixed_size, view.record)
        } else {
            view.record.len() >= header.fixed_size as usize
        };
        if prefix == 0 {
            return Err(format!(
                "of another type, version {}, that a table {info} doesn't read",
                header.version
            ));
        }
        if !valid {
            return Err("a record shorter than its struct, or whose arrays go past its end".into());
        }
        let mut buffers = self.buffers.borrow_mut();
        let Buffers { key, copy } = &mut *buffers;
        let mut record = view.record;
        if !ours.places.is_empty() {
            // Its SymbolIdOf fields name the publisher's symbols: ours instead. One the publisher didn't send before
            // (a cycle), or of a table that ours doesn't read, is UNDEFINED.
            let copy = copy_aligned(copy, view.record);
            info.map_symbol_ids(&ours.places, copy, prefix, |place, id| {
                source.our_symbol(refs.get(place).copied().unwrap_or_default(), id)
            });
            record = copy;
        }
        // The fields the publisher filled: the others are 0 there, and stay to fill here
        ours.store.intern_received(prefix, view.filled(), record, key).map_err(|full| full.to_string())
    }

    /// The maps of the `SymbolIdOf` fields of a Name of the publisher: each table it names goes into one of ours,
    /// from the first Name that names it, also a Name we don't publish (the publisher sends a symbol once). When
    /// several of ours read it, the first field that names it decides.
    #[cold]
    fn map_refs(&self, source: &mut Source, remote: &RemoteName, view: &NameView<'_>, first: bool) {
        let tables = self.tables.borrow();
        let Some(tables) = tables.as_ref() else { return };
        let refs = &view.refs;
        let main = source.levels.map(|levels| levels.type_id);
        for t in 0..refs.counts.tables {
            let named = refs.table(t);
            if Some(named.frames) == main || source.ref_maps.iter().any(|map| map.frames == named.frames) {
                continue;
            }
            let levels = refs.levels_of(&named);
            let identity = levels[usize::from(named.identity)].type_id; // the Name checked it
            let mut readers = (0..).zip(&tables.tables).filter_map(|(r, ours)| {
                let prefix = ours.store.info().common_prefix(&levels, Some(identity));
                (prefix != 0).then_some((r, prefix))
            });
            if let (only, None) = (readers.next(), readers.next()) {
                source.ref_maps.push(RefMap::new(named.frames, only));
            }
        }
        self.describe(source, tables, view);
        let Some(at) = remote.local else { return };
        let id = view.name.name_id as usize;
        if source.name_maps.len() <= id {
            source.name_maps.resize_with(id + 1, FieldMaps::default);
        }
        let locals = self.locals.borrow();
        let local = &locals[at];
        if local.refs.is_empty() || refs.counts.tables == 0 {
            if first && has_places(local.info, &local.refs, remote.fixed_size) {
                error!(
                    "{} {}: message {} of publisher {} comes without the tables of its SymbolIdOf fields (the \
                     publisher has no symbols, or is older): those that name a symbol are dropped",
                    self.kind, self.name, self.names[at].name, source.publisher
                );
            }
            source.name_maps[id] = FieldMaps::new(vec![Map::None; local.refs.len()], &local.refs);
            return;
        }
        let maps = source.ref_maps.len();
        let of = format!("message {}", self.names[at].name);
        let fields =
            self.map_fields(source, tables, view, (&local.refs, &local.ref_tables), None, first, &of);
        source.name_maps[id] = FieldMaps::new(fields, &local.refs);
        source.refresh_same();
        if source.ref_maps.len() != maps {
            self.describe(source, tables, view);
        }
    }

    /// The maps of the `SymbolIdOf` fields of the symbols of each table of the publisher that one of ours reads, once
    /// for the session. `map_fields` may add maps (a table that several of ours read): until none is added.
    fn describe(&self, source: &mut Source, tables: &RefTables, view: &NameView<'_>) {
        let refs = &view.refs;
        let main = source.levels.map(|levels| levels.type_id);
        let mut added = true;
        while added {
            added = false;
            for t in 0..refs.counts.tables {
                let named = refs.table(t);
                let fields = Some((named.first_ref, named.ref_count));
                let table = if Some(named.frames) == main {
                    if source.main_described {
                        continue;
                    }
                    source.main_described = true;
                    None
                } else {
                    let Some(m) = source.ref_maps.iter().position(|map| map.frames == named.frames) else {
                        continue;
                    };
                    let map = &mut source.ref_maps[m];
                    let Some((table, _)) = map.table.filter(|_| !map.described) else { continue };
                    map.described = true;
                    Some((m, table))
                };
                let ours = &tables.tables[table.map_or(0, |(_, table)| table) as usize];
                let of = format!("symbols of {}", ours.store.info().name);
                let maps = source.ref_maps.len();
                let fields =
                    self.map_fields(source, tables, view, (&ours.places, &ours.refs), fields, true, &of);
                match table {
                    None => source.main_refs = fields,
                    Some((m, _)) => source.ref_maps[m].refs = fields,
                }
                added |= source.ref_maps.len() != maps;
            }
        }
    }

    /// The map of each of our `SymbolIdOf` fields (`places`, and the index of our table of each) from those of the
    /// publisher: of the message (`fields` `None`), or of the symbols of a table (its first and count). A field the
    /// publisher's version doesn't have maps nowhere. Logs the first field that maps nowhere if `log`.
    #[allow(clippy::too_many_arguments)]
    fn map_fields(
        &self,
        source: &mut Source,
        tables: &RefTables,
        view: &NameView<'_>,
        (places, ours): (&[SymbolIdPlace], &[u32]),
        fields: Option<(u32, u32)>,
        mut log: bool,
        of: &str,
    ) -> Vec<Map> {
        let refs = &view.refs;
        let main = source.levels.map(|levels| levels.type_id);
        let (first, count) = fields.unwrap_or((0, refs.counts.count));
        let field = |i| if fields.is_some() { refs.table_field(first + i) } else { refs.field(i) };
        let mut maps = Vec::with_capacity(places.len());
        for (place, &table) in places.iter().zip(ours) {
            let dim = place.array.map_or(-1, |k| k as i32);
            let theirs = (0..count)
                .map(field)
                .find(|f| (f.offset, f.dim, f.count) == (place.offset, dim, place.count));
            let Some(theirs) = theirs else {
                maps.push(Map::None); // the publisher's version doesn't have it: it sends no ID there
                continue;
            };
            let named = refs.table(theirs.table);
            let map = if Some(named.frames) == main {
                if table == 0 { Map::Main } else { Map::None }
            } else if let Some(m) = source.ref_maps.iter().position(|map| map.frames == named.frames) {
                if source.ref_maps[m].table.is_some_and(|(t, _)| t == table) {
                    Map::Table(m as u32)
                } else {
                    Map::None
                }
            } else {
                // Several of our tables read it: this field decides
                let levels = refs.levels_of(&named);
                let identity = levels[usize::from(named.identity)].type_id;
                let prefix =
                    tables.tables[table as usize].store.info().common_prefix(&levels, Some(identity));
                if prefix != 0 {
                    source.ref_maps.push(RefMap::new(named.frames, Some((table, prefix))));
                    Map::Table(source.ref_maps.len() as u32 - 1)
                } else {
                    Map::None
                }
            };
            if map == Map::None && log {
                log = false;
                let then = if fields.is_some() {
                    "Those fields are SymbolId::UNDEFINED here."
                } else {
                    "Its messages that name one are dropped."
                };
                error!(
                    "{} {}: the SymbolIdOf fields of {of} from publisher {} name symbols of {} that our table {} \
                     doesn't read: their table has no type in common with it, tells symbols apart by another type, \
                     or goes into another table of ours. {then}",
                    self.kind,
                    self.name,
                    source.publisher,
                    place.symbols.name,
                    tables.tables[table as usize].store.info().name
                );
            }
            maps.push(map);
        }
        maps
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
            (Some(_), index) => match source.symbols.ours.get(index as usize) {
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
        let Started { info, converted, refs, .. } = &mut locals[at];
        let mut record = view.record;
        if !info.check_received(remote.fixed_size, record) {
            drop();
            return Ok(());
        }
        let mut buffers = self.buffers.borrow_mut();
        if !refs.is_empty() {
            let fields = source.name_maps.get(view.message.name_id as usize).unwrap_or(&NO_FIELDS);
            let fixed_size = remote.fixed_size.min(info.size);
            match with_our_ids(
                source,
                fields,
                info,
                refs,
                fixed_size,
                record,
                &mut buffers.copy,
                &self.translated,
            ) {
                Some(ours) => record = ours,
                None => {
                    drop(); // a symbol whose Symbol frame didn't come, or that no table of ours reads
                    return Ok(());
                }
            }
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

/// The map of the `SymbolIdOf` field at `place`: none for a name whose maps are not known
#[inline]
fn map_of(maps: &[Map], place: usize) -> Map {
    maps.get(place).copied().unwrap_or_default()
}

/// A record of the publisher whose `SymbolIdOf` fields have our IDs: the record itself when they are the publisher's
/// ([`FieldMaps::same`]), else its copy in `buffer` ([`translated`], counted in `copies`). Out of line: the messages
/// without fields keep their registers.
#[allow(clippy::too_many_arguments)]
#[inline(never)]
fn with_our_ids<'a>(
    source: &Source,
    fields: &FieldMaps,
    info: &RecordInfo,
    places: &[SymbolIdPlace],
    fixed_size: u32,
    record: &'a [u8],
    buffer: &'a mut Vec<u64>,
    copies: &Cell<u64>,
) -> Option<&'a [u8]> {
    if source.any_same && fields.same_ids(info, places, record, fixed_size) {
        return Some(record);
    }
    copies.set(copies.get() + 1);
    translated(source, &fields.maps, info, places, fixed_size, record, buffer)
}

/// A copy of a record of the publisher whose `SymbolIdOf` fields have our IDs, in the publisher's layout: only those
/// it sent, in the first `fixed_size` bytes of its struct (at most ours) and in its elements. `None` if one has none
/// here: the publisher didn't send its symbol, or our tables don't read it.
#[inline]
fn translated<'a>(
    source: &Source,
    maps: &[Map],
    info: &RecordInfo,
    places: &[SymbolIdPlace],
    fixed_size: u32,
    record: &[u8],
    buffer: &'a mut Vec<u64>,
) -> Option<&'a [u8]> {
    let copy = copy_aligned(buffer, record);
    let mut all = true;
    info.map_symbol_ids(places, copy, fixed_size, |place, id| {
        if id == SymbolId::UNDEFINED {
            return id;
        }
        let ours = source.our_symbol(map_of(maps, place), id);
        all &= ours.is_defined();
        ours
    });
    all.then_some(copy)
}

/// Whether a record of `info` that a struct of `fixed_size` bytes wrote may have one of the `SymbolIdOf` fields of
/// `places`: an older version may have none, which are 0 here. Those of the elements of an array it has: the size of
/// its elements, in each message, tells.
fn has_places(info: &RecordInfo, places: &[SymbolIdPlace], fixed_size: u32) -> bool {
    places.iter().any(|place| match place.array {
        None => u64::from(place.offset) + u64::from(place.count) * 8 <= u64::from(fixed_size),
        Some(_) => info.has_descriptors(fixed_size),
    })
}

/// `bytes` copied into `buffer`, aligned to 8
fn copy_aligned<'a>(buffer: &'a mut Vec<u64>, bytes: &[u8]) -> &'a mut [u8] {
    let words = bytes.len().div_ceil(8);
    if buffer.len() < words {
        buffer.resize(words, 0);
    }
    let copy = &mut bytemuck::cast_slice_mut::<u64, u8>(buffer)[..bytes.len()];
    copy.copy_from_slice(bytes);
    copy
}

impl Source {
    /// Whether our table of the messages' symbols has the publisher's symbol `index`, and no symbol of the publisher
    /// is partly filled there
    #[inline]
    fn known(&self, index: u64) -> bool {
        self.partly.is_empty() && self.symbols.ours.get(index as usize).is_some_and(|id| id.is_defined())
    }

    /// Our ID of a symbol of the publisher, by the map of its field: `UNDEFINED` if its Symbol frame didn't come, or
    /// our tables don't read its table
    fn our_symbol(&self, map: Map, index: SymbolId) -> SymbolId {
        let symbols = match map {
            Map::None => return SymbolId::UNDEFINED,
            Map::Main => &self.symbols,
            Map::Table(m) => &self.ref_maps[m as usize].symbols,
        };
        symbols.ours.get(index.0 as usize).copied().unwrap_or(SymbolId::UNDEFINED)
    }

    /// The [`IdMap::same`] of a map: 0 for none
    fn same_of(&self, map: Map) -> u64 {
        match map {
            Map::None => 0,
            Map::Main => self.symbols.same,
            Map::Table(m) => self.ref_maps[m as usize].symbols.same,
        }
    }

    /// The [`FieldMaps::same`] of each name, after a map grew or a name was mapped
    fn refresh_same(&mut self) {
        for n in 0..self.name_maps.len() {
            for f in 0..self.name_maps[n].maps.len() {
                let same = self.same_of(self.name_maps[n].maps[f]);
                self.name_maps[n].same[f] = same;
            }
            let fields = &mut self.name_maps[n];
            for id in &mut fields.ids {
                id.same = fields.same[id.field as usize];
            }
        }
    }

    /// The IDs of the publisher's symbols in our table of the messages' symbols (`map` `None`) or of a `RefMap`, and
    /// those received partly filled
    fn symbols_of(&mut self, map: Option<usize>) -> (&mut IdMap, &mut HashMap<u64, u32>) {
        match map {
            None => (&mut self.symbols, &mut self.partly),
            Some(m) => {
                let map = &mut self.ref_maps[m];
                (&mut map.symbols, &mut map.partly)
            }
        }
    }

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
            tables: RefCell::default(),
            buffers: RefCell::default(),
            names: Vec::new(),
            latency: None,
            read_ticks: Cell::new(0),
            locals: RefCell::default(),
            received: Cell::new(0),
            dropped: Cell::new(0),
            gaps: Cell::new(0),
            conflated: Cell::new(0),
            heartbeats: Cell::new(0),
            translated: Cell::new(0),
            track_keys: false,
        }
    }

    /// The IDs of a message whose fields are all in its struct are compared in one loop, unless the publisher's struct
    /// is smaller than ours (an older version): then those that it has, as `all_symbol_ids` reads them
    #[test]
    fn same_ids_of_the_struct() {
        let info = <nodenative_core::MainSymbol as nodenative_core::Record>::INFO;
        let symbols = info;
        let places = [
            SymbolIdPlace { offset: 8, count: 1, array: None, symbols },
            SymbolIdPlace { offset: 16, count: 2, array: None, symbols },
        ];
        let mut fields = FieldMaps::new(vec![Map::Main, Map::Main], &places);
        assert_eq!((fields.ids.len(), fields.ids_end), (3, 32));
        fields.same = vec![3, 2];
        for id in &mut fields.ids {
            id.same = fields.same[id.field as usize];
        }
        let record = |ids: [u64; 3]| -> Vec<u8> {
            [7, ids[0], ids[1], ids[2]].iter().flat_map(|id| id.to_ne_bytes()).collect()
        };
        let same = |record: &[u8]| fields.same_ids(info, &places, record, record.len() as u32);
        let undefined = SymbolId::UNDEFINED.0;
        assert!(same(&record([2, 1, undefined])), "below the same of each field, or UNDEFINED");
        assert!(!same(&record([3, 1, 1])), "3 is not below 3");
        assert!(!same(&record([0, 1, 2])), "the last ID of the fixed array");
        assert!(same(&record([2, 5, 5])[..16]), "an older publisher: the field it has");
        assert!(!same(&record([4, 0, 0])[..16]));
        let in_arrays = [SymbolIdPlace { array: Some(0), ..places[0] }];
        assert_eq!(
            FieldMaps::new(vec![Map::Main], &in_arrays).ids_end,
            u32::MAX,
            "elements: by their places"
        );
    }

    /// Each field gets the `same` of its map: the table of the messages' symbols, another table, or 0 without one
    #[test]
    fn the_same_of_each_field() {
        let symbols = <nodenative_core::MainSymbol as nodenative_core::Record>::INFO;
        let place = |offset| SymbolIdPlace { offset, count: 1, array: None, symbols };
        let mut source = Source::default();
        source.symbols.same = 3;
        source.ref_maps.push(RefMap::new(0, None));
        source.ref_maps[0].symbols.same = 5;
        let places = [place(0), place(8), place(16)];
        source.name_maps.push(FieldMaps::new(vec![Map::Main, Map::Table(0), Map::None], &places));
        source.refresh_same();
        let fields = &source.name_maps[0];
        assert_eq!(fields.same, [3, 5, 0]);
        assert_eq!(fields.ids.iter().map(|id| id.same).collect::<Vec<_>>(), [3, 5, 0]);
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
