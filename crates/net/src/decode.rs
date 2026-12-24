//! What the subscribers share: the names they publish, and the frames of a publisher

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::fmt;
use std::rc::Rc;
use std::sync::Arc;

use nodenative_config::Value;
use nodenative_core::latency::{LatencyRecorder, cpu_ticks};
use nodenative_core::{PublishError, RawRecord, RecordInfo, SymbolId, SymbolStore};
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
}

#[derive(Clone, Copy, Default)]
struct RemoteName {
    known: bool,
    /// Index in `names` of the node, `None` for a name it doesn't publish or of another type
    local: Option<usize>,
    /// Of the publisher's struct
    fixed_size: u32,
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
        let names = ctx.raw_publishers(messages)?;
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
                let mut remote = RemoteName { known: true, local: None, fixed_size: view.name.fixed_size };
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
                    let (local, filled) = (source.symbols[index as usize], view.filled());
                    if !local.is_defined() {
                        let local = self.add_symbol(table, source, &view);
                        source.symbols[index as usize] = local;
                        if local.is_defined() && filled < view.symbol.fixed_size {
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
                } else if origin == Origin::Live && source.next_sequence != 0 && last >= source.next_sequence
                {
                    self.gaps.set(self.gaps.get() + last - source.next_sequence + 1);
                    source.lost_up_to = last;
                    source.next_sequence = last + 1;
                }
            }
            wire::Kind::Snapshot => {
                return Err(WireError("a Snapshot frame, which only subscribers send".into()));
            }
        }
        Ok(())
    }

    /// The ID in our table of a symbol of the publisher, added if it is not there; `UNDEFINED` for one of another type,
    /// a wrong record, or a full table
    fn add_symbol(&self, table: &SymbolStore, source: &mut Source, view: &wire::SymbolView<'_>) -> SymbolId {
        let info = table.info();
        let header = &view.symbol;
        let refused = if header.type_id != info.id.0 {
            format!("of another type, version {}, not {info}", header.version)
        } else if !info.check_received(header.fixed_size, view.record) {
            "a record whose arrays go past its end".into()
        } else {
            match table.intern_received(header.fixed_size, view.filled(), view.record, &mut source.symbol_key)
            {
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
        let filled = view.filled();
        let Some(&before) = source.partly.get(&index) else { return };
        if filled <= before || self.add_symbol(table, source, view) != local {
            return;
        }
        if filled < view.symbol.fixed_size {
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
            let size = info.convert_from(remote.fixed_size, record, out);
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
