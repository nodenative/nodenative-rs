//! What the subscribers share: the names they publish, and the frames of a publisher

use std::cell::{Cell, RefCell};
use std::fmt;
use std::rc::Rc;
use std::sync::Arc;

use nodenative_config::{Kind, Value};
use nodenative_core::latency::{LatencyRecorder, cpu_ticks};
use nodenative_core::{Dispatcher, PublishError, RawPublisher, RawRecord, RecordInfo, SymbolId, SymbolStore};
use nodenative_engine::{Node, NodeContext, NodeResult};
use serde::Deserialize;
use tracing::{error, info, warn};

use crate::params::symbol_store;
use crate::wire::{self, CONFLATED, Frame, WireError};

/// The largest name number of a publisher
const MAX_NAMES: u32 = 1 << 16;
/// Symbol indexes of a publisher: a vector maps them to ours
const MAX_SYMBOLS: u64 = 1 << 24;

/// A message name of `messages`: `Quotes: md.Quote`, or `Book: { type: md.Book, version: 2, capacities: [64] }`
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TypeSpec {
    #[serde(rename = "type")]
    type_name: String,
    version: Option<u32>,
    #[serde(default)]
    capacities: Vec<u32>,
}

/// Publishes the messages of the frames it is given, for a subscriber node: checks the type of each name, each record
/// and the sequence of the messages, and counts what it does
pub(crate) struct Decoder {
    /// `tcp subscriber`, for the log
    kind: &'static str,
    name: String,
    symbols: Option<Arc<SymbolStore>>,
    names: Vec<LocalName>,
    latency: Option<Rc<LatencyRecorder>>,
    /// With `latency`: the `cpu_ticks` of the last read of the socket
    read_ticks: Cell<u64>,
    /// By name, from the start
    locals: RefCell<Vec<Started>>,
    pub(crate) received: Cell<u64>,
    pub(crate) dropped: Cell<u64>,
    pub(crate) gaps: Cell<u64>,
    pub(crate) conflated: Cell<u64>,
}

/// A name the node publishes
struct LocalName {
    name: String,
    dispatcher: Rc<Dispatcher>,
    publisher: RawPublisher,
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
    publisher: String,
    /// By the publisher's number
    names: Vec<RemoteName>,
    /// Of the next message, 0 before the first
    next_sequence: u64,
    /// By the publisher's index: the ID in our table, `UNDEFINED` for one not there
    symbols: Vec<SymbolId>,
    /// A received symbol in the version of our table
    symbol_key: Vec<u64>,
    /// A symbol was refused: said once
    refused_symbol: bool,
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
        let Kind::Map(entries) = &messages.kind else {
            return Err(messages.error("messages: a map from message names to their types").into());
        };
        let mut names = Vec::new();
        for entry in entries {
            let spec = match &entry.value.kind {
                Kind::String(type_name) => {
                    TypeSpec { type_name: type_name.clone(), version: None, capacities: Vec::new() }
                }
                _ => entry.value.to()?,
            };
            let type_info = ctx
                .registry()
                .message(&spec.type_name, spec.version)
                .map_err(|e| entry.value.error(e.to_string()))?;
            let (dispatcher, publisher) = ctx.raw_publisher(&entry.key, type_info, &spec.capacities)?;
            names.push(LocalName { name: entry.key.clone(), dispatcher, publisher });
        }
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
        })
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
    pub(crate) fn handle(&self, source: &mut Source, frame: Frame<'_>) -> Result<(), WireError> {
        match frame.kind {
            wire::Kind::Hello => {
                let hello = frame.hello()?;
                if hello.session != source.session {
                    // A new publisher, or the same one started again: its numbers start again
                    *source = Source {
                        session: hello.session,
                        publisher: hello.publisher.into(),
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
                    // again, and only an index without a symbol yet needs the lookup by identity
                    if !source.symbols[index as usize].is_defined() {
                        source.symbols[index as usize] = self.add_symbol(table, source, &view);
                    }
                }
            }
            wire::Kind::Message => self.handle_message(source, frame)?,
            wire::Kind::Heartbeat => {
                let heartbeat = frame.heartbeat()?;
                let last = heartbeat.last_sequence;
                if frame.header.flags & CONFLATED != 0 {
                    // The end of latest values: the messages go on after it
                    source.next_sequence = source.next_sequence.max(last + 1);
                } else if source.next_sequence != 0 && last >= source.next_sequence {
                    self.gaps.set(self.gaps.get() + last - source.next_sequence + 1);
                    source.next_sequence = last + 1;
                }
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
            match table.intern_received(header.fixed_size, view.record, &mut source.symbol_key) {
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

    fn handle_message(&self, source: &mut Source, frame: Frame<'_>) -> Result<(), WireError> {
        let view = frame.message()?;
        let drop = || self.dropped.set(self.dropped.get() + 1);
        let sequence = frame.header.sequence;
        let conflated = frame.header.flags & CONFLATED != 0;
        if !conflated {
            if source.next_sequence != 0 {
                if sequence < source.next_sequence {
                    drop(); // late, or twice
                    return Ok(());
                }
                self.gaps.set(self.gaps.get() + sequence - source.next_sequence);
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
                if let Some(latency) = &self.latency {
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
