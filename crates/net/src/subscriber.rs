//! `TcpSubscriber`: connects to a `TcpPublisher`, and publishes the messages it receives

use std::cell::{Cell, RefCell};
use std::fmt;
use std::io::{ErrorKind, Read};
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nodenative_config::{Kind, duration};
use nodenative_core::latency::{LatencyRecorder, cpu_ticks};
use nodenative_core::{Dispatcher, PublishError, RawPublisher, RawRecord, RecordInfo, SymbolId, SymbolStore};
use nodenative_engine::{Node, NodeContext, NodeResult};
use rustls::ClientConnection;
use serde::Deserialize;
use serde::de::IgnoredAny;
use socket2::{Domain, Protocol, Socket, Type};
use tracing::{error, info, warn};

use crate::params::{address, one_second, params, require_thread, symbol_store};
use crate::publisher::describe;
use crate::tls::{self, ClientTls};
use crate::wire::{self, CONFLATED, Frame, WireError};

/// The first size of the buffer of a connection; it doubles for a larger frame
const BUFFER: usize = 1 << 20;
/// The largest name number of a publisher
const MAX_NAMES: u32 = 1 << 16;
/// Symbol indexes of a publisher: a vector maps them to ours
const MAX_SYMBOLS: u64 = 1 << 24;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Params {
    #[serde(rename = "connect")]
    _connect: IgnoredAny,
    #[serde(rename = "messages")]
    _messages: IgnoredAny,
    #[serde(rename = "symbols", default)]
    _symbols: Option<IgnoredAny>,
    #[serde(rename = "latency", default)]
    _latency: Option<IgnoredAny>,
    #[serde(rename = "tls", default)]
    _tls: Option<IgnoredAny>,
    #[serde(default = "one_second", deserialize_with = "duration::deserialize")]
    reconnect: Duration,
    #[serde(default = "five_seconds", deserialize_with = "duration::deserialize")]
    timeout: Duration,
}

fn five_seconds() -> Duration {
    Duration::from_secs(5)
}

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

/// Connects to a `TcpPublisher` at `connect`, again `reconnect` after a loss, and publishes the messages of the names of
/// `messages` it receives, on its thread. See `doc/network.md`.
///
/// What it checks: the type of each name (its ID and arrays; another version is converted), each record (its arrays
/// inside it, and within the capacities of the name), and the sequence of the messages (`gaps()` counts those lost).
///
/// With `symbols`, the type of a table, the symbols that the publisher sends go into that table, and each message is
/// published with the ID of its symbol there. Without, the IDs are published as they come.
///
/// With `latency`, it measures the stage `publish`: from the read of the socket to the publish of each message in it,
/// its subscribers on the thread included.
///
/// With `tls`, it speaks TLS, and checks the publisher's certificate: it must be for the host of `connect` (or
/// `serverName`), within its dates, and signed by one of the authorities of `ca` (or of the system). It counts as
/// connected at the first frames through TLS.
pub struct TcpSubscriber {
    name: String,
    address: SocketAddr,
    tls: Option<ClientTls>,
    symbols: Option<Arc<SymbolStore>>,
    reconnect: Duration,
    timeout: Duration,
    names: Vec<LocalName>,
    latency: Option<Rc<LatencyRecorder>>,
    /// With `latency`: the `cpu_ticks` of the last read of the socket
    read_ticks: Cell<u64>,
    state: RefCell<State>,
    received: Cell<u64>,
    dropped: Cell<u64>,
    gaps: Cell<u64>,
    conflated: Cell<u64>,
    connections: Cell<u64>,
}

/// A name this node publishes
struct LocalName {
    name: String,
    dispatcher: Rc<Dispatcher>,
    publisher: RawPublisher,
}

#[derive(Default)]
struct State {
    connection: Option<Connection>,
    next_attempt: Option<Instant>,
    source: Source,
    /// By name: from the start, a buffer for another version
    locals: Vec<Started>,
}

struct Started {
    /// The version of the dispatchers
    info: &'static RecordInfo,
    /// Holds a record of that version with the capacities of the name
    converted: Vec<u64>,
}

struct Connection {
    socket: Socket,
    phase: Phase,
    tls: Option<Box<ClientConnection>>,
    /// Aligned to 8, as the records in it
    buffer: Vec<u64>,
    filled: usize,
    last_receive: Instant,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// TCP connects
    Connecting,
    /// TCP is connected, until the first frame: the publisher accepts, and with TLS the handshake
    Opening,
    /// From the first frame of the publisher, its Hello: every message it publishes from then on comes. Counted by
    /// `connections()`.
    Connected,
}

/// What a publisher told: its session, names and sequence
#[derive(Default)]
struct Source {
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

impl Node for TcpSubscriber {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let info = ctx.info().clone();
        require_thread(&info, "publishes from a thread of its own")?;
        let params = params(&info);
        let address = address(&params, "connect")?;
        let tls = match params.get("tls") {
            Some(value) => {
                let connect: String = params.get("connect").expect("address() read it").to()?;
                tls::client_config(value, tls::host_of(&connect))?
            }
            None => None,
        };
        let symbols = symbol_store(ctx, &params)?;
        let Params { reconnect, timeout, .. } = params.to()?;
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
        ctx.poll(Self::step);
        Ok(Self {
            name: info.name.clone(),
            address,
            tls,
            symbols,
            reconnect,
            timeout,
            names,
            latency,
            read_ticks: Cell::new(0),
            state: RefCell::default(),
            received: Cell::new(0),
            dropped: Cell::new(0),
            gaps: Cell::new(0),
            conflated: Cell::new(0),
            connections: Cell::new(0),
        })
    }

    fn pre_start_publish(&self) -> NodeResult {
        let mut state = self.state.borrow_mut();
        state.locals = self
            .names
            .iter()
            .map(|local| {
                let (info, capacities) = (local.dispatcher.info(), local.dispatcher.capacities());
                let size = info.required_size(&capacities).expect("the dispatcher checked the capacities");
                Started { info, converted: vec![0; size.div_ceil(8)] }
            })
            .collect();
        state.next_attempt = Some(Instant::now());
        info!("{self}");
        Ok(())
    }

    fn pre_stop_publish(&self) -> NodeResult {
        let mut state = self.state.borrow_mut();
        state.next_attempt = None;
        if state.connection.take().is_some() {
            info!("tcp subscriber {}: disconnected from {}: the node stops", self.name, self.address);
        }
        Ok(())
    }
}

/// What a read of the socket gave
enum Received {
    Nothing,
    /// Bytes, and the whole frames handled
    Frames(u64),
    /// The connection is lost, after the frames handled
    Lost(String, u64),
}

impl TcpSubscriber {
    /// Messages published
    pub fn received(&self) -> u64 {
        self.received.get()
    }

    /// Messages not published: an unknown name, a record that is wrong or too large, a sequence already seen
    pub fn dropped(&self) -> u64 {
        self.dropped.get()
    }

    /// Messages lost: holes in the sequence of the publisher
    pub fn gaps(&self) -> u64 {
        self.gaps.get()
    }

    /// Messages published that were the latest of their name and symbol, sent instead of those missed
    pub fn conflated(&self) -> u64 {
        self.conflated.get()
    }

    /// Whether it is connected now: since the first frame of the publisher, which it sends when it accepts the
    /// connection. From then on, every message it publishes comes.
    pub fn connected(&self) -> bool {
        self.state.borrow().connection.as_ref().is_some_and(|connection| connection.phase == Phase::Connected)
    }

    /// Connections made since the start
    pub fn connections(&self) -> u64 {
        self.connections.get()
    }

    /// One turn of its thread: connects when it is time, and publishes the frames that are there
    fn step(&self) -> bool {
        let mut state = self.state.borrow_mut();
        let now = Instant::now();
        let Some(connection) = &mut state.connection else {
            if state.next_attempt.is_some_and(|at| now >= at) {
                state.next_attempt = None;
                self.connect(&mut state);
                return true;
            }
            return false;
        };
        if connection.phase == Phase::Connecting {
            match Self::connected_now(&connection.socket) {
                Ok(false) => return false,
                Ok(true) => {
                    connection.phase = Phase::Opening; // and with TLS the first message of the handshake now
                    connection.last_receive = now;
                }
                Err(e) => {
                    self.disconnect(&mut state, &e.to_string());
                    return true;
                }
            }
        }
        let opening = connection.phase == Phase::Opening;
        match self.receive(&mut state) {
            Received::Nothing => {
                let connection = state.connection.as_ref().expect("connected");
                if now.duration_since(connection.last_receive) > self.timeout {
                    let why = format!("nothing received for {:?}", self.timeout);
                    self.disconnect(&mut state, &why);
                    return true;
                }
                false
            }
            Received::Frames(frames) => {
                let connection = state.connection.as_mut().expect("connected");
                connection.last_receive = now;
                if opening && frames != 0 {
                    self.opened(connection);
                }
                true
            }
            Received::Lost(why, frames) => {
                let connection = state.connection.as_mut().expect("connected");
                if opening && frames != 0 {
                    self.opened(connection);
                }
                let why = match connection.phase {
                    Phase::Opening if connection.tls.is_some() => format!("TLS handshake failed: {why}"),
                    _ => why,
                };
                self.disconnect(&mut state, &why);
                true
            }
        }
    }

    /// The first frame came: the publisher accepted, and every message it publishes from now on comes
    fn opened(&self, connection: &mut Connection) {
        connection.phase = Phase::Connected;
        self.connections.set(self.connections.get() + 1);
        let tls = connection.tls.as_deref().map(|tls| format!(", TLS {}", describe(tls))).unwrap_or_default();
        info!("tcp subscriber {}: connected to {}{tls}", self.name, self.address);
    }

    fn connect(&self, state: &mut State) {
        let socket = Socket::new(Domain::for_address(self.address), Type::STREAM, Some(Protocol::TCP))
            .and_then(|socket| {
                socket.set_nonblocking(true)?;
                socket.set_tcp_nodelay(true)?;
                Ok(socket)
            });
        let socket = match socket {
            Ok(socket) => socket,
            Err(e) => return self.disconnect(state, &e.to_string()),
        };
        match socket.connect(&self.address.into()) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::WouldBlock || e.raw_os_error() == Some(libc::EINPROGRESS) => {}
            Err(e) => return self.disconnect(state, &e.to_string()),
        }
        let tls = match &self.tls {
            Some(ClientTls { config, server_name }) => {
                match ClientConnection::new(config.clone(), server_name.clone()) {
                    Ok(connection) => Some(Box::new(connection)),
                    Err(e) => return self.disconnect(state, &format!("TLS: {e}")),
                }
            }
            None => None,
        };
        state.connection = Some(Connection {
            socket,
            phase: Phase::Connecting,
            tls,
            buffer: vec![0; BUFFER / 8],
            filled: 0,
            last_receive: Instant::now(),
        });
    }

    /// Whether a connection in progress is made
    fn connected_now(socket: &Socket) -> std::io::Result<bool> {
        if let Some(e) = socket.take_error()? {
            return Err(e);
        }
        match socket.peer_addr() {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == ErrorKind::NotConnected => Ok(false),
            Err(e) => Err(e),
        }
    }

    fn disconnect(&self, state: &mut State, why: &str) {
        if state.connection.take().is_some_and(|connection| connection.phase == Phase::Connected) {
            warn!("tcp subscriber {}: disconnected from {}: {why}", self.name, self.address);
        } else {
            warn!("tcp subscriber {}: can't connect to {}: {why}", self.name, self.address);
        }
        state.next_attempt = Some(Instant::now() + self.reconnect);
    }

    /// Reads the socket, and publishes the whole frames
    fn receive(&self, state: &mut State) -> Received {
        let State { connection, source, locals, .. } = state;
        let connection = connection.as_mut().expect("connected");
        if connection.filled == connection.buffer.len() * 8 {
            // A frame larger than the buffer: room for it, aligned to 8 as the frames in it
            connection.buffer.resize(connection.buffer.len() * 2, 0);
        }
        let bytes: &mut [u8] = bytemuck::cast_slice_mut(&mut connection.buffer);
        let read = match &mut connection.tls {
            None => (&connection.socket).read(&mut bytes[connection.filled..]),
            Some(tls) => read_tls(tls, &connection.socket, &mut bytes[connection.filled..]),
        };
        let count = match read {
            Ok(0) => return Received::Lost("closed by the publisher".into(), 0),
            Ok(count) => count,
            Err(e) if e.kind() == ErrorKind::WouldBlock || e.kind() == ErrorKind::Interrupted => {
                return Received::Nothing;
            }
            Err(e) => return Received::Lost(e.to_string(), 0),
        };
        if self.latency.is_some() {
            self.read_ticks.set(cpu_ticks());
        }
        connection.filled += count;
        if let Some(tls) = &connection.tls
            && tls.alpn_protocol() != Some(tls::PROTOCOL)
        {
            // Before any frame is handled: data comes after the handshake
            return Received::Lost("the publisher doesn't speak nn-engine".into(), 0);
        }
        let mut offset = 0;
        let mut frames = 0;
        let result = loop {
            match wire::read_frame(&bytes[..connection.filled], &mut offset) {
                Ok(Some(frame)) => {
                    if let Err(e) = self.handle(source, locals, frame) {
                        break Err(e);
                    }
                    frames += 1;
                }
                Ok(None) => break Ok(()),
                Err(e) => break Err(e),
            }
        };
        if let Err(e) = result {
            return Received::Lost(format!("wrong data: {e}"), frames);
        }
        // The start of a frame stays: to the start of the buffer, still aligned to 8
        bytes.copy_within(offset..connection.filled, 0);
        connection.filled -= offset;
        Received::Frames(frames)
    }

    fn handle(&self, source: &mut Source, locals: &mut [Started], frame: Frame<'_>) -> Result<(), WireError> {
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
                        "tcp subscriber {}: publisher {}, session {:016x}",
                        self.name, source.publisher, hello.session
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
                    let info = locals[at].info;
                    let same = view.name.type_id == info.id.0
                        && view.name.dims as usize == info.arrays.len()
                        && (info.arrays.is_empty() || view.name.dims_offset == info.dims_offset);
                    if same {
                        remote.local = Some(at);
                    } else if first {
                        error!(
                            "tcp subscriber {}: message {} of publisher {} has type {} version {}, not {info}: not \
                             published",
                            self.name, view.text, source.publisher, view.type_name, view.name.version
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
                    source.symbols[index as usize] = self.add_symbol(table, source, &view);
                }
            }
            wire::Kind::Message => self.handle_message(source, locals, frame)?,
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
                "tcp subscriber {}: symbol {} of publisher {}: {refused}; its messages are dropped, and the next \
                 refused symbols are not logged",
                self.name, header.index, source.publisher
            );
        }
        SymbolId::UNDEFINED
    }

    fn handle_message(
        &self,
        source: &mut Source,
        locals: &mut [Started],
        frame: Frame<'_>,
    ) -> Result<(), WireError> {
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
                warn!("tcp subscriber {}: message {}: {e}", self.name, self.names[at].name);
                drop();
            }
        }
        Ok(())
    }
}

/// `tcp subscriber in (127.0.0.1:9000): messages Books, Quotes; symbols main`
impl fmt::Display for TcpSubscriber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&str> = self.names.iter().map(|local| local.name.as_str()).collect();
        write!(f, "tcp subscriber {} ({}): messages {}", self.name, self.address, names.join(", "))?;
        match &self.symbols {
            Some(table) => write!(f, "; symbols {}", table.info().name),
            None => f.write_str("; symbols as they are"),
        }
    }
}

impl fmt::Debug for TcpSubscriber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TcpSubscriber({})", self.name)
    }
}

/// Plain bytes from TLS: decrypts what the socket has, and sends what TLS has to send (the handshake). Ok(0) at the end
/// of the stream, `WouldBlock` when there is nothing now.
fn read_tls(tls: &mut ClientConnection, mut socket: &Socket, out: &mut [u8]) -> std::io::Result<usize> {
    loop {
        while tls.wants_write() {
            match tls.write_tls(&mut socket) {
                Ok(_) => {}
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        match tls.reader().read(out) {
            Ok(count) => return Ok(count),
            Err(e) if e.kind() == ErrorKind::WouldBlock => {}
            Err(e) => return Err(e),
        }
        if tls.read_tls(&mut socket)? == 0 {
            return Ok(0);
        }
        if let Err(e) = tls.process_new_packets() {
            let _ = tls.write_tls(&mut socket); // the alert, if the socket takes it: the publisher learns why
            return Err(std::io::Error::new(ErrorKind::InvalidData, e));
        }
    }
}
