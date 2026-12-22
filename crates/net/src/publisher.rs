//! `TcpPublisher`: sends the messages of the names it matches to every subscriber that connects

use std::cell::{Cell, RefCell};
use std::fmt;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nodenative_channel as channel;
use nodenative_config::duration;
use nodenative_core::latency::{LatencyRecorder, cpu_ticks, format_nanos};
use nodenative_core::{SymbolId, SymbolStore};
use nodenative_engine::{Node, NodeContext, NodeResult, NodeRing, RingMessage, RingStart};
use rustls::{ServerConfig, ServerConnection};
use serde::Deserialize;
use serde::de::IgnoredAny;
use tracing::{info, warn};

use crate::params::{
    address, one_second, params, random_session, refuse_later, require_thread, symbol_store,
};
use crate::{tls, wire};

/// Messages taken from the ring in one step, before the sockets
const BATCH: usize = 256;
/// How often new and closed connections are checked
const CHECK: Duration = Duration::from_millis(1);
/// Sent bytes kept at the start of a buffer before they are removed
const KEEP_SENT: usize = 1 << 20;
/// Bytes given to TLS at once: the most of a record
const RECORD: usize = 16 << 10;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Params {
    #[serde(rename = "listen")]
    _listen: IgnoredAny,
    #[serde(rename = "messages")]
    _messages: IgnoredAny,
    #[serde(rename = "symbols", default)]
    _symbols: Option<IgnoredAny>,
    #[serde(rename = "latency", default)]
    _latency: Option<IgnoredAny>,
    #[serde(rename = "tls", default)]
    _tls: Option<IgnoredAny>,
    #[serde(default = "five_seconds", deserialize_with = "duration::deserialize")]
    handshake_timeout: Duration,
    #[serde(default = "default_capacity")]
    capacity: usize,
    #[serde(default = "one_second", deserialize_with = "duration::deserialize")]
    heartbeat: Duration,
    #[serde(default = "default_max_client_buffer")]
    max_client_buffer: usize,
}

fn default_capacity() -> usize {
    4096
}

fn default_max_client_buffer() -> usize {
    64 << 20
}

fn five_seconds() -> Duration {
    Duration::from_secs(5)
}

/// Listens on `listen`, and sends each message of the names of `messages` to every subscriber connected then. See
/// `doc/network.md`.
///
/// The publishers of the messages only put them into a ring of the node; its thread, which publishes none of them,
/// takes them out and writes them to the sockets. A subscriber that doesn't take its bytes has them wait in a buffer of
/// its own; past `maxClientBuffer` it is disconnected, so that it never slows the others.
///
/// With `symbols`, the type of a table, a subscriber gets each symbol before the first message about it, so that it
/// finds the same symbol in its own table. Without, the IDs go as they are.
///
/// With `latency`, it measures the stage `send`: from the publish of a message to its write into the sockets.
///
/// With `tls`, it speaks TLS with each subscriber: nothing goes before the handshake, and a subscriber without one
/// after `handshakeTimeout` is disconnected. With its `clientCa`, a subscriber needs a certificate that one of these
/// authorities signed. `refused_clients()` counts the failed handshakes.
pub struct TcpPublisher {
    name: String,
    address: SocketAddr,
    symbols: Option<Arc<SymbolStore>>,
    heartbeat: Duration,
    max_client_buffer: usize,
    tls: Option<Arc<ServerConfig>>,
    handshake_timeout: Duration,
    ring: NodeRing,
    latency: Option<Rc<LatencyRecorder>>,
    running: RefCell<Option<Running>>,
    port: Cell<u16>,
    sent: Cell<u64>,
    clients: Cell<usize>,
    slow_clients: Cell<u64>,
    refused_clients: Cell<u64>,
}

struct Running {
    reader: channel::Subscriber,
    messages: Vec<RingMessage>,
    listener: TcpListener,
    clients: Vec<Client>,
    session: u64,
    /// Of the last message
    sequence: u64,
    /// A symbol, its arrays compacted
    symbol: Vec<u64>,
    /// With `latency`: the `cpu_ticks` of the publish of each message taken in this step
    starts: Vec<u64>,
    last_send: Instant,
    next_check: Instant,
}

/// A subscriber, and the frames that wait for it
struct Client {
    stream: TcpStream,
    peer: SocketAddr,
    out: Vec<u8>,
    /// Bytes of `out` sent
    sent: usize,
    /// By name of the ring: its Name frame was sent
    names: Vec<bool>,
    /// By symbol of the table: its Symbol frame was sent
    symbols: Vec<bool>,
    /// With `tls`: until its handshake ends, `out` waits
    tls: Option<Box<ServerConnection>>,
    accepted: Instant,
}

impl Node for TcpPublisher {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let info = ctx.info().clone();
        require_thread(&info, "sends from a thread of its own, not one that publishes its messages")?;
        let params = params(&info);
        refuse_later(
            &params,
            &["conflate", "conflateAfter", "fullDisruptorReport", "fullDisruptorInterval"],
        )?;
        let address = address(&params, "listen")?;
        let Params { capacity, heartbeat, max_client_buffer, handshake_timeout, .. } = params.to()?;
        let tls = params.get("tls").map(tls::server_config).transpose()?;
        let messages = params.get("messages").ok_or_else(|| params.error("messages: the names to send"))?;
        let latency = ctx.latency_param("send")?;
        let ring = if latency.is_some() {
            ctx.timed_ring(messages, capacity)?
        } else {
            ctx.ring(messages, capacity)?
        };
        let symbols = symbol_store(ctx, &params)?;
        ctx.poll_input(Self::step);
        Ok(Self {
            name: info.name.clone(),
            address,
            symbols,
            heartbeat,
            max_client_buffer,
            tls,
            handshake_timeout,
            ring,
            latency,
            running: RefCell::new(None),
            port: Cell::new(0),
            sent: Cell::new(0),
            clients: Cell::new(0),
            slow_clients: Cell::new(0),
            refused_clients: Cell::new(0),
        })
    }

    fn pre_start_receive(&self) -> NodeResult {
        let RingStart { reader, messages, timed } = self.ring.take().ok_or("the start gives the ring")?;
        if let Some(long) = messages.iter().find(|message| message.name.len() > usize::from(u16::MAX)) {
            return Err(format!("the message name {}... is longer than 64 KiB", &long.name[..64]).into());
        }
        let listener =
            TcpListener::bind(self.address).map_err(|e| format!("can't listen on {}: {e}", self.address))?;
        listener.set_nonblocking(true)?;
        self.port.set(listener.local_addr()?.port());
        let now = Instant::now();
        *self.running.borrow_mut() = Some(Running {
            reader,
            messages,
            listener,
            clients: Vec::new(),
            session: random_session(),
            sequence: 0,
            symbol: Vec::new(),
            starts: if timed { Vec::with_capacity(BATCH) } else { Vec::new() },
            last_send: now,
            next_check: now,
        });
        info!("{self}");
        Ok(())
    }

    fn stop_receive(&self) -> NodeResult {
        self.step(); // what the publishers put in before they stopped
        if let Some(running) = self.running.borrow_mut().take() {
            for client in &running.clients {
                info!("tcp publisher {}: subscriber {} disconnected: the node stops", self.name, client.peer);
            }
        }
        self.clients.set(0);
        Ok(())
    }
}

impl TcpPublisher {
    /// The port it listens on, once started: the one of `listen`, or the one the system chose for port 0
    pub fn port(&self) -> u16 {
        self.port.get()
    }

    /// Messages taken from the ring
    pub fn sent(&self) -> u64 {
        self.sent.get()
    }

    /// Subscribers connected now
    pub fn clients(&self) -> usize {
        self.clients.get()
    }

    /// Subscribers disconnected because they didn't take their bytes
    pub fn slow_clients(&self) -> u64 {
        self.slow_clients.get()
    }

    /// With `tls`: subscribers whose handshake failed, or didn't end within `handshakeTimeout`
    pub fn refused_clients(&self) -> u64 {
        self.refused_clients.get()
    }

    /// One turn of its thread: the messages of the ring into the buffers of the subscribers, the buffers into the
    /// sockets, then every millisecond the new and closed connections, and a heartbeat when nothing was sent for
    /// `heartbeat`
    fn step(&self) -> bool {
        let mut running = self.running.borrow_mut();
        let Some(running) = running.as_mut() else { return false };
        let Running { reader, messages, clients, sequence, symbol: buffer, starts, .. } = &mut *running;
        let symbols = self.symbols.as_deref();
        let timed = self.latency.is_some();
        let taken = reader.poll(BATCH, |frame| {
            *sequence += 1;
            let mut bytes = frame.bytes;
            if timed {
                let (start, rest) = bytes.split_at(size_of::<u64>());
                starts.push(bytemuck::pod_read_unaligned(start)); // at most BATCH: no allocation
                bytes = rest;
            }
            let (symbol, record) = bytes.split_at(size_of::<SymbolId>());
            let symbol: SymbolId = bytemuck::pod_read_unaligned(symbol);
            for client in clients.iter_mut() {
                let symbol = client.symbol(symbols, symbol, buffer);
                client.encode(frame.kind, &messages[frame.kind as usize], symbol, record, *sequence);
            }
        });
        self.sent.set(self.sent.get() + taken as u64);
        let now = Instant::now();
        let mut busy = taken != 0;
        if now >= running.next_check {
            running.next_check = now + CHECK;
            busy |= self.accept(running);
            busy |= self.check_closed(running);
            busy |= self.check_handshakes(running, now);
            if now.duration_since(running.last_send) >= self.heartbeat {
                for client in &mut running.clients {
                    wire::append_heartbeat(&mut client.out, running.sequence, 0);
                }
                running.last_send = now;
            }
        }
        if self.flush(running) {
            running.last_send = now;
            busy = true;
        }
        if let Some(latency) = &self.latency
            && !running.starts.is_empty()
        {
            let now = cpu_ticks();
            for &start in &running.starts {
                latency.record(now.saturating_sub(start));
            }
            running.starts.clear();
        }
        busy
    }

    /// Writes what waits for each subscriber, as much as its socket takes. Returns whether it sent anything.
    fn flush(&self, running: &mut Running) -> bool {
        let mut sent = false;
        let mut at = 0;
        while at < running.clients.len() {
            let client = &mut running.clients[at];
            let error = match client.handshake(&self.name).and_then(|()| client.write()) {
                Ok(count) => {
                    sent |= count != 0;
                    let pending = client.out.len() - client.sent;
                    if pending > self.max_client_buffer {
                        self.slow_clients.set(self.slow_clients.get() + 1);
                        Some(format!("too slow, {pending} bytes waiting"))
                    } else {
                        None
                    }
                }
                Err(e) => Some(self.failure(client, &e)),
            };
            match error {
                Some(why) => self.drop_client(running, at, &why),
                None => at += 1,
            }
        }
        sent
    }

    fn accept(&self, running: &mut Running) -> bool {
        let mut any = false;
        loop {
            let (stream, peer) = match running.listener.accept() {
                Ok(accepted) => accepted,
                Err(e) if e.kind() == ErrorKind::WouldBlock => return any,
                Err(e) => {
                    warn!("tcp publisher {}: can't accept a subscriber: {e}", self.name);
                    return any;
                }
            };
            any = true;
            if let Err(e) = stream.set_nonblocking(true).and_then(|()| stream.set_nodelay(true)) {
                warn!("tcp publisher {}: subscriber {peer}: {e}", self.name);
                continue;
            }
            let tls = match self.tls.as_ref().map(|config| ServerConnection::new(config.clone())) {
                None => None,
                Some(Ok(connection)) => Some(Box::new(connection)),
                Some(Err(e)) => {
                    warn!("tcp publisher {}: subscriber {peer}: TLS: {e}", self.name);
                    continue;
                }
            };
            let mut out = Vec::new();
            wire::append_hello(&mut out, running.session, &self.name, 0);
            info!(
                "tcp publisher {}: subscriber {peer} connected, from message {}",
                self.name,
                running.sequence + 1
            );
            running.clients.push(Client {
                stream,
                peer,
                out,
                sent: 0,
                names: vec![false; running.messages.len()],
                symbols: Vec::new(),
                tls,
                accepted: Instant::now(),
            });
            self.clients.set(running.clients.len());
        }
    }

    /// Subscribers send nothing: a socket that reads is closed
    fn check_closed(&self, running: &mut Running) -> bool {
        let mut any = false;
        let mut at = 0;
        while at < running.clients.len() {
            let client = &mut running.clients[at];
            match client.read() {
                Ok(true) => {
                    self.drop_client(running, at, "closed by the subscriber");
                    any = true;
                }
                Err(e) => {
                    let why = self.failure(client, &e);
                    self.drop_client(running, at, &why);
                    any = true;
                }
                Ok(false) => at += 1,
            }
        }
        any
    }

    /// Disconnects the subscribers whose TLS handshake didn't end in time
    fn check_handshakes(&self, running: &mut Running, now: Instant) -> bool {
        let mut any = false;
        let mut at = 0;
        while at < running.clients.len() {
            let client = &running.clients[at];
            if client.handshaking() && now.duration_since(client.accepted) > self.handshake_timeout {
                self.refused_clients.set(self.refused_clients.get() + 1);
                let why = format!("no TLS handshake in {}", format_nanos(self.handshake_timeout.as_nanos()));
                self.drop_client(running, at, &why);
                any = true;
            } else {
                at += 1;
            }
        }
        any
    }

    /// Why a subscriber is disconnected: a failure during its TLS handshake counts as refused
    fn failure(&self, client: &Client, error: &std::io::Error) -> String {
        if client.handshaking() {
            self.refused_clients.set(self.refused_clients.get() + 1);
            format!("TLS handshake failed: {error}")
        } else {
            error.to_string()
        }
    }

    fn drop_client(&self, running: &mut Running, at: usize, why: &str) {
        let client = running.clients.remove(at);
        warn!("tcp publisher {}: subscriber {} disconnected: {why}", self.name, client.peer);
        self.clients.set(running.clients.len());
    }
}

impl Client {
    /// The symbol of a message on the wire. With a table, its Symbol frame goes first, the first time: the symbol is
    /// in the table before a message about it goes into the ring. Not one of the table: `NO_SYMBOL`.
    fn symbol(&mut self, table: Option<&SymbolStore>, symbol: SymbolId, buffer: &mut Vec<u64>) -> u64 {
        let Some(table) = table else { return symbol.0 }; // as it is; SymbolId::UNDEFINED is NO_SYMBOL
        let Some(record) = table.get(symbol) else { return wire::NO_SYMBOL };
        let at = symbol.0 as usize; // less than the capacity of the table, which is in memory
        if self.symbols.get(at) != Some(&true) {
            if self.symbols.len() <= at {
                self.symbols.resize(at + 1, false);
            }
            let info = table.info();
            let size = info.compact_size(record.bytes());
            buffer.resize(size.div_ceil(8), 0);
            let out = &mut bytemuck::cast_slice_mut::<u64, u8>(buffer)[..size];
            info.compact(record.bytes(), out);
            wire::append_symbol(&mut self.out, symbol.0, info, out);
            self.symbols[at] = true;
        }
        symbol.0
    }

    /// Appends a message, after the Name frame of its name the first time
    fn encode(&mut self, kind: u32, message: &RingMessage, symbol: u64, record: &[u8], sequence: u64) {
        if !self.names[kind as usize] {
            wire::append_name(&mut self.out, kind, &message.name, message.info);
            self.names[kind as usize] = true;
        }
        wire::append_message(&mut self.out, sequence, kind, symbol, record, 0);
    }

    /// Writes as much as the socket takes; with TLS, after the handshake only. Returns the bytes of `out` written.
    fn write(&mut self) -> std::io::Result<usize> {
        let mut written = 0;
        match &mut self.tls {
            None => {
                while self.sent < self.out.len() {
                    match self.stream.write(&self.out[self.sent..]) {
                        Ok(0) => return Err(ErrorKind::WriteZero.into()),
                        Ok(count) => {
                            self.sent += count;
                            written += count;
                        }
                        Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                        Err(e) if e.kind() == ErrorKind::Interrupted => {}
                        Err(e) => return Err(e),
                    }
                }
            }
            Some(tls) if tls.is_handshaking() => return Ok(0),
            Some(tls) => {
                // A record at a time, once the previous ones are in the socket: rustls never holds more than one
                while send_tls(tls, &mut self.stream)? && self.sent < self.out.len() {
                    let end = self.out.len().min(self.sent + RECORD);
                    let count = tls.writer().write(&self.out[self.sent..end])?;
                    self.sent += count;
                    written += count;
                }
            }
        }
        if self.sent == self.out.len() {
            self.out.clear();
            self.sent = 0;
        } else if self.sent > KEEP_SENT {
            self.out.drain(..self.sent);
            self.sent = 0;
        }
        Ok(written)
    }

    /// With TLS, during the handshake: reads and writes what it needs
    fn handshake(&mut self, node: &str) -> std::io::Result<()> {
        let Some(tls) = &mut self.tls else { return Ok(()) };
        if !tls.is_handshaking() {
            return Ok(());
        }
        if receive_tls(tls, &mut self.stream)? {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        send_tls(tls, &mut self.stream)?;
        if !tls.is_handshaking() {
            let certificate = if tls.peer_certificates().is_some() { ", client certificate" } else { "" };
            info!("tcp publisher {node}: subscriber {}: TLS {}{certificate}", self.peer, describe(tls));
        }
        Ok(())
    }

    /// Subscribers send nothing, except for TLS: whether the subscriber closed the connection
    fn read(&mut self) -> std::io::Result<bool> {
        if let Some(tls) = &mut self.tls {
            return receive_tls(tls, &mut self.stream);
        }
        let mut scratch = [0; 256];
        match self.stream.read(&mut scratch) {
            Ok(0) => Ok(true),
            Ok(_) => Ok(false),
            Err(e) if e.kind() == ErrorKind::WouldBlock || e.kind() == ErrorKind::Interrupted => Ok(false),
            Err(e) => Err(e),
        }
    }

    fn handshaking(&self) -> bool {
        self.tls.as_ref().is_some_and(|tls| tls.is_handshaking())
    }
}

/// Writes what TLS has to send, as much as the socket takes. Returns whether all of it went.
fn send_tls(tls: &mut ServerConnection, stream: &mut TcpStream) -> std::io::Result<bool> {
    while tls.wants_write() {
        match tls.write_tls(stream) {
            Ok(0) => return Err(ErrorKind::WriteZero.into()),
            Ok(_) => {}
            Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(false),
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(true)
}

/// Reads what the socket has for TLS, and drops what the subscriber sends in it. Returns whether it closed.
fn receive_tls(tls: &mut ServerConnection, stream: &mut TcpStream) -> std::io::Result<bool> {
    loop {
        match tls.read_tls(stream) {
            Ok(0) => return Ok(true),
            Ok(_) => {}
            Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(false),
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
        if let Err(e) = tls.process_new_packets() {
            let _ = tls.write_tls(stream); // the alert, if the socket takes it: the subscriber learns why
            return Err(std::io::Error::new(ErrorKind::InvalidData, e));
        }
        let mut scratch = [0; 256];
        loop {
            match tls.reader().read(&mut scratch) {
                Ok(0) => return Ok(true), // close_notify
                Ok(_) => {}
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) => return Err(e),
            }
        }
    }
}

/// `TLSv1_3 TLS13_AES_256_GCM_SHA384`
pub(crate) fn describe(tls: &rustls::CommonState) -> String {
    let version = tls.protocol_version().map_or_else(|| "?".into(), |version| format!("{version:?}"));
    let suite =
        tls.negotiated_cipher_suite().map_or_else(|| "?".into(), |suite| format!("{:?}", suite.suite()));
    format!("{version} {suite}")
}

/// `tcp publisher out (0.0.0.0:9000, port 9000): messages Books, Quotes`
impl fmt::Display for TcpPublisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "tcp publisher {} ({}, port {})", self.name, self.address, self.port())?;
        if let Some(running) = &*self.running.borrow() {
            let names: Vec<&str> = running.messages.iter().map(|message| message.name.as_str()).collect();
            write!(f, ": messages {}", names.join(", "))?;
        }
        match &self.symbols {
            Some(table) => write!(f, "; symbols {}", table.info().name)?,
            None => f.write_str("; symbols as they are")?,
        }
        if self.tls.is_some() {
            f.write_str("; TLS")?;
        }
        Ok(())
    }
}

impl fmt::Debug for TcpPublisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TcpPublisher({})", self.name)
    }
}
