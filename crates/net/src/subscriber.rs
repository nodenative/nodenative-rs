//! `TcpSubscriber`: connects to a `TcpPublisher`, and publishes the messages it receives

use std::cell::{Cell, RefCell};
use std::fmt;
use std::io::{ErrorKind, Read, Write};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use nodenative_config::duration;
use nodenative_core::latency::format_nanos;
use nodenative_engine::{Interest, Node, NodeContext, NodeResult, Watched, Watcher};
use rustls::ClientConnection;
use serde::Deserialize;
use serde::de::IgnoredAny;
use socket2::Socket;
use tracing::{info, warn};

use crate::decode::{Decoder, Origin, Source};
use crate::params::{address, buffer_size, one_second, params, require_thread};
use crate::publisher::describe;
use crate::sockets::{connected, tcp_connect};
use crate::tls::{self, ClientTls};
use crate::wire;

/// The first size of the buffer of a connection; it doubles for a larger frame
const BUFFER: usize = 1 << 20;
/// With `snapshot`: the latest values come within this time, or it says why
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(5);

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
    #[serde(rename = "receiveBuffer", default)]
    _receive_buffer: Option<IgnoredAny>,
    #[serde(default = "one_second", deserialize_with = "duration::deserialize")]
    reconnect: Duration,
    #[serde(default = "five_seconds", deserialize_with = "duration::deserialize")]
    timeout: Duration,
    #[serde(default)]
    snapshot: bool,
}

fn five_seconds() -> Duration {
    Duration::from_secs(5)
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
///
/// With `snapshot`, it asks the publisher for the latest message of each name and symbol after each connect, which it
/// gets after the messages published meanwhile: it publishes a message only if it is newer than the last one of its
/// name and symbol. `snapshots()` counts those received; without one in 5 seconds, it says why.
pub struct TcpSubscriber {
    name: String,
    /// Of its thread: the socket wakes it
    watcher: Watcher,
    address: SocketAddr,
    /// `receiveBuffer`
    receive_buffer: Option<usize>,
    tls: Option<ClientTls>,
    reconnect: Duration,
    timeout: Duration,
    snapshot: bool,
    decoder: Decoder,
    state: RefCell<State>,
    receive_buffer_size: Cell<usize>,
    connections: Cell<u64>,
    snapshots: Cell<u64>,
}

#[derive(Default)]
struct State {
    connection: Option<Connection>,
    next_attempt: Option<Instant>,
    source: Source,
}

struct Connection {
    socket: Watched<Socket>,
    /// What the socket wakes the thread for
    interest: Interest,
    phase: Phase,
    tls: Option<Box<ClientConnection>>,
    /// Aligned to 8, as the records in it
    buffer: Vec<u64>,
    filled: usize,
    last_receive: Instant,
    /// With `snapshot`: the latest values asked for
    request: Request,
}

/// The request of the latest values on a connection
enum Request {
    None,
    /// What is left to send of its Snapshot frame
    ToSend(Vec<u8>),
    /// Sent then, when that many runs of latest values had come
    Sent {
        at: Instant,
        runs: u64,
    },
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

impl Node for TcpSubscriber {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let info = ctx.info().clone();
        require_thread(&info, "publishes from a thread of its own")?;
        let params = params(&info);
        let address = address(&params, "connect")?;
        let receive_buffer = buffer_size(&params, "receiveBuffer")?;
        let tls = match params.get("tls") {
            Some(value) => {
                let connect: String = params.get("connect").expect("address() read it").to()?;
                tls::client_config(value, tls::host_of(&connect), "tls")?
            }
            None => None,
        };
        let Params { reconnect, timeout, snapshot, .. } = params.to()?;
        let mut decoder = Decoder::new(ctx, &params, "tcp subscriber")?;
        if snapshot {
            decoder.track_keys();
        }
        ctx.poll_due(Self::step, Self::next_timer);
        Ok(Self {
            name: info.name.clone(),
            watcher: ctx.watcher(),
            address,
            receive_buffer,
            tls,
            reconnect,
            timeout,
            snapshot,
            decoder,
            state: RefCell::default(),
            receive_buffer_size: Cell::new(0),
            connections: Cell::new(0),
            snapshots: Cell::new(0),
        })
    }

    fn pre_start_publish(&self) -> NodeResult {
        self.decoder.start()?;
        let mut state = self.state.borrow_mut();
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
        self.decoder.received.get()
    }

    /// Messages not published: an unknown name, a record that is wrong or too large, a sequence already seen
    pub fn dropped(&self) -> u64 {
        self.decoder.dropped.get()
    }

    /// Messages lost: holes in the sequence of the publisher
    pub fn gaps(&self) -> u64 {
        self.decoder.gaps.get()
    }

    /// Messages copied to give their `SymbolIdOf` fields our IDs. Those whose fields name only symbols that have the
    /// same ID here as at the publisher are published as they came: a table that only this subscriber fills gets the
    /// publisher's IDs.
    pub fn translated(&self) -> u64 {
        self.decoder.translated.get()
    }

    /// Messages published that were the latest of their name and symbol, sent instead of those missed
    pub fn conflated(&self) -> u64 {
        self.decoder.conflated.get()
    }

    /// Whether it is connected now: since the first frame of the publisher, which it sends when it accepts the
    /// connection. From then on, every message it publishes comes.
    pub fn connected(&self) -> bool {
        self.state.borrow().connection.as_ref().is_some_and(|connection| connection.phase == Phase::Connected)
    }

    /// The receive buffer (SO_RCVBUF) in bytes that the system gave the socket of its latest connection, before it
    /// connected: `receiveBuffer` (Linux doubles it, up to twice `net.core.rmem_max`), or the system's default. macOS
    /// rounds it up to a multiple of a segment when TCP connects, and may raise it as data comes. 0 before the first
    /// attempt.
    pub fn receive_buffer(&self) -> usize {
        self.receive_buffer_size.get()
    }

    /// Connections made since the start
    pub fn connections(&self) -> u64 {
        self.connections.get()
    }

    /// With `snapshot`: the latest values received after a connect
    pub fn snapshots(&self) -> u64 {
        self.snapshots.get()
    }

    /// When the step has work that the socket doesn't bring: the next attempt to connect, the end of `timeout` without
    /// data, and of the time for the latest values asked for. TCP connects: the socket says when.
    fn next_timer(&self) -> Option<Instant> {
        let state = self.state.borrow();
        let Some(connection) = &state.connection else { return state.next_attempt };
        let silent = connection.last_receive + self.timeout;
        match (connection.phase, &connection.request) {
            (Phase::Connecting, _) => None,
            (_, Request::Sent { at, .. }) => Some(silent.min(*at + SNAPSHOT_TIMEOUT)),
            _ => Some(silent),
        }
    }

    /// One turn of its thread: connects when it is time, and publishes the frames that are there. Then the socket
    /// wakes the thread for what the connection waits for.
    fn step(&self) -> bool {
        let busy = self.turn();
        let mut state = self.state.borrow_mut();
        if let Some(connection) = &mut state.connection
            && let Err(e) = connection.watch()
        {
            self.disconnect(&mut state, &format!("can't watch the socket: {e}"));
            return true;
        }
        busy
    }

    fn turn(&self) -> bool {
        let mut state = self.state.borrow_mut();
        let state = &mut *state; // its fields borrowed apart
        let now = Instant::now();
        let Some(connection) = &mut state.connection else {
            if state.next_attempt.is_some_and(|at| now >= at) {
                state.next_attempt = None;
                self.connect(state);
                return true;
            }
            return false;
        };
        if connection.phase == Phase::Connecting {
            match connected(&connection.socket) {
                Ok(false) => return false,
                Ok(true) => {
                    connection.phase = Phase::Opening; // and with TLS the first message of the handshake now
                    connection.last_receive = now;
                    if self.snapshot {
                        let mut frame = Vec::new();
                        wire::append_snapshot(&mut frame);
                        connection.request = Request::ToSend(frame);
                    }
                }
                Err(e) => {
                    self.disconnect(state, &e.to_string());
                    return true;
                }
            }
        }
        if let Err(e) = connection.send_request(now, state.source.latest_runs) {
            self.disconnect(state, &e.to_string());
            return true;
        }
        self.check_request(connection, &state.source, now);
        let opening = connection.phase == Phase::Opening;
        match self.receive(state) {
            Received::Nothing => {
                let connection = state.connection.as_ref().expect("connected");
                if now.duration_since(connection.last_receive) > self.timeout {
                    let why = format!("nothing received for {:?}", self.timeout);
                    self.disconnect(state, &why);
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
                self.disconnect(state, &why);
                true
            }
        }
    }

    /// Whether the latest values asked for came: a run of them ended since the request. Says why after
    /// `SNAPSHOT_TIMEOUT` without them.
    fn check_request(&self, connection: &mut Connection, source: &Source, now: Instant) {
        match connection.request {
            Request::Sent { runs, .. } if source.latest_runs != runs => {
                self.snapshots.set(self.snapshots.get() + 1);
                info!(
                    "tcp subscriber {}: latest values of publisher {} received, up to message {}",
                    self.name, source.publisher, source.latest_up_to
                );
                connection.request = Request::None;
            }
            Request::Sent { at, .. } if now.duration_since(at) > SNAPSHOT_TIMEOUT => {
                warn!(
                    "tcp subscriber {}: no latest values from {} after {}: the TcpPublisher keeps them with snapshot \
                     or conflate",
                    self.name,
                    self.address,
                    format_nanos(SNAPSHOT_TIMEOUT.as_nanos())
                );
                connection.request = Request::None;
            }
            _ => {}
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
        let socket = match tcp_connect(self.address, self.receive_buffer) {
            Ok((socket, size)) => {
                self.receive_buffer_size.set(size);
                socket
            }
            Err(e) => return self.disconnect(state, &e.to_string()),
        };
        // A socket that connected can write
        let socket = match self.watcher.watch(socket, Interest::Write) {
            Ok(socket) => socket,
            Err(e) => return self.disconnect(state, &format!("can't watch the socket: {e}")),
        };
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
            interest: Interest::Write,
            phase: Phase::Connecting,
            tls,
            buffer: vec![0; BUFFER / 8],
            filled: 0,
            last_receive: Instant::now(),
            request: Request::None,
        });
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
        let State { connection, source, .. } = state;
        let connection = connection.as_mut().expect("connected");
        if connection.filled == connection.buffer.len() * 8 {
            // A frame larger than the buffer: room for it, aligned to 8 as the frames in it
            connection.buffer.resize(connection.buffer.len() * 2, 0);
        }
        let bytes: &mut [u8] = bytemuck::cast_slice_mut(&mut connection.buffer);
        let read = match &mut connection.tls {
            None => (&*connection.socket).read(&mut bytes[connection.filled..]),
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
        self.decoder.read_now();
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
                    if let Err(e) = self.decoder.handle(source, frame, Origin::Live) {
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
}

impl Connection {
    /// The socket wakes the thread when it can write, while TCP connects, or something waits to be sent (the request
    /// of the latest values, TLS); and when it can read, once connected
    fn watch(&mut self) -> std::io::Result<()> {
        let sending = matches!(self.request, Request::ToSend(_))
            || self.tls.as_ref().is_some_and(|tls| tls.wants_write());
        let interest = match self.phase {
            Phase::Connecting => Interest::Write,
            _ if sending => Interest::ReadWrite,
            _ => Interest::Read,
        };
        if interest != self.interest {
            self.socket.set_interest(interest)?;
            self.interest = interest;
        }
        Ok(())
    }

    /// Sends what is left of the request of the latest values, as much as the socket takes; with TLS, rustls keeps it
    /// until the handshake ends. Once all of it went, it waits for a run of them that ends after `runs`.
    fn send_request(&mut self, now: Instant, runs: u64) -> std::io::Result<()> {
        let Request::ToSend(rest) = &mut self.request else { return Ok(()) };
        match &mut self.tls {
            Some(tls) => tls.writer().write_all(rest)?,
            None => {
                while !rest.is_empty() {
                    match (&*self.socket).write(rest) {
                        Ok(0) => return Err(ErrorKind::WriteZero.into()),
                        Ok(count) => drop(rest.drain(..count)),
                        Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(()),
                        Err(e) if e.kind() == ErrorKind::Interrupted => {}
                        Err(e) => return Err(e),
                    }
                }
            }
        }
        self.request = Request::Sent { at: now, runs };
        Ok(())
    }
}

/// `tcp subscriber in (127.0.0.1:9000): messages Books, Quotes; symbols main`
impl fmt::Display for TcpSubscriber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "tcp subscriber {} ({}): {}", self.name, self.address, self.decoder)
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
