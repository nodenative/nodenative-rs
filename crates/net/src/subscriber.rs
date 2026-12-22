//! `TcpSubscriber`: connects to a `TcpPublisher`, and publishes the messages it receives

use std::cell::{Cell, RefCell};
use std::fmt;
use std::io::{ErrorKind, Read};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use nodenative_config::duration;
use nodenative_engine::{Node, NodeContext, NodeResult};
use rustls::ClientConnection;
use serde::Deserialize;
use serde::de::IgnoredAny;
use socket2::{Domain, Protocol, Socket, Type};
use tracing::{info, warn};

use crate::decode::{Decoder, Source};
use crate::params::{address, one_second, params, refuse_later, require_thread};
use crate::publisher::describe;
use crate::tls::{self, ClientTls};
use crate::wire;

/// The first size of the buffer of a connection; it doubles for a larger frame
const BUFFER: usize = 1 << 20;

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
    reconnect: Duration,
    timeout: Duration,
    decoder: Decoder,
    state: RefCell<State>,
    connections: Cell<u64>,
}

#[derive(Default)]
struct State {
    connection: Option<Connection>,
    next_attempt: Option<Instant>,
    source: Source,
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

impl Node for TcpSubscriber {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let info = ctx.info().clone();
        require_thread(&info, "publishes from a thread of its own")?;
        let params = params(&info);
        refuse_later(&params, &["receiveBuffer"])?;
        let address = address(&params, "connect")?;
        let tls = match params.get("tls") {
            Some(value) => {
                let connect: String = params.get("connect").expect("address() read it").to()?;
                tls::client_config(value, tls::host_of(&connect))?
            }
            None => None,
        };
        let Params { reconnect, timeout, .. } = params.to()?;
        let decoder = Decoder::new(ctx, &params, "tcp subscriber")?;
        ctx.poll(Self::step);
        Ok(Self {
            name: info.name.clone(),
            address,
            tls,
            reconnect,
            timeout,
            decoder,
            state: RefCell::default(),
            connections: Cell::new(0),
        })
    }

    fn pre_start_publish(&self) -> NodeResult {
        self.decoder.start();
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

    /// Messages published that were the latest of their name and symbol, sent instead of those missed
    pub fn conflated(&self) -> u64 {
        self.decoder.conflated.get()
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
        let State { connection, source, .. } = state;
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
                    if let Err(e) = self.decoder.handle(source, frame) {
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
