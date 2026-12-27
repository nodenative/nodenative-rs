//! QUIC on the UDP nodes, as the C++ nodenative has it (`src/engine/NetQuic.cpp`): the messages in DATAGRAM frames
//! (RFC 9221), which are lost rather than sent again, as plain UDP datagrams are; TLS 1.3 with the certificates of
//! `quic`, and the protocol `nn-engine`. The latest values go on streams, which the subscriber opens to ask for them.
//! quinn-proto does no I/O: the node's thread drives it in its step, over the node's own UDP socket, without an async
//! runtime.

use std::io::ErrorKind;
use std::net::{SocketAddr, UdpSocket};
use std::ops::Deref;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use quinn_proto::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use quinn_proto::{
    ClientConfig, Connection, ConnectionHandle, DatagramEvent, Dir, Endpoint, EndpointConfig, Event,
    IdleTimeout, ReadError, ServerConfig, StreamEvent, StreamId, Transmit, TransportConfig, VarInt,
    WriteError,
};

use nodenative_engine::Watched;

use crate::wire;

/// A connection without packets for this time ends: the publisher sends a heartbeat every second
const IDLE_TIMEOUT: Duration = Duration::from_secs(5);
/// Bytes of DATAGRAM frames that a connection keeps until its congestion window lets them go: the frames beyond wait
/// in the node's stream of the subscriber
const DATAGRAM_QUEUE: usize = 64 << 10;
/// Bytes of DATAGRAM frames received that a connection keeps until the node reads them
const DATAGRAM_RECEIVED: usize = 4 << 20;
/// Frames waiting for a subscriber beyond this are dropped (it sees a gap), as a full buffer drops UDP datagrams
const MAX_BACKLOG: usize = 1 << 20;
/// The largest UDP packet
const PACKET: usize = 65536;
/// Packets read in one step, before the other work of the thread
const PACKETS_PER_STEP: usize = 64;
/// Once connected, the subscriber acknowledges at most this often: a packet for many datagrams
const ACK_INTERVAL: Duration = Duration::from_millis(1);
/// Requests of the latest values a subscriber makes at once, each on a stream it opens
const REQUESTS: u32 = 4;
/// What a publisher takes on the stream of a request, which is empty
const REQUEST_WINDOW: u32 = 64 << 10;
/// What a subscriber takes on a stream before it reads it: latest values
const LATEST_WINDOW: u32 = 64 << 20;
/// Bytes of latest values a publisher keeps for a subscriber until it acknowledges them: the node encodes the next
/// part once the connection takes it, and the messages don't wait for all of them
const LATEST_QUEUE: u64 = 1 << 20;

/// The transport of a side: 5 s of idle time, DATAGRAM frames up to 65535 bytes, and the streams that the
/// subscriber opens to ask for the latest values
fn transport(server: bool) -> Arc<TransportConfig> {
    let mut transport = TransportConfig::default();
    transport
        .max_idle_timeout(Some(IdleTimeout::from(VarInt::from_u32(IDLE_TIMEOUT.as_millis() as u32))))
        .datagram_receive_buffer_size(Some(DATAGRAM_RECEIVED))
        .datagram_send_buffer_size(DATAGRAM_QUEUE)
        .max_concurrent_uni_streams(VarInt::from_u32(0));
    if server {
        transport
            .max_concurrent_bidi_streams(VarInt::from_u32(REQUESTS))
            .stream_receive_window(VarInt::from_u32(REQUEST_WINDOW))
            .receive_window(VarInt::from_u32(REQUEST_WINDOW * REQUESTS))
            .send_window(LATEST_QUEUE);
    } else {
        transport
            .max_concurrent_bidi_streams(VarInt::from_u32(0))
            .stream_receive_window(VarInt::from_u32(LATEST_WINDOW))
            .receive_window(VarInt::from_u32(LATEST_WINDOW));
    }
    Arc::new(transport)
}

/// The publisher's side, from its `quic`
pub(crate) fn server_config(tls: Arc<rustls::ServerConfig>) -> Result<Arc<ServerConfig>, String> {
    let crypto = QuicServerConfig::try_from(tls).map_err(|e| e.to_string())?;
    let mut config = ServerConfig::with_crypto(Arc::new(crypto));
    config.transport_config(transport(true));
    Ok(Arc::new(config))
}

/// The subscriber's side, from its `quic`
pub(crate) fn client_config(tls: Arc<rustls::ClientConfig>) -> Result<ClientConfig, String> {
    let crypto = QuicClientConfig::try_from(tls).map_err(|e| e.to_string())?;
    let mut config = ClientConfig::new(Arc::new(crypto));
    config.transport_config(transport(false));
    Ok(config)
}

/// A node's socket and its QUIC endpoint. The socket wakes the node's thread: a `Watched<UdpSocket>`.
struct Io<S> {
    socket: S,
    endpoint: Endpoint,
    /// Of a packet received
    packet: Vec<u8>,
    /// Of the packet a connection sends
    transmit: Vec<u8>,
    /// Packets sent, those the system refused included
    packets_sent: u64,
}

impl<S: Deref<Target = UdpSocket>> Io<S> {
    /// A socket that doesn't wait. With `server`, it accepts connections.
    fn new(socket: S, server: Option<Arc<ServerConfig>>) -> std::io::Result<Self> {
        socket.set_nonblocking(true)?;
        Ok(Self {
            socket,
            endpoint: endpoint(server),
            packet: vec![0; PACKET],
            transmit: Vec::with_capacity(PACKET),
            packets_sent: 0,
        })
    }

    /// Reads the packets that came, at most a few, and gives `each` the events of the endpoint; it may answer with a
    /// packet, in the buffer it gets. The answers of the endpoint itself (to a packet of no connection) are sent.
    /// Returns how many packets came.
    fn receive(
        &mut self,
        now: Instant,
        mut each: impl FnMut(&mut Endpoint, DatagramEvent, &mut Vec<u8>) -> Option<Transmit>,
    ) -> usize {
        let mut read = 0;
        while read < PACKETS_PER_STEP {
            let (size, from) = match self.socket.recv_from(&mut self.packet) {
                Ok(received) => received,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(_) => break, // none (WouldBlock), or an ICMP error of an earlier packet: QUIC copes with losses
            };
            read += 1;
            self.transmit.clear();
            let data = BytesMut::from(&self.packet[..size]);
            let answer = match self.endpoint.handle(now, from, None, None, data, &mut self.transmit) {
                Some(DatagramEvent::Response(transmit)) => Some(transmit),
                Some(event) => each(&mut self.endpoint, event, &mut self.transmit),
                None => None,
            };
            if let Some(transmit) = answer {
                send(&self.socket, transmit.destination, &self.transmit[..transmit.size]);
                self.packets_sent += 1;
            }
        }
        read
    }

    /// What a connection has to do now: its timers, the events between it and the endpoint, then the packets it has to
    /// send
    fn drive(&mut self, handle: ConnectionHandle, connection: &mut Connection, now: Instant) {
        if connection.poll_timeout().is_some_and(|at| at <= now) {
            connection.handle_timeout(now);
        }
        while let Some(event) = connection.poll_endpoint_events() {
            if let Some(event) = self.endpoint.handle_event(handle, event) {
                connection.handle_event(event);
            }
        }
        loop {
            self.transmit.clear();
            let Some(transmit) = connection.poll_transmit(now, 1, &mut self.transmit) else { break };
            send(&self.socket, transmit.destination, &self.transmit[..transmit.size]);
            self.packets_sent += 1;
        }
    }
}

/// An endpoint that finds the size of the path's packets: 1200 bytes at first, up to 1452
fn endpoint(server: Option<Arc<ServerConfig>>) -> Endpoint {
    Endpoint::new(Arc::new(EndpointConfig::default()), server, true, None)
}

/// Sends a packet, without waiting: one the system refuses is lost, and QUIC sends again what must arrive
fn send(socket: &UdpSocket, to: SocketAddr, packet: &[u8]) {
    loop {
        match socket.send_to(packet, to) {
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            _ => return,
        }
    }
}

/// `QUIC, TLS 1.3`, with `, client certificate` when the subscriber has one
fn describe(connection: &Connection) -> String {
    let certificate = connection.crypto_session().peer_identity().is_some();
    format!("QUIC, TLS 1.3{}", if certificate { ", client certificate" } else { "" })
}

/// `rtt 41µs, cwnd 13560, 120 packets sent, 3 lost`
fn stats(connection: &Connection) -> String {
    let stats = connection.stats();
    format!(
        "rtt {:?}, cwnd {}, {} packets sent, {} lost",
        stats.path.rtt, stats.path.cwnd, stats.udp_tx.datagrams, stats.path.lost_packets
    )
}

/// Frames waiting for a connection, sent in DATAGRAM frames as its congestion window lets them go
#[derive(Default)]
struct Outbox {
    /// Bytes of the frames given to the connection, at the start of the stream's `out`
    sent: usize,
    /// The number of the last frame sent in Parts
    part_id: u64,
    /// Bytes of the frame at `sent` already given in Parts: the rest goes in Parts too, whatever the size of the
    /// datagrams is now
    part_sent: u32,
    /// Of a Part frame
    part: Vec<u8>,
}

/// What `Link::send` did
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Sent {
    /// Datagrams given to the connection
    pub(crate) datagrams: u64,
    /// Datagrams dropped: more than `MAX_BACKLOG` bytes waited
    pub(crate) lost: u64,
}

impl Outbox {
    /// Gives the frames of `out` to `give`, whole frames in each datagram of at most `limit` bytes, a larger frame in
    /// Part frames, until `give` takes no more. Beyond `MAX_BACKLOG` bytes waiting, they are dropped. `out` keeps what
    /// waits.
    fn send(&mut self, out: &mut Vec<u8>, limit: usize, mut give: impl FnMut(&[u8]) -> bool) -> Sent {
        let mut done = Sent::default();
        let mut start = self.sent;
        'frames: while start < out.len() {
            let size = wire::frame_size(&out[start..]);
            if self.part_sent != 0 || size > limit {
                let whole = &out[start..start + size];
                if self.part_sent == 0 {
                    self.part_id += 1;
                }
                while (self.part_sent as usize) < whole.len() {
                    self.part.clear();
                    let count = wire::append_part(&mut self.part, self.part_id, whole, self.part_sent, limit);
                    if !give(&self.part) {
                        break 'frames; // the rest of the frame goes from `part_sent`
                    }
                    done.datagrams += 1;
                    self.part_sent += count;
                }
                self.part_sent = 0;
                start += size;
                continue;
            }
            let mut end = start + size;
            while end < out.len() {
                let size = wire::frame_size(&out[end..]);
                if end + size - start > limit {
                    break;
                }
                end += size;
            }
            if !give(&out[start..end]) {
                break;
            }
            done.datagrams += 1;
            start = end;
        }
        self.sent = start;
        let waiting = out.len() - self.sent;
        if waiting == 0 {
            out.clear();
            self.sent = 0;
        } else if waiting > MAX_BACKLOG {
            done.lost = waiting.div_ceil(limit) as u64;
            out.clear();
            self.sent = 0;
            self.part_sent = 0; // a frame in Parts is lost with the rest
        } else if self.sent > MAX_BACKLOG / 4 {
            out.drain(..self.sent);
            self.sent = 0;
        }
        done
    }
}

/// Gives a DATAGRAM frame to the connection, if its queue has room
fn give(connection: &mut Connection, datagram: &[u8]) -> bool {
    let mut datagrams = connection.datagrams();
    datagrams.send_buffer_space() >= datagram.len()
        && datagrams.send(Bytes::copy_from_slice(datagram), false).is_ok()
}

/// The connection of a subscriber, on the publisher's side
pub(crate) struct Link {
    handle: ConnectionHandle,
    connection: Connection,
    address: SocketAddr,
    outbox: Outbox,
    /// Its handshake ended
    ready: bool,
    /// It ended, and was told
    lost: bool,
    /// Streams the subscriber opened, until their request ended
    opened: Vec<StreamId>,
    /// Requests of the latest values that ended: the node answers each on its stream
    requests: Vec<StreamId>,
}

impl Link {
    fn new(handle: ConnectionHandle, connection: Connection, address: SocketAddr) -> Self {
        Self {
            handle,
            connection,
            address,
            outbox: Outbox::default(),
            ready: false,
            lost: false,
            opened: Vec::new(),
            requests: Vec::new(),
        }
    }

    /// The subscriber's address
    pub(crate) fn address(&self) -> SocketAddr {
        self.address
    }

    /// The subscriber asked for the latest values
    pub(crate) fn asked(&self) -> bool {
        !self.requests.is_empty()
    }

    /// The next request of the latest values: the answer goes on its stream
    pub(crate) fn request(&mut self) -> Option<StreamId> {
        self.requests.pop()
    }

    /// Writes to stream `id` what the connection takes now. Returns how many bytes, or why the stream can't take more.
    pub(crate) fn write(&mut self, id: StreamId, data: &[u8]) -> Result<usize, String> {
        match self.connection.send_stream(id).write(data) {
            Ok(count) => Ok(count),
            Err(WriteError::Blocked) => Ok(0),
            Err(WriteError::Stopped(_)) => Err("the subscriber gave it up".into()),
            Err(WriteError::ClosedStream) => Err("its stream ended".into()),
        }
    }

    /// Ends stream `id` after what was written to it
    pub(crate) fn finish(&mut self, id: StreamId) {
        let _ = self.connection.send_stream(id).finish(); // a stream the subscriber gave up: nothing to end
    }

    /// Reads the streams the subscriber opened: a request ends with its stream
    fn read_requests(&mut self) {
        let Self { connection, opened, requests, .. } = self;
        opened.retain(|&id| {
            let mut stream = connection.recv_stream(id);
            let Ok(mut chunks) = stream.read(true) else { return false };
            let ended = loop {
                match chunks.next(usize::MAX) {
                    Ok(Some(_)) => {} // a request says nothing more
                    Ok(None) => break Some(true),
                    Err(ReadError::Blocked) => break None,
                    Err(ReadError::Reset(_)) => break Some(false),
                }
            };
            let _ = chunks.finalize(); // its credit goes with the next packet
            match ended {
                Some(true) => requests.push(id),
                Some(false) => {}
                None => return true,
            }
            false
        });
    }

    /// Bytes of `out` not given to the connection yet
    pub(crate) fn waiting(&self, out: &[u8]) -> usize {
        out.len() - self.outbox.sent
    }

    /// Gives the frames of `out` to the connection, whole frames in each DATAGRAM frame, a larger frame in Part
    /// frames, as many as it takes now. Beyond `MAX_BACKLOG` bytes waiting, they are dropped. `out` keeps what waits.
    pub(crate) fn send(&mut self, out: &mut Vec<u8>) -> Sent {
        let Some(limit) = self.connection.datagrams().max_size() else {
            return Sent::default(); // not before the handshake ended
        };
        let connection = &mut self.connection;
        self.outbox.send(out, limit, |datagram| give(connection, datagram))
    }
}

/// A subscriber connected to the publisher, and the node's state of it once its handshake ended
struct Peer<T> {
    link: Link,
    state: Option<T>,
}

/// What happened to a subscriber
pub(crate) enum Change {
    /// Its handshake ended: `QUIC, TLS 1.3`, and whether it has a certificate
    Ready(String),
    /// It left: why, and the stats of its connection
    Left(String),
    /// Its handshake failed: why
    Refused(String),
}

/// The publisher's side: it listens on its socket, and each subscriber connects to it
pub(crate) struct Server<T, S = Watched<UdpSocket>> {
    io: Io<S>,
    peers: Vec<Peer<T>>,
    /// At most this many connections, the handshakes included
    max_peers: usize,
    /// The first timer of the connections: an idle step reads only the clock
    next_timeout: Option<Instant>,
}

impl<T, S: Deref<Target = UdpSocket>> Server<T, S> {
    /// Accepts at most `max_peers` connections on `socket`
    pub(crate) fn new(socket: S, config: Arc<ServerConfig>, max_peers: usize) -> std::io::Result<Self> {
        Ok(Self { io: Io::new(socket, Some(config))?, peers: Vec::new(), max_peers, next_timeout: None })
    }

    /// The address it listens on
    pub(crate) fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.io.socket.local_addr()
    }

    /// The subscribers that get the messages: their link, and the node's state of them
    pub(crate) fn ready(&mut self) -> impl Iterator<Item = (&mut Link, &mut T)> {
        self.peers.iter_mut().filter_map(|Peer { link, state }| state.as_mut().map(|state| (link, state)))
    }

    /// The first timer of the connections, as the last drive left them
    pub(crate) fn next_timeout(&self) -> Option<Instant> {
        self.next_timeout
    }

    /// Handshakes go on: their packets are read at once
    pub(crate) fn handshaking(&self) -> bool {
        self.peers.iter().any(|peer| !peer.link.ready && !peer.link.lost)
    }

    /// Reads the packets that came, accepts the new connections, and refuses those beyond `max_peers`. Returns
    /// whether any came.
    pub(crate) fn receive(&mut self, now: Instant) -> bool {
        let Self { io, peers, max_peers, .. } = self;
        let read = io.receive(now, |endpoint, event, buffer| match event {
            DatagramEvent::NewConnection(incoming) if peers.len() >= *max_peers => {
                Some(endpoint.refuse(incoming, buffer))
            }
            DatagramEvent::NewConnection(incoming) => {
                let address = incoming.remote_address();
                match endpoint.accept(incoming, now, buffer, None) {
                    Ok((handle, connection)) => {
                        peers.push(Peer { link: Link::new(handle, connection, address), state: None });
                        None
                    }
                    Err(e) => e.response,
                }
            }
            DatagramEvent::ConnectionEvent(handle, event) => {
                if let Some(peer) = peers.iter_mut().find(|peer| peer.link.handle == handle) {
                    peer.link.connection.handle_event(event);
                }
                None
            }
            DatagramEvent::Response(transmit) => Some(transmit),
        });
        read != 0
    }

    /// Sends what the connections have to send: those whose timers are due, all of them when `busy`. Then tells
    /// `change` what happened to each subscriber: `ready` makes the state of one whose handshake ended. The
    /// connections that ended are removed.
    pub(crate) fn drive(
        &mut self,
        now: Instant,
        busy: bool,
        mut ready: impl FnMut() -> T,
        mut change: impl FnMut(SocketAddr, Change),
    ) {
        if !busy && self.next_timeout.is_none_or(|at| now < at) {
            return;
        }
        let io = &mut self.io;
        let mut next_timeout: Option<Instant> = None;
        self.peers.retain_mut(|Peer { link, state }| {
            let due = link.connection.poll_timeout().is_some_and(|at| at <= now);
            if busy || due {
                io.drive(link.handle, &mut link.connection, now);
            }
            while let Some(event) = link.connection.poll() {
                match event {
                    Event::Connected => {
                        link.ready = true;
                        *state = Some(ready());
                        change(link.address, Change::Ready(describe(&link.connection)));
                    }
                    Event::ConnectionLost { reason } if !link.lost => {
                        link.lost = true;
                        *state = None;
                        let why = if link.ready {
                            Change::Left(format!("{reason}; {}", stats(&link.connection)))
                        } else {
                            Change::Refused(reason.to_string())
                        };
                        change(link.address, why);
                    }
                    Event::Stream(StreamEvent::Opened { dir: Dir::Bi }) => {
                        while let Some(id) = link.connection.streams().accept(Dir::Bi) {
                            link.opened.push(id);
                        }
                    }
                    // A subscriber sends no datagram; the node writes the answers when the streams take them
                    _ => {}
                }
            }
            if !link.opened.is_empty() {
                link.read_requests();
            }
            if let Some(at) = link.connection.poll_timeout() {
                next_timeout = Some(next_timeout.map_or(at, |next| next.min(at)));
            }
            !link.connection.is_drained()
        });
        self.next_timeout = next_timeout;
    }

    /// Closes the connections, and sends their close: the subscribers know at once, not after their idle timeout.
    /// Tells `each` the stats of those that were ready.
    pub(crate) fn close(&mut self, now: Instant, mut each: impl FnMut(SocketAddr, String)) {
        for Peer { link, .. } in &mut self.peers {
            if link.ready && !link.lost {
                each(link.address, stats(&link.connection));
            }
            link.connection.close(now, VarInt::from_u32(0), Bytes::from_static(b"the publisher stops"));
            self.io.drive(link.handle, &mut link.connection, now);
        }
        self.peers.clear();
    }
}

/// The subscriber's side: one connection to the publisher at a time
pub(crate) struct Client<S = Watched<UdpSocket>> {
    io: Io<S>,
    config: ClientConfig,
    publisher: SocketAddr,
    server_name: String,
    connection: Option<(ConnectionHandle, Connection)>,
    /// Packets came since the last ones sent: they wait at most `ACK_INTERVAL` for their acknowledgement
    unacknowledged: bool,
    /// When the connection last sent
    last_drive: Instant,
}

impl<S: Deref<Target = UdpSocket>> Client<S> {
    /// To `publisher`, whose certificate is for `server_name`, from `socket`
    pub(crate) fn new(
        socket: S,
        config: ClientConfig,
        publisher: SocketAddr,
        server_name: String,
    ) -> std::io::Result<Self> {
        Ok(Self {
            io: Io::new(socket, None)?,
            config,
            publisher,
            server_name,
            connection: None,
            unacknowledged: false,
            last_drive: Instant::now(),
        })
    }

    /// The address it sends from
    pub(crate) fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.io.socket.local_addr()
    }

    /// A connection is made, or being made
    pub(crate) fn connecting(&self) -> bool {
        self.connection.is_some()
    }

    /// Packets sent, on all of its connections
    pub(crate) fn packets_sent(&self) -> u64 {
        self.io.packets_sent
    }

    /// When it has to send without packets that come: a timer of the connection, or the acknowledgement of those that
    /// came
    pub(crate) fn next_timer(&mut self) -> Option<Instant> {
        let (_, connection) = self.connection.as_mut()?;
        let acknowledgement = self.unacknowledged.then(|| self.last_drive + ACK_INTERVAL);
        [connection.poll_timeout(), acknowledgement].into_iter().flatten().min()
    }

    /// Starts a connection, on a new endpoint: what the last one had is gone. Returns why it can't.
    pub(crate) fn connect(&mut self, now: Instant) -> Result<(), String> {
        self.connection = None;
        self.io.endpoint = endpoint(None);
        let connection = self
            .io
            .endpoint
            .connect(now, self.config.clone(), self.publisher, &self.server_name)
            .map_err(|e| e.to_string())?;
        let (handle, connection) = self.connection.insert(connection);
        self.io.drive(*handle, connection, now);
        self.last_drive = now;
        Ok(())
    }

    /// Reads the packets that came, gives `each` the DATAGRAM frames of the connection, and sends what it has to send:
    /// at once during the handshake, then the acknowledgements at most once every `ACK_INTERVAL`, unless a timer is
    /// due. Returns whether packets came, or why the connection ended.
    pub(crate) fn step(&mut self, now: Instant, mut each: impl FnMut(&[u8])) -> Result<bool, String> {
        let Some((handle, connection)) = &mut self.connection else { return Ok(false) };
        let read = self.io.receive(now, |_, event, _| {
            if let DatagramEvent::ConnectionEvent(from, event) = event
                && from == *handle
            {
                connection.handle_event(event);
            }
            None // of an earlier connection
        });
        if read != 0 {
            self.unacknowledged = true;
            while let Some(datagram) = connection.datagrams().recv() {
                each(&datagram);
            }
        }
        let due = connection.poll_timeout().is_some_and(|at| at <= now);
        let urgent = connection.is_handshaking() || now.duration_since(self.last_drive) >= ACK_INTERVAL;
        if due || (self.unacknowledged && urgent) {
            self.io.drive(*handle, connection, now);
            self.unacknowledged = false;
            self.last_drive = now;
        }
        if read == 0 && !due {
            return Ok(false);
        }
        while let Some(event) = connection.poll() {
            if let Event::ConnectionLost { reason } = event {
                self.connection = None;
                return Err(reason.to_string());
            }
        }
        Ok(read != 0)
    }

    /// Asks the publisher for the latest values: a stream it opens, and ends at once. Returns it; none when the
    /// publisher takes no more requests now.
    pub(crate) fn request(&mut self, now: Instant) -> Option<StreamId> {
        let (handle, connection) = self.connection.as_mut()?;
        let id = connection.streams().open(Dir::Bi)?;
        connection.send_stream(id).finish().ok()?;
        self.io.drive(*handle, connection, now);
        self.last_drive = now;
        Some(id)
    }

    /// Gives `each` what came on stream `id`, in order, until it fails. Returns whether the stream ended, or why it
    /// failed.
    pub(crate) fn read(
        &mut self,
        id: StreamId,
        mut each: impl FnMut(&[u8]) -> Result<(), String>,
    ) -> Result<bool, String> {
        let Some((_, connection)) = &mut self.connection else { return Err("no connection".into()) };
        let mut stream = connection.recv_stream(id);
        let mut chunks = stream.read(true).map_err(|e| e.to_string())?;
        let read = loop {
            match chunks.next(usize::MAX) {
                Ok(Some(chunk)) => {
                    if let Err(why) = each(&chunk.bytes) {
                        break Err(why);
                    }
                }
                Ok(None) => break Ok(true),
                Err(ReadError::Blocked) => break Ok(false),
                Err(ReadError::Reset(code)) => {
                    break Err(format!("the publisher ended the stream: code {code}"));
                }
            }
        };
        let _ = chunks.finalize(); // the credit goes with the next acknowledgement
        read
    }

    /// Reads no more of stream `id`, and tells the publisher at once: it stops sending it
    pub(crate) fn stop(&mut self, id: StreamId, now: Instant) {
        if let Some((handle, connection)) = &mut self.connection {
            let _ = connection.recv_stream(id).stop(VarInt::from_u32(0)); // one that ended: nothing to stop
            self.io.drive(*handle, connection, now);
            self.last_drive = now;
        }
    }

    /// Closes the connection, and sends its close: the publisher knows at once
    pub(crate) fn close(&mut self, now: Instant) {
        if let Some((handle, mut connection)) = self.connection.take() {
            connection.close(now, VarInt::from_u32(0), Bytes::from_static(b"the subscriber stops"));
            self.io.drive(handle, &mut connection, now);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A socket that no thread watches
    struct Plain(UdpSocket);

    impl Deref for Plain {
        type Target = UdpSocket;

        fn deref(&self) -> &UdpSocket {
            &self.0
        }
    }

    /// Message frames of these sizes, multiples of 8
    fn frames(sizes: &[usize]) -> Vec<u8> {
        let mut empty = Vec::new();
        wire::append_message(&mut empty, 1, 0, 0, &[], 0);
        let mut out = Vec::new();
        for (at, &size) in sizes.iter().enumerate() {
            wire::append_message(&mut out, at as u64 + 1, 0, 0, &vec![7; size - empty.len()], 0);
        }
        assert_eq!(out.len(), sizes.iter().sum::<usize>());
        out
    }

    /// The datagrams `send` gives, at most `room`
    fn send(outbox: &mut Outbox, out: &mut Vec<u8>, limit: usize, mut room: usize) -> (Vec<Vec<u8>>, Sent) {
        let mut given = Vec::new();
        let sent = outbox.send(out, limit, |datagram| {
            assert!(datagram.len() <= limit, "{} bytes", datagram.len());
            if room == 0 {
                return false;
            }
            room -= 1;
            given.push(datagram.to_vec());
            true
        });
        (given, sent)
    }

    /// The frames of the datagrams, those in Parts put together, and the number of Parts
    fn received(datagrams: &[Vec<u8>]) -> (Vec<u8>, usize) {
        let (mut frames, mut whole, mut parts) = (Vec::new(), Vec::new(), 0);
        for datagram in datagrams {
            let mut offset = 0;
            let mut start = 0;
            while let Some(frame) = wire::read_frame(datagram, &mut offset).unwrap() {
                if frame.kind == wire::Kind::Part {
                    let piece = frame.part().unwrap();
                    assert_eq!(piece.part.offset as usize, whole.len(), "in order");
                    whole.extend_from_slice(piece.bytes);
                    parts += 1;
                    if whole.len() == piece.part.total as usize {
                        frames.append(&mut whole);
                    }
                } else {
                    frames.extend_from_slice(&datagram[start..offset]);
                }
                start = offset;
            }
        }
        assert!(whole.is_empty(), "no frame left in Parts");
        (frames, parts)
    }

    #[test]
    fn whole_frames_in_each_datagram() {
        let mut outbox = Outbox::default();
        let mut out = frames(&[40, 48, 40, 64]);
        let all = out.clone();
        let (given, sent) = send(&mut outbox, &mut out, 100, 10);
        let sizes: Vec<usize> = given.iter().map(Vec::len).collect();
        assert_eq!(sizes, [88, 40, 64]);
        assert_eq!(sent, Sent { datagrams: 3, lost: 0 });
        assert!(out.is_empty(), "all went");
        assert_eq!(received(&given), (all, 0));
    }

    /// What the connection doesn't take waits for the next send
    #[test]
    fn what_waits_goes_later() {
        let mut outbox = Outbox::default();
        let mut out = frames(&[40, 48, 40]);
        let (mut datagrams, sent) = send(&mut outbox, &mut out, 50, 1);
        assert_eq!(sent.datagrams, 1);
        assert_eq!((outbox.sent, out.len()), (40, 128), "kept");
        out.extend_from_slice(&frames(&[56]));
        let (rest, sent) = send(&mut outbox, &mut out, 50, 10);
        assert_eq!(sent.datagrams, 6, "48, 40, then 56 in 4 Parts of 16 bytes");
        assert!(out.is_empty());
        datagrams.extend(rest);
        let mut all = frames(&[40, 48, 40]);
        all.extend_from_slice(&frames(&[56]));
        assert_eq!(received(&datagrams), (all, 4));
    }

    /// A frame that started in Parts ends in Parts, also when it fits a datagram now: the connection found that the
    /// path takes larger packets than its first 1200 bytes
    #[test]
    fn a_frame_in_parts_ends_in_parts() {
        let mut outbox = Outbox::default();
        let mut out = frames(&[200, 40, 200]);
        let all = out.clone();
        let (mut datagrams, _) = send(&mut outbox, &mut out, 64, 2);
        assert_eq!(outbox.part_sent, 64, "two Parts of 32 bytes");
        let (rest, _) = send(&mut outbox, &mut out, 1000, 10);
        assert_eq!(rest.len(), 2, "the rest in a Part, then the 40 and the next 200 in a datagram");
        datagrams.extend(rest);
        assert_eq!(received(&datagrams), (all, 3));
        assert_eq!((outbox.part_sent, outbox.part_id), (0, 1));
    }

    /// More than 1 MiB waiting is dropped, as a full buffer drops UDP datagrams: counted in datagrams
    #[test]
    fn a_backlog_too_large_is_dropped() {
        let mut outbox = Outbox::default();
        let mut out = frames(&vec![1024; 1024]);
        let (_, sent) = send(&mut outbox, &mut out, 1200, 0);
        assert_eq!(sent, Sent::default(), "1 MiB waits");
        assert_eq!(out.len(), 1 << 20);
        out.extend_from_slice(&frames(&[1024]));
        let (given, sent) = send(&mut outbox, &mut out, 1200, 0);
        assert!(given.is_empty());
        assert_eq!(sent, Sent { datagrams: 0, lost: (1025usize * 1024).div_ceil(1200) as u64 });
        assert!(out.is_empty());
    }

    /// A server of `max_peers` connections, and the client config that trusts its certificate
    fn server(max_peers: usize) -> (Server<(), Plain>, ClientConfig) {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let certified = rcgen::generate_simple_self_signed(["localhost".to_string()]).unwrap();
        let chain = vec![certified.cert.der().clone()];
        let key = rustls::pki_types::PrivatePkcs8KeyDer::from(certified.signing_key.serialize_der());
        let mut tls = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(chain.clone(), key.into())
            .unwrap();
        tls.alpn_protocols = vec![crate::tls::PROTOCOL.to_vec()];
        let socket = Plain(UdpSocket::bind("127.0.0.1:0").unwrap());
        let server = Server::new(socket, server_config(Arc::new(tls)).unwrap(), max_peers).unwrap();
        let mut roots = rustls::RootCertStore::empty();
        roots.add(chain[0].clone()).unwrap();
        let mut tls = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        tls.alpn_protocols = vec![crate::tls::PROTOCOL.to_vec()];
        (server, client_config(Arc::new(tls)).unwrap())
    }

    /// Connections beyond `max_peers` are refused at once: the subscriber knows, and tries again later
    #[test]
    fn connections_beyond_the_limit_are_refused() {
        let (mut server, config) = server(1);
        let address = server.local_addr().unwrap();
        let client = |config: &ClientConfig| {
            let socket = Plain(UdpSocket::bind("127.0.0.1:0").unwrap());
            Client::new(socket, config.clone(), address, "localhost".into()).unwrap()
        };
        let (mut first, mut second) = (client(&config), client(&config));
        let now = Instant::now();
        first.connect(now).unwrap();
        second.connect(now).unwrap();
        let (mut ready, mut refused) = (0, 0);
        let mut second_lost = None;
        let deadline = now + Duration::from_secs(5);
        while second_lost.is_none() || ready == 0 {
            assert!(Instant::now() < deadline, "{ready} ready, {second_lost:?}");
            let now = Instant::now();
            let received = server.receive(now);
            server.drive(
                now,
                received,
                || (),
                |_, change| match change {
                    Change::Ready(_) => ready += 1,
                    Change::Refused(_) | Change::Left(_) => refused += 1,
                },
            );
            first.step(now, |_| {}).unwrap();
            if let Err(why) = second.step(now, |_| {}) {
                second_lost = Some(why);
            }
        }
        assert_eq!((ready, refused, server.peers.len()), (1, 0, 1), "refused before it was a peer");
        assert!(second_lost.as_deref().unwrap().contains("refused"), "{second_lost:?}");
        assert!(first.connecting());
        assert!(!second.connecting());
    }

    /// The frames given are dropped from the start of `out` once more than a quarter of the backlog went
    #[test]
    fn what_went_is_dropped_from_the_start() {
        let mut outbox = Outbox::default();
        let mut out = frames(&vec![1024; 300]);
        let (_, sent) = send(&mut outbox, &mut out, 1024, 257);
        assert_eq!(sent.datagrams, 257);
        assert_eq!((outbox.sent, out.len()), (0, 43 * 1024), "257 KiB went: more than a quarter");
        let (_, sent) = send(&mut outbox, &mut out, 1024, 10);
        assert_eq!((sent.datagrams, outbox.sent, out.len()), (10, 10 * 1024, 43 * 1024));
    }
}
