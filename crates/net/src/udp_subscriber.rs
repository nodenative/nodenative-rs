//! `UdpSubscriber`: receives the datagrams of `UdpPublisher`s, on a multicast group or an address of the host, and
//! publishes their messages

use std::cell::{Cell, RefCell};
use std::fmt;
use std::io::{ErrorKind, Read};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::time::{Duration, Instant};

use nodenative_config::{ConfigError, Kind, Value, duration};
use nodenative_core::latency::format_nanos;
use nodenative_engine::{Node, NodeContext, NodeResult};
use serde::Deserialize;
use serde::de::IgnoredAny;
use socket2::Socket;
use tracing::{info, warn};

use crate::decode::{Decoder, Origin, Source};
use crate::params::{address, bytes, interface, one_second, params, require_thread};
use crate::quic::{self, Client};
use crate::sockets::{connected, quic_socket, tcp_connect, udp_receiver};
use crate::{tls, wire};

/// Datagrams read in one step, before the other work of the thread
const DATAGRAMS_PER_STEP: usize = 64;
/// The largest UDP datagram, in words: aligned to 8, as the records in it
const BUFFER_WORDS: usize = 65536 / 8;
/// With `recover` or `snapshot`: a recovery that failed is tried again after this time
const RECOVERY_RETRY: Duration = Duration::from_secs(1);
/// A recovery that receives nothing for this time is given up
const RECOVERY_TIMEOUT: Duration = Duration::from_secs(5);
/// The first size of the buffer of a recovery, in words; it doubles for a larger frame
const RECOVERY_WORDS: usize = (64 << 10) / 8;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Params {
    #[serde(rename = "address")]
    _address: IgnoredAny,
    #[serde(rename = "messages")]
    _messages: IgnoredAny,
    #[serde(rename = "symbols", default)]
    _symbols: Option<IgnoredAny>,
    #[serde(rename = "latency", default)]
    _latency: Option<IgnoredAny>,
    #[serde(rename = "interface", default)]
    _interface: Option<IgnoredAny>,
    #[serde(rename = "receiveBuffer", default)]
    _receive_buffer: Option<IgnoredAny>,
    #[serde(rename = "quic", default)]
    _quic: Option<IgnoredAny>,
    #[serde(default)]
    recover: bool,
    #[serde(default)]
    snapshot: bool,
    #[serde(default = "one_second", deserialize_with = "duration::deserialize")]
    reconnect: Duration,
}

/// Receives on `address`, a multicast group it joins or an address of the host, and publishes the messages of the
/// names of `messages` that the datagrams hold, on its thread. See `doc/network.md`.
///
/// It checks what a `TcpSubscriber` checks, for each publisher that sends to it: a publisher is the address its
/// datagrams come from. A message whose Name or Symbol didn't come yet is dropped: they come again with the next
/// announcement of the publisher. `gaps()` counts the messages lost; a datagram that doesn't hold whole and valid
/// frames is counted by `invalid_datagrams()`. A frame in Part frames is read once all its pieces came, in order.
///
/// With `recover`, after a gap it connects to the `recovery` of the publisher, at the address of its datagrams and the
/// port of its Hello, and gets the latest message of each name and symbol. Live messages keep coming meanwhile: a
/// message is published only if it is newer than the last one published of its name and symbol. A recovery that fails
/// is tried again after 1 s; one that receives nothing for 5 s is given up, and tried again. `recoveries()` counts
/// those that ended, `conflated()` the latest values they published.
///
/// With `snapshot`, it gets the latest values the same way at the first Hello of each session of a publisher: it starts
/// with a value of each name and symbol published before it came. `snapshots()` counts them. A publisher without
/// `recovery` has none: the subscriber says so once per session, and goes on.
///
/// With `quic`, the TLS of a `TcpSubscriber` (`true`, or `{ca, cert, key, serverName}`), it connects to the publisher
/// at `address`, which has `quic` too, and gets its frames in DATAGRAM frames. It counts as connected at the first
/// frames: with TLS 1.3, the publisher checks the subscriber's certificate after the subscriber's part of the
/// handshake. A connection that fails or ends is made again after `reconnect` (1 s). The subscriber acknowledges at
/// most once a millisecond: a packet for many datagrams.
///
/// With `latency`, it measures the stage `publish`: from the read of a datagram to the publish of each message in it,
/// its subscribers on the thread included.
pub struct UdpSubscriber {
    name: String,
    address: SocketAddr,
    interface: Option<Ipv4Addr>,
    receive_buffer: Option<usize>,
    recover: bool,
    snapshot: bool,
    /// `recover` or `snapshot`: the step looks after the recoveries
    recovers: bool,
    decoder: Decoder,
    receiving: RefCell<Option<Receiving>>,
    /// With `quic`: the TLS of its connections, and the time between them
    quic: Option<QuicParams>,
    link: RefCell<Option<Link>>,
    port: Cell<u16>,
    invalid_datagrams: Cell<u64>,
    recoveries: Cell<u64>,
    snapshots: Cell<u64>,
    connected: Cell<bool>,
    connections: Cell<u64>,
    packets_sent: Cell<u64>,
}

/// `quic` of a subscriber
struct QuicParams {
    config: quinn_proto::ClientConfig,
    server_name: String,
    reconnect: Duration,
}

/// The connection to a publisher with QUIC, and what it told
struct Link {
    client: Client,
    source: Source,
    /// Of a datagram: aligned to 8, as the records in it
    buffer: Vec<u64>,
    /// When not connecting: the next connection waits until then
    next_attempt: Instant,
}

struct Receiving {
    socket: UdpSocket,
    buffer: Vec<u64>,
    sources: Vec<Sender>,
    /// The index in `sources` of the last datagram's: a publisher sends many in a row
    last: usize,
}

/// A publisher: the address its datagrams come from, what it told, and its recovery
struct Sender {
    address: SocketAddr,
    source: Source,
    /// With `recover` or `snapshot`: the latest values that come after a gap, or at a new session
    recovery: Option<Recovery>,
    /// After a recovery failed: the next one waits until then
    next_attempt: Option<Instant>,
    /// It lost messages, and has no recovery: said once
    told: bool,
}

/// The connection that brings the latest values of a publisher
struct Recovery {
    socket: Socket,
    /// The snapshot of a session, not the recovery of a gap
    snapshot: bool,
    /// Until the connection is made
    connecting: bool,
    /// Of the connect, then of the last bytes received
    last_receive: Instant,
    /// What came and is not handled yet: the start of a frame. Aligned to 8, as the records in it.
    buffer: Vec<u64>,
    filled: usize,
}

impl Node for UdpSubscriber {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let info = ctx.info().clone();
        require_thread(&info, "publishes from a thread of its own")?;
        let params = params(&info);
        let address = address(&params, "address")?;
        let Params { recover, snapshot, reconnect, .. } = params.to()?;
        let quic = match params.get("quic") {
            Some(value) => quic_params(&params, value, address, reconnect)?,
            None => None,
        };
        let interface = interface(&params)?;
        let receive_buffer = bytes(&params, "receiveBuffer", i32::MAX as usize)?;
        let mut decoder = Decoder::new(ctx, &params, "udp subscriber")?;
        if recover || snapshot {
            decoder.track_keys(); // the latest values and the live messages meet
        }
        ctx.poll(if quic.is_some() { Self::step_quic } else { Self::step });
        Ok(Self {
            name: info.name.clone(),
            address,
            interface,
            receive_buffer,
            recover,
            snapshot,
            recovers: recover || snapshot,
            decoder,
            receiving: RefCell::new(None),
            quic,
            link: RefCell::new(None),
            port: Cell::new(0),
            invalid_datagrams: Cell::new(0),
            recoveries: Cell::new(0),
            snapshots: Cell::new(0),
            connected: Cell::new(false),
            connections: Cell::new(0),
            packets_sent: Cell::new(0),
        })
    }

    fn pre_start_publish(&self) -> NodeResult {
        self.decoder.start();
        if let Some(quic) = &self.quic {
            // Any address and port of the host, of the family of the publisher's
            let any = match self.address.ip() {
                IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
            };
            let socket = quic_socket(SocketAddr::new(any, 0), None, self.receive_buffer)
                .map_err(|e| format!("can't open a socket for {}: {e}", self.address))?;
            let client = Client::new(socket, quic.config.clone(), self.address, quic.server_name.clone())?;
            self.port.set(client.local_addr()?.port());
            let now = Instant::now();
            let mut link =
                Link { client, source: Source::default(), buffer: vec![0; BUFFER_WORDS], next_attempt: now };
            self.connect(&mut link, now); // the first attempt, before the start
            *self.link.borrow_mut() = Some(link);
            info!("{self}");
            return Ok(());
        }
        let socket = udp_receiver(self.address, self.interface, self.receive_buffer)
            .map_err(|e| format!("can't receive on {}: {e}", self.address))?;
        self.port.set(socket.local_addr()?.port());
        *self.receiving.borrow_mut() =
            Some(Receiving { socket, buffer: vec![0; BUFFER_WORDS], sources: Vec::new(), last: 0 });
        info!("{self}");
        Ok(())
    }

    fn pre_stop_publish(&self) -> NodeResult {
        self.receiving.borrow_mut().take();
        if let Some(mut link) = self.link.borrow_mut().take() {
            link.client.close(Instant::now()); // the publisher knows at once
            self.packets_sent.set(link.client.packets_sent());
            self.connected.set(false);
        }
        Ok(())
    }
}

/// `quic` of a subscriber: the TLS of its connections, `None` for `false`. A multicast address and an interface are
/// errors with it.
fn quic_params(
    params: &Value,
    value: &Value,
    address: SocketAddr,
    reconnect: Duration,
) -> Result<Option<QuicParams>, ConfigError> {
    if matches!(value.kind, Kind::Bool(false)) {
        return Ok(None); // plain UDP
    }
    if address.ip().is_multicast() {
        let at = params.get("address").unwrap_or(params);
        return Err(at.error("quic: address is the publisher's, not a multicast group"));
    }
    if let Some(value) = params.get("interface") {
        return Err(value.error("interface is for multicast, not quic"));
    }
    // The certificate must be for the host of address, unless serverName says another name
    let text: String = params.get("address").unwrap_or(params).to()?;
    let Some(tls) = tls::client_config(value, tls::host_of(&text), "quic")? else { return Ok(None) };
    for key in ["recover", "snapshot"] {
        if let Some(value) = params.get(key) {
            return Err(value.error(format!("{key} is not there yet with quic")));
        }
    }
    let config = quic::client_config(tls.config).map_err(|e| value.error(format!("quic: {e}")))?;
    Ok(Some(QuicParams { config, server_name: tls.server_name.to_str().into_owned(), reconnect }))
}

impl UdpSubscriber {
    /// The port it receives on, once started: the one of `address`, or the one the system chose for port 0
    pub fn port(&self) -> u16 {
        self.port.get()
    }

    /// Messages published
    pub fn received(&self) -> u64 {
        self.decoder.received.get()
    }

    /// Messages not published: an unknown name, one whose Name or Symbol didn't come yet, a record that is wrong or
    /// too large, a sequence already seen
    pub fn dropped(&self) -> u64 {
        self.decoder.dropped.get()
    }

    /// Messages lost: holes in the sequence of a publisher
    pub fn gaps(&self) -> u64 {
        self.decoder.gaps.get()
    }

    /// Datagrams that didn't hold whole and valid frames
    pub fn invalid_datagrams(&self) -> u64 {
        self.invalid_datagrams.get()
    }

    /// With `recover`: the recoveries that ended, each with all the latest values of its publisher
    pub fn recoveries(&self) -> u64 {
        self.recoveries.get()
    }

    /// With `snapshot`: the latest values received at the start of a session of a publisher
    pub fn snapshots(&self) -> u64 {
        self.snapshots.get()
    }

    /// Latest values published, which recoveries and snapshots brought
    pub fn conflated(&self) -> u64 {
        self.decoder.conflated.get()
    }

    /// Heartbeats received: a publisher had nothing to send for its `heartbeat`, or lost datagrams
    pub fn heartbeats(&self) -> u64 {
        self.decoder.heartbeats.get()
    }

    /// With `quic`: connected to the publisher, which sent the first frames
    pub fn connected(&self) -> bool {
        self.connected.get()
    }

    /// With `quic`: connections made, the first included
    pub fn connections(&self) -> u64 {
        self.connections.get()
    }

    /// With `quic`: packets sent to the publisher, on all connections: the handshakes, and the acknowledgements, at
    /// most one a millisecond once connected
    pub fn packets_sent(&self) -> u64 {
        self.packets_sent.get()
    }

    /// One turn of its thread with `quic`: publishes the messages of the DATAGRAM frames that came, and sends what the
    /// connection has to send. Without a connection, it makes one once `reconnect` passed.
    fn step_quic(&self) -> bool {
        let mut link = self.link.borrow_mut();
        let Some(link) = link.as_mut() else { return false };
        let now = Instant::now();
        if !link.client.connecting() {
            return now >= link.next_attempt && self.connect(link, now);
        }
        let Link { client, source, buffer, .. } = link;
        let bytes: &mut [u8] = bytemuck::cast_slice_mut(buffer);
        let result = client.step(now, |datagram| {
            self.decoder.read_now();
            if !self.connected.get() {
                self.connected.set(true);
                self.connections.set(self.connections.get() + 1);
                info!("udp subscriber {}: connected to {} with QUIC, TLS 1.3", self.name, self.address);
            }
            let Some(copy) = bytes.get_mut(..datagram.len()) else {
                self.invalid_datagrams.set(self.invalid_datagrams.get() + 1);
                return;
            };
            copy.copy_from_slice(datagram); // aligned to 8: the records are read in place
            if !self.handle(source, copy) {
                self.invalid_datagrams.set(self.invalid_datagrams.get() + 1);
            }
        });
        self.packets_sent.set(link.client.packets_sent());
        match result {
            Ok(came) => came,
            Err(why) => {
                self.lost(link, &why, now);
                true
            }
        }
    }

    /// Starts a connection to the publisher. Returns whether it did.
    #[cold]
    fn connect(&self, link: &mut Link, now: Instant) -> bool {
        match link.client.connect(now) {
            Ok(()) => true,
            Err(why) => {
                self.lost(link, &why, now);
                false
            }
        }
    }

    /// The connection failed, or ended: the next one after `reconnect`
    #[cold]
    fn lost(&self, link: &mut Link, why: &str, now: Instant) {
        let reconnect = self.quic.as_ref().map_or(Duration::ZERO, |quic| quic.reconnect);
        let again = format_nanos(reconnect.as_nanos());
        if self.connected.replace(false) {
            warn!(
                "udp subscriber {}: connection to {} lost: {why}; again in {again}",
                self.name, self.address
            );
        } else {
            warn!("udp subscriber {}: can't connect to {}: {why}; again in {again}", self.name, self.address);
        }
        link.next_attempt = now + reconnect;
    }

    /// One turn of its thread: publishes the messages of the datagrams that are there, at most a few; with `recover`
    /// or `snapshot`, those of the recoveries
    fn step(&self) -> bool {
        let mut receiving = self.receiving.borrow_mut();
        let Some(Receiving { socket, buffer, sources, last }) = receiving.as_mut() else { return false };
        let bytes: &mut [u8] = bytemuck::cast_slice_mut(buffer);
        let mut read = 0;
        while read < DATAGRAMS_PER_STEP {
            let (size, from) = match socket.recv_from(bytes) {
                Ok(received) => received,
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => {
                    warn!("udp subscriber {}: can't receive: {e}", self.name);
                    break;
                }
            };
            read += 1;
            self.decoder.read_now();
            if sources.get(*last).is_none_or(|sender| sender.address != from) {
                *last = match sources.iter().position(|sender| sender.address == from) {
                    Some(at) => at,
                    None => {
                        let source = Source::default();
                        sources.push(Sender {
                            address: from,
                            source,
                            recovery: None,
                            next_attempt: None,
                            told: false,
                        });
                        sources.len() - 1
                    }
                };
            }
            if !self.handle(&mut sources[*last].source, &bytes[..size]) {
                self.invalid_datagrams.set(self.invalid_datagrams.get() + 1);
            }
        }
        let mut busy = read != 0;
        if self.recovers {
            for sender in sources.iter_mut() {
                busy |= match sender.recovery {
                    Some(_) => self.go_on(sender),
                    None if self.due(&sender.source) => self.start_recovery(sender),
                    None => false,
                };
            }
        }
        busy
    }

    /// Whether the latest values of a publisher are due: with `snapshot`, at a new session; with `recover`, after a gap
    /// since its latest values
    fn due(&self, source: &Source) -> bool {
        (self.snapshot && source.snapshot_due) || (self.recover && source.lost_up_to > source.latest_up_to)
    }

    /// The latest values of a publisher are due: connects to its recovery, unless one failed less than
    /// `RECOVERY_RETRY` ago. Returns whether it did.
    #[cold]
    fn start_recovery(&self, sender: &mut Sender) -> bool {
        let Sender { address, source, recovery, next_attempt, told } = sender;
        let snapshot = self.snapshot && source.snapshot_due;
        if source.recovery_port == 0 {
            if snapshot {
                warn!(
                    "udp subscriber {}: publisher {} keeps no latest values (no recovery): no snapshot",
                    self.name, source.publisher
                );
                source.snapshot_due = false;
            } else if !*told && !source.publisher.is_empty() {
                // Not before its Hello, which gives the port
                warn!(
                    "udp subscriber {}: messages of publisher {} lost up to {}: it keeps no latest values (no \
                     recovery)",
                    self.name, source.publisher, source.lost_up_to
                );
                *told = true;
            }
            return false;
        }
        let now = Instant::now();
        if next_attempt.is_some_and(|at| now < at) {
            return false;
        }
        let mut from = *address;
        from.set_port(source.recovery_port);
        let socket = match tcp_connect(from) {
            Ok(socket) => socket,
            Err(e) => {
                warn!("udp subscriber {}: recovery from {from}: {e}", self.name);
                *next_attempt = Some(now + RECOVERY_RETRY);
                return false;
            }
        };
        if snapshot {
            info!(
                "udp subscriber {}: gets the latest values of publisher {} from {from}",
                self.name, source.publisher
            );
        } else {
            info!(
                "udp subscriber {}: messages of publisher {} lost up to {}: gets the latest values from {from}",
                self.name, source.publisher, source.lost_up_to
            );
        }
        source.recovered = false;
        *recovery = Some(Recovery {
            socket,
            snapshot,
            connecting: true,
            last_receive: now,
            buffer: vec![0; RECOVERY_WORDS],
            filled: 0,
        });
        true
    }

    /// Goes on with the recovery of a publisher: until its connection is made, then reads what came. Ends it once the
    /// latest values came, or why it failed. Returns whether it did anything.
    fn go_on(&self, sender: &mut Sender) -> bool {
        let Sender { source, recovery, next_attempt, .. } = sender;
        let Some(connection) = recovery else { return false };
        let now = Instant::now();
        let why = match connection.step(&self.decoder, source, now) {
            Ok(_) if source.recovered => {
                info!(
                    "udp subscriber {}: latest values of publisher {} received, up to message {}",
                    self.name, source.publisher, source.latest_up_to
                );
                if connection.snapshot {
                    source.snapshot_due = false;
                    self.snapshots.set(self.snapshots.get() + 1);
                } else {
                    self.recoveries.set(self.recoveries.get() + 1);
                }
                *recovery = None;
                return true;
            }
            Ok(true) => return true,
            Ok(false) if now.duration_since(connection.last_receive) <= RECOVERY_TIMEOUT => return false,
            Ok(false) => format!("nothing received for {}", format_nanos(RECOVERY_TIMEOUT.as_nanos())),
            Err(why) => why,
        };
        warn!("udp subscriber {}: recovery from publisher {} failed: {why}", self.name, source.publisher);
        *recovery = None;
        *next_attempt = Some(now + RECOVERY_RETRY);
        true
    }

    /// Handles the frames of a datagram. Returns whether they were whole and valid.
    fn handle(&self, source: &mut Source, datagram: &[u8]) -> bool {
        let mut offset = 0;
        loop {
            match wire::read_frame(datagram, &mut offset) {
                Ok(Some(frame)) => {
                    if self.decoder.handle(source, frame, Origin::Live).is_err() {
                        return false;
                    }
                }
                Ok(None) => return offset == datagram.len(),
                Err(_) => return false,
            }
        }
    }
}

impl Recovery {
    /// Connects, then reads what came, and handles its whole frames up to the Heartbeat that ends the latest values.
    /// Returns whether anything came, or why it failed.
    fn step(&mut self, decoder: &Decoder, source: &mut Source, now: Instant) -> Result<bool, String> {
        if self.connecting {
            if !connected(&self.socket).map_err(|e| e.to_string())? {
                return Ok(false);
            }
            self.connecting = false;
        }
        if self.filled == self.buffer.len() * 8 {
            // A frame larger than the buffer: room for it, aligned to 8 as the frames in it
            self.buffer.resize(self.buffer.len() * 2, 0);
        }
        let bytes: &mut [u8] = bytemuck::cast_slice_mut(&mut self.buffer);
        let count = match (&self.socket).read(&mut bytes[self.filled..]) {
            Ok(0) => return Err("closed by the publisher".into()),
            Ok(count) => count,
            Err(e) if e.kind() == ErrorKind::WouldBlock || e.kind() == ErrorKind::Interrupted => {
                return Ok(false);
            }
            Err(e) => return Err(e.to_string()),
        };
        self.filled += count;
        self.last_receive = now;
        let wrong = |e: wire::WireError| format!("wrong data: {e}");
        let mut offset = 0;
        while !source.recovered
            && let Some(frame) = wire::read_frame(&bytes[..self.filled], &mut offset).map_err(wrong)?
        {
            decoder.handle(source, frame, Origin::Recovery).map_err(wrong)?;
        }
        // The start of a frame stays: to the start of the buffer, still aligned to 8
        bytes.copy_within(offset..self.filled, 0);
        self.filled -= offset;
        Ok(true)
    }
}

/// `udp subscriber in (239.1.1.1:9001, interface 10.0.0.5): messages Books, Quotes; symbols main`
impl fmt::Display for UdpSubscriber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "udp subscriber {} ({}", self.name, self.address)?;
        if let Some(interface) = self.interface {
            write!(f, ", interface {interface}")?;
        }
        write!(f, ", port {}", self.port())?;
        if self.quic.is_some() {
            f.write_str(", quic")?;
        }
        if self.recover {
            f.write_str(", recover")?;
        }
        if self.snapshot {
            f.write_str(", snapshot")?;
        }
        write!(f, "): {}", self.decoder)
    }
}

impl fmt::Debug for UdpSubscriber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "UdpSubscriber({})", self.name)
    }
}
