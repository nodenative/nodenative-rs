//! `UdpSubscriber`: receives the datagrams of `UdpPublisher`s, on a multicast group or an address of the host, and
//! publishes their messages

use std::cell::{Cell, RefCell};
use std::fmt;
use std::io::{ErrorKind, Read};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::time::{Duration, Instant};

use nodenative_config::{ConfigError, Kind, Value, duration};
use nodenative_core::latency::format_nanos;
use nodenative_engine::{Interest, Node, NodeContext, NodeResult, Watched, Watcher};
use quinn_proto::StreamId;
use serde::Deserialize;
use serde::de::IgnoredAny;
use socket2::Socket;
use tracing::{info, warn};

use crate::decode::{Decoder, Origin, Source};
use crate::params::{address, buffer_size, interface, one_second, params, require_thread};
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
/// most once a millisecond: a packet for many datagrams. With `recover` or `snapshot` it asks for the latest values on
/// a stream of the connection; `snapshot` at each connection, also to the same session of the publisher.
///
/// With `latency`, it measures the stage `publish`: from the read of a datagram to the publish of each message in it,
/// its subscribers on the thread included.
pub struct UdpSubscriber {
    name: String,
    /// Of its thread: its socket, and the connection of a recovery, wake it
    watcher: Watcher,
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
    /// With `recover` or `snapshot`: its latest values, on a stream of the connection
    latest: Latest<StreamId>,
}

struct Receiving {
    socket: Watched<UdpSocket>,
    buffer: Vec<u64>,
    sources: Vec<Sender>,
    /// The index in `sources` of the last datagram's: a publisher sends many in a row
    last: usize,
}

/// A publisher: the address its datagrams come from, what it told, and its latest values
struct Sender {
    address: SocketAddr,
    source: Source,
    /// With `recover` or `snapshot`: on a connection to its `recovery`
    latest: Latest<Tcp>,
}

/// With `recover` or `snapshot`: the latest values of a publisher, which come after a gap, or at a new session
struct Latest<From> {
    /// They are coming
    recovery: Option<Recovery<From>>,
    /// After a recovery failed: the next one waits until then
    next_attempt: Option<Instant>,
    /// It lost messages, and has no recovery: said once
    told: bool,
}

impl<From> Default for Latest<From> {
    fn default() -> Self {
        Self { recovery: None, next_attempt: None, told: false }
    }
}

/// The latest values of a publisher, coming `from` a TCP connection to its `recovery`, or a stream of the QUIC
/// connection
struct Recovery<From> {
    from: From,
    /// The snapshot of a session, not the recovery of a gap
    snapshot: bool,
    /// Of the start, then of the last bytes received
    last_receive: Instant,
    /// What came and is not handled yet: the start of a frame. Aligned to 8, as the records in it.
    buffer: Vec<u64>,
    filled: usize,
}

/// The connection to the `recovery` of a publisher
struct Tcp {
    /// Watched for Write until it connects, then for Read
    socket: Watched<Socket>,
    /// Until the connection is made
    connecting: bool,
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
        let receive_buffer = buffer_size(&params, "receiveBuffer")?;
        let mut decoder = Decoder::new(ctx, &params, "udp subscriber")?;
        if recover || snapshot {
            decoder.track_keys(); // the latest values and the live messages meet
        }
        let step = if quic.is_some() { Self::step_quic } else { Self::step };
        ctx.poll_due(step, Self::next_timer);
        Ok(Self {
            name: info.name.clone(),
            watcher: ctx.watcher(),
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
        self.decoder.start()?;
        if let Some(quic) = &self.quic {
            // Any address and port of the host, of the family of the publisher's
            let any = match self.address.ip() {
                IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
            };
            let socket = quic_socket(SocketAddr::new(any, 0), None, self.receive_buffer)
                .and_then(|socket| self.watcher.watch(socket, Interest::Read))
                .map_err(|e| format!("can't open a socket for {}: {e}", self.address))?;
            let client = Client::new(socket, quic.config.clone(), self.address, quic.server_name.clone())?;
            self.port.set(client.local_addr()?.port());
            let now = Instant::now();
            let buffer = vec![0; BUFFER_WORDS];
            let mut link = Link {
                client,
                source: Source::default(),
                buffer,
                next_attempt: now,
                latest: Latest::default(),
            };
            self.connect(&mut link, now); // the first attempt, before the start
            *self.link.borrow_mut() = Some(link);
            info!("{self}");
            return Ok(());
        }
        let socket = udp_receiver(self.address, self.interface, self.receive_buffer)
            .and_then(|socket| self.watcher.watch(socket, Interest::Read))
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

    /// Messages copied to give their `SymbolIdOf` fields our IDs. Those whose fields name only symbols that have the
    /// same ID here as at the publisher are published as they came: a table that only this subscriber fills gets the
    /// publisher's IDs.
    pub fn translated(&self) -> u64 {
        self.decoder.translated.get()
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

    /// When the step has work that the sockets don't bring: the end of the time of a recovery, and the next attempt
    /// of one; with `quic`, the next connection, or the timers of the connection
    fn next_timer(&self) -> Option<Instant> {
        let earliest = |due: Option<Instant>, at: Option<Instant>| match (due, at) {
            (Some(due), Some(at)) => Some(due.min(at)),
            (due, at) => due.or(at),
        };
        if let Some(Link { client, source, next_attempt, latest, .. }) = self.link.borrow_mut().as_mut() {
            if !client.connecting() {
                return Some(*next_attempt);
            }
            // The latest values are asked once connected
            let latest = if self.connected.get() { self.latest_timer(source, latest) } else { None };
            return earliest(client.next_timer(), latest);
        }
        let receiving = self.receiving.borrow();
        let sources = receiving.as_ref().map_or(&[][..], |receiving| &receiving.sources);
        sources.iter().map(|sender| self.latest_timer(&sender.source, &sender.latest)).fold(None, earliest)
    }

    /// With `recover` or `snapshot`: when the latest values of a publisher fail without data, or are asked again
    fn latest_timer<From>(&self, source: &Source, latest: &Latest<From>) -> Option<Instant> {
        if !self.recovers {
            return None;
        }
        match &latest.recovery {
            Some(recovery) => Some(recovery.last_receive + RECOVERY_TIMEOUT),
            // Not without a port: that is said once, and the next Hello may give one
            None => latest.next_attempt.filter(|_| source.recovery_port != 0 && self.due(source)),
        }
    }

    /// One turn of its thread with `quic`: publishes the messages of the DATAGRAM frames that came, and sends what the
    /// connection has to send; with `recover` or `snapshot`, asks for the latest values, and publishes them as they
    /// come. Without a connection, it makes one once `reconnect` passed.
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
                // What came between two connections is lost: a snapshot at each, also to the same session
                if !source.publisher.is_empty() {
                    source.snapshot_due = true;
                }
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
            Ok(came) => {
                // Also when packets came: they bring the latest values too
                let recovering = self.recovers && self.connected.get() && self.recover_quic(link, now);
                came || recovering
            }
            Err(why) => {
                self.lost(link, &why, now);
                true
            }
        }
    }

    /// With `quic`, and `recover` or `snapshot`: asks for the latest values when they are due, then publishes them as
    /// they come. Returns whether it did anything.
    fn recover_quic(&self, link: &mut Link, now: Instant) -> bool {
        let Link { client, source, latest, .. } = link;
        if latest.recovery.is_some() {
            let step = |recovery: &mut Recovery<StreamId>, source: &mut Source| {
                recovery.read(client, &self.decoder, source, now)
            };
            let (busy, ended) = self.go_on(source, latest, now, step);
            if let Some(id) = ended {
                client.stop(id, now); // the rest is not read
            }
            return busy;
        }
        if !self.due(source) {
            return false;
        }
        self.start(source, latest, now, |_| match client.request(now) {
            Some(id) => Ok((id, "on its connection".into())),
            None => Err("recovery: the publisher takes no more requests now".into()),
        })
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

    /// The connection failed, or ended: the next one after `reconnect`. The latest values coming on it are lost.
    #[cold]
    fn lost(&self, link: &mut Link, why: &str, now: Instant) {
        if link.latest.recovery.take().is_some() {
            warn!(
                "udp subscriber {}: recovery from publisher {} failed: {why}",
                self.name, link.source.publisher
            );
        }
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
                        sources.push(Sender {
                            address: from,
                            source: Source::default(),
                            latest: Latest::default(),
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
            for Sender { address, source, latest } in sources.iter_mut() {
                busy |= if latest.recovery.is_some() {
                    let now = Instant::now();
                    let step = |recovery: &mut Recovery<Tcp>, source: &mut Source| {
                        recovery.step(&self.decoder, source, now)
                    };
                    self.go_on(source, latest, now, step).0 // a connection that ended is closed
                } else if self.due(source) {
                    self.start(source, latest, Instant::now(), |source| {
                        let mut from = *address;
                        from.set_port(source.recovery_port);
                        let socket = tcp_connect(from, None) // the system's buffers, as C++
                            .and_then(|(socket, _)| self.watcher.watch(socket, Interest::Write)) // until it connects
                            .map_err(|e| format!("recovery from {from}: {e}"))?;
                        Ok((Tcp { socket, connecting: true }, format!("from {from}")))
                    })
                } else {
                    false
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

    /// The latest values of a publisher are due: `open` asks for them, unless a recovery failed less than
    /// `RECOVERY_RETRY` ago. It returns where they come from, and how for the log, or why it can't. Returns whether it
    /// asked.
    #[cold]
    fn start<From>(
        &self,
        source: &mut Source,
        latest: &mut Latest<From>,
        now: Instant,
        open: impl FnOnce(&Source) -> Result<(From, String), String>,
    ) -> bool {
        let snapshot = self.snapshot && source.snapshot_due;
        if source.recovery_port == 0 {
            if snapshot {
                warn!(
                    "udp subscriber {}: publisher {} keeps no latest values (no recovery): no snapshot",
                    self.name, source.publisher
                );
                source.snapshot_due = false;
            } else if !latest.told && !source.publisher.is_empty() {
                // Not before its Hello, which gives the port
                warn!(
                    "udp subscriber {}: messages of publisher {} lost up to {}: it keeps no latest values (no \
                     recovery)",
                    self.name, source.publisher, source.lost_up_to
                );
                latest.told = true;
            }
            return false;
        }
        if latest.next_attempt.is_some_and(|at| now < at) {
            return false;
        }
        let (from, how) = match open(source) {
            Ok(opened) => opened,
            Err(why) => {
                warn!("udp subscriber {}: {why}", self.name);
                latest.next_attempt = Some(now + RECOVERY_RETRY);
                return false;
            }
        };
        if snapshot {
            info!(
                "udp subscriber {}: gets the latest values of publisher {} {how}",
                self.name, source.publisher
            );
        } else {
            info!(
                "udp subscriber {}: messages of publisher {} lost up to {}: gets the latest values {how}",
                self.name, source.publisher, source.lost_up_to
            );
        }
        source.recovered = false;
        latest.recovery =
            Some(Recovery { from, snapshot, last_receive: now, buffer: vec![0; RECOVERY_WORDS], filled: 0 });
        true
    }

    /// Goes on with the recovery of a publisher: `step` handles what came. Ends it once the latest values came, or
    /// why it failed. Returns whether it did anything, and where they came from once it ended.
    fn go_on<From>(
        &self,
        source: &mut Source,
        latest: &mut Latest<From>,
        now: Instant,
        step: impl FnOnce(&mut Recovery<From>, &mut Source) -> Result<bool, String>,
    ) -> (bool, Option<From>) {
        let Some(recovery) = &mut latest.recovery else { return (false, None) };
        let failed = match step(recovery, source) {
            Ok(_) if source.recovered => {
                info!(
                    "udp subscriber {}: latest values of publisher {} received, up to message {}",
                    self.name, source.publisher, source.latest_up_to
                );
                if recovery.snapshot {
                    source.snapshot_due = false;
                    self.snapshots.set(self.snapshots.get() + 1);
                } else {
                    self.recoveries.set(self.recoveries.get() + 1);
                }
                None
            }
            Ok(true) => return (true, None),
            Ok(false) if now.duration_since(recovery.last_receive) <= RECOVERY_TIMEOUT => {
                return (false, None);
            }
            Ok(false) => Some(format!("nothing received for {}", format_nanos(RECOVERY_TIMEOUT.as_nanos()))),
            Err(why) => Some(why),
        };
        if let Some(why) = failed {
            warn!("udp subscriber {}: recovery from publisher {} failed: {why}", self.name, source.publisher);
            latest.next_attempt = Some(now + RECOVERY_RETRY);
        }
        (true, latest.recovery.take().map(|recovery| recovery.from))
    }

    /// For the benches: reads `frames`, aligned to 8, as frames of one publisher, on the node's thread, as it reads
    /// those of a datagram. Returns the nanoseconds; None if they were not whole and valid.
    #[doc(hidden)]
    pub fn time_read(&self, source: &mut BenchSource, frames: &[u8]) -> Option<u64> {
        let start = Instant::now();
        let read = self.handle(&mut source.0, frames);
        let ns = start.elapsed().as_nanos() as u64;
        read.then_some(ns)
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

/// For the benches: what a UdpSubscriber's `time_read` knows of the publisher, from one call to the next
#[doc(hidden)]
#[derive(Default)]
pub struct BenchSource(Source);

impl fmt::Debug for BenchSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BenchSource").finish_non_exhaustive()
    }
}

impl<From> Recovery<From> {
    /// Handles the whole frames that came, up to the Heartbeat that ends the latest values. The start of a frame stays.
    fn handle(&mut self, decoder: &Decoder, source: &mut Source) -> Result<(), String> {
        let bytes: &mut [u8] = bytemuck::cast_slice_mut(&mut self.buffer);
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
        Ok(())
    }
}

/// Room for at least `size` bytes after the `filled` ones: the buffer doubles for a frame larger than it, aligned to 8
/// as the frames in it
fn room(buffer: &mut Vec<u64>, filled: usize, size: usize) -> &mut [u8] {
    while filled + size > buffer.len() * 8 {
        buffer.resize(buffer.len() * 2, 0);
    }
    let bytes: &mut [u8] = bytemuck::cast_slice_mut(buffer);
    &mut bytes[filled..]
}

impl Recovery<Tcp> {
    /// Connects, then reads what came, and handles its whole frames up to the Heartbeat that ends the latest values.
    /// Returns whether anything came, or why it failed.
    fn step(&mut self, decoder: &Decoder, source: &mut Source, now: Instant) -> Result<bool, String> {
        if self.from.connecting {
            if !connected(&self.from.socket).map_err(|e| e.to_string())? {
                return Ok(false);
            }
            self.from.connecting = false;
            self.from
                .socket
                .set_interest(Interest::Read)
                .map_err(|e| format!("can't watch the socket: {e}"))?;
        }
        let count = match (&*self.from.socket).read(room(&mut self.buffer, self.filled, 1)) {
            Ok(0) => return Err("closed by the publisher".into()),
            Ok(count) => count,
            Err(e) if e.kind() == ErrorKind::WouldBlock || e.kind() == ErrorKind::Interrupted => {
                return Ok(false);
            }
            Err(e) => return Err(e.to_string()),
        };
        self.filled += count;
        self.last_receive = now;
        self.handle(decoder, source)?;
        Ok(true)
    }
}

impl Recovery<StreamId> {
    /// Reads what came on its stream, and handles its whole frames up to the Heartbeat that ends the latest values.
    /// Returns whether anything came, or why it failed.
    fn read(
        &mut self,
        client: &mut Client,
        decoder: &Decoder,
        source: &mut Source,
        now: Instant,
    ) -> Result<bool, String> {
        let mut came = false;
        let ended = client.read(self.from, |data| {
            came = true;
            if source.recovered {
                return Ok(()); // the rest is not read
            }
            room(&mut self.buffer, self.filled, data.len())[..data.len()].copy_from_slice(data);
            self.filled += data.len();
            self.handle(decoder, source)
        })?;
        if came {
            self.last_receive = now;
        }
        if ended && !source.recovered {
            return Err("the publisher ended the stream without the latest values".into());
        }
        Ok(came)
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
