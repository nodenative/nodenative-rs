//! `UdpPublisher`: sends the messages of the names it matches in datagrams, to a multicast group or to one address

use std::cell::{Cell, RefCell};
use std::fmt;
use std::io::ErrorKind;
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nodenative_config::{ConfigError, Kind, Value, duration};
use nodenative_core::latency::LatencyRecorder;
use nodenative_core::{MsgSymbols, SymbolStore};
use nodenative_engine::{Interest, Node, NodeContext, NodeResult, NodeRing, Watched, Watcher};
use quinn_proto::StreamId;
use serde::Deserialize;
use serde::de::IgnoredAny;
use tracing::{info, warn};

use crate::params::{
    address, bytes, interface, one_second, params, random_session, refuse_later, require_thread,
};
use crate::quic::{self, Change, Link, Server};
use crate::sockets::{error, quic_socket, udp_sender, write_some};
use crate::stream::{Feed, Hello, Latest, PART, Snapshot, Stream, Tables};
use crate::{tls, wire};

/// How often the announcement and the heartbeat are checked
const CHECK: Duration = Duration::from_millis(1);
/// The largest UDP datagram over IPv4
const MAX_DATAGRAM: usize = 65507;
/// The smallest `maxDatagram`: a Part frame carries at least 32 bytes of a frame
const MIN_DATAGRAM: usize = 64;
/// QUIC: subscribers connected at most, the handshakes included
const MAX_CLIENTS: usize = 1024;
/// QUIC: the next Symbols of an announcement go once less than this waits for a subscriber: its congestion window
/// paces them
const ANNOUNCE_SLICE: usize = 64 << 10;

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
    #[serde(rename = "maxDatagram", default)]
    _max_datagram: Option<IgnoredAny>,
    #[serde(rename = "sendBuffer", default)]
    _send_buffer: Option<IgnoredAny>,
    #[serde(rename = "recovery", default)]
    _recovery: Option<IgnoredAny>,
    #[serde(rename = "quic", default)]
    _quic: Option<IgnoredAny>,
    #[serde(default = "one_hop")]
    ttl: u8,
    #[serde(default = "one_second", deserialize_with = "duration::deserialize")]
    announce: Duration,
    #[serde(default = "ten_micros", deserialize_with = "duration::deserialize")]
    announce_gap: Duration,
    #[serde(default = "default_capacity")]
    capacity: usize,
    #[serde(default = "one_second", deserialize_with = "duration::deserialize")]
    heartbeat: Duration,
}

fn one_hop() -> u8 {
    1
}

/// An announcement sends a datagram of Symbol frames at most this often, between the messages: a subscriber reads
/// each before the messages that follow, and doesn't fall behind
fn ten_micros() -> Duration {
    Duration::from_micros(10)
}

fn default_capacity() -> usize {
    4096
}

/// Sends each message of the names of `messages` to `address`, a multicast group or one address, in datagrams of
/// whole frames, at most `maxDatagram` bytes each; a larger frame in Part frames, a datagram each. See
/// `doc/network.md`.
///
/// It never waits: a datagram the system refuses is lost, and counted by `lost_datagrams()`. A subscriber sees the
/// messages it lost as a gap in their sequence: the heartbeat goes at the next check, within a millisecond, and shows
/// it also when the last message was lost.
///
/// Every `announce` it sends again its Hello, the Names and the Symbols it sent: a subscriber that starts later, or
/// lost them, knows the messages that follow. The Symbols go a datagram at a time, at most one every `announceGap`,
/// between the messages, and the next announcement starts `announce` after the start of the last one, once that one
/// ended.
///
/// With `recovery`, a TCP address, it keeps the latest message of each name and symbol, and its Hello gives the port
/// of `recovery`. A subscriber that lost messages connects to it, and gets a Hello, the latest message of each name and
/// symbol with the flag [`CONFLATED`](crate::wire::CONFLATED), in parts of 64 KiB, and a Heartbeat with the flag and
/// the number of the last message sent when it connected; then the connection closes. `recoveries()` counts them.
///
/// With `quic`, the certificate and key of TLS (`{cert, key, clientCa}`, as `tls` of a `TcpPublisher`), it listens on
/// `address`, and each subscriber connects to it with QUIC: the frames go in DATAGRAM frames, encrypted, a stream of
/// its own for each subscriber, with its own announcements and heartbeats. A datagram is lost rather than sent again,
/// as with plain UDP, and the congestion window of the connection paces them: what waits beyond 1 MiB is dropped, and
/// the subscriber sees a gap. With `recovery: true` it keeps the latest values, and a subscriber asks for them on a
/// stream of its connection, which gets them as from `recovery`.
///
/// With `latency`, it measures the stage `send`: from the publish of a message to its datagram.
pub struct UdpPublisher {
    name: String,
    /// Of its thread: the QUIC socket, the listener of `recovery` and its subscribers wake it
    watcher: Watcher,
    address: SocketAddr,
    interface: Option<Ipv4Addr>,
    ttl: u8,
    max_datagram: usize,
    send_buffer: Option<usize>,
    announce: Duration,
    announce_gap: Duration,
    heartbeat: Duration,
    /// The TCP address that sends the latest values
    recovery: Option<SocketAddr>,
    /// With `quic`: the TLS of the subscribers' connections, whether they need a certificate, and whether they get the
    /// latest values
    quic: Option<Arc<quinn_proto::ServerConfig>>,
    client_certificates: bool,
    quic_recovery: bool,
    symbols: Option<Arc<SymbolStore>>,
    /// With `symbols`, until the start: the tables of the symbols, and of those their `SymbolIdOf` fields name
    tables: RefCell<Option<Tables>>,
    ring: NodeRing,
    latency: Option<Rc<LatencyRecorder>>,
    running: RefCell<Option<Running>>,
    sent: Cell<u64>,
    lost_datagrams: Cell<u64>,
    send_error: Cell<Option<i32>>,
    /// A datagram was lost: the heartbeat goes at the next check, and the subscribers count the gap at once
    heartbeat_due: Cell<bool>,
    recovery_port: Cell<u16>,
    recoveries: Cell<u64>,
    /// With `quic`: the port it listens on
    port: Cell<u16>,
    clients: Cell<u64>,
    refused_clients: Cell<u64>,
}

struct Running {
    feed: Feed,
    sending: Sending,
    /// With `recovery`: the latest message of each name and symbol
    latest: Option<Latest>,
    session: u64,
    last_send: Instant,
    last_announce: Instant,
    next_check: Instant,
}

/// Where the frames go
#[expect(clippy::large_enum_variant, reason = "one for a node: a Box would cost a load in each step")]
enum Sending {
    /// To an address or a group, in datagrams
    Udp(Udp),
    /// To each subscriber connected with QUIC, in a stream of its own
    Quic(Server<Subscriber>),
}

/// A subscriber connected with QUIC
struct Subscriber {
    /// Its frames, sent in DATAGRAM frames
    stream: Stream,
    /// The latest values it asked for, each on a stream of its connection
    recoveries: Vec<Recovery<StreamId>>,
}

/// The datagrams to an address or a group
struct Udp {
    socket: UdpSocket,
    stream: Stream,
    /// The Part frame being sent, of the frame numbered `part_id`
    part: Vec<u8>,
    part_id: u64,
    /// With `recovery`: the listener, and the subscribers that recover
    listener: Option<Watched<TcpListener>>,
    recoveries: Vec<Recovery<Peer>>,
    /// Of the next part of the announcement
    next_part: Instant,
}

/// The latest values a subscriber asked for, sent `to` it: on a TCP connection, or a stream of its QUIC connection
struct Recovery<To> {
    to: To,
    /// A Hello, then the latest values, a part at a time
    frames: Stream,
    /// Bytes of `frames.out` sent
    sent: usize,
    snapshot: Snapshot,
    /// All of its parts are in `frames`
    encoded: bool,
}

/// A subscriber connected to `recovery`
struct Peer {
    /// Watched for Write: it only sends, and waits only while the socket takes no more
    stream: Watched<TcpStream>,
    address: SocketAddr,
}

/// What a step of a recovery did
enum Flushed {
    /// Nothing: the connection takes no more now
    Idle,
    /// It encoded a part, or wrote
    Busy,
    /// All of it went
    Done,
}

impl<To> Recovery<To> {
    /// The latest values up to message `sequence`, after a Hello
    fn new(to: To, names: usize, hello: Hello<'_>, sequence: u64) -> Self {
        let frames = Stream::new(names, hello);
        Self { to, frames, sent: 0, snapshot: Snapshot::new(sequence), encoded: false }
    }

    /// Writes as much as `write` takes now: the next part once all but a part was written, so that the messages never
    /// wait for all of them. Returns what it did, or why `write` failed.
    fn flush(
        &mut self,
        latest: &Latest,
        feed: &mut Feed,
        mut write: impl FnMut(&mut To, &[u8]) -> Result<usize, String>,
    ) -> Result<Flushed, String> {
        let mut busy = false;
        if !self.encoded && self.frames.out.len() - self.sent < PART {
            let mut names = feed.names();
            self.encoded = latest.encode_part(&mut self.frames, &mut self.snapshot, PART, &mut names);
            busy = true;
        }
        let out = &mut self.frames.out;
        let count = write(&mut self.to, &out[self.sent..])?;
        self.sent += count;
        if self.sent == out.len() {
            out.clear();
            self.sent = 0;
            if self.encoded {
                return Ok(Flushed::Done);
            }
        } else if self.sent >= PART {
            out.drain(..self.sent);
            self.sent = 0;
        }
        Ok(if busy || count != 0 { Flushed::Busy } else { Flushed::Idle })
    }
}

impl Node for UdpPublisher {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let info = ctx.info().clone();
        require_thread(&info, "sends from a thread of its own, not one that publishes its messages")?;
        let params = params(&info);
        refuse_later(&params, &["fullDisruptorReport", "fullDisruptorInterval"])?;
        let address = address(&params, "address")?;
        let quic = params.get("quic").map(|value| quic_params(&params, value, address)).transpose()?;
        let recovery = match quic {
            Some(_) => None,
            None => params.get("recovery").map(|_| self::address(&params, "recovery")).transpose()?,
        };
        let (quic, quic_recovery) = quic.map_or((None, false), |(config, recovery)| (Some(config), recovery));
        let Params { ttl, announce, announce_gap, capacity, heartbeat, .. } = params.to()?;
        let max_datagram = bytes(&params, "maxDatagram", MAX_DATAGRAM)?.unwrap_or(1400);
        if let Some(value) = params.get("maxDatagram").filter(|_| max_datagram < MIN_DATAGRAM) {
            let message = format!(
                "maxDatagram of {max_datagram} bytes: at least 64, for the Parts of the larger frames"
            );
            return Err(value.error(message).into());
        }
        let send_buffer = bytes(&params, "sendBuffer", i32::MAX as usize)?;
        let interface = interface(&params)?;
        let messages = params.get("messages").ok_or_else(|| params.error("messages: the names to send"))?;
        let latency = ctx.latency_param("send")?;
        let tables = Tables::of_params(ctx, &params)?;
        let symbols = tables.as_ref().map(|tables| tables.main().clone());
        let read = MsgSymbols::table_or_any(symbols.as_ref());
        let ring = if latency.is_some() {
            ctx.timed_ring(messages, capacity, read)?
        } else {
            ctx.ring(messages, capacity, read)?
        };
        let step = if quic.is_some() { Self::step_quic } else { Self::step };
        ctx.poll_input_due(step, Self::next_timer);
        Ok(Self {
            name: info.name.clone(),
            watcher: ctx.watcher(),
            address,
            interface,
            ttl,
            max_datagram,
            send_buffer,
            announce,
            announce_gap,
            heartbeat,
            recovery,
            client_certificates: params.get("quic").and_then(|quic| quic.get("clientCa")).is_some(),
            quic,
            quic_recovery,
            symbols,
            tables: RefCell::new(tables),
            ring,
            latency,
            running: RefCell::new(None),
            sent: Cell::new(0),
            lost_datagrams: Cell::new(0),
            send_error: Cell::new(None),
            heartbeat_due: Cell::new(false),
            recovery_port: Cell::new(0),
            recoveries: Cell::new(0),
            port: Cell::new(0),
            clients: Cell::new(0),
            refused_clients: Cell::new(0),
        })
    }

    fn pre_start_receive(&self) -> NodeResult {
        let feed = Feed::new(self.ring.take().ok_or("the start gives the ring")?, self.tables.take())?;
        let session = random_session();
        let now = Instant::now();
        let mut latest = None;
        let sending = match &self.quic {
            Some(config) => {
                let socket = quic_socket(self.address, self.send_buffer, None)
                    .and_then(|socket| self.watcher.watch(socket, Interest::Read))
                    .map_err(|e| format!("can't listen on {}: {e}", self.address))?;
                let server = Server::new(socket, config.clone(), MAX_CLIENTS)?;
                self.port.set(server.local_addr()?.port());
                if self.quic_recovery {
                    latest = Some(Latest::new(feed.messages.len()));
                    self.recovery_port.set(self.port.get()); // the Hello says it keeps the latest values
                }
                Sending::Quic(server)
            }
            None => {
                let socket = udp_sender(self.address, self.interface, self.ttl, self.send_buffer)
                    .map_err(|e| format!("can't send to {}: {e}", self.address))?;
                let listener = self.recovery.map(|address| self.listen(address)).transpose()?;
                if listener.is_some() {
                    latest = Some(Latest::new(feed.messages.len()));
                }
                let stream = Stream::with_announcements(feed.messages.len(), self.hello(session));
                Sending::Udp(Udp {
                    socket,
                    stream,
                    part: Vec::new(),
                    part_id: 0,
                    listener,
                    recoveries: Vec::new(),
                    next_part: now,
                })
            }
        };
        *self.running.borrow_mut() = Some(Running {
            feed,
            sending,
            latest,
            session,
            last_send: now,
            last_announce: now,
            next_check: now,
        });
        info!("{self}");
        Ok(())
    }

    fn stop_receive(&self) -> NodeResult {
        // What the publishers put in before they stopped
        if self.quic.is_some() {
            self.step_quic();
        } else {
            self.step();
        }
        let Some(running) = self.running.borrow_mut().take() else { return Ok(()) };
        match running.sending {
            Sending::Udp(udp) => {
                for recovery in &udp.recoveries {
                    self.stopped(recovery.to.address);
                }
            }
            Sending::Quic(mut server) => {
                for (link, subscriber) in server.ready() {
                    for _ in &subscriber.recoveries {
                        self.stopped(link.address());
                    }
                }
                server.close(Instant::now(), |address, stats| {
                    info!("udp publisher {}: subscriber {address}: {stats}", self.name);
                });
                self.clients.set(0);
            }
        }
        Ok(())
    }
}

/// `quic` of a publisher: the TLS of its subscribers' connections, and whether it keeps the latest values for them
/// (`recovery: true`). The params of multicast and of the datagrams' size are errors with it.
fn quic_params(
    params: &Value,
    value: &Value,
    address: SocketAddr,
) -> Result<(Arc<quinn_proto::ServerConfig>, bool), ConfigError> {
    if address.ip().is_multicast() {
        let at = params.get("address").unwrap_or(params);
        return Err(at.error("quic: address is where the publisher listens, not a multicast group"));
    }
    let tls = tls::server_config(value, "quic")?;
    let config = quic::server_config(tls).map_err(|e| value.error(format!("quic: {e}")))?;
    let recovery = match params.get("recovery").map(|value| (value, &value.kind)) {
        None => false,
        Some((_, Kind::Bool(recovery))) => *recovery,
        Some((value, _)) => {
            let message =
                "recovery is true or false with quic: the latest values go on a stream of each connection";
            return Err(value.error(message));
        }
    };
    for key in ["interface", "ttl"] {
        if let Some(value) = params.get(key) {
            return Err(value.error(format!("{key} is for multicast, not quic")));
        }
    }
    if let Some(value) = params.get("maxDatagram") {
        let message =
            "maxDatagram is not for quic: the connection sets the size of its datagrams (about 1.3 KB)";
        return Err(value.error(message));
    }
    if let Some(value) = params.get("announceGap") {
        return Err(value.error("announceGap is not for quic: the connection paces the announcement"));
    }
    Ok((config, recovery))
}

impl UdpPublisher {
    /// Messages taken from the ring
    pub fn sent(&self) -> u64 {
        self.sent.get()
    }

    /// Datagrams the system refused: a full send buffer, a datagram too large. Lost.
    pub fn lost_datagrams(&self) -> u64 {
        self.lost_datagrams.get()
    }

    /// The error (`errno`, or the code of Windows Sockets) of the last datagram the system refused for another reason
    /// than a full buffer: `EMSGSIZE` (`WSAEMSGSIZE`) for one too large. Logged once as a warning.
    pub fn send_error(&self) -> Option<i32> {
        self.send_error.get()
    }

    /// The port of `recovery` once started, also when the system chose it, or with `quic` and `recovery: true` the
    /// port it listens on; 0 without `recovery`
    pub fn recovery_port(&self) -> u16 {
        self.recovery_port.get()
    }

    /// Subscribers that got all the latest values they asked for: through `recovery`, or on a stream of their QUIC
    /// connection
    pub fn recoveries(&self) -> u64 {
        self.recoveries.get()
    }

    /// With `quic`, once started: the port it listens on, also when the system chose it; 0 without `quic`
    pub fn port(&self) -> u16 {
        self.port.get()
    }

    /// With `quic`: the subscribers connected now
    pub fn clients(&self) -> u64 {
        self.clients.get()
    }

    /// With `quic`: the handshakes that failed: a certificate refused, another protocol, too many subscribers, a
    /// timeout
    pub fn refused_clients(&self) -> u64 {
        self.refused_clients.get()
    }

    /// What its Hello frames say in this session
    fn hello(&self, session: u64) -> Hello<'_> {
        let table = self.symbols.as_deref().map(SymbolStore::info);
        Hello { session, publisher: &self.name, recovery_port: self.recovery_port.get(), table }
    }

    /// The listener of `recovery`, whose port goes in the Hello
    fn listen(&self, address: SocketAddr) -> std::io::Result<Watched<TcpListener>> {
        let listener = TcpListener::bind(address).map_err(|e| {
            std::io::Error::new(e.kind(), format!("recovery: can't listen on {address}: {e}"))
        })?;
        listener.set_nonblocking(true)?;
        self.recovery_port.set(listener.local_addr()?.port());
        self.watcher.watch(listener, Interest::Read).map_err(|e| {
            std::io::Error::new(e.kind(), format!("recovery: can't watch the listener on {address}: {e}"))
        })
    }

    /// When the step has work that the sockets don't bring: at a check, the start of an announcement and the
    /// heartbeat; the next part of an announcement; with `quic`, the first timer of the connections
    fn next_timer(&self) -> Option<Instant> {
        let running = self.running.borrow();
        let Running { sending, last_send, last_announce, next_check, .. } = running.as_ref()?;
        let heartbeat = if self.heartbeat_due.get() { *next_check } else { *last_send + self.heartbeat };
        // An announcement starts after the last one ended
        let checked = |announce: bool| {
            let due = if announce { heartbeat.min(*last_announce + self.announce) } else { heartbeat };
            due.max(*next_check)
        };
        Some(match sending {
            Sending::Udp(udp) if udp.stream.announcing() => checked(false).min(udp.next_part),
            Sending::Udp(_) => checked(true),
            Sending::Quic(server) => server.next_timeout().map_or(checked(true), |at| checked(true).min(at)),
        })
    }

    /// One turn of its thread: the messages of the ring into frames, and the frames into datagrams; with `recovery`,
    /// the latest values to the subscribers that recover. Then the clock: every millisecond the start of an
    /// announcement and the heartbeat when it is time, the subscribers that connect to `recovery`, and a part of the
    /// announcement. They go at the next step, which comes at once: the step is busy.
    fn step(&self) -> bool {
        let mut running = self.running.borrow_mut();
        let Some(Running {
            feed,
            sending: Sending::Udp(udp),
            latest,
            session,
            last_send,
            last_announce,
            next_check,
        }) = running.as_mut()
        else {
            return false;
        };
        let stream = &mut udp.stream;
        let taken = feed.take(|taken, names| {
            if let Some(latest) = latest {
                latest.store(&taken);
            }
            stream.encode(&taken, names);
        });
        self.sent.set(self.sent.get() + taken as u64);
        // The messages go before the clock is read: about 30 ns
        let sent = self.flush(udp);
        feed.sent(self.latency.as_deref());
        let recovering = !udp.recoveries.is_empty() && self.flush_recoveries(udp, feed, latest);
        let now = Instant::now();
        let mut accepted = false;
        // A subscriber that connects to `recovery` wakes the thread: accepted at once
        if now >= *next_check || (!sent && udp.listener.as_ref().is_some_and(|listener| listener.ready())) {
            *next_check = now + CHECK;
            if !udp.stream.announcing() && now.duration_since(*last_announce) >= self.announce {
                let mut names = feed.names();
                udp.stream.announce(self.hello(*session), &mut names);
                *last_announce = now;
            }
            accepted = self.accept(udp, feed, *session);
            let due = self.heartbeat_due.replace(false); // a loss: now
            if due || (!sent && now.duration_since(*last_send) >= self.heartbeat) {
                wire::append_heartbeat(&mut udp.stream.out, feed.sequence, 0);
            }
        }
        if udp.stream.announcing() && now >= udp.next_part {
            udp.stream.announce_more(self.max_datagram);
            udp.next_part = now + self.announce_gap;
        }
        if sent {
            *last_send = now;
        }
        taken != 0 || sent || recovering || accepted || !udp.stream.out.is_empty()
    }

    /// One turn of its thread with `quic`: the messages of the ring into the frames of each subscriber, and the frames
    /// into DATAGRAM frames, as many as its connection takes; with `recovery`, the latest values to the subscribers
    /// that asked. Then the packets that came, and those the connections send. Every millisecond the start of an
    /// announcement and the heartbeat when it is time.
    fn step_quic(&self) -> bool {
        let mut running = self.running.borrow_mut();
        let Some(Running {
            feed,
            sending: Sending::Quic(server),
            latest,
            session,
            last_send,
            last_announce,
            next_check,
        }) = running.as_mut()
        else {
            return false;
        };
        let taken = feed.take(|taken, names| {
            if let Some(latest) = latest {
                latest.store(&taken);
            }
            for (_, subscriber) in server.ready() {
                subscriber.stream.encode(&taken, names);
            }
        });
        self.sent.set(self.sent.get() + taken as u64);
        let (mut given, mut lost, mut waiting, mut recovering) = (0, 0, false, false);
        for (link, subscriber) in server.ready() {
            let stream = &mut subscriber.stream;
            if stream.announcing() && link.waiting(&stream.out) < ANNOUNCE_SLICE {
                stream.announce_more(ANNOUNCE_SLICE);
            }
            if !stream.out.is_empty() {
                let sent = link.send(&mut stream.out);
                given += sent.datagrams;
                if sent.lost != 0 {
                    // What waited is lost, with the Names and Symbols in it: they go again
                    lost += sent.lost;
                    stream.announce(self.hello(*session), &mut feed.names());
                }
                waiting |= !stream.out.is_empty();
            }
            if link.asked() || !subscriber.recoveries.is_empty() {
                recovering |= self.recover(link, subscriber, latest.as_ref(), feed, *session);
            }
        }
        if lost != 0 {
            self.lost_datagrams.set(self.lost_datagrams.get() + lost);
            self.heartbeat_due.set(true);
        }
        let now = Instant::now();
        let check = now >= *next_check;
        // The acknowledgements open the congestion window: read at once when frames wait for it
        let received = (check || waiting || recovering || server.handshaking()) && server.receive(now);
        let names = feed.messages.len();
        server.drive(
            now,
            given != 0 || received || recovering,
            || Subscriber {
                stream: Stream::with_announcements(names, self.hello(*session)),
                recoveries: Vec::new(),
            },
            |address, change| self.change(address, change),
        );
        feed.sent(self.latency.as_deref());
        if check {
            *next_check = now + CHECK;
            let announce = now.duration_since(*last_announce) >= self.announce;
            let idle = self.heartbeat_due.replace(false) || now.duration_since(*last_send) >= self.heartbeat;
            for (_, Subscriber { stream, .. }) in server.ready() {
                if announce && !stream.announcing() {
                    stream.announce(self.hello(*session), &mut feed.names());
                }
                if idle {
                    wire::append_heartbeat(&mut stream.out, feed.sequence, 0); // also keeps the connection open
                }
            }
            if announce {
                *last_announce = now;
            }
            if idle {
                *last_send = now;
            }
        }
        if taken != 0 {
            *last_send = now;
        }
        taken != 0 || given != 0 || received || waiting || recovering
    }

    /// With `quic`: the requests of the latest values of a subscriber, then the parts of its recoveries, as much as its
    /// connection takes. Without `recovery`, a request gets only the end of its stream. Returns whether recoveries go
    /// on.
    #[cold]
    fn recover(
        &self,
        link: &mut Link,
        subscriber: &mut Subscriber,
        latest: Option<&Latest>,
        feed: &mut Feed,
        session: u64,
    ) -> bool {
        while let Some(id) = link.request() {
            if latest.is_none() {
                link.finish(id); // nothing to send: the subscriber sees the end without the latest values
                continue;
            }
            let names = feed.messages.len();
            subscriber.recoveries.push(Recovery::new(id, names, self.hello(session), feed.sequence));
        }
        let Some(latest) = latest else { return false };
        subscriber.recoveries.retain_mut(|recovery| {
            match recovery.flush(latest, feed, |&mut id, data| link.write(id, data)) {
                Ok(Flushed::Done) => {
                    link.finish(recovery.to);
                    self.recovered(link.address(), &recovery.snapshot);
                    false
                }
                Ok(_) => true,
                Err(why) => {
                    warn!(
                        "udp publisher {}: recovery of subscriber {} failed: {why}",
                        self.name,
                        link.address()
                    );
                    false
                }
            }
        });
        !subscriber.recoveries.is_empty()
    }

    /// A subscriber got all the latest values it asked for
    fn recovered(&self, address: SocketAddr, snapshot: &Snapshot) {
        let Snapshot { values, bytes, up_to, .. } = snapshot;
        info!(
            "udp publisher {}: subscriber {address} recovered: {values} latest values, {bytes} bytes, up to message \
             {up_to}",
            self.name
        );
        self.recoveries.set(self.recoveries.get() + 1);
    }

    /// The node stops before a subscriber got all the latest values it asked for
    fn stopped(&self, address: SocketAddr) {
        warn!("udp publisher {}: recovery of subscriber {address} failed: the node stops", self.name);
    }

    /// What happened to a subscriber with `quic`: logged, and counted
    fn change(&self, address: SocketAddr, change: Change) {
        match change {
            Change::Ready(how) => {
                self.clients.set(self.clients.get() + 1);
                info!("udp publisher {}: subscriber {address}: {how}", self.name);
            }
            Change::Left(why) => {
                self.clients.set(self.clients.get() - 1);
                info!("udp publisher {}: subscriber {address} left: {why}", self.name);
            }
            Change::Refused(why) => {
                self.refused_clients.set(self.refused_clients.get() + 1);
                warn!("udp publisher {}: subscriber {address} refused: {why}", self.name);
            }
        }
    }

    /// The subscribers that connect to `recovery`: each gets the latest values up to the last message sent now.
    /// Returns whether any connected.
    fn accept(&self, udp: &mut Udp, feed: &Feed, session: u64) -> bool {
        let Some(listener) = &udp.listener else { return false };
        let mut any = false;
        loop {
            let (stream, peer) = match listener.accept() {
                Ok(accepted) => accepted,
                Err(e) if e.kind() == ErrorKind::WouldBlock => return any,
                Err(e) => {
                    warn!("udp publisher {}: can't accept a subscriber that recovers: {e}", self.name);
                    return any;
                }
            };
            any = true;
            if let Err(e) = stream.set_nonblocking(true).and_then(|()| stream.set_nodelay(true)) {
                warn!("udp publisher {}: recovery of subscriber {peer} failed: {e}", self.name);
                continue;
            }
            let stream = match self.watcher.watch(stream, Interest::Write) {
                Ok(stream) => stream,
                Err(e) => {
                    warn!(
                        "udp publisher {}: recovery of subscriber {peer} failed: can't watch its socket: {e}",
                        self.name
                    );
                    continue;
                }
            };
            let to = Peer { stream, address: peer };
            let names = feed.messages.len();
            udp.recoveries.push(Recovery::new(to, names, self.hello(session), feed.sequence));
        }
    }

    /// Writes the latest values to the subscribers that recover, as much as their sockets take. Closes a connection
    /// once all went. Returns whether it appended or wrote anything.
    fn flush_recoveries(&self, udp: &mut Udp, feed: &mut Feed, latest: &mut Option<Latest>) -> bool {
        let Some(latest) = latest else { return false };
        let mut busy = false;
        udp.recoveries.retain_mut(|recovery| {
            let write =
                |to: &mut Peer, data: &[u8]| write_some(&*to.stream, data, &mut 0).map_err(|e| e.to_string());
            match recovery.flush(latest, feed, write) {
                Ok(Flushed::Idle) => true,
                Ok(Flushed::Busy) => {
                    busy = true;
                    true
                }
                Ok(Flushed::Done) => {
                    busy = true;
                    self.recovered(recovery.to.address, &recovery.snapshot);
                    false // closed: the subscriber reads up to the end
                }
                Err(why) => {
                    busy = true;
                    let address = recovery.to.address;
                    warn!("udp publisher {}: recovery of subscriber {address} failed: {why}", self.name);
                    false
                }
            }
        });
        busy
    }

    /// Sends the frames in datagrams: whole frames in each, at most `maxDatagram` bytes, a larger frame in Part
    /// frames, each in a datagram. Returns whether it sent any.
    fn flush(&self, udp: &mut Udp) -> bool {
        let out = &mut udp.stream.out;
        if out.is_empty() {
            return false;
        }
        let mut start = 0;
        while start < out.len() {
            let mut end = start;
            while end < out.len() {
                let size = wire::frame_size(&out[end..]);
                if end > start && end + size - start > self.max_datagram {
                    break;
                }
                end += size;
            }
            if end - start <= self.max_datagram {
                self.send(&udp.socket, &out[start..end]);
            } else {
                udp.part_id += 1;
                self.send_parts(udp.part_id, &out[start..end], &mut udp.part, &udp.socket);
            }
            start = end;
        }
        out.clear();
        true
    }

    /// Sends a frame larger than a datagram in Part frames numbered `id`, each in a datagram
    #[cold]
    fn send_parts(&self, id: u64, whole: &[u8], part: &mut Vec<u8>, socket: &UdpSocket) {
        let mut sent = 0;
        while (sent as usize) < whole.len() {
            part.clear();
            sent += wire::append_part(part, id, whole, sent, self.max_datagram);
            self.send(socket, part);
        }
    }

    /// Sends a datagram, without waiting: one the system refuses is lost
    fn send(&self, socket: &UdpSocket, datagram: &[u8]) {
        let error = loop {
            match socket.send(datagram) {
                Ok(_) => return,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => break e,
            }
        };
        self.lost_datagrams.set(self.lost_datagrams.get() + 1);
        self.heartbeat_due.set(true); // the lost datagram may hold the last message
        let code = error.raw_os_error();
        if error.kind() == ErrorKind::WouldBlock || code == Some(error::NO_BUFFERS) {
            return; // a full buffer: nothing to say
        }
        if code != self.send_error.get() {
            // Said once: the next datagrams likely fail the same way
            let hint = if code == Some(error::TOO_LARGE) {
                " (lower maxDatagram, or raise sendBuffer: on macOS it limits datagrams to 9216 bytes by default)"
            } else {
                ""
            };
            warn!("udp publisher {}: datagrams not sent: {error}{hint}", self.name);
            self.send_error.set(code);
        }
    }
}

/// `udp publisher out (239.1.1.1:9001, recovery 0.0.0.0:9002): messages Books, Quotes; symbols main`, and `; QUIC`
/// with `quic`, `, latest values on request` with its `recovery`
impl fmt::Display for UdpPublisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "udp publisher {} ({}", self.name, self.address)?;
        if self.port() != 0 {
            write!(f, ", port {}", self.port())?;
        }
        if let Some(interface) = self.interface {
            write!(f, ", interface {interface}")?;
        }
        if let Some(mut recovery) = self.recovery {
            if self.recovery_port() != 0 {
                recovery.set_port(self.recovery_port()); // the one the system chose for port 0
            }
            write!(f, ", recovery {recovery}")?;
        }
        f.write_str(")")?;
        if let Some(running) = &*self.running.borrow() {
            let names: Vec<&str> =
                running.feed.messages.iter().map(|message| message.name.as_str()).collect();
            write!(f, ": messages {}", names.join(", "))?;
        }
        match &self.symbols {
            Some(table) => write!(f, "; symbols {}", table.info().name)?,
            None => f.write_str("; symbols as they are")?,
        }
        match (&self.quic, self.client_certificates) {
            (None, _) => return Ok(()),
            (Some(_), false) => f.write_str("; QUIC")?,
            (Some(_), true) => f.write_str("; QUIC, subscribers with a certificate")?,
        }
        if self.quic_recovery {
            f.write_str(", latest values on request")?;
        }
        Ok(())
    }
}

impl fmt::Debug for UdpPublisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "UdpPublisher({})", self.name)
    }
}
