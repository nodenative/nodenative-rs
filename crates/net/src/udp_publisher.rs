//! `UdpPublisher`: sends the messages of the names it matches in datagrams, to a multicast group or to one address

use std::cell::{Cell, RefCell};
use std::fmt;
use std::io::ErrorKind;
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nodenative_config::duration;
use nodenative_core::SymbolStore;
use nodenative_core::latency::LatencyRecorder;
use nodenative_engine::{Node, NodeContext, NodeResult, NodeRing};
use serde::Deserialize;
use serde::de::IgnoredAny;
use tracing::{info, warn};

use crate::params::{
    address, bytes, interface, one_second, params, random_session, refuse_later, require_thread, symbol_store,
};
use crate::sockets::{udp_sender, write_some};
use crate::stream::{Feed, Latest, PART, Snapshot, Stream};
use crate::wire;

/// How often the announcement and the heartbeat are checked
const CHECK: Duration = Duration::from_millis(1);
/// The largest UDP datagram over IPv4
const MAX_DATAGRAM: usize = 65507;
/// The smallest `maxDatagram`: a Part frame carries at least 32 bytes of a frame
const MIN_DATAGRAM: usize = 64;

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
/// With `latency`, it measures the stage `send`: from the publish of a message to its datagram.
pub struct UdpPublisher {
    name: String,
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
    symbols: Option<Arc<SymbolStore>>,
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
}

struct Running {
    feed: Feed,
    socket: UdpSocket,
    stream: Stream,
    /// The Part frame being sent, of the frame numbered `part_id`
    part: Vec<u8>,
    part_id: u64,
    /// With `recovery`: the latest message of each name and symbol, the listener, and the subscribers that recover
    latest: Option<Latest>,
    listener: Option<TcpListener>,
    recoveries: Vec<Recovery>,
    session: u64,
    last_send: Instant,
    last_announce: Instant,
    /// Of the next part of the announcement
    next_part: Instant,
    next_check: Instant,
}

/// A subscriber that gets the latest values
struct Recovery {
    stream: TcpStream,
    peer: SocketAddr,
    /// A Hello, then the latest values, a part at a time
    frames: Stream,
    /// Bytes of `frames.out` sent
    sent: usize,
    snapshot: Snapshot,
    /// All of its parts are in `frames`
    encoded: bool,
}

impl Node for UdpPublisher {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let info = ctx.info().clone();
        require_thread(&info, "sends from a thread of its own, not one that publishes its messages")?;
        let params = params(&info);
        refuse_later(&params, &["quic", "fullDisruptorReport", "fullDisruptorInterval"])?;
        let recovery = params.get("recovery").map(|_| address(&params, "recovery")).transpose()?;
        let address = address(&params, "address")?;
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
            interface,
            ttl,
            max_datagram,
            send_buffer,
            announce,
            announce_gap,
            heartbeat,
            recovery,
            symbols,
            ring,
            latency,
            running: RefCell::new(None),
            sent: Cell::new(0),
            lost_datagrams: Cell::new(0),
            send_error: Cell::new(None),
            heartbeat_due: Cell::new(false),
            recovery_port: Cell::new(0),
            recoveries: Cell::new(0),
        })
    }

    fn pre_start_receive(&self) -> NodeResult {
        let feed = Feed::new(self.ring.take().ok_or("the start gives the ring")?)?;
        let socket = udp_sender(self.address, self.interface, self.ttl, self.send_buffer)
            .map_err(|e| format!("can't send to {}: {e}", self.address))?;
        let listener = self.recovery.map(|address| self.listen(address)).transpose()?;
        let session = random_session();
        let recovery_port = self.recovery_port.get();
        let stream = Stream::with_announcements(feed.messages.len(), session, &self.name, recovery_port);
        let now = Instant::now();
        *self.running.borrow_mut() = Some(Running {
            latest: listener.as_ref().map(|_| Latest::new(feed.messages.len())),
            feed,
            socket,
            stream,
            part: Vec::new(),
            part_id: 0,
            listener,
            recoveries: Vec::new(),
            session,
            last_send: now,
            last_announce: now,
            next_part: now,
            next_check: now,
        });
        info!("{self}");
        Ok(())
    }

    fn stop_receive(&self) -> NodeResult {
        self.step(); // what the publishers put in before they stopped
        if let Some(running) = self.running.borrow_mut().take() {
            for recovery in &running.recoveries {
                warn!(
                    "udp publisher {}: recovery of subscriber {} failed: the node stops",
                    self.name, recovery.peer
                );
            }
        }
        Ok(())
    }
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

    /// The error (`errno`) of the last datagram the system refused for another reason than a full buffer: `EMSGSIZE`
    /// for one too large. Logged once as a warning.
    pub fn send_error(&self) -> Option<i32> {
        self.send_error.get()
    }

    /// The port of `recovery` once started, also when the system chose it; 0 without `recovery`
    pub fn recovery_port(&self) -> u16 {
        self.recovery_port.get()
    }

    /// Subscribers that got all the latest values they asked for through `recovery`
    pub fn recoveries(&self) -> u64 {
        self.recoveries.get()
    }

    /// The listener of `recovery`, whose port goes in the Hello
    fn listen(&self, address: SocketAddr) -> std::io::Result<TcpListener> {
        let listener = TcpListener::bind(address).map_err(|e| {
            std::io::Error::new(e.kind(), format!("recovery: can't listen on {address}: {e}"))
        })?;
        listener.set_nonblocking(true)?;
        self.recovery_port.set(listener.local_addr()?.port());
        Ok(listener)
    }

    /// One turn of its thread: the messages of the ring into frames, and the frames into datagrams; with `recovery`,
    /// the latest values to the subscribers that recover. Then the clock: every millisecond the start of an
    /// announcement and the heartbeat when it is time, the subscribers that connect to `recovery`, and a part of the
    /// announcement. They go at the next step, which comes at once: the step is busy.
    fn step(&self) -> bool {
        let mut running = self.running.borrow_mut();
        let Some(running) = running.as_mut() else { return false };
        let Running { feed, stream, latest, .. } = &mut *running;
        let symbols = self.symbols.as_deref();
        let taken = feed.take(|taken, buffer| {
            if let Some(latest) = latest {
                latest.store(&taken);
            }
            stream.encode(&taken, symbols, buffer);
        });
        self.sent.set(self.sent.get() + taken as u64);
        // The messages go before the clock is read: about 30 ns
        let sent = self.flush(running);
        running.feed.sent(self.latency.as_deref());
        let recovering = !running.recoveries.is_empty() && self.flush_recoveries(running);
        let now = Instant::now();
        let mut accepted = false;
        if now >= running.next_check {
            running.next_check = now + CHECK;
            if !running.stream.announcing() && now.duration_since(running.last_announce) >= self.announce {
                let mut names = running.feed.names(symbols);
                running.stream.announce(running.session, &self.name, self.recovery_port.get(), &mut names);
                running.last_announce = now;
            }
            accepted = self.accept(running);
            let due = self.heartbeat_due.replace(false); // a loss: now
            if due || (!sent && now.duration_since(running.last_send) >= self.heartbeat) {
                wire::append_heartbeat(&mut running.stream.out, running.feed.sequence, 0);
            }
        }
        if running.stream.announcing() && now >= running.next_part {
            running.stream.announce_more(self.max_datagram);
            running.next_part = now + self.announce_gap;
        }
        if sent {
            running.last_send = now;
        }
        taken != 0 || sent || recovering || accepted || !running.stream.out.is_empty()
    }

    /// The subscribers that connect to `recovery`: each gets the latest values up to the last message sent now.
    /// Returns whether any connected.
    fn accept(&self, running: &mut Running) -> bool {
        let Some(listener) = &running.listener else { return false };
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
            let frames = Stream::new(
                running.feed.messages.len(),
                running.session,
                &self.name,
                self.recovery_port.get(),
            );
            let snapshot = Snapshot::new(running.feed.sequence);
            running.recoveries.push(Recovery { stream, peer, frames, sent: 0, snapshot, encoded: false });
        }
    }

    /// Writes the latest values to the subscribers that recover, as much as their sockets take: the next part once all
    /// but a part was sent, so that the datagrams never wait for all of them. Closes a connection once all went.
    /// Returns whether it appended or wrote anything.
    fn flush_recoveries(&self, running: &mut Running) -> bool {
        let Running { feed, latest: Some(latest), recoveries, .. } = running else { return false };
        let mut busy = false;
        let mut at = 0;
        while at < recoveries.len() {
            let recovery = &mut recoveries[at];
            if !recovery.encoded && recovery.frames.out.len() - recovery.sent < PART {
                let mut names = feed.names(self.symbols.as_deref());
                recovery.encoded =
                    latest.encode_part(&mut recovery.frames, &mut recovery.snapshot, PART, &mut names);
                busy = true;
            }
            let out = &mut recovery.frames.out;
            match write_some(&recovery.stream, out, &mut recovery.sent) {
                Ok(count) => busy |= count != 0,
                Err(e) => {
                    warn!(
                        "udp publisher {}: recovery of subscriber {} failed: {e}",
                        self.name, recovery.peer
                    );
                    recoveries.remove(at);
                    busy = true;
                    continue;
                }
            }
            if recovery.sent == out.len() {
                out.clear();
                recovery.sent = 0;
                if recovery.encoded {
                    let Snapshot { values, bytes, up_to, .. } = recovery.snapshot;
                    info!(
                        "udp publisher {}: subscriber {} recovered: {values} latest values, {bytes} bytes, up to \
                         message {up_to}",
                        self.name, recovery.peer
                    );
                    self.recoveries.set(self.recoveries.get() + 1);
                    recoveries.remove(at); // closed: the subscriber reads up to the end
                    continue;
                }
            } else if recovery.sent >= PART {
                out.drain(..recovery.sent);
                recovery.sent = 0;
            }
            at += 1;
        }
        busy
    }

    /// Sends the frames in datagrams: whole frames in each, at most `maxDatagram` bytes, a larger frame in Part
    /// frames, each in a datagram. Returns whether it sent any.
    fn flush(&self, running: &mut Running) -> bool {
        let out = &mut running.stream.out;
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
                self.send(&running.socket, &out[start..end]);
            } else {
                running.part_id += 1;
                self.send_parts(running.part_id, &out[start..end], &mut running.part, &running.socket);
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
        if error.kind() == ErrorKind::WouldBlock || code == Some(libc::ENOBUFS) {
            return; // a full buffer: nothing to say
        }
        if code != self.send_error.get() {
            // Said once: the next datagrams likely fail the same way
            let hint = if code == Some(libc::EMSGSIZE) {
                " (lower maxDatagram, or raise sendBuffer: on macOS it limits datagrams to 9216 bytes by default)"
            } else {
                ""
            };
            warn!("udp publisher {}: datagrams not sent: {error}{hint}", self.name);
            self.send_error.set(code);
        }
    }
}

/// `udp publisher out (239.1.1.1:9001, recovery 0.0.0.0:9002): messages Books, Quotes; symbols main`
impl fmt::Display for UdpPublisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "udp publisher {} ({}", self.name, self.address)?;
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
            Some(table) => write!(f, "; symbols {}", table.info().name),
            None => f.write_str("; symbols as they are"),
        }
    }
}

impl fmt::Debug for UdpPublisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "UdpPublisher({})", self.name)
    }
}
