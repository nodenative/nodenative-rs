//! `TcpPublisher`: sends the messages of the names it matches to every subscriber that connects

use std::cell::{Cell, RefCell};
use std::fmt;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nodenative_config::duration;
use nodenative_core::latency::{LatencyRecorder, format_nanos};
use nodenative_core::{MsgSymbols, SymbolId, SymbolStore};
use nodenative_engine::{Interest, Node, NodeContext, NodeResult, NodeRing, Watched, Watcher};
use rustls::{ServerConfig, ServerConnection};
use serde::Deserialize;
use serde::de::IgnoredAny;
use socket2::SockRef;
use tracing::{info, warn};

use crate::params::{address, buffer_size, one_second, params, random_session, refuse_later, require_thread};
use crate::sockets::{tcp_listen, write_some};
use crate::stream::{BenchStream, Changes, Feed, Hello, Latest, PART, Snapshot, Stream, Tables, Taken};
use crate::{tls, wire};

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
    #[serde(rename = "sendBuffer", default)]
    _send_buffer: Option<IgnoredAny>,
    #[serde(default = "five_seconds", deserialize_with = "duration::deserialize")]
    handshake_timeout: Duration,
    #[serde(default = "default_capacity")]
    capacity: usize,
    #[serde(default = "one_second", deserialize_with = "duration::deserialize")]
    heartbeat: Duration,
    #[serde(default = "default_max_client_buffer")]
    max_client_buffer: usize,
    #[serde(default)]
    conflate: bool,
    #[serde(default = "default_conflate_after")]
    conflate_after: usize,
    #[serde(default)]
    snapshot: bool,
}

fn default_capacity() -> usize {
    4096
}

fn default_max_client_buffer() -> usize {
    64 << 20
}

fn default_conflate_after() -> usize {
    1 << 20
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
///
/// With `conflate`, it keeps the latest message of each name and symbol. A subscriber that `conflateAfter` bytes wait
/// for gets no more messages: the publisher notes which names and symbols changed. Once the subscriber has taken all
/// but a quarter of `conflateAfter`, it gets the latest message of each, with the flag
/// [`CONFLATED`](crate::wire::CONFLATED), then every message again. `conflations()` counts the times.
///
/// With `snapshot` (or `conflate`), a subscriber that asks for the latest values when it connects (its `snapshot`) gets
/// the latest message of each name and symbol, with the flag, in parts of 64 KiB: the next one once it has taken the
/// last, so that the other subscribers never wait for a whole snapshot. `snapshots()` counts those sent.
pub struct TcpPublisher {
    name: String,
    /// Of its thread: the listener and the subscribers wake it
    watcher: Watcher,
    address: SocketAddr,
    /// `sendBuffer`
    send_buffer: Option<usize>,
    symbols: Option<Arc<SymbolStore>>,
    /// With `symbols`, until the start: the tables of the symbols, and of those their `SymbolIdOf` fields name
    tables: RefCell<Option<Tables>>,
    heartbeat: Duration,
    max_client_buffer: usize,
    /// With `conflate`: `conflateAfter`
    conflate_after: Option<usize>,
    /// With `conflate` or `snapshot`: the latest message of each name and symbol is kept
    keep_latest: bool,
    tls: Option<Arc<ServerConfig>>,
    handshake_timeout: Duration,
    ring: NodeRing,
    latency: Option<Rc<LatencyRecorder>>,
    running: RefCell<Option<Running>>,
    port: Cell<u16>,
    send_buffer_size: Cell<usize>,
    sent: Cell<u64>,
    clients: Cell<usize>,
    slow_clients: Cell<u64>,
    refused_clients: Cell<u64>,
    conflations: Cell<u64>,
    snapshots: Cell<u64>,
}

struct Running {
    feed: Feed,
    /// With `conflate` or `snapshot`
    latest: Option<Latest>,
    listener: Watched<TcpListener>,
    clients: Vec<Client>,
    session: u64,
    last_send: Instant,
    next_check: Instant,
}

/// A subscriber, and the frames that wait for it
struct Client {
    stream: Watched<TcpStream>,
    /// What the socket wakes the thread for
    interest: Interest,
    peer: SocketAddr,
    frames: Stream,
    /// Bytes of `frames.out` sent
    sent: usize,
    /// With `tls`: until its handshake ends, `out` waits
    tls: Option<Box<ServerConnection>>,
    accepted: Instant,
    /// `conflateAfter` bytes behind: gets the latest values of `changes` when it catches up
    conflating: bool,
    changes: Changes,
    /// The start of a frame the subscriber sends
    received: Vec<u8>,
    /// The latest values it asked for, the parts not sent yet
    snapshot: Option<Snapshot>,
}

impl Node for TcpPublisher {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let info = ctx.info().clone();
        require_thread(&info, "sends from a thread of its own, not one that publishes its messages")?;
        let params = params(&info);
        refuse_later(&params, &["fullDisruptorReport", "fullDisruptorInterval"])?;
        let address = address(&params, "listen")?;
        let send_buffer = buffer_size(&params, "sendBuffer")?;
        let Params {
            capacity,
            heartbeat,
            max_client_buffer,
            handshake_timeout,
            conflate,
            conflate_after,
            snapshot,
            ..
        } = params.to()?;
        if conflate && conflate_after >= max_client_buffer {
            let value = params.get("conflateAfter").or(params.get("conflate")).unwrap_or(&params);
            return Err(value
                .error(format!(
                    "conflateAfter ({conflate_after} bytes) must be below maxClientBuffer ({max_client_buffer}): \
                     the subscriber would be disconnected first"
                ))
                .into());
        }
        let tls = params.get("tls").map(|tls| tls::server_config(tls, "tls")).transpose()?;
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
        ctx.poll_input_due(Self::step, Self::next_timer);
        Ok(Self {
            name: info.name.clone(),
            watcher: ctx.watcher(),
            address,
            send_buffer,
            symbols,
            tables: RefCell::new(tables),
            heartbeat,
            max_client_buffer,
            conflate_after: conflate.then_some(conflate_after),
            keep_latest: conflate || snapshot,
            tls,
            handshake_timeout,
            ring,
            latency,
            running: RefCell::new(None),
            port: Cell::new(0),
            send_buffer_size: Cell::new(0),
            sent: Cell::new(0),
            clients: Cell::new(0),
            slow_clients: Cell::new(0),
            refused_clients: Cell::new(0),
            conflations: Cell::new(0),
            snapshots: Cell::new(0),
        })
    }

    fn pre_start_receive(&self) -> NodeResult {
        let feed = Feed::new(self.ring.take().ok_or("the start gives the ring")?, self.tables.take())?;
        let listener = tcp_listen(self.address, self.send_buffer)
            .map_err(|e| format!("can't listen on {}: {e}", self.address))?;
        self.port.set(listener.local_addr()?.port());
        self.send_buffer_size.set(SockRef::from(&listener).send_buffer_size()?);
        let listener = self
            .watcher
            .watch(listener, Interest::Read)
            .map_err(|e| format!("can't watch the listener on {}: {e}", self.address))?;
        let now = Instant::now();
        *self.running.borrow_mut() = Some(Running {
            latest: self.keep_latest.then(|| Latest::new(feed.messages.len())),
            feed,
            listener,
            clients: Vec::new(),
            session: random_session(),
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

    /// The send buffer (SO_SNDBUF) in bytes that the system gave its listener, which its connections inherit:
    /// `sendBuffer` (Linux doubles it, up to twice `net.core.wmem_max`), or the system's default. macOS rounds that of
    /// a connection up to a multiple of a segment. 0 before the start.
    pub fn send_buffer(&self) -> usize {
        self.send_buffer_size.get()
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

    /// With `conflate`: times a subscriber fell `conflateAfter` bytes behind, and got the latest values instead of every
    /// message
    pub fn conflations(&self) -> u64 {
        self.conflations.get()
    }

    /// With `snapshot` or `conflate`: snapshots sent whole to the subscribers that asked for them
    pub fn snapshots(&self) -> u64 {
        self.snapshots.get()
    }

    /// What its Hello frames say in this session
    fn hello(&self, session: u64) -> Hello<'_> {
        let table = self.symbols.as_deref().map(SymbolStore::info);
        Hello { session, publisher: &self.name, recovery_port: 0, table }
    }

    /// For the benches: encodes the snapshot into a stream of its own, on the node's thread, in parts of `part` bytes
    /// (`usize::MAX`: at once), each cleared before the next. Returns its bytes, and the nanoseconds of each part. None
    /// before the start, or without `snapshot` or `conflate`.
    #[doc(hidden)]
    pub fn time_snapshot(&self, part: usize) -> Option<(usize, Vec<u64>)> {
        let mut running = self.running.borrow_mut();
        let Running { feed, latest, .. } = running.as_mut()?;
        let latest = latest.as_ref()?;
        let mut stream = Stream::new(feed.messages.len(), self.hello(0));
        stream.out.clear();
        let mut snapshot = Snapshot::new(feed.sequence);
        let mut names = feed.names();
        let mut times = Vec::new();
        loop {
            let start = Instant::now();
            let done = latest.encode_part(&mut stream, &mut snapshot, part, &mut names);
            times.push(start.elapsed().as_nanos() as u64);
            stream.out.clear();
            if done {
                return Some((snapshot.bytes, times));
            }
        }
    }

    /// For the benches: encodes messages of the name `name` into a stream of its own, on the node's thread, as it
    /// encodes those of its ring: message `i` has `symbols[i]`, and the `size` bytes at `i * size` of `records`,
    /// aligned to 8. The stream starts with a Hello, and keeps what it sent from one call to the next; the frames of
    /// the last call are in `stream.frames()`. Returns the nanoseconds; None before the start, or for a name it
    /// doesn't send.
    #[doc(hidden)]
    pub fn time_encode(
        &self,
        stream: &mut BenchStream,
        name: &str,
        symbols: &[SymbolId],
        records: &[u8],
        size: usize,
    ) -> Option<u64> {
        let mut running = self.running.borrow_mut();
        let feed = &mut running.as_mut()?.feed;
        let kind = feed.messages.iter().position(|message| message.name == name)?;
        let BenchStream { stream, sequence } = stream;
        let stream = match stream {
            Some(stream) => {
                stream.out.clear();
                stream
            }
            None => stream.insert(Stream::new(feed.messages.len(), self.hello(1))),
        };
        let mut names = feed.names();
        let messages = names.messages;
        let start = Instant::now();
        for (record, &symbol) in records.chunks_exact(size).zip(symbols) {
            *sequence += 1;
            let taken =
                Taken { kind: kind as u32, message: &messages[kind], symbol, record, sequence: *sequence };
            stream.encode(&taken, &mut names);
        }
        Some(start.elapsed().as_nanos() as u64)
    }

    /// One turn of its thread: the messages of the ring into the buffers of the subscribers, the buffers into the
    /// sockets. Then the clock: every millisecond the new and closed connections, and a heartbeat when nothing was sent
    /// for `heartbeat`; at once when nothing was sent and their sockets woke the thread. What they add goes at the next
    /// step, which comes at once: the step is busy.
    fn step(&self) -> bool {
        let mut running = self.running.borrow_mut();
        let Some(running) = running.as_mut() else { return false };
        let Running { feed, clients, latest, .. } = &mut *running;
        let taken = feed.take(|taken, names| {
            let key = latest.as_mut().and_then(|latest| latest.store(&taken));
            for client in clients.iter_mut() {
                match key {
                    Some(key) if client.conflating => client.changes.mark(key),
                    _ => client.frames.encode(&taken, names),
                }
            }
        });
        self.sent.set(self.sent.get() + taken as u64);
        // The messages go before the clock is read: about 30 ns
        let sent = self.flush(running);
        running.feed.sent(self.latency.as_deref());
        let now = Instant::now();
        let mut busy = taken != 0 || sent;
        if sent {
            running.last_send = now;
        }
        if now >= running.next_check || (!busy && Self::sockets_ready(running)) {
            running.next_check = now + CHECK;
            busy |= self.accept(running);
            busy |= self.receive(running);
            busy |= self.check_handshakes(running, now);
            if now.duration_since(running.last_send) >= self.heartbeat {
                for client in running.clients.iter_mut().filter(|client| !client.conflating) {
                    // Not to one that conflates: it would count the messages it skips as lost
                    wire::append_heartbeat(&mut client.frames.out, running.feed.sequence, 0);
                }
                running.last_send = now;
                busy = true;
            }
        }
        busy
    }

    /// When the step has work that the sockets don't bring: the heartbeat, and the end of the time of the TLS
    /// handshakes, at a check
    fn next_timer(&self) -> Option<Instant> {
        let running = self.running.borrow();
        let running = running.as_ref()?;
        let handshakes = running.clients.iter().filter(|client| client.handshaking());
        let due = handshakes.fold(running.last_send + self.heartbeat, |due, client| {
            due.min(client.accepted + self.handshake_timeout)
        });
        Some(due.max(running.next_check))
    }

    /// Whether the poller reported the listener or a subscriber since they were last asked. Asks each, so that none
    /// says so again.
    fn sockets_ready(running: &Running) -> bool {
        running.clients.iter().fold(running.listener.ready(), |any, client| client.stream.ready() | any)
    }

    /// Writes what waits for each subscriber, as much as its socket takes; with `conflate`, starts or ends its
    /// conflation. Returns whether it sent or appended anything.
    fn flush(&self, running: &mut Running) -> bool {
        let Running { feed, latest, clients, .. } = running;
        let mut sent = false;
        let mut at = 0;
        while at < clients.len() {
            let client = &mut clients[at];
            let handshake = client.handshake(&self.name);
            if handshake.is_ok()
                && let Some(latest) = latest
            {
                sent |= self.send_snapshot(client, latest, feed);
            }
            let error = match handshake
                .and_then(|()| client.write())
                .and_then(|count| client.watch().map(|()| count))
            {
                Ok(count) => {
                    sent |= count != 0;
                    if let (Some(latest), Some(after)) = (latest.as_ref(), self.conflate_after) {
                        sent |= self.conflate(client, feed, latest, after);
                    }
                    let pending = client.frames.out.len() - client.sent;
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
                Some(why) => self.drop_client(clients, at, &why),
                None => at += 1,
            }
        }
        sent
    }

    /// A subscriber `after` bytes behind starts to conflate: it gets no more messages of the names and symbols kept,
    /// which are noted instead. Once all but a quarter of `after` wait, it gets their latest values, then every message
    /// again. Returns whether it appended them.
    fn conflate(&self, client: &mut Client, feed: &mut Feed, latest: &Latest, after: usize) -> bool {
        let pending = client.frames.out.len() - client.sent;
        if !client.conflating {
            if pending > after {
                client.conflating = true;
                self.conflations.set(self.conflations.get() + 1);
                info!(
                    "tcp publisher {}: subscriber {} is {pending} bytes behind: it gets the latest values when it \
                     catches up",
                    self.name, client.peer
                );
            }
            return false;
        }
        if pending > after / 4 {
            return false;
        }
        let sequence = feed.sequence;
        let keys = client.changes.drain();
        let count = latest.encode(&mut client.frames, keys, &mut feed.names(), sequence);
        info!(
            "tcp publisher {}: subscriber {} caught up: {count} latest values, then from message {}",
            self.name,
            client.peer,
            sequence + 1
        );
        client.conflating = false;
        true
    }

    /// The next part of the snapshot a subscriber asked for, once it has taken all but a part: the live messages of the
    /// other subscribers never wait for a whole snapshot. Not during its TLS handshake, nor while it conflates. Returns
    /// whether it appended a part.
    fn send_snapshot(&self, client: &mut Client, latest: &Latest, feed: &mut Feed) -> bool {
        if client.conflating || client.frames.out.len() - client.sent >= PART || client.handshaking() {
            return false;
        }
        let Some(snapshot) = &mut client.snapshot else { return false };
        if !latest.encode_part(&mut client.frames, snapshot, PART, &mut feed.names()) {
            return true;
        }
        info!(
            "tcp publisher {}: subscriber {}: {} latest values sent, {} bytes, up to message {}",
            self.name, client.peer, snapshot.values, snapshot.bytes, snapshot.up_to
        );
        self.snapshots.set(self.snapshots.get() + 1);
        client.snapshot = None;
        true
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
            // It sends Snapshot frames, or closes
            let stream = match self.watcher.watch(stream, Interest::Read) {
                Ok(stream) => stream,
                Err(e) => {
                    warn!("tcp publisher {}: subscriber {peer}: can't watch its socket: {e}", self.name);
                    continue;
                }
            };
            let tls = match self.tls.as_ref().map(|config| ServerConnection::new(config.clone())) {
                None => None,
                Some(Ok(connection)) => Some(Box::new(connection)),
                Some(Err(e)) => {
                    warn!("tcp publisher {}: subscriber {peer}: TLS: {e}", self.name);
                    continue;
                }
            };
            info!(
                "tcp publisher {}: subscriber {peer} connected, from message {}",
                self.name,
                running.feed.sequence + 1
            );
            running.clients.push(Client {
                stream,
                interest: Interest::Read,
                peer,
                frames: Stream::new(running.feed.messages.len(), self.hello(running.session)),
                sent: 0,
                tls,
                accepted: Instant::now(),
                conflating: false,
                changes: Changes::default(),
                received: Vec::new(),
                snapshot: None,
            });
            self.clients.set(running.clients.len());
        }
    }

    /// Subscribers send Snapshot frames, or nothing: reads them, and finds the connections they closed. Returns
    /// whether it found any of them.
    fn receive(&self, running: &mut Running) -> bool {
        let Running { feed, latest, clients, .. } = running;
        let mut any = false;
        let mut at = 0;
        while at < clients.len() {
            let client = &mut clients[at];
            let why = match client.read() {
                Ok(true) => Some("closed by the subscriber".to_string()),
                Err(e) => Some(self.failure(client, &e)),
                Ok(false) => match self.requests(client, latest.is_some(), feed.sequence) {
                    Ok(asked) => {
                        any |= asked;
                        None
                    }
                    Err(why) => Some(why),
                },
            };
            match why {
                Some(why) => {
                    self.drop_client(clients, at, &why);
                    any = true;
                }
                None => at += 1,
            }
        }
        any
    }

    /// The whole frames a subscriber sent: each a Snapshot, which asks for the latest values up to the message
    /// `sequence`; a second one while a snapshot goes on asks for the same. Anything else is wrong data. Returns
    /// whether it asked.
    fn requests(&self, client: &mut Client, kept: bool, sequence: u64) -> Result<bool, String> {
        let wrong = |what: String| format!("wrong data from the subscriber: {what}");
        let mut offset = 0;
        let mut asked = false;
        while let Some(frame) = wire::read_frame(&client.received, &mut offset).map_err(|e| wrong(e.0))? {
            if frame.kind != wire::Kind::Snapshot {
                return Err(wrong(format!("a {:?} frame", frame.kind)));
            }
            asked = true;
            if !kept {
                warn!(
                    "tcp publisher {}: subscriber {} asks for the latest values: none kept (snapshot: true or \
                     conflate: true)",
                    self.name, client.peer
                );
            } else if client.snapshot.is_none() {
                client.snapshot = Some(Snapshot::new(sequence));
            }
        }
        client.received.drain(..offset);
        if client.received.len() >= size_of::<wire::Header>() {
            // A whole header, and not a whole frame: a Snapshot is only a header
            return Err(wrong("a frame larger than a Snapshot".into()));
        }
        Ok(asked)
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
                self.drop_client(&mut running.clients, at, &why);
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

    fn drop_client(&self, clients: &mut Vec<Client>, at: usize, why: &str) {
        let client = clients.remove(at);
        warn!("tcp publisher {}: subscriber {} disconnected: {why}", self.name, client.peer);
        self.clients.set(clients.len());
    }
}

impl Client {
    /// Writes as much as the socket takes; with TLS, after the handshake only. Returns the bytes of `out` written.
    fn write(&mut self) -> std::io::Result<usize> {
        let mut written = 0;
        let out = &mut self.frames.out;
        match &mut self.tls {
            None => written = write_some(&mut *self.stream, out, &mut self.sent)?,
            Some(tls) if tls.is_handshaking() => return Ok(0),
            Some(tls) => {
                // A record at a time, once the previous ones are in the socket: rustls never holds more than one
                while send_tls(tls, &mut self.stream)? && self.sent < out.len() {
                    let end = out.len().min(self.sent + RECORD);
                    let count = tls.writer().write(&out[self.sent..end])?;
                    self.sent += count;
                    written += count;
                }
            }
        }
        if self.sent == out.len() {
            out.clear();
            self.sent = 0;
        } else if self.sent > KEEP_SENT {
            out.drain(..self.sent);
            self.sent = 0;
        }
        Ok(written)
    }

    /// The socket wakes the thread when it can take what waits: the frames, or with TLS what TLS has to send (during
    /// the handshake the frames wait for it, and the socket would wake the thread all the time)
    fn watch(&mut self) -> std::io::Result<()> {
        let sending = match &self.tls {
            Some(tls) => tls.wants_write(),
            None => self.sent < self.frames.out.len(),
        };
        let interest = if sending { Interest::ReadWrite } else { Interest::Read };
        if interest != self.interest {
            self.stream.set_interest(interest)?;
            self.interest = interest;
        }
        Ok(())
    }

    /// With TLS, during the handshake: reads and writes what it needs
    fn handshake(&mut self, node: &str) -> std::io::Result<()> {
        let Some(tls) = &mut self.tls else { return Ok(()) };
        if !tls.is_handshaking() {
            return Ok(());
        }
        if receive_tls(tls, &mut self.stream, &mut self.received)? {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        send_tls(tls, &mut self.stream)?;
        if !tls.is_handshaking() {
            let certificate = if tls.peer_certificates().is_some() { ", client certificate" } else { "" };
            info!("tcp publisher {node}: subscriber {}: TLS {}{certificate}", self.peer, describe(tls));
        }
        Ok(())
    }

    /// Reads what the subscriber sent into `received`: Snapshot frames, or nothing. Returns whether it closed the
    /// connection.
    fn read(&mut self) -> std::io::Result<bool> {
        if let Some(tls) = &mut self.tls {
            return receive_tls(tls, &mut self.stream, &mut self.received);
        }
        let mut scratch = [0; 256];
        loop {
            match self.stream.read(&mut scratch) {
                Ok(0) => return Ok(true),
                Ok(count) => self.received.extend_from_slice(&scratch[..count]),
                Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(false),
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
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

/// Reads what the socket has for TLS, and what the subscriber sends in it into `received`. Returns whether it closed.
fn receive_tls(
    tls: &mut ServerConnection,
    stream: &mut TcpStream,
    received: &mut Vec<u8>,
) -> std::io::Result<bool> {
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
                Ok(count) => received.extend_from_slice(&scratch[..count]),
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
            let names: Vec<&str> =
                running.feed.messages.iter().map(|message| message.name.as_str()).collect();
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
