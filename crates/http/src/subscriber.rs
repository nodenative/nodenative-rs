//! The MsgSubscriber HTTP plugin: the messages of the engine, as they are published, to browsers

use std::cell::{Cell, RefCell};
use std::collections::{HashSet, VecDeque};
use std::fmt::{self, Write};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, mpsc as std_mpsc};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use bytes::Bytes;
use http::{HeaderValue, StatusCode, header};
use hyper::body::Frame;
use nodenative_config::{Value, duration};
use nodenative_core::text::{to_json, write_json_string};
use nodenative_core::{MsgSymbols, SymbolId, SymbolStore, SymbolTables};
use nodenative_engine::{NodeResult, NodeRing, RingStart};
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

use crate::json::{entry, error, query_value, symbol_store};
use crate::plugin::{HttpPlugin, PluginContext};
use crate::request::{Body, BoxError, Request, Response, json};
use crate::routes::Routes;
use crate::server::Active;
use crate::websocket::{WebSocket, WebSocketMessage, WebSocketOptions};

/// Messages taken from the ring in one call of the poller, so that the other nodes of the thread get their turn
const BATCH: usize = 256;

/// The longest a long poll waits, in seconds
const MAX_POLL_TIMEOUT: u64 = 60;

/// Sends the messages of the engine to browsers as they are published: a streamed response (lines of JSON, or
/// Server-Sent Events) or a WebSocket, or long polling.
///
/// ```yaml
/// - type: MsgSubscriber
///   path: /api/stream
///   messages: [Quotes, "/Book.*/"]   # the names it sends, or regular expressions between slashes
///   symbols: main                    # optional: names of the symbols, else their IDs
///   capacity: 4096                   # optional: of its ring, in messages
///   history: 1000                    # optional: the messages it keeps for clients that come back
///   heartbeat: 15s                   # optional
///   maxClientBuffer: 1048576         # optional: the bytes that may wait for a client, else it is disconnected
/// ```
///
/// Each message is `{"seq":12,"message":"Quotes","symbol":"AAPL","data":{...}}`, numbered from 1 at the start. A
/// `SymbolIdOf` field of the data is the text of its symbol in the engine's tables.
/// `GET {path}` streams a line of JSON per message, the first `{"seq":N}`, the number of the last message, which comes
/// again as a heartbeat; with `Accept: text/event-stream`, Server-Sent Events; a WebSocket on the same path gets a
/// text message per line. `GET {path}/poll?after=12&timeout=25` answers `{"seq":N,"events":[...]}` once there are
/// messages after 12, or after `timeout` seconds. See `doc/http.md`.
///
/// The publishers write each message into a ring of the server's node, which its thread reads: it encodes each
/// message once, and keeps the last ones for the clients, which the threads of the server send at their own pace.
pub struct MsgSubscriber {
    hub: Arc<Hub>,
    symbols: Option<Arc<SymbolStore>>,
    heartbeat: Duration,
}

impl fmt::Debug for MsgSubscriber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MsgSubscriber")
            .field("messages", &self.hub.names.get())
            .field("symbols", &self.symbols)
            .field("heartbeat", &self.heartbeat)
            .finish_non_exhaustive()
    }
}

impl HttpPlugin for MsgSubscriber {
    fn new(ctx: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        const KEYS: [&str; 6] =
            ["messages", "symbols", "capacity", "history", "heartbeat", "maxClientBuffer"];
        let entry = entry(ctx, "MsgSubscriber", &KEYS)?;
        let Some(messages) = entry.get("messages") else {
            let error =
                "MsgSubscriber needs messages: the names it sends, or regular expressions between slashes";
            return Err(entry.error(error).into());
        };
        let symbols = entry.get("symbols").map(|value| symbol_store(ctx, value)).transpose()?;
        let capacity = number(&entry, "capacity", 4096, 2..=1 << 31, "capacity: from 2 to 2^31 messages")?;
        let history = number(&entry, "history", 1000, 0..=10_000_000, "history: at most 10000000 messages")?;
        let limit =
            number(&entry, "maxClientBuffer", 1 << 20, 1..=u64::MAX, "maxClientBuffer must be more than 0")?;
        let heartbeat = match entry.get("heartbeat") {
            Some(value) => match duration::parse(&value.to::<String>()?) {
                Ok(Duration::ZERO) => return Err(value.error("heartbeat must be more than 0").into()),
                Ok(heartbeat) => heartbeat,
                Err(error) => return Err(value.error(format!("heartbeat: {error}")).into()),
            },
            None => Duration::from_secs(15),
        };
        let ring =
            ctx.node().ring(messages, capacity as usize, MsgSymbols::table_or_any(symbols.as_ref()))?;
        let hub = Arc::new(Hub {
            names: OnceLock::new(),
            history: Mutex::new(History { events: VecDeque::new(), end: 0, last: 0 }),
            changed: watch::Sender::new(0),
            keep: history as usize,
            max_client_buffer: limit,
        });
        let reading = Reading {
            ring,
            started: RefCell::new(None),
            hub: hub.clone(),
            symbols: symbols.clone(),
            tables: ctx.node().symbol_tables(),
            seq: Cell::new(0),
            batch: RefCell::default(),
        };
        // The publishers of the ring wake the thread: no timer
        ctx.poll_due(move || reading.poll(), || None);
        Ok(Self { hub, symbols, heartbeat })
    }

    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        let plugin = self.clone();
        routes.get("/poll", move |request: Request| {
            let response = plugin.long_poll(&request);
            async move { response }
        })?;
        routes.get("/", move |mut request: Request| {
            let response = self.stream(&mut request);
            async move { response }
        })?;
        Ok(())
    }
}

/// A number of the entry, `default` without it: an error outside `range`
fn number(
    entry: &Value,
    key: &str,
    default: u64,
    range: std::ops::RangeInclusive<u64>,
    wrong: &str,
) -> NodeResult<u64> {
    let Some(value) = entry.get(key) else { return Ok(default) };
    let number: u64 = value.to()?;
    if !range.contains(&number) {
        return Err(value.error(wrong).into());
    }
    Ok(number)
}

/// The messages, encoded, that the node's thread shares with the threads of the server
struct Hub {
    /// By kind of frame, once the ring is taken: before the server listens
    names: OnceLock<Vec<String>>,
    history: Mutex<History>,
    /// The number of the last message, after each batch
    changed: watch::Sender<u64>,
    /// Messages kept, at least
    keep: usize,
    /// The bytes that may wait for a client
    max_client_buffer: u64,
}

/// The last messages
struct History {
    events: VecDeque<Event>,
    /// The bytes of JSON of every message since the start
    end: u64,
    /// The number of the last message, 0 before the first
    last: u64,
}

/// A message, as JSON
struct Event {
    seq: u64,
    /// Index of its name
    kind: u32,
    symbol: SymbolId,
    json: Box<str>,
    /// [`History::end`] once it came
    end: u64,
}

impl Event {
    /// Where its bytes start, in [`History::end`]
    fn start(&self) -> u64 {
        self.end - self.json.len() as u64
    }
}

impl History {
    /// The number of the first message it has
    fn first(&self) -> u64 {
        self.events.front().map_or(self.last + 1, |event| event.seq)
    }

    /// It still has every message after `seq`
    fn keeps_after(&self, seq: u64) -> bool {
        seq + 1 >= self.first()
    }
}

impl Hub {
    /// After a batch of the node's thread: keeps the last `keep` messages, and those of the last `maxClientBuffer`
    /// bytes
    fn push(&self, events: impl Iterator<Item = Event>) {
        let mut history = self.history.lock().expect("not poisoned");
        for mut event in events {
            history.end += event.json.len() as u64;
            history.last = event.seq;
            event.end = history.end;
            history.events.push_back(event);
        }
        while history.events.len() > self.keep
            && history
                .events
                .front()
                .is_some_and(|front| history.end - front.start() > self.max_client_buffer)
        {
            history.events.pop_front();
        }
        let last = history.last;
        drop(history);
        self.changed.send_replace(last);
    }

    fn names(&self) -> &[String] {
        self.names.get().map_or(&[], Vec::as_slice)
    }

    /// What a client gets first: the number of the last message, then those after `after` that it missed, with a
    /// `lost` before them if some are not kept anymore. `Err` when that is more than `maxClientBuffer` bytes.
    fn first(&self, client: &mut Client, after: Option<u64>, out: &mut String) -> Result<(), TooSlow> {
        let history = self.history.lock().expect("not poisoned");
        client.heartbeat(history.last, out);
        let Some(after) = after else {
            client.cursor = history.last;
            return Ok(());
        };
        let mut missed = String::new();
        if !self.catch_up(&history, client, after, &mut missed) {
            out.push_str(client.format.lost());
        }
        out.push_str(&missed);
        self.fits(out)
    }

    /// The messages since the client's last ones. `Err` when they are more than `maxClientBuffer` bytes, or some are
    /// not kept anymore: what the client is sent meanwhile didn't leave.
    fn next(&self, client: &mut Client, out: &mut String) -> Result<(), TooSlow> {
        let history = self.history.lock().expect("not poisoned");
        if !history.keeps_after(client.cursor) {
            return Err(TooSlow);
        }
        self.catch_up(&history, client, client.cursor, out);
        self.fits(out)
    }

    fn fits(&self, out: &str) -> Result<(), TooSlow> {
        if out.len() as u64 > self.max_client_buffer {
            return Err(TooSlow);
        }
        Ok(())
    }

    /// The messages after `after` that the client wants, in its format; false if some are not kept anymore, or
    /// `after` is from before a start
    fn catch_up(&self, history: &History, client: &mut Client, after: u64, out: &mut String) -> bool {
        let first = history.first();
        let start = (after + 1).saturating_sub(first).min(history.events.len() as u64);
        for event in history.events.range(start as usize..) {
            if client.remaining == 0 {
                break;
            }
            if client.wants(event) {
                client.remaining -= 1;
                client.format.append(out, event, self.names());
            }
        }
        client.cursor = history.last;
        after <= history.last && after + 1 >= first
    }

    /// The number of the last message
    fn last(&self) -> u64 {
        self.history.lock().expect("not poisoned").last
    }
}

/// A client has more than `maxClientBuffer` bytes waiting
struct TooSlow;

/// How a client gets the messages
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Format {
    /// A line of JSON each
    Lines,
    /// Server-Sent Events
    Events,
    /// A message of a WebSocket each: lines, which it splits
    Socket,
    /// The JSON of each, separated by commas, for the `events` of a long poll
    Poll,
}

impl Format {
    fn append(self, out: &mut String, event: &Event, names: &[String]) {
        match self {
            Self::Lines | Self::Socket => {
                out.push_str(&event.json);
                out.push('\n');
            }
            Self::Events => {
                let name = names.get(event.kind as usize).map_or("", String::as_str);
                let _ = write!(out, "id: {}\nevent: {name}\ndata: {}\n\n", event.seq, event.json);
            }
            Self::Poll => {
                if !out.is_empty() {
                    out.push(',');
                }
                out.push_str(&event.json);
            }
        }
    }

    fn lost(self) -> &'static str {
        match self {
            Self::Events => "event: lost\ndata: {}\n\n",
            _ => "{\"lost\":true}\n",
        }
    }
}

/// What a client wants, and where it is
struct Client {
    /// By kind, `None` for all
    names: Option<Vec<bool>>,
    /// `None` for all
    symbols: Option<HashSet<SymbolId>>,
    /// Messages until it ends: `limit`
    remaining: u64,
    format: Format,
    /// The number of the last message it got, or skipped
    cursor: u64,
}

impl Client {
    fn wants(&self, event: &Event) -> bool {
        self.names.as_ref().is_none_or(|names| names.get(event.kind as usize) == Some(&true))
            && self.symbols.as_ref().is_none_or(|symbols| symbols.contains(&event.symbol))
    }

    /// `{"seq":N}`, or a comment of Server-Sent Events
    fn heartbeat(&self, last: u64, out: &mut String) {
        let _ = match self.format {
            Format::Events => write!(out, ": {last}\n\n"),
            _ => writeln!(out, "{{\"seq\":{last}}}"),
        };
    }
}

impl MsgSubscriber {
    /// A client of the parameters of a request: `messages`, `limit`, `symbols`, `after` (or `Last-Event-ID`, `None`
    /// for from now). Else the error to answer.
    fn client(&self, request: &Request, format: Format) -> Result<(Client, Option<u64>), Response> {
        let query = request.query();
        let mut client = Client { names: None, symbols: None, remaining: u64::MAX, format, cursor: 0 };
        if let Some(value) = query_value(query, "messages") {
            let known = self.hub.names();
            let mut names = vec![false; known.len()];
            for part in value.split(',').filter(|part| !part.is_empty()) {
                let Some(at) = known.iter().position(|name| name == part) else {
                    return Err(error(StatusCode::NOT_FOUND, &format!("no message {part} here")));
                };
                names[at] = true;
            }
            client.names = Some(names);
        }
        if let Some(value) = query_value(query, "limit") {
            client.remaining = match parse(&value) {
                Some(limit) if limit > 0 => limit,
                _ => {
                    return Err(error(
                        StatusCode::BAD_REQUEST,
                        &format!("limit is a number of messages: {value}"),
                    ));
                }
            };
        }
        if let Some(value) = query_value(query, "symbols") {
            let Some(store) = &self.symbols else {
                return Err(error(StatusCode::BAD_REQUEST, "symbols needs the plugin's symbols"));
            };
            let mut symbols = HashSet::new();
            for part in value.split(',').filter(|part| !part.is_empty()) {
                let Some(symbol) = store.find_text(part) else {
                    return Err(error(StatusCode::NOT_FOUND, &format!("unknown symbol {part}")));
                };
                symbols.insert(symbol);
            }
            client.symbols = Some(symbols);
        }
        let after = query_value(query, "after")
            .or_else(|| request.header("last-event-id").map(str::to_string))
            .filter(|text| !text.is_empty());
        let after = match after {
            Some(text) => match parse(&text) {
                Some(after) => Some(after),
                None => {
                    let message = format!("after is the number of a message: {text}");
                    return Err(error(StatusCode::BAD_REQUEST, &message));
                }
            },
            None => None,
        };
        Ok((client, after))
    }

    /// `GET {path}`: a stream of lines of JSON, of Server-Sent Events, or a WebSocket
    fn stream(self: &Arc<Self>, request: &mut Request) -> Response {
        let socket = request.is_websocket();
        let format = match () {
            () if socket => Format::Socket,
            () if request
                .header(header::ACCEPT)
                .is_some_and(|accept| accept.contains("text/event-stream")) =>
            {
                Format::Events
            }
            () => Format::Lines,
        };
        let (client, after) = match self.client(request, format) {
            Ok(client) => client,
            Err(response) => return response,
        };
        let link = Link::of(request);
        let plugin = self.clone();
        if socket {
            // The client has nothing to say: its messages are ignored
            let options = WebSocketOptions { max_message_size: 4096, ..WebSocketOptions::default() };
            let stop = link.stop;
            return WebSocket::accept(request, &options, move |socket| {
                plugin.serve_socket(socket, client, after, stop)
            });
        }
        let (sender, body) = channel();
        tokio::spawn(plugin.serve_stream(client, after, link, sender));
        let mut response = Response::new(body);
        let headers = response.headers_mut();
        let content_type =
            if format == Format::Events { "text/event-stream" } else { "application/x-ndjson" };
        headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        // nginx: don't buffer it
        headers.insert("x-accel-buffering", HeaderValue::from_static("no"));
        response
    }

    async fn serve_stream(
        self: Arc<Self>,
        mut client: Client,
        after: Option<u64>,
        mut link: Link,
        sender: Sender,
    ) {
        let mut changes = self.hub.changed.subscribe();
        let mut out = String::new();
        if self.hub.first(&mut client, after, &mut out).is_err() {
            return self.too_slow("a client of the stream");
        }
        let mut beat = Instant::now() + self.heartbeat;
        loop {
            match self.deliver(sender.send(&mut out, &mut link.stop), &mut changes, client.cursor).await {
                Some(true) => {}
                Some(false) => return,
                None => return self.too_slow("a client of the stream"),
            }
            if client.remaining == 0 {
                return sender.complete.store(true, Ordering::Release);
            }
            while out.is_empty() {
                tokio::select! {
                    biased;
                    () = stopped(&mut link.stop) => return sender.complete.store(true, Ordering::Release),
                    () = sender.chunks.closed() => return,
                    _ = changes.changed() => {
                        if self.hub.next(&mut client, &mut out).is_err() {
                            return self.too_slow("a client of the stream");
                        }
                    }
                    () = tokio::time::sleep_until(beat) => client.heartbeat(self.hub.last(), &mut out),
                }
            }
            beat = Instant::now() + self.heartbeat;
        }
    }

    async fn serve_socket(
        self: Arc<Self>,
        mut socket: WebSocket,
        mut client: Client,
        after: Option<u64>,
        mut stop: Option<watch::Receiver<bool>>,
    ) {
        let mut changes = self.hub.changed.subscribe();
        let mut out = String::new();
        if self.hub.first(&mut client, after, &mut out).is_err() {
            self.too_slow("a WebSocket of the stream");
            return socket.close(WebSocket::POLICY_VIOLATION, "too slow").await;
        }
        let mut beat = Instant::now() + self.heartbeat;
        loop {
            let messages: Vec<_> = out.lines().map(|line| WebSocketMessage::Text(line.into())).collect();
            let send = async {
                tokio::select! {
                    biased;
                    sent = socket.send_all(messages) => sent.is_ok(),
                    () = stopped(&mut stop) => false,
                }
            };
            let sent = self.deliver(send, &mut changes, client.cursor).await;
            out.clear();
            match sent {
                Some(true) => {}
                Some(false) => return,
                None => {
                    self.too_slow("a WebSocket of the stream");
                    return socket.close(WebSocket::POLICY_VIOLATION, "too slow").await;
                }
            }
            if client.remaining == 0 {
                return socket.close(WebSocket::NORMAL, "limit").await;
            }
            loop {
                tokio::select! {
                    biased;
                    // Closed by the client, an error or the stop
                    message = socket.recv() => if message.is_none() {
                        return;
                    },
                    _ = changes.changed() => {
                        if self.hub.next(&mut client, &mut out).is_err() {
                            self.too_slow("a WebSocket of the stream");
                            return socket.close(WebSocket::POLICY_VIOLATION, "too slow").await;
                        }
                        if !out.is_empty() {
                            break;
                        }
                    }
                    () = tokio::time::sleep_until(beat) => {
                        client.heartbeat(self.hub.last(), &mut out);
                        break;
                    }
                }
            }
            beat = Instant::now() + self.heartbeat;
        }
    }

    /// Sends to a client, and watches meanwhile that the plugin still keeps the messages after `cursor`: `None` if not,
    /// else whether it sent. What came meanwhile is marked, for the next read.
    async fn deliver(
        &self,
        send: impl Future<Output = bool>,
        changes: &mut watch::Receiver<u64>,
        cursor: u64,
    ) -> Option<bool> {
        let sent = tokio::select! {
            biased;
            sent = send => Some(sent),
            () = self.left_behind(changes, cursor) => None,
        };
        changes.mark_changed();
        sent
    }

    /// Once the plugin doesn't keep all the messages after `cursor` anymore: the client takes too long to take them
    async fn left_behind(&self, changes: &mut watch::Receiver<u64>, cursor: u64) {
        loop {
            if changes.changed().await.is_err() {
                // The hub is gone: never
                std::future::pending::<()>().await;
            }
            if !self.hub.history.lock().expect("not poisoned").keeps_after(cursor) {
                return;
            }
        }
    }

    fn too_slow(&self, client: &str) {
        let limit = self.hub.max_client_buffer;
        tracing::info!("{client} has more than {limit} bytes waiting: disconnected");
    }

    /// `GET {path}/poll?after=N&timeout=S`: the messages after N, at once if there are, else when some come, or after
    /// the timeout
    fn long_poll(self: &Arc<Self>, request: &Request) -> Response {
        let (mut client, after) = match self.client(request, Format::Poll) {
            Ok(client) => client,
            Err(response) => return response,
        };
        let timeout = match query_value(request.query(), "timeout") {
            Some(value) => match parse(&value).filter(|&timeout| timeout <= MAX_POLL_TIMEOUT) {
                Some(timeout) => timeout,
                None => {
                    let message = format!("timeout is seconds, at most {MAX_POLL_TIMEOUT}: {value}");
                    return error(StatusCode::BAD_REQUEST, &message);
                }
            },
            None => 25,
        };
        let changes = self.hub.changed.subscribe();
        let mut events = String::new();
        {
            let history = self.hub.history.lock().expect("not poisoned");
            let complete = match after {
                Some(after) => self.hub.catch_up(&history, &mut client, after, &mut events),
                None => {
                    client.cursor = history.last;
                    true
                }
            };
            if !events.is_empty() || !complete {
                return json(StatusCode::OK, poll_answer(history.last, !complete, &events));
            }
        }
        // The response timeout doesn't apply to a body that comes later
        let (sender, body) = channel();
        let link = Link::of(request);
        tokio::spawn(self.clone().wait_poll(client, changes, Duration::from_secs(timeout), link, sender));
        let mut response = Response::new(body);
        response.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
        response
    }

    async fn wait_poll(
        self: Arc<Self>,
        mut client: Client,
        mut changes: watch::Receiver<u64>,
        timeout: Duration,
        mut link: Link,
        sender: Sender,
    ) {
        let deadline = Instant::now() + timeout;
        let mut events = String::new();
        let complete = loop {
            tokio::select! {
                biased;
                () = stopped(&mut link.stop) => break true,
                () = sender.chunks.closed() => return,
                _ = changes.changed() => {
                    let history = self.hub.history.lock().expect("not poisoned");
                    let after = client.cursor;
                    let complete = self.hub.catch_up(&history, &mut client, after, &mut events);
                    if !events.is_empty() || !complete {
                        break complete;
                    }
                }
                () = tokio::time::sleep_until(deadline) => break true,
            }
        };
        let mut answer = poll_answer(self.hub.last(), !complete, &events);
        if sender.send(&mut answer, &mut link.stop).await {
            sender.complete.store(true, Ordering::Release);
        }
    }
}

/// `{"seq":N,"lost":true,"events":[...]}`
fn poll_answer(last: u64, lost: bool, events: &str) -> String {
    let lost = if lost { ",\"lost\":true" } else { "" };
    format!("{{\"seq\":{last}{lost},\"events\":[{events}]}}\n")
}

/// A number of digits only
fn parse(text: &str) -> Option<u64> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

/// What a stream keeps of the server: the stop, and the connection busy and the server waiting until it ends
struct Link {
    stop: Option<watch::Receiver<bool>>,
    _active: Option<Active>,
    _finished: Option<std_mpsc::Sender<()>>,
}

impl Link {
    fn of(request: &Request) -> Self {
        let server = request.connection().server.as_ref();
        Self {
            stop: server.map(|server| server.stop.clone()),
            _active: server.map(|server| server.activity.start()),
            _finished: server.map(|server| server.finished.clone()),
        }
    }
}

/// Once the server stops; never without a server
async fn stopped(stop: &mut Option<watch::Receiver<bool>>) {
    match stop {
        // An error: the server dropped its sender, it stops too
        Some(stop) => drop(stop.wait_for(|stopping| *stopping).await),
        None => std::future::pending().await,
    }
}

/// The task of a response whose body comes later, and the body
fn channel() -> (Sender, Body) {
    let (chunks, receiver) = mpsc::channel(1);
    let complete = Arc::new(AtomicBool::new(false));
    let body = Body::boxed(ChannelBody { chunks: receiver, complete: complete.clone() });
    (Sender { chunks, complete }, body)
}

/// Sends the parts of a body
struct Sender {
    /// Room for one: it waits while the client doesn't read
    chunks: mpsc::Sender<Bytes>,
    /// The body ends without error: else the connection is closed, or the stream reset
    complete: Arc<AtomicBool>,
}

impl Sender {
    /// Sends what `out` has, and empties it. False if the client is gone, or the server stops: the body then ends.
    async fn send(&self, out: &mut String, stop: &mut Option<watch::Receiver<bool>>) -> bool {
        let chunk = Bytes::from(std::mem::take(out));
        tokio::select! {
            biased;
            sent = self.chunks.send(chunk) => sent.is_ok(),
            () = stopped(stop) => {
                self.complete.store(true, Ordering::Release);
                false
            }
        }
    }
}

/// A body whose parts a task sends: an error if the task ends without [`Sender::complete`]
struct ChannelBody {
    chunks: mpsc::Receiver<Bytes>,
    complete: Arc<AtomicBool>,
}

impl hyper::body::Body for ChannelBody {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        Poll::Ready(match ready!(self.chunks.poll_recv(cx)) {
            Some(chunk) => Some(Ok(Frame::data(chunk))),
            None if self.complete.load(Ordering::Acquire) => None,
            None => Some(Err("the client is too slow".into())),
        })
    }
}

/// On the node's thread: takes the messages of the ring, and gives them to the threads of the server
struct Reading {
    ring: NodeRing,
    /// Once taken: on the first call, before the server listens
    started: RefCell<Option<RingStart>>,
    hub: Arc<Hub>,
    symbols: Option<Arc<SymbolStore>>,
    /// For the text of the symbols of SymbolIdOf fields
    tables: Arc<dyn SymbolTables + Send + Sync>,
    /// The number of the last message
    seq: Cell<u64>,
    batch: RefCell<Vec<Event>>,
}

impl Reading {
    fn poll(&self) -> bool {
        let mut started = self.started.borrow_mut();
        if started.is_none() {
            let Some(start) = self.ring.take() else { return false };
            let _ = self.hub.names.set(start.messages.iter().map(|message| message.name.clone()).collect());
            *started = Some(start);
        }
        let RingStart { reader, messages, .. } = started.as_mut().expect("taken");
        let mut batch = self.batch.borrow_mut();
        let mut seq = self.seq.get();
        reader.poll(BATCH, |frame| {
            let (symbol, record) = frame.bytes.split_at(size_of::<SymbolId>());
            let symbol: SymbolId = bytemuck::pod_read_unaligned(symbol);
            let message = &messages[frame.kind as usize];
            seq += 1;
            let mut json = format!("{{\"seq\":{seq},\"message\":");
            write_json_string(&mut json, &message.name);
            if symbol != SymbolId::UNDEFINED {
                json.push_str(",\"symbol\":");
                match &self.symbols {
                    Some(store) => write_json_string(&mut json, &store.text(symbol)),
                    None => {
                        let _ = write!(json, "{}", symbol.0);
                    }
                }
            }
            json.push_str(",\"data\":");
            json.push_str(&to_json(message.info, record, Some(&*self.tables)));
            json.push('}');
            batch.push(Event { seq, kind: frame.kind, symbol, json: json.into(), end: 0 });
        });
        if batch.is_empty() {
            return false;
        }
        self.seq.set(seq);
        self.hub.push(batch.drain(..));
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hub(keep: usize, max_client_buffer: u64) -> Hub {
        Hub {
            names: OnceLock::from(vec!["Quotes".to_string(), "Orders".to_string()]),
            history: Mutex::new(History { events: VecDeque::new(), end: 0, last: 0 }),
            changed: watch::Sender::new(0),
            keep,
            max_client_buffer,
        }
    }

    /// Messages of 10 bytes, of `kind` and the symbol `seq % 2`
    fn push(hub: &Hub, seqs: std::ops::RangeInclusive<u64>, kind: u32) {
        let json = |seq: u64| format!("{{\"seq\":{seq:02}}}").into_boxed_str();
        hub.push(seqs.map(|seq| Event { seq, kind, symbol: SymbolId(seq % 2), json: json(seq), end: 0 }));
    }

    fn client(format: Format) -> Client {
        Client { names: None, symbols: None, remaining: u64::MAX, format, cursor: 0 }
    }

    fn seqs(hub: &Hub) -> Vec<u64> {
        hub.history.lock().unwrap().events.iter().map(|event| event.seq).collect()
    }

    #[test]
    fn keeps_history_and_max_client_buffer() {
        // At least 2, and those of the last 25 bytes
        let hub = hub(2, 25);
        push(&hub, 1..=5, 0);
        assert_eq!(seqs(&hub), [4, 5]);
        assert_eq!(*hub.changed.borrow(), 5);
        let hub = super::tests::hub(3, 25);
        push(&hub, 1..=5, 0);
        assert_eq!(seqs(&hub), [3, 4, 5]);
        let hub = super::tests::hub(0, 30);
        push(&hub, 1..=5, 0);
        assert_eq!(seqs(&hub), [3, 4, 5]);
        let hub = super::tests::hub(0, 1);
        push(&hub, 1..=2, 0);
        assert_eq!(seqs(&hub), [] as [u64; 0]);
        assert_eq!(hub.history.lock().unwrap().first(), 3);
    }

    #[test]
    fn lost_messages() {
        let hub = hub(2, 25);
        push(&hub, 1..=5, 0);
        let history = hub.history.lock().unwrap();
        let caught = |after: u64| {
            let mut out = String::new();
            let complete = hub.catch_up(&history, &mut client(Format::Lines), after, &mut out);
            (complete, out)
        };
        assert_eq!(caught(2), (false, "{\"seq\":04}\n{\"seq\":05}\n".into()));
        assert_eq!(caught(3), (true, "{\"seq\":04}\n{\"seq\":05}\n".into()));
        assert_eq!(caught(4), (true, "{\"seq\":05}\n".into()));
        assert_eq!(caught(5), (true, String::new()));
        // From before a start
        assert_eq!(caught(6), (false, String::new()));
        drop(history);
        let empty = super::tests::hub(2, 25);
        let history = empty.history.lock().unwrap();
        let mut out = String::new();
        assert!(empty.catch_up(&history, &mut client(Format::Lines), 0, &mut out));
        assert!(!empty.catch_up(&history, &mut client(Format::Lines), 1, &mut out));
    }

    #[test]
    fn a_client_whose_messages_are_gone_is_too_slow() {
        let hub = hub(2, 25);
        push(&hub, 1..=3, 0);
        let mut slow = client(Format::Lines);
        let mut out = String::new();
        hub.first(&mut slow, None, &mut out).ok().unwrap();
        assert_eq!((slow.cursor, out.as_str()), (3, "{\"seq\":3}\n"));
        // Only Orders: few bytes, but the messages after its last one are gone
        slow.names = Some(vec![false, true]);
        push(&hub, 4..=6, 0);
        assert_eq!(seqs(&hub), [5, 6]);
        out.clear();
        assert!(hub.next(&mut slow, &mut out).is_err());
        let mut fast = client(Format::Lines);
        fast.cursor = 4;
        hub.next(&mut fast, &mut out).ok().unwrap();
        assert_eq!((fast.cursor, out.as_str()), (6, "{\"seq\":05}\n{\"seq\":06}\n"));
        // More than maxClientBuffer to send
        push(&hub, 7..=9, 1);
        out.clear();
        assert!(hub.next(&mut fast, &mut out).is_err());
        let mut first = String::new();
        assert!(hub.first(&mut client(Format::Lines), Some(6), &mut first).is_err());
    }

    #[test]
    fn formats_and_filters() {
        let hub = hub(10, 1000);
        push(&hub, 1..=2, 0);
        push(&hub, 3..=4, 1);
        let history = hub.history.lock().unwrap();
        let mut events = client(Format::Events);
        events.symbols = Some(HashSet::from([SymbolId(0)]));
        let mut out = String::new();
        hub.catch_up(&history, &mut events, 0, &mut out);
        let expected =
            "id: 2\nevent: Quotes\ndata: {\"seq\":02}\n\nid: 4\nevent: Orders\ndata: {\"seq\":04}\n\n";
        assert_eq!(out, expected);
        let mut poll = client(Format::Poll);
        poll.names = Some(vec![false, true]);
        out.clear();
        hub.catch_up(&history, &mut poll, 0, &mut out);
        assert_eq!(out, "{\"seq\":03},{\"seq\":04}");
        let mut limited = client(Format::Socket);
        limited.remaining = 3;
        out.clear();
        hub.catch_up(&history, &mut limited, 0, &mut out);
        assert_eq!((limited.remaining, out.as_str()), (0, "{\"seq\":01}\n{\"seq\":02}\n{\"seq\":03}\n"));
        assert_eq!(Format::Events.lost(), "event: lost\ndata: {}\n\n");
        assert_eq!(Format::Socket.lost(), "{\"lost\":true}\n");
    }

    #[test]
    fn max_client_buffer_bytes_may_wait() {
        let hub = hub(10, 22);
        push(&hub, 1..=2, 0);
        let mut fits = client(Format::Lines);
        let mut out = String::new();
        hub.next(&mut fits, &mut out).ok().unwrap();
        assert_eq!(out.len(), 22);
        let hub = super::tests::hub(10, 21);
        push(&hub, 1..=2, 0);
        assert!(hub.next(&mut client(Format::Lines), &mut String::new()).is_err());
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap()
    }

    /// A stream of the plugin without server, its task and its body
    fn stream(hub: Hub) -> (Arc<MsgSubscriber>, tokio::task::JoinHandle<()>, Body) {
        let heartbeat = Duration::from_secs(3600);
        let plugin = Arc::new(MsgSubscriber { hub: Arc::new(hub), symbols: None, heartbeat });
        let (sender, body) = channel();
        let link = Link { stop: None, _active: None, _finished: None };
        let task = tokio::spawn(plugin.clone().serve_stream(client(Format::Lines), None, link, sender));
        (plugin, task, body)
    }

    #[test]
    fn the_task_of_a_client_that_left_ends() {
        runtime().block_on(async {
            let (_plugin, task, body) = stream(hub(10, 1000));
            tokio::time::sleep(Duration::from_millis(10)).await;
            drop(body);
            tokio::time::timeout(Duration::from_secs(1), task).await.unwrap().unwrap();
        });
    }

    #[test]
    fn what_comes_while_a_client_waits_is_sent_next() {
        use http_body_util::BodyExt;

        runtime().block_on(async {
            let (plugin, task, mut body) = stream(hub(100, 1000));
            tokio::time::sleep(Duration::from_millis(10)).await;
            push(&plugin.hub, 1..=1, 0);
            tokio::time::sleep(Duration::from_millis(10)).await;
            // It waits to send 1: 2 comes meanwhile, and is kept
            push(&plugin.hub, 2..=2, 0);
            tokio::time::sleep(Duration::from_millis(10)).await;
            let mut frames = Vec::new();
            for _ in 0..3 {
                let frame = tokio::time::timeout(Duration::from_secs(1), body.frame()).await.unwrap();
                frames.push(frame.unwrap().unwrap().into_data().unwrap());
            }
            assert_eq!(frames, ["{\"seq\":0}\n", "{\"seq\":01}\n", "{\"seq\":02}\n"]);
            assert!(!task.is_finished());
            task.abort();
        });
    }

    #[test]
    fn a_client_that_reads_nothing_is_disconnected() {
        use http_body_util::BodyExt;

        runtime().block_on(async {
            let (plugin, task, mut body) = stream(hub(2, 1000));
            tokio::time::sleep(Duration::from_millis(10)).await;
            // The first part waits in the body, the next for room: it never goes
            push(&plugin.hub, 1..=1, 0);
            tokio::time::sleep(Duration::from_millis(10)).await;
            assert!(!task.is_finished());
            // The messages it hasn't got go
            push(&plugin.hub, 2..=200, 0);
            tokio::time::timeout(Duration::from_secs(1), task).await.unwrap().unwrap();
            let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
            assert_eq!(first, "{\"seq\":0}\n");
            assert_eq!(body.frame().await.unwrap().unwrap_err().to_string(), "the client is too slow");
        });
    }

    #[test]
    fn numbers() {
        assert_eq!(parse("0"), Some(0));
        assert_eq!(parse("18446744073709551615"), Some(u64::MAX));
        assert_eq!(parse("18446744073709551616"), None);
        assert_eq!(parse(""), None);
        assert_eq!(parse("+1"), None);
        assert_eq!(parse("1 "), None);
    }
}
