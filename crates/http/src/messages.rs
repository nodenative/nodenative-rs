//! The HTTP plugins of the engine's messages: MsgPublisher (JSON to messages) and Lvc (the latest messages as JSON)

use std::cell::{OnceCell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::fmt::{self, Write};
use std::future::Future;
use std::sync::{Arc, mpsc};

use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::stream::FuturesOrdered;
use http::StatusCode;
use nodenative_config::Kind;
use nodenative_core::text::{JsonRecords, to_json, write_json_string};
use nodenative_core::{MsgSymbols, PublishError, RawRecord, RecordInfo, SymbolId, SymbolStore, SymbolTables};
use nodenative_engine::{NamedPublisher, NodeResult, RawLvcReader, ThreadWaker};
use serde_json::value::RawValue;
use tokio::sync::oneshot;

use crate::json::{entry, error, path_value, symbol_store};
use crate::plugin::{HttpPlugin, PluginContext};
use crate::request::{Request, Response, json};
use crate::routes::Routes;
use crate::websocket::{WebSocket, WebSocketMessage, WebSocketOptions};

/// The requests the node's thread takes in one turn, so that its other nodes get their turn
const BATCH: usize = 64;

/// The messages of a WebSocket that wait for their answers: it reads no more meanwhile
const MAX_PENDING: usize = 1024;

/// What the node's thread answers: the number of messages published, or the status and the error
type Published = Result<usize, (StatusCode, String)>;

/// A request for the node's thread
struct Job {
    /// Index in the names of the node's thread
    name: usize,
    symbol: SymbolId,
    body: Bytes,
    answer: oneshot::Sender<Published>,
}

/// Publishes messages that requests bring as JSON.
///
/// ```yaml
/// - type: MsgPublisher
///   path: /publish
///   symbols: main                  # optional: the symbol type of the paths
///   messages:                      # the names it publishes, and their types
///     Orders: trading.Order
///     Book: { type: md.Book, capacities: [64, 256] }
/// ```
///
/// `POST {path}/{message}`, or `{path}/{message}/{symbol}` with `symbols`: the body is the JSON of a message (its
/// fields; those missing are 0), or an array of them. Every message is read before any is published. It answers 200
/// `{"published":n}`; 400 for a body that isn't one, with the error; 404 for a name it doesn't publish, or an unknown
/// symbol: it never adds one. The symbol is the name of a `MainSymbol` (`BRK%20B`), else the ID. A `SymbolIdOf` field
/// is the text of a symbol of the engine's tables, its ID, or null.
///
/// The messages are published on the node's thread: the threads of the server send it the requests, and the node's
/// thread publishes them in the order they came. The nodes of other threads subscribe through a `Disruptor` node.
pub struct MsgPublisher {
    /// Index of each name on the node's thread
    names: BTreeMap<String, usize>,
    symbols: Option<Arc<SymbolStore>>,
    jobs: mpsc::Sender<Job>,
    /// Wakes the node's thread for a job
    waker: ThreadWaker,
}

impl fmt::Debug for MsgPublisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MsgPublisher")
            .field("names", &self.names.keys())
            .field("symbols", &self.symbols)
            .finish()
    }
}

impl HttpPlugin for MsgPublisher {
    fn new(ctx: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        let entry = entry(ctx, "MsgPublisher", &["messages", "symbols"])?;
        let Some(messages) = entry.get("messages") else {
            let error = "MsgPublisher needs messages: the names it publishes and their types";
            return Err(entry.error(error).into());
        };
        if matches!(&messages.kind, Kind::Map(entries) if entries.is_empty()) {
            return Err(messages
                .error("messages: give the names it publishes, e.g. Orders: trading.Order")
                .into());
        }
        let symbols = entry.get("symbols").map(|value| symbol_store(ctx, value)).transpose()?;
        let publishers = ctx.node().raw_publishers(messages, MsgSymbols::table_or_any(symbols.as_ref()))?;
        let names = publishers.iter().enumerate().map(|(at, named)| (named.name.clone(), at)).collect();
        let (jobs, receiver) = mpsc::channel();
        let publishing = Publishing {
            names: publishers,
            tables: ctx.node().symbol_tables(),
            jobs: receiver,
            started: OnceCell::new(),
            buffer: RefCell::default(),
        };
        // The routes wake the thread when they send a job: no timer
        ctx.poll_due(move || publishing.poll(), || None);
        Ok(Self { names, symbols, jobs, waker: ctx.node().waker() })
    }

    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        let publish = {
            let plugin = self.clone();
            move |request: Request| {
                let plugin = plugin.clone();
                async move { plugin.publish(request).await }
            }
        };
        routes.post("/:message", publish.clone())?;
        if self.symbols.is_some() {
            routes.post("/:message/:symbol", publish)?;
        }
        routes.get("/", move |mut request: Request| {
            let plugin = self.clone();
            async move {
                if !request.is_websocket() {
                    let message = "POST a message to its name, or open a WebSocket here";
                    return error(StatusCode::NOT_FOUND, message);
                }
                WebSocket::accept(&mut request, &WebSocketOptions::default(), |socket| plugin.serve(socket))
            }
        })?;
        Ok(())
    }
}

impl MsgPublisher {
    /// A POST
    async fn publish(&self, request: Request) -> Response {
        let message = path_value(&request, "message");
        let symbol = request.values().get("symbol").map(|_| path_value(&request, "symbol"));
        match self.submit(&message, symbol.as_deref(), request.body().clone()).await {
            Ok(count) => json(StatusCode::OK, format!("{{\"published\":{count}}}\n")),
            Err((status, message)) => error(status, &message),
        }
    }

    /// Finds the name and the symbol here, and has the node's thread publish the messages of the body
    fn submit(
        &self,
        message: &str,
        symbol: Option<&str>,
        body: Bytes,
    ) -> impl Future<Output = Published> + use<> {
        let sent = self.send(message, symbol, body);
        async move {
            let stops = (StatusCode::SERVICE_UNAVAILABLE, "the server stops".to_string());
            sent?.await.unwrap_or(Err(stops))
        }
    }

    fn send(
        &self,
        message: &str,
        symbol: Option<&str>,
        body: Bytes,
    ) -> Result<oneshot::Receiver<Published>, (StatusCode, String)> {
        let Some(&name) = self.names.get(message) else {
            return Err((StatusCode::NOT_FOUND, format!("no message {message} here")));
        };
        let symbol = match (&self.symbols, symbol) {
            (Some(store), Some(text)) => store
                .find_text(text)
                .ok_or_else(|| (StatusCode::NOT_FOUND, format!("unknown symbol {text}")))?,
            _ => SymbolId::UNDEFINED,
        };
        let (answer, answered) = oneshot::channel();
        // The node's thread drops the receiver once the server closed: the answer then tells it
        let _ = self.jobs.send(Job { name, symbol, body, answer });
        self.waker.wake();
        Ok(answered)
    }

    /// The messages of a WebSocket, each published as a POST, and answered in their order. The next ones are read
    /// while the node's thread publishes.
    async fn serve(self: Arc<Self>, mut socket: WebSocket) {
        let mut pending = FuturesOrdered::new();
        loop {
            tokio::select! {
                Some(answer) = pending.next(), if !pending.is_empty() => {
                    if socket.send(WebSocketMessage::Text(answer)).await.is_err() {
                        break;
                    }
                }
                message = socket.recv(), if pending.len() < MAX_PENDING => match message {
                    Some(message) => pending.push_back(self.socket_message(message)),
                    None => break,
                },
            }
        }
    }

    /// `{"message": "Orders", "symbol": "AAPL", "data": {...} or [...], "id": ...}`: the answer, `{"id": ...,
    /// "published": n}` or `{"id": ..., "error": "...", "status": 404}`
    fn socket_message(&self, message: WebSocketMessage) -> impl Future<Output = String> + use<> {
        let (id, published) = match self.read_socket_message(&message) {
            Ok(read) => (read.id, Ok(self.submit(&read.message, read.symbol.as_deref(), read.data))),
            Err((id, why)) => (id, Err((StatusCode::BAD_REQUEST, why.to_string()))),
        };
        async move {
            let published = match published {
                Ok(submitted) => submitted.await,
                Err(refused) => Err(refused),
            };
            let mut answer = String::from("{");
            if let Some(id) = id {
                let _ = write!(answer, "\"id\":{id},");
            }
            match published {
                Ok(count) => {
                    let _ = write!(answer, "\"published\":{count}}}");
                }
                Err((status, message)) => {
                    answer.push_str("\"error\":");
                    write_json_string(&mut answer, &message);
                    let _ = write!(answer, ",\"status\":{}}}", status.as_u16());
                }
            }
            answer
        }
    }
}

/// A message of a WebSocket, read
struct SocketMessage {
    /// As it came, the JSON of any value
    id: Option<String>,
    message: String,
    symbol: Option<String>,
    /// The JSON of a message, or of an array of them
    data: Bytes,
}

impl MsgPublisher {
    /// The parts of a message of a WebSocket, or why it is wrong, with its `id` if it has one
    fn read_socket_message(
        &self,
        message: &WebSocketMessage,
    ) -> Result<SocketMessage, (Option<String>, &'static str)> {
        let not_object = (None, "a message is a JSON object: {\"message\": ..., \"data\": ...}");
        let WebSocketMessage::Text(text) = message else { return Err(not_object) };
        // The values as their text: data goes to the node's thread, id back as it came
        let fields: HashMap<String, Box<RawValue>> = serde_json::from_str(text).map_err(|_| not_object)?;
        let id = fields.get("id").map(|id| id.get().to_string());
        let message = fields.get("message").and_then(|name| serde_json::from_str::<String>(name.get()).ok());
        let (Some(message), Some(data)) = (message, fields.get("data")) else {
            return Err((id, "a message needs message (its name) and data"));
        };
        let symbol = match fields.get("symbol") {
            None => None,
            Some(_) if self.symbols.is_none() => return Err((id, "no symbols here")),
            Some(symbol) => match serde_json::from_str::<String>(symbol.get()) {
                Ok(symbol) => Some(symbol),
                Err(_) => return Err((id, "symbol is the text of a symbol")),
            },
        };
        Ok(SocketMessage { id, message, symbol, data: Bytes::from(data.get().to_string()) })
    }
}

/// What publishes on the node's thread
struct Publishing {
    names: Vec<NamedPublisher>,
    /// For the SymbolIdOf fields of the messages
    tables: Arc<dyn SymbolTables + Send + Sync>,
    jobs: mpsc::Receiver<Job>,
    /// The version and capacities of each name, from the start
    started: OnceCell<Vec<(&'static RecordInfo, Vec<u32>, usize)>>,
    /// The records of a request
    buffer: RefCell<Vec<u64>>,
}

impl Publishing {
    fn poll(&self) -> bool {
        let mut any = false;
        for _ in 0..BATCH {
            let Ok(job) = self.jobs.try_recv() else { break };
            // The client may be gone
            let _ = job.answer.send(self.publish(job.name, job.symbol, &job.body));
            any = true;
        }
        any
    }

    fn publish(&self, name: usize, symbol: SymbolId, body: &[u8]) -> Published {
        let not_json = |why: &dyn fmt::Display| {
            let message = format!("the body is the JSON of a message, or an array of them: {why}");
            (StatusCode::BAD_REQUEST, message)
        };
        let text = std::str::from_utf8(body).map_err(|e| not_json(&e))?;
        let records = JsonRecords::parse(text).map_err(|e| not_json(&e))?;
        let started = self.started.get_or_init(|| {
            let started = self.names.iter().map(|named| {
                let (info, capacities) = (named.dispatcher.info(), named.dispatcher.capacities());
                let size = info.required_size(&capacities).expect("the dispatcher checked the capacities");
                (info, capacities, size)
            });
            started.collect()
        });
        let (info, capacities, size) = &started[name];
        let mut buffer = self.buffer.borrow_mut();
        buffer.clear();
        buffer.resize(size / 8 * records.len(), 0);
        let bytes: &mut [u8] = bytemuck::cast_slice_mut(buffer.as_mut_slice());
        // Every message is read before any is published
        for (i, record) in bytes.chunks_exact_mut(*size).enumerate() {
            info.init_record(record, capacities);
            records.read(i, info, record, Some(&*self.tables)).map_err(|e| match records.is_array() {
                true => (StatusCode::BAD_REQUEST, format!("[{i}] {e}")),
                false => (StatusCode::BAD_REQUEST, e.to_string()),
            })?;
        }
        let publisher = &self.names[name].publisher;
        for (i, record) in bytes.chunks_exact(*size).enumerate() {
            // SAFETY: a record of the dispatcher's version with its capacities (init_record), aligned to 8: the
            // buffer is of u64, and size is a multiple of 8
            let published = unsafe { publisher.publish(symbol, RawRecord::from(record)) };
            match published {
                Ok(()) => {}
                Err(e @ PublishError::Invalid) => {
                    return Err((StatusCode::BAD_REQUEST, format!("message {i}: {e}")));
                }
                Err(e) => return Err((StatusCode::INTERNAL_SERVER_ERROR, format!("message {i}: {e}"))),
            }
        }
        Ok(records.len())
    }
}

/// The latest messages of `LVC` nodes as JSON.
///
/// ```yaml
/// - { type: Lvc, path: /latest, messages: [Quotes], symbols: main }
/// ```
///
/// `GET {path}/{message}/{symbol}`: `{"symbol":"AAPL","version":12,"message":{...}}`, the latest message of the
/// symbol, 404 if none. `GET {path}/{message}`: an array of them, of every symbol with a message. The symbol is the name
/// of a `MainSymbol`, else the ID; so is a `SymbolIdOf` field. Every thread of the server reads the LVC.
pub struct Lvc {
    store: Arc<SymbolStore>,
    /// For the text of the symbols of SymbolIdOf fields
    tables: Arc<dyn SymbolTables + Send + Sync>,
    readers: BTreeMap<String, RawLvcReader>,
}

impl fmt::Debug for Lvc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Lvc").field("store", &self.store).field("messages", &self.readers.keys()).finish()
    }
}

impl HttpPlugin for Lvc {
    fn new(ctx: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        let entry = entry(ctx, "Lvc", &["messages", "symbols"])?;
        let names = match entry.get("messages").map(|value| &value.kind) {
            Some(Kind::List(items)) if !items.is_empty() => items,
            found => {
                let at = entry.get("messages").filter(|_| found.is_some()).unwrap_or(&entry);
                return Err(at.error("Lvc needs messages: a list of the names that LVC nodes keep").into());
            }
        };
        let Some(symbols) = entry.get("symbols") else {
            return Err(entry.error("Lvc needs symbols: the symbol type of the LVC nodes").into());
        };
        let store = symbol_store(ctx, symbols)?;
        let mut readers = BTreeMap::new();
        for value in names {
            let name: String = value.to()?;
            if readers.contains_key(&name) {
                return Err(value.error(format!("the message {name} is there twice")).into());
            }
            // It finds the symbols by name in its table
            let reader =
                ctx.node().raw_lvc(&name, MsgSymbols::Table { store: store.clone(), or_none: false });
            readers.insert(name, reader);
        }
        Ok(Self { store, tables: ctx.node().symbol_tables(), readers })
    }

    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        let plugin = self.clone();
        routes.get("/:message/:symbol", move |request| {
            let response = plugin.one(&request);
            async move { response }
        })?;
        routes.get("/:message", move |request| {
            let response = self.all(&request);
            async move { response }
        })?;
        Ok(())
    }
}

impl Lvc {
    fn reader(&self, request: &Request) -> Result<&RawLvcReader, Response> {
        let message = path_value(request, "message");
        self.readers
            .get(&message)
            .ok_or_else(|| error(StatusCode::NOT_FOUND, &format!("no message {message} here")))
    }

    /// The latest message of a symbol
    fn one(&self, request: &Request) -> Response {
        let reader = match self.reader(request) {
            Ok(reader) => reader,
            Err(response) => return response,
        };
        let text = path_value(request, "symbol");
        let mut body = String::new();
        let mut buffer = Vec::new();
        match self.store.find_text(&text) {
            Some(symbol) if self.append(&mut body, reader, symbol, &mut buffer) => {
                body.push('\n');
                json(StatusCode::OK, body)
            }
            _ => error(StatusCode::NOT_FOUND, &format!("no message {} of {text}", reader.message())),
        }
    }

    /// The latest message of every symbol that has one
    fn all(&self, request: &Request) -> Response {
        let reader = match self.reader(request) {
            Ok(reader) => reader,
            Err(response) => return response,
        };
        let mut body = String::from("[");
        let mut buffer = Vec::new();
        for id in 0..self.store.len() {
            let before = body.len();
            if before > 1 {
                body.push(',');
            }
            if !self.append(&mut body, reader, SymbolId(id), &mut buffer) {
                body.truncate(before);
            }
        }
        body.push_str("]\n");
        json(StatusCode::OK, body)
    }

    /// `{"symbol":...,"version":...,"message":...}`, false if the symbol has no message
    fn append(
        &self,
        out: &mut String,
        reader: &RawLvcReader,
        symbol: SymbolId,
        buffer: &mut Vec<u64>,
    ) -> bool {
        let Some((version, record)) = reader.read(symbol, buffer) else { return false };
        out.push_str("{\"symbol\":");
        write_json_string(out, &self.store.text(symbol));
        let _ = write!(out, ",\"version\":{version},\"message\":");
        out.push_str(&to_json(reader.info(), record.bytes(), Some(&*self.tables)));
        out.push('}');
        true
    }
}
