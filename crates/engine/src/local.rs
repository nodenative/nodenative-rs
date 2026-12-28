//! What one thread of an engine has: its nodes, and its part of the message names

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;
use std::rc::Rc;
use std::sync::atomic::AtomicU8;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use nodenative_channel as channel;
use nodenative_core::latency::{LatencyRecorder, cpu_ticks};
use nodenative_core::table::Table;
use nodenative_core::{
    Dispatcher, Message, MsgSymbols, RawPublisher, RawRecord, RecordInfo, Symbol, SymbolId, SymbolStore,
    SymbolTable, SymbolTables,
};
use parking_lot::{Mutex, RwLock};
use tracing::error;

use crate::conflated;
use crate::disruptor::{FullReport, Gate};
use crate::error::EngineError;
use crate::latency::{LatencyConfig, LatencyEntry};
use crate::lvc::{LvcReader, RawLvcReader, ReaderSlot};
use crate::node::{AnyNode, NodeInfo, Phase};
use crate::registry::Registry;
use crate::ring::RingSlot;
use crate::symbol_subscriber::Filler;
use crate::tables::TableDatabase;
use crate::thread::{Look, Readers, Readiness, Sleeper};

/// What all threads of an engine see
pub(crate) struct Shared {
    pub registry: Registry,
    pub symbols: RwLock<Vec<Arc<SymbolStore>>>,
    /// Of reference data, added before the start
    pub tables: RwLock<Vec<Arc<Table>>>,
    /// Of the queries, with the tables: opened by the first query. Locked before `tables`, everywhere.
    database: Mutex<Option<Box<dyn TableDatabase>>>,
    names: Mutex<Names>,
    /// The first thread that panicked
    pub panicked: OnceLock<String>,
    /// Of the `LVC` nodes, until the start gives them their cells
    lvc_readers: Mutex<Vec<Arc<ReaderSlot>>>,
    /// Of the nodes that asked for a ring of their own
    rings: Mutex<Vec<Arc<RingSlot>>>,
    /// The symbols of the message names of the config that name them, by name
    configured: Mutex<BTreeMap<String, MsgSymbols>>,
    /// The config of the monitor, and the stages of the nodes until it takes them
    latency: Mutex<Latencies>,
}

#[derive(Default)]
pub(crate) struct Latencies {
    pub config: LatencyConfig,
    /// The config has the `latency` section
    pub section: bool,
    pub stages: Vec<LatencyEntry>,
}

#[derive(Default)]
struct Names {
    known: BTreeMap<String, Name>,
    /// Those with a publisher, in the order they got it
    announced: Vec<String>,
}

/// What the dispatchers of a message name have in common on all threads
#[derive(Clone)]
pub(crate) struct Name {
    pub info: &'static RecordInfo,
    pub capacities: Vec<u32>,
}

/// The tables of the engine, those added later too
impl SymbolTables for Shared {
    fn find(&self, symbol_type: &RecordInfo) -> Option<Arc<SymbolStore>> {
        self.symbols.read().find(symbol_type)
    }
}

/// The symbol tables of an engine, those added later too, for a node that finds the tables it needs once it starts:
/// those that the `SymbolIdOf` fields of the messages it carries name ([`NodeContext::symbol_stores`](
/// crate::NodeContext::symbol_stores))
#[derive(Clone)]
pub struct SymbolStores(Arc<Shared>);

impl fmt::Debug for SymbolStores {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<_> = self.0.symbols.read().iter().map(|store| store.info().name).collect();
        write!(f, "SymbolStores({})", names.join(", "))
    }
}

impl SymbolStores {
    /// The table of a symbol type, or the only one of a type derived from it
    pub fn of(&self, symbol_type: &RecordInfo) -> Result<Arc<SymbolStore>, EngineError> {
        self.0.store_of(symbol_type)
    }
}

/// The queries of SQL over the tables of an engine, from any thread, one at a time: as
/// [`Engine::query`](crate::Engine::query), for a node that queries on its thread or one of its own
/// ([`NodeContext::queries`](crate::NodeContext::queries)). Not for the path of messages.
#[derive(Clone)]
pub struct Queries(Arc<Shared>);

impl fmt::Debug for Queries {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Queries").finish_non_exhaustive()
    }
}

impl Queries {
    /// See [`Engine::query`](crate::Engine::query)
    pub fn query(&self, sql: &str, dir: &Path, params: &[&str]) -> Result<Table, EngineError> {
        self.0.query(sql, dir, params)
    }

    /// Calls `f` with the database of the queries, which it opens if no query did, under the lock of the queries: for
    /// a node that writes into the database by its own means, such as a connection of its own to DuckDB. The type of
    /// the database is that of the registry: `(database as &mut dyn Any).downcast_mut::<Database>()`.
    pub fn with_database<R>(&self, f: impl FnOnce(&mut dyn TableDatabase) -> R) -> Result<R, EngineError> {
        self.0.with_database(f)
    }
}

impl Shared {
    /// See [`SymbolStores`]
    pub(crate) fn stores(self: &Arc<Self>) -> SymbolStores {
        SymbolStores(self.clone())
    }

    /// See [`Queries`]
    pub(crate) fn queries(self: &Arc<Self>) -> Queries {
        Queries(self.clone())
    }

    pub(crate) fn new(registry: Registry) -> Self {
        Self {
            registry,
            symbols: RwLock::default(),
            tables: RwLock::default(),
            database: Mutex::default(),
            names: Mutex::default(),
            panicked: OnceLock::new(),
            lvc_readers: Mutex::default(),
            rings: Mutex::default(),
            configured: Mutex::default(),
            latency: Mutex::default(),
        }
    }

    pub(crate) fn latency(&self) -> parking_lot::MutexGuard<'_, Latencies> {
        self.latency.lock()
    }

    /// See [`Engine::symbol_table`](crate::Engine::symbol_table)
    pub(crate) fn symbol_table<S: Symbol + ?Sized>(&self) -> Result<SymbolTable<S>, EngineError> {
        Ok(SymbolTable::new(self.store_of(S::INFO)?)?)
    }

    /// See [`Engine::add_table`](crate::Engine::add_table): into the database too, if a query opened it
    pub(crate) fn add_table(&self, table: Table) -> Result<Arc<Table>, EngineError> {
        let mut database = self.database.lock();
        let mut tables = self.tables.write();
        if tables.iter().any(|known| known.name() == table.name()) {
            return Err(EngineError::TwoTableNames(table.name().into()));
        }
        if let Some(database) = database.as_mut() {
            database.add(&table).map_err(EngineError::Database)?;
        }
        let table = Arc::new(table);
        tables.push(table.clone());
        Ok(table)
    }

    /// See [`Engine::query`](crate::Engine::query)
    pub(crate) fn query(&self, sql: &str, dir: &Path, params: &[&str]) -> Result<Table, EngineError> {
        self.with_database(|database| database.query(sql, dir, params))?.map_err(EngineError::Database)
    }

    /// See [`Queries::with_database`]
    pub(crate) fn with_database<R>(
        &self,
        f: impl FnOnce(&mut dyn TableDatabase) -> R,
    ) -> Result<R, EngineError> {
        let mut database = self.database.lock();
        let database = match &mut *database {
            Some(database) => database,
            empty @ None => empty.insert(self.open_database()?),
        };
        Ok(f(database.as_mut()))
    }

    /// The database of the registry, with the tables; the caller holds the lock of `database`
    fn open_database(&self) -> Result<Box<dyn TableDatabase>, EngineError> {
        let opener = self.registry.table_database.as_ref().ok_or(EngineError::NoDatabase)?;
        let mut database = (opener.open)().map_err(EngineError::Database)?;
        for table in self.tables.read().iter() {
            database.add(table).map_err(EngineError::Database)?;
        }
        Ok(database)
    }

    /// See [`Engine::table`](crate::Engine::table)
    pub(crate) fn table(&self, name: &str) -> Result<Arc<Table>, EngineError> {
        let tables = self.tables.read();
        if let Some(table) = tables.iter().find(|table| table.name() == name) {
            return Ok(table.clone());
        }
        let names: Vec<_> = tables.iter().map(|table| table.name()).collect();
        let list =
            if names.is_empty() { String::new() } else { format!(": the tables are {}", names.join(", ")) };
        Err(EngineError::NoTableNamed(format!("{name}{list}")))
    }

    /// The store of a symbol type of the registry, by its name, or the only one of a type derived from it
    pub(crate) fn symbol_store(&self, name: &str) -> Result<Arc<SymbolStore>, EngineError> {
        self.store_of(self.registry.symbol(name, None)?)
    }

    /// The table of the symbols of a type: its own, or the only one derived from it
    pub(crate) fn store_of(&self, view: &RecordInfo) -> Result<Arc<SymbolStore>, EngineError> {
        let symbols = self.symbols.read();
        if let Some(store) = symbols.find(view) {
            return Ok(store);
        }
        let mut derived = symbols.iter().filter(|store| store.info().level(view.id).is_some());
        match (derived.next(), derived.next()) {
            (Some(first), Some(second)) => Err(EngineError::ManyTables {
                parent: view.name,
                first: first.info().name,
                second: second.info().name,
            }),
            _ => Err(EngineError::NoTable(view.name)),
        }
    }

    /// The capacity of the table of a symbol type, by its name
    pub(crate) fn symbol_capacity(&self, name: &str) -> Result<u64, String> {
        let info = self.registry.symbol(name, None).map_err(|e| e.to_string())?;
        let symbols = self.symbols.read();
        let store = symbols.iter().find(|store| store.info().id == info.id);
        store.map(|store| store.capacity()).ok_or_else(|| format!("symbol type {name} is not activated"))
    }

    /// A reader of a message name in an `LVC`, which the start connects
    pub(crate) fn lvc_reader<M: Message + ?Sized>(
        &self,
        node: &str,
        message: &str,
        symbols: MsgSymbols,
    ) -> LvcReader<M> {
        LvcReader::new(self.lvc_slot(node, message, Some(M::INFO), symbols))
    }

    /// The same for a reader of any type
    pub(crate) fn raw_lvc_reader(&self, node: &str, message: &str, symbols: MsgSymbols) -> RawLvcReader {
        RawLvcReader::new(self.lvc_slot(node, message, None, symbols))
    }

    fn lvc_slot(
        &self,
        node: &str,
        message: &str,
        info: Option<&'static RecordInfo>,
        symbols: MsgSymbols,
    ) -> Arc<ReaderSlot> {
        let slot = Arc::new(ReaderSlot {
            node: node.into(),
            message: message.into(),
            info,
            symbols,
            started: OnceLock::new(),
        });
        self.lvc_readers.lock().push(slot.clone());
        slot
    }

    pub(crate) fn lvc_readers(&self) -> Vec<Arc<ReaderSlot>> {
        self.lvc_readers.lock().clone()
    }

    /// The symbols of a message name of the config: the start checks them with those of its nodes
    pub(crate) fn configure_symbols(&self, name: &str, symbols: MsgSymbols) {
        self.configured.lock().insert(name.into(), symbols);
    }

    pub(crate) fn configured_symbols(&self, name: &str) -> Option<MsgSymbols> {
        self.configured.lock().get(name).cloned()
    }

    /// The table of a symbol type that has one of its own
    pub(crate) fn own_store(&self, info: &RecordInfo) -> Option<Arc<SymbolStore>> {
        self.symbols.read().iter().find(|store| store.info().id == info.id).cloned()
    }

    pub(crate) fn add_ring(&self, slot: Arc<RingSlot>) {
        self.rings.lock().push(slot);
    }

    pub(crate) fn rings(&self) -> Vec<Arc<RingSlot>> {
        self.rings.lock().clone()
    }

    pub(crate) fn name(&self, name: &str) -> Option<Name> {
        self.names.lock().known.get(name).cloned()
    }

    /// Adds a name, or raises its capacities: each array gets the largest
    pub(crate) fn add_name(&self, name: &str, info: &'static RecordInfo, capacities: &[u32]) {
        let mut names = self.names.lock();
        let new = || Name { info, capacities: vec![0; info.arrays.len()] };
        let known = names.known.entry(name.into()).or_insert_with(new);
        for (known, &given) in known.capacities.iter_mut().zip(capacities) {
            *known = given.max(*known);
        }
    }

    pub(crate) fn announce(&self, name: &str) {
        let mut names = self.names.lock();
        if !names.announced.iter().any(|known| known == name) {
            names.announced.push(name.into());
        }
    }

    pub(crate) fn announced(&self, index: usize) -> Option<String> {
        self.names.lock().announced.get(index).cloned()
    }
}

/// A message name that a thread forwards into a ring
pub(crate) struct Output {
    pub name: String,
    /// Of its frames: the index of the name in the ring
    pub kind: u32,
    /// Of a ThrottleDisruptor, with the index of this thread among the publishers of the name
    pub gate: Option<(Arc<Gate>, usize)>,
}

/// A ring that a thread reads
struct Input {
    subscriber: channel::Subscriber,
    /// By kind of the frame: `None` for a message that nobody on this thread subscribes
    targets: Box<[Option<RawPublisher>]>,
    batch: usize,
}

impl Input {
    /// Publishes the messages that are there, up to a batch, on this thread
    #[inline]
    fn receive(&mut self) -> usize {
        self.subscriber.poll(self.batch, |frame| {
            let Some(target) = &self.targets[frame.kind as usize] else { return };
            let (symbol, record) = frame.bytes.split_at(size_of::<SymbolId>());
            // SAFETY: Local::add_output() writes a record with the layout of the message name behind the symbol. The
            // name has one RecordInfo on all threads (Shared). A frame is aligned to 8.
            let result =
                unsafe { target.publish(bytemuck::pod_read_unaligned(symbol), RawRecord::from(record)) };
            if let Err(e) = result {
                error!("a message from another thread: {e}");
            }
        })
    }
}

/// Who publishes and subscribes a message name on a thread
pub(crate) struct Endpoints {
    pub name: String,
    pub publishers: Vec<String>,
    pub subscribers: Vec<String>,
    /// What each publisher names, with who: `publisher feed`
    pub publisher_symbols: Vec<(String, MsgSymbols)>,
    /// The same for the subscribers: `subscriber risk`
    pub subscriber_symbols: Vec<(String, MsgSymbols)>,
}

pub(crate) type Poller = Box<dyn Fn() -> bool>;
/// When a poller has work next: [`NodeContext::poll_due`](crate::NodeContext::poll_due)
pub(crate) type Due = Box<dyn Fn() -> Option<Instant>>;

/// Its nodes and dispatchers never leave the thread, so they need no lock and can have any state. The engine reaches
/// them by sending functions to the thread.
pub(crate) struct Local {
    pub shared: Arc<Shared>,
    /// By name
    messages: BTreeMap<String, Rc<Dispatcher>>,
    nodes: Vec<Rc<dyn AnyNode>>,
    pub pollers: Vec<Poller>,
    /// Of the pollers that say when they have work: the others run every `interval` while the thread sleeps
    pub dues: Vec<Due>,
    /// Of [`NodeContext::poll_input`](crate::NodeContext::poll_input), called while receiving
    pub input_pollers: Vec<Poller>,
    /// The same for the input pollers
    pub input_dues: Vec<Due>,
    inputs: Vec<Input>,
    /// The rings of keys of the ConflatedDisruptors
    conflated: Vec<conflated::Input>,
    /// Of the nodes of this thread: they answer the latency monitor in each turn
    pub latencies: Vec<Rc<LatencyRecorder>>,
    /// Takes messages from other threads
    pub receiving: bool,
    /// Calls the pollers of the nodes
    pub publishing: bool,
    /// Of this thread: the publishers of the rings it reads wake it
    pub sleeper: Arc<Sleeper>,
    /// The sockets that the nodes of this thread watch: which the poller reported
    pub readiness: Rc<Readiness>,
    /// Its `wait` is `sleep`: the sockets that its nodes watch go into its poller
    pub sleeps: bool,
}

impl Local {
    /// On its thread, whose sleeper is `sleeper`; `sleeps`: its `wait` is `sleep`
    pub(crate) fn new(shared: Arc<Shared>, sleeper: Arc<Sleeper>, sleeps: bool) -> Self {
        Self {
            shared,
            messages: BTreeMap::new(),
            nodes: Vec::new(),
            pollers: Vec::new(),
            dues: Vec::new(),
            input_pollers: Vec::new(),
            input_dues: Vec::new(),
            inputs: Vec::new(),
            conflated: Vec::new(),
            latencies: Vec::new(),
            receiving: false,
            publishing: false,
            sleeper,
            readiness: Rc::default(),
            sleeps,
        }
    }

    // Set up

    /// The dispatcher of a message name on this thread. The first call for a name, on any thread, says its type and
    /// version: the newest of the registry. The next ones can only raise its capacities.
    pub(crate) fn message(
        &mut self,
        name: &str,
        info: &'static RecordInfo,
        capacities: &[u32],
    ) -> Result<Rc<Dispatcher>, EngineError> {
        let dispatcher = match self.messages.get(name) {
            Some(known) => known.clone(),
            None => {
                let newest = self.shared.registry.newest_message(info.id);
                let newest = newest.filter(|newest| newest.version >= info.version).unwrap_or(info);
                let info = self.shared.name(name).map_or(newest, |known| known.info);
                Rc::new(Dispatcher::new(name, info, &[])?)
            }
        };
        if dispatcher.info().id != info.id {
            dispatcher.check(info, None)?; // the error says both types
        }
        dispatcher.add_capacities(capacities)?;
        self.shared.add_name(name, dispatcher.info(), capacities);
        self.messages.entry(name.into()).or_insert_with(|| dispatcher.clone());
        Ok(dispatcher)
    }

    pub(crate) fn messages(&self) -> &BTreeMap<String, Rc<Dispatcher>> {
        &self.messages
    }

    /// Creates a node, and returns its index
    pub(crate) fn create(&mut self, info: Arc<NodeInfo>) -> Result<usize, EngineError> {
        let factory = self.shared.registry.factory(&info.node_type);
        let unknown = || EngineError::UnknownType { kind: "node", name: info.node_type.clone() };
        let factory = factory.ok_or_else(unknown)?;
        let node = factory(self, info)?;
        self.nodes.push(node);
        Ok(self.nodes.len() - 1)
    }

    pub(crate) fn node(&self, index: usize) -> &Rc<dyn AnyNode> {
        &self.nodes[index]
    }

    pub(crate) fn init(&mut self, node: usize) -> Result<(), EngineError> {
        self.nodes[node].clone().init(self)
    }

    /// Tells a node about a message name that got a publisher, on any thread
    pub(crate) fn tell(&mut self, node: usize, name: &str) -> Result<(), EngineError> {
        let info = self.shared.name(name).expect("a name is added before it is announced").info;
        let message = self.message(name, info, &[])?;
        self.nodes[node].clone().on_message_name(self, &message)
    }

    pub(crate) fn phase(&self, node: usize, phase: Phase) -> Result<(), EngineError> {
        self.nodes[node].phase(phase)
    }

    pub(crate) fn endpoints(&self) -> Vec<Endpoints> {
        let endpoints = self.messages.values().map(|message| {
            let names = |list: Vec<nodenative_core::Endpoint>| {
                let name = |endpoint: &nodenative_core::Endpoint| {
                    let node = endpoint.node.as_deref().unwrap_or("(no node)");
                    let version = endpoint.info.version;
                    if version == message.info().version { node.into() } else { format!("{node} v{version}") }
                };
                list.iter().map(name).collect()
            };
            let (publishers, subscribers) = (message.publishers(), message.subscribers());
            let named = |role: &str, list: &[nodenative_core::Endpoint]| {
                list.iter()
                    .map(|endpoint| (endpoint.named(role), endpoint.symbols.clone()))
                    .collect::<Vec<_>>()
            };
            Endpoints {
                name: message.name().into(),
                publisher_symbols: named("publisher", &publishers),
                subscriber_symbols: named("subscriber", &subscribers),
                publishers: names(publishers),
                subscribers: names(subscribers),
            }
        });
        endpoints.collect()
    }

    /// Forwards messages that nodes of this thread publish into a ring: `messages` has the name, the kind
    /// and the gate of each.
    /// `timed`: the frames start with the `cpu_ticks` of the publish. `readers`: the threads that read the ring and
    /// sleep, which each message wakes.
    pub(crate) fn add_output(
        &mut self,
        disruptor: &str,
        publisher: channel::Publisher,
        messages: Vec<Output>,
        report: Option<Arc<FullReport>>,
        timed: bool,
        readers: Readers,
    ) -> Result<(), EngineError> {
        const TICKS: usize = size_of::<u64>();
        let symbol_at = if timed { TICKS } else { 0 };
        let record_at = symbol_at + size_of::<SymbolId>();
        let publisher = Rc::new(RefCell::new(publisher));
        for Output { name, kind, gate } in messages {
            let message = &self.messages[&name];
            let (info, publisher, report, readers) =
                (message.info(), publisher.clone(), report.clone(), readers.clone());
            message.subscribe_forward(Some(disruptor), move |symbol, record| {
                let record = record.bytes();
                if let Some((gate, thread)) = &gate
                    && !gate.pass(*thread, symbol, record)
                {
                    return;
                }
                let size = info.compact_size(record);
                let mut publisher = publisher.borrow_mut();
                if let Some(report) = &report
                    && publisher.is_full()
                {
                    report.full(&name);
                }
                // An error: every subscriber is gone, so nobody misses the message. It can't be too large, the
                // dispatcher checked the capacities.
                let Ok(mut claim) = publisher.claim(kind, record_at + size) else { return };
                if timed {
                    claim[..TICKS].copy_from_slice(&cpu_ticks().to_ne_bytes());
                }
                claim[symbol_at..record_at].copy_from_slice(bytemuck::bytes_of(&symbol));
                info.compact(record, &mut claim[record_at..]);
                claim.commit();
                readers.wake();
            })?;
        }
        Ok(())
    }

    /// Publishes on this thread what comes from a ring: `messages` has the name for each kind that is subscribed here.
    /// They don't go into the rings of this thread again: the threads that need them get them from their publisher.
    pub(crate) fn add_input(
        &mut self,
        disruptor: &str,
        subscriber: channel::Subscriber,
        messages: Vec<Option<String>>,
        batch: usize,
    ) -> Result<(), EngineError> {
        let target = |name: Option<String>| {
            name.map(|name| self.messages[&name].relay_publisher(Some(disruptor))).transpose()
        };
        let targets = messages.into_iter().map(target).collect::<Result<_, _>>()?;
        self.inputs.push(Input { subscriber, targets, batch });
        Ok(())
    }

    /// Writes the messages of names that nodes of this thread publish into the cells of a ConflatedDisruptor, and their
    /// keys into the rings of the threads that receive them: `rings` has the publishers of this thread in those rings.
    pub(crate) fn add_conflated_output(
        &mut self,
        disruptor: &str,
        rings: Vec<channel::Publisher>,
        outputs: Vec<conflated::Output>,
    ) -> Result<(), EngineError> {
        let rings = Rc::new(RefCell::new(rings));
        for output in outputs {
            let message = &self.messages[&output.name];
            let forward = conflated::Forward::new(output, message.info(), rings.clone());
            message
                .subscribe_forward(Some(disruptor), move |symbol, record| forward.write(symbol, record))?;
        }
        Ok(())
    }

    /// Publishes on this thread the latest messages of a ConflatedDisruptor: `sources` has the cells of each name that
    /// is subscribed here, `None` for the others.
    pub(crate) fn add_conflated_input(
        &mut self,
        disruptor: &str,
        keys: channel::Subscriber,
        sources: Vec<Option<(String, Arc<channel::LastValueCache>)>>,
        queued: Arc<[AtomicU8]>,
        keys_per_name: u64,
    ) -> Result<(), EngineError> {
        let source = |source: Option<(String, Arc<channel::LastValueCache>)>| {
            source
                .map(|(name, cache)| {
                    let target = self.messages[&name].relay_publisher(Some(disruptor))?;
                    Ok::<_, EngineError>(conflated::Source { cache, target })
                })
                .transpose()
        };
        let sources = sources.into_iter().map(source).collect::<Result<_, _>>()?;
        self.conflated.push(conflated::Input::new(keys, sources, queued, keys_per_name));
        Ok(())
    }

    /// Keeps the latest message of each symbol of a message name that nodes of this thread publish. Not those that come
    /// from other threads: their own thread keeps them.
    pub(crate) fn add_lvc(
        &mut self,
        lvc: &str,
        name: &str,
        writer: channel::Writer,
    ) -> Result<(), EngineError> {
        let message = &self.messages[name];
        let info = message.info();
        let cells = writer.cache().cells();
        // Messages with arrays are compacted there first
        let buffer = vec![0; if info.arrays.is_empty() { 0 } else { writer.cache().value_size() }];
        let state = RefCell::new((writer, buffer));
        message.subscribe_forward(Some(lvc), move |symbol, record| {
            // A symbol of another table
            let Some(cell) = usize::try_from(symbol.0).ok().filter(|&cell| cell < cells) else { return };
            let (writer, buffer) = &mut *state.borrow_mut();
            let record = record.bytes();
            if info.arrays.is_empty() {
                writer.write(cell, record);
            } else {
                // It fits: the dispatcher checked the capacities, and the cells have the largest
                let size = info.compact_size(record);
                info.compact(record, &mut buffer[..size]);
                writer.write(cell, &buffer[..size]);
            }
        })?;
        Ok(())
    }

    /// Adds the messages of a name that this thread publishes to the table of a symbol subscriber
    pub(crate) fn add_symbol_subscriber(
        &mut self,
        node: &str,
        name: &str,
        filler: Filler,
    ) -> Result<(), EngineError> {
        let filler = RefCell::new(filler);
        // Not what a relay publishes: the thread that published it first added it
        self.messages[name]
            .subscribe_forward(Some(node), move |_, record| filler.borrow_mut().add(record.bytes()))?;
        Ok(())
    }

    /// Starts the dispatchers, with the capacities that all threads asked for
    pub(crate) fn start_messages(&self) -> Result<(), EngineError> {
        for message in self.messages.values() {
            let capacities = self.shared.name(message.name()).map(|name| name.capacities);
            message.add_capacities(&capacities.unwrap_or_default())?;
            message.start()?;
        }
        Ok(())
    }

    // Run

    /// Whether `turn()` can have something to do
    pub(crate) fn busy(&self) -> bool {
        (self.receiving
            && !(self.inputs.is_empty() && self.conflated.is_empty() && self.input_pollers.is_empty()))
            || (self.publishing && !self.pollers.is_empty())
            || !self.latencies.is_empty() // they answer the monitor in each turn
    }

    /// Takes messages from other threads, a batch of each ring. Returns whether there were any.
    #[inline]
    pub(crate) fn receive(&mut self) -> bool {
        let mut taken = 0;
        if self.receiving {
            for input in &mut self.inputs {
                taken += input.receive();
            }
            for input in &mut self.conflated {
                taken += input.receive();
            }
            for poll in &self.input_pollers {
                taken += usize::from(poll());
            }
        }
        taken != 0
    }

    /// Takes what is in the rings now. Returns whether there was anything.
    pub(crate) fn drain(&mut self) -> bool {
        let mut any = false;
        for input in &mut self.inputs {
            let batch = std::mem::replace(&mut input.batch, input.subscriber.slots());
            any |= input.receive() != 0;
            input.batch = batch;
        }
        for input in &mut self.conflated {
            let slots = input.slots();
            let batch = std::mem::replace(&mut input.batch, slots);
            any |= input.receive() != 0;
            input.batch = batch;
        }
        for poll in &self.input_pollers {
            any |= poll();
        }
        any
    }

    /// Whether its nodes poll now: the thread then sleeps in its poller, which keeps their times more closely
    pub(crate) fn polls(&self) -> bool {
        (self.receiving && !self.input_pollers.is_empty()) || (self.publishing && !self.pollers.is_empty())
    }

    /// How long the thread may sleep, unless a publisher, a watched socket or a waker wakes it: until the earliest
    /// time that the pollers with a `due` give, and `interval` at most when others poll. `None`: until it is woken.
    pub(crate) fn sleep_timeout(&self, interval: Duration) -> Option<Duration> {
        let sides = [
            (self.receiving, &self.input_pollers, &self.input_dues),
            (self.publishing, &self.pollers, &self.dues),
        ];
        let mut periodic = false;
        let mut due: Option<Instant> = None;
        for (_, pollers, dues) in sides.into_iter().filter(|(on, ..)| *on) {
            periodic |= pollers.len() > dues.len();
            for at in dues.iter().filter_map(|due| due()) {
                due = Some(due.map_or(at, |due| due.min(at)));
            }
        }
        let until = due.map(|at| at.saturating_duration_since(Instant::now()));
        match (periodic.then_some(interval), until) {
            (Some(interval), Some(until)) => Some(interval.min(until)),
            (interval, until) => interval.or(until),
        }
    }

    /// A turn before the thread sleeps: whether it found work, or how long it may sleep
    pub(crate) fn look(&mut self, interval: Duration) -> Look {
        if self.turn() { Look::Work } else { Look::Sleep(self.sleep_timeout(interval)) }
    }

    /// One turn of the loop of a thread. Returns whether there was something to do.
    #[inline]
    pub(crate) fn turn(&mut self) -> bool {
        for recorder in &self.latencies {
            recorder.service(); // a relaxed load, unless the monitor asks
        }
        let mut any = self.receive();
        if self.publishing {
            for poll in &self.pollers {
                any |= poll();
            }
        }
        any
    }
}

impl Drop for Local {
    fn drop(&mut self) {
        // Nodes own publishers, and dispatchers own the nodes that subscribe: break the cycles
        for message in self.messages.values() {
            message.close();
        }
    }
}
