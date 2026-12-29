use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::mpsc::TryRecvError;
use std::time::Duration;

use nodenative_shm::SharedMemory;
use polling::Events;

use nodenative_config::{Kind, Value};
use nodenative_core::table::Table;
use nodenative_core::{
    DispatchError, Dispatcher, Message, MsgSymbol, Record, RecordInfo, Symbol, SymbolStore, SymbolTable,
    SymbolTables,
};
use tracing::{debug, error, info};

use crate::disruptor::DisruptorNode;
use crate::error::EngineError;
use crate::latency::{self, LatencyConfig};
use crate::local::{Local, Shared};
use crate::lvc::{LvcNode, LvcReader};
use crate::node::{NodeInfo, Phase, node_error};
use crate::registry::Registry;
use crate::symbol_subscriber::SymbolSubscriberNode;
use crate::tables;
use crate::thread::{Idle, Look, Readiness, Sleeper, Sleeps, Wait, Worker, events};
use crate::wiring::wire;

/// How long [`Engine::run`] sleeps at most: it calls `stop`, and looks for panics
const LOOK: Duration = Duration::from_millis(10);

/// The name of the engine's own thread in the config, for `thread` and `threads`
pub(crate) const ENGINE_THREAD: &str = "engine";

#[derive(Clone, Copy, Debug, PartialEq)]
enum State {
    Created,
    Running,
    Stopped,
}

struct NodeEntry {
    info: Arc<NodeInfo>,
    /// 0 is the engine's own, then the workers
    thread: usize,
    /// On its thread
    index: usize,
    /// How many of the announced message names it heard of
    told: usize,
    /// `pre_start_receive` was called
    receiving: bool,
    /// `pre_start_publish` was called
    publishing: bool,
}

/// Creates what a config activates of the types of a registry: symbol tables, message names, nodes and their threads.
/// Then starts and stops the nodes (see [`Node`](crate::Node) for the phases). Dropping it stops it.
///
/// The nodes without a `thread` run on the thread that has the engine: it calls [`run`](Self::run), or
/// [`poll`](Self::poll) in its own loop, so that they get the messages of other threads.
pub struct Engine {
    pub(crate) shared: Arc<Shared>,
    state: State,
    /// Of this thread
    local: Local,
    pub(crate) workers: Vec<Worker>,
    /// By name of the thread, from the config
    waits: BTreeMap<String, Wait>,
    /// The CPUs to pin threads to, by name of the thread
    cpus: BTreeMap<String, usize>,
    /// How long a thread sleeps at most when its nodes poll, by name of the thread
    intervals: BTreeMap<String, Duration>,
    nodes: Vec<NodeEntry>,
    pub(crate) disruptors: Vec<DisruptorNode>,
    pub(crate) lvcs: Vec<LvcNode>,
    pub(crate) symbol_subscribers: Vec<SymbolSubscriberNode>,
    /// Names the shared memory
    instance: Option<String>,
    /// Last: dropped after what may still have segments in it
    shm: Option<SharedMemory>,
}

impl Engine {
    pub fn new(registry: Registry) -> Self {
        let shared = Arc::new(Shared::new(registry));
        Self {
            local: Local::new(
                shared.clone(),
                Arc::new(Sleeper::current(ENGINE_THREAD)),
                Wait::default() == Wait::Sleep,
            ),
            shared,
            state: State::Created,
            workers: Vec::new(),
            waits: BTreeMap::new(),
            cpus: BTreeMap::new(),
            intervals: BTreeMap::new(),
            nodes: Vec::new(),
            disruptors: Vec::new(),
            lvcs: Vec::new(),
            symbol_subscribers: Vec::new(),
            instance: None,
            shm: None,
        }
    }

    pub fn registry(&self) -> &Registry {
        &self.shared.registry
    }

    pub fn running(&self) -> bool {
        self.state == State::Running
    }

    fn check_not_started(&self, what: impl FnOnce() -> String) -> Result<(), EngineError> {
        if self.state == State::Created { Ok(()) } else { Err(EngineError::Started(what())) }
    }

    // Shared memory

    /// The name of the instance: `-i NAME` of [`run()`](crate::run). It names the shared memory.
    pub fn set_instance(&mut self, instance: &str) {
        self.instance = Some(instance.into());
    }

    pub fn instance(&self) -> Option<&str> {
        self.instance.as_deref()
    }

    /// Takes the shared memory of the instance, in `dir` or [`SharedMemory::default_dir`]: the symbol tables, and the
    /// containers of the nodes that ask for it, go there. Once, before the symbol tables. An error if a process runs
    /// the instance. See `doc/shm.md`.
    pub fn share_memory(&mut self, dir: Option<&Path>) -> Result<(), EngineError> {
        self.check_not_started(|| "shared memory".into())?;
        if self.shm.is_some() || !self.shared.symbols.read().is_empty() {
            return Err(EngineError::SharedMemoryLate);
        }
        let instance = self.instance.as_deref().ok_or(EngineError::NoInstance)?;
        let shm = SharedMemory::new(instance, dir)?;
        info!("shared memory {}", shm.path().display());
        self.shm = Some(shm);
        Ok(())
    }

    /// Of [`share_memory`](Self::share_memory)
    pub fn shared_memory(&self) -> Option<&SharedMemory> {
        self.shm.as_ref()
    }

    // Threads

    /// What a thread does while it has nothing to do. `engine` is the engine's own. Before the first node of the thread.
    pub fn set_wait(&mut self, thread: &str, wait: Wait) {
        if thread == ENGINE_THREAD {
            self.local.sleeps = wait == Wait::Sleep;
        }
        self.waits.insert(thread.into(), wait);
    }

    fn wait(&self, thread: &str) -> Wait {
        self.waits.get(thread).copied().unwrap_or_default()
    }

    /// The thread of a ring's reader, if it sleeps when it has nothing to do: the publishers wake it
    pub(crate) fn sleeper(&self, thread: usize) -> Option<Arc<Sleeper>> {
        match thread.checked_sub(1) {
            None => (self.wait(ENGINE_THREAD) == Wait::Sleep).then(|| self.local.sleeper.clone()),
            Some(at) => (self.workers[at].wait == Wait::Sleep).then(|| self.workers[at].sleeper.clone()),
        }
    }

    /// How often a thread slept, how often a publisher woke it, whether it sleeps now, and the sockets in its poller: a
    /// thread whose `wait` is `sleep` sleeps after a millisecond without work. `engine` is the engine's own, which
    /// sleeps in [`run`](Self::run). `None` for a thread without nodes. It doesn't disturb the thread.
    pub fn sleeps(&self, thread: &str) -> Option<Sleeps> {
        if thread == ENGINE_THREAD {
            return Some(self.local.sleeper.sleeps());
        }
        self.workers.iter().find(|worker| worker.name == thread).map(|worker| worker.sleeper.sleeps())
    }

    /// Pins a thread to a CPU when it starts, before the first node of the thread; `engine`, the engine's own, when
    /// [`start`](Self::start) begins: the thread that calls it stays pinned. A thread that can't be pinned (on macOS,
    /// or to a CPU that is not online) logs a warning and runs unpinned. See [`pin_thread`](crate::pin_thread).
    pub fn set_cpu(&mut self, thread: &str, cpu: usize) {
        self.cpus.insert(thread.into(), cpu);
    }

    /// How long a thread whose `wait` is `sleep` sleeps at most when its nodes poll (50 µs by default): for what their
    /// pollers don't watch, such as timers. Publishers, watched sockets and wakers wake it sooner. Before the first
    /// node of the thread.
    pub fn set_interval(&mut self, thread: &str, interval: Duration) {
        self.intervals.insert(thread.into(), interval);
    }

    fn interval(&self, thread: &str) -> Duration {
        self.intervals.get(thread).copied().unwrap_or(Idle::INTERVAL)
    }

    pub(crate) fn thread_name(&self, thread: usize) -> &str {
        thread.checked_sub(1).map_or(ENGINE_THREAD, |at| &self.workers[at].name)
    }

    /// The names of the threads that run nodes, the engine's own first
    pub fn thread_names(&self) -> impl Iterator<Item = &str> {
        (0..=self.workers.len()).map(|thread| self.thread_name(thread))
    }

    /// The index of a thread that exists
    pub(crate) fn thread_index(&self, name: Option<&str>) -> Option<usize> {
        let Some(name) = name.filter(|name| *name != ENGINE_THREAD) else { return Some(0) };
        self.workers.iter().position(|worker| worker.name == name).map(|at| at + 1)
    }

    /// The thread of a node, which is started if it is the first
    fn thread(&mut self, name: Option<&str>) -> Result<usize, EngineError> {
        let Some(name) = name.filter(|name| *name != ENGINE_THREAD) else { return Ok(0) };
        if let Some(at) = self.workers.iter().position(|worker| worker.name == name) {
            return Ok(at + 1);
        }
        let cpu = self.cpus.get(name).copied();
        let (wait, interval) = (self.wait(name), self.interval(name));
        self.workers.push(Worker::spawn(name, self.shared.clone(), wait, cpu, interval)?);
        Ok(self.workers.len())
    }

    /// Runs a function on a thread, and waits until it returns
    pub(crate) fn call<R: Send + 'static>(
        &mut self,
        thread: usize,
        f: impl FnOnce(&mut Local) -> R + Send + 'static,
    ) -> Result<R, EngineError> {
        let Some(at) = thread.checked_sub(1) else { return Ok(f(&mut self.local)) };
        let reply = self.workers[at].send(f);
        loop {
            let result = if self.local.busy() {
                reply.try_recv()
            } else {
                reply.recv().map_err(|_| TryRecvError::Disconnected)
            };
            match result {
                Ok(result) => return Ok(result),
                Err(TryRecvError::Disconnected) => {
                    return Err(EngineError::Panicked(self.workers[at].name.clone()));
                }
                // The thread may wait until this one takes messages from a full ring
                Err(TryRecvError::Empty) => {
                    if !self.local.receive() {
                        std::thread::sleep(Idle::INTERVAL);
                    }
                }
            }
        }
    }

    // Symbols

    /// Activates a symbol type of the registry: room for `capacity` symbols, each with the capacities `max_dims` for
    /// its arrays. `version` is the one of the config, `None` for the newest. With [shared
    /// memory](Self::share_memory), the table copies its symbols into the segment `symbols.<type>`.
    pub fn add_symbol_table(
        &mut self,
        name: &str,
        capacity: u64,
        max_dims: &[u32],
        version: Option<u32>,
    ) -> Result<Arc<SymbolStore>, EngineError> {
        self.check_not_started(|| format!("symbol table {name}"))?;
        let info = self.registry().symbol(name, version)?;
        let mut symbols = self.shared.symbols.write();
        if symbols.iter().any(|store| store.info().id == info.id) {
            return Err(EngineError::TwoTables(info.name));
        }
        let mut store = SymbolStore::new(info, capacity, max_dims)?;
        if let Some(memory) = &self.shm {
            store.set_mirror(nodenative_shm::symbol_segment(memory, &store)?)?;
        }
        let store = Arc::new(store);
        symbols.push(store.clone());
        Ok(store)
    }

    /// The symbol tables, for the text of the symbols of [`SymbolIdOf`](nodenative_core::SymbolIdOf) fields
    /// ([`text`](nodenative_core::text)): the table of a type, or the only one of a type derived from it. Those added
    /// later too.
    pub fn symbol_tables(&self) -> Arc<dyn SymbolTables + Send + Sync> {
        self.shared.clone()
    }

    /// The table of symbol type `S`, or the only one of a type derived from it, seen as `S`. `S` may be an older
    /// version than the table. Any thread can use the table.
    pub fn symbol_table<S: Symbol + ?Sized>(&self) -> Result<SymbolTable<S>, EngineError> {
        self.shared.symbol_table()
    }

    // Tables

    /// Adds a table of reference data, before the start. Any thread reads it, with [`table`](Self::table), and the
    /// queries of [`query`](Self::query) under its name. Refuses a table without a name, a name that is there, and a
    /// table that the database of the queries refuses, once a query opened it.
    pub fn add_table(&mut self, table: Table) -> Result<Arc<Table>, EngineError> {
        self.check_not_started(|| format!("table {}", table.name()))?;
        if table.name().is_empty() {
            return Err(EngineError::TableWithoutName);
        }
        let table = self.shared.add_table(table)?;
        info!("table {}: {} rows, {} columns", table.name(), table.len(), table.columns().len());
        Ok(table)
    }

    /// Reads a table of the `tables` section of a config, by the format of its entry, then adds it: see
    /// `doc/tables.md`. The errors have the location of the value they are about.
    pub fn load_table(&mut self, entry: &Value) -> Result<Arc<Table>, EngineError> {
        let table = tables::load(self, entry)?;
        self.add_table(table).map_err(|e| entry.error(e.to_string()).into())
    }

    /// A table of reference data, by its name
    pub fn table(&self, name: &str) -> Result<Arc<Table>, EngineError> {
        self.shared.table(name)
    }

    /// The names of the tables, in the order they were added
    pub fn table_names(&self) -> Vec<String> {
        self.shared.tables.read().iter().map(|table| table.name().to_owned()).collect()
    }

    /// Runs a query of SQL over the tables, each a table of the database with its name, and files
    /// (`read_parquet('ticks.parquet')`), and gives its result as a table without a name. The relative paths of the
    /// files it reads are relative to `dir` (empty: the current folder). `params` are the values of `$1`, `$2`...:
    /// texts that the database casts, never SQL. The database is that of the registry, DuckDB with
    /// `nodenative-duckdb`: the first query opens it, with the tables. One query at a time; not on the path of
    /// messages.
    pub fn query(&self, sql: &str, dir: &Path, params: &[&str]) -> Result<Table, EngineError> {
        self.shared.query(sql, dir, params)
    }

    // Messages

    /// The dispatcher of a message name on this thread, of a type of the registry: the first call for a name creates
    /// it, the next ones return it. One name has one type. Each call can give capacities for the arrays, and each
    /// array gets the largest. `version` is the one of the config, `None` for the newest: a node with a newer version
    /// is refused.
    pub fn add_message(
        &mut self,
        name: &str,
        type_name: &str,
        capacities: &[u32],
        version: Option<u32>,
    ) -> Result<Rc<Dispatcher>, EngineError> {
        let info = self.registry().message(type_name, version)?;
        match (self.shared.name(name), version) {
            (Some(known), Some(asked)) if known.info.id == info.id && known.info.version != asked => {
                return Err(EngineError::OtherVersion {
                    message: name.into(),
                    current: known.info.version,
                    asked,
                });
            }
            (Some(_), _) => {}
            (None, _) => {
                self.check_not_started(|| format!("message {name}"))?;
                self.shared.add_name(name, info, &[]);
            }
        }
        self.add_message_info(name, info, capacities)
    }

    /// The same for a type by its layout, which doesn't need to be registered
    pub fn add_message_info(
        &mut self,
        name: &str,
        info: &'static RecordInfo,
        capacities: &[u32],
    ) -> Result<Rc<Dispatcher>, EngineError> {
        if !self.local.messages().contains_key(name) {
            self.check_not_started(|| format!("message {name}"))?;
        }
        self.local.message(name, info, capacities)
    }

    /// The dispatcher of a message name of type `M`, any version, on this thread, e.g. to publish from outside the
    /// nodes. What it publishes doesn't leave this thread, unless a node of this thread publishes the name too.
    pub fn dispatcher<M: Message + ?Sized>(&self, name: &str) -> Result<Rc<Dispatcher>, EngineError> {
        let known =
            self.local.messages().get(name).ok_or_else(|| EngineError::UnknownMessage(name.into()))?;
        if known.info().id != M::INFO.id {
            return Err(EngineError::Message(DispatchError::WrongType {
                message: name.into(),
                expected: known.info().name,
                found: <M as Record>::INFO.name,
            }));
        }
        Ok(known.clone())
    }

    /// The message names of this thread, sorted. Their `Display` shows who publishes and subscribes them here. The log
    /// of the start has those of all threads.
    pub fn messages(&self) -> impl Iterator<Item = &Rc<Dispatcher>> {
        self.local.messages().values()
    }

    // Nodes

    /// Adds a node; tells the nodes about the message names it brought, and it about those there are
    pub(crate) fn add_node_info(&mut self, info: NodeInfo) -> Result<(), EngineError> {
        self.check_not_started(|| format!("node {}", info.name))?;
        let info = Arc::new(info);
        let thread = self.thread(info.thread.as_deref())?;
        let known = info.clone();
        let index = self.call(thread, move |local| local.create(known))??;
        self.nodes.push(NodeEntry { info, thread, index, told: 0, receiving: false, publishing: false });
        self.announce()
    }

    pub(crate) fn add_disruptor(&mut self, info: NodeInfo) -> Result<(), EngineError> {
        self.check_not_started(|| format!("disruptor {}", info.name))?;
        self.disruptors.push(DisruptorNode::new(Arc::new(info), &self.shared)?);
        Ok(())
    }

    pub(crate) fn add_lvc(&mut self, info: NodeInfo) -> Result<(), EngineError> {
        self.check_not_started(|| format!("lvc {}", info.name))?;
        self.lvcs.push(LvcNode::new(Arc::new(info), &self.shared)?);
        Ok(())
    }

    pub(crate) fn add_symbol_subscriber(&mut self, info: NodeInfo) -> Result<(), EngineError> {
        self.check_not_started(|| format!("symbol subscriber {}", info.name))?;
        self.symbol_subscribers.push(SymbolSubscriberNode::new(Arc::new(info), &self.shared)?);
        Ok(())
    }

    /// Tells each node about the message names it didn't hear of, in the order the names were announced. Nodes may
    /// announce more names meanwhile.
    fn announce(&mut self) -> Result<(), EngineError> {
        let mut at = self.nodes.iter().map(|entry| entry.told).min().unwrap_or(0);
        while let Some(message) = self.shared.announced(at) {
            for node in 0..self.nodes.len() {
                let entry = &mut self.nodes[node];
                if entry.told == at {
                    entry.told += 1;
                    let (thread, index, message) = (entry.thread, entry.index, message.clone());
                    self.call(thread, move |local| local.tell(index, &message))??;
                }
            }
            at += 1;
        }
        Ok(())
    }

    /// The names of the nodes, in the order of the config, without the disruptors, the LVCs and the symbol subscribers
    pub fn node_names(&self) -> impl Iterator<Item = &str> {
        self.nodes.iter().map(|entry| entry.info.name.as_str())
    }

    /// Of a node, a disruptor, an LVC or a symbol subscriber
    pub fn node_info(&self, name: &str) -> Option<&Arc<NodeInfo>> {
        let nodes = self.nodes.iter().map(|entry| &entry.info);
        let nodes = nodes.chain(self.disruptors.iter().map(|disruptor| &disruptor.info));
        let nodes = nodes.chain(self.lvcs.iter().map(|lvc| &lvc.info));
        nodes.chain(self.symbol_subscribers.iter().map(|node| &node.info)).find(|info| info.name == name)
    }

    /// A node of this thread by name, if it has type `N`
    pub fn node<N: 'static>(&self, name: &str) -> Option<Rc<N>> {
        let entry = self.nodes.iter().find(|entry| entry.info.name == name && entry.thread == 0)?;
        self.local.node(entry.index).node().downcast().ok()
    }

    /// Calls a function with a node of any thread, on its thread, and waits until it returns. The node must have type
    /// `N`. For tests, and for what is rare: messages are faster.
    pub fn with_node<N: 'static, R: Send + 'static>(
        &mut self,
        name: &str,
        f: impl FnOnce(&N) -> R + Send + 'static,
    ) -> Result<R, EngineError> {
        let missing = || EngineError::NoNode(name.into());
        let entry = self.nodes.iter().find(|entry| entry.info.name == name).ok_or_else(missing)?;
        let (thread, index) = (entry.thread, entry.index);
        let result = self.call(thread, move |local| {
            local.node(index).node().downcast().ok().map(|node: Rc<N>| f(&node))
        })?;
        result.ok_or_else(missing)
    }

    /// The disruptors of the config
    pub fn disruptors(&self) -> &[DisruptorNode] {
        &self.disruptors
    }

    pub fn disruptor(&self, name: &str) -> Option<&DisruptorNode> {
        self.disruptors.iter().find(|disruptor| disruptor.name() == name)
    }

    /// The LVCs of the config
    pub fn lvcs(&self) -> &[LvcNode] {
        &self.lvcs
    }

    pub fn lvc(&self, name: &str) -> Option<&LvcNode> {
        self.lvcs.iter().find(|lvc| lvc.name() == name)
    }

    /// The symbol subscribers of the config
    pub fn symbol_subscribers(&self) -> &[SymbolSubscriberNode] {
        &self.symbol_subscribers
    }

    pub fn symbol_subscriber(&self, name: &str) -> Option<&SymbolSubscriberNode> {
        self.symbol_subscribers.iter().find(|node| node.name() == name)
    }

    /// A reader of a message name in the `LVC` that keeps it, for code outside the nodes: e.g. a thread of the
    /// application. Nodes get theirs with [`NodeContext::lvc`](crate::NodeContext::lvc). Before the start. `S` is the
    /// symbol type of the messages, as for a node.
    pub fn lvc_reader<M: Message + ?Sized, S: MsgSymbol + ?Sized>(
        &self,
        message: &str,
    ) -> Result<LvcReader<M>, EngineError> {
        self.check_not_started(|| format!("a reader of {message}"))?;
        Ok(self.shared.lvc_reader(ENGINE_THREAD, message, S::msg_symbols()))
    }

    // Latency

    /// Sets the `latency` section: how often the monitor collects, on which thread, the name of its messages, and the
    /// buckets of the nodes that don't give theirs. The monitor then starts, even if no node measures.
    pub fn set_latency(&mut self, config: LatencyConfig) -> Result<(), EngineError> {
        self.check_not_started(|| "the latency config".into())?;
        config.check().map_err(EngineError::Latency)?;
        let mut latency = self.shared.latency();
        (latency.config, latency.section) = (config, true);
        Ok(())
    }

    pub fn latency_config(&self) -> LatencyConfig {
        self.shared.latency().config.clone()
    }

    /// The monitor, last of the nodes, if a node measures or the config has the section
    fn add_latency_monitor(&mut self) -> Result<(), EngineError> {
        let (needed, thread) = {
            let latency = self.shared.latency();
            (latency.section || !latency.stages.is_empty(), latency.config.thread.clone())
        };
        if !needed {
            return Ok(());
        }
        if self.node_info(latency::NAME).is_some() {
            let reason = format!("a node is named {}: the latency monitor needs that name", latency::NAME);
            return Err(EngineError::Latency(reason));
        }
        let config = Value::new(Kind::Map(Vec::new()), None);
        self.add_node_info(NodeInfo::new(latency::NAME.into(), latency::TYPE.into(), Some(thread), config))
    }

    // Start and stop

    /// Starts the nodes and the dispatchers: after this, nothing can be added. Every message name needs a publisher.
    /// If a phase fails, stops the nodes, and returns its error with the node and the phase.
    pub fn start(&mut self) -> Result<(), EngineError> {
        match self.state {
            State::Created => {}
            State::Running => return Err(EngineError::AlreadyStarted),
            State::Stopped => return Err(EngineError::Stopped),
        }
        if let Some(&cpu) = self.cpus.get(ENGINE_THREAD) {
            crate::cpu::pin_or_warn(ENGINE_THREAD, cpu);
        }
        let result = self.add_latency_monitor().and_then(|()| {
            info!("starting {} nodes on {} threads", self.nodes.len(), self.workers.len() + 1);
            self.start_nodes()
        });
        match &result {
            Ok(()) => info!("started"),
            Err(e) => {
                error!("start failed: {e}");
                self.state = State::Running;
                let _ = self.stop(); // the error of the start matters more
            }
        }
        result
    }

    fn start_nodes(&mut self) -> Result<(), EngineError> {
        for at in 0..self.nodes.len() {
            let NodeEntry { info, thread, index, .. } = &self.nodes[at];
            debug!(node = info.name, node_type = info.node_type, thread = info.thread, "init");
            let (thread, index) = (*thread, *index);
            self.call(thread, move |local| local.init(index))??;
            self.announce()?;
        }
        for NodeEntry { info, .. } in &self.nodes {
            info.check_roles().map_err(node_error(info, "config"))?;
        }
        wire(self)?;
        self.state = State::Running;
        self.on_all_threads(|local| local.start_messages())?;
        self.start_phase(Phase::PreStartReceive)?;
        self.start_phase(Phase::StartReceive)?;
        self.on_all_threads(|local| {
            local.receiving = true;
            Ok(())
        })?;
        self.start_phase(Phase::PreStartPublish)?;
        self.start_phase(Phase::StartPublish)?;
        self.on_all_threads(|local| {
            local.publishing = true;
            Ok(())
        })
    }

    fn on_all_threads(&mut self, f: fn(&mut Local) -> Result<(), EngineError>) -> Result<(), EngineError> {
        let mut result = Ok(());
        for thread in 0..=self.workers.len() {
            result = result.and(self.call(thread, f).and_then(|done| done));
        }
        result
    }

    fn start_phase(&mut self, phase: Phase) -> Result<(), EngineError> {
        for at in 0..self.nodes.len() {
            let entry = &mut self.nodes[at];
            entry.receiving |= phase == Phase::PreStartReceive;
            entry.publishing |= phase == Phase::PreStartPublish;
            let (thread, index) = (entry.thread, entry.index);
            self.call(thread, move |local| local.phase(index, phase))??;
        }
        Ok(())
    }

    /// The same in the reverse order, for the nodes that started this side. Goes on after an error, and returns the
    /// first.
    fn stop_phase(&mut self, phase: Phase) -> Result<(), EngineError> {
        let publish = matches!(phase, Phase::PreStopPublish | Phase::StopPublish);
        let mut result = Ok(());
        for at in (0..self.nodes.len()).rev() {
            let entry = &self.nodes[at];
            if !(if publish { entry.publishing } else { entry.receiving }) {
                continue;
            }
            let (thread, index) = (entry.thread, entry.index);
            let done = self.call(thread, move |local| local.phase(index, phase)).and_then(|done| done);
            if let Err(e) = done {
                error!("{e}");
                result = result.and(Err(e));
            }
        }
        result
    }

    /// Stops the nodes, in the reverse order. Does nothing if not running. Runs every stop phase even if one fails, and
    /// returns the first error. The nodes get all messages published until then, also those that are between two
    /// threads.
    pub fn stop(&mut self) -> Result<(), EngineError> {
        if self.state != State::Running {
            return Ok(());
        }
        self.state = State::Stopped;
        info!("stopping");
        let mut result = self.on_all_threads(|local| {
            local.publishing = false;
            Ok(())
        });
        result = result.and(self.stop_phase(Phase::PreStopPublish));
        result = result.and(self.stop_phase(Phase::StopPublish));
        result = result.and(self.drain());
        result = result.and(self.on_all_threads(|local| {
            local.receiving = false;
            Ok(())
        }));
        result = result.and(self.stop_phase(Phase::PreStopReceive));
        result = result.and(self.stop_phase(Phase::StopReceive));
        info!("stopped");
        result
    }

    /// Lets the threads take what is in the rings. A handler may publish into the next ring, so that the last message
    /// passes each thread at most once, unless the threads send messages in a circle: then this doesn't wait for the
    /// end.
    fn drain(&mut self) -> Result<(), EngineError> {
        for _ in 0..=self.workers.len() {
            let mut any = false;
            for thread in 0..=self.workers.len() {
                any |= self.call(thread, |local| local.receiving && local.drain())?;
            }
            if !any {
                break;
            }
        }
        Ok(())
    }

    /// Runs the nodes of this thread until `stop` returns true: it is called in each turn. Returns an error if another
    /// thread panicked. Call it after [`start`](Self::start), and [`stop`](Self::stop) after it.
    pub fn run(&mut self, stop: impl Fn() -> bool) -> Result<(), EngineError> {
        let mut idle = Idle::new(self.wait(ENGINE_THREAD));
        let sleeper = self.local.sleeper.clone();
        let readiness = self.local.readiness.clone();
        let mut events = events();
        let interval = self.interval(ENGINE_THREAD);
        while !stop() {
            if let Some(thread) = self.shared.panicked.get() {
                return Err(EngineError::Panicked(thread.clone()));
            }
            if !self.local.busy() {
                std::thread::sleep(LOOK);
            } else if self.poll() || (idle.wait() && self.sleep(&sleeper, &mut events, &readiness, interval))
            {
                idle.reset();
            }
        }
        Ok(())
    }

    /// Sleeps until a publisher wakes this thread, or its nodes have work: when their `due` says, every `interval` for
    /// those that poll without one; `LOOK` at most. Returns whether it found work instead.
    fn sleep(
        &mut self,
        sleeper: &Sleeper,
        events: &mut Events,
        readiness: &Readiness,
        interval: Duration,
    ) -> bool {
        let local = &mut self.local;
        sleeper.sleep(local.polls(), events, readiness, || match local.look(interval) {
            Look::Sleep(timeout) => Look::Sleep(Some(timeout.map_or(LOOK, |timeout| timeout.min(LOOK)))),
            Look::Work => Look::Work,
        })
    }

    /// One turn of [`run`](Self::run), for a thread with its own loop: takes messages from other threads, a batch of
    /// each ring, and calls the nodes that poll. Returns whether there was something to do.
    #[inline]
    pub fn poll(&mut self) -> bool {
        self.local.turn()
    }

    /// Creates a node from its entry of the config: `type`, `name` (the type if none), `thread`, `enabled` (true if
    /// none), and what the node reads itself: `params`, `publish`, `subscribe`. Returns whether it is enabled.
    pub fn add_node(&mut self, entry: &Value) -> Result<bool, EngineError> {
        crate::configure::add_node(self, entry)
    }

    /// Creates what a config has, in this order: symbol tables, message names, nodes
    pub fn configure(&mut self, config: &Value) -> Result<(), EngineError> {
        crate::configure::configure(self, config)
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        let _ = self.stop(); // logged
    }
}

impl fmt::Debug for Engine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Engine")
            .field("state", &self.state)
            .field("symbols", &self.shared.symbols.read())
            .field("messages", &self.local.messages().values())
            .field("nodes", &self.node_names().collect::<Vec<_>>())
            .field("threads", &self.thread_names().collect::<Vec<_>>())
            .field("disruptors", &self.disruptors)
            .finish()
    }
}
