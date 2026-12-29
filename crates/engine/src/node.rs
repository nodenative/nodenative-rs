use std::any::Any;
use std::collections::BTreeSet;
use std::fmt;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Instant;

use nodenative_config::{Kind, Value};
use nodenative_core::latency::{LatencyRecorder, latency_reporter};
use nodenative_core::table::Table;
use nodenative_core::{
    DispatchError, Dispatcher, Message, MsgSymbol, MsgSymbols, Publisher, RawPublisher, RawRecord,
    RecordInfo, Symbol, SymbolId, SymbolStore, SymbolTable, SymbolTables,
};
use parking_lot::Mutex;
use serde::de::DeserializeOwned;

use crate::error::EngineError;
use crate::latency::{self, LatencyConfig, LatencyEntry, LatencyOptions};
use crate::local::{Local, Queries, SymbolStores};
use crate::lvc::{LvcReader, RawLvcReader};
use crate::registry::Registry;
use crate::ring::{NodeRing, RingSlot};
use crate::thread::{ThreadWaker, Watcher};

/// The result of what a node does at the start and stop. `?` works with any error.
pub type NodeResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// A part of an application that the engine creates from the config. Several nodes can have one type, each with its
/// name and params. Nodes talk to each other only with messages.
///
/// ```
/// use std::cell::Cell;
/// use nodenative::{MainSymbol, Node, NodeContext, NodeResult, Publisher, SymbolIdOf, message};
///
/// #[message("md.Trade", version = 1)]
/// struct TradeMsg { price: i64, qty: u64 }
///
/// #[message("md.Volume", version = 1)]
/// struct VolumeMsg { qty: u64 }
///
/// #[derive(serde::Deserialize)]
/// #[serde(deny_unknown_fields)]
/// struct Params { min_qty: u64 }
///
/// struct VolumeNode {
///     params: Params,
///     total: Cell<u64>,
///     volume: Publisher<VolumeMsg, MainSymbol>,
/// }
///
/// impl Node for VolumeNode {
///     fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
///         // Trades and volumes of the symbols of the table main
///         ctx.subscribe::<_, MainSymbol>("Trades", Self::on_trade)?;
///         let volume = ctx.publisher::<_, MainSymbol>("Volume", &[])?;
///         Ok(Self { params: ctx.params()?, total: Cell::new(0), volume })
///     }
/// }
///
/// impl VolumeNode {
///     fn on_trade(&self, symbol: SymbolIdOf<MainSymbol>, trade: &TradeMsg) {
///         if trade.qty >= self.params.min_qty {
///             self.total.set(self.total.get() + trade.qty);
///             let _ = self.volume.publish(symbol, &VolumeMsg { qty: self.total.get() });
///         }
///     }
/// }
/// nodenative::register_node!(VolumeNode);
/// ```
///
/// # Shared state
/// A node is shared: its handlers and phases get `&self`, and its state is in a `Cell` or `RefCell`. A handler that
/// publishes calls the handlers of other nodes, which may publish back to this node before the call returns; with
/// `&mut self` that would be two mutable references. So don't hold a `RefCell` borrow while you publish.
///
/// # Threads
/// The config says on which thread a node runs. It is created, called and dropped there, so it doesn't need to be `Send`
/// or `Sync`, and its code is the same on any thread. See `doc/threads.md`.
///
/// # Phases
/// The engine calls the phases of all its nodes, one phase after the other, in the order of the config:
/// - start: [`new`](Self::new) and [`init`](Self::init), the dispatchers start, `pre_start_receive`, `start_receive`,
///   `pre_start_publish`, `start_publish`
/// - stop: `pre_stop_publish`, `stop_publish`, `pre_stop_receive`, `stop_receive`, in the reverse order of the nodes
///
/// So every node receives before any node publishes, and no node publishes once one stops receiving. If a phase
/// fails, the engine stops the nodes: a node then gets the stop phases of each side (receive, publish) whose
/// `pre_start` it was called with. The phases are not on the hot path.
pub trait Node: Sized + 'static {
    /// Creates the node: reads its params, and gets its publishers, subscriptions and symbol tables from the context.
    /// They can only be made here, in [`init`](Self::init) and in [`on_message_name`](Self::on_message_name): the
    /// context doesn't exist after the start.
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self>;

    /// Called at the start, when all nodes exist
    fn init(&self, ctx: &mut NodeContext<'_, Self>) -> NodeResult {
        let _ = ctx;
        Ok(())
    }

    /// A message name got its first publisher. Every node hears of every name once, those before it too, whatever the
    /// order of the config: a node that handles any message subscribes to the name here.
    fn on_message_name(&self, ctx: &mut NodeContext<'_, Self>, message: &Rc<Dispatcher>) -> NodeResult {
        let _ = (ctx, message);
        Ok(())
    }

    fn pre_start_receive(&self) -> NodeResult {
        Ok(())
    }
    fn start_receive(&self) -> NodeResult {
        Ok(())
    }
    fn pre_start_publish(&self) -> NodeResult {
        Ok(())
    }
    fn start_publish(&self) -> NodeResult {
        Ok(())
    }
    fn pre_stop_publish(&self) -> NodeResult {
        Ok(())
    }
    fn stop_publish(&self) -> NodeResult {
        Ok(())
    }
    fn pre_stop_receive(&self) -> NodeResult {
        Ok(())
    }
    fn stop_receive(&self) -> NodeResult {
        Ok(())
    }
}

/// A message name of a `messages` map, and its publisher: [`NodeContext::raw_publishers`]
#[derive(Debug)]
pub struct NamedPublisher {
    pub name: String,
    /// Its version and capacities are known once the engine started
    pub dispatcher: Rc<Dispatcher>,
    /// Publishes records of the version of the dispatcher
    pub publisher: RawPublisher,
}

/// Which side of a node a role is on
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Side {
    Publish,
    Subscribe,
}

impl Side {
    /// The key of the config
    fn key(self) -> &'static str {
        match self {
            Side::Publish => "publish",
            Side::Subscribe => "subscribe",
        }
    }
}

/// How the config describes a node
#[derive(Debug)]
pub struct NodeInfo {
    /// Unique in the engine; the type if the config has no name
    pub name: String,
    pub node_type: String,
    /// `None`: the engine's thread
    pub thread: Option<String>,
    /// The node's entry of the config
    pub config: Value,
    /// The roles the node asked for
    roles: Mutex<BTreeSet<(Side, String)>>,
}

impl NodeInfo {
    pub(crate) fn new(name: String, node_type: String, thread: Option<String>, config: Value) -> Self {
        Self { name, node_type, thread, config, roles: Mutex::default() }
    }

    fn role(&self, side: Side, role: &str, default: Option<&str>) -> NodeResult<String> {
        let key = side.key();
        self.roles.lock().insert((side, role.into()));
        if let Some(value) = self.config.get(key).and_then(|roles| roles.get(role)) {
            let name: String = value.to()?;
            if name.is_empty() {
                return Err(value
                    .error(format!("the message name of the {key} role {role} is empty"))
                    .into());
            }
            return Ok(name);
        }
        let missing = || {
            let at = self.config.get(key).unwrap_or(&self.config);
            at.error(format!(
                "no message name for the {key} role {role}: give it in {key}: {{ {role}: <name> }}"
            ))
        };
        Ok(default.ok_or_else(missing)?.into())
    }

    /// A role of the config that the node didn't ask for is a typo
    pub(crate) fn check_roles(&self) -> NodeResult {
        for side in [Side::Publish, Side::Subscribe] {
            let key = side.key();
            let Some(roles) = self.config.get(key) else { continue };
            let Kind::Map(entries) = &roles.kind else {
                let found = roles.kind_name();
                return Err(roles
                    .error(format!("{key} is a map from roles to message names, found {found}"))
                    .into());
            };
            for entry in entries {
                if !self.roles.lock().contains(&(side, entry.key.clone())) {
                    let error = format!("a node of type {} has no {key} role {}", self.node_type, entry.key);
                    return Err(entry.value.error(error).into());
                }
            }
        }
        Ok(())
    }
}

type Binding<N> = Box<dyn FnOnce(&Rc<N>, &mut Local) -> Result<(), DispatchError>>;

/// What a node of type `N` can ask while it is created: its config, publishers, subscriptions and symbol tables
pub struct NodeContext<'a, N> {
    local: &'a mut Local,
    info: &'a Arc<NodeInfo>,
    /// The subscriptions and pollers, made when the node exists
    bindings: Vec<Binding<N>>,
}

impl<N: Node> NodeContext<'_, N> {
    pub fn name(&self) -> &str {
        &self.info.name
    }

    /// The node's entry of the config. The node can keep it.
    pub fn info(&self) -> &Arc<NodeInfo> {
        self.info
    }

    /// The `params` of the node. Errors have the location of the wrong value; add
    /// `#[serde(deny_unknown_fields)]` to refuse unknown ones.
    pub fn params<P: DeserializeOwned>(&self) -> NodeResult<P> {
        let none = Value::new(Kind::Null, self.info.config.location.clone());
        Ok(self.info.config.get("params").unwrap_or(&none).to()?)
    }

    /// The message name the config gives to a role of the node, so that nodes of one type can publish different names:
    /// `publish: { book: BookUS }`. Without it the default; without default, an error.
    pub fn publish_name<'d>(&self, role: &str, default: impl Into<Option<&'d str>>) -> NodeResult<String> {
        self.info.role(Side::Publish, role, default.into())
    }

    /// The same for a name the node subscribes: `subscribe: { trades: TradesUS }`
    pub fn subscribe_name<'d>(&self, role: &str, default: impl Into<Option<&'d str>>) -> NodeResult<String> {
        self.info.role(Side::Subscribe, role, default.into())
    }

    /// The publisher of a message name about symbols of type `S`, with the capacities of its arrays this node needs,
    /// one for each (none for a message without arrays, or to leave them to the config):
    /// `ctx.publisher::<BookMsg, StockSym>("Book", &[64, 256])`. `S` is [`NoSymbol`](nodenative_core::NoSymbol) for
    /// messages about no symbol. The first node of a name creates it. The start checks that the nodes of a name name
    /// symbols that fit together (`doc/nodes.md`, "Symbols of a message"). Its `publish()` takes
    /// [`S::Id`](MsgSymbol::Id), checked by the compiler.
    pub fn publisher<M: Message + ?Sized, S: MsgSymbol + ?Sized>(
        &mut self,
        name: &str,
        capacities: &[u32],
    ) -> NodeResult<Publisher<M, S>> {
        let dispatcher = self.local.message(name, M::INFO, capacities)?;
        let publisher = dispatcher.publisher::<M, S>(Some(&self.info.name))?;
        self.local.shared.announce(name);
        Ok(publisher)
    }

    /// Calls a method of the node for each message of a name about symbols of type `S`
    /// ([`NoSymbol`](nodenative_core::NoSymbol) for none): `ctx.subscribe::<_, StockSym>("Trades", Self::on_trade)`,
    /// or a closure `|node, stock, trade| ...`. It takes the symbol as [`S::Id`](MsgSymbol::Id): a
    /// [`SymbolIdOf<S>`](nodenative_core::SymbolIdOf), which a publisher of `S` takes. A subscriber can come before the
    /// publishers. If they are on another thread, a `Disruptor` node of the config brings the messages.
    pub fn subscribe<M: Message + ?Sized, S: MsgSymbol + ?Sized>(
        &mut self,
        name: &str,
        handler: impl Fn(&N, S::Id, &M) + 'static,
    ) -> NodeResult {
        let dispatcher = self.local.message(name, M::INFO, &[])?;
        dispatcher.check(M::INFO, Some(&self.info.name))?;
        let info = self.info.clone();
        self.bindings.push(Box::new(move |node, _| {
            let node = node.clone();
            let handler = move |symbol: S::Id, message: &M| handler(&node, symbol, message);
            dispatcher.subscribe::<M, S>(Some(&info.name), handler)
        }));
        Ok(())
    }

    /// A reader of the latest messages of a name about symbols of type `S`, which an `LVC` node of the config keeps:
    /// the node can keep it, clone it, and read it on any thread once the engine started. `M` is the type of the name,
    /// in its version or an older one. The start fails if no `LVC` or two keep the name, or it has another type.
    pub fn lvc<M: Message + ?Sized, S: MsgSymbol + ?Sized>(&mut self, message: &str) -> LvcReader<M> {
        self.local.shared.lvc_reader(&self.info.name, message, S::msg_symbols())
    }

    /// The same for a message name whose type the node knows only when it runs, e.g. to send its messages as text.
    /// The start fails if no `LVC` or two keep the name.
    pub fn raw_lvc(&mut self, message: &str, symbols: MsgSymbols) -> RawLvcReader {
        self.local.shared.raw_lvc_reader(&self.info.name, message, symbols)
    }

    /// Calls a method of the node with the bytes of each message, in the version of the dispatcher: for a node that
    /// handles any type, in [`Node::on_message_name`]. `symbols`: those it reads, e.g.
    /// [`MsgSymbols::table_or_any`] of its `symbols` param.
    pub fn subscribe_raw<F>(
        &mut self,
        message: &Rc<Dispatcher>,
        symbols: MsgSymbols,
        handler: F,
    ) -> NodeResult
    where
        F: Fn(&N, SymbolId, RawRecord<'_>) + 'static,
    {
        message.check(message.info(), Some(&self.info.name))?;
        let (dispatcher, info) = (message.clone(), self.info.clone());
        self.bindings.push(Box::new(move |node, _| {
            let node = node.clone();
            let handler = move |symbol: SymbolId, message: RawRecord<'_>| handler(&node, symbol, message);
            dispatcher.subscribe_raw(Some(&info.name), symbols, handler)
        }));
        Ok(())
    }

    /// The publisher of a message name whose type the node knows only when it runs, from the
    /// [`registry`](Self::registry): for a node that brings messages from elsewhere. `info` is the version the node
    /// publishes, which must be the one of the name's dispatchers ([`RawPublisher::publish`]). `symbols`: those of the
    /// messages, e.g. [`MsgSymbols::table_or_any`] of its `symbols` param.
    pub fn raw_publisher(
        &mut self,
        name: &str,
        info: &'static RecordInfo,
        symbols: MsgSymbols,
        capacities: &[u32],
    ) -> NodeResult<(Rc<Dispatcher>, RawPublisher)> {
        let dispatcher = self.local.message(name, info, capacities)?;
        dispatcher.check(info, Some(&self.info.name))?;
        let publisher = dispatcher.raw_publisher(Some(&self.info.name), symbols)?;
        self.local.shared.announce(name);
        Ok((dispatcher, publisher))
    }

    /// The publishers of the names of a `messages` map of the params, for a node that brings messages from elsewhere:
    /// `{Quotes: md.Quote, Book: {type: md.Book, version: 2, capacities: [64, 256]}}`. A type may be a symbol type, for
    /// a [`SymbolSubscriberNode`](crate::SymbolSubscriberNode). Without `capacities` they come from the config, or from
    /// other publishers. Errors have the place of the wrong value. `symbols`: those of the messages, as in
    /// [`raw_publisher`](Self::raw_publisher).
    pub fn raw_publishers(
        &mut self,
        messages: &Value,
        symbols: MsgSymbols,
    ) -> NodeResult<Vec<NamedPublisher>> {
        /// A value of the map that is not only the type
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct TypeSpec {
            #[serde(rename = "type")]
            type_name: String,
            version: Option<u32>,
            #[serde(default)]
            capacities: Vec<u32>,
        }
        let Kind::Map(entries) = &messages.kind else {
            return Err(messages.error("messages: a map from message names to their types").into());
        };
        let mut publishers = Vec::with_capacity(entries.len());
        for entry in entries {
            let spec = match &entry.value.kind {
                Kind::String(type_name) => {
                    TypeSpec { type_name: type_name.clone(), version: None, capacities: Vec::new() }
                }
                _ => entry.value.to()?,
            };
            let info = self
                .registry()
                .message_or_symbol(&spec.type_name, spec.version)
                .map_err(|e| entry.value.error(e.to_string()))?;
            let (dispatcher, publisher) =
                self.raw_publisher(&entry.key, info, symbols.clone(), &spec.capacities)?;
            publishers.push(NamedPublisher { name: entry.key.clone(), dispatcher, publisher });
        }
        Ok(publishers)
    }

    /// The types of messages and symbols the engine knows
    pub fn registry(&self) -> &Registry {
        &self.local.shared.registry
    }

    /// A ring that brings this node the messages of the names that `messages` matches (names, or regular
    /// expressions between slashes, as the `messages` of a `Disruptor`), from every thread that publishes them, with
    /// room for `capacity` messages, rounded up to a power of 2. For a node that takes messages of any type off the
    /// hot path, e.g. to send them: a publisher only writes the message into the ring, and the node reads it on its own
    /// thread, which publishes none of these names. The start fails if no name with a publisher matches. `symbols`:
    /// those the node reads, e.g. [`MsgSymbols::table_or_any`] of its `symbols` param.
    pub fn ring(&mut self, messages: &Value, capacity: usize, symbols: MsgSymbols) -> NodeResult<NodeRing> {
        self.new_ring(messages, capacity, symbols, false)
    }

    /// The same, with frames that start with the [`cpu_ticks`](nodenative_core::latency::cpu_ticks) of the publish: to
    /// measure how long a message waits in the ring, and what the node does with it. It costs the publishers a read of
    /// the clock.
    pub fn timed_ring(
        &mut self,
        messages: &Value,
        capacity: usize,
        symbols: MsgSymbols,
    ) -> NodeResult<NodeRing> {
        self.new_ring(messages, capacity, symbols, true)
    }

    fn new_ring(
        &mut self,
        messages: &Value,
        capacity: usize,
        symbols: MsgSymbols,
        timed: bool,
    ) -> NodeResult<NodeRing> {
        if !(2..=1 << 31).contains(&capacity) {
            return Err(messages.error("the capacity of a ring: from 2 to 2^31 messages").into());
        }
        let (node, thread) = (self.info.name.clone(), self.info.thread.clone());
        let slot = Arc::new(RingSlot::new(node, thread, messages, capacity, symbols, timed)?);
        self.local.shared.add_ring(slot.clone());
        Ok(NodeRing::new(slot))
    }

    /// The table of a symbol type of the config, or the only one of a type derived from it
    pub fn symbol_table<S: Symbol + ?Sized>(&self) -> NodeResult<SymbolTable<S>> {
        self.local.shared.symbol_table().map_err(Into::into)
    }

    /// Measures the latencies of a stage of the node, e.g. `send`: the node records them on its thread, and the
    /// [`LatencyMonitor`](crate::LatencyMonitor) collects them every interval, then logs or publishes them as
    /// `options` says. A stage has 1 to 15 bytes, once per node.
    ///
    /// ```ignore
    /// let start = cpu_ticks();
    /// ... // the stage
    /// self.latency.record_since(start);
    /// ```
    pub fn latency(&mut self, stage: &str, options: LatencyOptions) -> NodeResult<Rc<LatencyRecorder>> {
        if !(1..=15).contains(&stage.len()) {
            return Err(format!("a latency stage of 1 to 15 bytes, not {stage:?}").into());
        }
        if !options.log && !options.publish {
            return Err(format!("a latency {stage} that is neither logged nor published").into());
        }
        let mut latency = self.local.shared.latency();
        if latency.stages.iter().any(|known| known.node == self.info.name && known.stage == stage) {
            return Err(format!("the latency {stage} is there twice").into());
        }
        let (recorder, collector) = latency_reporter(options.buckets.unwrap_or(latency.config.buckets))?;
        let (node, stage) = (self.info.name.clone(), stage.to_string());
        let thread = self.local.sleeper.clone();
        latency.stages.push(LatencyEntry { node, stage, options, collector, thread });
        let recorder = Rc::new(recorder);
        let service = recorder.clone();
        self.bindings.push(Box::new(move |_, local| {
            local.latencies.push(service);
            Ok(())
        }));
        Ok(recorder)
    }

    /// The same as `latency` of the params says: `true` logs, `{log: true, publish: true}` does both, and may give the
    /// buckets (`startOffset`, `bucketSize`, `bucketCount`). `None` without it.
    pub fn latency_param(&mut self, stage: &str) -> NodeResult<Option<Rc<LatencyRecorder>>> {
        let Some(value) = self.info.config.get("params").and_then(|params| params.get("latency")) else {
            return Ok(None);
        };
        let defaults = self.local.shared.latency().config.buckets;
        let Some(options) = latency::read_param(value, defaults)? else { return Ok(None) };
        self.latency(stage, options).map(Some).map_err(|e| value.error(e.to_string()).into())
    }

    /// The config of the latency monitor, and the stages it collects
    pub(crate) fn take_latencies(&mut self) -> (LatencyConfig, Vec<LatencyEntry>) {
        let mut latency = self.local.shared.latency();
        (latency.config.clone(), std::mem::take(&mut latency.stages))
    }

    /// The same by the name of the type, for code that doesn't know the type: its symbols are bytes, e.g. those that
    /// go to another process
    pub fn symbol_store(&self, name: &str) -> NodeResult<Arc<SymbolStore>> {
        self.local.shared.symbol_store(name).map_err(Into::into)
    }

    /// The symbol tables of the engine, as [`Engine::symbol_tables`](crate::Engine::symbol_tables)
    pub fn symbol_tables(&self) -> Arc<dyn SymbolTables + Send + Sync> {
        self.local.shared.clone()
    }

    /// The symbol tables of the engine, to find a table by its type, with the reason when there is none: for a node
    /// that needs tables once it starts
    pub fn symbol_stores(&self) -> SymbolStores {
        self.local.shared.stores()
    }

    /// A table of reference data of the config, by its name. Any thread reads it: it doesn't change.
    pub fn table(&self, name: &str) -> NodeResult<Arc<Table>> {
        self.local.shared.table(name).map_err(Into::into)
    }

    /// The queries of SQL over the tables, as [`Engine::query`](crate::Engine::query): now, or from any thread once
    /// the node runs
    pub fn queries(&self) -> Queries {
        self.local.shared.queries()
    }

    /// Calls a method of the node again and again on its thread, from the end of the start until the stop, e.g. to read
    /// a socket: `ctx.poll(Self::read)`. It returns whether it did something: if nothing on the thread did, the thread
    /// waits as the config says. It must not block: messages for the nodes of the thread wait meanwhile. While the
    /// thread sleeps, it calls the method every `interval`: [`poll_due`](Self::poll_due) for a node that knows when
    /// it has work.
    pub fn poll<F>(&mut self, poll: F)
    where
        F: Fn(&N) -> bool + 'static,
    {
        self.bindings.push(Box::new(move |node, local| {
            let node = node.clone();
            local.pollers.push(Box::new(move || poll(&node)));
            Ok(())
        }));
    }

    /// The same, for a node that knows when it has work: when a socket it watches is ready
    /// ([`watcher`](Self::watcher)), when its [`waker`](Self::waker) wakes the thread, and at the time that `due`
    /// gives, that of its next timer (`None`: none). A thread that sleeps calls `poll` then, and not every `interval`.
    /// It asks `due` before it sleeps, after `poll`: the timers that `poll` handled must have moved on.
    pub fn poll_due<F, D>(&mut self, poll: F, due: D)
    where
        F: Fn(&N) -> bool + 'static,
        D: Fn(&N) -> Option<Instant> + 'static,
    {
        self.bindings.push(Box::new(move |node, local| {
            let (polled, node) = (node.clone(), node.clone());
            local.pollers.push(Box::new(move || poll(&polled)));
            local.dues.push(Box::new(move || due(&node)));
            Ok(())
        }));
    }

    /// Watches sockets for the pollers of the node: when the thread sleeps, a socket that is ready wakes it, and its
    /// pollers run. The watcher stays on the thread of the node.
    pub fn watcher(&self) -> Watcher {
        Watcher::new(self.local.sleeper.clone(), self.local.readiness.clone(), self.local.sleeps)
    }

    /// Wakes the thread of the node from any thread: its pollers run soon. For work that another thread gives the
    /// node, such as the tasks of another runtime.
    pub fn waker(&self) -> ThreadWaker {
        ThreadWaker::new(self.local.sleeper.clone())
    }

    /// The same, from the end of `start_receive` until the stop of the receiving side, while the thread takes the
    /// messages of other threads: to read the [`ring`](Self::ring) of the node, which other nodes may fill from their
    /// `start_publish`. It must not publish: nodes don't publish before `start_publish`.
    pub fn poll_input<F>(&mut self, poll: F)
    where
        F: Fn(&N) -> bool + 'static,
    {
        self.bindings.push(Box::new(move |node, local| {
            let node = node.clone();
            local.input_pollers.push(Box::new(move || poll(&node)));
            Ok(())
        }));
    }

    /// [`poll_input`](Self::poll_input), for a node that knows when it has work, as [`poll_due`](Self::poll_due)
    pub fn poll_input_due<F, D>(&mut self, poll: F, due: D)
    where
        F: Fn(&N) -> bool + 'static,
        D: Fn(&N) -> Option<Instant> + 'static,
    {
        self.bindings.push(Box::new(move |node, local| {
            let (polled, node) = (node.clone(), node.clone());
            local.input_pollers.push(Box::new(move || poll(&polled)));
            local.input_dues.push(Box::new(move || due(&node)));
            Ok(())
        }));
    }
}

impl<N> fmt::Debug for NodeContext<'_, N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "NodeContext({})", self.info.name)
    }
}

/// The phases after the dispatchers started
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Phase {
    PreStartReceive,
    StartReceive,
    PreStartPublish,
    StartPublish,
    PreStopPublish,
    StopPublish,
    PreStopReceive,
    StopReceive,
}

impl Phase {
    fn name(self) -> &'static str {
        match self {
            Phase::PreStartReceive => "pre_start_receive",
            Phase::StartReceive => "start_receive",
            Phase::PreStartPublish => "pre_start_publish",
            Phase::StartPublish => "start_publish",
            Phase::PreStopPublish => "pre_stop_publish",
            Phase::StopPublish => "stop_publish",
            Phase::PreStopReceive => "pre_stop_receive",
            Phase::StopReceive => "stop_receive",
        }
    }
}

/// A node of any type, for the engine
pub(crate) trait AnyNode {
    fn init(&self, local: &mut Local) -> Result<(), EngineError>;
    fn on_message_name(&self, local: &mut Local, message: &Rc<Dispatcher>) -> Result<(), EngineError>;
    fn phase(&self, phase: Phase) -> Result<(), EngineError>;
    /// An `Rc<N>`
    fn node(&self) -> Rc<dyn Any>;
}

struct NodeCell<N> {
    info: Arc<NodeInfo>,
    node: Rc<N>,
}

pub(crate) fn node_error(
    info: &NodeInfo,
    phase: &'static str,
) -> impl FnOnce(Box<dyn std::error::Error + Send + Sync>) -> EngineError {
    let node = info.name.clone();
    move |source| EngineError::Node { node, phase, source }
}

/// Creates a node, and subscribes it
pub(crate) fn create<N: Node>(
    local: &mut Local,
    info: Arc<NodeInfo>,
    new: impl Fn(&mut NodeContext<'_, N>) -> NodeResult<N>,
) -> Result<Rc<dyn AnyNode>, EngineError> {
    let mut ctx = NodeContext { local, info: &info, bindings: Vec::new() };
    let node = Rc::new(new(&mut ctx).map_err(node_error(&info, "new"))?);
    let NodeContext { local, bindings, .. } = ctx;
    for bind in bindings {
        bind(&node, local)?;
    }
    Ok(Rc::new(NodeCell { info, node }))
}

impl<N: Node> NodeCell<N> {
    fn with_context(
        &self,
        local: &mut Local,
        phase: &'static str,
        f: impl FnOnce(&N, &mut NodeContext<'_, N>) -> NodeResult,
    ) -> Result<(), EngineError> {
        let mut ctx = NodeContext { local, info: &self.info, bindings: Vec::new() };
        f(&self.node, &mut ctx).map_err(node_error(&self.info, phase))?;
        let NodeContext { local, bindings, .. } = ctx;
        for bind in bindings {
            bind(&self.node, local)?;
        }
        Ok(())
    }
}

impl<N: Node> AnyNode for NodeCell<N> {
    fn init(&self, local: &mut Local) -> Result<(), EngineError> {
        self.with_context(local, "init", |node, ctx| node.init(ctx))
    }

    fn on_message_name(&self, local: &mut Local, message: &Rc<Dispatcher>) -> Result<(), EngineError> {
        self.with_context(local, "on_message_name", |node, ctx| node.on_message_name(ctx, message))
    }

    fn phase(&self, phase: Phase) -> Result<(), EngineError> {
        let node = &*self.node;
        let result = match phase {
            Phase::PreStartReceive => node.pre_start_receive(),
            Phase::StartReceive => node.start_receive(),
            Phase::PreStartPublish => node.pre_start_publish(),
            Phase::StartPublish => node.start_publish(),
            Phase::PreStopPublish => node.pre_stop_publish(),
            Phase::StopPublish => node.stop_publish(),
            Phase::PreStopReceive => node.pre_stop_receive(),
            Phase::StopReceive => node.stop_receive(),
        };
        result.map_err(node_error(&self.info, phase.name()))
    }

    fn node(&self) -> Rc<dyn Any> {
        self.node.clone()
    }
}
