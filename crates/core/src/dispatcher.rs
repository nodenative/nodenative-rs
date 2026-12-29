//! The dispatcher of a message name: from its publishers to its subscribers, on one thread. See `doc/messages.md`.

use std::any::Any;
use std::cell::{Cell, RefCell, UnsafeCell};
use std::fmt;
use std::marker::PhantomData;
use std::ptr::NonNull;
use std::rc::Rc;

use crate::message::Message;
use crate::record::{MAX_ARRAYS, RawRecord, RecordInfo};
use crate::symbol::{MsgSymbol, MsgSymbols, SymbolId};

/// Converted messages nested in handlers that publish again
const MAX_DEPTH: usize = 4;

/// Why a message was not published. No subscriber got it, except with `TooDeep`: those before the conversion did.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PublishError {
    #[error("the message is not the version of the dispatcher")]
    WrongType,
    #[error("an array is larger than its capacity, or than the capacity of the message name")]
    Invalid,
    #[error("too many converted messages nested in handlers")]
    TooDeep,
    #[error("the engine is not started")]
    NotStarted,
}

/// A wrong subscriber, publisher or capacity
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DispatchError {
    #[error("message {0} is started")]
    Started(String),
    #[error("message {message} has type {expected}, not {found}")]
    WrongType { message: String, expected: &'static str, found: &'static str },
    #[error("{who} uses {used}, newer than message {message}, {current}")]
    Newer { who: String, used: String, message: String, current: String },
    #[error("message {message} of type {type_name} has {arrays} arrays, {given} capacities given")]
    Capacities { message: String, type_name: &'static str, arrays: usize, given: usize },
    #[error(
        "message {message} has no capacity for its array {array}: give it in the config or to the publisher"
    )]
    NoCapacity { message: String, array: &'static str },
    #[error("message {0} is too large with its capacities")]
    TooLarge(String),
    #[error("message {message}: {conflict}")]
    Versions { message: String, conflict: String },
    #[error("message {message}: symbols that don't fit together, {conflict}")]
    Symbols { message: String, conflict: String },
    #[error(
        "message {message}: {who} reads {newer}, newer than {by}, {older}: nothing would set its new fields"
    )]
    NewerSubscriber { message: String, who: String, newer: String, by: String, older: String },
}

/// A subscriber or a publisher, with the version it uses and the symbols it names. `node` is `None` outside a node,
/// e.g. in a test.
#[derive(Clone, Debug)]
pub struct Endpoint {
    pub node: Option<Rc<str>>,
    pub info: &'static RecordInfo,
    pub symbols: MsgSymbols,
    /// Built with the struct of its version: [`Dispatcher::publisher`] and [`Dispatcher::subscribe`]. The others carry
    /// messages for other nodes or bridge other processes, and get older messages converted.
    pub direct: bool,
}

impl Endpoint {
    fn new(node: Option<&str>, info: &'static RecordInfo, symbols: MsgSymbols, direct: bool) -> Self {
        Self { node: node.map(Rc::from), info, symbols, direct }
    }

    /// `publisher feed`, `subscriber risk`; `publisher (no node)` outside a node
    pub fn named(&self, role: &str) -> String {
        format!("{role} {}", self.node.as_deref().unwrap_or("(no node)"))
    }
}

/// A closure `Fn(SymbolId, RawRecord)` as a function pointer and its data: a call loads no vtable
struct Handler {
    call: unsafe fn(NonNull<()>, SymbolId, RawRecord<'_>),
    data: NonNull<()>,
    /// Keeps `data`
    owner: Rc<dyn Any>,
}

impl Handler {
    fn new<F: Fn(SymbolId, RawRecord<'_>) + 'static>(f: F) -> Self {
        unsafe fn call<F: Fn(SymbolId, RawRecord<'_>)>(
            data: NonNull<()>,
            symbol: SymbolId,
            message: RawRecord<'_>,
        ) {
            // SAFETY: new() pairs this function with a pointer to an F, which the Handler or its Target keeps
            let f = unsafe { data.cast::<F>().as_ref() };
            f(symbol, message);
        }
        let f = Rc::new(f);
        // From as_ptr(), not from a reference: the pointer stays valid as long as the Rc
        let data = NonNull::new(Rc::as_ptr(&f).cast_mut()).expect("an Rc is not null").cast();
        Self { call: call::<F>, data, owner: f }
    }
}

struct Target {
    call: unsafe fn(NonNull<()>, SymbolId, RawRecord<'_>),
    data: NonNull<()>,
    /// `None`: the subscriber reads the message as it is
    convert: Option<&'static RecordInfo>,
}

/// Memory for converted messages, one frame for each level of nesting
struct Scratch {
    memory: Box<[UnsafeCell<u64>]>,
    /// Words of a frame
    frame: usize,
    depth: Cell<usize>,
}

impl Scratch {
    fn new(largest: usize) -> Self {
        let frame = largest / 8;
        let memory = (0..frame * MAX_DEPTH).map(|_| UnsafeCell::new(0)).collect();
        Self { memory, frame, depth: Cell::new(0) }
    }

    /// Calls `f` with a frame that nobody else has until it returns
    #[inline]
    fn with_frame<R>(&self, f: impl FnOnce(&mut [u8]) -> R) -> Option<R> {
        struct Leave<'a>(&'a Cell<usize>);
        impl Drop for Leave<'_> {
            fn drop(&mut self) {
                self.0.set(self.0.get() - 1);
            }
        }
        let depth = self.depth.get();
        if depth == MAX_DEPTH {
            return None;
        }
        self.depth.set(depth + 1);
        let _leave = Leave(&self.depth);
        let words = &self.memory[depth * self.frame..(depth + 1) * self.frame];
        // SAFETY: UnsafeCell<u64> allows writes through a shared reference. depth is only given again after f
        // returned (Leave, also when f panics), so this frame has no other reference; u64 has no padding.
        let bytes = unsafe {
            std::slice::from_raw_parts_mut(UnsafeCell::raw_get(words.as_ptr()).cast::<u8>(), self.frame * 8)
        };
        Some(f(bytes))
    }
}

/// What `start()` builds for the publishers of one version
struct Live {
    targets: Box<[Target]>,
    capacities: [u32; MAX_ARRAYS],
    scratch: Option<Rc<Scratch>>,
    _owners: Box<[Rc<dyn Any>]>,
}

/// From the publishers of one version to all subscribers
struct Route {
    info: &'static RecordInfo,
    /// Of messages from elsewhere: without the subscribers that forward
    relay: bool,
    /// `None` before the start and after `close()`. Borrowed while its handlers run, so `close()` can't free them.
    live: RefCell<Option<Live>>,
}

impl Route {
    /// `message` has the layout of `self.info`: the callers check the type
    #[inline]
    fn publish(&self, symbol: SymbolId, message: RawRecord<'_>) -> Result<(), PublishError> {
        let live = self.live.borrow();
        let Some(live) = live.as_ref() else { return Err(PublishError::NotStarted) };
        if !self.info.arrays.is_empty() && !fits(self.info, &live.capacities, message) {
            return Err(PublishError::Invalid);
        }
        for target in &live.targets {
            match target.convert {
                // SAFETY: data belongs to call (Handler::new), and live, which is borrowed, keeps it. start() checked
                // that the message reads as the version of the subscriber.
                None => unsafe { (target.call)(target.data, symbol, message) },
                Some(to) => self.publish_converted(live, target, to, symbol, message)?,
            }
        }
        Ok(())
    }

    #[inline(never)]
    fn publish_converted(
        &self,
        live: &Live,
        target: &Target,
        to: &'static RecordInfo,
        symbol: SymbolId,
        message: RawRecord<'_>,
    ) -> Result<(), PublishError> {
        let scratch = live.scratch.as_ref().expect("start() allocates it for conversions");
        scratch
            .with_frame(|frame| {
                // With the upgrade() of the subscriber's version, if it has one
                let size = to.convert_from(self.info.size, self.info.version, message.bytes(), frame);
                let frame = &*frame;
                // SAFETY: convert_from() wrote size bytes of a record of the version `to`, the one of the subscriber
                unsafe {
                    let converted = RawRecord::from_parts(NonNull::from(frame).cast(), size);
                    (target.call)(target.data, symbol, converted);
                }
            })
            .ok_or(PublishError::TooDeep)
    }
}

/// Whether the arrays are inside the message, and in the capacities of the message name
#[inline]
fn fits(info: &RecordInfo, capacities: &[u32; MAX_ARRAYS], message: RawRecord<'_>) -> bool {
    // SAFETY: the message has the layout of info (Route::publish)
    let dims = unsafe { message.dims(info) };
    let len = message.bytes().len() as u64;
    dims.iter().zip(info.arrays).zip(capacities).all(|((dim, array), &capacity)| {
        dim.elem_size == array.elem_size
            && dim.count <= dim.capacity
            && dim.count <= capacity
            && dim.offset >= info.size
            && dim.offset.is_multiple_of(8)
            && u64::from(dim.offset) + u64::from(dim.count) * u64::from(dim.elem_size) <= len
    })
}

/// Publishes messages of type `M` about symbols of type `S` under one message name. Clones are cheap, and publish the
/// same way.
pub struct Publisher<M: ?Sized, S: ?Sized> {
    route: Rc<Route>,
    _message: PhantomData<fn(&M, &S)>,
}

impl<M: Message + ?Sized, S: MsgSymbol + ?Sized> Publisher<M, S> {
    /// Calls the subscribers of this thread before it returns, in the order they were added. Doesn't allocate.
    /// `symbol` is a [`SymbolIdOf<S>`](crate::SymbolIdOf): the ID of another table, or of another level of this one,
    /// doesn't compile. About [`NoSymbol`](crate::NoSymbol), a [`SymbolId`]: `UNDEFINED`, or any number.
    #[inline]
    pub fn publish(&self, symbol: S::Id, message: &M) -> Result<(), PublishError> {
        // Dispatcher::publisher() checked that the route has the layout of M
        self.route.publish(S::to_symbol_id(symbol), message.raw())
    }
}

impl<M: ?Sized, S: ?Sized> Clone for Publisher<M, S> {
    fn clone(&self) -> Self {
        Self { route: self.route.clone(), _message: PhantomData }
    }
}

impl<M: ?Sized, S: ?Sized> fmt::Debug for Publisher<M, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Publisher({})", self.route.info)
    }
}

/// Publishes records that come as bytes, in the version of the dispatcher: for what brings messages from elsewhere
pub struct RawPublisher {
    route: Rc<Route>,
}

impl RawPublisher {
    /// # Safety
    /// `message` is a record with the layout of the [`info`](Dispatcher::info) of the dispatcher, aligned to 8 bytes:
    /// its struct, and descriptors of the arrays that `RecordInfo` describes, with any content.
    #[inline]
    pub unsafe fn publish(&self, symbol: SymbolId, message: RawRecord<'_>) -> Result<(), PublishError> {
        self.route.publish(symbol, message)
    }
}

impl fmt::Debug for RawPublisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RawPublisher({})", self.route.info)
    }
}

struct Subscriber {
    endpoint: Endpoint,
    handler: Handler,
    /// Of [`Dispatcher::subscribe_forward`]
    forwards: bool,
}

/// Who publishes and subscribes: complete at the start
struct Wiring {
    capacities: Vec<u32>,
    subscribers: Vec<Subscriber>,
    publishers: Vec<Endpoint>,
    routes: Vec<Rc<Route>>,
    started: bool,
}

/// One named message, e.g. `TradingStatus` or `ConnectionStatus`, which can both be a `BoolMsg`. Delivers what is
/// published, with the symbol it is about, to the subscribers of one thread. Subscribers and publishers are added
/// before [`start`](Self::start), which allocates everything.
///
/// A subscriber gets the message as it is when the publisher has the same or a newer version, otherwise a copy in its
/// own version with the new fields set to 0.
///
/// Its `Display` is the graph of the name: `Trades (md.Trade v1): published by feed; subscribed by book, risk`.
pub struct Dispatcher {
    name: String,
    info: &'static RecordInfo,
    main: Rc<Route>,
    wiring: RefCell<Wiring>,
}

impl Dispatcher {
    /// A message name of a type, in the version the config or the registry says. `capacities` has one for each array,
    /// or none to give them later with [`add_capacities`](Self::add_capacities).
    pub fn new(name: &str, info: &'static RecordInfo, capacities: &[u32]) -> Result<Self, DispatchError> {
        let main = Rc::new(Route { info, relay: false, live: RefCell::new(None) });
        let wiring = Wiring {
            capacities: vec![0; info.arrays.len()],
            subscribers: Vec::new(),
            publishers: Vec::new(),
            routes: vec![main.clone()],
            started: false,
        };
        let dispatcher = Self { name: name.into(), info, main, wiring: RefCell::new(wiring) };
        dispatcher.add_capacities(capacities)?;
        Ok(dispatcher)
    }

    /// A message name of type `M`
    pub fn of<M: Message + ?Sized>(name: &str, capacities: &[u32]) -> Result<Self, DispatchError> {
        Self::new(name, M::INFO, capacities)
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn info(&self) -> &'static RecordInfo {
        self.info
    }

    pub fn capacities(&self) -> Vec<u32> {
        self.wiring.borrow().capacities.clone()
    }

    pub fn started(&self) -> bool {
        self.wiring.borrow().started
    }

    /// In the order they were added
    pub fn subscribers(&self) -> Vec<Endpoint> {
        self.wiring.borrow().subscribers.iter().map(|s| s.endpoint.clone()).collect()
    }

    /// In the order they were added. A node publishing one version twice is there once.
    pub fn publishers(&self) -> Vec<Endpoint> {
        self.wiring.borrow().publishers.clone()
    }

    /// Raises the capacities to these, e.g. those of another publisher: each array gets the largest
    pub fn add_capacities(&self, capacities: &[u32]) -> Result<(), DispatchError> {
        if capacities.is_empty() {
            return Ok(());
        }
        let mut wiring = self.wiring.borrow_mut();
        if wiring.started {
            return Err(DispatchError::Started(self.name.clone()));
        }
        if capacities.len() != self.info.arrays.len() {
            return Err(DispatchError::Capacities {
                message: self.name.clone(),
                type_name: self.info.name,
                arrays: self.info.arrays.len(),
                given: capacities.len(),
            });
        }
        for (known, &given) in wiring.capacities.iter_mut().zip(capacities) {
            *known = given.max(*known);
        }
        Ok(())
    }

    /// Whether a node may use this version of a type here: the type of the name, not newer than its version. The
    /// config says which version is exchanged, and a newer node would read fields that nobody sets.
    pub fn check(&self, info: &RecordInfo, node: Option<&str>) -> Result<(), DispatchError> {
        if self.started() {
            return Err(DispatchError::Started(self.name.clone()));
        }
        if info.id != self.info.id {
            return Err(DispatchError::WrongType {
                message: self.name.clone(),
                expected: self.info.name,
                found: info.name,
            });
        }
        if info.version > self.info.version {
            return Err(DispatchError::Newer {
                who: node.map_or("a publisher or subscriber".into(), |node| format!("node {node}")),
                used: info.to_string(),
                message: self.name.clone(),
                current: self.info.to_string(),
            });
        }
        if let Some(conflict) = info.conflict(self.info) {
            return Err(DispatchError::Versions { message: self.name.clone(), conflict });
        }
        Ok(())
    }

    /// Calls `handler` for each message, in the version `M`, about symbols of type `S` ([`NoSymbol`](crate::NoSymbol)
    /// for none): `subscribe::<BookMsg, StockSym>(node, handler)`. The handler takes the symbol as
    /// [`S::Id`](MsgSymbol::Id), a [`SymbolIdOf<S>`](crate::SymbolIdOf). The dispatcher keeps `node` as its subscriber.
    pub fn subscribe<M: Message + ?Sized, S: MsgSymbol + ?Sized>(
        &self,
        node: Option<&str>,
        handler: impl Fn(S::Id, &M) + 'static,
    ) -> Result<(), DispatchError> {
        self.check(M::INFO, node)?;
        self.add_subscriber(Endpoint::new(node, M::INFO, S::msg_symbols(), true), move |symbol, raw| {
            // SAFETY: the subscriber is registered with M::INFO, so it gets records that read as it
            handler(S::from_symbol_id(symbol), unsafe { M::from_raw(raw) });
        });
        Ok(())
    }

    /// Calls `handler` with the bytes of each message, in the version of the dispatcher ([`info`](Self::info)): for a
    /// node that handles any type, e.g. to record or forward messages
    pub fn subscribe_raw<F>(
        &self,
        node: Option<&str>,
        symbols: MsgSymbols,
        handler: F,
    ) -> Result<(), DispatchError>
    where
        F: Fn(SymbolId, RawRecord<'_>) + 'static,
    {
        self.check(self.info, node)?;
        self.add_subscriber(Endpoint::new(node, self.info, symbols, false), handler);
        Ok(())
    }

    /// The same for what forwards the messages of this thread elsewhere, e.g. to other threads: it is called before
    /// the other subscribers, so that a message that another handler publishes because of this one is forwarded after
    /// it. It doesn't get what a [`relay_publisher`](Self::relay_publisher) publishes, which came from elsewhere. It
    /// carries any symbols.
    pub fn subscribe_forward<F>(&self, node: Option<&str>, handler: F) -> Result<(), DispatchError>
    where
        F: Fn(SymbolId, RawRecord<'_>) + 'static,
    {
        self.check(self.info, node)?;
        let endpoint = Endpoint::new(node, self.info, MsgSymbols::Any, false);
        let subscriber = Subscriber { endpoint, handler: Handler::new(handler), forwards: true };
        self.wiring.borrow_mut().subscribers.insert(0, subscriber);
        Ok(())
    }

    fn add_subscriber(&self, endpoint: Endpoint, handler: impl Fn(SymbolId, RawRecord<'_>) + 'static) {
        let subscriber = Subscriber { endpoint, handler: Handler::new(handler), forwards: false };
        self.wiring.borrow_mut().subscribers.push(subscriber);
    }

    /// A publisher of the version `M`, maybe an older one than the dispatcher's, about symbols of type `S`
    /// ([`NoSymbol`](crate::NoSymbol) for none): `publisher::<BookMsg, StockSym>(node)`. The dispatcher keeps `node`.
    pub fn publisher<M: Message + ?Sized, S: MsgSymbol + ?Sized>(
        &self,
        node: Option<&str>,
    ) -> Result<Publisher<M, S>, DispatchError> {
        Ok(Publisher {
            route: self.add_route(Endpoint::new(node, M::INFO, S::msg_symbols(), true), false)?,
            _message: PhantomData,
        })
    }

    /// A publisher of records that come as bytes, in the version of the dispatcher
    pub fn raw_publisher(
        &self,
        node: Option<&str>,
        symbols: MsgSymbols,
    ) -> Result<RawPublisher, DispatchError> {
        Ok(RawPublisher { route: self.add_route(Endpoint::new(node, self.info, symbols, false), false)? })
    }

    /// The same for messages that come from elsewhere, e.g. another thread: they go to the subscribers, but not to
    /// those of [`subscribe_forward`](Self::subscribe_forward), which would send them back. It carries any symbols:
    /// their publishers are elsewhere.
    pub fn relay_publisher(&self, node: Option<&str>) -> Result<RawPublisher, DispatchError> {
        Ok(RawPublisher {
            route: self.add_route(Endpoint::new(node, self.info, MsgSymbols::Any, false), true)?,
        })
    }

    /// The route of a version, shared by its publishers. A relay's skips the subscribers that forward. A node that
    /// publishes one version with the same symbols twice, in the same form, is kept once.
    fn add_route(&self, publisher: Endpoint, relay: bool) -> Result<Rc<Route>, DispatchError> {
        let info = publisher.info;
        self.check(info, publisher.node.as_deref())?;
        let mut wiring = self.wiring.borrow_mut();
        if !wiring.publishers.iter().any(|p| {
            p.node == publisher.node
                && p.info.same_layout(info)
                && p.symbols == publisher.symbols
                && p.direct == publisher.direct
        }) {
            wiring.publishers.push(publisher);
        }
        let known = wiring.routes.iter().find(|route| route.relay == relay && route.info.same_layout(info));
        Ok(known.cloned().unwrap_or_else(|| {
            let route = Rc::new(Route { info, relay, live: RefCell::new(None) });
            wiring.routes.push(route.clone());
            route
        }))
    }

    /// Publishes in the version of the dispatcher. Nodes use a [`Publisher`], whose type is checked once.
    #[inline]
    pub fn publish<M: Message + ?Sized>(&self, symbol: SymbolId, message: &M) -> Result<(), PublishError> {
        if !M::INFO.same_layout(self.info) {
            return Err(PublishError::WrongType);
        }
        self.main.publish(symbol, message.raw())
    }

    /// The symbols of the messages, from what the publishers and subscribers name: see [`MsgSymbols::fit`]. The
    /// engine checks them on all threads, with the nodes that read the name elsewhere.
    pub fn symbols(&self) -> Result<MsgSymbols, String> {
        let wiring = self.wiring.borrow();
        let publishers = wiring.publishers.iter().map(|p| (p.named("publisher"), p.symbols.clone()));
        let subscribers =
            wiring.subscribers.iter().map(|s| (s.endpoint.named("subscriber"), s.endpoint.symbols.clone()));
        MsgSymbols::fit(&publishers.chain(subscribers).collect::<Vec<_>>())
    }

    /// Checks the symbols and the versions, and builds the routes from the publishers to the subscribers
    pub fn start(&self) -> Result<(), DispatchError> {
        if self.started() {
            return Ok(());
        }
        if let Err(conflict) = self.symbols() {
            return Err(DispatchError::Symbols { message: self.name.clone(), conflict });
        }
        let mut wiring = self.wiring.borrow_mut();
        // A node built with a newer struct than a node of this thread publishes would read fields that nothing sets.
        // Those that carry messages or bridge other processes may: they get the older ones converted, with upgrade().
        // Only typed publishers can be older: the others publish the version of the dispatcher.
        for subscriber in wiring.subscribers.iter().map(|s| &s.endpoint).filter(|s| s.direct) {
            let older = |p: &&Endpoint| p.info.version < subscriber.info.version;
            if let Some(publisher) = wiring.publishers.iter().find(older) {
                return Err(DispatchError::NewerSubscriber {
                    message: self.name.clone(),
                    who: subscriber.named("subscriber"),
                    newer: subscriber.info.to_string(),
                    by: publisher.named("publisher"),
                    older: publisher.info.to_string(),
                });
            }
        }
        if let Some((array, _)) =
            self.info.arrays.iter().zip(&wiring.capacities).find(|(_, capacity)| **capacity == 0)
        {
            return Err(DispatchError::NoCapacity { message: self.name.clone(), array: array.name });
        }
        let used =
            wiring.subscribers.iter().map(|s| s.endpoint.info).chain(wiring.routes.iter().map(|r| r.info));
        let used: Vec<_> = used.collect();
        for (i, a) in used.iter().enumerate() {
            if let Some(conflict) = used[i + 1..].iter().find_map(|b| a.conflict(b)) {
                return Err(DispatchError::Versions { message: self.name.clone(), conflict });
            }
        }

        // The largest message any subscriber can get as a copy
        let mut largest = 0;
        for info in &used {
            let size = info.required_size(&wiring.capacities);
            largest = largest.max(size.ok_or_else(|| DispatchError::TooLarge(self.name.clone()))?);
        }
        let mut capacities = [0; MAX_ARRAYS];
        capacities[..wiring.capacities.len()].copy_from_slice(&wiring.capacities);
        let mut scratch = None;
        for route in &wiring.routes {
            let subscribers =
                wiring.subscribers.iter().filter(|subscriber| !(route.relay && subscriber.forwards));
            let targets = subscribers.clone().map(|subscriber| {
                let to = subscriber.endpoint.info;
                let convert = (!route.info.reads_as(to)).then_some(to);
                Target { call: subscriber.handler.call, data: subscriber.handler.data, convert }
            });
            let targets: Box<[Target]> = targets.collect();
            let converts = targets.iter().any(|target| target.convert.is_some());
            let scratch =
                converts.then(|| scratch.get_or_insert_with(|| Rc::new(Scratch::new(largest))).clone());
            let owners = subscribers.map(|s| s.handler.owner.clone()).collect();
            *route.live.borrow_mut() = Some(Live { targets, capacities, scratch, _owners: owners });
        }
        wiring.started = true;
        Ok(())
    }

    /// Drops the handlers: publishers get `NotStarted` from now on. Nodes and dispatchers own each other through
    /// handlers and publishers, so the engine calls this when it is dropped. A name that is publishing right now, on
    /// this very call stack, keeps its handlers.
    pub fn close(&self) {
        let (subscribers, routes) = {
            let mut wiring = self.wiring.borrow_mut();
            wiring.started = true; // nothing can be added
            (std::mem::take(&mut wiring.subscribers), wiring.routes.clone())
        };
        for route in routes {
            // Dropped after the borrow: a handler may own what publishes when it is dropped
            let live = route.live.try_borrow_mut().ok().and_then(|mut live| live.take());
            drop(live);
        }
        drop(subscribers);
    }
}

impl fmt::Display for Dispatcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({} v{})", self.name, self.info.name, self.info.version)?;
        let mut separator = ": ";
        for (what, endpoints) in [("published by", self.publishers()), ("subscribed by", self.subscribers())]
        {
            for (i, endpoint) in endpoints.iter().enumerate() {
                match i {
                    0 => write!(f, "{separator}{what} ")?,
                    _ => write!(f, ", ")?,
                }
                separator = "; ";
                write!(f, "{}", endpoint.node.as_deref().unwrap_or("(no node)"))?;
                if endpoint.info.version != self.info.version {
                    write!(f, " v{}", endpoint.info.version)?;
                }
            }
        }
        Ok(())
    }
}

impl fmt::Debug for Dispatcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Dispatcher({self})")
    }
}
