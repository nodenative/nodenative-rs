//! Threads that sleep when they have nothing to do, and the publishers that wake them

use std::cell::{Cell, RefCell};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use nodenative::config::parse_yaml;
use nodenative::{
    Engine, MainSymbol, MsgSymbols, Node, NodeContext, NodeResult, NodeRing, Publisher, Registry, RingStart,
    SymbolId, SymbolIdOf, message,
};

#[message("test.Tick", version = 1)]
struct TickMsg {
    seq: u64,
}

/// Ticks that the readers got. Not through `with_node`: a command wakes the thread. Its readers count with release:
/// then the thread is awake for the test that sees the count.
static RECEIVED: AtomicU64 = AtomicU64::new(0);
/// The feeds of other threads publish ticks up to this
static ASKED: AtomicU64 = AtomicU64::new(0);
/// The tests run one after the other: they share the counters
static SERIAL: Mutex<()> = Mutex::new(());

/// Publishes ticks: from `publish()` on the engine's thread, or from its poller up to `ASKED` on another thread
struct FeedNode {
    ticks: Publisher<TickMsg, MainSymbol>,
    sent: Cell<u64>,
}

impl Node for FeedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.poll(Self::poll);
        Ok(Self { ticks: ctx.publisher::<_, MainSymbol>("Ticks", &[])?, sent: Cell::new(0) })
    }
}

impl FeedNode {
    fn publish(&self) {
        let seq = self.sent.get();
        self.sent.set(seq + 1);
        self.ticks.publish(SymbolIdOf::new(SymbolId(seq % 4)), &TickMsg { seq }).unwrap();
    }

    fn poll(&self) -> bool {
        let asked = self.sent.get() < ASKED.load(Ordering::Relaxed);
        if asked {
            self.publish();
        }
        asked
    }
}

/// Counts the ticks it gets
struct ReaderNode;

impl Node for ReaderNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe::<_, MainSymbol>("Ticks", |_: &Self, _, _: &TickMsg| {
            RECEIVED.fetch_add(1, Ordering::Release);
        })?;
        Ok(Self)
    }
}

/// Counts the ticks of its ring, which it reads in a poller
struct RingReaderNode {
    ring: NodeRing,
    started: RefCell<Option<RingStart>>,
}

impl Node for RingReaderNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.poll_input(Self::poll);
        let ring = ctx.ring(&parse_yaml("[Ticks]", "ring.yaml")?, 64, MsgSymbols::Any)?;
        Ok(Self { ring, started: RefCell::new(None) })
    }

    fn pre_start_receive(&self) -> NodeResult {
        *self.started.borrow_mut() = self.ring.take();
        Ok(())
    }
}

impl RingReaderNode {
    fn poll(&self) -> bool {
        let mut started = self.started.borrow_mut();
        let taken = started.as_mut().expect("started").reader.poll(64, |_| {});
        RECEIVED.fetch_add(taken as u64, Ordering::Release);
        taken != 0
    }
}

fn engine(nodes: &str) -> Engine {
    RECEIVED.store(0, Ordering::Relaxed);
    ASKED.store(0, Ordering::Relaxed);
    let mut registry = Registry::new();
    registry.add_message::<TickMsg>().unwrap();
    registry.add_node::<FeedNode>("Feed").unwrap();
    registry.add_node::<ReaderNode>("Reader").unwrap();
    registry.add_node::<RingReaderNode>("RingReader").unwrap();
    let config = format!("symbols: [{{ type: main, capacity: 8 }}]\n{nodes}");
    let mut engine = Engine::new(registry);
    engine.configure(&parse_yaml(&config, "wake.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    engine
}

/// Waits until `done`, 10 s at most
fn until(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(Instant::now() < deadline, "{what}");
        thread::sleep(Duration::from_millis(1));
    }
}

/// Publishes a tick from this thread each time `thread` sleeps, and waits until the thread got it
fn tick_when_asleep(engine: &Engine, thread: &str, ticks: u64) {
    let feed = engine.node::<FeedNode>("feed").expect("on the engine's thread");
    for seq in 0..ticks {
        until("the thread sleeps", || engine.sleeps(thread).unwrap().asleep);
        feed.publish();
        until("the tick wakes the thread", || RECEIVED.load(Ordering::Acquire) == seq + 1);
    }
}

/// The thread sleeps without a timeout: only the publisher wakes it
fn wake(engine: &mut Engine, thread: &str) {
    tick_when_asleep(engine, thread, 3);
    // Each tick woke it, unless the thread was in its last look for work: then the next sleep returns at once
    assert!(engine.sleeps(thread).unwrap().woken > 0);
    engine.stop().unwrap();
}

#[test]
fn a_message_wakes_the_reader_of_a_disruptor() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine = engine(
        "
threads: [{ name: reader, wait: sleep }]
nodes:
  - { type: Feed, name: feed }
  - { type: Reader, name: reader, thread: reader }
  - { type: Disruptor, name: bus, params: { capacity: 64, messages: [Ticks] } }
",
    );
    wake(&mut engine, "reader");
}

#[test]
fn a_message_wakes_the_reader_of_a_conflated_disruptor() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine = engine(
        "
nodes:
  - { type: Feed, name: feed }
  - { type: Reader, name: reader, thread: reader }
  - { type: ConflatedDisruptor, name: bus, params: { symbols: main, messages: [Ticks] } }
",
    );
    wake(&mut engine, "reader");
}

/// A thread whose node polls sleeps 50 µs at a time, which a message cuts short
#[test]
fn a_message_wakes_the_reader_of_the_ring_of_a_node() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine = engine(
        "
nodes:
  - { type: Feed, name: feed }
  - { type: RingReader, name: reader, thread: reader }
",
    );
    tick_when_asleep(&engine, "reader", 5);
    // Each tick came while the thread slept 50 µs at a time: almost all, if not all, woke it
    assert!(engine.sleeps("reader").unwrap().woken > 0);
    engine.stop().unwrap();
}

/// `run()` sleeps 10 ms at a time, to look at its `stop`: a message from another thread cuts it short
#[test]
fn a_message_wakes_the_engines_thread_in_run() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine = engine(
        "
threads: [{ name: feed, wait: yield }]
nodes:
  - { type: Feed, name: feed, thread: feed }
  - { type: Reader, name: reader }
  - { type: Disruptor, name: bus, params: { capacity: 64, messages: [Ticks] } }
",
    );
    let asking = thread::spawn(|| {
        for asked in 1..=3 {
            thread::sleep(Duration::from_millis(50)); // the engine's thread sleeps meanwhile
            ASKED.store(asked, Ordering::Relaxed);
        }
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    engine.run(|| RECEIVED.load(Ordering::Relaxed) == 3 || Instant::now() > deadline).unwrap();
    asking.join().unwrap();
    assert_eq!(RECEIVED.load(Ordering::Relaxed), 3);
    let sleeps = engine.sleeps("engine").unwrap();
    assert!(sleeps.slept > 0 && sleeps.woken > 0, "{sleeps:?}");
    engine.stop().unwrap();
}

/// Nothing wakes a thread for its pollers: it sleeps 50 µs at a time
#[test]
fn a_thread_whose_nodes_poll_wakes_by_itself() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine = engine(
        "
nodes:
  - { type: Feed, name: feed, thread: feed }
  - { type: Reader, name: reader, thread: reader }
  - { type: Disruptor, name: bus, params: { capacity: 64, messages: [Ticks] } }
",
    );
    for asked in 1..=3 {
        until("the feed sleeps", || engine.sleeps("feed").unwrap().asleep);
        ASKED.store(asked, Ordering::Relaxed);
        until("the feed publishes", || RECEIVED.load(Ordering::Acquire) == asked);
    }
    engine.stop().unwrap();
}

/// `run()` sleeps 10 ms at most, to call `stop`
#[test]
fn run_calls_stop_while_it_sleeps() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine = engine(
        "
nodes:
  - { type: Feed, name: feed, thread: feed }
  - { type: Reader, name: reader }
  - { type: Disruptor, name: bus, params: { capacity: 64, messages: [Ticks] } }
",
    );
    let end = Instant::now() + Duration::from_millis(50);
    engine.run(|| Instant::now() > end).unwrap();
    assert!(engine.sleeps("engine").unwrap().slept > 0);
    engine.stop().unwrap();
}

/// Only `sleep` sleeps
#[test]
fn threads_that_spin_or_yield_never_sleep() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine = engine(
        "
threads: [{ name: spin, wait: spin }, { name: yield, wait: yield }]
nodes:
  - { type: Feed, name: feed }
  - { type: Reader, name: spinning, thread: spin }
  - { type: Reader, name: yielding, thread: yield }
  - { type: Disruptor, name: bus, params: { capacity: 64, messages: [Ticks] } }
",
    );
    let feed = engine.node::<FeedNode>("feed").expect("on the engine's thread");
    thread::sleep(Duration::from_millis(20)); // a thread that sleeps does it after about 1 ms
    feed.publish();
    until("both get the tick", || RECEIVED.load(Ordering::Relaxed) == 2);
    for thread in ["spin", "yield"] {
        assert_eq!(engine.sleeps(thread).unwrap(), Default::default(), "{thread}");
    }
    assert_eq!(engine.sleeps("other"), None);
    engine.stop().unwrap();
}
