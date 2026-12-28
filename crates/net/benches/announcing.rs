//! The latency of messages while a UdpPublisher announces many symbols: a feed publishes a message every 10 µs, for
//! one of SYMBOLS symbols in turn, through a UdpPublisher that announces them every 50 ms, to a UdpSubscriber in another
//! engine of the process. The time is from before the publish to the subscriber's handler, of the messages that follow
//! one message for each symbol, once the subscriber received it.
//!
//! ```text
//! cargo bench -p nodenative-net --bench announcing
//! CASE=quiet cargo bench -p nodenative-net --bench announcing
//! ```
//!
//! Cases: `announcing` (every 50 ms), `quiet` (the same without announcement: every hour). Prints the median, the
//! 99th and 99.9th percentiles and the slowest, in µs.

use std::cell::{Cell, RefCell};
use std::hint::spin_loop;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use nodenative::config::parse_yaml;
use nodenative::net::{UdpPublisher, UdpSubscriber, add_nodes};
use nodenative::{
    Engine, MainSymbol, Node, NodeContext, NodeResult, Publisher, Registry, SymbolId, SymbolIdOf, message,
};

#[message("bench.Tick", version = 1)]
struct TickMsg {
    n: u64,
    /// ns since EPOCH, before the publish
    sent: u64,
}

const SYMBOLS: u64 = 10_000;
/// Messages measured, after one for each symbol
const MESSAGES: u64 = 200_000;
const PERIOD: Duration = Duration::from_micros(10);

static EPOCH: OnceLock<Instant> = OnceLock::new();
/// The feed may start: the subscriber is there
static GO: AtomicBool = AtomicBool::new(false);
/// The last message received
static RECEIVED: AtomicU64 = AtomicU64::new(0);

fn now() -> u64 {
    EPOCH.get().expect("set first").elapsed().as_nanos() as u64
}

/// Adds SYMBOLS symbols to its table, then publishes a message for each, then MESSAGES more, one every PERIOD
struct FeedNode {
    symbols: Vec<SymbolId>,
    sent: Cell<u64>,
    next: Cell<u64>,
    ticks: Publisher<TickMsg, MainSymbol>,
}

impl Node for FeedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let table = ctx.symbol_table::<MainSymbol>()?;
        let symbols = (0..SYMBOLS)
            .map(|k| table.get_index(&MainSymbol::new(&format!("S{k}")).unwrap()))
            .collect::<Result<_, _>>()?;
        ctx.poll(Self::poll);
        Ok(Self {
            symbols,
            sent: Cell::new(0),
            next: Cell::new(0),
            ticks: ctx.publisher::<_, MainSymbol>("Ticks", &[])?,
        })
    }
}

impl FeedNode {
    fn poll(&self) -> bool {
        let sent = self.sent.get();
        if !GO.load(Ordering::Acquire) || sent == SYMBOLS + MESSAGES {
            return false;
        }
        let time = now();
        if sent >= SYMBOLS {
            // The measure starts once the subscriber has the symbols, and read their frames
            if time < self.next.get() || RECEIVED.load(Ordering::Acquire) < SYMBOLS {
                return false;
            }
            self.next.set(time + PERIOD.as_nanos() as u64);
        }
        let n = sent + 1;
        self.sent.set(n);
        let symbol = self.symbols[(sent % SYMBOLS) as usize];
        self.ticks.publish(SymbolIdOf::new(symbol), &TickMsg { n, sent: time }).unwrap();
        true
    }
}

/// Keeps the latency of each measured message
#[derive(Default)]
struct RecorderNode {
    latencies: RefCell<Vec<u64>>,
}

impl Node for RecorderNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe::<_, MainSymbol>("Ticks", |node: &Self, _, tick: &TickMsg| {
            if tick.n > SYMBOLS {
                node.latencies.borrow_mut().push(now() - tick.sent);
            }
            RECEIVED.store(tick.n, Ordering::Release);
        })?;
        Ok(Self::default())
    }
}

fn engine(config: &str) -> Engine {
    let mut registry = Registry::new();
    registry.add_message::<TickMsg>().unwrap();
    registry.add_node::<FeedNode>("Feed").unwrap().add_node::<RecorderNode>("Recorder").unwrap();
    add_nodes(&mut registry).unwrap();
    let mut engine = Engine::new(registry);
    engine.configure(&parse_yaml(config, "announcing.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    engine
}

fn main() {
    EPOCH.get_or_init(Instant::now);
    let case = std::env::var("CASE").ok();
    println!("case\tmedian\tp99\tp99.9\tslowest");
    for (name, announce, what) in
        [("announcing", "50ms", "announced every 50 ms"), ("quiet", "1h", "not announced")]
    {
        if case.as_deref().is_none_or(|case| case == name) {
            let latencies = run(announce);
            let at = |per_mille: usize| latencies[latencies.len() * per_mille / 1000] as f64 / 1000.0;
            println!(
                "{MESSAGES} messages, {SYMBOLS} symbols {what}\t{:.1}\t{:.1}\t{:.1}\t{:.1}",
                at(500),
                at(990),
                at(999),
                *latencies.last().unwrap() as f64 / 1000.0
            );
        }
    }
}

/// The latencies of the messages, sorted, with an announcement every `announce`
fn run(announce: &str) -> Vec<u64> {
    GO.store(false, Ordering::Release);
    RECEIVED.store(0, Ordering::Release);
    let capacity = 2 * SYMBOLS;
    let mut receiver = engine(&format!(
        "
symbols: [{{ type: main, capacity: {capacity} }}]
threads: [{{ name: net, wait: spin }}]
nodes:
  - {{ type: UdpSubscriber, name: in, thread: net, params: {{ address: '127.0.0.1:0', receiveBuffer: 4194304, \
         messages: {{ Ticks: bench.Tick }}, symbols: main }} }}
  - {{ type: Recorder, name: recorder, thread: net }}
"
    ));
    let port = receiver.with_node("in", |node: &UdpSubscriber| node.port()).unwrap();
    let mut sender = engine(&format!(
        "
symbols: [{{ type: main, capacity: {capacity} }}]
threads: [{{ name: feed, wait: spin }}, {{ name: out, wait: spin }}]
nodes:
  - {{ type: Feed, name: feed, thread: feed }}
  - {{ type: UdpPublisher, name: out, thread: out, params: {{ address: '127.0.0.1:{port}', messages: [Ticks], \
         symbols: main, announce: {announce}, capacity: 65536 }} }}
"
    ));
    GO.store(true, Ordering::Release);
    let deadline = Instant::now() + Duration::from_secs(60);
    while RECEIVED.load(Ordering::Acquire) != SYMBOLS + MESSAGES {
        assert!(Instant::now() < deadline, "waited 60 s: {} received", RECEIVED.load(Ordering::Acquire));
        spin_loop();
    }
    let lost = sender.with_node("out", |node: &UdpPublisher| node.lost_datagrams()).unwrap();
    let counts = receiver
        .with_node("in", |node: &UdpSubscriber| {
            (node.received(), node.dropped(), node.gaps(), node.invalid_datagrams())
        })
        .unwrap();
    assert_eq!(
        (lost, counts),
        (0, (SYMBOLS + MESSAGES, 0, 0, 0)),
        "lost datagrams; received, dropped, gaps, invalid"
    );
    let mut latencies = receiver.with_node("recorder", |node: &RecorderNode| node.latencies.take()).unwrap();
    sender.stop().unwrap();
    receiver.stop().unwrap();
    latencies.sort_unstable();
    latencies
}
