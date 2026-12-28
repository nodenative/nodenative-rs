//! The stage `send` of the publishers, as they measure it with `latency`: from the publish of a message, on the thread
//! of the feed, to the end of its write into the socket, on the publisher's thread. A feed publishes a message every
//! 10 µs; a thread of the bench reads the socket. Buckets of 1 ns.
//!
//! ```text
//! cargo bench -p nodenative-net --bench send
//! CASE=udp cargo bench -p nodenative-net --bench send
//! ```
//!
//! Cases: `udp` (a UdpPublisher), `udp-recovery` (the same with `recovery`: it keeps the latest message of each name
//! and symbol), `tcp` (a TcpPublisher and one subscriber), `tcp-conflate` (the same with `conflate: true`: it keeps the
//! latest values too). Prints the median, the 99th percentile and the mean, in ns, and the measures above the 65 µs of
//! the buckets.
//!
//! Then the throughput: `tcp-burst` and `tcp-burst-conflate`, the same TcpPublishers without `latency`, and a feed
//! that publishes 5 million messages of 1000 symbols as fast as the ring takes them. Prints the ns per message, from
//! the start of the feed to the last message taken from the ring. With `conflate`, `conflateAfter` is 32 MiB: the
//! subscriber keeps up, and gets every message. `tcp-burst-symbols`: the symbols are in a table, `S0` to `S999`, and
//! the publisher sends them (`symbols: main`).

use std::cell::{Cell, RefCell};
use std::io::Read;
use std::net::{TcpStream, UdpSocket};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use nodenative::config::parse_yaml;
use nodenative::latency::LatencyMsg;
use nodenative::net::{TcpPublisher, UdpPublisher, add_nodes};
use nodenative::{
    Engine, LatencyMonitor, MainSymbol, NoSymbol, Node, NodeContext, NodeResult, Publisher, Registry,
    SymbolId, SymbolIdOf, message,
};
use serde::Deserialize;

#[message("bench.Tick", version = 1)]
struct TickMsg {
    n: u64,
    value: u64,
}

/// Messages measured
const MESSAGES: u64 = 200_000;
const PERIOD: Duration = Duration::from_micros(10);
/// Messages of a burst
const BURST: u64 = 5_000_000;
/// Symbols of a burst
const SYMBOLS: u64 = 1000;

/// The feed may start: the socket is read
static GO: AtomicBool = AtomicBool::new(false);

/// Publishes MESSAGES messages, one every PERIOD, of symbol 0
struct FeedNode {
    sent: Cell<u64>,
    next: Cell<Instant>,
    ticks: Publisher<TickMsg, NoSymbol>,
}

impl Node for FeedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.poll(Self::poll);
        Ok(Self {
            sent: Cell::new(0),
            next: Cell::new(Instant::now()),
            ticks: ctx.publisher::<_, NoSymbol>("Ticks", &[])?,
        })
    }
}

/// Publishes BURST messages, of the symbols 0 to SYMBOLS - 1 in turn, as fast as the ring takes them
struct BurstNode {
    sent: Cell<u64>,
    symbol: Cell<u64>,
    ticks: Ticks,
}

/// The publisher of a burst, about the symbols of the table `main` or about none, as its params say
enum Ticks {
    Main(Publisher<TickMsg, MainSymbol>),
    None(Publisher<TickMsg, NoSymbol>),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BurstParams {
    /// Its symbols are `S0`... of the table `main`, IDs 0 to SYMBOLS - 1; else its messages name no symbol type
    table: bool,
}

impl Node for BurstNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let BurstParams { table } = ctx.params()?;
        let ticks = if table {
            let table = ctx.symbol_table::<MainSymbol>()?;
            for k in 0..SYMBOLS {
                assert_eq!(table.get_index(&MainSymbol::new(&format!("S{k}")).unwrap())?, SymbolId(k));
            }
            Ticks::Main(ctx.publisher::<_, MainSymbol>("Ticks", &[])?)
        } else {
            Ticks::None(ctx.publisher::<_, NoSymbol>("Ticks", &[])?)
        };
        ctx.poll(Self::poll);
        Ok(Self { sent: Cell::new(0), symbol: Cell::new(0), ticks })
    }
}

impl BurstNode {
    fn poll(&self) -> bool {
        let sent = self.sent.get();
        if !GO.load(Ordering::Acquire) || sent == BURST {
            return false;
        }
        let symbol = self.symbol.get();
        self.symbol.set(if symbol + 1 == SYMBOLS { 0 } else { symbol + 1 }); // no division
        self.sent.set(sent + 1);
        let tick = TickMsg { n: sent + 1, value: symbol };
        match &self.ticks {
            Ticks::Main(ticks) => ticks.publish(SymbolIdOf::new(SymbolId(symbol)), &tick),
            Ticks::None(ticks) => ticks.publish(SymbolId(symbol), &tick),
        }
        .unwrap();
        true
    }
}

impl FeedNode {
    fn poll(&self) -> bool {
        let sent = self.sent.get();
        if !GO.load(Ordering::Acquire) || sent == MESSAGES {
            return false;
        }
        let now = Instant::now();
        if now < self.next.get() {
            return false;
        }
        self.next.set(now + PERIOD);
        self.sent.set(sent + 1);
        self.ticks.publish(SymbolId(0), &TickMsg { n: sent + 1, value: 0 }).unwrap();
        true
    }
}

/// Keeps the latencies the monitor publishes
#[derive(Default)]
struct LatencySinkNode {
    got: RefCell<Vec<LatencyMsg>>,
}

impl Node for LatencySinkNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe::<_, NoSymbol>("Latency", |node: &Self, _, latency: &LatencyMsg| {
            node.got.borrow_mut().push(*latency)
        })?;
        Ok(Self::default())
    }
}

/// A feed and a publisher of the type `node`, with `params` and `latency`
fn engine(node: &str, params: &str) -> Engine {
    configured(&format!(
        "
latency: {{ interval: 1h, thread: stats }}
threads: [{{ name: feed, wait: spin }}, {{ name: out, wait: spin }}]
nodes:
  - {{ type: Feed, name: feed, thread: feed }}
  - {{ type: {node}, name: out, thread: out, params: {{ {params}, messages: [Ticks], \
         latency: {{ publish: true, bucketSize: 1ns, bucketCount: 65536 }} }} }}
  - {{ type: LatencySink, name: sink, thread: stats }}
"
    ))
}

fn configured(config: &str) -> Engine {
    let mut registry = Registry::new();
    registry.add_message::<TickMsg>().unwrap();
    registry.add_node::<FeedNode>("Feed").unwrap().add_node::<BurstNode>("Burst").unwrap();
    registry.add_node::<LatencySinkNode>("LatencySink").unwrap();
    add_nodes(&mut registry).unwrap();
    let mut engine = Engine::new(registry);
    engine.configure(&parse_yaml(config, "send.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    engine
}

/// Waits for the messages, then the stage `send` of the publisher
fn measured(engine: &mut Engine, sent: fn(&mut Engine) -> u64) -> LatencyMsg {
    GO.store(true, Ordering::Release);
    let deadline = Instant::now() + Duration::from_secs(60);
    while sent(engine) != MESSAGES {
        assert!(Instant::now() < deadline, "waited 60 s: {} sent", sent(engine));
        std::thread::sleep(Duration::from_millis(10));
    }
    GO.store(false, Ordering::Release);
    engine.with_node("latency", |monitor: &LatencyMonitor| monitor.collect()).unwrap();
    let got = engine.with_node("sink", |sink: &LatencySinkNode| sink.got.take()).unwrap();
    let [latency] = got[..] else { panic!("{} latencies", got.len()) };
    assert_eq!((latency.count, latency.lower_outliers), (MESSAGES, 0));
    latency
}

fn udp() -> LatencyMsg {
    udp_with("")
}

fn udp_recovery() -> LatencyMsg {
    udp_with(", recovery: '127.0.0.1:0'")
}

/// A UdpPublisher to a socket that a thread reads, with these params
fn udp_with(params: &str) -> LatencyMsg {
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.set_read_timeout(Some(Duration::from_millis(100))).unwrap();
    let port = socket.local_addr().unwrap().port();
    let done = Arc::new(AtomicBool::new(false));
    let reader = std::thread::spawn({
        let done = done.clone();
        move || {
            let mut buffer = [0u8; 2048];
            while !done.load(Ordering::Acquire) {
                let _ = socket.recv(&mut buffer);
            }
        }
    });
    let mut engine = engine("UdpPublisher", &format!("address: '127.0.0.1:{port}'{params}"));
    let latency =
        measured(&mut engine, |engine| engine.with_node("out", |node: &UdpPublisher| node.sent()).unwrap());
    engine.stop().unwrap();
    done.store(true, Ordering::Release);
    reader.join().unwrap();
    latency
}

fn tcp() -> LatencyMsg {
    tcp_with("listen: '127.0.0.1:0'")
}

fn tcp_conflate() -> LatencyMsg {
    tcp_with(CONFLATE)
}

/// Conflates when 32 MiB wait: never, the subscriber keeps up
const CONFLATE: &str = "listen: '127.0.0.1:0', conflate: true, conflateAfter: 33554432";

fn tcp_with(params: &str) -> LatencyMsg {
    let mut engine = engine("TcpPublisher", params);
    let reader = subscribed(&mut engine);
    let latency =
        measured(&mut engine, |engine| engine.with_node("out", |node: &TcpPublisher| node.sent()).unwrap());
    finish(engine, reader);
    latency
}

/// A subscriber that reads all, on a thread of its own, once the publisher accepted it
fn subscribed(engine: &mut Engine) -> std::thread::JoinHandle<()> {
    let port = engine.with_node("out", |node: &TcpPublisher| node.port()).unwrap();
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    let reader = std::thread::spawn(move || {
        let mut buffer = [0u8; 65536];
        while stream.read(&mut buffer).is_ok_and(|size| size != 0) {}
    });
    let deadline = Instant::now() + Duration::from_secs(20);
    while engine.with_node("out", |node: &TcpPublisher| node.clients()).unwrap() != 1 {
        assert!(Instant::now() < deadline, "waited 20 s for the subscriber");
        std::thread::sleep(Duration::from_millis(1));
    }
    reader
}

fn finish(mut engine: Engine, reader: std::thread::JoinHandle<()>) {
    engine.stop().unwrap(); // closes the connection: the reader ends
    reader.join().unwrap();
}

fn tcp_burst() -> f64 {
    burst("listen: '127.0.0.1:0'", false)
}

fn tcp_burst_conflate() -> f64 {
    burst(CONFLATE, false)
}

fn tcp_burst_symbols() -> f64 {
    burst("listen: '127.0.0.1:0', symbols: main", true)
}

/// ns per message of a burst
fn burst(params: &str, table: bool) -> f64 {
    let symbols = if table { "symbols: [{ type: main, capacity: 1024 }]" } else { "" };
    let mut engine = configured(&format!(
        "
{symbols}
threads: [{{ name: feed, wait: spin }}, {{ name: out, wait: spin }}]
nodes:
  - {{ type: Burst, name: feed, thread: feed, params: {{ table: {table} }} }}
  - {{ type: TcpPublisher, name: out, thread: out, params: {{ {params}, messages: [Ticks] }} }}
"
    ));
    let reader = subscribed(&mut engine);
    let sent = |engine: &mut Engine| engine.with_node("out", |node: &TcpPublisher| node.sent()).unwrap();
    let start = Instant::now();
    GO.store(true, Ordering::Release);
    let deadline = start + Duration::from_secs(60);
    while sent(&mut engine) != BURST {
        assert!(Instant::now() < deadline, "waited 60 s: {} sent", sent(&mut engine));
        std::thread::sleep(Duration::from_micros(100));
    }
    let elapsed = start.elapsed();
    GO.store(false, Ordering::Release);
    let clients = engine.with_node("out", |node: &TcpPublisher| node.clients()).unwrap();
    assert_eq!(clients, 1, "the subscriber kept up");
    finish(engine, reader);
    elapsed.as_nanos() as f64 / BURST as f64
}

/// A case: its name, and what it measures
type Case<T> = (&'static str, fn() -> T);

fn main() {
    let case = std::env::var("CASE").ok();
    let chosen = |name: &str| case.as_deref().is_none_or(|case| case == name);
    let latencies: [Case<LatencyMsg>; 4] =
        [("udp", udp), ("udp-recovery", udp_recovery), ("tcp", tcp), ("tcp-conflate", tcp_conflate)];
    if latencies.iter().any(|(name, _)| chosen(name)) {
        println!("case\tmedian\tp99\tmean\tabove 65 µs");
    }
    for (name, run) in latencies {
        if chosen(name) {
            let latency = run();
            println!(
                "{name}: {MESSAGES} messages, one every 10 µs\t{}\t{}\t{}\t{}",
                latency.p50, latency.p99, latency.mean, latency.upper_outliers
            );
        }
    }
    let bursts: [Case<f64>; 3] = [
        ("tcp-burst", tcp_burst),
        ("tcp-burst-conflate", tcp_burst_conflate),
        ("tcp-burst-symbols", tcp_burst_symbols),
    ];
    if bursts.iter().any(|(name, _)| chosen(name)) {
        println!("case\tns per message");
    }
    for (name, run) in bursts {
        if chosen(name) {
            println!("{name}: {BURST} messages of {SYMBOLS} symbols\t{:.2}", run());
        }
    }
}
