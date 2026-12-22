//! The stage `send` of the publishers, as they measure it with `latency`: from the publish of a message, on the thread
//! of the feed, to the end of its write into the socket, on the publisher's thread. A feed publishes a message every
//! 10 µs; a thread of the bench reads the socket. Buckets of 1 ns.
//!
//! ```text
//! cargo bench -p nodenative-net --bench send
//! CASE=udp cargo bench -p nodenative-net --bench send
//! ```
//!
//! Cases: `udp` (a UdpPublisher), `tcp` (a TcpPublisher and one subscriber). Prints the median, the 99th percentile
//! and the mean, in ns, and the measures above the 65 µs of the buckets.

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
    Engine, LatencyMonitor, Node, NodeContext, NodeResult, Publisher, Registry, SymbolId, message,
};

#[message("bench.Tick", version = 1)]
struct TickMsg {
    n: u64,
    value: u64,
}

/// Messages measured
const MESSAGES: u64 = 200_000;
const PERIOD: Duration = Duration::from_micros(10);

/// The feed may start: the socket is read
static GO: AtomicBool = AtomicBool::new(false);

/// Publishes MESSAGES messages, one every PERIOD
struct FeedNode {
    sent: Cell<u64>,
    next: Cell<Instant>,
    ticks: Publisher<TickMsg>,
}

impl Node for FeedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.poll(Self::poll);
        Ok(Self { sent: Cell::new(0), next: Cell::new(Instant::now()), ticks: ctx.publisher("Ticks", &[])? })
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
        ctx.subscribe("Latency", |node: &Self, _, latency: &LatencyMsg| {
            node.got.borrow_mut().push(*latency)
        })?;
        Ok(Self::default())
    }
}

/// A feed and a publisher of the type `node`, with `address` in its params
fn engine(node: &str, address: &str) -> Engine {
    let mut registry = Registry::new();
    registry.add_message::<TickMsg>().unwrap();
    registry.add_node::<FeedNode>("Feed").unwrap().add_node::<LatencySinkNode>("LatencySink").unwrap();
    add_nodes(&mut registry).unwrap();
    let config = format!(
        "
latency: {{ interval: 1h, thread: stats }}
threads: [{{ name: feed, wait: spin }}, {{ name: out, wait: spin }}]
nodes:
  - {{ type: Feed, name: feed, thread: feed }}
  - {{ type: {node}, name: out, thread: out, params: {{ {address}, messages: [Ticks], \
         latency: {{ publish: true, bucketSize: 1ns, bucketCount: 65536 }} }} }}
  - {{ type: LatencySink, name: sink, thread: stats }}
"
    );
    let mut engine = Engine::new(registry);
    engine.configure(&parse_yaml(&config, "send.yaml").unwrap()).unwrap();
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
    let mut engine = engine("UdpPublisher", &format!("address: '127.0.0.1:{port}'"));
    let latency =
        measured(&mut engine, |engine| engine.with_node("out", |node: &UdpPublisher| node.sent()).unwrap());
    engine.stop().unwrap();
    done.store(true, Ordering::Release);
    reader.join().unwrap();
    latency
}

fn tcp() -> LatencyMsg {
    let mut engine = engine("TcpPublisher", "listen: '127.0.0.1:0'");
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
    let latency =
        measured(&mut engine, |engine| engine.with_node("out", |node: &TcpPublisher| node.sent()).unwrap());
    engine.stop().unwrap(); // closes the connection: the reader ends
    reader.join().unwrap();
    latency
}

fn main() {
    let case = std::env::var("CASE").ok();
    println!("case\tmedian\tp99\tmean\tabove 65 µs");
    for (name, run) in [("udp", udp as fn() -> LatencyMsg), ("tcp", tcp)] {
        if case.as_deref().is_none_or(|case| case == name) {
            let latency = run();
            println!(
                "{name}: {MESSAGES} messages, one every 10 µs\t{}\t{}\t{}\t{}",
                latency.p50, latency.p99, latency.mean, latency.upper_outliers
            );
        }
    }
}
