//! The round trip of a message through a relay over TCP, in microseconds: a Rust engine sends it (a node, then a
//! TcpPublisher), a relay receives it and sends it back (a TcpSubscriber, then a TcpPublisher), and another Rust engine
//! receives it (a TcpSubscriber, then a node), which lets the first send the next one. One message is on the way at a
//! time. The relay is a Rust engine, or the C++ sample engine with the same config when `NODENATIVE_CPP_ENGINE` names
//! it: they run in turns. Every thread spins (`wait: spin`, `io: busy`).
//!
//! ```text
//! NODENATIVE_CPP_ENGINE=$PWD/../nodenative/out/cmake/engine_sample cargo bench -p nodenative-net --bench relay
//! ```
//!
//! Prints, for each relay and round: the fastest round trip, the median and the 99th percentile.

use std::cell::Cell;
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use nodenative::config::parse_yaml;
use nodenative::net::{TcpPublisher, TcpSubscriber, add_nodes};
use nodenative::{Engine, Node, NodeContext, NodeResult, Publisher, Registry, SymbolId, message};

/// `StatusMsg` of the C++ samples/engine/nodes.cpp, which its engine knows: `up` is the number of the round trip
#[message("sample.Status", version = 1)]
struct StatusMsg {
    up: u32,
    _pad0: u32,
}

const WARMUP: u32 = 2000;
const TRIPS: u32 = 20_000;
const ROUNDS: usize = 5;

/// What the sender and the receiver share, across their engines
struct Shared {
    epoch: Instant,
    /// The sender may start: the relay and the receiver are connected
    go: AtomicBool,
    /// The number of the last message that came back
    back: AtomicU32,
    /// When the last one left, in ns since `epoch`
    sent_at: AtomicU64,
    /// Round trips in ns, by number, written by the receiver
    trips: Vec<AtomicU64>,
}

static SHARED: std::sync::OnceLock<Arc<Shared>> = std::sync::OnceLock::new();

fn shared() -> &'static Shared {
    SHARED.get().expect("set before the engines")
}

/// Sends message n + 1 when message n came back, until WARMUP + TRIPS
struct SenderNode {
    sent: Cell<u32>,
    publisher: Publisher<StatusMsg>,
}

impl Node for SenderNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.poll(Self::poll);
        Ok(Self { sent: Cell::new(0), publisher: ctx.publisher("Ping", &[])? })
    }
}

impl SenderNode {
    fn poll(&self) -> bool {
        let shared = shared();
        let sent = self.sent.get();
        if !shared.go.load(Ordering::Acquire)
            || sent == WARMUP + TRIPS
            || shared.back.load(Ordering::Acquire) != sent
        {
            return false;
        }
        let up = sent + 1;
        self.sent.set(up);
        shared.sent_at.store(shared.epoch.elapsed().as_nanos() as u64, Ordering::Relaxed);
        self.publisher.publish(SymbolId(0), &StatusMsg { up, _pad0: 0 }).unwrap();
        true
    }
}

/// Takes the time of each message that comes back
struct ReceiverNode;

impl Node for ReceiverNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe("Ping", |_: &Self, _, status: &StatusMsg| {
            let shared = shared();
            let now = shared.epoch.elapsed().as_nanos() as u64;
            let trip = now - shared.sent_at.load(Ordering::Relaxed);
            shared.trips[status.up as usize - 1].store(trip, Ordering::Relaxed);
            shared.back.store(status.up, Ordering::Release);
        })?;
        Ok(Self)
    }
}

fn engine(config: &str) -> Engine {
    let mut registry = Registry::new();
    registry.add_message::<StatusMsg>().unwrap();
    registry.add_node::<SenderNode>("Sender").unwrap().add_node::<ReceiverNode>("Receiver").unwrap();
    add_nodes(&mut registry).unwrap();
    let mut engine = Engine::new(registry);
    engine.configure(&parse_yaml(config, "relay.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    engine
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

/// The config of a relay, for both languages: Ping from `from`, to subscribers on `listen`
fn relay_config(from: u16, listen: u16, rust: bool) -> String {
    let threads = if rust {
        "[{ name: net, wait: spin }, { name: out, wait: spin }]"
    } else {
        "[{ name: net, io: busy }, { name: out, io: busy }]"
    };
    format!(
        "
threads: {threads}
nodes:
  - {{ name: in, type: TcpSubscriber, thread: net, params: {{ connect: '127.0.0.1:{from}', reconnect: 10ms, \
         messages: {{ Ping: sample.Status }} }} }}
  - {{ name: out, type: TcpPublisher, thread: out, params: {{ listen: '127.0.0.1:{listen}', messages: [Ping] }} }}
"
    )
}

/// A relay: a Rust engine, or the C++ one, stopped when dropped
enum Relay {
    /// Runs until dropped
    Rust {
        _engine: Box<Engine>,
    },
    Cpp(Child, PathBuf),
}

impl Drop for Relay {
    fn drop(&mut self) {
        if let Relay::Cpp(child, config) = self {
            let _ = child.kill();
            let _ = child.wait();
            let _ = std::fs::remove_file(config);
        }
    }
}

fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "waited 20 s for {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// One round: WARMUP + TRIPS round trips through a new relay. Returns the trips after the warmup, sorted, in ns.
fn round(cpp: Option<&str>) -> Vec<u64> {
    let shared = shared();
    shared.back.store(0, Ordering::Release);
    shared.go.store(false, Ordering::Release);
    let mut sender = engine(
        "
threads: [{ name: ping, wait: spin }, { name: out, wait: spin }]
nodes:
  - { type: Sender, name: sender, thread: ping }
  - { type: TcpPublisher, name: out, thread: out, params: { listen: '127.0.0.1:0', messages: [Ping] } }
",
    );
    let from = sender.with_node("out", |node: &TcpPublisher| node.port()).unwrap();
    let listen = free_port();
    let config = relay_config(from, listen, cpp.is_none());
    let _relay = match cpp {
        None => Relay::Rust { _engine: Box::new(engine(&config)) },
        Some(program) => {
            let file = std::env::temp_dir().join(format!("nodenative-relay-{}.yaml", std::process::id()));
            std::fs::write(&file, config).unwrap();
            let child = Command::new(program)
                .args(["-c", file.to_str().unwrap(), "-i", "relay"])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            Relay::Cpp(child, file)
        }
    };
    let mut receiver = engine(&format!(
        "
threads: [{{ name: back, wait: spin }}]
nodes:
  - {{ type: TcpSubscriber, name: in, thread: back, params: {{ connect: '127.0.0.1:{listen}', reconnect: 10ms, \
         messages: {{ Ping: sample.Status }} }} }}
  - {{ type: Receiver, name: receiver, thread: back }}
"
    ));
    wait_for("the relay", || sender.with_node("out", |node: &TcpPublisher| node.clients()).unwrap() == 1);
    wait_for("the receiver", || receiver.with_node("in", |node: &TcpSubscriber| node.connected()).unwrap());
    // The sender starts when the receiver is there: the first message waits for nobody
    shared.go.store(true, Ordering::Release);
    wait_for("the round trips", || shared.back.load(Ordering::Acquire) == WARMUP + TRIPS);
    receiver.stop().unwrap();
    sender.stop().unwrap();
    let mut trips: Vec<u64> =
        shared.trips[WARMUP as usize..].iter().map(|trip| trip.load(Ordering::Relaxed)).collect();
    trips.sort_unstable();
    trips
}

fn main() {
    let cpp = std::env::var("NODENATIVE_CPP_ENGINE").ok();
    let trips = (0..WARMUP + TRIPS).map(|_| AtomicU64::new(0)).collect();
    let shared = Shared {
        epoch: Instant::now(),
        go: AtomicBool::new(false),
        back: AtomicU32::new(0),
        sent_at: AtomicU64::new(0),
        trips,
    };
    let _ = SHARED.set(Arc::new(shared));
    let relays: Vec<(&str, Option<&str>)> = match &cpp {
        Some(program) => vec![("rust", None), ("cpp", Some(program.as_str()))],
        None => vec![("rust", None)],
    };
    println!("relay\tround\tfastest\tmedian\tp99");
    for round_number in 1..=ROUNDS {
        for &(name, program) in &relays {
            let trips = round(program);
            let us = |ns: u64| ns as f64 / 1000.0;
            println!(
                "{name}\t{round_number}\t{:.1}\t{:.1}\t{:.1}",
                us(trips[0]),
                us(trips[trips.len() / 2]),
                us(trips[trips.len() * 99 / 100])
            );
        }
    }
}
