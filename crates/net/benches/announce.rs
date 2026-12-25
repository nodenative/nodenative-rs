//! What an announcement of a UdpPublisher costs a UdpSubscriber that knows its symbols already: SYMBOLS Symbol frames,
//! in datagrams of 1400 bytes as the publisher sends them (its default `maxDatagram`), then a message.
//!
//! A gate node holds the subscriber's thread while the datagrams go into its socket. The time is from the opening of
//! the gate to the publish of the message after them: the reads of the socket and the frames, on that thread alone.
//!
//! ```text
//! cargo bench -p nodenative-net --bench announce
//! ```
//!
//! Prints the fastest announcement, the median and the 99th percentile, in µs, and the median per symbol in ns.

use std::hint::spin_loop;
use std::net::UdpSocket;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use nodenative::config::parse_yaml;
use nodenative::net::{UdpSubscriber, add_nodes, wire};
use nodenative::{Engine, MainSymbol, Node, NodeContext, NodeResult, Record, Registry, message};

#[message("bench.Ping", version = 1)]
struct PingMsg {
    n: u64,
}

const SYMBOLS: u64 = 10_000;
const SAMPLES: u64 = 200;
const MAX_DATAGRAM: usize = 1400;

/// The gate holds the thread while it is set
static GATE: AtomicBool = AtomicBool::new(false);
/// The thread is held
static HELD: AtomicBool = AtomicBool::new(false);
/// The last message published, and when, in ns since EPOCH
static DONE: AtomicU64 = AtomicU64::new(0);
static DONE_AT: AtomicU64 = AtomicU64::new(0);
static EPOCH: OnceLock<Instant> = OnceLock::new();

fn now() -> u64 {
    EPOCH.get().expect("set first").elapsed().as_nanos() as u64
}

/// Holds its thread while GATE is set
struct GateNode;

impl Node for GateNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.poll(|_: &Self| {
            if !GATE.load(Ordering::Acquire) {
                return false;
            }
            HELD.store(true, Ordering::Release);
            while GATE.load(Ordering::Acquire) {
                spin_loop();
            }
            HELD.store(false, Ordering::Release);
            false
        });
        Ok(Self)
    }
}

/// Takes the time of each message
struct RecorderNode;

impl Node for RecorderNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe::<_, MainSymbol>("Ping", |_: &Self, _, ping: &PingMsg| {
            DONE_AT.store(now(), Ordering::Relaxed);
            DONE.store(ping.n, Ordering::Release);
        })?;
        Ok(Self)
    }
}

/// The datagrams of an announcement of SYMBOLS symbols, the Hello and the Name first, then message `n`
fn announcement(n: u64) -> Vec<Vec<u8>> {
    let mut frames = Vec::new();
    let mut datagrams = Vec::new();
    wire::append_hello(&mut frames, 7, "bench", 0, None);
    wire::append_name(&mut frames, 0, "Ping", PingMsg::INFO);
    for index in 0..SYMBOLS {
        let mut symbol = Vec::new();
        let record = MainSymbol::new(&format!("S{index}")).unwrap();
        wire::append_symbol(&mut symbol, index, MainSymbol::INFO, bytemuck::bytes_of(&record), 0);
        if frames.len() + symbol.len() > MAX_DATAGRAM {
            datagrams.push(std::mem::take(&mut frames));
        }
        frames.extend_from_slice(&symbol);
    }
    datagrams.push(frames);
    let mut message = Vec::new();
    wire::append_message(&mut message, n, 0, wire::NO_SYMBOL, bytemuck::bytes_of(&PingMsg { n }), 0);
    datagrams.push(message);
    datagrams
}

fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "waited 20 s for {what}");
        spin_loop();
    }
}

fn main() {
    EPOCH.get_or_init(Instant::now);
    let mut registry = Registry::new();
    registry.add_message::<PingMsg>().unwrap();
    registry.add_node::<GateNode>("Gate").unwrap().add_node::<RecorderNode>("Recorder").unwrap();
    add_nodes(&mut registry).unwrap();
    let mut engine = Engine::new(registry);
    let config = format!(
        "
symbols: [{{ type: main, capacity: {} }}]
threads: [{{ name: net, wait: spin }}]
nodes:
  - {{ type: Gate, name: gate, thread: net }}
  - {{ type: UdpSubscriber, name: in, thread: net, params: {{ address: '127.0.0.1:0', receiveBuffer: 4194304, \
         messages: {{ Ping: bench.Ping }}, symbols: main }} }}
  - {{ type: Recorder, name: recorder, thread: net }}
",
        2 * SYMBOLS
    );
    engine.configure(&parse_yaml(&config, "announce.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    let port = engine.with_node("in", |node: &UdpSubscriber| node.port()).unwrap();
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.connect(("127.0.0.1", port)).unwrap();

    // The first announcement: the symbols go into the table
    for datagram in announcement(1) {
        socket.send(&datagram).unwrap();
    }
    wait_for("the first announcement", || DONE.load(Ordering::Acquire) == 1);
    let mut times = Vec::new();
    for n in 2..=SAMPLES + 1 {
        let datagrams = announcement(n);
        GATE.store(true, Ordering::Release);
        wait_for("the gate", || HELD.load(Ordering::Acquire));
        for datagram in &datagrams {
            socket.send(datagram).unwrap();
        }
        let start = now();
        GATE.store(false, Ordering::Release);
        wait_for("the announcement", || DONE.load(Ordering::Acquire) == n);
        times.push(DONE_AT.load(Ordering::Relaxed) - start);
    }
    let counts = engine
        .with_node("in", |node: &UdpSubscriber| {
            (node.received(), node.dropped(), node.gaps(), node.invalid_datagrams())
        })
        .unwrap();
    assert_eq!(counts, (SAMPLES + 1, 0, 0, 0), "received, dropped, gaps, invalid datagrams");
    engine.stop().unwrap();
    times.sort_unstable();
    let us = |ns: u64| ns as f64 / 1000.0;
    let median = times[times.len() / 2];
    println!("case\tfastest\tmedian\tp99\tns per symbol");
    println!(
        "an announcement of {SYMBOLS} known symbols\t{:.1}\t{:.1}\t{:.1}\t{:.1}",
        us(times[0]),
        us(median),
        us(times[times.len() * 99 / 100]),
        median as f64 / SYMBOLS as f64
    );
}
