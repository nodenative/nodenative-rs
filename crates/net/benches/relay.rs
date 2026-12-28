//! The round trip of a message through a relay over TCP, UDP or QUIC, in microseconds: a Rust engine sends it (a node,
//! then a TcpPublisher), a relay receives it and sends it back (a TcpSubscriber, then a TcpPublisher), and another Rust
//! engine receives it (a TcpSubscriber, then a node), which lets the first send the next one. One message is on the way
//! at a time. The relay is a Rust engine, or the C++ sample engine with the same config when `NODENATIVE_CPP_ENGINE`
//! names it: they run in turns. Every thread spins (`wait: spin`, `io: busy`), but in the case `sleep`.
//!
//! The cases: `plain`, symbol IDs as they are; `symbols`, every node with `symbols: main`: each subscriber finds the
//! symbol of the message in its own table; `tls`, every connection with TLS (a server certificate, checked by the
//! subscriber); `udp`, a UdpPublisher and a UdpSubscriber instead, each to the next; `quic`, the same with QUIC, each
//! subscriber connected to the publisher before it; `sleep`, as `plain`, but every thread sleeps when it has nothing
//! to do (`wait: sleep, interval: 1ms`, `io: libuv`), and the sender waits 3 ms after a message came back: the
//! sockets wake the threads; `sleep-udp` and `sleep-quic`, the same over UDP and QUIC. `CASE=symbols` runs one.
//!
//! ```text
//! NODENATIVE_CPP_ENGINE=$PWD/../nodenative/out/cmake/engine_sample cargo bench -p nodenative-net --bench relay
//! ```
//!
//! Prints, for each relay, case and round: the fastest round trip, the median and the 99th percentile.

use std::cell::Cell;
use std::net::{TcpListener, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use nodenative::config::parse_yaml;
use nodenative::net::{TcpPublisher, TcpSubscriber, UdpPublisher, UdpSubscriber, add_nodes};
use nodenative::{
    Engine, MainSymbol, NoSymbol, Node, NodeContext, NodeResult, Publisher, Registry, SymbolId, SymbolIdOf,
    message,
};
use serde::Deserialize;

/// `StatusMsg` of the C++ samples/engine/nodes.cpp, which its engine knows: `up` is the number of the round trip
#[message("sample.Status", version = 1)]
struct StatusMsg {
    up: u32,
    _pad0: u32,
}

const WARMUP: u32 = 2000;
const TRIPS: u32 = 20_000;
const ROUNDS: usize = 5;
/// The case `sleep`: a message 3 ms after the last came back, fewer of them
const PAUSE: Duration = Duration::from_millis(3);
const SLEEP_WARMUP: u32 = 100;
const SLEEP_TRIPS: u32 = 1000;

/// What the sender and the receiver share, across their engines
struct Shared {
    epoch: Instant,
    /// The sender may start: the relay and the receiver are connected
    go: AtomicBool,
    /// The number of the last message that came back
    back: AtomicU32,
    /// When the last one left, and when the last one came back, in ns since `epoch`
    sent_at: AtomicU64,
    back_at: AtomicU64,
    /// The sender waits this long after a message came back, in ns
    pause: AtomicU64,
    /// The warmup and the round trips of this round
    total: AtomicU32,
    /// Round trips in ns, by number, written by the receiver
    trips: Vec<AtomicU64>,
}

static SHARED: std::sync::OnceLock<Arc<Shared>> = std::sync::OnceLock::new();

fn shared() -> &'static Shared {
    SHARED.get().expect("set before the engines")
}

/// The params of the sender and of the receiver
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    /// The symbol of the messages is in the table `main`; else the messages name no symbol type
    symbols: bool,
}

/// Sends message n + 1 when message n came back, and the pause passed, until the total of the round
struct SenderNode {
    sent: Cell<u32>,
    pings: Pings,
}

/// The publisher of the pings: about a symbol of the table `main`, or about none, as the params say
enum Pings {
    Main(SymbolIdOf<MainSymbol>, Publisher<StatusMsg, MainSymbol>),
    None(Publisher<StatusMsg, NoSymbol>),
}

impl Node for SenderNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let Params { symbols } = ctx.params()?;
        let pings = match symbols {
            true => Pings::Main(
                SymbolIdOf::new(ctx.symbol_table::<MainSymbol>()?.get_index(&MainSymbol::new("VOD.L")?)?),
                ctx.publisher::<_, MainSymbol>("Ping", &[])?,
            ),
            false => Pings::None(ctx.publisher::<_, NoSymbol>("Ping", &[])?),
        };
        ctx.poll(Self::poll);
        Ok(Self { sent: Cell::new(0), pings })
    }
}

impl SenderNode {
    fn poll(&self) -> bool {
        let shared = shared();
        let sent = self.sent.get();
        if !shared.go.load(Ordering::Acquire)
            || sent == shared.total.load(Ordering::Relaxed)
            || shared.back.load(Ordering::Acquire) != sent
        {
            return false;
        }
        let now = shared.epoch.elapsed().as_nanos() as u64;
        if now - shared.back_at.load(Ordering::Relaxed) < shared.pause.load(Ordering::Relaxed) {
            return false;
        }
        let up = sent + 1;
        self.sent.set(up);
        shared.sent_at.store(now, Ordering::Relaxed);
        let ping = StatusMsg { up, _pad0: 0 };
        match &self.pings {
            Pings::Main(symbol, pings) => pings.publish(*symbol, &ping),
            Pings::None(pings) => pings.publish(SymbolId(0), &ping),
        }
        .unwrap();
        true
    }
}

/// Takes the time of each message that comes back
struct ReceiverNode;

impl Node for ReceiverNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let Params { symbols } = ctx.params()?;
        match symbols {
            true => ctx.subscribe::<_, MainSymbol>("Ping", Self::on_ping)?,
            false => ctx.subscribe::<_, NoSymbol>("Ping", Self::on_ping)?,
        };
        Ok(Self)
    }
}

impl ReceiverNode {
    /// About a symbol of the table `main`, or about none
    fn on_ping<I>(&self, _: I, status: &StatusMsg) {
        let shared = shared();
        let now = shared.epoch.elapsed().as_nanos() as u64;
        let trip = now - shared.sent_at.load(Ordering::Relaxed);
        shared.trips[status.up as usize - 1].store(trip, Ordering::Relaxed);
        shared.back_at.store(now, Ordering::Relaxed);
        shared.back.store(status.up, Ordering::Release);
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

#[path = "../tests/common/mod.rs"]
mod common;

/// What the configs of a case add
struct Case {
    /// A section of the config
    table: &'static str,
    /// Params of the publishers, then of the subscribers
    publisher: String,
    subscriber: String,
}

fn case_of(case: &str) -> Case {
    match case {
        "symbols" => Case {
            table: "symbols: [{ type: main, capacity: 16 }]",
            publisher: ", symbols: main".into(),
            subscriber: ", symbols: main".into(),
        },
        "tls" => {
            let certs = common::certificates().display().to_string();
            Case {
                table: "",
                publisher: format!(", tls: {{ cert: '{certs}/cert.pem', key: '{certs}/key.pem' }}"),
                subscriber: format!(", tls: {{ ca: '{certs}/ca.pem' }}"),
            }
        }
        _ => Case { table: "", publisher: String::new(), subscriber: String::new() },
    }
}

/// What a Rust thread does when it has nothing to do: `sleep`, with an interval of 1 ms as C++, in the case `sleep`
fn wait_of(case: &str) -> &'static str {
    if case.starts_with("sleep") { "wait: sleep, interval: 1ms" } else { "wait: spin" }
}

/// The config of a relay, for both languages: its subscriber `input` and its publisher `output`
fn relay_config(table: &str, rust: bool, wait: &str, input: &str, output: &str) -> String {
    let threads = match (rust, wait.contains("sleep")) {
        (true, _) => format!("[{{ name: net, {wait} }}, {{ name: out, {wait} }}]"),
        (false, true) => "[{ name: net, io: libuv }, { name: out, io: libuv }]".into(),
        (false, false) => "[{ name: net, io: busy }, { name: out, io: busy }]".into(),
    };
    format!(
        "
{table}
threads: {threads}
nodes:
  - {{ name: in, thread: net, {input} }}
  - {{ name: out, thread: out, {output} }}
"
    )
}

/// The sender's engine, with its publisher `output`
fn sender(table: &str, wait: &str, output: &str, symbols: bool) -> Engine {
    engine(&format!(
        "
{table}
threads: [{{ name: ping, {wait} }}, {{ name: out, {wait} }}]
nodes:
  - {{ type: Sender, name: sender, thread: ping, params: {{ symbols: {symbols} }} }}
  - {{ name: out, thread: out, {output} }}
"
    ))
}

/// The receiver's engine, with its subscriber `input`
fn receiver(table: &str, wait: &str, input: &str, symbols: bool) -> Engine {
    engine(&format!(
        "
{table}
threads: [{{ name: back, {wait} }}]
nodes:
  - {{ name: in, thread: back, {input} }}
  - {{ type: Receiver, name: receiver, thread: back, params: {{ symbols: {symbols} }} }}
"
    ))
}

/// Starts a relay: the C++ engine when `cpp` names it, else a Rust one
fn start_relay(cpp: Option<&str>, config: &str) -> Relay {
    let Some(program) = cpp else { return Relay::Rust { _engine: Box::new(engine(config)) } };
    let file = std::env::temp_dir().join(format!("nodenative-relay-{}.yaml", std::process::id()));
    std::fs::write(&file, config).unwrap();
    let log = std::fs::File::create(file.with_extension("log")).unwrap();
    let child = Command::new(program)
        .args(["-c", file.to_str().unwrap(), "-i", "relay"])
        .stdout(Stdio::from(log.try_clone().unwrap()))
        .stderr(Stdio::from(log))
        .spawn()
        .unwrap();
    Relay::Cpp(child, file)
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
            let _ = std::fs::remove_file(config.with_extension("log"));
            let _ = std::fs::remove_file(config);
        }
    }
}

/// Waits until `done` is true, at most 20 s; then fails with the log of the C++ relay, if any
fn wait_for(what: &str, relay: &Relay, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        if Instant::now() >= deadline {
            let log = match relay {
                Relay::Cpp(_, config) => {
                    std::fs::read_to_string(config.with_extension("log")).unwrap_or_default()
                }
                Relay::Rust { .. } => String::new(),
            };
            panic!("waited 20 s for {what}; the log of the C++ relay:\n{log}");
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// One round: the warmup and the round trips through a new relay. Returns the trips after the warmup, sorted, in ns.
fn round(cpp: Option<&str>, case: &str) -> Vec<u64> {
    let shared = shared();
    let (warmup, trips, pause) = match case {
        "sleep" | "sleep-udp" | "sleep-quic" => (SLEEP_WARMUP, SLEEP_TRIPS, PAUSE),
        _ => (WARMUP, TRIPS, Duration::ZERO),
    };
    shared.back.store(0, Ordering::Release);
    shared.back_at.store(0, Ordering::Relaxed);
    shared.pause.store(pause.as_nanos() as u64, Ordering::Relaxed);
    shared.total.store(warmup + trips, Ordering::Relaxed);
    shared.go.store(false, Ordering::Release);
    let Case { table, publisher, subscriber } = case_of(case);
    let symbols = case == "symbols";
    let wait = wait_of(case);
    let ping = "messages: { Ping: sample.Status }";
    let (mut sender, relay, mut receiver) = if case.ends_with("udp") {
        // Each subscriber before the publisher that sends to it: UDP doesn't wait
        let mut receiver = receiver(
            table,
            wait,
            &format!("type: UdpSubscriber, params: {{ address: '127.0.0.1:0', {ping} }}"),
            symbols,
        );
        let back = receiver.with_node("in", |node: &UdpSubscriber| node.port()).unwrap();
        let relay_in = UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let config = relay_config(
            table,
            cpp.is_none(),
            wait,
            &format!("type: UdpSubscriber, params: {{ address: '127.0.0.1:{relay_in}', {ping} }}"),
            &format!("type: UdpPublisher, params: {{ address: '127.0.0.1:{back}', messages: [Ping] }}"),
        );
        let relay = start_relay(cpp, &config);
        if let Relay::Cpp(_, file) = &relay {
            let log = file.with_extension("log");
            wait_for("the relay to start", &relay, || {
                std::fs::read_to_string(&log).unwrap_or_default().contains("started") // its sockets are open
            });
        }
        let output =
            format!("type: UdpPublisher, params: {{ address: '127.0.0.1:{relay_in}', messages: [Ping] }}");
        (sender(table, wait, &output, symbols), relay, receiver)
    } else if case.ends_with("quic") {
        // Each subscriber connects to the publisher before it: the sender's, then the relay's
        let certs = common::certificates().display().to_string();
        let server = format!("quic: {{ cert: '{certs}/cert.pem', key: '{certs}/key.pem' }}");
        let client = format!("quic: {{ ca: '{certs}/ca.pem' }}, reconnect: 10ms");
        let output =
            format!("type: UdpPublisher, params: {{ address: '127.0.0.1:0', messages: [Ping], {server} }}");
        let mut sender = sender(table, wait, &output, symbols);
        let from = sender.with_node("out", |node: &UdpPublisher| node.port()).unwrap();
        let listen = UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let config = relay_config(
            table,
            cpp.is_none(),
            wait,
            &format!("type: UdpSubscriber, params: {{ address: '127.0.0.1:{from}', {ping}, {client} }}"),
            &format!(
                "type: UdpPublisher, params: {{ address: '127.0.0.1:{listen}', messages: [Ping], {server} }}"
            ),
        );
        let relay = start_relay(cpp, &config);
        let mut receiver = receiver(
            table,
            wait,
            &format!("type: UdpSubscriber, params: {{ address: '127.0.0.1:{listen}', {ping}, {client} }}"),
            symbols,
        );
        wait_for("the relay", &relay, || {
            sender.with_node("out", |node: &UdpPublisher| node.clients()).unwrap() == 1
        });
        wait_for("the receiver", &relay, || {
            receiver.with_node("in", |node: &UdpSubscriber| node.connected()).unwrap()
        });
        (sender, relay, receiver)
    } else {
        let output =
            format!("type: TcpPublisher, params: {{ listen: '127.0.0.1:0', messages: [Ping]{publisher} }}");
        let mut sender = sender(table, wait, &output, symbols);
        let from = sender.with_node("out", |node: &TcpPublisher| node.port()).unwrap();
        let listen = free_port();
        let config = relay_config(
            table,
            cpp.is_none(),
            wait,
            &format!(
                "type: TcpSubscriber, params: {{ connect: '127.0.0.1:{from}', reconnect: 10ms, {ping}{subscriber} }}"
            ),
            &format!(
                "type: TcpPublisher, params: {{ listen: '127.0.0.1:{listen}', messages: [Ping]{publisher} }}"
            ),
        );
        let relay = start_relay(cpp, &config);
        let mut receiver = receiver(
            table,
            wait,
            &format!(
                "type: TcpSubscriber, params: {{ connect: '127.0.0.1:{listen}', reconnect: 10ms, {ping}{subscriber} }}"
            ),
            symbols,
        );
        wait_for("the relay", &relay, || {
            sender.with_node("out", |node: &TcpPublisher| node.clients()).unwrap() == 1
        });
        wait_for("the receiver", &relay, || {
            receiver.with_node("in", |node: &TcpSubscriber| node.connected()).unwrap()
        });
        (sender, relay, receiver)
    };
    // The sender starts when the receiver is there: the first message waits for nobody
    shared.go.store(true, Ordering::Release);
    wait_for("the round trips", &relay, || shared.back.load(Ordering::Acquire) == warmup + trips);
    receiver.stop().unwrap();
    sender.stop().unwrap();
    drop(relay);
    let mut trips: Vec<u64> = shared.trips[warmup as usize..(warmup + trips) as usize]
        .iter()
        .map(|trip| trip.load(Ordering::Relaxed))
        .collect();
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
        back_at: AtomicU64::new(0),
        pause: AtomicU64::new(0),
        total: AtomicU32::new(0),
        trips,
    };
    let _ = SHARED.set(Arc::new(shared));
    let relays: Vec<(&str, Option<&str>)> = match &cpp {
        Some(program) => vec![("rust", None), ("cpp", Some(program.as_str()))],
        None => vec![("rust", None)],
    };
    let only = std::env::var("CASE").ok();
    let cases: Vec<&str> = ["plain", "symbols", "tls", "udp", "quic", "sleep", "sleep-udp", "sleep-quic"]
        .into_iter()
        .filter(|case| only.as_deref().is_none_or(|only| only == *case))
        .collect();
    println!("relay\tcase\tround\tfastest\tmedian\tp99");
    for round_number in 1..=ROUNDS {
        for case in &cases {
            for &(name, program) in &relays {
                let trips = round(program, case);
                let us = |ns: u64| ns as f64 / 1000.0;
                println!(
                    "{name}\t{case}\t{round_number}\t{:.1}\t{:.1}\t{:.1}",
                    us(trips[0]),
                    us(trips[trips.len() / 2]),
                    us(trips[trips.len() * 99 / 100])
                );
            }
        }
    }
}
