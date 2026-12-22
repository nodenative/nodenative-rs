//! A Rust TcpPublisher, a C++ engine that relays its messages (a TcpSubscriber, then a TcpPublisher), and a Rust
//! TcpSubscriber: both directions between the two versions, with the symbols of their tables, in plain TCP, with TLS
//! and client certificates, and over UDP. Needs the sample engine of the C++ nodenative:
//!
//! ```text
//! NODENATIVE_CPP_ENGINE=$(cd ../nodenative && pwd)/out/cmake/engine_sample cargo test -p nodenative-net --test cpp -- --ignored
//! ```

use std::cell::Cell;
use std::net::{TcpListener, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use nodenative::config::parse_yaml;
use nodenative::net::{TcpPublisher, TcpSubscriber, UdpSubscriber, add_nodes};
use nodenative::{
    Engine, MainSymbol, Node, NodeContext, NodeResult, Publisher, Registry, SymbolId, SymbolTable, message,
};

mod common;

/// `StatusMsg` of samples/engine/nodes.cpp
#[message("sample.Status", version = 1)]
struct StatusMsg {
    up: u32,
    _pad0: u32,
}

const COUNT: u32 = 10_000;

/// The venue of a status
fn venue(up: u32) -> MainSymbol {
    MainSymbol::new(&format!("V{}", up % 7)).unwrap()
}

/// Adds the venues V0 to V6 to its table, then publishes statuses 1..=`limit` for venue `up % 7` once the C++ engine
/// is connected
struct FeedNode {
    venues: SymbolTable<MainSymbol>,
    sent: Cell<u32>,
    go: Cell<bool>,
    limit: Cell<u32>,
    statuses: Publisher<StatusMsg>,
}

impl Node for FeedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let venues = ctx.symbol_table()?;
        for up in 0..7 {
            venues.get_index(&venue(up))?;
        }
        ctx.poll(Self::poll);
        Ok(Self {
            venues,
            sent: Cell::new(0),
            go: Cell::new(false),
            limit: Cell::new(COUNT),
            statuses: ctx.publisher("VenueStatus", &[])?,
        })
    }
}

impl FeedNode {
    fn poll(&self) -> bool {
        if !self.go.get() || self.sent.get() == self.limit.get() {
            return false;
        }
        let up = self.sent.get() + 1;
        self.sent.set(up);
        let symbol = self.venues.find(&venue(up)).unwrap();
        self.statuses.publish(symbol, &StatusMsg { up, _pad0: 0 }).unwrap();
        true
    }
}

/// Counts the statuses, and those out of order or for the wrong venue. A venue of its own comes first in its table,
/// so the IDs of the venues are not those of the feed.
struct CheckNode {
    venues: SymbolTable<MainSymbol>,
    count: Cell<u32>,
    wrong: Cell<u32>,
}

impl Node for CheckNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let venues: SymbolTable<MainSymbol> = ctx.symbol_table()?;
        venues.get_index(&MainSymbol::new("X")?)?;
        ctx.subscribe("VenueStatus", |node: &Self, symbol, status: &StatusMsg| {
            let next = node.count.get() + 1;
            node.count.set(next);
            if status.up != next || node.venues.get(symbol) != Some(&venue(next)) || symbol == SymbolId(0) {
                node.wrong.set(node.wrong.get() + 1);
            }
        })?;
        Ok(Self { venues, count: Cell::new(0), wrong: Cell::new(0) })
    }
}

fn engine(config: &str) -> Engine {
    let mut registry = Registry::new();
    registry.add_message::<StatusMsg>().unwrap();
    registry.add_node::<FeedNode>("Feed").unwrap().add_node::<CheckNode>("Check").unwrap();
    add_nodes(&mut registry).unwrap();
    let mut engine = Engine::new(registry);
    engine.configure(&parse_yaml(config, "a.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    engine
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "waited 20 s for {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// The C++ engine, and the folder of its config and log: stops it at the end, also when the test fails
struct Cpp {
    child: Child,
    folder: PathBuf,
}

impl Cpp {
    /// Starts the C++ engine with the config `relay`, in a folder of the test's `name`
    fn start(name: &str, relay: &str) -> Self {
        let program =
            std::env::var("NODENATIVE_CPP_ENGINE").expect("NODENATIVE_CPP_ENGINE: the C++ engine_sample");
        let folder = std::env::temp_dir().join(format!("nodenative-cpp-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&folder).unwrap();
        let config = folder.join("relay.yaml");
        std::fs::write(&config, relay).unwrap();
        let log = std::fs::File::create(folder.join("cpp.log")).unwrap();
        let child = Command::new(&program)
            .args(["-c", config.to_str().unwrap(), "-i", "relay"])
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap();
        Self { child, folder }
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.folder.join("cpp.log")).unwrap_or_default()
    }

    /// Asks it to stop, as a signal would, so that it writes its log; kills it after 5 s
    fn stop(&mut self) -> String {
        // SAFETY: a call without memory; the child is ours and not reaped yet
        unsafe { libc::kill(self.child.id() as i32, libc::SIGTERM) };
        let deadline = Instant::now() + Duration::from_secs(5);
        while self.child.try_wait().unwrap().is_none() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        self.log()
    }
}

impl Drop for Cpp {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.folder);
    }
}

#[test]
#[ignore = "needs the C++ engine: NODENATIVE_CPP_ENGINE"]
fn through_a_cpp_engine() {
    relay(false);
}

/// Both publishers ask for a client certificate, both subscribers check the publisher's: OpenSSL against rustls in
/// both directions
#[test]
#[ignore = "needs the C++ engine: NODENATIVE_CPP_ENGINE"]
fn through_a_cpp_engine_with_tls() {
    relay(true);
}

fn relay(tls: bool) {
    let certs = common::certificates().display().to_string();
    let (server, client) = if tls {
        (
            format!(
                ", tls: {{ cert: '{certs}/cert.pem', key: '{certs}/key.pem', clientCa: '{certs}/client-ca.pem' }}"
            ),
            format!(
                ", tls: {{ ca: '{certs}/ca.pem', cert: '{certs}/client-cert.pem', key: '{certs}/client-key.pem' }}"
            ),
        )
    } else {
        (String::new(), String::new())
    };
    let mut rust_out = engine(&format!(
        "
symbols: [{{ type: main, capacity: 16 }}]
nodes:
  - {{ type: Feed, name: feed, thread: feed }}
  - {{ type: TcpPublisher, name: out, thread: out, params: {{ listen: '127.0.0.1:0', messages: [VenueStatus], \
           symbols: main{server} }} }}
"
    ));
    let rust_port = rust_out.with_node("out", |node: &TcpPublisher| node.port()).unwrap();
    let cpp_port = free_port();
    let mut cpp = Cpp::start(
        if tls { "tls" } else { "tcp" },
        &format!(
            "
symbols: [{{ type: main, capacity: 16 }}]
nodes:
  - {{ name: in, type: TcpSubscriber, thread: net, params: {{ connect: '127.0.0.1:{rust_port}', messages: \
             {{ VenueStatus: sample.Status }}, symbols: main{client} }} }}
  - {{ name: out, type: TcpPublisher, thread: out, params: {{ listen: '127.0.0.1:{cpp_port}', messages: \
             [VenueStatus], symbols: main{server} }} }}
"
        ),
    );
    let mut rust_in = engine(&format!(
        "
symbols: [{{ type: main, capacity: 16 }}]
nodes:
  - {{ type: TcpSubscriber, name: in, thread: net, params: {{ connect: '127.0.0.1:{cpp_port}', reconnect: 10ms, \
         messages: {{ VenueStatus: sample.Status }}, symbols: main{client} }} }}
  - {{ type: Check, name: check, thread: net }}
"
    ));
    wait_for("the C++ engine to connect", || {
        rust_out.with_node("out", |node: &TcpPublisher| node.clients()).unwrap() == 1
    });
    wait_for("the connection to the C++ engine", || {
        rust_in.with_node("in", |node: &TcpSubscriber| node.connected()).unwrap()
    });
    rust_out.with_node("feed", |node: &FeedNode| node.go.set(true)).unwrap();
    let count = |engine: &mut Engine| engine.with_node("check", |node: &CheckNode| node.count.get()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while count(&mut rust_in) < COUNT {
        assert!(
            Instant::now() < deadline,
            "{} statuses of {COUNT}; the C++ log:\n{}",
            count(&mut rust_in),
            cpp.log()
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let wrong = rust_in.with_node("check", |node: &CheckNode| node.wrong.get()).unwrap();
    let counts = rust_in
        .with_node("in", |node: &TcpSubscriber| (node.received(), node.dropped(), node.gaps()))
        .unwrap();
    let log = cpp.stop();
    assert_eq!((wrong, counts), (0, (u64::from(COUNT), 0, 0)), "the C++ log:\n{log}");
    println!("the C++ log:\n{log}");
}

/// Over UDP: the Rust subscriber first, then the C++ relay, then the Rust publisher once the relay receives. The feed
/// sends 100 statuses at a time and waits for them: UDP doesn't wait for a full receive buffer.
#[test]
#[ignore = "needs the C++ engine: NODENATIVE_CPP_ENGINE"]
fn through_a_cpp_engine_over_udp() {
    let mut rust_in = engine(
        "
symbols: [{ type: main, capacity: 16 }]
nodes:
  - { type: UdpSubscriber, name: in, thread: net, params: { address: '127.0.0.1:0', messages: \
         { VenueStatus: sample.Status }, symbols: main } }
  - { type: Check, name: check, thread: net }
",
    );
    let rust_port = rust_in.with_node("in", |node: &UdpSubscriber| node.port()).unwrap();
    let cpp_port = UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let mut cpp = Cpp::start(
        "udp",
        &format!(
            "
symbols: [{{ type: main, capacity: 16 }}]
nodes:
  - {{ name: in, type: UdpSubscriber, thread: net, params: {{ address: '127.0.0.1:{cpp_port}', messages: \
             {{ VenueStatus: sample.Status }}, symbols: main }} }}
  - {{ name: out, type: UdpPublisher, thread: out, params: {{ address: '127.0.0.1:{rust_port}', messages: \
             [VenueStatus], symbols: main }} }}
"
        ),
    );
    wait_for("the C++ engine to start", || cpp.log().contains("started")); // its sockets are open
    let mut rust_out = engine(&format!(
        "
symbols: [{{ type: main, capacity: 16 }}]
nodes:
  - {{ type: Feed, name: feed, thread: feed }}
  - {{ type: UdpPublisher, name: out, thread: out, params: {{ address: '127.0.0.1:{cpp_port}', messages: \
           [VenueStatus], symbols: main }} }}
"
    ));
    let count = |engine: &mut Engine| engine.with_node("check", |node: &CheckNode| node.count.get()).unwrap();
    for round in 1..=COUNT / 100 {
        rust_out
            .with_node("feed", move |node: &FeedNode| {
                node.limit.set(100 * round);
                node.go.set(true);
            })
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        while count(&mut rust_in) < 100 * round {
            assert!(
                Instant::now() < deadline,
                "{} statuses of {}; the C++ log:\n{}",
                count(&mut rust_in),
                100 * round,
                cpp.log()
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    let wrong = rust_in.with_node("check", |node: &CheckNode| node.wrong.get()).unwrap();
    let counts = rust_in
        .with_node("in", |node: &UdpSubscriber| {
            (node.received(), node.dropped(), node.gaps(), node.invalid_datagrams())
        })
        .unwrap();
    let log = cpp.stop();
    assert_eq!((wrong, counts), (0, (u64::from(COUNT), 0, 0, 0)), "the C++ log:\n{log}");
    println!("the C++ log:\n{log}");
}
