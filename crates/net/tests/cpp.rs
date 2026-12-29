//! A Rust TcpPublisher, a C++ engine that relays its messages (a TcpSubscriber, then a TcpPublisher), and a Rust
//! TcpSubscriber: both directions between the two versions, with the symbols of their tables, in plain TCP, with TLS
//! and client certificates, over UDP, and over QUIC with the latest values. Needs the sample engine of the C++
//! nodenative, built with `-DNNATIVE_HTTP3=ON` for QUIC:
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
use nodenative::net::{TcpPublisher, TcpSubscriber, UdpPublisher, UdpSubscriber, add_nodes};
use nodenative::{
    Engine, MainSymbol, Node, NodeContext, NodeResult, Publisher, Registry, SymbolId, SymbolIdOf,
    SymbolTable, message,
};

mod common;
mod lossy;
use lossy::Lossy;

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
    statuses: Publisher<StatusMsg, MainSymbol>,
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
            statuses: ctx.publisher::<_, MainSymbol>("VenueStatus", &[])?,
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
        self.statuses.publish(SymbolIdOf::new(symbol), &StatusMsg { up, _pad0: 0 }).unwrap();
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
        ctx.subscribe::<_, MainSymbol>("VenueStatus", |node: &Self, symbol, status: &StatusMsg| {
            let next = node.count.get() + 1;
            node.count.set(next);
            if status.up != next
                || node.venues.get(symbol.id) != Some(&venue(next))
                || symbol.id == SymbolId(0)
            {
                node.wrong.set(node.wrong.get() + 1);
            }
        })?;
        Ok(Self { venues, count: Cell::new(0), wrong: Cell::new(0) })
    }
}

/// The last status of each venue, by `up % 7`, the statuses received, and those for the wrong venue. A venue of its
/// own comes first in its table.
struct LatestNode {
    venues: SymbolTable<MainSymbol>,
    last: [Cell<u32>; 7],
    count: Cell<u32>,
    wrong: Cell<u32>,
}

impl Node for LatestNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let venues: SymbolTable<MainSymbol> = ctx.symbol_table()?;
        venues.get_index(&MainSymbol::new("X")?)?;
        ctx.subscribe::<_, MainSymbol>("VenueStatus", |node: &Self, symbol, status: &StatusMsg| {
            node.count.set(node.count.get() + 1);
            if node.venues.get(symbol.id) != Some(&venue(status.up)) {
                node.wrong.set(node.wrong.get() + 1);
            }
            node.last[(status.up % 7) as usize].set(status.up);
        })?;
        Ok(Self { venues, last: Default::default(), count: Cell::new(0), wrong: Cell::new(0) })
    }
}

/// The last status of each venue once statuses 1 to `up` are published
fn latest(up: u32) -> [u32; 7] {
    let mut last = [0; 7];
    for up in up.saturating_sub(6).max(1)..=up {
        last[(up % 7) as usize] = up;
    }
    last
}

/// The last status of each venue that `engine` received
fn last(engine: &mut Engine) -> [u32; 7] {
    engine.with_node("latest", |node: &LatestNode| node.last.each_ref().map(Cell::get)).unwrap()
}

fn engine(config: &str) -> Engine {
    let mut registry = Registry::new();
    registry.add_message::<StatusMsg>().unwrap();
    registry.add_node::<FeedNode>("Feed").unwrap().add_node::<CheckNode>("Check").unwrap();
    registry.add_node::<LatestNode>("Latest").unwrap();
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

    /// Waits 20 s at most for `done`; fails with the C++ log
    fn wait(&self, what: &str, mut done: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !done() {
            assert!(Instant::now() < deadline, "waited 20 s for {what}; the C++ log:\n{}", self.log());
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Asks it to stop, as a signal would, so that it writes its log; kills it after 5 s
    fn stop(&mut self) -> String {
        terminate(&mut self.child);
        let deadline = Instant::now() + Duration::from_secs(5);
        while self.child.try_wait().unwrap().is_none() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        self.log()
    }
}

/// Asks `child` to stop: SIGTERM, which the engine handles
#[cfg(unix)]
fn terminate(child: &mut Child) {
    // SAFETY: a call without memory; the child is ours and not reaped yet
    unsafe { libc::kill(child.id() as i32, libc::SIGTERM) };
}

/// Ends `child`: Windows has no signal that a program may handle, so the C++ engine writes no last lines
#[cfg(not(unix))]
fn terminate(child: &mut Child) {
    let _ = child.kill();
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
    in_rounds(&mut rust_out, &mut rust_in, &cpp);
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

/// Sends the statuses 100 at a time from the feed of `rust_out`, and waits for each 100 in the check of `rust_in`: a
/// UDP socket doesn't wait for a full receive buffer, and a QUIC publisher drops a backlog
fn in_rounds(rust_out: &mut Engine, rust_in: &mut Engine, cpp: &Cpp) {
    for round in 1..=COUNT / 100 {
        sends_up_to(rust_out, 100 * round);
        cpp.wait(&format!("statuses up to {}", 100 * round), || {
            rust_in.with_node("check", |node: &CheckNode| node.count.get()).unwrap() == 100 * round
        });
    }
}

/// Lets the feed of `engine` send its statuses up to `up`
fn sends_up_to(engine: &mut Engine, up: u32) {
    engine
        .with_node("feed", move |node: &FeedNode| {
            node.limit.set(up);
            node.go.set(true);
        })
        .unwrap();
}

/// The TLS of the QUIC publishers and subscribers; with `client`, the publishers ask for a client certificate, which
/// the subscribers have, or one of an authority that nobody trusts with `client: Some(false)`
fn quic(client: Option<bool>) -> (String, String) {
    let certs = common::certificates().display().to_string();
    let client_ca =
        if client.is_some() { format!(", clientCa: '{certs}/client-ca.pem'") } else { String::new() };
    let certificate = match client {
        Some(true) => format!(", cert: '{certs}/client-cert.pem', key: '{certs}/client-key.pem'"),
        Some(false) => format!(", cert: '{certs}/untrusted-cert.pem', key: '{certs}/untrusted-key.pem'"),
        None => String::new(),
    };
    (
        format!("quic: {{ cert: '{certs}/cert.pem', key: '{certs}/key.pem'{client_ca} }}"),
        format!("quic: {{ ca: '{certs}/ca.pem'{certificate} }}, reconnect: 10ms"),
    )
}

/// A Rust engine with the feed and a QUIC UdpPublisher, with `params` more
fn quic_publisher(server: &str, params: &str) -> Engine {
    engine(&format!(
        "
symbols: [{{ type: main, capacity: 16 }}]
nodes:
  - {{ type: Feed, name: feed, thread: feed }}
  - {{ type: UdpPublisher, name: out, thread: out, params: {{ address: '127.0.0.1:0', messages: [VenueStatus], \
           symbols: main, {server}{params} }} }}
"
    ))
}

/// A Rust engine with a QUIC UdpSubscriber to `port`, with `params` more, and the node `check` (Check or Latest)
fn quic_subscriber(port: u16, client: &str, params: &str, check: &str) -> Engine {
    engine(&format!(
        "
symbols: [{{ type: main, capacity: 16 }}]
nodes:
  - {{ type: UdpSubscriber, name: in, thread: net, params: {{ address: '127.0.0.1:{port}', messages: \
         {{ VenueStatus: sample.Status }}, symbols: main, {client}{params} }} }}
  - {{ type: {check}, name: {}, thread: net }}
",
        check.to_lowercase()
    ))
}

/// The C++ relay over QUIC: its UdpSubscriber connects to `from`, its UdpPublisher listens on `port`, each with its
/// `params` more
fn cpp_quic(
    name: &str,
    from: u16,
    port: u16,
    (server, client): &(String, String),
    params: (&str, &str),
) -> Cpp {
    Cpp::start(
        name,
        &format!(
            "
symbols: [{{ type: main, capacity: 16 }}]
nodes:
  - {{ name: in, type: UdpSubscriber, thread: net, params: {{ address: '127.0.0.1:{from}', messages: \
             {{ VenueStatus: sample.Status }}, symbols: main, {client}{} }} }}
  - {{ name: out, type: UdpPublisher, thread: out, params: {{ address: '127.0.0.1:{port}', messages: \
             [VenueStatus], symbols: main, {server}{} }} }}
",
            params.0, params.1
        ),
    )
}

/// Over QUIC, with client certificates: rustls against the TLS of the C++ QUIC, in both directions. Each subscriber
/// connects to the publisher before it.
#[test]
#[ignore = "needs the C++ engine: NODENATIVE_CPP_ENGINE"]
fn through_a_cpp_engine_over_quic() {
    let tls = quic(Some(true));
    let mut rust_out = quic_publisher(&tls.0, "");
    let rust_port = rust_out.with_node("out", |node: &UdpPublisher| node.port()).unwrap();
    let cpp_port = UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let mut cpp = cpp_quic("quic", rust_port, cpp_port, &tls, ("", ""));
    let mut rust_in = quic_subscriber(cpp_port, &tls.1, "", "Check");
    cpp.wait("the C++ engine to connect", || {
        rust_out.with_node("out", |node: &UdpPublisher| node.clients()).unwrap() == 1
    });
    cpp.wait("the connection to the C++ engine", || {
        rust_in.with_node("in", |node: &UdpSubscriber| node.connected()).unwrap()
    });
    in_rounds(&mut rust_out, &mut rust_in, &cpp);
    let wrong = rust_in.with_node("check", |node: &CheckNode| node.wrong.get()).unwrap();
    let counts = rust_in
        .with_node("in", |node: &UdpSubscriber| {
            (node.received(), node.dropped(), node.gaps(), node.invalid_datagrams())
        })
        .unwrap();
    let refused = rust_out.with_node("out", |node: &UdpPublisher| node.refused_clients()).unwrap();
    let log = cpp.stop();
    assert_eq!((wrong, counts, refused), (0, (u64::from(COUNT), 0, 0, 0), 0), "the C++ log:\n{log}");
    println!("the C++ log:\n{log}");
}

/// Over QUIC, a client certificate of an authority that nobody trusts: the Rust publisher refuses the C++ subscriber,
/// the C++ publisher the Rust subscriber
#[test]
#[ignore = "needs the C++ engine: NODENATIVE_CPP_ENGINE"]
fn untrusted_certificates_over_quic() {
    let tls = quic(Some(false));
    let mut rust_out = quic_publisher(&tls.0, "");
    let rust_port = rust_out.with_node("out", |node: &UdpPublisher| node.port()).unwrap();
    let cpp_port = UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let mut cpp = cpp_quic("untrusted", rust_port, cpp_port, &tls, ("", ""));
    let mut rust_in = quic_subscriber(cpp_port, &tls.1, "", "Check");
    cpp.wait("the Rust publisher to refuse the C++ subscriber", || {
        rust_out.with_node("out", |node: &UdpPublisher| node.refused_clients()).unwrap() > 0
    });
    cpp.wait("the C++ publisher to refuse the Rust subscriber", || {
        cpp.log().contains("refused: QUIC TLS handshake")
    });
    sends_up_to(&mut rust_out, 10);
    std::thread::sleep(Duration::from_millis(100));
    let clients = rust_out.with_node("out", |node: &UdpPublisher| node.clients()).unwrap();
    let received = rust_in.with_node("in", |node: &UdpSubscriber| node.received()).unwrap();
    let log = cpp.stop();
    assert_eq!((clients, received), (0, 0), "the C++ log:\n{log}");
    println!("the C++ log:\n{log}");
}

/// Over QUIC with the latest values: the C++ subscriber gets those of the Rust publisher when it connects, its
/// publisher keeps them, and a Rust subscriber that connects later gets them from it. Then the next statuses go live.
#[test]
#[ignore = "needs the C++ engine: NODENATIVE_CPP_ENGINE"]
fn snapshots_through_a_cpp_engine_over_quic() {
    let tls = quic(None);
    let mut rust_out = quic_publisher(&tls.0, ", recovery: true");
    sends_up_to(&mut rust_out, 700);
    wait_for("the statuses", || rust_out.with_node("out", |node: &UdpPublisher| node.sent()).unwrap() == 700);
    let rust_port = rust_out.with_node("out", |node: &UdpPublisher| node.port()).unwrap();
    let cpp_port = UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let mut cpp = cpp_quic("snapshot", rust_port, cpp_port, &tls, (", snapshot: true", ", recovery: true"));
    cpp.wait("the latest values in the C++ engine", || cpp.log().contains("latest values of publisher"));
    let mut rust_in = quic_subscriber(cpp_port, &tls.1, ", snapshot: true", "Latest");
    cpp.wait("the latest values in Rust", || last(&mut rust_in) == latest(700));
    sends_up_to(&mut rust_out, 707);
    cpp.wait("the next statuses", || last(&mut rust_in) == latest(707));
    let check =
        rust_in.with_node("latest", |node: &LatestNode| (node.count.get(), node.wrong.get())).unwrap();
    let counts = rust_in
        .with_node("in", |node: &UdpSubscriber| {
            (node.snapshots(), node.conflated(), node.dropped(), node.gaps(), node.invalid_datagrams())
        })
        .unwrap();
    let served = rust_out.with_node("out", |node: &UdpPublisher| node.recoveries()).unwrap();
    let log = cpp.stop();
    assert_eq!((check, counts, served), ((14, 0), (1, 7, 0, 0, 0), 1), "the C++ log:\n{log}");
    println!("the C++ log:\n{log}");
}

/// Over QUIC with the latest values, through two networks that lose packets: the C++ subscriber recovers what the
/// first lost from the Rust publisher, then the Rust subscriber what the second lost from the C++ publisher.
#[test]
#[ignore = "needs the C++ engine: NODENATIVE_CPP_ENGINE"]
fn recoveries_through_a_cpp_engine_over_quic() {
    let tls = quic(None);
    let mut rust_out = quic_publisher(&tls.0, ", recovery: true");
    let first = Lossy::new(rust_out.with_node("out", |node: &UdpPublisher| node.port()).unwrap());
    let cpp_port = UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let second = Lossy::new(cpp_port);
    let mut cpp = cpp_quic("recover", first.port(), cpp_port, &tls, (", recover: true", ", recovery: true"));
    let mut rust_in = quic_subscriber(second.port(), &tls.1, ", recover: true", "Latest");
    cpp.wait("the C++ engine to connect", || {
        rust_out.with_node("out", |node: &UdpPublisher| node.clients()).unwrap() == 1
    });
    cpp.wait("the connection to the C++ engine", || {
        rust_in.with_node("in", |node: &UdpSubscriber| node.connected()).unwrap()
    });
    let sent = |engine: &mut Engine| engine.with_node("out", |node: &UdpPublisher| node.sent()).unwrap();
    sends_up_to(&mut rust_out, 7);
    cpp.wait("the first statuses", || last(&mut rust_in) == latest(7));
    // The first network loses statuses 8 to 70, or holds them back until the congestion window lets them go
    first.lose(true);
    sends_up_to(&mut rust_out, 70);
    cpp.wait("statuses up to 70", || sent(&mut rust_out) == 70);
    std::thread::sleep(Duration::from_millis(50));
    first.lose(false);
    sends_up_to(&mut rust_out, 71);
    cpp.wait("the recovery of the C++ subscriber", || last(&mut rust_in) == latest(71));
    let served = rust_out.with_node("out", |node: &UdpPublisher| node.recoveries()).unwrap();
    let recovered = rust_in.with_node("in", |node: &UdpSubscriber| node.recoveries()).unwrap();
    assert_eq!((served, recovered), (1, 0), "the C++ log:\n{}", cpp.log());
    // The second loses 72 to 140
    second.lose(true);
    sends_up_to(&mut rust_out, 140);
    cpp.wait("statuses up to 140", || sent(&mut rust_out) == 140);
    std::thread::sleep(Duration::from_millis(50));
    second.lose(false);
    sends_up_to(&mut rust_out, 141);
    cpp.wait("the recovery of the Rust subscriber", || last(&mut rust_in) == latest(141));
    let wrong = rust_in.with_node("latest", |node: &LatestNode| node.wrong.get()).unwrap();
    let counts = rust_in
        .with_node("in", |node: &UdpSubscriber| {
            (node.recoveries(), node.snapshots(), node.gaps() > 0, node.invalid_datagrams())
        })
        .unwrap();
    let served = rust_out.with_node("out", |node: &UdpPublisher| node.recoveries()).unwrap();
    let log = cpp.stop();
    assert_eq!((wrong, counts, served), (0, (1, 0, true, 0), 1), "the C++ log:\n{log}");
    assert!(log.contains("gets the latest values"), "the C++ log:\n{log}");
    println!("the C++ log:\n{log}");
}
