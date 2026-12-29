//! How often the threads of idle network nodes wake, and the CPU time of the process: a publisher and a subscriber
//! connected over TCP, UDP or QUIC, each on a thread that sleeps when it has nothing to do (`wait: sleep`, the default
//! interval of 50 µs), and no message for 2 s. The heartbeats go every second, as by default. The case `http` has an
//! HttpServer with a MsgPublisher, and one with a MsgSubscriber of its messages, each on such a thread. The case
//! `none` has no engine: the CPU time of the process alone. `CASE=udp` runs one.
//!
//! Prints, for each case and round: the wakes of the publisher's thread and of the subscriber's in a second, and the
//! CPU time of the process (user and system) in a second, in milliseconds: on Unix, `-` elsewhere.

use std::time::{Duration, Instant};

use nodenative::config::parse_yaml;
use nodenative::net::{TcpPublisher, TcpSubscriber, UdpPublisher, UdpSubscriber, add_nodes};
use nodenative::{Engine, NoSymbol, Node, NodeContext, NodeResult, Publisher, Registry, message};

#[path = "../tests/common/mod.rs"]
mod common;

#[message("bench.Tick", version = 1)]
struct TickMsg {
    n: u64,
}

/// Publishes nothing: the name `Ticks` exists, and the publisher sends it
struct SourceNode {
    _ticks: Publisher<TickMsg, NoSymbol>,
}

impl Node for SourceNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        Ok(Self { _ticks: ctx.publisher::<_, NoSymbol>("Ticks", &[])? })
    }
}

const CASES: [&str; 5] = ["none", "tcp", "udp", "quic", "http"];
const ROUNDS: usize = 3;
/// Idle for that long, once connected
const IDLE: Duration = Duration::from_secs(2);

fn engine(config: &str) -> Engine {
    let mut registry = Registry::new();
    registry.add_message::<TickMsg>().unwrap();
    registry.add_node::<SourceNode>("Source").unwrap();
    add_nodes(&mut registry).unwrap();
    nodenative::http::add_nodes(&mut registry).unwrap();
    let mut engine = Engine::new(registry);
    engine.configure(&parse_yaml(config, "idle.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    engine
}

/// The publisher's engine, with `output` on thread `out`
fn publishing(output: &str) -> Engine {
    engine(&format!(
        "
threads: [{{ name: feed }}, {{ name: out }}]
nodes:
  - {{ type: Source, name: source, thread: feed }}
  - {{ name: out, thread: out, {output} }}
"
    ))
}

/// The subscriber's engine, with `input` on thread `in`
fn subscribing(input: &str) -> Engine {
    engine(&format!(
        "
threads: [{{ name: in }}]
nodes:
  - {{ name: in, thread: in, {input} }}
"
    ))
}

/// Waits until `done` is true, at most 20 s
fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "waited 20 s for {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// The engines of a case, and its two threads: the publisher's, in the first engine, and the subscriber's, in the last
struct Nodes {
    engines: Vec<Engine>,
}

impl Nodes {
    /// The times each thread slept so far
    fn slept(&self) -> (u64, u64) {
        let (first, last) = (&self.engines[0], &self.engines[self.engines.len() - 1]);
        (first.sleeps("out").unwrap().slept, last.sleeps("in").unwrap().slept)
    }

    fn stop(mut self) {
        for engine in self.engines.iter_mut().rev() {
            engine.stop().unwrap();
        }
    }
}

/// A publisher and a subscriber of the case, connected
fn connected(case: &str) -> Nodes {
    if case == "http" {
        let server = |plugin: &str| {
            format!(
                "type: HttpServer, params: {{ listeners: [{{ http: '127.0.0.1:0' }}], plugins: [{plugin}] }}"
            )
        };
        let publisher = server("{ type: MsgPublisher, path: /publish, messages: { Ticks: bench.Tick } }");
        let subscriber = server("{ type: MsgSubscriber, path: /stream, messages: [Ticks] }");
        let engine = engine(&format!(
            "
threads: [{{ name: out }}, {{ name: in }}]
nodes:
  - {{ name: out, thread: out, {publisher} }}
  - {{ name: in, thread: in, {subscriber} }}
"
        ));
        return Nodes { engines: vec![engine] };
    }
    let (a, b) = connected_pair(case);
    Nodes { engines: vec![a, b] }
}

/// A network publisher and subscriber, connected
fn connected_pair(case: &str) -> (Engine, Engine) {
    let ticks = "messages: { Ticks: bench.Tick }";
    match case {
        "tcp" => {
            let mut a =
                publishing("type: TcpPublisher, params: { listen: '127.0.0.1:0', messages: [Ticks] }");
            let port = a.with_node("out", |node: &TcpPublisher| node.port()).unwrap();
            let mut b = subscribing(&format!(
                "type: TcpSubscriber, params: {{ connect: '127.0.0.1:{port}', {ticks} }}"
            ));
            wait_for("the connection", || {
                b.with_node("in", |node: &TcpSubscriber| node.connected()).unwrap()
                    && a.with_node("out", |node: &TcpPublisher| node.clients()).unwrap() == 1
            });
            (a, b)
        }
        "udp" => {
            let mut b =
                subscribing(&format!("type: UdpSubscriber, params: {{ address: '127.0.0.1:0', {ticks} }}"));
            let port = b.with_node("in", |node: &UdpSubscriber| node.port()).unwrap();
            let a = publishing(&format!(
                "type: UdpPublisher, params: {{ address: '127.0.0.1:{port}', messages: [Ticks] }}"
            ));
            wait_for("the first heartbeat", || {
                b.with_node("in", |node: &UdpSubscriber| node.heartbeats()).unwrap() > 0
            });
            (a, b)
        }
        "quic" => {
            let certs = common::certificates().display().to_string();
            let mut a = publishing(&format!(
                "type: UdpPublisher, params: {{ address: '127.0.0.1:0', messages: [Ticks], quic: {{ cert: \
                 '{certs}/cert.pem', key: '{certs}/key.pem' }} }}"
            ));
            let port = a.with_node("out", |node: &UdpPublisher| node.port()).unwrap();
            let mut b = subscribing(&format!(
                "type: UdpSubscriber, params: {{ address: '127.0.0.1:{port}', {ticks}, quic: {{ ca: \
                 '{certs}/ca.pem' }} }}"
            ));
            wait_for("the connection", || {
                b.with_node("in", |node: &UdpSubscriber| node.connected()).unwrap()
                    && a.with_node("out", |node: &UdpPublisher| node.clients()).unwrap() == 1
            });
            (a, b)
        }
        _ => panic!("no case {case}"),
    }
}

/// The CPU time of the process so far: user and system. `None` off Unix.
#[cfg(unix)]
fn cpu_time() -> Option<Duration> {
    // SAFETY: rusage is plain integers, for which zeros are valid
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: `usage` is a valid rusage for the call to fill
    let result = unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
    assert_eq!(result, 0, "getrusage: {}", std::io::Error::last_os_error());
    let time = |time: libc::timeval| Duration::new(time.tv_sec as u64, time.tv_usec as u32 * 1000);
    Some(time(usage.ru_utime) + time(usage.ru_stime))
}

#[cfg(not(unix))]
fn cpu_time() -> Option<Duration> {
    None
}

fn main() {
    let only = std::env::var("CASE").ok();
    println!("case\tround\tpublisher wakes/s\tsubscriber wakes/s\tcpu ms/s");
    for case in CASES.into_iter().filter(|case| only.as_deref().is_none_or(|only| only == *case)) {
        for round in 1..=ROUNDS {
            let nodes = (case != "none").then(|| connected(case));
            std::thread::sleep(Duration::from_millis(100)); // the threads fall asleep
            let wakes = |nodes: &Option<Nodes>| nodes.as_ref().map_or((0, 0), Nodes::slept);
            let (start, cpu) = (Instant::now(), cpu_time());
            let before = wakes(&nodes);
            std::thread::sleep(IDLE);
            let after = wakes(&nodes);
            let seconds = start.elapsed().as_secs_f64();
            let cpu = cpu_time().zip(cpu).map(|(now, then)| now - then);
            let cpu =
                cpu.map_or_else(|| "-".into(), |cpu| format!("{:.1}", cpu.as_secs_f64() * 1000.0 / seconds));
            let per_second = |count: u64| count as f64 / seconds;
            println!(
                "{case}\t{round}\t{:.0}\t{:.0}\t{cpu}",
                per_second(after.0 - before.0),
                per_second(after.1 - before.1)
            );
            if let Some(nodes) = nodes {
                nodes.stop();
            }
        }
    }
}
