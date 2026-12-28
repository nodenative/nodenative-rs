//! Latency of publishing a message in the engine: to a subscriber on the same thread (a dispatcher), and to a node on
//! another thread through a Disruptor node, whose thread spins, yields or sleeps when it has nothing to do, through a
//! ThrottleDisruptor that lets them all pass (Rust only), and through a ConflatedDisruptor. The next message is
//! published as soon as the last one is handled, or 100 µs or 3 ms later: a thread that sleeps when it has nothing to
//! do does it after 1 ms, then each message wakes it. Then the throughput through them, and the CPU that the reader's
//! thread uses while it has nothing to do (Unix). The mirror of `samples/engine_benchmark.cpp` of the C++ version, with
//! the same message, cases and output: `bench/engine.sh` runs both. C++ has no case 3 ms apart (its thread sleeps at
//! once, 100 µs apart) and no idle table.
//!
//! usage: `cargo bench -p nodenative --bench engine [-- MESSAGES [PUBLISHER_CPU READER_CPU]]`. The CPUs pin the threads
//! (Linux only). The machine must be idle: check uptime.
//! `CASE=...` runs only the cases that contain the text.

use std::hint::black_box;
use std::net::UdpSocket;
use std::rc::Rc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
#[cfg(unix)]
use std::time::Duration;
use std::time::Instant;

use nodenative::config::parse_yaml;
use nodenative::{
    Engine, Interest, MainSymbol, Node, NodeContext, NodeResult, Publisher, Registry, SymbolId, SymbolIdOf,
    Watched, message, pin_thread,
};
use serde::Deserialize;

/// Nanoseconds of a steady clock
fn now() -> i64 {
    static START: OnceLock<Instant> = OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_nanos() as i64
}

#[message("bench.Tick", version = 1)]
struct TickMsg {
    /// [`now`], nanoseconds. `sent` in C++: `time` is the field that a ThrottleDisruptor reads.
    #[timestamp]
    time: i64,
    seq: u64,
    price: i64,
    qty: u64,
}

/// Publishes Ticks on the thread that calls `publish()`: the thread that starts the engine
struct FeedNode {
    ticks: Publisher<TickMsg, MainSymbol>,
}

impl Node for FeedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        Ok(Self { ticks: ctx.publisher::<_, MainSymbol>("Ticks", &[])? })
    }
}

impl FeedNode {
    fn publish(&self, seq: u64, time: i64) {
        let tick = TickMsg { time, seq, price: seq as i64 * 10, qty: 3 };
        self.ticks.publish(SymbolIdOf::new(SymbolId(seq % 8)), &tick).unwrap();
    }
}

/// What a reader records: the latency of each message, and how many it received
struct Record {
    latencies: Box<[AtomicI64]>,
    received: AtomicU64,
    /// The highest seq received, plus one: 0 before the first. Not the seq of the last message: through a
    /// ConflatedDisruptor, an older message of another symbol may come after the newest one.
    last: AtomicU64,
}

impl Record {
    fn new(latencies: usize) -> Self {
        let latencies = (0..latencies).map(|_| AtomicI64::new(0)).collect();
        Self { latencies, received: AtomicU64::new(0), last: AtomicU64::new(0) }
    }

    fn on_tick(&self, tick: &TickMsg) {
        let count = self.received.load(Ordering::Relaxed);
        if let Some(latency) = self.latencies.get(count as usize) {
            latency.store(now() - tick.time, Ordering::Relaxed);
        }
        self.received.store(count + 1, Ordering::Relaxed);
        // One thread receives: no read-modify-write needed
        if tick.seq + 1 > self.last.load(Ordering::Relaxed) {
            self.last.store(tick.seq + 1, Ordering::Release);
        }
    }

    /// Until the reader got `seq`, or a newer one. The empty loop of C++: a spin hint (`pause`) would add tens of
    /// nanoseconds to each wait.
    #[allow(clippy::missing_spin_loop)]
    fn wait_for(&self, seq: u64) {
        while self.last.load(Ordering::Acquire) <= seq {}
    }
}

/// The record of the run, which the readers take when the engine creates them
static RECORD: Mutex<Option<Arc<Record>>> = Mutex::new(None);

/// Subscribes Ticks: on the thread that publishes, or on another one
struct ReaderNode;

impl Node for ReaderNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let record = RECORD.lock().unwrap().clone().expect("the run sets it");
        ctx.subscribe::<_, MainSymbol>("Ticks", move |_: &Self, _, tick: &TickMsg| record.on_tick(tick))?;
        Ok(Self)
    }
}

/// The port of the socket of the SocketReader of the run
static PORT: Mutex<Option<u16>> = Mutex::new(None);

#[derive(Deserialize)]
struct SocketParams {
    /// The socket wakes the sleeping thread, instead of the poller looking every interval
    watch: bool,
}

/// The socket of a SocketReader
enum Socket {
    Watched(Watched<UdpSocket>),
    Polled(UdpSocket),
}

/// Reads datagrams on its thread: each has the seq and the time of a Tick
struct SocketReaderNode {
    socket: Socket,
    record: Arc<Record>,
}

impl Node for SocketReaderNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let SocketParams { watch } = ctx.params()?;
        let socket = UdpSocket::bind("127.0.0.1:0")?;
        socket.set_nonblocking(true)?;
        *PORT.lock().unwrap() = Some(socket.local_addr()?.port());
        let socket = if watch {
            Socket::Watched(ctx.watcher().watch(socket, Interest::Read)?)
        } else {
            Socket::Polled(socket)
        };
        ctx.poll(Self::read);
        Ok(Self { socket, record: RECORD.lock().unwrap().clone().expect("the run sets it") })
    }
}

impl SocketReaderNode {
    fn read(&self) -> bool {
        let socket = match &self.socket {
            Socket::Watched(socket) => socket,
            Socket::Polled(socket) => socket,
        };
        let mut any = false;
        let mut bytes = [0; 16];
        while let Ok(16) = socket.recv(&mut bytes) {
            let (seq, time) = bytes.split_at(8);
            let (seq, time) =
                (u64::from_ne_bytes(seq.try_into().unwrap()), i64::from_ne_bytes(time.try_into().unwrap()));
            self.record.on_tick(&TickMsg { time, seq, price: 0, qty: 0 });
            any = true;
        }
        any
    }
}

/// The node between the threads
#[derive(Clone, Copy)]
enum Bus {
    Disruptor,
    /// A ThrottleDisruptor of 1 ns: the times of a symbol grow by 8 at least, so all pass
    Throttle,
    /// A ConflatedDisruptor: the reader gets the latest message of each symbol, and the last one always
    Conflated,
    /// No node: datagrams to a socket of the reader, which the thread watches, or the reader polls every 50 µs
    Udp {
        watched: bool,
    },
}

struct Run {
    name: &'static str,
    /// The `wait` of the reader's thread; `None`: the same thread
    wait: Option<&'static str>,
    bus: Bus,
    /// Nanoseconds between the receipt of a message and the next publish: a thread that sleeps when it has nothing to
    /// do sleeps after 1 ms
    pause: i64,
}

impl Run {
    const fn new(name: &'static str, wait: Option<&'static str>, bus: Bus) -> Self {
        Self { name, wait, bus, pause: 0 }
    }

    const fn apart(name: &'static str, wait: &'static str, pause: i64) -> Self {
        Self { name, wait: Some(wait), bus: Bus::Disruptor, pause }
    }

    /// Datagrams 3 ms apart to a thread that sleeps: it sleeps between them
    const fn udp(name: &'static str, watched: bool) -> Self {
        Self { name, wait: Some("sleep"), bus: Bus::Udp { watched }, pause: 3_000_000 }
    }
}

/// Sends the messages of a run: publishes a Tick, or sends a datagram to the socket of the reader
enum Sender {
    Feed(Rc<FeedNode>),
    Udp(UdpSocket),
}

impl Sender {
    fn new(run: &Run, feed: Rc<FeedNode>) -> Self {
        let Bus::Udp { .. } = run.bus else { return Self::Feed(feed) };
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket.connect(("127.0.0.1", PORT.lock().unwrap().expect("the reader bound it"))).unwrap();
        Self::Udp(socket)
    }

    fn send(&self, seq: u64, time: i64) {
        match self {
            Self::Feed(feed) => feed.publish(seq, time),
            Self::Udp(socket) => {
                let mut bytes = [0; 16];
                bytes[..8].copy_from_slice(&seq.to_ne_bytes());
                bytes[8..].copy_from_slice(&time.to_ne_bytes());
                socket.send(&bytes).unwrap();
            }
        }
    }
}

fn config(run: &Run, reader_cpu: Option<usize>) -> String {
    let yaml = "symbols: [{ type: main, capacity: 8 }]\n";
    let Some(wait) = run.wait else {
        return format!(
            "{yaml}nodes:\n  - {{ name: feed, type: Feed }}\n  - {{ name: sink, type: Reader }}\n"
        );
    };
    let cpu = reader_cpu.map_or(String::new(), |cpu| format!(", cpu: {cpu}"));
    if let Bus::Udp { watched } = run.bus {
        // Watched, only the socket wakes the thread
        let interval = if watched { ", interval: 1s" } else { "" };
        return format!(
            "{yaml}threads: [{{ name: reader, wait: {wait}{cpu}{interval} }}]\nnodes:\n  \
             - {{ name: feed, type: Feed }}\n  \
             - {{ name: reader, type: SocketReader, thread: reader, params: {{ watch: {watched} }} }}\n"
        );
    }
    let bus = match run.bus {
        Bus::Disruptor => "{ name: bus, type: Disruptor, params: { capacity: 4096, messages: [Ticks] } }",
        Bus::Throttle => {
            "{ name: bus, type: ThrottleDisruptor, params: { capacity: 4096, symbols: main, messages: { Ticks: 1ns } } }"
        }
        Bus::Conflated => {
            "{ name: bus, type: ConflatedDisruptor, params: { symbols: main, messages: [Ticks] } }"
        }
        Bus::Udp { .. } => unreachable!("above"),
    };
    format!(
        "{yaml}threads: [{{ name: reader, wait: {wait}{cpu} }}]\nnodes:\n  - {bus}\n  - {{ name: feed, type: Feed }}\n  - \
         {{ name: reader, type: Reader, thread: reader }}\n"
    )
}

/// Starts an engine for a run that records into `record`
fn start(run: &Run, record: &Arc<Record>, reader_cpu: Option<usize>) -> (Engine, std::rc::Rc<FeedNode>) {
    *RECORD.lock().unwrap() = Some(record.clone());
    let mut registry = Registry::new();
    registry.add_message::<TickMsg>().unwrap();
    registry.add_node::<FeedNode>("Feed").unwrap().add_node::<ReaderNode>("Reader").unwrap();
    registry.add_node::<SocketReaderNode>("SocketReader").unwrap();
    let mut engine = Engine::new(registry);
    engine.configure(&parse_yaml(&config(run, reader_cpu), "benchmark.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    let feed = engine.node::<FeedNode>("feed").expect("on this thread");
    (engine, feed)
}

fn percentile(sorted: &[i64], p: f64) -> i64 {
    sorted[(sorted.len() - 1).min((sorted.len() as f64 * p) as usize)]
}

/// One message at a time: the next one once the reader got the last, so that none waits in a queue. With a pause
/// longer than the 100 µs of C++, fewer messages: they take as long as there.
fn latency(run: &Run, count: u64, reader_cpu: Option<usize>) {
    const PAUSE: i64 = 100_000;
    let count = if run.pause > PAUSE { (count * PAUSE as u64 / run.pause as u64).max(1) } else { count };
    let warmup = count / 10;
    let record = Arc::new(Record::new((warmup + count) as usize));
    let (mut engine, feed) = start(run, &record, reader_cpu);
    let sender = Sender::new(run, feed);
    for seq in 0..warmup + count {
        sender.send(seq, now());
        record.wait_for(seq);
        let until = now() + run.pause;
        while run.pause > 0 && now() < until {}
    }
    drop(sender);
    engine.stop().unwrap();
    let mut sorted: Vec<i64> =
        record.latencies[warmup as usize..].iter().map(|latency| latency.load(Ordering::Relaxed)).collect();
    sorted.sort_unstable();
    println!(
        "{:<46} {:>8} {:>8} {:>8} {:>8}",
        run.name,
        percentile(&sorted, 0.5),
        percentile(&sorted, 0.99),
        percentile(&sorted, 0.999),
        sorted[sorted.len() - 1]
    );
}

/// As many messages as the publisher can: nanoseconds per message, until the reader got the last. The time of a message
/// is its seq (0 in C++): a throttle lets them all pass.
fn throughput(run: &Run, count: u64, reader_cpu: Option<usize>) {
    let record = Arc::new(Record::new(0));
    let (mut engine, feed) = start(run, &record, reader_cpu);
    let warmup = count / 10;
    for seq in 0..warmup {
        feed.publish(seq, seq as i64);
    }
    record.wait_for(warmup - 1);
    let before = record.received.load(Ordering::Relaxed);
    let start = now();
    for seq in warmup..warmup + count {
        let seq = black_box(seq);
        feed.publish(seq, seq as i64);
    }
    let published = now();
    record.wait_for(warmup + count - 1);
    let end = now();
    let received = record.received.load(Ordering::Relaxed) - before;
    drop(feed);
    engine.stop().unwrap();
    println!(
        "{:<46} {:>8.1} {:>8.1} {:>8.1} {:>8.1}%",
        run.name,
        (published - start) as f64 / count as f64,
        (end - start) as f64 / count as f64,
        count as f64 * 1e3 / (end - start) as f64,
        100.0 * received as f64 / count as f64
    );
}

/// The CPU time of this process, user and system, in microseconds
#[cfg(unix)]
fn cpu_time() -> (i64, i64) {
    // SAFETY: an rusage is plain data, for which zeroes are valid
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: getrusage() writes the struct it is given, which lives until it returns
    let status = unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
    assert_eq!(status, 0, "getrusage: {}", std::io::Error::last_os_error());
    // Casts to other types on every system: tv_usec is an i32 on macOS, an i64 on Linux
    let micros = |time: libc::timeval| {
        Duration::new(time.tv_sec as u64, time.tv_usec as u32 * 1000).as_micros() as i64
    };
    (micros(usage.ru_utime), micros(usage.ru_stime))
}

/// The CPU that the process uses for a second after a message, while the reader's thread has nothing to do: this
/// thread sleeps meanwhile
#[cfg(unix)]
fn idle(run: &Run, reader_cpu: Option<usize>) {
    let record = Arc::new(Record::new(1));
    let (mut engine, feed) = start(run, &record, reader_cpu);
    let sender = Sender::new(run, feed);
    sender.send(0, now());
    record.wait_for(0);
    let (start, (user, system)) = (now(), cpu_time());
    std::thread::sleep(Duration::from_secs(1));
    let (end, (user_end, system_end)) = (now(), cpu_time());
    drop(sender);
    engine.stop().unwrap();
    let (user, system) = ((user_end - user) as f64 / 1e3, (system_end - system) as f64 / 1e3);
    let wall = (end - start) as f64 / 1e6;
    println!(
        "{:<46} {:>8.1} {:>8.1} {:>8.1} {:>8.0}",
        run.name,
        100.0 * (user + system) / wall,
        user,
        system,
        wall
    );
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).filter(|arg| !arg.starts_with('-')).collect();
    let count = args.first().map_or(Some(100_000), |arg| arg.parse().ok().filter(|&count| count > 0));
    let cpus = match &args[..] {
        [_, publisher, reader] => publisher.parse().ok().zip(reader.parse().ok()).map(Some),
        [] | [_] => Some(None),
        _ => None,
    };
    let (Some(count), Some(cpus)) = (count, cpus) else {
        eprintln!("usage: engine [MESSAGES [PUBLISHER_CPU READER_CPU]]");
        std::process::exit(2);
    };
    let reader_cpu = cpus.map(|(publisher, reader): (usize, usize)| {
        if let Err(error) = pin_thread(publisher) {
            eprintln!("can't pin the publisher to CPU {publisher}: {error}");
        }
        reader
    });
    let sink = AtomicI64::new(0);
    let clock_start = now();
    for _ in 0..1_000_000 {
        sink.store(now(), Ordering::Relaxed);
    }
    let clock_cost = (now() - clock_start) as f64 / 1e6;

    let runs = [
        Run::new("same thread (a dispatcher)", None, Bus::Disruptor),
        Run::new("Disruptor, reader thread spin", Some("spin"), Bus::Disruptor),
        Run::new("Disruptor, reader thread yield", Some("yield"), Bus::Disruptor),
        Run::new("Disruptor, reader thread sleep", Some("sleep"), Bus::Disruptor),
        Run::new("ThrottleDisruptor 1ns, reader thread spin", Some("spin"), Bus::Throttle),
        Run::new("ConflatedDisruptor, reader thread spin", Some("spin"), Bus::Conflated),
        Run::new("ConflatedDisruptor, reader thread sleep", Some("sleep"), Bus::Conflated),
        Run::apart("Disruptor, reader thread spin, 100 us apart", "spin", 100_000),
        Run::apart("Disruptor, reader thread sleep, 100 us apart", "sleep", 100_000),
        Run::apart("Disruptor, reader thread sleep, 3 ms apart", "sleep", 3_000_000),
        Run::udp("UDP polled, reader thread sleep, 3 ms apart", false),
        Run::udp("UDP watched, reader thread sleep, 3 ms apart", true),
    ];
    let chosen = |run: &&Run| std::env::var("CASE").map_or(true, |case| run.name.contains(&case));
    println!(
        "Latency of one message, from before publish() to its handler, {count} messages (ns; a clock read: {clock_cost:.0})"
    );
    println!("{:<46} {:>8} {:>8} {:>8} {:>8}", "", "p50", "p99", "p99.9", "max");
    for run in runs.iter().filter(chosen) {
        latency(run, count, reader_cpu);
    }
    println!("\nThroughput, messages published as fast as possible, {} messages", count * 10);
    println!("{:<46} {:>8} {:>8} {:>8} {:>9}", "", "ns/pub", "ns/msg", "M msg/s", "handled");
    // The same as without a pause
    for run in runs.iter().filter(chosen).filter(|run| run.pause == 0) {
        throughput(run, count * 10, reader_cpu);
    }
    #[cfg(unix)]
    {
        println!(
            "\nIdle, the CPU of the process for a second after a message, while the reader has nothing to do"
        );
        println!("{:<46} {:>8} {:>8} {:>8} {:>8}", "", "% core", "user ms", "sys ms", "ms");
        // The UDP runs too: the reader sleeps, and polls its socket or is woken by it
        let idle_runs = |run: &&Run| {
            run.wait.is_some()
                && match run.bus {
                    Bus::Disruptor => run.pause == 0,
                    Bus::Udp { .. } => true,
                    Bus::Throttle | Bus::Conflated => false,
                }
        };
        for run in runs.iter().filter(chosen).filter(idle_runs) {
            idle(run, reader_cpu);
        }
    }
}
