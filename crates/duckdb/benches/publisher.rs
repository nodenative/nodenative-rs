//! DuckDbPublisher: what writing messages into a table of DuckDB costs, from the node's ring to the commit, on its
//! thread. The cases of `samples/duckdb_publisher_benchmark.cpp` of nodenative, but `copy`: the files of the node are
//! not there yet. A trade has 12 columns: the symbol's name, ids, prices, a flag (a `u8`, a `bool` in C++: records have
//! no bool), a text of up to 14 bytes, a time, a duration and 4 ints.
//!   batch N   N trades put in the ring while the node's thread waits, then let go: the time until written() has them,
//!             per row and per batch (append, N = 1, 16, 256, 4096)
//!   latest N  the same into a table of mode latest, N symbols: INSERT ... ON CONFLICT DO UPDATE
//!   latency   a trade, then the next once the node has written it: from its publish to written(), PAUSE_US
//!             between them (200 µs, as C++); the median and the 99th percentile of 2000. The node's thread sleeps
//!             after 1 ms without work (`wait: sleep`), the C++ one at once: with 200 µs, the Rust thread is awake
//!             when the trade comes, and the C++ one asleep. PAUSE_US=2000 lets the Rust thread sleep too.
//! The cases run in turns, ROUNDS times: the raw rounds are printed first, then the median, min and max of each case,
//! as the C++ program prints them.
//!
//!     ROUNDS=5 CASE=latest cargo bench -p nodenative-duckdb --bench publisher
//!
//! `bench/duckdb_publisher.sh` runs it with the C++ program, in turns. The machine must be idle: check uptime before
//! and after.

// The macros of the records name `::nodenative`
extern crate nodenative_core as nodenative;

use std::hint::black_box;
use std::io::Write;
use std::path::Path;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::{Duration, Instant};

use nodenative_config::parse_yaml;
use nodenative_core::{MainSymbol, Publisher, SymbolIdOf, element, message};
use nodenative_duckdb::{DuckDbCounters, DuckDbPublisher};
use nodenative_engine::{Engine, Node, NodeContext, NodeResult, Registry};

#[element]
struct Inner {
    x: i32,
    y: i32,
}

#[message("bench.Trade", version = 1)]
struct TradeMsg {
    id: u64,
    price: i64,
    qty: f64,
    buy: u8,
    #[text]
    note: [u8; 15],
    #[timestamp]
    time: i64,
    #[duration]
    age: i64,
    inner: Inner,
    levels: [i32; 2],
}

/// Publishes Trades and Positions from the engine's thread
struct Source {
    trades: Publisher<TradeMsg, MainSymbol>,
    positions: Publisher<TradeMsg, MainSymbol>,
}

impl Node for Source {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        Ok(Self { trades: ctx.publisher("Trades", &[])?, positions: ctx.publisher("Positions", &[])? })
    }
}

/// Holds the node's thread while the bench publishes a batch, as the closure that C++ posts to its loop
struct Pause {
    /// 1: asked, 2: holding the thread, 0: let go
    state: Arc<AtomicU8>,
}

impl Node for Pause {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.poll(Self::poll);
        Ok(Self { state: Arc::new(AtomicU8::new(0)) })
    }
}

impl Pause {
    fn poll(&self) -> bool {
        if self.state.compare_exchange(1, 2, Ordering::AcqRel, Ordering::Acquire).is_err() {
            return false;
        }
        while self.state.load(Ordering::Acquire) == 2 {
            std::hint::spin_loop();
        }
        true
    }
}

fn trade(id: u64) -> TradeMsg {
    let mut note = [0; 15];
    let _ = write!(&mut note[..14], "order {}", id % 100_000);
    TradeMsg {
        id,
        price: (id % 1000) as i64 * 100,
        qty: 1.5 * (id % 100) as f64,
        buy: (id % 2 == 1) as u8,
        note,
        time: 1_766_224_800_000_000_000 + id as i64 * 1_000,
        age: (id % 1000) as i64 * 1_000,
        inner: Inner { x: id as i32, y: -(id as i32) },
        levels: [7, id as i32],
    }
}

const SYMBOLS: usize = 4096;

struct Bench {
    engine: Engine,
    source: Rc<Source>,
    pause: Arc<AtomicU8>,
    counters: DuckDbCounters,
    symbols: Vec<SymbolIdOf<MainSymbol>>,
    id: u64,
}

impl Bench {
    fn new() -> Self {
        let mut registry = Registry::new();
        registry.add_message::<TradeMsg>().unwrap();
        registry.add_node::<Source>("Source").unwrap().add_node::<Pause>("Pause").unwrap();
        nodenative_duckdb::add_to(&mut registry).unwrap();
        let mut engine = Engine::new(registry);
        let config = "
symbols:
  - { type: main, capacity: 8192 }
threads:
  - { name: db }
nodes:
  - { name: source, type: Source }
  - { name: pause, type: Pause, thread: db }
  - name: toDuck
    type: DuckDbPublisher
    thread: db
    params: { messages: { Trades: {}, Positions: { mode: latest } }, capacity: 8192 }
";
        engine.configure(&parse_yaml(config, "bench.yaml").unwrap()).unwrap();
        engine.start().unwrap();
        let source: Rc<Source> = engine.node("source").unwrap();
        let pause = engine.with_node("pause", |pause: &Pause| pause.state.clone()).unwrap();
        let counters = engine.with_node("toDuck", |node: &DuckDbPublisher| node.counters()).unwrap();
        let table = engine.symbol_table::<MainSymbol>().unwrap();
        let symbols = (0..SYMBOLS)
            .map(|i| SymbolIdOf::new(table.get_index(&MainSymbol::new(&format!("S{i}")).unwrap()).unwrap()))
            .collect();
        Self { engine, source, pause, counters, symbols, id: 0 }
    }

    /// Waits until the node has written `rows` rows since the start
    fn wait_written(&self, rows: u64) {
        while self.counters.written() < rows {
            std::hint::spin_loop();
        }
    }

    /// ns per batch of n messages, published while the node's thread waits: the median of the batches
    fn batches(&mut self, n: usize, latest: bool, count: usize) -> f64 {
        let mut times = Vec::with_capacity(count);
        for _ in 0..count {
            self.pause.store(1, Ordering::Release);
            while self.pause.load(Ordering::Acquire) != 2 {
                std::hint::spin_loop();
            }
            let target = self.counters.written() + n as u64;
            for i in 0..n {
                self.id += 1;
                let msg = trade(self.id);
                let publisher = if latest { &self.source.positions } else { &self.source.trades };
                publisher.publish(self.symbols[i % SYMBOLS], &msg).unwrap();
            }
            let start = Instant::now();
            self.pause.store(0, Ordering::Release);
            self.wait_written(target);
            times.push(start.elapsed().as_nanos() as f64);
        }
        times.sort_by(f64::total_cmp);
        times[times.len() / 2]
    }

    /// ns from a publish to its row, for each of n trades one after the other, `pause` between them: sorted
    fn latencies(&mut self, n: usize, pause: Duration) -> Vec<f64> {
        let mut times = Vec::with_capacity(n);
        for i in 0..n {
            let target = self.counters.written() + 1;
            std::thread::sleep(pause);
            let start = Instant::now();
            self.id += 1;
            self.source.trades.publish(self.symbols[i % SYMBOLS], black_box(&trade(self.id))).unwrap();
            self.wait_written(target);
            times.push(start.elapsed().as_nanos() as f64);
        }
        times.sort_by(f64::total_cmp);
        times
    }
}

struct Case {
    name: String,
    /// ns per row (batch, latest), or ns (latency)
    rounds: Vec<f64>,
    per_batch: Vec<f64>,
    p99: Vec<f64>,
}

fn median(values: &[f64]) -> f64 {
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    sorted[sorted.len() / 2]
}

fn main() {
    let rounds: usize = std::env::var("ROUNDS").map_or(5, |v| v.parse().unwrap());
    let filter = std::env::var("CASE").unwrap_or_default();
    let pause = Duration::from_micros(std::env::var("PAUSE_US").map_or(200, |v| v.parse().unwrap()));
    let mut bench = Bench::new();
    let mut names: Vec<String> = [1, 16, 256, 4096].iter().map(|n| format!("batch {n}")).collect();
    names.extend([16, 256, 4096].iter().map(|n| format!("latest {n}")));
    names.push("latency".to_owned());
    let mut cases: Vec<Case> = names
        .into_iter()
        .filter(|name| name.contains(filter.as_str()))
        .map(|name| Case { name, rounds: Vec::new(), per_batch: Vec::new(), p99: Vec::new() })
        .collect();
    for round in 1..=rounds {
        for case in &mut cases {
            // The same table in each round
            bench.engine.query("DELETE FROM trades", Path::new(""), &[]).unwrap();
            if case.name == "latency" {
                let times = bench.latencies(2000, pause);
                case.rounds.push(times[times.len() / 2]);
                case.p99.push(times[times.len() * 99 / 100]);
                println!(
                    "round {round}  {:<12} p50 {:9.0} ns  p99 {:9.0} ns",
                    case.name,
                    case.rounds.last().unwrap(),
                    case.p99.last().unwrap()
                );
                continue;
            }
            let latest = case.name.starts_with("latest");
            let n: usize = case.name[case.name.find(' ').unwrap() + 1..].parse().unwrap();
            let count = 20.max(100_000 / n);
            let batch = bench.batches(n, latest, count);
            case.per_batch.push(batch);
            case.rounds.push(batch / n as f64);
            println!(
                "round {round}  {:<12} {:9.1} ns per row  {batch:10.0} ns per batch  ({count} batches)",
                case.name,
                case.rounds.last().unwrap()
            );
        }
    }
    println!("\nmedian of {rounds} rounds (min, max)");
    for case in &cases {
        let min = case.rounds.iter().copied().fold(f64::INFINITY, f64::min);
        let max = case.rounds.iter().copied().fold(0.0, f64::max);
        if case.name == "latency" {
            println!(
                "{:<12} p50 {:9.0} ns ({min:.0}, {max:.0})  p99 {:9.0} ns",
                case.name,
                median(&case.rounds),
                median(&case.p99)
            );
        } else {
            println!(
                "{:<12} {:9.1} ns per row ({min:.1}, {max:.1})  {:10.0} ns per batch",
                case.name,
                median(&case.rounds),
                median(&case.per_batch)
            );
        }
    }
    let counters = &bench.counters;
    println!(
        "written {} rows, {} commits, {} failed",
        counters.written(),
        counters.commits(),
        counters.failed()
    );
    bench.engine.stop().unwrap();
}
