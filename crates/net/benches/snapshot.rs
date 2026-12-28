//! The cost of a snapshot, the Rust mirror of `samples/snapshot_benchmark.cpp` of nodenative: when a subscriber asks
//! for the latest values, the TcpPublisher's thread encodes the latest message of every name and symbol, and the live
//! sends to every subscriber of the node wait meanwhile. It encodes them in parts of 64 KiB, the next one when the
//! subscriber took the last. Measures, for 1k, 10k and 100k symbols:
//!
//! - whole: the snapshot encoded at once, how long the live messages would wait;
//! - part: one part, how long they wait: its median and 99th percentile over every part of every round.
//!
//! A TcpPublisher with `snapshot` and `symbols: main` keeps a quote of each symbol, which a feed published; then the
//! bench encodes on the publisher's thread, into a stream of its own, as C++ does: the Symbol frames go with the values.
//!
//! ```text
//! cargo bench -p nodenative-net --bench snapshot          # 50 rounds
//! ROUNDS=30 cargo bench -p nodenative-net --bench snapshot
//! ```

use std::cell::Cell;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use nodenative::config::parse_yaml;
use nodenative::net::{TcpPublisher, add_nodes};
use nodenative::{
    Engine, MainSymbol, Node, NodeContext, NodeResult, Publisher, Registry, SymbolId, SymbolIdOf, message,
};
use serde::Deserialize;

#[message("bench.Quote", version = 1)]
struct QuoteMsg {
    bid: i64,
    ask: i64,
    bid_size: u64,
    ask_size: u64,
}

/// Bytes of a part, as the TcpPublisher sends them
const PART: usize = 64 << 10;

/// The feed publishes once it is set
static GO: AtomicBool = AtomicBool::new(false);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FeedParams {
    symbols: u64,
}

/// Puts SYM0, SYM1... into the table of `main`, and publishes a quote of each, once GO is set
struct FeedNode {
    ids: Vec<SymbolId>,
    sent: Cell<usize>,
    quotes: Publisher<QuoteMsg, MainSymbol>,
}

impl Node for FeedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let FeedParams { symbols } = ctx.params()?;
        let table = ctx.symbol_table::<MainSymbol>()?;
        let mut ids = Vec::new();
        for at in 0..symbols {
            ids.push(table.get_index(&MainSymbol::new(&format!("SYM{at}"))?)?);
        }
        ctx.poll(Self::poll);
        Ok(Self { ids, sent: Cell::new(0), quotes: ctx.publisher::<_, MainSymbol>("Quotes", &[])? })
    }
}

impl FeedNode {
    fn poll(&self) -> bool {
        let at = self.sent.get();
        if !GO.load(Ordering::Acquire) || at == self.ids.len() {
            return false;
        }
        self.sent.set(at + 1);
        let symbol = at as i64;
        let quote = QuoteMsg { bid: symbol * 100, ask: symbol * 100 + 1, bid_size: 10, ask_size: 20 };
        self.quotes.publish(SymbolIdOf::new(self.ids[at]), &quote).unwrap();
        true
    }
}

/// A TcpPublisher that keeps the latest quote of each of `count` symbols
fn engine(count: u64) -> Engine {
    let mut registry = Registry::new();
    registry.add_message::<QuoteMsg>().unwrap();
    registry.add_node::<FeedNode>("Feed").unwrap();
    add_nodes(&mut registry).unwrap();
    let capacity = count * 2;
    let config = format!(
        "
symbols: [{{ type: main, capacity: {capacity} }}]
threads: [{{ name: feed }}, {{ name: io }}]
nodes:
  - {{ name: feed, type: Feed, thread: feed, params: {{ symbols: {count} }} }}
  - {{ name: out, type: TcpPublisher, thread: io, params: {{ listen: '127.0.0.1:0', messages: [Quotes], symbols: main, \
         snapshot: true, capacity: {capacity} }} }}
"
    );
    let mut engine = Engine::new(registry);
    engine.configure(&parse_yaml(&config, "snapshot.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    GO.store(true, Ordering::Release);
    let deadline = Instant::now() + Duration::from_secs(60);
    while engine.with_node("out", |node: &TcpPublisher| node.sent()).unwrap() < count {
        assert!(Instant::now() < deadline, "waited 60 s for the quotes");
        std::thread::sleep(Duration::from_millis(1));
    }
    GO.store(false, Ordering::Release);
    engine
}

/// The snapshot in parts of `part` bytes, on the publisher's thread: its bytes, and the ns of each part
fn snapshot(engine: &mut Engine, part: usize) -> (usize, Vec<u64>) {
    engine
        .with_node("out", move |node: &TcpPublisher| node.time_snapshot(part))
        .unwrap()
        .expect("started, snapshot")
}

fn median(values: &mut [u64]) -> u64 {
    values.sort_unstable();
    values[values.len() / 2]
}

fn main() {
    let rounds: usize =
        std::env::var("ROUNDS").map_or(50, |rounds| rounds.parse().expect("ROUNDS: a number"));
    println!(
        "{:<8} {:>14} {:>14} {:>8} {:>14} {:>14}",
        "symbols", "bytes", "whole (us)", "parts", "part p50 (us)", "part p99 (us)"
    );
    for count in [1000, 10_000, 100_000] {
        let mut engine = engine(count);
        let (mut wholes, mut parts) = (Vec::new(), Vec::new());
        let (mut bytes, mut count_of_parts) = (0, 0);
        for _ in 0..rounds {
            let (whole, at_once) = snapshot(&mut engine, usize::MAX);
            bytes = whole;
            wholes.extend(at_once);
            let (in_parts, times) = snapshot(&mut engine, PART);
            assert_eq!(in_parts, whole, "the same bytes in parts");
            count_of_parts = times.len();
            parts.extend(times);
        }
        engine.stop().unwrap();
        parts.sort_unstable();
        println!(
            "{count:<8} {bytes:>14} {:>14.1} {count_of_parts:>8} {:>14.1} {:>14.1}",
            median(&mut wholes) as f64 / 1000.0,
            parts[parts.len() / 2] as f64 / 1000.0,
            parts[parts.len() * 99 / 100] as f64 / 1000.0
        );
    }
}
