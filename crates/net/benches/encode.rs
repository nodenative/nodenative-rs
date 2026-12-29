//! The cost of a message in the code of the network nodes, without their sockets, the Rust mirror of
//! `samples/net_encode_benchmark.cpp` of nodenative: the encoding of a TcpPublisher into a stream, then the reading of
//! these frames by a UdpSubscriber, per message. A message without `SymbolIdOf` fields, and one with three: two stocks,
//! and an option whose symbol names a stock. The bench calls the code of each node on its thread (`with_node`); no node
//! publishes into the publisher's ring, and none subscribes to what the subscriber publishes.
//!
//! ```text
//! cargo bench -p nodenative-net --bench encode
//! ROUNDS=50 cargo bench -p nodenative-net --bench encode
//! MODE=same cargo bench -p nodenative-net --bench encode
//! ```
//!
//! Prints, for each message, the median of ROUNDS rounds (25) of 1000 messages, in ns per message. The subscriber's
//! table of stocks has another symbol first, so that the IDs differ. With `MODE=same` (`same`, the second argument of
//! the C++ program), it starts empty, and the messages name the symbols in the order of their IDs at first: its tables
//! get the publisher's IDs. The machine must be idle: check `uptime`.

use nodenative::config::parse_yaml;
use nodenative::net::{BenchSource, BenchStream, TcpPublisher, UdpSubscriber, add_nodes};
use nodenative::{
    Engine, MainSymbol, Node, NodeContext, NodeResult, Publisher, Registry, SymbolId, SymbolIdOf, message,
    symbol,
};

#[symbol("bench.RefStock", version = 1)]
struct StockSym {
    #[parent]
    h: MainSymbol,
    currency: u32,
    lot_size: u32,
}

#[symbol("bench.RefOption", version = 1)]
struct OptionSym {
    #[parent]
    h: MainSymbol,
    underlying: SymbolIdOf<StockSym>,
    strike: i64,
}

/// 32 bytes, as RefMsg
#[message("bench.Plain", version = 1)]
struct PlainMsg {
    qty: u64,
    a: u64,
    b: u64,
    c: u64,
}

#[message("bench.Ref", version = 1)]
struct RefMsg {
    qty: u64,
    a: SymbolIdOf<StockSym>,
    b: SymbolIdOf<StockSym>,
    c: SymbolIdOf<OptionSym>,
}

const MESSAGES: usize = 1000;
const SYMBOLS: usize = 8;

/// Declares the names that the TcpPublisher sends, and publishes nothing: the bench gives it the messages
struct NamesNode {
    _plain: Publisher<PlainMsg, StockSym>,
    _refs: Publisher<RefMsg, StockSym>,
}

impl Node for NamesNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        Ok(Self {
            _plain: ctx.publisher::<_, StockSym>("Plain", &[])?,
            _refs: ctx.publisher::<_, StockSym>("Ref", &[])?,
        })
    }
}

const TABLES: &str = "symbols:
  - { type: bench.RefStock, capacity: 64 }
  - { type: bench.RefOption, capacity: 64 }
";

fn engine(nodes: &str) -> Engine {
    let mut registry = Registry::new();
    registry.add_symbol::<StockSym>().unwrap().add_symbol::<OptionSym>().unwrap();
    registry.add_message::<PlainMsg>().unwrap().add_message::<RefMsg>().unwrap();
    registry.add_node::<NamesNode>("Names").unwrap();
    add_nodes(&mut registry).unwrap();
    let mut engine = Engine::new(registry);
    engine.configure(&parse_yaml(&format!("{TABLES}nodes:\n{nodes}"), "encode.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    engine
}

/// The records of the messages of a name, one after the other, and the size of each
struct Records {
    name: &'static str,
    words: Vec<u64>,
    size: usize,
}

impl Records {
    fn of<T: bytemuck::Pod>(name: &'static str, messages: &[T]) -> Self {
        let bytes = size_of_val(messages);
        let mut words = vec![0u64; bytes.div_ceil(8)];
        bytemuck::cast_slice_mut::<u64, u8>(&mut words)[..bytes]
            .copy_from_slice(bytemuck::cast_slice(messages));
        Self { name, words, size: size_of::<T>() }
    }
}

fn median(values: &mut [u64]) -> f64 {
    values.sort_unstable();
    values[values.len() / 2] as f64 / MESSAGES as f64
}

fn main() {
    let rounds: usize =
        std::env::var("ROUNDS").map_or(25, |rounds| rounds.parse().expect("ROUNDS: a number"));
    let same = std::env::var("MODE").is_ok_and(|mode| mode == "same");
    let mut out = engine(
        "  - { name: names, type: Names, thread: feed }
  - { name: node, type: TcpPublisher, thread: io, params: { listen: '127.0.0.1:0', messages: [Plain, Ref], symbols: \
         bench.RefStock } }
",
    );
    let stocks = out.symbol_table::<StockSym>().unwrap();
    let options = out.symbol_table::<OptionSym>().unwrap();
    let (mut stock_ids, mut option_ids) = (Vec::new(), Vec::new());
    for i in 0..SYMBOLS {
        let stock = StockSym { h: MainSymbol::new(&format!("S{i}")).unwrap(), currency: 840, lot_size: 0 };
        stock_ids.push(stocks.get_index(&stock).unwrap());
        let underlying = SymbolIdOf::new(*stock_ids.last().unwrap());
        let option =
            OptionSym { h: MainSymbol::new(&format!("S{i} C100")).unwrap(), underlying, strike: 100 };
        option_ids.push(options.get_index(&option).unwrap());
    }
    let symbols: Vec<SymbolId> = (0..MESSAGES).map(|i| stock_ids[i % SYMBOLS]).collect();
    let plain: Vec<PlainMsg> = (0..MESSAGES as u64).map(|i| PlainMsg { qty: i, a: i, b: i, c: i }).collect();
    let refs: Vec<RefMsg> = (0..MESSAGES)
        .map(|i| RefMsg {
            qty: i as u64,
            a: SymbolIdOf::new(stock_ids[(i + 1) % SYMBOLS]),
            b: SymbolIdOf::new(stock_ids[(i + 2) % SYMBOLS]),
            c: SymbolIdOf::new(option_ids[(if same { i } else { i + 3 }) % SYMBOLS]),
        })
        .collect();

    let mut input = engine(
        "  - { name: node, type: UdpSubscriber, thread: io, params: { address: '127.0.0.1:0', messages: { Plain: \
         bench.Plain, Ref: bench.Ref }, symbols: bench.RefStock } }
",
    );
    if !same {
        let other = StockSym { h: MainSymbol::new("OTHER").unwrap(), currency: 0, lot_size: 0 };
        input.symbol_table::<StockSym>().unwrap().get_index(&other).unwrap(); // other IDs
    }

    println!("{:<8} {:>16} {:>16}", "message", "encode (ns)", "read (ns)");
    let runs = [Records::of("plain", &plain), Records::of("refs", &refs)];
    let names = ["Plain", "Ref"];
    let mut times = [(Vec::new(), Vec::new()), (Vec::new(), Vec::new())];
    let mut stream = Some(BenchStream::default());
    let mut source = Some(BenchSource::default());
    let symbols = std::sync::Arc::new(symbols);
    let runs: Vec<_> = runs.into_iter().map(std::sync::Arc::new).collect();
    for round in 0..=rounds {
        for (r, run) in runs.iter().enumerate() {
            // In turns: the encoding, then the reading of its frames
            let (mut sending, records, symbols, name) =
                (stream.take().unwrap(), run.clone(), symbols.clone(), names[r]);
            let (sending, encoded, frames) = out
                .with_node("node", move |node: &TcpPublisher| {
                    let bytes = bytemuck::cast_slice::<u64, u8>(&records.words);
                    let ns = node.time_encode(&mut sending, name, &symbols, bytes, records.size);
                    // Aligned to 8, as the records of a datagram
                    let mut frames = vec![0u64; sending.frames().len() / 8];
                    bytemuck::cast_slice_mut::<u64, u8>(&mut frames).copy_from_slice(sending.frames());
                    (sending, ns, frames)
                })
                .unwrap();
            stream = Some(sending);
            let mut reading = source.take().unwrap();
            let (reading, read) = input
                .with_node("node", move |node: &UdpSubscriber| {
                    let ns = node.time_read(&mut reading, bytemuck::cast_slice(&frames));
                    (reading, ns)
                })
                .unwrap();
            source = Some(reading);
            if round > 0 {
                // The first sends the Names and the symbols
                times[r].0.push(encoded.expect("started"));
                times[r].1.push(read.expect("whole and valid frames"));
            }
        }
    }
    for (run, (encoded, read)) in runs.iter().zip(&mut times) {
        println!("{:<8} {:>16.1} {:>16.1}", run.name, median(encoded), median(read));
    }
    let counts = input
        .with_node("node", |node: &UdpSubscriber| (node.received(), node.dropped(), node.translated()))
        .unwrap();
    let copied = if same { 0 } else { (rounds + 1) * MESSAGES }; // the messages with fields
    assert_eq!(
        counts,
        (((rounds + 1) * MESSAGES * 2) as u64, 0, copied as u64),
        "received, dropped and copied"
    );
    out.stop().unwrap();
    input.stop().unwrap();
}
