# nodenative-rs

A Rust version of the engine of [nodenative](https://github.com/nodenative/nodenative): nodes, symbols and messages,
created from a config file, and built for low latency.

```rust
use std::cell::Cell;

use nodenative::{MainSymbol, Node, NodeContext, NodeResult, Publisher, SymbolIdOf, SymbolTable, message};

#[message("md.Trade", version = 1)]
pub struct TradeMsg { price: i64, qty: u64 }
nodenative::register_message!(TradeMsg);

#[message("md.Volume", version = 1)]
pub struct VolumeMsg { qty: u64 }
nodenative::register_message!(VolumeMsg);

/// A part of an application: gets trades, and publishes their volume
struct VolumeNode {
    symbols: SymbolTable<MainSymbol>,
    total: Cell<u64>,
    volume: Publisher<VolumeMsg, MainSymbol>,
}

impl Node for VolumeNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe::<_, MainSymbol>("Trades", Self::on_trade)?; // trades of the symbols of the table main
        let volume = ctx.publisher::<_, MainSymbol>("Volume", &[])?;
        Ok(Self { symbols: ctx.symbol_table()?, total: Cell::new(0), volume })
    }
}

impl VolumeNode {
    fn on_trade(&self, symbol: SymbolIdOf<MainSymbol>, trade: &TradeMsg) {
        self.total.set(self.total.get() + trade.qty);
        println!("{}: {}", self.symbols.at(symbol.id), self.total.get());
        let _ = self.volume.publish(symbol, &VolumeMsg { qty: self.total.get() });
    }
}
nodenative::register_node!(VolumeNode);

fn main() -> std::process::ExitCode {
    # if true { return std::process::ExitCode::SUCCESS; }
    nodenative::run() // myengine -c engine.yaml
}
```

```yaml
symbols:
  - { type: main, capacity: 5000 }
nodes:
  - { type: FeedNode, params: { file: trades.csv } }
  - { type: VolumeNode }
```

## Status

The core of the engine, the threads of its nodes, LVC nodes, TCP and UDP publishers and subscribers that talk to the
C++ version, symbols and TLS included, the latencies of the nodes, and an HTTP server with plugins. [doc/README.md](doc/README.md) explains how it works, lists what is done and what the C++ version has that is
missing here, and why some things are different in Rust.

## Performance

Every hot path, from a `publish()` to an HTTP request, most of them against the C++ version, with what the numbers say
and how to run them: [doc/benchmarks.md](doc/benchmarks.md). The dispatcher, the rings between threads, the LVC, the
symbol tables, the record of a latency, a whole engine, a relay over TCP or UDP, URI templates, an HTTP round trip, and
tokio. The code and every result are in [bench](bench/README.md).

## Build

```bash
cargo test --workspace
cargo run --example engine -- -c crates/nodenative/examples/engine/engine.yaml -i demo --check
cargo bench                  # the dispatcher
bench/compare.sh             # the same against the C++ nodenative in ../nodenative
cargo doc --no-deps --open   # the API
```

`rust-toolchain.toml` pins the version of Rust. The oldest that works is 1.95.

[CI](.github/workflows/ci.yml) runs on every pull request and every push to `main`: the tests on Linux, macOS and
Windows, the build without the `runner` feature and of the benchmarks, `cargo fmt`, clippy and the docs without
warnings, ThreadSanitizer on the channel and the engine, and Miri on the core and the channel.

| Crate | Content |
|---|---|
| [`nodenative`](crates/nodenative) | What an application uses: re-exports the others. The sample and the benchmark. |
| [`nodenative-core`](crates/core) | The hot path: records, messages, symbols, the dispatcher |
| [`nodenative-macros`](crates/macros) | `#[message]`, `#[symbol]`, `#[element]` |
| [`nodenative-config`](crates/config) | YAML and JSON with comments, each value with its location, interpolation, `serde` |
| [`nodenative-channel`](crates/channel) | The Disruptor, a ring between threads, and the LastValueCache, the latest value of each cell: no locks |
| [`nodenative-engine`](crates/engine) | The registry, nodes, their threads, the engine, and `run()` |

## License

Copyright (C) 2026 Ion Lupascu.

nodenative-rs is free software under the [GNU Affero General Public License version 3](./LICENSE) (AGPLv3): you may use,
change and share it, and a program that includes it, distributed or offered to users over a network, gives its source
code under the same license. For use in a closed program, a commercial license is available: ask the maintainer
through the GitHub project.

Until 2026-12-22 nodenative-rs was under the GNU General Public License version 3. The crates it uses keep their own
licenses: see [THIRD_PARTY.md](./THIRD_PARTY.md). Contributions: see [CONTRIBUTING.md](CONTRIBUTING.md).
