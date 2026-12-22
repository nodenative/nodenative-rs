# Benchmarks

The code, the scripts and the results of the benchmarks. What they say is in
[doc/benchmarks.md](../doc/benchmarks.md).

| Bench | What | Rust | C++ | Results |
|---|---|---|---|---|
| `dispatcher` | `publish()` to the subscribers of one thread | [dispatcher.rs](../crates/nodenative/benches/dispatcher.rs) | [dispatcher.cpp](cpp/dispatcher.cpp) | [2026-12-21](results/2026-12-21-i9-9980HK.tsv), [again](results/2026-12-21-i9-9980HK-all.tsv) |
| `ring` | a frame between threads through a Disruptor | [ring.rs](../crates/channel/benches/ring.rs) | [ring.cpp](cpp/ring.cpp) | [2026-12-21](results/2026-12-21-i9-9980HK-all.tsv) |
| `lvc` | writes and reads of a last value cache | [lvc.rs](../crates/channel/benches/lvc.rs) | [lvc.cpp](cpp/lvc.cpp) | [2026-12-22](results/2026-12-22-i9-9980HK-lvc-read.tsv); [before nodenative PR 14](results/2026-12-21-i9-9980HK-lvc.tsv), [before the Rust read by index](results/2026-12-21-i9-9980HK-lvc-d8a27bb.tsv) |
| `symbols` | finding and adding symbols | [symbols.rs](../crates/core/benches/symbols.rs) | [symbols.cpp](cpp/symbols.cpp) | [2026-12-21](results/2026-12-21-i9-9980HK-all.tsv), [SymbolKey](results/2026-12-22-i9-9980HK-symbols-key.tsv) |
| `latency` | reading the clock, and recording a latency | [latency.rs](../crates/core/benches/latency.rs) | [latency.cpp](cpp/latency.cpp) | [2026-12-22](results/2026-12-22-i9-9980HK-latency.tsv), [the designs](results/2026-12-22-i9-9980HK-latency-designs.txt) |
| `relay` | a round trip over TCP or UDP through a relay, Rust or C++ | [relay.rs](../crates/net/benches/relay.rs) | the C++ sample engine, configured by relay.rs | [2026-12-22](results/2026-12-22-i9-9980HK-relay.tsv), [symbols](results/2026-12-22-i9-9980HK-relay-symbols.tsv), [symbols and TLS](results/2026-12-22-i9-9980HK-relay-tls.tsv), [UDP](results/2026-12-22-i9-9980HK-relay-udp.tsv) |
| `tokio` | the dispatcher and the ring against tokio | [tokio.rs](../crates/nodenative/benches/tokio.rs) | | [2026-12-21](results/2026-12-21-i9-9980HK-tokio.tsv) |

Each C++ program has the same cases and the same harness as its Rust one: the same sizes, the same loops, the same
statistics. A program prints a line for each case: its name, then the fastest sample, the median and the 99th
percentile, in nanoseconds for one operation.

## Run them

```bash
cargo bench -p nodenative-channel --bench ring       # one Rust bench
CASE=round cargo bench -p nodenative-channel --bench ring   # only the cases with this text

bench/compare.sh 7 bench/results/mine.tsv            # Rust and C++: 7 rounds, all values in mine.tsv
BENCHES="ring lvc" bench/compare.sh                  # some of them: dispatcher, ring, lvc, symbols, latency
```

`compare.sh` builds four programs for each bench in `target/compare/<bench>/`: C++ with `-O2` (as nodenative builds by
default) and with `-O3 -flto`, Rust as `cargo build --release` builds by default and with the profile of this workspace
(fat LTO, one codegen unit). It runs them in turns, so that a change of the speed of the machine hits all of them, and
prints the median of the rounds. It needs the sources of nodenative in `../nodenative`, or `NODENATIVE=folder`, and the
headers of OpenSSL (`OPENSSL_ROOT_DIR=folder` if it doesn't find them). It refuses to run when the load of the machine
is above 3; `FORCE=1` runs anyway.

The C++ Disruptor uses its `SpscRing` for one publisher and one subscriber. `-DNN_RING_SLOTS` makes it use its ring of
slots, as Rust always does:

```bash
cpp=../nodenative
c++ -std=c++23 -O2 -DNDEBUG -DNN_RING_SLOTS -DQUILL_DISABLE_NON_PREFIXED_MACROS -I$cpp/include \
  -I$cpp/deps/quill/include bench/cpp/ring.cpp $cpp/src/util/{Disruptor,Endpoints,SpscRing}.cpp -o /tmp/ring-slots
/tmp/ring-slots
```

The tokio bench is Rust only, and doesn't need nodenative's sources:

```bash
cargo bench -p nodenative --bench tokio
```

## Results

`results/<date>-<machine>[-<benches>].tsv`, a line for each case, program and round: `bench`, `program` (`cpp`,
`cpp-lto`, `rust`, `rust-lto`), `case`, `fastest`, `median`, `p99`. The tables of the doc take, for each case and
program, the median of its rounds' medians. The first file, of the dispatcher alone, has no `bench` column.

Numbers of a laptop are noisy: the doc says the load of the machine for each run, and which differences are noise.
