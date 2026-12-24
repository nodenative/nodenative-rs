# Benchmarks

The code, the scripts and the results of the benchmarks. What they say is in
[doc/benchmarks.md](../doc/benchmarks.md).

| Bench | What | Rust | C++ | Results |
|---|---|---|---|---|
| `dispatcher` | `publish()` to the subscribers of one thread | [dispatcher.rs](../crates/nodenative/benches/dispatcher.rs) | [dispatcher.cpp](cpp/dispatcher.cpp) | [2026-12-21](results/2026-12-21-i9-9980HK.tsv), [again](results/2026-12-21-i9-9980HK-all.tsv), [text forms](results/2026-12-22-i9-9980HK-dispatcher-text-forms.tsv) |
| `ring` | a frame between threads through a Disruptor | [ring.rs](../crates/channel/benches/ring.rs) | [ring.cpp](cpp/ring.cpp) | [2026-12-21](results/2026-12-21-i9-9980HK-all.tsv) |
| `lvc` | writes and reads of a last value cache | [lvc.rs](../crates/channel/benches/lvc.rs) | [lvc.cpp](cpp/lvc.cpp) | [2026-12-22](results/2026-12-22-i9-9980HK-lvc-read.tsv); [before nodenative PR 14](results/2026-12-21-i9-9980HK-lvc.tsv), [before the Rust read by index](results/2026-12-21-i9-9980HK-lvc-d8a27bb.tsv) |
| `lvc_cycle` | a cycle that reads each cell 1 to 8 times: straight from a last value cache, through an `LvcCycleCache`, or through an `LvcCycleTransform` | [lvc_cycle.rs](../crates/channel/benches/lvc_cycle.rs) | [lvc_cycle.cpp](cpp/lvc_cycle.cpp) | [2026-12-23](results/2026-12-23-i9-9980HK-lvc-cycle.tsv), [harness](results/2026-12-23-i9-9980HK-lvc-cycle-harness.tsv), [smoke](results/2026-12-23-i9-9980HK-lvc-cycle-smoke.tsv) |
| `lvc_local` | push against pull: a ring drained into an `LvcLocal` at each cycle, against an `LvcCycleTransform` of a last value cache | [lvc_local.rs](../crates/channel/benches/lvc_local.rs) | [lvc_local.cpp](cpp/lvc_local.cpp) | [2026-12-23](results/2026-12-23-i9-9980HK-lvc-local.tsv), [placement](results/2026-12-23-i9-9980HK-lvc-local-placement.txt), [smoke](results/2026-12-23-i9-9980HK-lvc-local-smoke.txt) |
| `symbols` | finding, adding and filling symbols | [symbols.rs](../crates/core/benches/symbols.rs) | [symbols.cpp](cpp/symbols.cpp) | [2026-12-24](results/2026-12-24-i9-9980HK-symbols-fill.tsv), [fill](results/2026-12-24-i9-9980HK-symbols-fill-turns.tsv), [SymbolKey](results/2026-12-22-i9-9980HK-symbols-key.tsv) |
| `latency` | reading the clock, and recording a latency | [latency.rs](../crates/core/benches/latency.rs) | [latency.cpp](cpp/latency.cpp) | [2026-12-22](results/2026-12-22-i9-9980HK-latency.tsv), [the designs](results/2026-12-22-i9-9980HK-latency-designs.txt) |
| `relay` | a round trip over TCP, UDP or QUIC through a relay, Rust or C++ | [relay.rs](../crates/net/benches/relay.rs) | the C++ sample engine, configured by relay.rs | [2026-12-22](results/2026-12-22-i9-9980HK-relay.tsv), [symbols](results/2026-12-22-i9-9980HK-relay-symbols.tsv), [symbols and TLS](results/2026-12-22-i9-9980HK-relay-tls.tsv), [UDP](results/2026-12-22-i9-9980HK-relay-udp.tsv), [snapshot](results/2026-12-24-i9-9980HK-snapshot-hot.tsv), [UDP recovery](results/2026-12-24-i9-9980HK-udp-recovery.tsv), [UDP Parts](results/2026-12-24-i9-9980HK-udp-parts.tsv), [QUIC](results/2026-12-24-i9-9980HK-relay-quic.tsv), [UDP before and after QUIC](results/2026-12-24-i9-9980HK-udp-quic.tsv), [QUIC recovery](results/2026-12-24-i9-9980HK-quic-recovery.tsv) |
| `announce` | what an announcement of 10000 symbols costs a UdpSubscriber | [announce.rs](../crates/net/benches/announce.rs) | | [2026-12-22](results/2026-12-22-i9-9980HK-announce.tsv) |
| `announcing` | the latency of messages over UDP while 10000 symbols are announced every 50 ms | [announcing.rs](../crates/net/benches/announcing.rs) | | [2026-12-22](results/2026-12-22-i9-9980HK-announcing.tsv) |
| `send` | the stage `send` of a UdpPublisher, with and without `recovery`, and of a TcpPublisher, as they measure it; bursts through a TcpPublisher, with and without `conflate`, and with symbols from a table | [send.rs](../crates/net/benches/send.rs) | | [2026-12-22](results/2026-12-22-i9-9980HK-send.tsv), [conflation](results/2026-12-24-i9-9980HK-send-conflate.tsv), [snapshot](results/2026-12-24-i9-9980HK-snapshot-hot.tsv), [aligned](results/2026-12-24-i9-9980HK-snapshot-hot-a64.tsv), [UDP recovery](results/2026-12-24-i9-9980HK-udp-recovery.tsv), [UDP Parts](results/2026-12-24-i9-9980HK-udp-parts.tsv), [UDP heartbeat after a loss](results/2026-12-24-i9-9980HK-udp-loss-heartbeat.tsv), [UDP before and after QUIC](results/2026-12-24-i9-9980HK-udp-quic.tsv), [QUIC recovery](results/2026-12-24-i9-9980HK-quic-recovery.tsv) |
| `snapshot` | the latest value of every symbol, for a subscriber that asks: encoded at once, or in parts of 64 KiB | [snapshot.rs](../crates/net/benches/snapshot.rs) | `samples/snapshot_benchmark.cpp` of nodenative, built by its CMake | [2026-12-24](results/2026-12-24-i9-9980HK-snapshot.txt), [reserved](results/2026-12-24-i9-9980HK-snapshot-reserve.txt), [smoke](results/2026-12-24-i9-9980HK-snapshot-smoke.txt) |
| `uri_template` | matching a URI template on a path, with and without values | [uri_template.rs](../crates/http/benches/uri_template.rs) | [uri_template.cpp](cpp/uri_template.cpp), with RE2 of the C++ build | [2026-12-22](results/2026-12-22-i9-9980HK-uri-template-children.tsv), [before](results/2026-12-22-i9-9980HK-uri-template.tsv) |
| `round_trip` | an HTTP request to a StaticFile and its response, Rust or C++ server, HTTP/1.1 to HTTP/3 | [round_trip.rs](../crates/http/benches/round_trip.rs) | the C++ sample engine, configured by round_trip.rs | [lighter](results/2026-12-22-i9-9980HK-round-trip-lighter.tsv), [2026-12-22](results/2026-12-22-i9-9980HK-round-trip.tsv), [smoke](results/2026-12-22-i9-9980HK-round-trip-smoke.tsv), [h3 smoke](results/2026-12-22-i9-9980HK-round-trip-h3-smoke.tsv), [every version](results/2026-12-22-i9-9980HK-round-trip-h3.tsv) |
| `http_cpu` | the CPU time and the allocations of an HTTP request, Rust or C++ server | [http_cpu.sh](http_cpu.sh), with [serve.rs](../crates/http/examples/serve.rs) and [http_client.py](http_client.py) | the C++ sample engine | [2026-12-22](results/2026-12-22-i9-9980HK-http-cpu-hyper.tsv), [one run](results/2026-12-22-i9-9980HK-http-cpu.tsv), [variants](results/2026-12-22-i9-9980HK-http-cpu-variants.txt) |
| `engine` | the latency of one message and the throughput, in a whole engine: to a node of the same thread, and through a Disruptor, ThrottleDisruptor or ConflatedDisruptor node to another thread | [engine.rs](../crates/nodenative/benches/engine.rs), run by [engine.sh](engine.sh) | `samples/engine_benchmark.cpp` of nodenative, built by its CMake | [2026-12-22](results/2026-12-22-i9-9980HK-engine.tsv), [smoke](results/2026-12-22-i9-9980HK-engine-smoke.tsv), [2026-12-23 ConflatedDisruptor](results/2026-12-23-i9-9980HK-engine-conflated-2.tsv) |
| `tokio` | the dispatcher and the ring against tokio | [tokio.rs](../crates/nodenative/benches/tokio.rs) | | [2026-12-21](results/2026-12-21-i9-9980HK-tokio.tsv) |

Each C++ program has the same cases and the same harness as its Rust one: the same sizes, the same loops, the same
statistics. A program prints a line for each case: its name, then the fastest sample, the median and the 99th
percentile, in nanoseconds for one operation.

## Run them

```bash
cargo bench -p nodenative-channel --bench ring       # one Rust bench
CASE=round cargo bench -p nodenative-channel --bench ring   # only the cases with this text

bench/compare.sh 7 bench/results/mine.tsv            # Rust and C++: 7 rounds, all values in mine.tsv
BENCHES="ring lvc" bench/compare.sh                  # some of: dispatcher ring lvc lvc_cycle lvc_local symbols
                                                     # latency uri_template
```

`compare.sh` builds four programs for each bench in `target/compare/<bench>/`: C++ with `-O2` (as nodenative builds by
default) and with `-O3 -flto`, Rust as `cargo build --release` builds by default and with the profile of this workspace
(fat LTO, one codegen unit). It runs them in turns, so that a change of the speed of the machine hits all of them, and
prints the median of the rounds. It needs the sources of nodenative in `../nodenative`, or `NODENATIVE=folder`, and the
headers of OpenSSL (`OPENSSL_ROOT_DIR=folder` if it doesn't find them). It refuses to run when the load of the machine
is above 3; `FORCE=1` runs anyway.

Since nodenative PR 40, the C++ Disruptor uses its ring of slots for one publisher and one subscriber too, as Rust
always does. `-DNNATIVE_DISRUPTOR_SPSC=1` makes it take its `SpscRing` there, the design that the
[Rings](../doc/benchmarks.md#rings) table measured:

```bash
cpp=../nodenative
c++ -std=c++23 -O2 -DNDEBUG -DNNATIVE_DISRUPTOR_SPSC=1 -DQUILL_DISABLE_NON_PREFIXED_MACROS -I$cpp/include \
  -I$cpp/deps/quill/include bench/cpp/ring.cpp $cpp/src/util/{Disruptor,Endpoints,SpscRing}.cpp -o /tmp/ring-spsc
/tmp/ring-spsc
```

With a nodenative before PR 40, `-DNN_RING_SLOTS` makes `ring.cpp` take the slots instead.

The relay and the HTTP round trip run a server in turns: a Rust engine, and the C++ sample engine of a build of
nodenative when `NODENATIVE_CPP_ENGINE` names it (Rust only without it):

```bash
NODENATIVE_CPP_ENGINE=$PWD/../nodenative/out/cmake/engine_sample cargo bench -p nodenative-http --bench round_trip
bench/http_cpu.sh 3 100000       # the CPU of a request in the Rust and the C++ servers, from ps
```

The engine bench runs the C++ `engine_benchmark` of a build of nodenative and its Rust mirror in turns, with the same
message, cases and tables, and prints the median of the rounds. Copy the C++ program first when another build may
replace it during the run:

```bash
bench/engine.sh 5 bench/results/mine.tsv                  # 5 rounds, every row in mine.tsv
MESSAGES=10000 CPP_ENGINE=/tmp/engine_benchmark bench/engine.sh 1   # a copy of the C++ program
cargo bench -p nodenative --bench engine -- 10000         # Rust only; CASE=spin runs the cases with this text
cargo bench -p nodenative --bench engine -- 10000 2 3     # the publisher pinned to CPU 2, the reader to 3 (Linux)
```

The snapshot bench has a C++ mirror in nodenative, `samples/snapshot_benchmark.cpp`, built by its CMake. Run them
in turns by hand, with the same rounds:

```bash
ROUNDS=30 cargo bench -p nodenative-net --bench snapshot  # 30 rounds per size, 50 by default
../nodenative/out/cmake/snapshot_benchmark 30             # C++: the rounds as its argument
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

### Every run

Every run is kept, also those that the tables of the doc don't use: a run on a loaded machine, a run that stopped. The
relay prints `relay`, `case`, `round`, `fastest`, `median`, `p99`, in µs, and round_trip the same with `server`. All of them on the i9-9980HK laptop, macOS. An
empty cell: the section of the doc says it.

| File | When | nodenative (C++) | Load | What it is |
|---|---|---|---|---|
| [2026-12-21-i9-9980HK.tsv](results/2026-12-21-i9-9980HK.tsv) | 2026-12-21 | | | the dispatcher alone: [Dispatcher](../doc/benchmarks.md#dispatcher) |
| [2026-12-21-i9-9980HK-all.tsv](results/2026-12-21-i9-9980HK-all.tsv) | 2026-12-21 | | | dispatcher, ring, symbols: the tables of the doc |
| [2026-12-21-i9-9980HK-lvc.tsv](results/2026-12-21-i9-9980HK-lvc.tsv) | 2026-12-21 | `b7aaf9b`, before its PR 14 | 3 to 11 | [LVC, before nodenative PR 14](../doc/benchmarks.md#before-nodenative-pr-14) |
| [2026-12-21-i9-9980HK-lvc-d8a27bb.tsv](results/2026-12-21-i9-9980HK-lvc-d8a27bb.tsv) | 2026-12-21 | `d8a27bb` | | [LVC](../doc/benchmarks.md#lvc) |
| [2026-12-21-i9-9980HK-tokio.tsv](results/2026-12-21-i9-9980HK-tokio.tsv) | 2026-12-21 | | | [Tokio](../doc/benchmarks.md#tokio) |
| [2026-12-22-i9-9980HK-lvc-read.tsv](results/2026-12-22-i9-9980HK-lvc-read.tsv) | 2026-12-22 | `d8a27bb` | 2.5 to 2.7 | [LVC](../doc/benchmarks.md#lvc), reading a cell |
| [2026-12-22-i9-9980HK-symbols-key.tsv](results/2026-12-22-i9-9980HK-symbols-key.tsv) | 2026-12-22 01:45 | | 2.7 | [SymbolKey](../doc/benchmarks.md#symbolkey): `main` and the branch, in turns |
| [2026-12-22-i9-9980HK-latency.tsv](results/2026-12-22-i9-9980HK-latency.tsv) | 2026-12-22 | `176e354` | 2.8 to 3.2 | [Latency](../doc/benchmarks.md#latency) |
| [2026-12-22-i9-9980HK-latency-designs.txt](results/2026-12-22-i9-9980HK-latency-designs.txt) | 2026-12-22 | | 4 to 7 | [the designs of the record](../doc/benchmarks.md#the-design-of-the-record) |
| [2026-12-22-i9-9980HK-relay.tsv](results/2026-12-22-i9-9980HK-relay.tsv) | 2026-12-22 00:47 | `ff9265d` | 2.6 to 3.2 | [TCP relay](../doc/benchmarks.md#tcp-relay), plain |
| [2026-12-22-i9-9980HK-relay-symbols-loaded.tsv](results/2026-12-22-i9-9980HK-relay-symbols-loaded.tsv) | 2026-12-22 01:45 | `bd4265d` | 2.7 to 4.7, 8 to 11 over 5 minutes | plain and symbols, 5 rounds; its `engine_sample` was rebuilt at 01:45:28, during the run: rounds 3 and 4 take 29 µs. Not in the tables. |
| [2026-12-22-i9-9980HK-relay-symbols.tsv](results/2026-12-22-i9-9980HK-relay-symbols.tsv) | 2026-12-22 01:47 | `bd4265d` | 2.4, then 104 | plain and symbols; a C++ build started in round 2, and the run stopped in round 3. Round 1 was in the doc until the run of 03:47 replaced it. |
| [2026-12-22-i9-9980HK-relay-tls-loaded.tsv](results/2026-12-22-i9-9980HK-relay-tls-loaded.tsv) | 2026-12-22 03:33 | `7af767d` | 9.2 | TLS only, a first look: Rust 48 to 50 µs, C++ 56 to 61. Not in the tables. |
| [2026-12-22-i9-9980HK-relay-hung.tsv](results/2026-12-22-i9-9980HK-relay-hung.tsv) | 2026-12-22 03:38 | `7af767d` | 2.9 to 3.9 | plain, symbols, TLS: hung in round 3, on the bug of `TcpSubscriber::connected()` |
| [2026-12-22-i9-9980HK-relay-hangs.txt](results/2026-12-22-i9-9980HK-relay-hangs.txt) | 2026-12-22 03:39 to 03:41 | `7af767d` | not kept | four runs of plain to find that bug: three hung, and the C++ log says `connected, from message 2` |
| [2026-12-22-i9-9980HK-relay-tls.tsv](results/2026-12-22-i9-9980HK-relay-tls.tsv) | 2026-12-22 03:47 | `7af767d` | 2.5 to 3.8 | [With symbols, and with TLS](../doc/benchmarks.md#with-symbols-and-with-tls), after the fix |
| [2026-12-22-i9-9980HK-relay-udp-smoke.tsv](results/2026-12-22-i9-9980HK-relay-udp-smoke.tsv) | 2026-12-22 04:17 | `7af767d` | 3.3 to 3.8 | UDP only, before the full run: the same as it |
| [2026-12-22-i9-9980HK-relay-udp.tsv](results/2026-12-22-i9-9980HK-relay-udp.tsv) | 2026-12-22 04:21 | `engine_sample` of 03:29 (`7af767d`) | 2.9 to 4.4 | [Over UDP](../doc/benchmarks.md#over-udp), with the four cases |
| [2026-12-22-i9-9980HK-announce-smoke.tsv](results/2026-12-22-i9-9980HK-announce-smoke.tsv) | 2026-12-22 09:52 | | 5.7 | the announcement bench, a first run before the fix |
| [2026-12-22-i9-9980HK-announce.tsv](results/2026-12-22-i9-9980HK-announce.tsv) | 2026-12-22 09:54 | | 2.9 | [An announcement of the symbols](../doc/benchmarks.md#an-announcement-of-the-symbols): before and after, in turns |
| [2026-12-22-i9-9980HK-announcing-smoke.tsv](results/2026-12-22-i9-9980HK-announcing-smoke.tsv) | 2026-12-22 10:02 to 10:07 | | 2.6 to 3.6 | the announcing bench while it was written, and the designs tried. Bench 1 measured the first messages behind the 10000 first Symbols (p99.9 of 3.4 ms after the fix too); bench 2 waits for them; bench 3 adds the case without announcement. A datagram a step, every 5 µs and every 10 µs: the same within the noise. |
| [2026-12-22-i9-9980HK-announcing-loaded.tsv](results/2026-12-22-i9-9980HK-announcing-loaded.tsv), [its log](results/2026-12-22-i9-9980HK-announcing-loaded.log) | 2026-12-22 10:09 | | 2.5, then 24.7: a C++ build | before and after in turns, 5 rounds. Round 5 is the build (medians of 2 ms); rounds 1 to 4 agree with the run that followed. Not in the tables. |
| [2026-12-22-i9-9980HK-announcing.tsv](results/2026-12-22-i9-9980HK-announcing.tsv), [its log](results/2026-12-22-i9-9980HK-announcing.log) | 2026-12-22 10:17 | | 2.8 to 3.5 | [Messages during an announcement](../doc/benchmarks.md#messages-during-an-announcement): before and after in turns, 5 rounds, each after the load fell below 3 |
| [2026-12-22-i9-9980HK-announcing-quiet.tsv](results/2026-12-22-i9-9980HK-announcing-quiet.tsv), [its log](results/2026-12-22-i9-9980HK-announcing-quiet.log) | 2026-12-22 10:19 | | 2.6 to 3.4 | `CASE=quiet`, the build after first, 6 rounds: the medians without announcement are the same |
| [2026-12-22-i9-9980HK-send-smoke.tsv](results/2026-12-22-i9-9980HK-send-smoke.tsv) | 2026-12-22 10:31 | | 2.9 to 3.1 | the send bench, twice before the change: the medians within 30 ns |
| [2026-12-22-i9-9980HK-send-second-flush.tsv](results/2026-12-22-i9-9980HK-send-second-flush.tsv), [its log](results/2026-12-22-i9-9980HK-send-second-flush.log) | 2026-12-22 10:28 | | 2.9 to 3.5 | before and a first version of the change, which flushed again after the periodic work, in turns, the order swapped each round, 10 rounds: TCP 74 ns faster in each round, UDP the same. That second flush changed nothing the tests see, and went. |
| [2026-12-22-i9-9980HK-send.tsv](results/2026-12-22-i9-9980HK-send.tsv), [its log](results/2026-12-22-i9-9980HK-send.log) | 2026-12-22 10:35 | | 2.7 to 3.3 | [The stage `send`](../doc/benchmarks.md#the-stage-send): before and after in turns, the order swapped each round, 10 rounds |
| [2026-12-22-i9-9980HK-uri-template-link.log](results/2026-12-22-i9-9980HK-uri-template-link.log) | 2026-12-22 11:39 | `a94d868` | 4.3 | the first build of the URI template bench: abseil needs CoreFoundation on macOS. No numbers. |
| [2026-12-22-i9-9980HK-uri-template-smoke.tsv](results/2026-12-22-i9-9980HK-uri-template-smoke.tsv), [its log](results/2026-12-22-i9-9980HK-uri-template-smoke.log) | 2026-12-22 11:40 | `a94d868` | 3.9 to 7.8 | 1 round, before two fixes: Rust matched with regex-lite (850 ns a regex match, against 164 for RE2) and allocated the name of each value (122 ns a simple extract, against 71). Not in the tables. |
| [2026-12-22-i9-9980HK-uri-template-refused.log](results/2026-12-22-i9-9980HK-uri-template-refused.log) | 2026-12-22 11:46 | `a94d868` | 2.7, then 3.1 after its build | refused by compare.sh: it checks the load after building, and the C++ build raised it. No numbers. |
| [2026-12-22-i9-9980HK-uri-template.tsv](results/2026-12-22-i9-9980HK-uri-template.tsv), [its log](results/2026-12-22-i9-9980HK-uri-template.log) | 2026-12-22 11:48 | `a94d868` | 2.8 to 2.1 | 5 rounds with the `regex` crate, before the children of a value were kept: regex extract 609 ns against 461 for C++. [URI templates](../doc/benchmarks.md#uri-templates), second column. |
| [2026-12-22-i9-9980HK-uri-template-children.tsv](results/2026-12-22-i9-9980HK-uri-template-children.tsv), [its log](results/2026-12-22-i9-9980HK-uri-template-children.log) | 2026-12-22 11:49 | `a94d868` | 2.4 to 2.3 | [URI templates](../doc/benchmarks.md#uri-templates), the children of a value kept: regex extract 320 ns |
| [2026-12-22-i9-9980HK-round-trip-smoke.tsv](results/2026-12-22-i9-9980HK-round-trip-smoke.tsv) | 2026-12-22 12:26 | `c643d0c` | 7.0, then 2.4 ([log](results/2026-12-22-i9-9980HK-round-trip-smoke.log)) | [HTTP round trip](../doc/benchmarks.md#http-round-trip), 5 rounds on a loaded machine, to check both servers: each median within 1 µs of the full run, but C++ `h1`: 49.3 against 46.8. Not in the tables. |
| [2026-12-22-i9-9980HK-round-trip.tsv](results/2026-12-22-i9-9980HK-round-trip.tsv) | 2026-12-22 12:28 | `c643d0c` | 2.3, 5 over 5 minutes ([log](results/2026-12-22-i9-9980HK-round-trip.log)) | [HTTP round trip](../doc/benchmarks.md#http-round-trip) |
| [2026-12-22-i9-9980HK-round-trip-writev.tsv](results/2026-12-22-i9-9980HK-round-trip-writev.tsv) | 2026-12-22 12:35 | `c643d0c` | 2.8 to 2.0 ([log](results/2026-12-22-i9-9980HK-round-trip-writev.log)) | `h1` and `h1-100k` with hyper's `writev` (as it is) and `writev(false)`, in turns, 2 turns of 5 rounds: no gain, and 3 µs more for 100 KiB |
| [2026-12-22-i9-9980HK-http-cpu-variants.txt](results/2026-12-22-i9-9980HK-http-cpu-variants.txt) | 2026-12-22 12:38 to 12:50 | `c643d0c` | 2.3 to 2.6 | the CPU of a request in variants of the server: without timers, a current-thread runtime, hyper only; allocations; what `sample` showed. Runs of one turn each. |
| [2026-12-22-i9-9980HK-http-cpu.tsv](results/2026-12-22-i9-9980HK-http-cpu.tsv) | 2026-12-22 12:51 | `c643d0c` | 2.5 | [The CPU of a request](../doc/benchmarks.md#the-cpu-of-a-request): `http_cpu.sh`, 3 rounds |
| [2026-12-22-i9-9980HK-http-cpu-hyper.tsv](results/2026-12-22-i9-9980HK-http-cpu-hyper.tsv) | 2026-12-22 12:54 | `c643d0c` | 2.5 to 1.9 | [The CPU of a request](../doc/benchmarks.md#the-cpu-of-a-request): the server and hyper only, in turns, 3 turns |
| [2026-12-22-i9-9980HK-http-cpu-check.tsv](results/2026-12-22-i9-9980HK-http-cpu-check.tsv) | 2026-12-22 12:56 | `c643d0c` | 1.7 | `http_cpu.sh 1 2000`, to check the script as the doc runs it: `ps` counts hundredths of a second, so 2000 requests give steps of 5 µs. Not in the tables. |
| [2026-12-22-i9-9980HK-http-cpu-lighter.tsv](results/2026-12-22-i9-9980HK-http-cpu-lighter.tsv) | 2026-12-22 13:23 | `c643d0c` | 2.6 to 2.0 | [A lighter request](../doc/benchmarks.md#a-lighter-request): `http_cpu.sh` before and after the allocations only, 3 turns: 10 allocations to 6, the CPU within the noise of `ps`. Not in the tables. |
| [2026-12-22-i9-9980HK-http-respond-lighter.txt](results/2026-12-22-i9-9980HK-http-respond-lighter.txt) | 2026-12-22 13:32 to 13:45 | | 2.3 to 3.3 | [A lighter request](../doc/benchmarks.md#a-lighter-request): the time of `respond` inside the server, each step against the one before, in turns |
| [2026-12-22-i9-9980HK-round-trip-lighter.tsv](results/2026-12-22-i9-9980HK-round-trip-lighter.tsv) | 2026-12-22 13:45 | `c643d0c` | 2.9, then 1.4 to 2.6 ([log](results/2026-12-22-i9-9980HK-round-trip-lighter.log)) | [A lighter request](../doc/benchmarks.md#a-lighter-request): `round_trip` before and after, 2 turns, each with C++ |
| [2026-12-22-i9-9980HK-round-trip-h3-smoke.tsv](results/2026-12-22-i9-9980HK-round-trip-h3-smoke.tsv) | 2026-12-22 19:56 | `549a741`, its `engine_sample` of 17:18 | 6.4, then 5.0 ([log](results/2026-12-22-i9-9980HK-round-trip-h3-smoke.log)) | [HTTP/3](../doc/benchmarks.md#http3): `CASE=h3`, 5 rounds on a loaded machine, to check both servers. Indicative. |
| [2026-12-22-i9-9980HK-round-trip-h3.tsv](results/2026-12-22-i9-9980HK-round-trip-h3.tsv) | 2026-12-22 21:31 | an `engine_sample` of 20:36, between `4b0023d` and `ad05d32`, copied before the run | 2.5, then 2.3 ([log](results/2026-12-22-i9-9980HK-round-trip-h3.log)) | [Every version at a low load](../doc/benchmarks.md#every-version-at-a-low-load): all six cases, HTTP/1.1 to HTTP/3, 5 rounds |
| [2026-12-22-i9-9980HK-http-cpu-lighter-final.tsv](results/2026-12-22-i9-9980HK-http-cpu-lighter-final.tsv) | 2026-12-22 13:54 | `c643d0c` | 2.6 | [A lighter request](../doc/benchmarks.md#a-lighter-request): `http_cpu.sh` before and after, 3 turns |
| [2026-12-22-i9-9980HK-engine-smoke.tsv](results/2026-12-22-i9-9980HK-engine-smoke.tsv) | 2026-12-22 23:17 | an `engine_benchmark` of 20:36, between `5a30c37` and `f29b9ab`, copied before the run | 14.4 ([log](results/2026-12-22-i9-9980HK-engine-smoke.log)) | `engine.sh 1` with 10000 messages, to check both programs and the script: its summary failed on macOS awk, fixed since. Columns: program, round, table, case, then p50, p99, p99.9, max (ns) or ns/pub, ns/msg, M msg/s, handled %. Indicative. |
| [2026-12-22-i9-9980HK-engine-command.txt](results/2026-12-22-i9-9980HK-engine-command.txt) | 2026-12-22 23:18 | | 8.3 | `CASE=same cargo bench -p nodenative --bench engine -- 10000`, to check the command of this page, and a count of 0, which prints the usage. Indicative. |
| [2026-12-22-i9-9980HK-engine.tsv](results/2026-12-22-i9-9980HK-engine.tsv) | 2026-12-22 23:32 | an `engine_benchmark` of 20:36, between `4b0023d` and `ad05d32`, copied before the run | 2.9 to 3.3 ([log](results/2026-12-22-i9-9980HK-engine.log)) | [Engine](../doc/benchmarks.md#engine): `engine.sh 5`, C++ and two Rust programs in turns. `rust-before` is this branch, the tables' Rust; `rust` is the ThrottleDisruptor branch stacked on it, with its case: [ThrottleDisruptor](../doc/benchmarks.md#throttledisruptor). |
| [2026-12-22-i9-9980HK-dispatcher-text-forms.tsv](results/2026-12-22-i9-9980HK-dispatcher-text-forms.tsv) | 2026-12-22 15:12 | | 4.2 to 5.1 | [With the fields of records](../doc/benchmarks.md#with-the-fields-of-records): the dispatcher of main and of the text forms, Rust LTO only, in turns, 5 rounds. Columns: side, round, case, fastest, median, p99, in ns. |
| [2026-12-23-i9-9980HK-engine-conflated-smoke.txt](results/2026-12-23-i9-9980HK-engine-conflated-smoke.txt) | 2026-12-23 11:00 | | 4.7 | `CASE=ConflatedDisruptor` of the engine bench, 10000 messages, to check its two new cases. Indicative. |
| [2026-12-23-i9-9980HK-engine-conflated.tsv](results/2026-12-23-i9-9980HK-engine-conflated.tsv) | 2026-12-23 11:00 | an `engine_benchmark` of 10:42, built from changes in progress on `e045aad`, copied before the run | 2.8, then 2.5 ([log](results/2026-12-23-i9-9980HK-engine-conflated.log)) | `engine.sh 5` with the ConflatedDisruptor cases, before the fix of `wait_for()` below. Its numbers are in the [ConflatedDisruptor](../doc/benchmarks.md#conflateddisruptor) text, not in the tables. |
| [2026-12-23-i9-9980HK-engine-conflated-sleep.txt](results/2026-12-23-i9-9980HK-engine-conflated-sleep.txt) | 2026-12-23 11:01 | | 1.9, then 3.6 | The latency of 4 cases, 5 times each, to look at the two speeds of the sleeping reader. Stopped by hand in run 2: the bench spun in `wait_for()`, a bug of the bench, fixed since ([ConflatedDisruptor](../doc/benchmarks.md#conflateddisruptor)). |
| [2026-12-23-i9-9980HK-engine-conflated-repeat.txt](results/2026-12-23-i9-9980HK-engine-conflated-repeat.txt) | 2026-12-23 11:14 | | 2.9 | `CASE=ConflatedDisruptor`, 15 times, after the fix: none stopped, and the two speeds of the sleeping reader. |
| [2026-12-23-i9-9980HK-engine-conflated-2.tsv](results/2026-12-23-i9-9980HK-engine-conflated-2.tsv) | 2026-12-23 11:14 | an `engine_benchmark` of 10:42, built from changes in progress on `e045aad`, copied before the run | 2.9, then 2.5 ([log](results/2026-12-23-i9-9980HK-engine-conflated-2.log)) | [ConflatedDisruptor](../doc/benchmarks.md#conflateddisruptor): `engine.sh 5` after the fix, the numbers of the tables. |
| [2026-12-23-i9-9980HK-run-them.txt](results/2026-12-23-i9-9980HK-run-them.txt) | 2026-12-23 11:59 to 12:16 | `40177ff`; copies of its `engine_sample` of 2026-12-22 20:36 and `engine_benchmark` of 11:40 | 9.6, then 1.8 to 6: indicative | each command of [Run them](../doc/benchmarks.md#run-them) once, with 1 round or 10000 messages where a script takes a count, to check that it runs: all did |
| [2026-12-23-i9-9980HK-ring-cpp-spsc.txt](results/2026-12-23-i9-9980HK-ring-cpp-spsc.txt) | 2026-12-23 13:19 | `40177ff`, after its PR 40 | 5.2 to 5.4: indicative | the C++ ring with `-DNNATIVE_DISRUPTOR_SPSC=1` and without, in turns, to check the command of [Run them](#run-them): 1→1 42 to 43 ns with the `SpscRing`, 16 with the slots |
| [2026-12-23-i9-9980HK-engine-cpus.txt](results/2026-12-23-i9-9980HK-engine-cpus.txt) | 2026-12-23 17:09 | | 3.9 (21 over 5 minutes, from builds): indicative | `cargo bench -p nodenative --bench engine -- 10000 2 3`, to check the CPU arguments: on macOS nothing can be pinned, so it says so and runs unpinned; `-- 10000 2` gives the usage |
| [2026-12-23-i9-9980HK-engine-f75a551.tsv](results/2026-12-23-i9-9980HK-engine-f75a551.tsv), [its log](results/2026-12-23-i9-9980HK-engine-f75a551.log) | 2026-12-23 17:14 | `f75a551` (master, after its PRs 40 and 43), built in a copy, RelWithDebInfo | 2.4 to 2.7 (10 to 11 over 5 minutes, from builds that had just ended) | [Engine](../doc/benchmarks.md#engine) and [ConflatedDisruptor](../doc/benchmarks.md#conflateddisruptor): the Disruptor of C++ now takes its slots, 111 ns at p50 as Rust |
| [2026-12-23-i9-9980HK-lvc-inline.txt](results/2026-12-23-i9-9980HK-lvc-inline.txt), [the engine](results/2026-12-23-i9-9980HK-engine-lvc-inline.tsv) ([log](results/2026-12-23-i9-9980HK-engine-lvc-inline.log)), [against C++](results/2026-12-23-i9-9980HK-lvc-f75a551.tsv) ([log](results/2026-12-23-i9-9980HK-lvc-f75a551.log)) | 2026-12-23 17:23, then the engine and C++ | `f75a551`, built in a clone | 2.7 to 3.2: indicative at the end | [Always inlined](../doc/benchmarks.md#always-inlined): the LVC write and read before and after, in turns; the engine with `rust-before`; the LVC against C++ master |
| [2026-12-23-i9-9980HK-lvc-inline-select.txt](results/2026-12-23-i9-9980HK-lvc-inline-select.txt) | 2026-12-23 17:34 | | 2.6 | the same again, with a third build whose next copy is a `select_unpredictable`: no gain, not kept |
| [2026-12-23-i9-9980HK-lvc-cpp-write.txt](results/2026-12-23-i9-9980HK-lvc-cpp-write.txt) | 2026-12-23, about 17:30 | `d8a27bb` and `f75a551`, the LVC sources exported | 2.6 | `bench/cpp/lvc.cpp` at `-O2` against both: the write 3.88 and 5.87 ns, `publish()` no longer inlined since nodenative PR 43 |
| [2026-12-23-i9-9980HK-lvc-read-changed-asm.txt](results/2026-12-23-i9-9980HK-lvc-read-changed-asm.txt) | 2026-12-23 18:07 | | | the instructions of the `lvc` bench before and after `read_changed`: `read` is the same, LLVM removed the comparison with `known` ([Cycle cache](../doc/benchmarks.md#cycle-cache)) |
| [2026-12-23-i9-9980HK-lvc-cycle-smoke.tsv](results/2026-12-23-i9-9980HK-lvc-cycle-smoke.tsv) ([log](results/2026-12-23-i9-9980HK-lvc-cycle-smoke.log)) | 2026-12-23 18:07 | `d9aa34a`, built in a clone | 4.7: indicative | `BENCHES=lvc_cycle compare.sh 1`, `FORCE=1`: every program builds and runs |
| [2026-12-23-i9-9980HK-lvc-cycle-d9aa34a.tsv](results/2026-12-23-i9-9980HK-lvc-cycle-d9aa34a.tsv) ([log](results/2026-12-23-i9-9980HK-lvc-cycle-d9aa34a.log)) | 2026-12-23 18:12 | `d9aa34a`, built in a clone | 2.8, then 3.2: indicative | `BENCHES=lvc_cycle compare.sh 5`, before the fixes below: the reads of a cycle were calls in Rust |
| [2026-12-23-i9-9980HK-lvc-cycle-inline.txt](results/2026-12-23-i9-9980HK-lvc-cycle-inline.txt) | 2026-12-23 18:25 | | 2.5 to 2.7 | Rust LTO, in turns: the reads of a cycle `#[inline]` (calls), then `#[inline(always)]`: cycles that read cells again 13 to 33% faster |
| [2026-12-23-i9-9980HK-lvc-cycle-variants.txt](results/2026-12-23-i9-9980HK-lvc-cycle-variants.txt) | 2026-12-23 18:27 | | 2.5 to 3.2 | Rust LTO, in turns: inlined; and the cells and value size copied into the cycle cache (kept); and cells 64 bytes apart (not the cause of the gap of the transform) |
| [2026-12-23-i9-9980HK-lvc-cycle-harness.tsv](results/2026-12-23-i9-9980HK-lvc-cycle-harness.tsv) ([log](results/2026-12-23-i9-9980HK-lvc-cycle-harness.log)) | 2026-12-23 18:31 | `d9aa34a`, built in a clone | 2.4 to 2.7 | `BENCHES=lvc_cycle compare.sh 5` with the copied fields, and each method's cycle in a function of its own in both languages |
| [2026-12-23-i9-9980HK-lvc-cycle-regs.txt](results/2026-12-23-i9-9980HK-lvc-cycle-regs.txt) | 2026-12-23 18:35 | | 2.2 to 2.7 | Rust LTO, in turns: the fields copied into the cycle cache, then into each cycle (kept): 16 cells read 8 times in a cycle 250 to 156 ns |
| [2026-12-23-i9-9980HK-lvc-cycle-outline.txt](results/2026-12-23-i9-9980HK-lvc-cycle-outline.txt) | 2026-12-23 18:37 | | 2.9 to 3.3 | Rust LTO, in turns: the slow paths inlined, then `#[inline(never)]` (not kept: the transform 33% slower) |
| [2026-12-23-i9-9980HK-lvc-cycle-align32.txt](results/2026-12-23-i9-9980HK-lvc-cycle-align32.txt) | 2026-12-23 18:38 | | 2.7 | Rust LTO, `CASE=transform`, in turns: the entries of the transform aligned to 32 bytes (not kept: 12% slower) |
| [2026-12-23-i9-9980HK-lvc-cycle.tsv](results/2026-12-23-i9-9980HK-lvc-cycle.tsv) ([log](results/2026-12-23-i9-9980HK-lvc-cycle.log)) | 2026-12-23 18:38 | `d9aa34a`, built in a clone | 2.5, then 4.1: indicative at the end | [Cycle cache](../doc/benchmarks.md#cycle-cache): `BENCHES=lvc_cycle compare.sh 5`, the code of the PR, the numbers of the table |
| [2026-12-23-i9-9980HK-lvc-cycle-cpp-o2-asm.txt](results/2026-12-23-i9-9980HK-lvc-cycle-cpp-o2-asm.txt) | 2026-12-23 18:45 | `d9aa34a` | | the calls in the C++ cycle at `-O2`: `LvcCycleCache::fresh()` at each read ([Cycle cache](../doc/benchmarks.md#cycle-cache)) |
| [2026-12-23-i9-9980HK-ring-poll-limit.txt](results/2026-12-23-i9-9980HK-ring-poll-limit.txt) | 2026-12-23 23:04 | | 2.3 to 4.7: indicative at the end | [Rings](../doc/benchmarks.md#rings): `ring` before and after `poll()` saturates its end, Rust LTO, 9 rounds in turns: within noise; the asm of the change |
| [2026-12-23-i9-9980HK-lvc-local-smoke.txt](results/2026-12-23-i9-9980HK-lvc-local-smoke.txt) | 2026-12-23 23:11 | `d9aa34a`, built in a clone | 6.8: indicative | `lvc_local` once, Rust LTO then C++ at `-O2`: both build and run |
| [2026-12-23-i9-9980HK-lvc-local.tsv](results/2026-12-23-i9-9980HK-lvc-local.tsv) ([log](results/2026-12-23-i9-9980HK-lvc-local.log)) | 2026-12-23 23:22 | `d9aa34a`, built in a clone | 2.4 to 2.8 | [Push or pull](../doc/benchmarks.md#push-or-pull): `BENCHES=lvc_local compare.sh 5`, the numbers of the table; the log has the quotes per push cycle and the writer's rate |
| [2026-12-23-i9-9980HK-lvc-local-placement.txt](results/2026-12-23-i9-9980HK-lvc-local-placement.txt) | 2026-12-23 23:27 and 23:29 | `d9aa34a`, built in a clone | 2.7 to 3.1 | Why C++ at `-O2` pulls fastest: the asm of the hot loop in each build, Rust with `-align-loops=32` and `64` (5 rounds), C++ `-O2` moved by 16 bytes of nops (7 rounds, idle pull cases) |
| [2026-12-24-i9-9980HK-send-conflate-smoke.txt](results/2026-12-24-i9-9980HK-send-conflate-smoke.txt) | 2026-12-24 10:13 and 10:26 | | 10.6, then 5.2: indicative | the burst cases once each, before and after TCP conflation: 45.4 and 50.3 ns per message |
| [2026-12-24-i9-9980HK-send-conflate.tsv](results/2026-12-24-i9-9980HK-send-conflate.tsv) | 2026-12-24 10:27 to 10:37 | | 2.6 to 3.0, then 9.4 in the last round | [Conflation](../doc/benchmarks.md#conflation): before and after in turns, the order swapped each round, 8 rounds; round 8 of before took 1176 ns per message, during the load: the medians are of rounds 1 to 7 |
| [2026-12-24-i9-9980HK-snapshot-smoke.txt](results/2026-12-24-i9-9980HK-snapshot-smoke.txt) | 2026-12-24 11:48 | | 4.4: indicative | the Rust snapshot bench once, 3 rounds, right after its build: it runs, and gives the bytes and parts of C++ |
| [2026-12-24-i9-9980HK-snapshot.txt](results/2026-12-24-i9-9980HK-snapshot.txt) | 2026-12-24 11:50 | `d9aa34a`, built in a clone | 3.4 to 3.9: indicative | [Snapshots](../doc/benchmarks.md#snapshots): Rust and C++ in turns, 5 runs of 30 rounds; the numbers of the table |
| [2026-12-24-i9-9980HK-snapshot-reserve.txt](results/2026-12-24-i9-9980HK-snapshot-reserve.txt) | 2026-12-24 11:53 | | 22, after a build: indicative | Why Rust encodes 100000 symbols at once slower than C++: a probe that reserves the buffer first takes 5.0 ms instead of 11.2 |
| [2026-12-24-i9-9980HK-snapshot-hot.tsv](results/2026-12-24-i9-9980HK-snapshot-hot.tsv) | 2026-12-24 12:00 to 12:18 | | under 3 at the start of each round, 11 at the end | [Snapshots](../doc/benchmarks.md#snapshots): `send` (tcp, tcp-burst) and `relay` (plain), before and after in turns, 8 rounds, medians of rounds 1 to 6; the header has a smoke run at 11:59 |
| [2026-12-24-i9-9980HK-snapshot-hot-a64.tsv](results/2026-12-24-i9-9980HK-snapshot-hot-a64.tsv) | 2026-12-24 12:32 to 12:52 | | 2.0 to 3.0 at the start of the rounds | The same, both builds with every function aligned to 64 bytes: the 119 ns of the stage and 1.8 ns of the burst were the placement of the code |
| [2026-12-24-i9-9980HK-symbols-fill-smoke.tsv](results/2026-12-24-i9-9980HK-symbols-fill-smoke.tsv) | 2026-12-24 13:21 | `6123e50` (its PR 62, the fill), built in a clone | 3.1, falling from 11: indicative | `BENCHES=symbols compare.sh 1` with the new cases, the first version of the fill: Rust fills in 81 to 98 ns, C++ in 44 to 48; `fill_known` was not inlined, and a fill allocated its version |
| [2026-12-24-i9-9980HK-symbols-fill-dev.txt](results/2026-12-24-i9-9980HK-symbols-fill-dev.txt) | 2026-12-24 13:23 | | 4.6: indicative | `CASE=get_index`, Rust LTO, 3 runs, after the fast path was inlined and the versions came from chunks: too noisy to tell |
| [2026-12-24-i9-9980HK-symbols-fill-turns.tsv](results/2026-12-24-i9-9980HK-symbols-fill-turns.tsv) | 2026-12-24 13:28 to 13:32 | | 2.3 to 3.0 at the start of the rounds | [Filling the levels](../doc/benchmarks.md#filling-the-levels): `main` and the branch in turns, default builds and builds aligned to 64, 10 rounds |
| [2026-12-24-i9-9980HK-symbols-fill-variants.tsv](results/2026-12-24-i9-9980HK-symbols-fill-variants.tsv) | 2026-12-24 13:34 to 13:55 | | 2.8 to 3.0 at the start of the rounds: indicative | [Filling the levels](../doc/benchmarks.md#filling-the-levels): `CASE=get_index`, `main`, the branch and three experiments in turns, 10 rounds: the check of the values costs about 4 ns, a prefetch wins it back within the noise, fills don't wait for new pages |
| [2026-12-24-i9-9980HK-symbols-fill-uninlined.tsv](results/2026-12-24-i9-9980HK-symbols-fill-uninlined.tsv) ([log](results/2026-12-24-i9-9980HK-symbols-fill-uninlined.log)) | 2026-12-24 14:09 | `6123e50`, built in a clone | 2.4 to 3.0 | `BENCHES=symbols FORCE=1 compare.sh 5` (a first try at 13:56 refused the load of its own build, 5.4, and measured nothing): Rust without LTO reads with `at` in 2.0 ns, as it called `SymbolStore::len` |
| [2026-12-24-i9-9980HK-symbols-fill.tsv](results/2026-12-24-i9-9980HK-symbols-fill.tsv) | 2026-12-24 14:16 | `6123e50`, built in a clone | 2.4 to 3.0, noisier than at 14:09 for all four | [Symbols](../doc/benchmarks.md#symbols): the same after `len` and the ranges of the compare were `#[inline]`, the numbers of the table |
| [2026-12-24-i9-9980HK-symbol-fill-net-smoke.txt](results/2026-12-24-i9-9980HK-symbol-fill-net-smoke.txt) | 2026-12-24 15:29 | | 9 to 20: indicative | `send` with the new case `tcp-burst-symbols`, before and after, right after their builds: it runs |
| [2026-12-24-i9-9980HK-symbol-fill-net.tsv](results/2026-12-24-i9-9980HK-symbol-fill-net.tsv) | 2026-12-24 15:30 to 15:43 | | 2.0 to 2.8 at the start of the rounds, 4 at the end | [Symbols filled later](../doc/benchmarks.md#symbols-filled-later): `send` (bursts), `announce` and `relay` (symbols), before and after in turns, 8 rounds |
| [2026-12-24-i9-9980HK-udp-recovery-smoke.txt](results/2026-12-24-i9-9980HK-udp-recovery-smoke.txt) | 2026-12-24 16:26 | | 3.8 to 4.6 | `send` (udp, and the new case udp-recovery) and `relay` (udp), before and after, once each: they run |
| [2026-12-24-i9-9980HK-udp-recovery.tsv](results/2026-12-24-i9-9980HK-udp-recovery.tsv) | 2026-12-24 16:31 to 16:56 | | 2.7 to 3.0 at the start of the rounds, 4.4 at the end | [UDP recovery](../doc/benchmarks.md#udp-recovery): `send` (udp, udp-recovery) and `relay` (plain, udp), before and after in turns, 8 rounds |
| [2026-12-24-i9-9980HK-udp-parts-smoke.txt](results/2026-12-24-i9-9980HK-udp-parts-smoke.txt) | 2026-12-24 17:57 | | 5.0 to 5.1: indicative | `send` (udp) and `relay` (udp), before and after, once each: they run |
| [2026-12-24-i9-9980HK-udp-parts.tsv](results/2026-12-24-i9-9980HK-udp-parts.tsv) | 2026-12-24 17:59 to 18:24 | | 2.4 to 3.0 at the start of the rounds, 4.3 at the end | [UDP Parts](../doc/benchmarks.md#udp-parts): `send` (udp) and `relay` (plain, udp), before and after in turns, 8 rounds |
| [2026-12-24-i9-9980HK-udp-loss-heartbeat-smoke.txt](results/2026-12-24-i9-9980HK-udp-loss-heartbeat-smoke.txt) | 2026-12-24 18:38 | | 7.8 to 11.9: indicative | `send` (udp), before and after, once each: they run |
| [2026-12-24-i9-9980HK-udp-loss-heartbeat.tsv](results/2026-12-24-i9-9980HK-udp-loss-heartbeat.tsv) | 2026-12-24 18:42 to 18:55 | | 2.4 to 3.0 at the start of the rounds | [UDP heartbeat after a loss](../doc/benchmarks.md#udp-heartbeat-after-a-loss): `send` (udp), before and after in turns, 8 rounds |
| [2026-12-24-i9-9980HK-udp-quic-smoke.txt](results/2026-12-24-i9-9980HK-udp-quic-smoke.txt) | 2026-12-24 20:10 | `4eba73e`, built in a clone | 15.6 to 20.3: indicative | `send` and `relay` (udp), before and after QUIC, once each; `relay` CASE=quic with the Rust and the C++ relays: they run, and talk QUIC to each other |
| [2026-12-24-i9-9980HK-udp-quic.tsv](results/2026-12-24-i9-9980HK-udp-quic.tsv) | 2026-12-24 20:15 to 20:35 | | 2.4 to 2.9 at the start of the rounds | [UDP over QUIC](../doc/benchmarks.md#udp-over-quic): `send` (udp) in default and aligned builds, `relay` (udp) in aligned builds, before and after in turns, 8 rounds; round 5 of the aligned after build had a stall of the machine |
| [2026-12-24-i9-9980HK-relay-quic.tsv](results/2026-12-24-i9-9980HK-relay-quic.tsv) | 2026-12-24 20:35 | `4eba73e`, built in a clone | 3.3 to 4.1: indicative | [UDP over QUIC](../doc/benchmarks.md#udp-over-quic): `relay` CASE=quic then CASE=udp, the Rust and the C++ relays in turns, 5 rounds each |
| [2026-12-24-i9-9980HK-quic-recovery-smoke.txt](results/2026-12-24-i9-9980HK-quic-recovery-smoke.txt) | 2026-12-24 21:05 | | 4.9 to 5.1: indicative | `send` (udp) and `relay` (quic), before and after the QUIC recovery, once each: they run |
| [2026-12-24-i9-9980HK-quic-recovery.tsv](results/2026-12-24-i9-9980HK-quic-recovery.tsv) | 2026-12-24 21:06 to 21:18 | | 2.3 to 2.9 at the start of the rounds | [QUIC recovery](../doc/benchmarks.md#quic-recovery): `send` (udp) in default and aligned builds, `relay` (quic, udp) in aligned builds, before and after in turns, 8 rounds |
