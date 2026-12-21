# Benchmarks

The time of one `publish()`, in ns, from the publisher's call until all handlers returned. Each handler adds a field of
the message to a counter of its node.

| Case | C++ | C++ LTO | Rust | Rust LTO |
|---|---:|---:|---:|---:|
| order, no subscriber | 3.7 | 3.0 | 2.7 | 1.6 |
| order, 1 subscriber | 5.1 | 4.9 | 5.3 | 4.7 |
| order, 4 subscribers | 8.9 | 10.3 | 10.4 | 10.1 |
| order, 16 subscribers | 24.8 | 27.0 | 29.5 | 24.6 |
| order through a chain of 3 nodes | 14.2 | 16.9 | 14.0 | 13.7 |
| order v1 to a v2 subscriber (copy) | 14.4 | 12.8 | 15.4 | 13.1 |
| book of 10 levels, 1 subscriber | 10.7 | 11.5 | 12.5 | 14.6 |
| book v1, a v1 and a v2 subscriber (copy) | 94.7 | 95.6 | 69.9 | 70.6 |

Median of 7 rounds of the four programs in turns, 2026-12-21, on an Intel i9-9980HK with macOS: rustc 1.100.1, Apple
clang 21, nodenative at `f4a922b`. The medians of the rounds differ by about 10%, up to 30% in the shortest cases, so
smaller differences mean nothing. All values: [bench/results](../bench/results).

- **C++**: `-O2`, as nodenative is built by default. **C++ LTO**: `-O3 -flto`.
- **Rust**: `cargo build --release` with its defaults. **Rust LTO**: with the profile of this workspace, `lto = "fat"`
  and `codegen-units = 1`. A profile is not inherited from a dependency: an application sets it in its own
  `Cargo.toml`.

## What it says

**Publishing costs the same in both.** The two do the same work: load the route, and call a function pointer for each
subscriber. Which one is ahead changes with the case and the compiler flags, mostly by less than the noise.

**Reading arrays costs 1 to 4 ns more in Rust.** `array()` checks that the array is inside the message, and the message
is checked when it is published; the C++ version trusts its descriptors. It is about 25 instructions for a book, and
doesn't grow with the number of levels.

**Copying a book to another version is 25% faster in Rust, because of the algorithm, not the language.** When elements
got larger, C++ calls `memcpy` and `memset` for each one. Here the array is zeroed once, and the elements are copied by
a loop made for their size (`crates/core/src/record/convert.rs`). The C++ version could do the same.

## Instructions

They don't depend on the load of the machine. For one `publish()` with the loop of the benchmark:

| Case | C++ | C++ LTO | Rust | Rust LTO |
|---|---:|---:|---:|---:|
| order, no subscriber | 52 | 51 | 39 | 34 |
| order, 1 subscriber | 70 | 72 | 66 | 61 |
| order, 4 subscribers | 118 | 123 | 122 | 115 |
| order, 16 subscribers | 310 | 327 | 349 | 331 |
| order through a chain of 3 nodes | 196 | 206 | 188 | 195 |
| order v1 to a v2 subscriber (copy) | 179 | 159 | 217 | 197 |
| book of 10 levels, 1 subscriber | 163 | 164 | 185 | 199 |
| book v1, a v1 and a v2 subscriber (copy) | 997 | 974 | 905 | 924 |

## Run it

```bash
cargo bench                               # Rust only
bench/compare.sh 7 bench/results/mine.tsv # both: 7 rounds
```

`bench/compare.sh` needs the sources of nodenative in `../nodenative`, or `NODENATIVE=folder`, and the headers of
OpenSSL, `OPENSSL_ROOT_DIR=folder` if it doesn't find them. It refuses to run when the machine is busy: on a laptop,
other programs also lower the speed of the CPU. `CASE=book` runs only the cases with this text.

The harness is the same code in both languages: [dispatcher.rs](../crates/nodenative/benches/dispatcher.rs) and
[dispatcher.cpp](../bench/cpp/dispatcher.cpp). It measures batches of calls, so a p99 in the results is the one of
batches, not of single calls.
