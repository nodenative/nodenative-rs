# Benchmarks

The hot paths of nodenative-rs, with their numbers in one place, most of them against the C++ nodenative with the
same cases and the same harness in both languages. Each section names the program that measures it, the doc that
explains the design, and the raw results in [bench/results](../bench/results); [bench](../bench/README.md) has the code,
the scripts and a line for every run. The docs of the designs keep what a measure decided, and link to their section
here:

- [Dispatcher](#dispatcher): one `publish()` to the subscribers of a thread
- [Rings](#rings): a frame between threads through a Disruptor
- [LVC](#lvc): the latest value of a cell, written and read by several threads; [cycle caches](#cycle-cache) of its
  cells; [push or pull](#push-or-pull): one thread's table fed by a ring, against a cycle cache
- [Symbols](#symbols): finding and adding symbols in a table; in [shared memory](#shared-memory)
- [Tables](#tables): a table of reference data loaded from a CSV, its cells read, its rows as records, and
  [records into a table](#records-into-a-table); [messages into DuckDB](#duckdb-publisher)
- [Latency](#latency): reading the clock, and recording a latency
- [TCP relay](#tcp-relay): a message to another process and back, through a TcpSubscriber and a TcpPublisher, with
  symbols, with TLS, and over UDP; the announcements of UDP, the stage `send` of the publishers,
  [conflation](#conflation), [snapshots](#snapshots), and the [recovery](#udp-recovery), [Parts](#udp-parts),
  [heartbeat after a loss](#udp-heartbeat-after-a-loss), [QUIC](#udp-over-quic) and its [recovery](#quic-recovery) of
  UDP; through [threads that sleep](#tcp-nodes-that-watch-their-sockets), also
  [over UDP and QUIC](#udp-and-quic-nodes-that-watch-their-sockets), and the [timers](#timers-of-the-nodes) of idle
  nodes
- [URI templates](#uri-templates): matching the path of an HTTP request
- [HTTP round trip](#http-round-trip): a GET of a static file, from a Rust client to the Rust and the C++ servers; a
  [POST through a thread that sleeps](#a-post-through-a-thread-that-sleeps)
- [kdb IPC](#kdb-ipc): q's messages written, checked and read, compressed and expanded
- [Engine](#engine): a message to a node in a whole engine, on its thread or through a Disruptor, ThrottleDisruptor or
  ConflatedDisruptor node; to a thread that sleeps, through a ring or a socket
- [Tokio](#tokio): the dispatcher and the ring against the async runtime of Rust
- [Run them](#run-them)

Unless a section says otherwise: an Intel i9-9980HK laptop (8 cores) with macOS 26, rustc 1.100.1 and Apple clang 21.
A laptop is noisy: the programs run in turns, for several rounds, and the numbers are the medians of the rounds. Each
section gives the load of the machine; numbers measured above a load of 3 are indicative. C++ is built with `-O2`, as
nodenative builds by default, and with `-O3 -flto`; Rust with the defaults of `cargo build --release`, and with the
profile of this workspace.

## Dispatcher

The time of one `publish()`, in ns, from the publisher's call until all handlers returned. Each handler adds a field of
the message to a counter of its node: [dispatcher.rs](../crates/nodenative/benches/dispatcher.rs) and
[dispatcher.cpp](../bench/cpp/dispatcher.cpp). The design: [messages](messages.md#how-publish-is-fast).

| Case | C++ | C++ LTO | Rust | Rust LTO |
|---|---:|---:|---:|---:|
| order, no subscriber | 3.4 | 3.6 | 3.2 | 2.0 |
| order, 1 subscriber | 4.8 | 4.8 | 5.1 | 4.9 |
| order, 4 subscribers | 11.2 | 10.0 | 11.3 | 10.9 |
| order, 16 subscribers | 32.4 | 27.8 | 33.1 | 29.3 |
| order through a chain of 3 nodes | 15.3 | 14.5 | 15.3 | 14.6 |
| order v1 to a v2 subscriber (copy) | 15.8 | 14.9 | 18.8 | 18.0 |
| order v1 to a v2 subscriber with upgrade() (copy) | 15.8 | 16.1 | 20.3 | 18.6 |
| book of 10 levels, 1 subscriber | 12.1 | 11.7 | 14.2 | 14.3 |
| book v1, a v1 and a v2 subscriber (copy) | 113.5 | 110.1 | 80.2 | 74.4 |

Median of 7 rounds of the four programs in turns, 2026-12-25, nodenative at `82321a4`; the load was 2.8 to 3.0. The
medians of the rounds differ by about 10%, up to 30% in the shortest cases, so smaller differences mean nothing. The
cases of a copy subscribe the newer version as a node that carries messages: a typed subscriber newer than the publisher
fails the start since `upgrade()`. [All rounds](../bench/results/2026-12-25-i9-9980HK-dispatcher-cpp82321a4-direct.tsv);
the run of 2026-12-21, nodenative at `f4a922b`: [2026-12-21-i9-9980HK.tsv](../bench/results/2026-12-21-i9-9980HK.tsv).

- **C++**: `-O2`, as nodenative is built by default. **C++ LTO**: `-O3 -flto`.
- **Rust**: `cargo build --release` with its defaults. **Rust LTO**: with the profile of this workspace, `lto = "fat"`
  and `codegen-units = 1`. A profile is not inherited from a dependency: an application sets it in its own
  `Cargo.toml`.

### What it says

**Publishing costs the same in both.** The two do the same work: load the route, and call a function pointer for each
subscriber. Which one is ahead changes with the case and the compiler flags, mostly by less than the noise.

**Reading arrays costs 1 to 4 ns more in Rust.** `array()` checks that the array is inside the message, and the message
is checked when it is published; the C++ version trusts its descriptors. It is about 25 instructions for a book, and
doesn't grow with the number of levels.

**Copying an order to a newer version is 2.5 ns slower in Rust in this run** (13.3 and 15.8 ns at the fastest
round), and was 0.3 ns slower on 2026-12-21. The build before `upgrade()` measures the same ([upgrade()](#upgrade)).
Both versions do the same work: a function that copies, which calls `memcpy` and `memset` (`bzero` in Rust), then the
subscriber through a pointer. Rust adds about ten compares (the bounds of the slices, the depth of the scratch frames)
and two multiplies (the place of the frame): a few cycles, not 10. Not explained yet: it needs a probe of each step.

**Copying a book to another version is 30% faster in Rust, because of the algorithm, not the language.** When elements
got larger, C++ calls `memcpy` and `memset` for each one. Here the array is zeroed once, and the elements are copied by
a loop made for their size (`crates/core/src/record/convert.rs`). The C++ version could do the same.

### With the fields of records

The text forms of records added the fields to `RecordInfo` and `ArrayInfo`, which the publish path reads: an
`ArrayInfo` went from 16 to 24 bytes. No code of the publish path changed. Rust LTO, median of 5 rounds of each in
turns, in ns:

| Case | Before (`a3e7517`) | After |
|---|---:|---:|
| order, no subscriber | 2.18 | 2.18 |
| order, 1 subscriber | 4.48 | 4.32 |
| order, 4 subscribers | 8.76 | 9.54 |
| order, 16 subscribers | 26.45 | 26.39 |
| order through a chain of 3 nodes | 13.78 | 14.15 |
| order v1 to a v2 subscriber (copy) | 15.91 | 15.24 |
| book of 10 levels, 1 subscriber | 14.67 | 14.80 |
| book v1, a v1 and a v2 subscriber (copy) | 71.40 | 68.62 |

The load was 4.2 to 5.1: indicative. The differences go both ways and stay inside the spread of the rounds of each
case (8.3 to 12.1 ns for 4 subscribers, a case that reads no array): no change.
[All rounds](../bench/results/2026-12-22-i9-9980HK-dispatcher-text-forms.tsv).

### upgrade()

A newer version of a message can set its new fields after a copy from an older one, `#[message(..., upgrade)]`
([versions](messages.md#versions)). The copy for a newer subscriber then compares the versions, and calls `upgrade()`
if the type has one. Since then, a subscriber newer than a typed publisher of its thread fails the start: in the cases
of a copy, the newer version subscribes the way a node that carries messages does (`subscribe_raw`), in C++ too.
Median of 7 rounds of each in turns, both builds with every function aligned to 64 bytes, in ns:

| Case | Before (`cf78e8e`) | After | Spread of the rounds, after |
|---|---:|---:|---:|
| order, no subscriber | 2.51 | 2.51 | 2.10 to 2.51 |
| order, 1 subscriber | 5.15 | 4.89 | 4.33 to 5.30 |
| order, 4 subscribers | 9.84 | 10.69 | 9.98 to 11.30 |
| order, 16 subscribers | 28.16 | 27.02 | 25.97 to 30.08 |
| order through a chain of 3 nodes | 15.10 | 15.27 | 14.54 to 17.91 |
| order v1 to a v2 subscriber (copy) | 19.04 | 18.51 | 17.15 to 19.77 |
| book of 10 levels, 1 subscriber | 14.41 | 15.77 | 13.94 to 16.79 |
| book v1, a v1 and a v2 subscriber (copy) | 76.91 | 79.92 | 75.84 to 81.68 |
| order v1 to a v2 subscriber with upgrade() (copy) | | 17.66 | 16.95 to 18.93 |

The load was 3.4 to 3.5: indicative. A publish without a copy runs the same source as before, and its differences go
both ways. `upgrade()`, which sets a field, costs less than the spread of the rounds: its case is the plain copy of
another message type. The copy of a book to a newer subscriber was 3 ns slower here and in the [run
before](../bench/results/2026-12-25-i9-9980HK-dispatcher-upgrade.tsv), inside the spread of its rounds (73 to 79 ns
before, 76 to 82 after): `publish_converted` now compares the versions, loads the pointer of `upgrade()`, and keeps
three more values on the stack across the copy, 19 instructions. C++ picks the `upgrade()` of each subscriber when it
starts, to skip the compare; here it would make each subscriber of the route 32 bytes instead of 24, which every publish
reads. [All rounds](../bench/results/2026-12-25-i9-9980HK-dispatcher-upgrade-direct.tsv).

### Defaults of new fields

A field that an older version doesn't have gets its default when a record is converted
([versions](records.md#versions)): the conversion copies it from the bytes of `T::DEFAULT`, where it wrote 0, and the
new fields of the elements of an array from those of the element. A type whose defaults are all 0 keeps the fill with
0. Two new cases: an order whose new field has a default, and a book whose levels have one in their new field. Median
of 9 rounds of each in turns, both builds with every function aligned to 64 bytes, in ns:

| Case | Before (`f36d9d4`) | After | Spread of the rounds, after |
|---|---:|---:|---:|
| order, no subscriber | 2.63 | 2.63 | 2.40 to 3.07 |
| order, 1 subscriber | 4.67 | 4.65 | 3.81 to 5.78 |
| order, 4 subscribers | 8.43 | 8.47 | 8.09 to 10.38 |
| order, 16 subscribers | 25.41 | 24.28 | 23.76 to 25.42 |
| order through a chain of 3 nodes | 14.32 | 13.05 | 12.71 to 16.09 |
| order v1 to a v2 subscriber (copy) | 16.26 | 15.16 | 13.95 to 17.96 |
| order v1 to a v2 subscriber with upgrade() (copy) | 16.95 | 15.66 | 14.84 to 17.48 |
| order v1 to a v2 subscriber, the new field has a default (copy) | | 15.26 | 14.60 to 16.39 |
| book of 10 levels, 1 subscriber | 13.94 | 13.04 | 12.42 to 13.62 |
| book v1, a v1 and a v2 subscriber (copy) | 70.27 | 70.32 | 67.83 to 71.96 |
| book v1, a v1 and a v2 subscriber, the new field of the levels has a default (copy) | | 76.74 | 74.78 to 85.72 |

The load was 3.0 to 3.3: indicative. A copy is 1.1 ns faster, and 1.3 ns with `upgrade()`, in 8 and 9 rounds of 9: the
struct is now copied inline, and the arrays in a function of their own (`convert_arrays`), as C++ does since its
defaults. The first design kept the whole conversion in one function, which `publish_converted` calls: the copy of a
default cost 3 ns more than a fill with 0, a third call (`memcpy`, `memcpy`, `bzero`), and the copy with `upgrade()` 2.4
ns more ([its run](../bench/results/2026-12-28-i9-9980HK-dispatcher-defaults.tsv)). Now a default costs what a 0 costs.
The cases without a copy run the code of before; their differences go both ways from run to run.

The levels' defaults cost 6.4 ns for 10 levels, against the same book without them: a second loop over the elements,
which copies the 8 bytes of the new field into each. By index, with a bounds check in each turn, it took 10 to 12 ns;
over `chunks_exact_mut`, which checks the bounds once, 5 to 6; out of line, 8
([the loops](../bench/results/2026-12-28-i9-9980HK-dispatcher-defaults-tails.tsv)). Filling each element from the
defaults before copying the older fields took 20 ns: a loop that writes the 24 bytes of each element, in place of one
`bzero` of the array
([the designs](../bench/results/2026-12-28-i9-9980HK-dispatcher-defaults-elements.tsv)). The bench keeps the functions
of main for the cases of before: a generic `books()` made the book of 1 subscriber 1 ns slower, with the library of
either build ([three builds](../bench/results/2026-12-28-i9-9980HK-dispatcher-defaults-bench-file.tsv)).

The ring of a Disruptor node copies each record with `compact()`, the same conversion in the same version: its struct
copy is inline now too, and skips the fill of an empty padding. The `engine` bench shows no change, inside the spread of
its rounds ([its run](../bench/results/2026-12-28-i9-9980HK-engine-defaults-ab.txt)).
[All rounds](../bench/results/2026-12-28-i9-9980HK-dispatcher-defaults-final.tsv).

Against the C++ nodenative at `0886f25`, which has the same defaults (`compare.sh 5`, load 2.8 at the start, 9.6 at the
end: indicative), in ns, C++ `-O2` and LTO, then Rust and Rust LTO:

| Case | C++ | C++ LTO | Rust | Rust LTO |
|---|---:|---:|---:|---:|
| order v1 to a v2 subscriber (copy) | 14.4 | 14.1 | 15.9 | 14.9 |
| order v1 to a v2 subscriber, the new field has a default (copy) | 14.9 | 14.3 | 15.9 | 16.2 |
| book v1, a v1 and a v2 subscriber (copy) | 97.9 | 97.2 | 70.2 | 76.3 |
| book v1, a v1 and a v2 subscriber, the new field of the levels has a default (copy) | 104.6 | 94.8 | 78.2 | 78.9 |

A copy was 2.5 ns slower in Rust in the table above, 1 ns here. C++ copies the defaults of each element with a
`memcpy`, Rust with a loop made for their size.
[All rounds](../bench/results/2026-12-28-i9-9980HK-dispatcher-defaults-cpp0886f25.tsv).

### Records that the engine makes

The records that the engine makes get the defaults of their fields too: `boxed()`, `init_record()`, a JSON text, a row
of a table ([records](records.md#versions)). That is a copy where there was a fill with 0, outside of a publish. A new
case builds a book of 10 levels for each publish, `clear()`, then `push()` of each level, as the C++ bench does since
the same change (nodenative#97).

`push()` set the bytes after the element to 0, for a record whose elements are larger, of a newer version: a `bzero`
call for each element, of 0 bytes in a record of its own version. It now copies the element alone when the stride is
its size, a copy of a size known when it compiles, two moves for a level. Its two bounds checks went too: `push()`
checks that the count is below the capacity, and the array has the bytes of the capacity
(`get_unchecked_mut`, with its `SAFETY`). Median of 7 rounds in turns, the three builds aligned, in ns:

| Case | Before | A copy of a known size | And no bounds check |
|---|---:|---:|---:|
| book of 10 levels, 1 subscriber | 13.39 | 14.82 | 15.31 |
| book v1, a v1 and a v2 subscriber (copy) | 72.89 | 71.92 | 73.35 |
| book v1, a v1 and a v2 subscriber, the new field of the levels has a default (copy) | 81.85 | 80.66 | 79.31 |
| book of 10 levels built for each publish, 1 subscriber | 54.37 | 34.23 | 29.23 |

The load was 2.9 to 3.3: indicative. The book built for each publish is 25 ns faster, in each round: 2.5 ns for each
level ([the run](../bench/results/2026-12-28-i9-9980HK-dispatcher-push-ab.tsv)). The book of 1 subscriber has no
`push()` in its loop, and was 1.4 ns slower in each round: the loop moved in its cache lines. With the loops aligned to
64 bytes too (`-align-loops=64`), before and the final code take 15.22 and 15.07 ns, and the built book 57.41 and 30.59
([that run](../bench/results/2026-12-28-i9-9980HK-dispatcher-push-loops-ab.tsv), load 2.7 to 3.0).

Against the C++ nodenative at `0886f25`, whose `push()` copies `E{}` since #97 (`compare.sh 5`, load 3.0 at the start,
3.6 at the end: indicative), in ns:

| Case | C++ | C++ LTO | Rust | Rust LTO |
|---|---:|---:|---:|---:|
| book of 10 levels, 1 subscriber | 11.0 | 10.6 | 11.8 | 13.7 |
| book of 10 levels built for each publish, 1 subscriber | 29.3 | 28.3 | 28.7 | 29.2 |

Building the book costs the same in both: 18 ns for 10 levels in C++ and 17 in Rust, against the book that is already
built. [All rounds](../bench/results/2026-12-28-i9-9980HK-dispatcher-built-cpp0886f25.tsv).

### Instructions

They don't depend on the load of the machine. For one `publish()` with the loop of the benchmark, counted with the
first version of the benches (the counts are not in `bench/results`):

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

### Typed publishers

A `Publisher<M, S>` takes `SymbolIdOf<S>`, and a handler gets it ([symbols of a
message](nodes.md#symbols-of-a-message)). Neither costs anything: [codegen.rs](../crates/nodenative/benches/codegen.rs),
the mirror of `msg_publisher_codegen.cpp` of nodenative, has a publish about a stock and one about no symbol, which
takes a `SymbolId`, and a handler of each. `python3 bench/codegen.py` compiles it to assembly with the release profile
and compares each pair. LLVM keeps one function of each: the code is the same, 6 instructions for the publish (a jump to
the route's) and 6 for the call of the handler. `SymbolIdOf<S>` is 8 bytes, passed in a register like the `SymbolId`. To
check the script, a conversion that does something about no symbol (`SymbolId(id.0 ^ 2)`) gave 7 instructions against 6
in both pairs. rustc 1.100.1, x86_64-apple-darwin:
[2026-12-28-i9-9980HK-codegen-typed-publisher.txt](../bench/results/2026-12-28-i9-9980HK-codegen-typed-publisher.txt).

## Rings

The time of a frame of 32 bytes through a ring of 1024 slots, in ns. The sizes and the cases are the same in both, and
so is the code around the ring: [ring.rs](../crates/channel/benches/ring.rs) and [ring.cpp](../bench/cpp/ring.cpp). The
design: [threads](threads.md#disruptor-node).

| Case | C++ | C++ LTO | Rust | Rust LTO |
|---|---:|---:|---:|---:|
| publish and poll on 1 thread, 1 by 1 | 11.3 | 10.2 | 8.7 | 8.7 |
| publish and poll on 1 thread, 100 by 100 | 10.2 | 8.1 | 7.1 | 7.4 |
| round trip between 2 threads | 244 | 237 | 133 | 134 |
| 1 publisher, 1 subscriber | 42.6 | 43.2 | 10.6 | 10.3 |
| 1 publisher, 3 subscribers | 28.3 | 26.0 | 20.8 | 19.5 |
| 3 publishers, 1 subscriber | 70.5 | 71.6 | 59.4 | 62.2 |

The first two cases run on one thread: the instructions alone. The round trip sends a frame to another thread, which
sends one back: twice the latency, as the spinning reader sees it. The last three give the time of a frame while every
thread runs as fast as it can.

Median of 5 rounds, 2026-12-21, nodenative at `b7aaf9b`. The machine was not quiet (load 4 to 6, from other builds), so
the numbers are indicative: rounds hit by the builds were up to 5 times slower, which the median of the rounds leaves
out. The other rounds differ by about 10%. Raw results:
[2026-12-21-i9-9980HK-all.tsv](../bench/results/2026-12-21-i9-9980HK-all.tsv).

### What it says

**One publisher and one subscriber: the C++ engine of this run didn't use its Disruptor.** For one publisher and one
subscriber, C++ `Disruptor::start()` picked its `SpscRing`, a ring of bytes with a head and a tail, and that ring is what
the table measures there. Forced to use its slots (`start(memory)`, in a copy of the benchmark), the C++ Disruptor takes about 18
ns for 1→1 and 140 ns for the round trip: the slots are faster than the SpscRing, in C++ too. The ring of bytes moves
two counters between the cores, which share the cache line of each; a slot carries its own sequence, so the subscriber
reads the frame and the proof that it is there in one line. That is why this crate has no SpscRing. nodenative PR 40
made C++ take its slots in that case too; built with `-DNNATIVE_DISRUPTOR_SPSC=ON`, it takes the `SpscRing`, to measure
it. Both builds after it, in turns, 2 rounds at load 5 (indicative): 16 ns for 1→1 and 139 to 153 ns for the round trip
with the slots, 42 to 43 and 231 to 244 with the `SpscRing`
([2026-12-23-i9-9980HK-ring-cpp-spsc.txt](../bench/results/2026-12-23-i9-9980HK-ring-cpp-spsc.txt)).

**Several threads: the same design, close times.** Rust is 10 to 25% faster with 3 subscribers or 3 publishers. Both
cache the position of the slowest subscriber, and publishers of several threads claim with a compare-and-swap.
Subscribers here store their position once per poll, not once per frame.

**On one thread, the difference is a few instructions.** The two rings do the same work for a frame.

**`poll(usize::MAX)` takes every frame.** The end of a poll, its start plus the limit, went past `u64::MAX` once the
subscriber had read a frame: a panic in a debug build, no frame ever again in a release. It saturates now, one `add`
and one `cmov` per poll, outside the loop over the frames. The bench before and after, in turns, 9 rounds, load 2.3 to
4.7: each case within the range of the other, 8.85 and 9.12 ns for one frame per poll, 129 and 131 ns for the round
trip ([2026-12-23-i9-9980HK-ring-poll-limit.txt](../bench/results/2026-12-23-i9-9980HK-ring-poll-limit.txt)).

## LVC

The time of one write or one read of a `LastValueCache`, with values of 32 bytes and 2 copies of each cell, in ns:
[lvc.rs](../crates/channel/benches/lvc.rs) and [lvc.cpp](../bench/cpp/lvc.cpp). With several threads, it is the time of
an operation as each thread sees it, while the others run as fast as they can. The design: [LVC](lvc.md#how).

| Case | C++ | C++ LTO | Rust | Rust LTO |
|---|---:|---:|---:|---:|
| write a cell | 3.9 | 3.4 | 4.6 | 3.8 |
| read a cell | 4.5 | 5.1 | 4.1 | 3.5 |
| write 1000 cells in turn | 4.5 | 4.3 | 5.7 | 4.6 |
| read 10000 cells in turn | 5.9 | 5.7 | 5.2 | 5.0 |
| read a cell that another thread writes | 77.3 | 71.1 | 75.9 | 54.9 |
| 4 readers, 1 writer, 100 cells | 15.5 | 15.3 | 14.4 | 14.1 |
| write a cell that 3 threads read | 37.1 | 35.4 | 38.6 | 42.0 |
| 3 writers of 1 cell | 31.5 | 31.5 | 32.1 | 38.0 |

Median of 5 rounds, 2026-12-22, nodenative at `d8a27bb` (its PR 14), load 2.5 to 2.7. Raw
results: [2026-12-22-i9-9980HK-lvc-read.tsv](../bench/results/2026-12-22-i9-9980HK-lvc-read.tsv). With several threads
the rounds differ by up to 2 times: take the differences below 30% there as noise.

### What it says

**The two are the same algorithm, and cost about the same.** The state, the sequence of the copy, the words, the
sequence again; a write takes the next copy with a comparison, not a division.

**Reads: Rust copies the words in a loop by index, which LLVM unrolls.** A loop over `as_chunks_mut` with `enumerate`
stayed rolled, one word per turn, and a read of one cell took 6.3 ns against 4.7 in C++
([results](../bench/results/2026-12-21-i9-9980HK-lvc-d8a27bb.tsv)). Now 4 loads and 4 stores: 3.5 ns. The same change
in the write gains nothing.

**A reader of a cell that a thread keeps writing: 55 to 80 ns in both.** The writer writes the same cell all the time,
so with 2 copies a reader is disturbed when it reads for longer than one write takes, and reads again.

**Several writers: the same.** They take the lock of the cell, a spin lock in both, which waits in the same way. The
engine has several writers when several threads publish a name, and they wait for each other only when they write the
same symbol at once.

### Always inlined

`Writer::write` and `LastValueCache::read` had `#[inline]`, and the engine called them all the same, with fat LTO:
the writers of the LVC nodes and of the ConflatedDisruptor, and its receive (the functions and their calls are in the
binary of the engine bench). They are `#[inline(always)]` now, as nodenative PR 43 did with the C++ write. Two runs of
the bench before and after in turns, 5 rounds of each, 2026-12-23 17:23 and 17:34, load 2.5 to 3.0; medians of the
rounds, Rust LTO, in ns ([first](../bench/results/2026-12-23-i9-9980HK-lvc-inline.txt),
[second](../bench/results/2026-12-23-i9-9980HK-lvc-inline-select.txt)):

| Case | Before | After |
|---|---:|---:|
| write a cell | 4.48, 3.95 | 3.73, 3.90 |
| read a cell | 3.45, 3.45 | 3.65, 3.91 |
| write 1000 cells in turn | 4.66, 4.72 | 5.24, 5.14 |
| read 10000 cells in turn | 4.83, 5.09 | 5.08, 5.25 |
| read a cell that another thread writes | 49.3, 53.9 | 86.8, 87.8 |
| 4 readers, 1 writer, 100 cells | 14.9, 14.1 | 17.2, 15.9 |
| write a cell that 3 threads read | 41.0, 42.6 | 36.1, 35.7 |
| 3 writers of 1 cell | 40.4, 42.1 | 34.2, 32.9 |

- **Writes under contention are 10 to 20% faster**, in every round: a writer that other threads disturb gains the most
  from a write without a call.
- **A reader of a cell that a thread writes all the time takes 50 to 87 ns.** Its writer is faster, so more writes
  come during a read, and the reader reads again more often. C++ shows the same: 75 ns at `-O2`, where its write is
  called, 121 ns with `-O3 -flto`, where it is inlined (the run below). Probably that: the bench doesn't count the
  tries.
- **Writing 1000 cells in turn is 0.4 to 0.6 ns slower.** Inlined into that loop, the words of the value go to the
  stack and back, and the choice of the next copy became a branch. A select (`std::hint::select_unpredictable`, a
  `cmov` again) gave the same time, so it is not the branch; it is not kept.
- `read a cell` runs the same code in both builds (the bench inlined the read already): its 0.2 to 0.5 ns are the
  layout of the code, which moves the reads by up to 1 ns, as nodenative PR 43 found in C++.

In the engine, nothing that the bench can see: a ConflatedDisruptor to a spinning reader 182 ns at p50 before and after,
67.5 against 69.0 ns a message (`rust-before` and `rust` in
[results](../bench/results/2026-12-23-i9-9980HK-engine-lvc-inline.tsv), 17:23, load 2.8 to 3.0).

### Against nodenative master

| Case | C++ | C++ LTO | Rust | Rust LTO |
|---|---:|---:|---:|---:|
| write a cell | 6.2 | 3.6 | 4.6 | 3.9 |
| read a cell | 4.7 | 5.3 | 4.3 | 3.8 |
| write 1000 cells in turn | 7.7 | 4.4 | 5.8 | 5.1 |
| read 10000 cells in turn | 6.0 | 6.3 | 5.8 | 5.3 |
| read a cell that another thread writes | 75.3 | 121.4 | 83.0 | 92.1 |
| 4 readers, 1 writer, 100 cells | 13.1 | 16.7 | 15.0 | 16.3 |
| write a cell that 3 threads read | 45.5 | 38.5 | 41.5 | 39.3 |
| 3 writers of 1 cell | 43.6 | 32.8 | 35.9 | 33.2 |

Median of 5 rounds, 2026-12-23 17:23, Rust always inlined, nodenative `f75a551` (after its PR 43), load 2.7 then 3.2:
indicative ([results](../bench/results/2026-12-23-i9-9980HK-lvc-f75a551.tsv)).

**The C++ write at `-O2` got slower: 6.2 ns, 3.9 at `d8a27bb`.** Since nodenative PR 43, `write()` is always inlined
into `Publisher::publish()`, which clang then doesn't inline into this harness at `-O2`: its asm calls `publish` at 7
places, none with the code of `d8a27bb`. The two in turns, 5 rounds: 3.88 against 5.87 ns
([results](../bench/results/2026-12-23-i9-9980HK-lvc-cpp-write.txt)). nodenative's own `lvc_benchmark`, which calls
`publish()` from a lambda in a template, measured a gain: what clang inlines depends on the caller. Always inlining
`publish()` too would fix it here; with `-O3 -flto` both are inlined.

### Before nodenative PR 14

Against nodenative at `b7aaf9b`, the C++ cache found the next copy with `% copies`, and copied each word with a `memcpy`
of `min(8, length - i * 8)` bytes, which compilers don't turn into a move. Rust did neither, and was faster:

| Case | C++ LTO | Rust LTO |
|---|---:|---:|
| write a cell | 7.7 | 4.5 |
| read a cell | 14.2 | 6.6 |
| read a cell that another thread writes | 840 | 81.1 |
| 4 readers, 1 writer, 100 cells | 25.0 | 16.4 |

The slower C++ reader of a cell being written was disturbed more often, which made it slower again. nodenative PR 14
took both changes. Raw results: [2026-12-21-i9-9980HK-lvc.tsv](../bench/results/2026-12-21-i9-9980HK-lvc.tsv), with
load 3 to 11.

The harnesses find the next cell without a division too: it took longer than a write. "read a cell" writes its cell
first: `CASE="read a cell"` alone read an empty cell before, 1.2 ns in both.

## Cycle cache

The time of one cycle that reads each of its cells 1 to 8 times, in ns (µs where it says): straight from a
`LastValueCache` (direct), through an `LvcCycleCache` (cycle), or through an `LvcCycleTransform` that keeps the mid
price of each quote (transform). `16 cells of N B`: a read keeps the first word of the value; `4096 quotes`: quotes of
64 bytes, a read keeps their mid price. `idle`: nobody writes; `busy`: another thread writes the cells in turn all the
time. Values of 2 copies. [lvc_cycle.rs](../crates/channel/benches/lvc_cycle.rs) and
[lvc_cycle.cpp](../bench/cpp/lvc_cycle.cpp), the cases of nodenative's `lvc_cycle_benchmark`, fewer. The design:
[Cycle caches](lvc.md#cycle-caches).

| Case | C++ | C++ LTO | Rust | Rust LTO |
|---|---:|---:|---:|---:|
| 16 cells of 32 B, 1x, idle: direct | 73 | 77 | 77 | 79 |
| 16 cells of 32 B, 1x, idle: cycle | 92 | 65 | 72 | 65 |
| 16 cells of 32 B, 2x, idle: direct | 156 | 163 | 155 | 157 |
| 16 cells of 32 B, 2x, idle: cycle | 135 | 72 | 76 | 75 |
| 16 cells of 32 B, 8x, idle: direct | 593 | 622 | 635 | 638 |
| 16 cells of 32 B, 8x, idle: cycle | 385 | 154 | 160 | 164 |
| 16 cells of 32 B, 1x, busy: direct | 263 | 336 | 276 | 265 |
| 16 cells of 32 B, 1x, busy: cycle | 309 | 437 | 391 | 389 |
| 16 cells of 32 B, 2x, busy: direct | 475 | 777 | 537 | 534 |
| 16 cells of 32 B, 2x, busy: cycle | 360 | 369 | 437 | 431 |
| 16 cells of 32 B, 8x, busy: direct | 2324 | 3137 | 2173 | 2213 |
| 16 cells of 32 B, 8x, busy: cycle | 595 | 518 | 491 | 501 |
| 16 cells of 256 B, 1x, idle: direct | 192 | 188 | 192 | 190 |
| 16 cells of 256 B, 1x, idle: cycle | 88 | 62 | 64 | 70 |
| 16 cells of 256 B, 2x, idle: direct | 403 | 385 | 383 | 365 |
| 16 cells of 256 B, 2x, idle: cycle | 138 | 73 | 76 | 72 |
| 16 cells of 256 B, 8x, idle: direct | 1576 | 1487 | 1521 | 1309 |
| 16 cells of 256 B, 8x, idle: cycle | 399 | 154 | 156 | 153 |
| 16 cells of 256 B, 1x, busy: direct | 872 | 1169 | 1175 | 1168 |
| 16 cells of 256 B, 1x, busy: cycle | 960 | 1154 | 1221 | 1244 |
| 16 cells of 256 B, 2x, busy: direct | 1826 | 2345 | 2332 | 2384 |
| 16 cells of 256 B, 2x, busy: cycle | 1015 | 1218 | 1226 | 1313 |
| 16 cells of 256 B, 8x, busy: direct | 6911 | 9413 | 9324 | 9584 |
| 16 cells of 256 B, 8x, busy: cycle | 1321 | 1290 | 1324 | 1364 |
| 4096 quotes, mid 1x, idle: direct | 30.8 µs | 29.2 µs | 26.4 µs | 26.3 µs |
| 4096 quotes, mid 1x, idle: cycle | 26.4 µs | 20.8 µs | 25.2 µs | 25.1 µs |
| 4096 quotes, mid 1x, idle: transform | 15.1 µs | 16.1 µs | 17.9 µs | 17.8 µs |
| 4096 quotes, mid 4x, idle: direct | 120.3 µs | 110.2 µs | 108.0 µs | 105.6 µs |
| 4096 quotes, mid 4x, idle: cycle | 72.6 µs | 42.1 µs | 48.3 µs | 46.9 µs |
| 4096 quotes, mid 4x, idle: transform | 24.3 µs | 24.1 µs | 33.2 µs | 32.5 µs |
| 4096 quotes, mid 1x, busy: direct | 53.5 µs | 39.3 µs | 47.6 µs | 46.0 µs |
| 4096 quotes, mid 1x, busy: cycle | 57.9 µs | 46.7 µs | 63.8 µs | 56.7 µs |
| 4096 quotes, mid 1x, busy: transform | 53.2 µs | 48.2 µs | 50.2 µs | 51.8 µs |
| 4096 quotes, mid 4x, busy: direct | 208.2 µs | 157.7 µs | 185.7 µs | 172.4 µs |
| 4096 quotes, mid 4x, busy: cycle | 96.1 µs | 66.4 µs | 77.6 µs | 76.6 µs |
| 4096 quotes, mid 4x, busy: transform | 45.6 µs | 57.5 µs | 65.9 µs | 67.1 µs |

Median of 5 rounds, 2026-12-23 18:38, nodenative at `d9aa34a` (its PR 47), load 2.5, then 4.1 at the end: indicative
for the last cases, which agree with a run of the same code for the reads at 2.4 to 2.7
([harness](../bench/results/2026-12-23-i9-9980HK-lvc-cycle-harness.tsv)). Raw results:
[2026-12-23-i9-9980HK-lvc-cycle.tsv](../bench/results/2026-12-23-i9-9980HK-lvc-cycle.tsv). The busy cases differ by
up to 30% from round to round.

### What it says

- A cell read again in a cycle costs about 1 ns in Rust and in C++ with LTO: 16 cells read 8 times take 150 to 165 ns
  through a cycle cache, against 590 to 640 ns direct for values of 32 bytes. C++ at `-O2` takes 385 to 400 ns: clang
  calls `fresh()` at each read there ([asm](../bench/results/2026-12-23-i9-9980HK-lvc-cycle-cpp-o2-asm.txt)), as LLVM
  called the reads of a Rust cycle before they were `#[inline(always)]`.
- Idle, the first read of a cell that didn't change loads its state only: 16 cells of 256 bytes read once take 62 to
  70 ns through a cycle cache (88 in C++ at `-O2`), against 188 to 192 ns direct, which copies the values.
- Busy, a cycle that reads each cell once costs more through a cycle cache than direct (390 against 265 to 275 ns for
  16 cells of 32 bytes in Rust): it copies the value too, and writes its entry. From 2 reads of each cell the cycle
  cache is faster. A cycle that reads each cell once, of cells that change all the time, reads them directly.
- The transform keeps 32 bytes per cell instead of 96: with 4096 quotes read 4 times in Rust, 32 to 33 µs idle,
  against 47 to 48 µs keeping the quotes and 106 to 108 µs direct.
- The Rust transform is slower than the C++ one with 4096 cells: 17.8 against 15.1 to 16.1 µs idle with one read (10 to
  18%), 33 against 24 µs with 4 (38%), and 66 against 46 to 58 µs busy with 4. Its hit path is the one of C++ with a
  bounds check more. Its slow path has two loads more (the check that the function doesn't read its own cycle, the
  bounds check of the cache) and reloads five registers that the inlined read of the cache took. Out of line, the slow
  path made it 33% slower ([outline](../bench/results/2026-12-23-i9-9980HK-lvc-cycle-outline.txt)); entries aligned to
  32 bytes, 12% slower ([align32](../bench/results/2026-12-23-i9-9980HK-lvc-cycle-align32.txt)).

### What the measures changed

16 cells of 32 bytes, read 8 times in a cycle, idle, Rust LTO. Each step comes from the run it links to, which ran
it in turns with the step before; the step of the harness from a comparison with C++.

| Step | ns | Raw results |
|---|---:|---|
| The reads of a cycle `#[inline]`: LLVM called them | 428 | [inline](../bench/results/2026-12-23-i9-9980HK-lvc-cycle-inline.txt) |
| `#[inline(always)]` | 307 | [inline](../bench/results/2026-12-23-i9-9980HK-lvc-cycle-inline.txt) |
| The cells and value size copied into the cycle cache, not read through the `Arc` | 253 | [variants](../bench/results/2026-12-23-i9-9980HK-lvc-cycle-variants.txt) |
| Each method's cycle in a function of its own, in both benches | 244 | [harness](../bench/results/2026-12-23-i9-9980HK-lvc-cycle-harness.tsv) |
| The entries, stride, cells, value size and cycle number copied into each cycle | 156 | [regs](../bench/results/2026-12-23-i9-9980HK-lvc-cycle-regs.txt) |

A cycle is a variable of its caller: LLVM keeps its fields in registers. It reads the fields of the cache again after
each write of an entry, which might change them for all it knows; C++ knows from the types that a write of a
`uint64_t` doesn't change a `uint32_t`. The copies of the fields first made the 256-byte case slower, with the same
instructions for a read: LLVM kept the result of the bench's loop on the stack in that instance of the closure. Since
then each method's cycle is a function of its own, in Rust and in C++. `read_changed()` didn't change `read()`: its
instructions are the same ([asm](../bench/results/2026-12-23-i9-9980HK-lvc-read-changed-asm.txt)).

## Push or pull

The time of one cycle of a calculation that uses the mid price of quotes of 64 bytes, reading each of 16 or 4096
cells 1 or 4 times, in ns (µs where it says). Pull: a `LastValueCache` of the quotes, read through an
`LvcCycleTransform` of their mids. Push: a `Disruptor` of 1024 slots of the quotes, drained at the start of each cycle
into an `LvcLocal` of mids. Another thread writes the cells in turn: not at all (idle), one quote per microsecond
(sparse), or all the time (busy). [lvc_local.rs](../crates/channel/benches/lvc_local.rs) and
[lvc_local.cpp](../bench/cpp/lvc_local.cpp), the cases of nodenative's `lvc_local_benchmark` with the harness of the
other benches. The design: [One thread's table](lvc.md#one-threads-table).

| Case | C++ | C++ LTO | Rust | Rust LTO |
|---|---:|---:|---:|---:|
| 16 quotes, mid 1x, idle: pull | 42 | 48 | 54 | 57 |
| 16 quotes, mid 1x, idle: push | 11 | 8 | 9 | 9 |
| 16 quotes, mid 4x, idle: pull | 71 | 99 | 110 | 110 |
| 16 quotes, mid 4x, idle: push | 29 | 19 | 22 | 22 |
| 16 quotes, mid 1x, sparse: pull | 46 | 55 | 60 | 60 |
| 16 quotes, mid 1x, sparse: push | 12 | 12 | 9 | 10 |
| 16 quotes, mid 4x, sparse: pull | 76 | 113 | 113 | 119 |
| 16 quotes, mid 4x, sparse: push | 31 | 22 | 22 | 24 |
| 16 quotes, mid 1x, busy: pull | 438 | 584 | 504 | 451 |
| 16 quotes, mid 1x, busy: push | 595 | 464 | 474 | 497 |
| 16 quotes, mid 4x, busy: pull | 508 | 671 | 578 | 621 |
| 16 quotes, mid 4x, busy: push | 348 | 1378 | 590 | 445 |
| 4096 quotes, mid 1x, idle: pull | 13.5 µs | 14.8 µs | 18.1 µs | 16.6 µs |
| 4096 quotes, mid 1x, idle: push | 1.2 µs | 1.0 µs | 1.0 µs | 1.0 µs |
| 4096 quotes, mid 4x, idle: pull | 21.8 µs | 29.3 µs | 32.6 µs | 31.3 µs |
| 4096 quotes, mid 4x, idle: push | 4.9 µs | 4.0 µs | 4.0 µs | 3.9 µs |
| 4096 quotes, mid 1x, sparse: pull | 14.7 µs | 14.6 µs | 18.2 µs | 17.6 µs |
| 4096 quotes, mid 1x, sparse: push | 1.3 µs | 1.1 µs | 1.0 µs | 1.0 µs |
| 4096 quotes, mid 4x, sparse: pull | 23.0 µs | 30.3 µs | 32.5 µs | 31.7 µs |
| 4096 quotes, mid 4x, sparse: push | 4.8 µs | 4.1 µs | 3.9 µs | 4.0 µs |
| 4096 quotes, mid 1x, busy: pull | 48.5 µs | 43.0 µs | 47.2 µs | 47.9 µs |
| 4096 quotes, mid 1x, busy: push | 9.0 µs | 8.9 µs | 9.1 µs | 8.8 µs |
| 4096 quotes, mid 4x, busy: pull | 45.2 µs | 51.2 µs | 56.2 µs | 62.9 µs |
| 4096 quotes, mid 4x, busy: push | 11.9 µs | 10.6 µs | 11.2 µs | 11.1 µs |
Median of 5 rounds, 2026-12-23 23:22, nodenative at `d9aa34a`, load 2.4 to 2.8:
[2026-12-23-i9-9980HK-lvc-local.tsv](../bench/results/2026-12-23-i9-9980HK-lvc-local.tsv); its
[log](../bench/results/2026-12-23-i9-9980HK-lvc-local.log) has, after each case, the quotes that a push cycle handled
and the writer's millions of quotes per second.

### What it says

- Push wins when few cells change: 2.4 to 6.6 times with 16 cells, and 4.4 to 17.5 times with 4096. A pull cycle
  loads the state of each cell it reads; a push cycle finds an almost empty ring, then reads its own memory. With 4096
  cells and a busy writer push still wins 3.8 to 5.7 times: the ring is almost full at each cycle (829 to 1023 of its
  1024 quotes), and its writer waits for room. A LastValueCache's writer never waits.
- With 16 cells and a busy writer neither wins (0.5 to 1.5): a push cycle handles 11 to 230 quotes for 16 cells, and
  takes 140 to 2170 ns from round to round; a pull cycle 240 to 740.
- Push, Rust is within 18% of C++ LTO: slower with 16 cells idle (22 against 19 ns read 4 times), the same with 4096
  (0.95 to 1.03 times); and faster than C++ at `-O2` (22 against 29 ns).
- Pull, C++ at `-O2` is the fastest, with the same instructions in its loop as C++ with LTO. With 16 cells, where the
  loop's jump lands makes most of the difference. Its compare and jump back stay inside a 32-byte block at `-O2`, and
  end on a boundary with LTO; on this CPU such a jump is slower, likely from the microcode against the JCC erratum. The
  same `-O2` code moved by 16 bytes, so that the pair ends on the boundary, takes 92 instead of 70 ns for 16 cells read
  4 times, close to the 99 of LTO; with 4096 cells it explains a fifth of the gap. Rust's loop has a jump on a boundary
  in every build tried (also with `-align-loops`), and one more: the check of the cell against the cycle's cells
  ([placement](../bench/results/2026-12-23-i9-9980HK-lvc-local-placement.txt)).

## Symbols

The time of one operation of a table of symbols with room for 16384, in ns: [symbols.rs](../crates/core/benches/symbols.rs)
and [symbols.cpp](../bench/cpp/symbols.cpp). The design: [symbols](symbols.md#threads).

| Case | C++ | C++ LTO | Rust | Rust LTO |
|---|---:|---:|---:|---:|
| find, 10000 symbols | 38.3 | 37.1 | 36.2 | 32.2 |
| find a symbol that is not there | 30.0 | 25.2 | 19.9 | 16.5 |
| get_index of a symbol that is there | 38.1 | 43.1 | 38.5 | 31.8 |
| get_index of a new symbol | 40.3 | 41.8 | 35.6 | 30.3 |
| at, 10000 symbols | 1.39 | 1.40 | 1.65 | 1.47 |
| get_index through a parent view, 3 levels | 38.0 | 38.6 | 37.6 | 31.5 |
| get_index of a known symbol, all its fields | 50.8 | 42.1 | 44.4 | 39.8 |
| intern_received_if_same of a known symbol, all its fields | 55.9 | 51.1 | 54.7 | 46.4 |
| get_index that fills the levels a parent added | 57.9 | 49.1 | 66.8 | 59.6 |
| find on 4 threads at once | 45.2 | 44.9 | 38.9 | 35.1 |

`bench/compare.sh 5`, nodenative `0886f25` (its PR 102), 2026-12-28 10:16, load 2.9 to 4.7: indicative for
differences of a few ns. Raw results:
[2026-12-28-i9-9980HK-symbols-if-same-cpp.tsv](../bench/results/2026-12-28-i9-9980HK-symbols-if-same-cpp.tsv). The
run before, with nodenative `6123e50`, on 2026-12-24:
[2026-12-24-i9-9980HK-symbols-fill.tsv](../bench/results/2026-12-24-i9-9980HK-symbols-fill.tsv).
Both hash the key and probe an open-addressing index; Rust hashes with [foldhash](https://crates.io/crates/foldhash).
The finds on 4 threads at once show that readers don't slow each other down, in both. The cases of 3 levels use
`BenchOption`: a `MainSymbol`, the currency and lot size of a stock, the strike of an option (80 bytes).

### SymbolKey

`SymbolTable` hashes the identity with the same function as `SymbolKey`, which finds symbols from other processes
(`RecordInfo::key`). The same bench before and after, `main` and the branch in turns, 3 rounds each, 2026-12-22, load
2.7, with the profile of the workspace: [2026-12-22-i9-9980HK-symbols-key.tsv](../bench/results/2026-12-22-i9-9980HK-symbols-key.tsv).

| Case | Before | After |
|---|---:|---:|
| find, 10000 symbols | 29.9 | 29.8 |
| find a symbol that is not there | 16.2 | 15.4 |
| get_index of a symbol that is there | 33.7 | 31.7 |
| get_index of a new symbol | 28.2 | 28.3 |
| find on 4 threads at once | 33.9 | 33.0 |

The medians of the rounds. The same within the noise: the code of the hash didn't change, only its place.

### Filling the levels

A `get_index` with a key of a deeper level fills the fields that the symbol doesn't have
([symbols](symbols.md#filling-the-levels)). The same bench before and after, `main` with the bench of the branch and
the branch, in turns, 10 rounds, 2026-12-24 13:28, load 2.3 to 3.0, both built with every function aligned to 64 bytes
(where the code lands moves results: [Snapshots](#snapshots)):
[2026-12-24-i9-9980HK-symbols-fill-turns.tsv](../bench/results/2026-12-24-i9-9980HK-symbols-fill-turns.tsv).

| Case | Before | After |
|---|---:|---:|
| find, 10000 symbols | 31.7 | 31.3 |
| find a symbol that is not there | 16.2 | 15.6 |
| get_index of a symbol that is there | 31.3 | 33.8 |
| get_index of a new symbol | 28.6 | 28.3 |
| at, 10000 symbols | 1.40 | 1.50 |
| get_index through a parent view, 3 levels | 31.8 | 34.8 |
| get_index of a known symbol, all its fields | 30.9 | 41.7 |
| get_index that fills the levels a parent added | 31.9 | 58.6 |
| find on 4 threads at once | 34.8 | 35.6 |

The medians of the rounds, in ns. Before, a key of a deeper level filled nothing.

- A lookup by the identity is the same within the noise: a key no longer than the identity returns after one
  compare. `at` loads the pointer of the version: 0.1 ns more.
- A known symbol with all its fields takes 10 ns more: the table compares the other fields of the key with the
  symbol's, to log other values. Those of `BenchOption` are at bytes 64 to 80, on the second cache line of the slot,
  which a lookup by name doesn't read. C++ compares nothing there.
- A fill takes 27 ns more, once per symbol and level: the mutex, a copy of the slot into a new version, and the lines
  of `filled` and of the versions.

Three experiments, in turns with both, 10 rounds, 2026-12-24 13:34, load 2.8 to 3.0: indicative.
[2026-12-24-i9-9980HK-symbols-fill-variants.tsv](../bench/results/2026-12-24-i9-9980HK-symbols-fill-variants.tsv).

| Build | All its fields | Fills |
|---|---:|---:|
| before | 32.9 | 31.4 |
| after | 39.3 | 60.4 |
| after, without the compare of the values | 35.4 | 55.8 |
| after, with a prefetch of the end of the struct at the probe | 35.7 | 55.8 |
| after, with the memory of every fill written in advance | 39.2 | 58.3 |

- The compare costs about 4 ns. A prefetch of its line, as soon as the probe has an ID, wins them back, but within the
  noise (faster in 8 rounds of 10, -11 to +2.5 ns), and it costs every lookup an instruction: not done.
- The fills don't wait for new pages: memory written in advance changes nothing.

Against C++ ([the table of Symbols](#symbols)), a fill takes 10 to 14 ns more on 2026-12-24, 9 to 11 on 2026-12-28: C++
writes the fields in place, into a cache line the lookup just read, and unlocks with a store; Rust writes a new version
([why](symbols.md#different-from-the-c-version)), and `parking_lot` unlocks with a compare-and-swap. A known symbol with
all its fields is as fast as in C++, or faster; since nodenative#65, C++ compares the values too. A first run, at
14:09, before `SymbolStore::len` and the ranges of the compare were `#[inline]`:
[2026-12-24-i9-9980HK-symbols-fill-uninlined.tsv](../bench/results/2026-12-24-i9-9980HK-symbols-fill-uninlined.tsv).
Without LTO, `at` called `len` from the bench's crate: 2.0 ns, 1.5 to 1.8 after.

### The log of changes

Each add and each fill also writes the table's [log of changes](symbols.md#changes-of-a-table-symbolpublisher): the
claim, the entry of the ring, then the count, under the mutex it holds anyway. The same bench before (`2d6e79a`) and
after, in turns, both built with every function aligned to 64 bytes, 2026-12-25 14:52, 30 rounds, load 2.9 to 4.0:
indicative. [2026-12-25-i9-9980HK-symbols-changes-30.tsv](../bench/results/2026-12-25-i9-9980HK-symbols-changes-30.tsv).

| Case | Before | After | After - before, median of the rounds | Rounds slower |
|---|---:|---:|---:|---:|
| find, 10000 symbols | 33.5 | 34.1 | -0.04 | 14 of 30 |
| find a symbol that is not there | 17.1 | 17.6 | +0.16 | 18 of 30 |
| get_index of a symbol that is there | 36.3 | 36.7 | +0.04 | 16 of 30 |
| get_index of a new symbol | 32.3 | 32.6 | +0.34 | 17 of 30 |
| at, 10000 symbols | 1.77 | 1.62 | -0.03 | 14 of 30 |
| get_index through a parent view, 3 levels | 36.3 | 35.4 | -0.55 | 13 of 30 |
| get_index of a known symbol, all its fields | 42.3 | 41.5 | -0.60 | 14 of 30 |
| get_index that fills the levels a parent added | 64.2 | 64.0 | +0.31 | 17 of 30 |
| find on 4 threads at once | 36.5 | 37.1 | -0.05 | 15 of 30 |

The medians of the rounds, in ns. An add and a fill cost 0.3 ns more, within the noise: the cases whose code didn't
change move by as much. Lookups don't see the log. A first run of 10 rounds, load 2.9 to 3.1, gave +1.4 and +1.0 ns,
with rounds from -1.8 to +4.6 ns:
[2026-12-25-i9-9980HK-symbols-changes.tsv](../bench/results/2026-12-25-i9-9980HK-symbols-changes.tsv). C++ measured
the same within its noise (nodenative PR 79).

### Symbols filled once

The [SymbolSubscriber](symbols.md#symbols-from-messages-symbolsubscriber) adds a message with
`intern_received_if_same()`: the lookup of `get_index()` tells whether the values differ, and a fill under the lock
fills nothing when they do. `get_index()` runs the same code without the answer. The same bench before (`main`,
`f36d9d4`) and after, in turns, both built with every function aligned to 64 bytes, 2026-12-28 09:49, 30 rounds, load
2.8 to 3.6: indicative.
[2026-12-28-i9-9980HK-symbols-if-same.tsv](../bench/results/2026-12-28-i9-9980HK-symbols-if-same.tsv).

| Case | Before | After | After - before, median of the rounds | Rounds slower |
|---|---:|---:|---:|---:|
| find, 10000 symbols | 32.2 | 35.3 | +1.12 | 18 of 30 |
| find a symbol that is not there | 16.8 | 16.9 | -0.13 | 14 of 30 |
| get_index of a symbol that is there | 36.6 | 36.6 | -0.43 | 12 of 30 |
| get_index of a new symbol | 32.3 | 30.7 | -1.20 | 9 of 30 |
| at, 10000 symbols | 1.65 | 1.60 | -0.03 | 13 of 30 |
| get_index through a parent view, 3 levels | 37.0 | 33.5 | -1.09 | 10 of 30 |
| get_index of a known symbol, all its fields | 44.1 | 41.4 | -0.90 | 13 of 30 |
| get_index that fills the levels a parent added | 71.7 | 66.1 | -4.50 | 5 of 30 |
| find on 4 threads at once | 35.7 | 36.2 | +0.40 | 16 of 30 |

The medians of the rounds, in ns. `get_index()` is no slower. `find`, whose code didn't change, moves by +1.1 ns: the
noise of the run. The fill is faster in 25 rounds of 30, by 4.5 ns, and its work didn't change: not explained.

Against C++ ([the table above](#symbols)), `intern_received_if_same()` of a known symbol with all its fields takes 54.7
ns, 46.4 with LTO; `internRecordIfSame()` of C++ 55.9 and 51.1. It costs 6 to 10 ns more than a `get_index()` of the
same symbol in Rust, 5 to 9 in C++: the record is copied into a key in the table's version, then hashed.

### The slots of the store

The slots of a `SymbolStore` are raw words, no longer a `Box`, so that a store keeps its symbols when it moves
([symbols](symbols.md#filling-the-levels)). The code doesn't change: the bench before (`f36d9d4`) and after, both
built with every function aligned to 64 bytes, has the same code in every function but formatting helpers
([`same_code.py`](../bench/same_code.py),
[2026-12-28-i9-9980HK-symbols-move-code.txt](../bench/results/2026-12-28-i9-9980HK-symbols-move-code.txt)). Then in
turns, 7 rounds, 2026-12-28 17:50, load 2.7 to 2.9:
[2026-12-28-i9-9980HK-symbols-move.tsv](../bench/results/2026-12-28-i9-9980HK-symbols-move.tsv).

| Case | Before | After | After - before, median of the rounds | Rounds slower |
|---|---:|---:|---:|---:|
| find, 10000 symbols | 31.5 | 30.4 | -1.22 | 2 of 7 |
| find a symbol that is not there | 16.2 | 16.2 | -0.39 | 3 of 7 |
| get_index of a symbol that is there | 32.1 | 32.4 | +1.28 | 5 of 7 |
| get_index of a new symbol | 28.3 | 30.4 | +0.32 | 5 of 7 |
| at, 10000 symbols | 1.50 | 1.52 | +0.03 | 4 of 7 |
| get_index through a parent view, 3 levels | 31.8 | 33.7 | +2.17 | 5 of 7 |
| get_index of a known symbol, all its fields | 36.4 | 36.1 | -0.96 | 3 of 7 |
| get_index that fills the levels a parent added | 69.1 | 60.9 | -9.27 | 2 of 7 |
| find on 4 threads at once | 35.0 | 34.0 | -0.74 | 2 of 7 |

The medians of the rounds, in ns. The same code moves by up to 2 ns between rounds, and the fill by 9: noise.

## Shared memory

With `shm`, a symbol table copies each symbol that it adds or fills into its segment
([shared memory](shm.md#symbol-tables)). The C++ table has its slots in the segment, and writes them once. The time of
one `get_index()`, in ns, with and without a segment: 10000 new symbols, then the stock and option levels of
`BenchOption` filled in symbols that a table of `MainSymbol` added. [shm.rs](../crates/shm/benches/shm.rs) and
[shm.cpp](../bench/cpp/shm.cpp).

| Case | C++ | C++ LTO | Rust | Rust LTO |
|---|---:|---:|---:|---:|
| get_index of a new symbol | 51.0 | 49.3 | 37.6 | 35.7 |
| get_index that fills the levels a parent added | 46.8 | 51.6 | 59.8 | 57.1 |
| get_index of a new symbol, in shared memory | 45.0 | 49.1 | 44.4 | 44.0 |
| get_index that fills the levels a parent added, in shared memory | 50.3 | 52.9 | 83.0 | 73.9 |

`BENCHES=shm bench/compare.sh 7`, nodenative `34074ef`, 2026-12-29 13:21, load 2.9. Raw results:
[2026-12-29-i9-9980HK-shm-symbols-2.tsv](../bench/results/2026-12-29-i9-9980HK-shm-symbols-2.tsv). A run at
13:04, while the load rose from 3.4 to 13, has the same order (indicative):
[2026-12-29-i9-9980HK-shm-symbols.tsv](../bench/results/2026-12-29-i9-9980HK-shm-symbols.tsv).

- An add costs Rust 7 to 8 ns more in shared memory: the copy of the slot into the segment, a line more. It stays as
  fast as C++, which adds in its segment at the cost of an add without.
- A fill costs Rust 17 to 23 ns more in shared memory, C++ 1 to 4. Rust writes a new version of the symbol, so that
  a reference keeps its values, then copies its new fields into the segment: two lines that aren't in the cache. C++
  writes one, its slot. Without a segment, Rust fills 5 to 13 ns slower than C++ already
  ([filling the levels](#filling-the-levels)).
- A fill copies only the words of its new fields, as C++ writes them in its slot. Before and after, both built with
  every function and loop aligned to 64 bytes, `CASE=fills`, in turns, 11 rounds, 13:29, load 2.6 to 2.7: in shared
  memory 80.5 and 79.2 ns, 2.07 faster, slower in 2 rounds of 11; without, 66.2 and 68.3, the same code. Within the
  noise: [2026-12-29-i9-9980HK-shm-fill-words.tsv](../bench/results/2026-12-29-i9-9980HK-shm-fill-words.tsv).

Without a segment, the table pays for its mirror only by a test in its adds and fills. The `symbols` bench before
(`e8ea778`) and after, built with every function and loop aligned to 64 bytes, in turns, 9 rounds, 12:56, load 2.6 to
2.8; then again with builds aligned to 64 and to 128 bytes, 9 rounds, 13:13, load 2.4 to 3.0. After - before, the
median of the rounds, in ns, and the rounds slower:

| Case | Aligned to 64 | Again | Aligned to 128 |
|---|---:|---:|---:|
| find, 10000 symbols | -0.28, 4 of 9 | -0.01, 4 of 9 | -0.33, 3 of 9 |
| find a symbol that is not there | -0.11, 4 of 9 | +0.09, 5 of 9 | +0.25, 5 of 9 |
| get_index of a symbol that is there | -0.14, 4 of 9 | +1.06, 5 of 9 | -0.32, 4 of 9 |
| get_index of a new symbol | +0.19, 5 of 9 | -0.78, 4 of 9 | -0.09, 4 of 9 |
| at, 10000 symbols | +0.04, 5 of 9 | -0.05, 3 of 9 | -0.01, 3 of 9 |
| get_index through a parent view, 3 levels | +4.59, 8 of 9 | -1.23, 3 of 9 | +1.45, 5 of 9 |
| get_index of a known symbol, all its fields | +1.63, 6 of 9 | +1.26, 7 of 9 | +2.01, 6 of 9 |
| intern_received_if_same of a known symbol, all its fields | +2.61, 6 of 9 | +2.71, 5 of 9 | -1.55, 4 of 9 |
| get_index that fills the levels a parent added | +1.33, 6 of 9 | +1.32, 7 of 9 | +0.75, 5 of 9 |
| find on 4 threads at once | -0.61, 4 of 9 | +0.29, 6 of 9 | +0.59, 6 of 9 |

[`same_code.py`](../bench/same_code.py) finds the lookup of a known symbol the same in both but for its registers; the
add has the copy, after its test. The parent view, +4.6 in the first run, is -1.2 and +1.5 in the second: noise. A
known symbol with all its fields stays 1.3 to 2.0 ns slower in the three, below the 2 ns that one build moves between
rounds; its instructions don't explain it. Raw results:
[2026-12-29-i9-9980HK-symbols-mirror.tsv](../bench/results/2026-12-29-i9-9980HK-symbols-mirror.tsv),
[2026-12-29-i9-9980HK-symbols-mirror-placement.tsv](../bench/results/2026-12-29-i9-9980HK-symbols-mirror-placement.tsv).

## Tables

The time per row of a table of reference data, in ns, and the bytes it holds per row:
[table.rs](../crates/core/benches/table.rs) and `samples/table_benchmark.cpp` of nodenative, run in turns by
[table.sh](../bench/table.sh). The design: [tables](tables.md#kept-by-column). A table of 200000 rows and 8 columns,
loaded from the same CSV text in both: symbol (a text of 9 bytes), venue (4 bytes), note (41 bytes), price (float), qty
(int), limit (int, null in one row of 10), active (bool) and traded (timestamp).

| Case | C++ | Rust |
|---|---:|---:|
| csv: the text parsed, then `traded` converted to a timestamp | 2850 | 2129 |
| scan: every cell, by row | 39.1 | 21.4 |
| columns: the same sums by column, with `cells::<T>()` and the bits of `validity()` | 6.8 | 7.0 |
| rows: `rows::<T>()`, each row into a record | 92.0 | 102.4 |
| bytes per row | 137.2 | 136.7 |

`bench/table.sh 7`, nodenative `0886f25` (its PR 102), 2026-12-28 16:54, load 2.0 to 3.9: indicative for differences
of a few ns. The medians of 7 turns of 5 rounds each. Raw results:
[2026-12-28-i9-9980HK-table-columns.tsv](../bench/results/2026-12-28-i9-9980HK-table-columns.tsv).

The cases `add` and `query` of C++, with DuckDB, are in [DuckDB](#duckdb); `schema` and `batch` in
[records into a table](#records-into-a-table).

The scan is faster in Rust: one `cell()` gives the type and the value, where C++ calls `null()` and then the getter of
the column's type. Tables are read when the engine starts, not on the hot path: the rows are within 11% of C++, and
the turns of the rows of Rust spread from 99 to 113 ns.

### Kept by column

A column is a vector of the type it keeps, and a bit per row for its nulls, as in C++ since its PR 96
([tables](tables.md#kept-by-column)). Before, a cell was 8 bytes, a text a `String` (24 bytes and an allocation of its
own), and each cell had a `bool` for null. The same bench before and after, with C++:

| Case | C++ | Before | After |
|---|---:|---:|---:|
| csv | 2850 | 2241 | 2129 |
| scan | 39.1 | 18.9 | 21.4 |
| columns | 6.8 | | 7.0 |
| rows | 92.0 | 99.1 | 102.4 |
| bytes per row | 137.2 | 201.6 | 136.7 |

The run above; the smoke runs before it:
[2026-12-28-i9-9980HK-table-columns-smoke.txt](../bench/results/2026-12-28-i9-9980HK-table-columns-smoke.txt).

- The bytes are those of C++: a text costs its bytes and 16, and a cell of `bool` 1 byte. The texts of a column are
  in one `String`, grown as the reader adds them. `shrink_to_fit()` didn't give the room back: on macOS a `realloc` to
  less keeps the block, 12.6 MB for 8.2 MB of texts, and the table held 162.4 bytes a row. Once a reader is done, the
  texts are copied to a block of their size.
- `columns` reads a column 3 times faster than the scan reads its cells; 5.7 times in C++, whose scan is slower.
- The scan costs 0.3 ns more per cell, in each of the 7 turns: a cell is read by the type that its column keeps, 7
  types, where it was 2 (a text or 8 bytes) and then the type of the column. C++ found the same, 0.3 ns, for the same
  reason. A text is read without checking the bounds of its characters: that check read the bytes at both ends of
  each text, and the scan took 28 ns a row in a smoke run.
- The rows: the turns of before and after overlap (96 to 121 ns, and 99 to 113).

### Records into a table

The way back: the records of `rows::<T>()` into a table again, by the columns of their type
([`RecordSchema`](tables.md#records-into-a-table), what the nodes that write other formats use). ns per row:

| Case | C++ | Rust |
|---|---:|---:|
| schema: `append()` of one record | 263.3 | 245.8 |
| batch: `append()` of 1000 records | 137.7 | 145.1 |

`bench/table.sh 7`, nodenative `0886f25`, 2026-12-28 17:21, load 2.5 to 5.1: indicative. The turns of the batch spread
from 131 to 176 ns in Rust, from 129 to 149 in C++. Raw results:
[2026-12-28-i9-9980HK-table-schema.tsv](../bench/results/2026-12-28-i9-9980HK-table-schema.tsv), with the other cases
the same as before within the noise; the smoke runs and the profiles:
[2026-12-28-i9-9980HK-table-schema-smoke.txt](../bench/results/2026-12-28-i9-9980HK-table-schema-smoke.txt).

- A batch adds its rows at once, then fills the cells column by column: a loop for each column into its `Vec`, and the
  bits of validity a word at a time. With a call for each cell it took 238 ns a row in a smoke run.
- What a batch has left is memory and texts: the growth of the columns and the free of the table (`madvise`, half of
  the samples of a profile), and the check that each text of a record is UTF-8 (15%), which C++ doesn't make: a text
  of a table must be UTF-8. `from_utf8_lossy` alone checked by chunks: a fifth of the time; `from_utf8` comes first.
- One record at a time, each column grows by a row for each record.

`RowReader` gives the place of a wrong cell in its error: the table, the row and the column. It built that text for
each cell, also when the cell was right. It now builds it only for an error, as C++ since its PR 98, and the text of a
timestamp or a duration only for a text field or an error. Two more changes: an integer goes into its field with a
copy of a known size for 1, 2, 4 and 8 bytes, not a call of `memmove`, and `Table::cell` is `#[inline]`, which the
scan of the bench calls from another crate.

| Case | C++ | Before | The place in errors only | Copies of a known size |
|---|---:|---:|---:|---:|
| rows | 92.1, 93.9 | 2145 | 100.5, 102.6 | 99.7 |
| scan | 38.6, 39.6 | 21.9 | 21.7, 23.0 | 19.4 |

Two runs of `bench/table.sh 7`, each with its C++, 2026-12-28, load 2.2 to 3.5:
[2026-12-28-i9-9980HK-table-rows.tsv](../bench/results/2026-12-28-i9-9980HK-table-rows.tsv) (16:09, before and the
place) and [2026-12-28-i9-9980HK-table-stores.tsv](../bench/results/2026-12-28-i9-9980HK-table-stores.tsv) (16:15, the
place and the copies). The copies were faster in each of the 7 turns, by 0.3 to 14.8 ns for the rows and 1.2 to 6.9 ns
for the scan.

### Paths

Records into a table through paths ([tables](tables.md#paths)): the case `paths`, Rust only, appends 1000 records per
call. Each has an ID, a `SymbolIdOf` of 4 venues and two legs. Its columns: the ID, the name of the venue, then three
paths: `venue.lot` through the symbol, `legs[1].qty` to an element, `legs[].qty` to all of them, a JSON array. The
cases `schema` and `batch` before (`8512855`) and after, whose `append()` now chooses between a column of the record
and a path for each column. ns per row:

| Case | C++ | Before | After |
|---|---:|---:|---:|
| schema: `append()` of one record | 239.1 | 250.4 | 253.9 |
| batch: `append()` of 1000 records | 134.4 | 150.5 | 144.2 |
| rows: `rows::<T>()`, each row into a record | 93.7 | 108.2 | 119.1 |
| paths: 1000 records, 2 columns and 3 paths | | | 284.3 |

`bench/table.sh 7`, nodenative `0886f25`, both Rust builds aligned to 64 bytes, 2026-12-28 18:14, load 1.9 to 7.4:
indicative. In turn 2 the build after took twice as long in every case. Raw results:
[2026-12-28-i9-9980HK-table-paths.tsv](../bench/results/2026-12-28-i9-9980HK-table-paths.tsv).

- The turns of `schema` and `batch` overlap: from 230 to 270 ns after and 229 to 279 before, from 123 to 160 after and
  128 to 162 before, without turn 2.
- `rows` is 8 ns slower in the median of the turns, with the same code: the loop of `rows::<BenchRow>` has the same
  instructions in both builds, one store before it aside. The turns spread from 102 to 122 ns after, 102 to 117
  before.
- A path walks its steps for each record. A path with `[]` writes its JSON text with `write!`.

### DuckDB

A table into DuckDB and back, in ns per row ([DuckDB](duckdb.md#by-chunks)). `add` is `Database::add()` of the table
above, and `query` is `query("SELECT * FROM t")` into a new table. The Rust side is
[table.rs](../crates/duckdb/benches/table.rs) of `nodenative-duckdb`. The C++ side is the same cases of
`samples/table_benchmark.cpp`, built with DuckDB 2.0.1, nodenative `c29085d` (its PR 108). `bench/table.sh 7` ran them
in turns, with the Rust build from before the inline ASCII check (`rust-before`):

| Case | C++ | Rust before | Rust |
|---|---:|---:|---:|
| add | 366.7 | 321.3 | 316.8 |
| query | 299.1 | 293.5 | 279.6 |

2026-12-28 19:42 to 19:49. The load was 2.0 to 2.6 in turns 1 to 3, then 8.8 to 17.8: indicative. These are the
medians of the 7 turns. The quiet turns:

| Turn (load) | add: C++ | Rust | query: C++ | Rust before | Rust |
|---|---:|---:|---:|---:|---:|
| 1 (2.6) | 294.3 | 274.2 | 232.8 | 293.5 | 256.9 |
| 2 (2.4) | 315.4 | 316.8 | 255.7 | 290.5 | 286.9 |
| 3 (2.0) | 701.8 | 287.1 | 619.8 | 277.4 | 252.0 |

The raw results are in [2026-12-28-i9-9980HK-table-duckdb.tsv](../bench/results/2026-12-28-i9-9980HK-table-duckdb.tsv).
The first run, of the code before, is in
[2026-12-28-i9-9980HK-table-duckdb-before.tsv](../bench/results/2026-12-28-i9-9980HK-table-duckdb-before.tsv): add 281.2
against 304.8 in C++, query 279.7 against 230.1. The probe of the texts is in
[2026-12-28-i9-9980HK-duckdb-texts-probe.txt](../bench/results/2026-12-28-i9-9980HK-duckdb-texts-probe.txt).

- **`add` is as fast as C++, or faster.** Rust doesn't check the texts it puts in, since a `String` is UTF-8. C++ calls
  `duckdb_valid_utf8_check` for each text.
- **`query` was 50 ns slower in the first run.** A probe of the query alone found the reason: a `from_utf8` call for
  each text cost 30 to 50 ns a row of 3 texts (4, 9 and 41 bytes). `is_ascii()` inline costs 10 to 20 ns. Checking
  all the texts of a chunk in one call saves less, because copying them costs as much.
- **About 10% is left in the quiet turns.** One part is the check. The other is the texts of a column, kept in one
  `String` that doubles as it grows: reserving its size at once saved 10 to 15 ns. C++ keeps its texts in blocks of
  64 KiB. The check stays: DuckDB's texts are UTF-8 only if every writer of the C API wrote UTF-8, and in Rust a `&str`
  that is not UTF-8 is undefined behaviour.
- **Most of the time is DuckDB's**, in both programs: the scan of its result, and the copies of its strings.

### DuckDB publisher

The DuckDbPublisher node writes trades of 12 columns from its ring into a table of the engine's DuckDB, and commits
them ([DuckDB](duckdb.md#publisher)). `batch N` is N trades put in the ring while the node's thread is held, then the
time until `written()` has them (`append`). `latest N` is the same into a table of `latest` with N symbols, through
`INSERT ... ON CONFLICT DO UPDATE`. `latency` is one trade, then the next once it is written, 200 µs apart. `copy F`
is a roll of the node's [files](duckdb.md#files): the table of 102400 trades into a file of Parquet, CSV or JSON by
COPY, then emptied by DELETE, both through `Engine::query`. The Rust side is
[publisher.rs](../crates/duckdb/benches/publisher.rs) of `nodenative-duckdb`. The C++ side is
`samples/duckdb_publisher_benchmark.cpp`, nodenative `c29085d` (no change to the node since). Both load the library of
DuckDB 2.0.1's release: its x86_64 code is the same file. The C++ trade has a `bool`; the Rust one a `u8` in its
place, since records have no bool. `bench/duckdb_publisher.sh 3` ran them in turns, 3 rounds a turn; the table has the
medians of the turns:

| Case | C++, per row | Rust, per row | C++, per batch | Rust, per batch |
|---|---:|---:|---:|---:|
| batch 1 | 714.3 µs | 722.8 µs | 0.71 ms | 0.72 ms |
| batch 16 | 46.0 µs | 44.8 µs | 0.74 ms | 0.72 ms |
| batch 256 | 3.22 µs | 3.02 µs | 0.82 ms | 0.77 ms |
| batch 4096 | 570 ns | 597 ns | 2.33 ms | 2.45 ms |
| latest 16 | 187.4 µs | 191.1 µs | 3.00 ms | 3.06 ms |
| latest 256 | 14.3 µs | 14.3 µs | 3.67 ms | 3.66 ms |
| latest 4096 | 1.45 µs | 1.44 µs | 5.95 ms | 5.90 ms |
| latency: p50 | 1.11 ms | 0.76 ms | | |
| latency: p99 | 1.71 ms | 1.97 ms | | |
| latency alone: p50 | 0.85 ms | 0.82 ms | | |
| latency alone: p99 | 1.43 ms | 1.37 ms | | |
| copy parquet, alone | 484 ns | 502 ns | 49.6 ms a file | 51.4 ms a file |
| copy csv, alone | 678 ns | 727 ns | 69.4 ms a file | 74.4 ms a file |
| copy json, alone | 870 ns | 905 ns | 89.0 ms a file | 92.6 ms a file |

All the cases: 2026-12-28 22:04 to 22:37, load 3.0, 3.3 and 4.9 at the turns. `copy` alone: 22:38 to 22:39, 5 turns,
load 2.4 to 2.7. The latency alone: 21:32 to 21:34, load 3.3 to 4.3. Indicative. The raw results are in
[bench/results](../bench/results):

- [all the cases](../bench/results/2026-12-28-i9-9980HK-duckdb-publisher-files.tsv): the rows of the table but `alone`;
- [`copy` alone](../bench/results/2026-12-28-i9-9980HK-duckdb-publisher-copy-alone.tsv): `CASE=copy`, 5 turns;
- [the latency alone](../bench/results/2026-12-28-i9-9980HK-duckdb-publisher-pause.txt): 3 turns;
- [`latest` and the latency](../bench/results/2026-12-28-i9-9980HK-duckdb-publisher-lat-alone.tsv): `CASE=lat`;
- [all the cases, before Rust had `copy`](../bench/results/2026-12-28-i9-9980HK-duckdb-publisher.tsv);
- [`latest` alone, before Rust had `copy`](../bench/results/2026-12-28-i9-9980HK-duckdb-publisher-latest.tsv).

- **The two programs cost the same.** A commit costs DuckDB about 0.7 ms whatever the size of the batch, and about
  3 ms with `latest`. The node's own work is a small part, in both languages. At this load, a case moves by 10 to 20%
  from one turn to the next.
- **A roll costs 0.5 to 0.9 µs a row**: 50 ms for a file of 102400 rows in Parquet, 70 ms in CSV, 90 ms in JSON. It
  is DuckDB's COPY and DELETE in both, with the same library: alone, the turns go from 0.78 to 1.32 (Rust/C++), the
  medians from 1.04 to 1.07. In the run of all the cases they are 1.10 to 1.18, with turns from 0.91 to 1.26. The
  messages wait in the ring while their thread rolls: [Files](duckdb.md#files).
- **The latency is the same alone, and not after the other cases.** The first run, before Rust had `copy`, had Rust
  faster in `latest 4096` (0.79) and the latency (0.65): C++ alone ran its `copy` cases. That explains `latest`, the
  same now that both run them, but not the latency. Its p50 is 1.11 ms in C++ and 0.76 in Rust after all the cases
  (0.69), 1.00 and 0.90 after the `latest` cases (0.90), 0.85 and 0.82 alone. Its p99 goes the other way: 1.16, 1.00
  and 0.96. Both get slower after the other cases, C++ more: not explained yet. The files don't change the latency
  case of the node.
- **A thread that sleeps costs about 60 µs here.** 200 µs apart, the Rust thread is still awake: `wait: sleep` sleeps
  after a millisecond without work. The C++ one sleeps at once. With 2 ms apart (`PAUSE_US=2000`), the Rust thread
  sleeps too: its p50 is 0.88 ms against 0.82 ms, and its p99 1.57 against 1.37 ms.
- **DuckDB is for the history and the queries, not for the path of the messages.** The node is on a thread of its
  own, and its batches grow under load: a batch of 4096 rows takes the time of 3 commits of one row.

## Latency

The cost of measuring a latency on the hot path, in ns: a read of the clock, and a record into the histogram of a
`LatencyRecorder` (C++: `util::LatencyReporter`), alone and while another thread collects every millisecond.
[latency.rs](../crates/core/benches/latency.rs) and [latency.cpp](../bench/cpp/latency.cpp), the cases of
`samples/latency_benchmark.cpp` of the C++ nodenative. The design: [latency](latency.md#the-clock).

| Case | C++ | C++ LTO | Rust | Rust LTO |
|---|---:|---:|---:|---:|
| read the cpu ticks | 5.6 | 5.5 | 5.7 | 5.3 |
| read the monotonic clock | 35.2 | 35.2 | 31.9 | 31.3 |
| record | 3.3 | 3.3 | 3.2 | 3.7 |
| record, collect every 1 ms | 3.4 | 3.3 | 3.3 | 3.5 |
| record nanos | 2.0 | 2.1 | 2.5 | 1.8 |
| record since cpu ticks | 11.4 | 11.5 | 11.3 | 12.5 |

The medians of 5 rounds, 2026-12-22, nodenative at `176e354` (its latency code is that of `bd4265d`), load 2.8 at the
start and 3.2 at the end, 7 over the 5 minutes before: indicative. Raw results:
[2026-12-22-i9-9980HK-latency.tsv](../bench/results/2026-12-22-i9-9980HK-latency.tsv).

**The same cost.** Both read `rdtsc` (`cpu ticks`), 6 times faster than the monotonic clock (`Instant::now()`,
`steady_clock::now()`), and record with the same instructions: two selects pick the bucket, then a load and a store per
count, no atomic read-modify-write. A collect every millisecond costs the recording thread nothing measurable. The
rounds of each program spread by 0.5 to 0.8 ns.

One difference is not noise: Rust with LTO is slower than Rust without on `record` and `record since` in most rounds,
and faster on `record nanos`. The code is the same; LTO lays out the common case of `to_nanos` (ticks below the cap of
18 minutes) behind a taken jump, which `record nanos` doesn't run.

### The design of the record

The first Rust record took 6.6 ns against 3.3 in C++. Three changes, each measured in turns with C++ (load 4 to 7,
indicative): [2026-12-22-i9-9980HK-latency-designs.txt](../bench/results/2026-12-22-i9-9980HK-latency-designs.txt).

| `record nanos` | Rust | C++ |
|---|---:|---:|
| A branch for each kind of outlier | 6.6 | 3.3 |
| Two selects (`cmov`), as C++ | 3.6 to 3.9 | 2.5 to 2.6 |
| One array from one pointer, as C++ | 2.9 to 3.0 | 2.2 to 2.5 |
| The same, the pointer read once | 1.9 to 2.5 | 2.1 to 2.2 |

- **Branches.** The bench records random latencies, so the CPU mispredicted the branch to the upper outliers.
- **Pointers.** The record went from the recorder to the shared state, then to the histogram and its slice. Now the
  recorder keeps a pointer to the counts it writes, with sum, min and max after the buckets, as C++ does.
- **One read.** LLVM read that pointer again after each store to a count: an atomic store might change the `Cell` that
  holds it, for all it knows. The record now reads it once.

## TCP relay

The round trip of a message over TCP on one machine, in µs: a Rust engine sends it (a node, then a TcpPublisher), a
relay receives it and sends it back (a TcpSubscriber, then a TcpPublisher), and another Rust engine receives it (a
TcpSubscriber, then a node), which lets the first one send the next. One message is on the way at a time. The relay is a
Rust engine, or the C++ sample engine (`out/cmake/engine_sample`) with the same config, in turns:
[relay.rs](../crates/net/benches/relay.rs). Every thread spins: `wait: spin` in Rust, `io: busy` in C++. The design:
[network](network.md).

| Relay | Fastest | Median | 99th percentile |
|---|---:|---:|---:|
| Rust | 12.8 | 21.6 | 94.1 |
| C++ | 12.8 | 22.0 | 115.5 |

The medians of 5 rounds of 20000 round trips each, 2026-12-22, nodenative at `ff9265d`, load 2.6 to 3.2 (11 over the
5 minutes before): indicative. Raw results: [2026-12-22-i9-9980HK-relay.tsv](../bench/results/2026-12-22-i9-9980HK-relay.tsv).

**The relays cost the same.** Two trips through the loopback of the kernel take most of the 22 µs: each relay only
reads a socket, publishes, and writes a ring and a socket. The 99th percentile is lower in Rust in every round (89 to 97
µs, against 114 to 117).

### With symbols, and with TLS

The three cases in turns, in each round: plain; `symbols: main` on every network node (`CASE=symbols`), where each
subscriber finds the symbol of the message in its own table, by the index the publisher sent; and TLS on both
connections (`CASE=tls`), with a server certificate signed by a test authority. The medians of 5 rounds of 20000 round
trips each, 2026-12-22, nodenative at `7af767d`, load 2.5 before and 3.8 after: indicative. Raw results:
[2026-12-22-i9-9980HK-relay-tls.tsv](../bench/results/2026-12-22-i9-9980HK-relay-tls.tsv).

| Relay | Case | Fastest | Median | 99th percentile |
|---|---|---:|---:|---:|
| Rust | plain | 13.1 | 22.4 | 72.8 |
| C++ | plain | 12.8 | 21.6 | 107.9 |
| Rust | symbols | 13.7 | 22.6 | 68.9 |
| C++ | symbols | 12.7 | 22.6 | 85.6 |
| Rust | TLS | 15.3 | 26.1 | 74.8 |
| C++ | TLS | 19.1 | 26.6 | 113.4 |

- **Symbols cost nothing visible.** They add an array lookup on each side of a message: nanoseconds against the 22 µs
  of the trip, in both.
- **TLS adds 4 to 5 µs a round trip** (3.7 in Rust, 5.0 in C++): two TLS connections, each encrypting and decrypting
  a record. rustls (aws-lc-rs) and OpenSSL take about the same median. The fastest trip is shorter in Rust in every
  round, by 2.4 to 3.9 µs.
- **The 99th percentile is lower in Rust** in 14 rounds of 15. In the other, C++ plain round 5, it has a median of
  15.2 µs, against 21.4 to 22.6 in its other rounds: the machine, not the relay.

An earlier run of `symbols`, at `bd4265d`, stopped in round 3
([2026-12-22-i9-9980HK-relay-symbols.tsv](../bench/results/2026-12-22-i9-9980HK-relay-symbols.tsv)), and so did runs
after it ([2026-12-22-i9-9980HK-relay-hangs.txt](../bench/results/2026-12-22-i9-9980HK-relay-hangs.txt)): the C++
relay logged `connected, from message 2`. The
Rust subscriber said `connected()` at the TCP connect, before the publisher accepted, and the bench sent its first
message into that gap. `connected()` now waits for the publisher's first frame ([network](network.md)).

### Over UDP

The same round trip with a UdpPublisher and a UdpSubscriber at each step (`CASE=udp`): the sender to the relay, the
relay to the receiver, each subscriber started before the publisher that sends to it. All four cases in turns, the
medians of 5 rounds of 20000 round trips each, 2026-12-22, the C++ `engine_sample` of 03:29 (`7af767d`), load 2.9
before and 4.4 after: indicative. Raw results:
[2026-12-22-i9-9980HK-relay-udp.tsv](../bench/results/2026-12-22-i9-9980HK-relay-udp.tsv).

| Relay | Case | Fastest | Median | 99th percentile |
|---|---|---:|---:|---:|
| Rust | UDP | 16.9 | 20.2 | 68.2 |
| C++ | UDP | 16.4 | 19.9 | 79.6 |
| Rust | TCP plain | 12.8 | 22.4 | 74.7 |
| C++ | TCP plain | 12.5 | 21.6 | 92.5 |
| Rust | TCP symbols | 13.2 | 22.6 | 75.3 |
| C++ | TCP symbols | 12.6 | 23.2 | 103.4 |
| Rust | TCP TLS | 15.3 | 27.0 | 79.5 |
| C++ | TCP TLS | 19.4 | 25.9 | 109.8 |

- **UDP costs the same in both**, 20 µs: 2 µs under TCP for the median, 4 µs over it for the fastest trip. Each
  datagram is one `send()` and one `recv()` in both; why the fastest trip is slower than with TCP isn't measured.
- **The TCP nodes didn't change** with the code they now share with the UDP nodes (`Feed`, `Stream`, `Decoder`): the
  Rust medians are those of the run above, 22.4 and 22.6 µs, and TLS 27.0 against 26.1, its round 5 at 29.2 while the
  load rose (C++ too: 30.7).
- The 99th percentile is lower in Rust in every case, as the median of the rounds; not in every round (UDP round 1:
  72.0 against 59.4).

### An announcement of the symbols

Every `announce`, a UdpPublisher sends the Symbol frames of all its symbols again. What it costs a UdpSubscriber that
knows them already, on its thread: 10000 symbols of `MainSymbol` (64 bytes) in 834 datagrams of 1400 bytes, from the
first read of the socket to the publish of the message after them
([announce.rs](../crates/net/benches/announce.rs): a gate node holds the thread while the datagrams go into the
socket). Before, the subscriber looked each symbol up again by its identity (a hash); now an index that has its
symbol keeps it, for the session. The two builds in turns, 5 rounds of 200 announcements, 2026-12-22, load 2.9:
[2026-12-22-i9-9980HK-announce.tsv](../bench/results/2026-12-22-i9-9980HK-announce.tsv).

| µs an announcement | Fastest | Median | 99th percentile | ns a symbol |
|---|---:|---:|---:|---:|
| Before: a lookup by identity | 1824 | 2143 | 4275 | 214 |
| After: the index only | 1435 | 1730 | 2987 | 173 |

19% less, in every round. The lookup was 40 ns of the 214 a symbol. The rest is reading the 834 datagrams: 2.1 µs a
datagram, its `recv()` and its 12 frames together, not measured apart. Messages that came during an announcement
waited for all of it: the next section.

### Messages during an announcement

What users see of an announcement: the latency of the messages, from before the publish to the subscriber's handler.
A feed publishes a message every 10 µs, for one of 10000 symbols in turn, through a UdpPublisher that announces them
every 50 ms, to a UdpSubscriber in another engine of the process; 200000 messages, after one for each symbol
([announcing.rs](../crates/net/benches/announcing.rs)). The case `quiet` is the same without announcement.

Before, the publisher put the whole announcement into one step: it encoded the 10000 Symbol frames again, sent the 834
datagrams, and the subscriber read them all before the messages that followed. Now it keeps the Symbol frames it sent,
and sends them a datagram at a time, at most one every `announceGap` (10 µs by default), between the messages. C++ sends an announcement at once,
as before.

The two builds in turns, 5 rounds, 2026-12-22 10:17, load 2.8 to 3.5 at the start of each run, so indicative: the
median of the rounds, in µs
([2026-12-22-i9-9980HK-announcing.tsv](../bench/results/2026-12-22-i9-9980HK-announcing.tsv)).

| µs from publish to handler | Median | 99th percentile | 99.9th | Slowest |
|---|---:|---:|---:|---:|
| Before, announced every 50 ms | 8.5 | 2994 | 3705 | 4527 |
| After, announced every 50 ms | 8.5 | 74 | 115 | 441 |
| Before, without announcement | 8.4 | 78 | 120 | 504 |
| After, without announcement | 8.9 | 60 | 101 | 268 |

Before, the messages published during an announcement waited for all of it: more than 1% of them 3 ms, the slowest
4.5 ms. Now the percentiles are those of the case without announcement: the tail of 60 to 80 µs
is this laptop, with four threads that spin. Without announcement the two builds run the same code but a compare a
step: the 0.5 µs between their medians is the order of the turns. Run again with the build after first, 6 rounds, load
2.6 to 3.4, the medians are 8.9 after and 8.8 before
([2026-12-22-i9-9980HK-announcing-quiet.tsv](../bench/results/2026-12-22-i9-9980HK-announcing-quiet.tsv)). In one round of 5 a stall of 20 ms hit the case after, announced (99th
percentile 610 µs); the median of the rounds leaves it out.

Sending a datagram at each step, at most one every 5 µs, or one every 10 µs gave the same within the noise
([the smoke runs](../bench/results/2026-12-22-i9-9980HK-announcing-smoke.tsv)): 10 µs keeps a subscriber slower than
the publisher's `send()` from falling behind, for a compare a step. It is the default of `announceGap`.

### The stage `send`

What a publisher measures with `latency`: from the publish of a message, on the feed's thread, to the end of its write
into the socket ([send.rs](../crates/net/benches/send.rs): a message every 10 µs, 200000 of them, buckets of 1 ns; a
thread of the bench reads the socket). Before, the step of a publisher read the clock (`Instant::now()`, 31 ns: see
[Latency](#latency)) between taking the messages and writing them, and the TcpPublisher also accepted new connections
and looked for closed ones there, once a millisecond: system calls. Now the messages go first, then the clock and the
periodic work; what that work adds goes at the next step.

The two builds in turns, the order swapped each round, 10 rounds, 2026-12-22 10:35, load 2.7 to 3.3: indicative. The
median of the rounds, in ns, and the median of the differences of the rounds
([2026-12-22-i9-9980HK-send.tsv](../bench/results/2026-12-22-i9-9980HK-send.tsv)).

| ns from publish to socket | Median | 99th percentile | Mean | Before - after, by round |
|---|---:|---:|---:|---:|
| UdpPublisher, before | 3666 | 20038 | 4030 | |
| UdpPublisher, after | 3623 | 18290 | 3954 | 51 (-88 to 175), 8 rounds of 10 faster |
| TcpPublisher, before | 3506 | 18877 | 3849 | |
| TcpPublisher, after | 3408 | 19173 | 3816 | 51 (-35 to 426), 7 rounds of 10 faster |

About 50 ns less at the median, for both, in most rounds but not all: a round spreads by more than that. A first
version of the change, which wrote again after the periodic work, ran the same way 7 minutes before (load 2.9 to 3.5):
TCP 74 ns faster in each of the 10 rounds, UDP 5 ns, within the noise
([2026-12-22-i9-9980HK-send-second-flush.tsv](../bench/results/2026-12-22-i9-9980HK-send-second-flush.tsv)). The
`send()` and `write()` system calls are most of the stage: 3.5 µs on macOS.

### Conflation

With `conflate`, the TcpPublisher copies each message into its table of latest values, for the subscribers that fall
behind ([network](network.md#conflation)). [send.rs](../crates/net/benches/send.rs) measures it twice, with a subscriber
that keeps up (`conflateAfter` is 32 MiB):

- the stage `send`, as above: `tcp-conflate`;
- a burst: a feed publishes 5 million messages of 1000 symbols, as fast as the ring takes them. The ns per message from
  the start of the feed to the last message taken from the ring: `tcp-burst`, and `tcp-burst-conflate`.

Before the change (`main`, `8bc8f7a`) and after, in turns, the order swapped each round, 8 rounds, 2026-12-24 10:27,
load 2.6 to 3.0. In the last round the load rose to 9.4, and the burst before took 1176 ns per message: the medians are
of rounds 1 to 7 ([2026-12-24-i9-9980HK-send-conflate.tsv](../bench/results/2026-12-24-i9-9980HK-send-conflate.tsv)).

| TcpPublisher | Stage `send`, median | 99th percentile | Burst, ns per message |
|---|---:|---:|---:|
| before | 3547 | 16405 | 40.3 |
| after | 3458 | 20877 | 41.0 |
| after, `conflate` | 3539 | 19038 | 51.1 |

- **Without `conflate`, nothing changed.** The burst: 1.8 ns more per message at the median of the differences of
  the rounds, from 7.6 less to 2.7 more. The stage `send` was 105 ns shorter after in each round (30 to 170):
  nothing in the change shortens it, and it stays unexplained. Where the code lands in memory may be enough: it moved
  a loop by 30% in [push or pull](#push-or-pull).
- **`conflate` costs about 11 ns a message** in a burst: 10.6 at the median of the differences, 3.4 to 14.6, more in
  every round. It is the copy of the message into the table: a few compares, and a call to `memcpy`, as C++ does. In
  the stage `send`, it is 70 ns more at the median (6 rounds of 7), within the spread of a round.

### Snapshots

When a subscriber asks for the latest values ([snapshot](network.md#snapshot-at-connect)), the TcpPublisher encodes
the latest message of every name and symbol, with its Symbol frame, and the live messages of all its subscribers wait
meanwhile. It encodes them in parts of 64 KiB. [snapshot.rs](../crates/net/benches/snapshot.rs) and
`samples/snapshot_benchmark.cpp` of nodenative measure it with a quote of each of 1000, 10000 and 100000 symbols:

- whole: the snapshot encoded at once into a new buffer, the median of the rounds: what C++ did before the parts;
- part: one part, its median and 99th percentile over every part of every round: how long the live messages wait.

Rust encodes on the publisher's thread, through `with_node`, while the engine runs: the node stays on its thread. C++
stops its engine first, and encodes on the main thread.

5 runs in turns, 30 rounds per size each, 2026-12-24 11:50, load 3.4 to 3.9: indicative. The medians of the runs, in
µs; nodenative `d9aa34a`, built in a clone by its CMake (`-O2`)
([2026-12-24-i9-9980HK-snapshot.txt](../bench/results/2026-12-24-i9-9980HK-snapshot.txt)).

| Symbols | Bytes | Parts | Whole, C++ | Whole, Rust | Part p50, C++ | Part p50, Rust | Part p99, C++ | Part p99, Rust |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1000 | 176096 | 3 | 61.5 | 56.1 | 19.7 | 19.1 | 52.0 | 108.5 |
| 10000 | 1760096 | 27 | 855.7 | 599.5 | 19.2 | 18.8 | 104.0 | 35.1 |
| 100000 | 17600096 | 269 | 9706.2 | 11139.2 | 20.5 | 19.4 | 51.1 | 29.0 |

- **A part takes about 19 µs, whatever the number of symbols**: 372 values of 176 bytes, 52 ns each, a Symbol frame
  and a message. The same bytes and the same parts in both languages; Rust is 0.4 to 1.1 µs faster at the median of
  a part. At 1000 symbols a run has 90 parts, and its p99 is the slowest of them.
- **At once, Rust is slower at 100000 symbols: the growth of its buffer, not the encoding.** The parts add up to
  5.2 ms (269 × 19.4 µs) of the 11.1. A probe build that reserved 32 MiB before it started took 5.0 ms, and 509 µs at
  10000 symbols against 590, load 22 after its build: indicative
  ([2026-12-24-i9-9980HK-snapshot-reserve.txt](../bench/results/2026-12-24-i9-9980HK-snapshot-reserve.txt)). The
  rest is the buffer that grows from empty to 17.6 MB. C++ grows its buffer too: 4.2 ms over its parts at 100000
  symbols, 340 µs at 10000, where Rust takes 90. The publisher never encodes a snapshot at once: it encodes a part
  into the buffer of the subscriber, which keeps its capacity.

Without `snapshot`, the publisher checks an `Option` more at each write, and the subscriber a `bool` more for each
message. [send.rs](../crates/net/benches/send.rs) (the stage `send`, and the burst) and
[relay.rs](../crates/net/benches/relay.rs) (`CASE=plain`) measured `main` (`83fca4a`) and the change in turns, the
order swapped each round, 8 rounds from 12:00, each started at a load under 3. The load rose to 11 by the end: the
medians are of rounds 1 to 6
([2026-12-24-i9-9980HK-snapshot-hot.tsv](../bench/results/2026-12-24-i9-9980HK-snapshot-hot.tsv)). Then the same, both
built with every function aligned to 64 bytes, 8 rounds from 12:32, load 2.0 to 3.0
([2026-12-24-i9-9980HK-snapshot-hot-a64.tsv](../bench/results/2026-12-24-i9-9980HK-snapshot-hot-a64.tsv)).

| Build | Stage `send`, median ns | Burst, ns per message | Relay round trip, median µs |
|---|---:|---:|---:|
| before | 3564 | 41.4 | 22.6 |
| after | 3650 | 43.4 | 22.4 |
| before, functions aligned to 64 | 3549 | 42.2 | 22.5 |
| after, functions aligned to 64 | 3498 | 40.6 | 22.7 |

- **The change costs nothing measurable; where the code lands did.** In the default builds the stage `send` was
  119 ns longer after at the median of the differences of the rounds (5 rounds of 6), and the burst 1.8 ns (5 of 6).
  Yet `Stream::encode_flagged`, which encodes each message, has the same instructions in both builds, 16 bytes further
  modulo 32 after. With every function aligned to 64 bytes (`RUSTFLAGS="-C llvm-args=-align-all-functions=6"`), the
  stage differs by 16 ns (0.5%, less than a round spreads), and the burst is 2.0 ns faster after (6 rounds of 8).
- The relay round trip, through a TcpSubscriber that decodes each message, is the same: 0.2 µs less, then 0.35 more.
### Symbols filled later

A symbol goes with the bytes of its struct that the publisher's table filled, and goes again once a node filled more
([Network](network.md#symbols)). The publisher checks a byte for each message of a symbol, as before, and now
compares its ID with the size of the table rather than loading the symbol; the subscriber reads the filled bytes of
each Symbol frame. The same benches before and after, the branch of the fill (`746542a`) with the `send` bench of this
one and this one, in turns, the order swapped each round, 8 rounds, 2026-12-24 15:30, load 2.0 to 2.8 at the start of
the rounds:
[2026-12-24-i9-9980HK-symbol-fill-net.tsv](../bench/results/2026-12-24-i9-9980HK-symbol-fill-net.tsv). Medians of
the rounds.

| Case | Build | Before | After | Rounds slower after |
|---|---|---:|---:|---:|
| `tcp-burst-symbols`, ns per message | default | 42.7 | 40.8 | 4 of 8 |
| `tcp-burst-symbols`, ns per message | aligned to 64 | 41.8 | 39.1 | 1 of 8 |
| `tcp-burst`, ns per message (no table) | aligned to 64 | 38.6 | 39.2 | 3 of 8 |
| an announcement of 10000 known symbols, µs | default | 1610 | 1629 | 5 of 8 |
| an announcement of 10000 known symbols, µs | aligned to 64 | 1560 | 1593 | 5 of 8 |
| relay round trip with symbols, µs | aligned to 64 | 22.0 | 22.1 | 3 of 8 |

- A burst of a TcpPublisher with a table, 5 million messages of 1000 symbols (`tcp-burst-symbols`, a new case of
  [send.rs](../crates/net/benches/send.rs)), is as fast, or 3 ns faster: the symbol isn't loaded anymore.
- An announcement takes 1 to 2% more, within the spread of the rounds (-39 to +89 µs with the aligned builds): each
  Symbol frame of a known symbol now reads its filled bytes, and whether the source has symbols received in part.
  C++ measured 3 to 4% more for the same change (its PR 63).
- The round trip through a relay with symbols is the same.

### Symbols of another level

The Hello gives the levels of the type of the publisher's table, and the subscriber reads the part of each new symbol
that its table has in common with them ([symbols](symbols.md#symbols-from-other-processes)). A Symbol frame of a
known symbol costs what it did: the subscriber computes that part only for a symbol it doesn't have yet, or one
received partly filled. The announcement of [announce.rs](../crates/net/benches/announce.rs), before (`b031662`) and
after, default builds and builds with every function aligned to 64, in turns, the order swapped each round, 5 rounds,
2026-12-25 15:31, load 2.7 to 3.0 at the start of the rounds:
[2026-12-25-i9-9980HK-symbol-levels-announce.tsv](../bench/results/2026-12-25-i9-9980HK-symbol-levels-announce.tsv).
Medians of the rounds.

| µs an announcement of 10000 known symbols | Build | Before | After | Rounds slower after |
|---|---|---:|---:|---:|
| Median | default | 1684 | 1667 | 2 of 5 |
| Median | aligned to 64 | 1684 | 1693 | 2 of 5 |
| Fastest | default | 1515 | 1493 | |
| Fastest | aligned to 64 | 1492 | 1499 | |

The same within the noise: the rounds differ by -73 to +69 µs. C++ measured the same for its change (PR 67): 1545 µs
for an announcement of 100k symbols, 1534 before.

### SymbolIdOf fields

[encode.rs](../crates/net/benches/encode.rs) ([SymbolIdOf fields](network.md#symbolidof-fields)), the mirror of
`net_encode_benchmark` of nodenative: the code of a TcpPublisher and of a UdpSubscriber without their sockets, on their
threads. The publisher encodes 1000 messages of 32 bytes into a stream of its own, then the subscriber reads these
frames, and nothing subscribes to what it publishes. The messages are without fields, or with three: two stocks, and
an option whose symbol names a stock. Each program prints the median of 25 rounds. `bench/encode.sh 7` ran C++
(`da435d7`, `-O2`), Rust before (`1c782be`) and Rust after in turns, the Rust builds with every function aligned to
64, 2026-12-25 17:07, load 3.0 (5.2 over 5 minutes: indicative):
[2026-12-25-i9-9980HK-encode-2.tsv](../bench/results/2026-12-25-i9-9980HK-encode-2.tsv). Medians of the 7 turns, in
ns per message:

| | Rust before | Rust after | C++ |
|---|---:|---:|---:|
| encode, no SymbolIdOf field | 17.5 | 18.4 | 15.3 |
| read, no SymbolIdOf field | 25.1 | 24.8 | 21.6 |
| encode, 3 fields | 17.5 | 32.1 | 29.8 |
| read, 3 fields | 25.3 | 44.6 | 47.1 |

Before, the fields went as they were: the subscriber saw the publisher's IDs. With 3 fields, the publisher checks for
each one whether its symbol was sent, 4.6 ns a field (C++ 4.8); the subscriber copies the message and looks up each ID,
6.6 ns a field (C++ 8.5). Without fields, the turns of one program spread over 3 to 4 ns, more than before and after
differ. Rust's 2 ns more than C++ to encode without fields, and 3.5 to read, were there before this change.

The first run ([2026-12-25-i9-9980HK-encode.tsv](../bench/results/2026-12-25-i9-9980HK-encode.tsv), load 2.8)
encoded 3 fields in 39.4 ns, against 30.2 for C++. Its code, read in the disassembly: a call of the thread-local getter
of `RandomState` per message (the table of what a stream sent was made there when missing, with its `HashMap`), and
128 bytes of array descriptors cleared and copied per message, for messages without arrays. The table is now made where
the first symbol of a table goes, and a descriptor is read when a field in the elements of its array comes.

With the same IDs (`MODE=same`: the subscriber's tables start empty, and the messages first name the symbols in the
order of their IDs), a message with 3 fields is published as it came: a comparison per field, no copy, no lookup
([SymbolIdOf fields](network.md#symbolidof-fields)). `ROUNDS=200 bench/encode.sh 15` in both modes ran C++ (`0886f25`,
`-O2`), Rust before (`5cd649b`, with the mode of the bench) and Rust after in turns, the Rust builds with functions and
loops aligned to 64, 2026-12-28 15:13, load 2.9 (5.9 over 5 minutes: indicative): [other
IDs](../bench/results/2026-12-28-i9-9980HK-encode-same-ids-final-other.tsv), [same
IDs](../bench/results/2026-12-28-i9-9980HK-encode-same-ids-final-same.tsv). Medians of the 15 turns, in ns per read of a
message with 3 fields:

| | Rust before | Rust after | C++ |
|---|---:|---:|---:|
| other IDs | 48.2 | 48.6 | 45.0 |
| same IDs | 44.3 | 35.1 | 35.5 |

The reads without fields, whose code didn't change, moved by -1.7 ns (other IDs) and +1.8 (same IDs) from before to
after: the spread of the turns. Before it, five designs of the check, and none, ran with before in turns (read of the
message with 3 fields: [designs](../bench/results/2026-12-28-i9-9980HK-encode-same-ids-designs.tsv), loads 2.4 to 4.7):

| Design | Other IDs | Same IDs | Before: other, same |
|---|---:|---:|---:|
| The check in `handle_message`, inline | 48.6 | 33.6 | 40.8, 42.2 |
| The check and the copy out of line (`with_our_ids`) | 43.7 | 35.4 | 40.8, 42.2 |
| Out of line, skipped while no map of the publisher has the same IDs | 41.5 | 37.1 | 41.9, 41.4 |
| The limit of each field kept per name, instead of its map | 42.7 | 33.5 | 42.1, 41.6 |
| The struct's IDs in one list with their limits (kept) | 41.3 | 32.0 | 42.1, 41.6 |
| No check, the message as it came (wrong: what the check costs) | 43.0 | 28.4 | 42.1, 41.6 |

Inline, the check cost the messages with other IDs 8 ns; out of line, 2 to 3; skipped while no map of the publisher has
the same IDs, nothing. The count of each field's map kept per name, instead of the map looked up per field, took 2.3 ns
from the same IDs (39.1 to 36.8 in its run); the struct's IDs in one list, without the loop over the places that checks
the sizes of an older version, 1.5 more. With 3 fields the check costs 3.6 ns over none. Fields in the elements of an
array take the loop over the places, with the count of each field. C++ checks with a flat list of the fields' offsets
too, and also copies with it.

The announcement of [announce.rs](../crates/net/benches/announce.rs) ([Symbols of another
level](#symbols-of-another-level)), before (`1c782be`) and after, aligned builds, in turns, 5 rounds: its first run was
slower after in 5 rounds of 5, 1850 against 1752 µs
([2026-12-25-i9-9980HK-symbol-ids-announce.tsv](../bench/results/2026-12-25-i9-9980HK-symbol-ids-announce.tsv)): the
subscriber computed the part to read for every Symbol frame, also of a known symbol. With a known symbol skipped
first, as before, 2026-12-25 17:07 to 17:27, load 2.4 to 3.0:
[2026-12-25-i9-9980HK-symbol-ids-announce-2.tsv](../bench/results/2026-12-25-i9-9980HK-symbol-ids-announce-2.tsv).
Medians of the rounds: the same within the noise.

| µs an announcement of 10000 known symbols | Before | After | Rounds slower after |
|---|---:|---:|---:|
| Median | 1554 | 1538 | 3 of 5 |
| Fastest | 1424 | 1436 | |

### UDP recovery

With `recovery`, the UdpPublisher copies each message into its table of latest values, as a TcpPublisher with
`conflate` does ([network](network.md#recovery)); without it, its step checks for none once per message and once per
step. The subscribers' decoder now knows where frames come from, and notes the last message lost. The stage `send` of a
UdpPublisher, without and with `recovery` (`udp`, `udp-recovery`, a new case of
[send.rs](../crates/net/benches/send.rs)), and the round trip through a relay over TCP and over UDP: `main`
(`c4ea6fd`) and this branch in turns, the order swapped each round, 8 rounds, 2026-12-24 16:31, load 2.7 to 3.0 at the
start of the rounds, 4.4 at the end:
[2026-12-24-i9-9980HK-udp-recovery.tsv](../bench/results/2026-12-24-i9-9980HK-udp-recovery.tsv). Medians of the
rounds.

| Case | Build | Before | After | Rounds slower after |
|---|---|---:|---:|---:|
| UdpPublisher, stage `send`, ns | default | 3840 | 3966 | 6 of 8 |
| UdpPublisher, stage `send`, ns | aligned to 64 | 3939 | 3778 | 3 of 8 |
| UdpPublisher with `recovery`, stage `send`, ns | default | | 4058 | |
| UdpPublisher with `recovery`, stage `send`, ns | aligned to 64 | | 3862 | |
| relay round trip, TCP, µs | aligned to 64 | 23.4 | 22.9 | 3 of 8 |
| relay round trip, UDP, µs | aligned to 64 | 20.7 | 20.4 | 4 of 8 |

- **Without `recovery`, nothing changed.** The two builds disagree: the default one is 88 ns slower at the median of
  the differences of the rounds (-295 to +28), the aligned one 73 ns faster (-494 to +335). The change adds a branch
  that is never taken per message, and a compare per step: where the code lands moves the stage more than that, as in
  [conflation](#conflation). The stage is mostly the `send()` system call, 3.5 µs on macOS.
- **`recovery` costs the copy of each message**: 28 ns more in the default build, 68 in the aligned one, within the
  spread of a round (-270 to +266). A burst of the TcpPublisher measured the same copy at 11 ns a message
  ([conflation](#conflation)); a burst over UDP loses datagrams, and isn't measured.
- **The round trips are the same**, over TCP and over UDP: the subscribers' decoder costs nothing more.

### UDP Parts

A frame larger than `maxDatagram` goes in Part frames ([network](network.md#udppublisher)). A message that fits a
datagram pays one compare more. The split is a function of its own, `#[cold]`, and `send`, which both call, is now one
too: the step calls it once per datagram, instead of having its code inline, in both builds. The stage `send` of a
UdpPublisher, and the round trip through a relay over TCP and over UDP: `main` before the Parts (`017b1dd`) and the
branch (`70b75e7`) in turns, the order swapped each round, 8 rounds, 2026-12-24 17:59, load 2.4 to 3.0 at the start of
the rounds, 4.3 at the end: [2026-12-24-i9-9980HK-udp-parts.tsv](../bench/results/2026-12-24-i9-9980HK-udp-parts.tsv).
Medians of the rounds.

| Case | Build | Before | After | Rounds slower after |
|---|---|---:|---:|---:|
| UdpPublisher, stage `send`, ns | default | 3718 | 3872 | 6 of 8 |
| UdpPublisher, stage `send`, ns | aligned to 64 | 3858 | 3774 | 4 of 8 |
| relay round trip, TCP, µs | aligned to 64 | 22.8 | 22.7 | 4 of 8 |
| relay round trip, UDP, µs | aligned to 64 | 20.6 | 20.5 | 4 of 8 |

- **Nothing changed for the messages that fit a datagram.** The two builds disagree, as for the
  [recovery](#udp-recovery): the default one is 37 ns slower at the median of the differences of the rounds (-65 to
  +707), the aligned one 3 ns faster (-878 to +598). Both have the same new code, the compare and the call of `send`:
  where the code lands moves the stage more than that. The stage is mostly the `send()` system call, 3.5 µs on macOS.
- **The round trips are the same**: over TCP, which runs none of the changed code, as over UDP.
- **Frames in Parts are not measured**: they are for the larger messages, which a feed seldom sends. Each Part is a
  call of `send()`: a frame of 128 KiB, 96 Parts of 1400 bytes, takes about 0.3 ms.

### UDP heartbeat after a loss

A datagram the system refuses marks the heartbeat due, and the check of the clock, once a millisecond, sends it
([network](network.md#udppublisher)). The machine code of the UdpPublisher gains a store of a byte after a loss, and a
compare and a store in the check; the code that each message runs is the same. The stage `send`: `main` (`95b9166`)
and the branch in turns, the order swapped each round, 8 rounds, 2026-12-24 18:42, load 2.4 to 3.0 at the start of the
rounds: [2026-12-24-i9-9980HK-udp-loss-heartbeat.tsv](../bench/results/2026-12-24-i9-9980HK-udp-loss-heartbeat.tsv).
Medians of the rounds.

| Case | Build | Before | After | Rounds slower after |
|---|---|---:|---:|---:|
| UdpPublisher, stage `send`, ns | default | 3660 | 3619 | 4 of 8 |
| UdpPublisher, stage `send`, ns | aligned to 64 | 3590 | 3678 | 5 of 8 |

**Nothing changed.** At the median of the differences of the rounds, the default build is 16 ns slower (-95 to +164)
and the aligned one 42 ns (-121 to +244): each is slower in half of the rounds, or one more, and the medians of the
rounds disagree in sign.

### UDP over QUIC

The UDP nodes with `quic`: each subscriber connects to its publisher, and the messages go in DATAGRAM frames
([network](network.md#quic)). The round trip through a relay over QUIC (`CASE=quic`): the sender to the relay and the
relay to the receiver, each subscriber connected to the publisher before it. The relay is a Rust engine, or the C++
`engine_sample` (nodenative `4eba73e`, built with `NNATIVE_HTTP3=ON`), in turns; then `CASE=udp` the same way. The
medians of 5 rounds of 20000 round trips each, 2026-12-24 20:35, load 3.3 to 4.1: indicative.
[2026-12-24-i9-9980HK-relay-quic.tsv](../bench/results/2026-12-24-i9-9980HK-relay-quic.tsv).

| Relay | Case | Fastest | Median | 99th percentile |
|---|---|---:|---:|---:|
| Rust | QUIC | 29.4 | 32.6 | 105.2 |
| C++ | QUIC | 28.0 | 33.0 | 98.0 |
| Rust | UDP | 18.6 | 20.5 | 63.2 |
| C++ | UDP | 19.6 | 21.0 | 43.2 |

- **Rust and C++ talk QUIC to each other.** With the C++ relay, a Rust publisher sends to a C++ subscriber, and a C++
  publisher to a Rust subscriber; the round trip is the same as through the Rust relay.
- **QUIC adds about 12 µs to the round trip, in both**: two connections, each packet encrypted and decrypted, and
  the state of each connection (packet numbers, acknowledgements, congestion window) on both sides.
- **The 99th percentile of UDP is lower in C++** in 4 rounds of 5 (35.6 to 62.4 µs, against 45.5 to 74.4); it was
  lower in Rust in the run of 2026-12-22 ([Over UDP](#over-udp)). The load was above 3 in both: not looked into until
  a run at a low load shows it again. Over QUIC it is lower in Rust in 4 rounds of 5.

Plain UDP runs the same code as before: the step of its thread is chosen when the node is made, and its state now
has a variant for QUIC. The stage `send` of a UdpPublisher, and the round trip through a relay over UDP: the branch
before QUIC (`81b9c2e`) and with it, in turns, the order swapped each round, 8 rounds, 2026-12-24 20:15 to 20:35,
load 2.4 to 2.9 at the start of the rounds:
[2026-12-24-i9-9980HK-udp-quic.tsv](../bench/results/2026-12-24-i9-9980HK-udp-quic.tsv). Medians of the rounds.

| Case | Build | Before | After | Rounds slower after |
|---|---|---:|---:|---:|
| UdpPublisher, stage `send`, ns | default | 3672 | 3726 | 4 of 8 |
| UdpPublisher, stage `send`, ns | aligned to 64 | 3675 | 3697 | 3 of 8 |
| relay round trip, UDP, µs | aligned to 64 | 20.1 | 19.8 | 2 of 8 |

**Nothing changed.** At the median of the differences of the rounds, the default build is 13 ns slower (-53 to +182),
the aligned one 27 ns faster (-201 to +884), and the round trip 0.25 µs faster. Round 5 of the aligned build after
had a stall of the machine (the 99th percentile of its stage at 11 ms, a round trip at 55 µs): the medians of the
rounds leave it out.

### QUIC recovery

With `recovery: true`, the QUIC publisher keeps the latest values, and sends them on a stream of the connection of a
subscriber that asks ([network](network.md#quic)). Each message the step takes is kept when `recovery` is on: a test
of an `Option` when it is off. Each subscriber's turn in the step reads two lengths more: its requests and its
recoveries. The stage `send` of plain UDP, and the round trips through a relay over QUIC and over UDP: the branch
before (`e418eab`) and with it, in turns, the order swapped each round, 8 rounds, 2026-12-24 21:06 to 21:18, load 2.3
to 2.9 at the start of the rounds:
[2026-12-24-i9-9980HK-quic-recovery.tsv](../bench/results/2026-12-24-i9-9980HK-quic-recovery.tsv). Medians of the
rounds.

| Case | Build | Before | After | Rounds slower after |
|---|---|---:|---:|---:|
| UdpPublisher, stage `send`, ns | default | 3601 | 3620 | 3 of 8 |
| UdpPublisher, stage `send`, ns | aligned to 64 | 3600 | 3600 | 4 of 8 |
| relay round trip, QUIC, µs | aligned to 64 | 31.05 | 31.35 | 5 of 8 |
| relay round trip, UDP, µs | aligned to 64 | 19.15 | 19.25 | 4 of 8 |

**Nothing changed that the benches can see.** At the median of the differences of the rounds, the stage is 6 ns faster
in the default build (-179 to +463) and 18 ns slower aligned (-404 to +190). The round trip over QUIC is 0.4 µs slower
(-3.2 to +2.1), over UDP 0.05 µs (-2.1 to +1.1). The code added to each message is nanoseconds, against round trips
that move by 3 µs from one round to the next.

### TCP nodes that watch their sockets

Since 2026-12-27 the TcpPublisher and the TcpSubscriber watch their sockets ([network](network.md#threads)): a thread
that sleeps wakes when one is ready, not at its next `interval`. The relay bench got the case `sleep`: as `plain`, but
every thread sleeps when it has nothing to do (`wait: sleep, interval: 1ms`, the C++ relay `io: libuv`), and the
sender waits 3 ms after a message came back; 100 round trips of warmup, then 1000. Before (`dd1eeee`) and after,
aligned builds (`-align-all-functions=6`), in turns, the order swapped each round, 7 rounds, 2026-12-27 18:38 to 18:53,
load 2.9 to 3.8 at the start of the rounds: indicative. C++ is nodenative `da435d7`. Medians of the rounds:
[2026-12-27-i9-9980HK-net-watch-ab-2.tsv](../bench/results/2026-12-27-i9-9980HK-net-watch-ab-2.tsv).

| Case | Before | After | Rounds slower after |
|---|---:|---:|---:|
| relay `sleep`, the Rust relay, µs p50 / p99 | 2048 / 2670 | 189 / 250 | 0 of 7 |
| relay `sleep`, the C++ relay, µs p50 / p99 | 851 / 1439 | 190 / 270 | 0 of 7 |
| relay `plain`, every thread spins, µs p50 | 21.1 | 21.0 | 3 of 7 |
| relay `tls`, every thread spins, µs p50 | 25.0 | 25.1 | 4 of 7 |
| send `tcp`, ns p50 | 3320 | 3378 | 3 of 7 |
| send `tcp-burst`, ns a message | 42.7 | 41.8 | 3 of 7 |

- **Through threads that sleep, a round trip takes 189 µs instead of 2 ms, as through the C++ relay.** Before, the data
  of a socket waited for the next interval of its thread, up to 1 ms at each of the two hops. Most of the 189 µs is the
  four threads that the message wakes after 3 ms without work: about 37 µs each through a ring
  ([a thread that sleeps](#a-thread-that-sleeps)), and 57 µs each through a socket
  ([a thread that watches its sockets](#a-thread-that-watches-its-sockets)), 188 µs in all. With the C++ relay, the
  round trip went from 851 to 190 µs: it waited for its sockets already, the Rust sender and receiver didn't.
- **A thread that spins or yields keeps its sockets out of its poller, as C++ with `io: busy`.** The first version put
  them in every thread's poller, and the round trips through threads that spin took 0.4 µs more (7 of 9 rounds), 0.5 µs
  with TLS (9 of 9). A probe that called `watch()` only on busy steps was no better
  ([results](../bench/results/2026-12-27-i9-9980HK-net-watch-idle-probe.tsv)); one that put no socket in the poller
  was as fast as before ([results](../bench/results/2026-12-27-i9-9980HK-net-watch-registered-probe.tsv)). The system
  marks a socket of a kqueue each time data comes, even when nobody waits there.
- **`tcp-burst` moves by 8 ns from one run to the next.** The first run found it slower in 5 of 5 rounds, 46.0 against
  41.4 ns ([results](../bench/results/2026-12-27-i9-9980HK-net-watch-ab.tsv)), with no interest changed in it (a
  probe counted none); the next runs found it slower in 3 of 6, then 3 of 7.

### UDP and QUIC nodes that watch their sockets

Since 2026-12-27 the UDP nodes watch their sockets too: with or without QUIC, and the connections of `recovery`
([network](network.md#threads)). The relay bench got the cases `sleep-udp` and `sleep-quic`, as `sleep` over UDP and
QUIC. Before (`6c17358`, the TCP nodes watch theirs) and after, aligned builds, in turns, the order swapped each round,
7 rounds, 2026-12-27 19:14 to 19:39, load 2.8 to 5.2 at the start of the rounds: indicative. C++ is nodenative
`da435d7`. Medians of the rounds:
[2026-12-27-i9-9980HK-udp-watch-ab.tsv](../bench/results/2026-12-27-i9-9980HK-udp-watch-ab.tsv).

| Case | Before | After | Rounds slower after |
|---|---:|---:|---:|
| relay `sleep-udp`, the Rust relay, µs p50 / p99 | 2044 / 2679 | 186 / 248 | 0 of 7 |
| relay `sleep-udp`, the C++ relay, µs p50 / p99 | 999 / 1447 | 198 / 271 | 0 of 7 |
| relay `sleep-quic`, the Rust relay, µs p50 / p99 | 1772 / 2648 | 246 / 349 | 0 of 7 |
| relay `sleep-quic`, the C++ relay, µs p50 / p99 | 1021 / 1536 | 213 / 328 | 0 of 7 |
| relay `udp`, every thread spins, µs p50 | 17.7 | 17.9 | 3 of 7 |
| relay `quic`, every thread spins, µs p50 | 29.3 | 29.7 | 5 of 7 |
| send `udp`, ns p50 | 3536 | 3592 | 7 of 7 |

- **Through threads that sleep, a round trip over UDP takes 186 µs instead of 2 ms, over QUIC 246 µs instead of 1.8
  ms**: as through the C++ relay, 198 and 213 µs. QUIC adds 60 µs to UDP in Rust, 15 in C++: why is not known yet.
- **The stage `send` of UDP is as before, within the noise.** The first run found it 75 ns slower in 7 of 7 rounds.
  Again with a probe that leaves out the only new code on that path, a test of the listener in the idle steps
  ([results](../bench/results/2026-12-27-i9-9980HK-udp-watch-send-probe.tsv), 9 rounds, load 2.3 to 3.3): 40 ns slower
  at p50 in 6 of 9, the mean 12 ns faster in 5 of 9, the probe 20 ns slower in 5 of 9. The p50 of one build moves by
  250 ns from one round to the next. With threads that spin, the nodes put no socket in a poller.

### Timers of the nodes

Since 2026-12-27 the network nodes say when their next timer is due (`ctx.poll_due`, [nodes](nodes.md#pollers)): a
thread that sleeps wakes then, not every `interval` ([network](network.md#threads)). The bench
[idle.rs](../crates/net/benches/idle.rs) connects a publisher and a subscriber, each on a thread that sleeps with the
default interval of 50 µs, sends nothing for 2 s, and counts the wakes of both threads and the CPU time of the process;
the heartbeats go every second, as by default. Its case `none` starts no engine. Before (`6b415fd`, the UDP and QUIC
nodes watch their sockets) and after, aligned builds, in turns, the order swapped each round, 5 rounds, 2026-12-27 20:43
to 21:18, load 2.5 to 11 at the start of the programs, and 65 once: indicative. C++ is nodenative `da435d7`. Medians of
the rounds: [2026-12-27-i9-9980HK-node-timers-ab.tsv](../bench/results/2026-12-27-i9-9980HK-node-timers-ab.tsv).

| Idle nodes, in a second | Wakes of the publisher's thread | Of the subscriber's | CPU of the process |
|---|---:|---:|---:|
| TCP, before | 14785 | 14541 | 124 ms |
| TCP, after | 1 | 1 | 2.0 ms |
| UDP, before | 14783 | 14350 | 137 ms |
| UDP, after | 1 | 1 | 2.0 ms |
| QUIC, before | 15415 | 14332 | 138 ms |
| QUIC, after | 2 | 2 | 3.2 ms |
| `none`, no engine | | | 0.0 ms |

| Relay, µs p50 / p99 | Before | After | Rounds slower after, p50 |
|---|---:|---:|---:|
| `sleep`, the Rust relay | 170 / 699 | 150 / 262 | 2 of 5 |
| `sleep`, the C++ relay | 150 / 260 | 143 / 262 | 1 of 5 |
| `sleep-udp`, the Rust relay | 154 / 254 | 142 / 251 | 3 of 5 |
| `sleep-udp`, the C++ relay | 148 / 267 | 143 / 253 | 2 of 5 |
| `sleep-quic`, the Rust relay | 194 / 335 | 196 / 334 | 2 of 5 |
| `sleep-quic`, the C++ relay | 181 / 330 | 191 / 332 | 3 of 5 |
| `plain`, every thread spins, p50; again | 21.6; 23.4 | 22.9; 23.9 | 3 of 5; 4 of 7 |
| `udp`, every thread spins, p50; again | 19.4; 20.3 | 19.8; 20.4 | 4 of 5; 4 of 7 |
| `quic`, every thread spins, p50; again | 31.8; 32.5 | 32.5; 32.8 | 4 of 5; 3 of 7 |

- **An idle node wakes its thread once a second instead of 15000 times, and the process takes 2 to 3 ms of CPU a second
  instead of 120 to 140.** Before, a thread whose nodes poll woke every `interval`: 50 µs, and about 68 µs with the time
  to fall asleep and wake. After, the publisher's thread wakes to send the heartbeat, and the subscriber's when it
  comes. After a wake a thread looks for work for a millisecond before it sleeps again ([threads](threads.md#waiting)):
  most of the CPU time. Over QUIC each thread wakes twice, most likely for the acknowledgement of the heartbeat, which
  QUIC delays to acknowledge more packets at once.
- **Through threads that sleep, a round trip takes as long as before.** The relay sends a message 3 ms after the last
  one came back: before, the threads woke every millisecond meanwhile, now they sleep until the message comes, which
  wakes them as before. Some rounds had a p99 of 6 to 7 ms, or a p50 of 3 to 6 ms, in both builds and with the C++
  relay too: the medians of the rounds leave them out.
- **With the default interval, 50 µs, the same round trip takes twice as long as before.** The relay polls every
  millisecond, as C++; at 50 µs, the threads of before found the message within 68 µs, without a wake, and kept the
  cores of the laptop out of their deep sleep. A diagnostic, relay.rs with `wait: sleep` and the default interval,
  Rust only, before (`93d6ba3`) and after, aligned, in turns, 5 rounds, 2026-12-27 22:32 to 22:42, load 2.8 to 7.0,
  another program used two cores meanwhile: indicative
  ([results](../bench/results/2026-12-27-i9-9980HK-node-timers-relay-default-interval.tsv)). At p50, over TCP 61 µs
  before, 133 after; over UDP 69 and 127; over QUIC 103 and 159; after slower in 5 of 5 rounds each. Polling every
  50 µs costs 5% of a core for each thread whose nodes poll; a thread that must answer fast after a pause spins or
  yields.
- **Through threads that spin, no code changed, and the difference is noise.** A thread that spins never sleeps, so it
  never asks its nodes for their timers. The first run found the after build 0.4 to 1.3 µs slower at p50, in 3 or 4 of
  5 rounds, and in 4 of the 5 it ran at the higher load. A second run of these cases alone, 7 rounds, 2026-12-27 21:21
  to 21:23, load 2.5 to 6.2 ([results](../bench/results/2026-12-27-i9-9980HK-node-timers-spin.tsv)): 0.1 to 0.5 µs,
  in 3 or 4 of 7 rounds, while the p50 of one build moves by 1.3 to 2.6 µs between rounds.

## URI templates

The time of matching a template on a path, in ns, as the HttpServer does for its plugins and routes:
[uri_template.rs](../crates/http/benches/uri_template.rs) and [uri_template.cpp](../bench/cpp/uri_template.cpp). With
values, one `UriValue` serves all the calls, as a server keeps one per request. The design:
[HTTP](http.md#uri-templates). 2026-12-22, 5 rounds, load 2.4 to 2.3,
C++ `a94d868`: [2026-12-22-i9-9980HK-uri-template-children.tsv](../bench/results/2026-12-22-i9-9980HK-uri-template-children.tsv).

| Case | C++ | C++ LTO | Rust | Rust LTO |
|---|---:|---:|---:|---:|
| literal, segments: `/api/orders` on `/api/orders/42` | 10.3 | 10.1 | 11.4 | 9.3 |
| simple, match: `/users/{id}/roles` | 46.5 | 29.9 | 29.9 | 32.2 |
| simple, extract | 70.6 | 57.3 | 68.3 | 65.0 |
| simple, extract, backtracking: `/{a}-{b}` on `/x-y-z` | 111.6 | 94.7 | 116.1 | 93.3 |
| regex, match: `/flights/{leg:Leg}` | 160.3 | 169.8 | 51.4 | 43.0 |
| regex, extract, with the values of `Leg` | 519.6 | 463.4 | 319.6 | 271.9 |
| 20 routes on a path | 201.4 | 188.3 | 183.6 | 160.8 |

The literal and simple templates use the same matchers in both, a comparison and a one-pass matcher, and cost the
same within the noise. The templates with a
format are regular expressions: C++ runs RE2, Rust the `regex` crate, both with a DFA, and Rust matches in a third of
the time. Extracting their values allocates in both: the captures, and in C++ a copy of the path too.

Two steps before these numbers, each found by this bench:

| Case | regex-lite | `regex`, children cleared | `regex`, children kept |
|---|---:|---:|---:|
| simple, extract | 121.8 | 69.0 | 68.3 |
| regex, match | 849.5 | 49.4 | 51.4 |
| regex, extract | 1516.6 | 609.1 | 319.6 |

Rust LTO left out; it moved the same. regex-lite has no DFA: 850 ns a match, against 164 for RE2. Each extract also
allocated the name of every value, then cleared the children of a value and allocated them again. The first column is a
smoke run of 1 round on a loaded machine ([2026-12-22-i9-9980HK-uri-template-smoke.tsv](../bench/results/2026-12-22-i9-9980HK-uri-template-smoke.tsv),
load 3.9 to 7.8), the second 5 rounds at load 2.8 to 2.1 ([2026-12-22-i9-9980HK-uri-template.tsv](../bench/results/2026-12-22-i9-9980HK-uri-template.tsv)):
indicative for the first.

## HTTP round trip

The round trip of a GET to an HttpServer with a StaticFile, in µs: a hyper client on a tokio runtime of one thread
sends it and reads the whole response, one request at a time on one connection, which stays open. The server is a
Rust engine, or the C++ sample engine (`out/cmake/engine_sample`) with the same config, in turns:
[round_trip.rs](../crates/http/benches/round_trip.rs). Both servers have one thread, which sleeps until a request comes.
The design: [HTTP](http.md).

| Case | Rust fastest | Rust median | Rust p99 | C++ fastest | C++ median | C++ p99 |
|---|---:|---:|---:|---:|---:|---:|
| `h1`: HTTP/1.1, a file of 1 KiB | 46.1 | 50.3 | 153.7 | 43.6 | 46.8 | 145.0 |
| `h1-100k`: a file of 100 KiB | 64.9 | 68.5 | 188.0 | 62.4 | 72.8 | 201.9 |
| `h1-304`: `If-None-Match` with its tag | 44.2 | 48.2 | 148.6 | 42.3 | 48.5 | 126.9 |
| `h2c`: HTTP/2 with prior knowledge | 59.4 | 66.1 | 193.1 | 56.1 | 66.3 | 179.8 |
| `https-h2`: HTTP/2 over TLS | 65.9 | 70.3 | 209.8 | 67.2 | 77.6 | 215.1 |

The medians of 5 rounds of 20000 requests each, 2026-12-22 12:28, nodenative at `c643d0c`, load 2.3 (5 over the 5
minutes before): indicative. Raw results: [2026-12-22-i9-9980HK-round-trip.tsv](../bench/results/2026-12-22-i9-9980HK-round-trip.tsv).

**The servers answer in about the same time.** The loopback, the wakeups of two sleeping threads and the client take
most of the 50 µs. Rust is faster with 100 KiB, because hyper sends the head and the shared bytes of the file in one
`writev`, without a copy, and over TLS. It is 2 to 3 µs slower with a small file, in the fastest round trip of every
case, and in the median of `h1` in every round (49.6 to 51.2, against 46.6 to 47.3).

Two settings that didn't help ([2026-12-22-i9-9980HK-round-trip-writev.tsv](../bench/results/2026-12-22-i9-9980HK-round-trip-writev.tsv),
[2026-12-22-i9-9980HK-http-cpu-variants.txt](../bench/results/2026-12-22-i9-9980HK-http-cpu-variants.txt)):

- `writev(false)`, so that hyper copies the body after the head and calls `write`: `h1` 50.9 against 50.3, and
  `h1-100k` 72.2 against 69.2, for the copy.
- Without the timers of a request (`responseTimeout`, and the `idleTimeout` of a head), or with a tokio runtime of the
  current thread: 1 µs of CPU less at most.

### HTTP/3

The same round trip over HTTP/3 (`CASE=h3`): the client is quinn's and h3's, on the same runtime of one thread, and
the servers listen for `h3` on the port number of their `https` listener. The Rust server is quinn and h3, the C++ one
ngtcp2 and nghttp3. In µs, the medians of 5 rounds of 20000 requests, 2026-12-22 19:56, nodenative at `549a741` (its
`engine_sample` built at 17:18), load 6.4 then 5.0: indicative. Raw results:
[2026-12-22-i9-9980HK-round-trip-h3-smoke.tsv](../bench/results/2026-12-22-i9-9980HK-round-trip-h3-smoke.tsv).

| Case | Rust fastest | Rust median | Rust p99 | C++ fastest | C++ median | C++ p99 |
|---|---:|---:|---:|---:|---:|---:|
| `h3`: HTTP/3, a file of 1 KiB | 89.0 | 103.5 | 261.1 | 92.6 | 112.9 | 274.0 |

**The Rust server answers a little faster**: its median is lower in every round (96.7 to 105.8, against 104.9 to
114.9). The machine was loaded, so these numbers don't compare with those of the table above, taken at 2.3: the run
below puts HTTP/3 next to HTTP/2.

### Every version at a low load

Every case in one run, 2026-12-22 21:31, load 2.5 then 2.3. The Rust server is at `a613791`, with MsgSubscriber,
which this bench doesn't use. The C++ server is an `engine_sample` built at 20:36, between the nodenative commits
`4b0023d` and `ad05d32`, copied before the run so that a build of the other session couldn't change it. In µs, the
medians of 5 rounds of 20000 requests: [2026-12-22-i9-9980HK-round-trip-h3.tsv](../bench/results/2026-12-22-i9-9980HK-round-trip-h3.tsv).

| Case | Rust fastest | Rust median | Rust p99 | C++ fastest | C++ median | C++ p99 |
|---|---:|---:|---:|---:|---:|---:|
| `h1`: HTTP/1.1, a file of 1 KiB | 46.0 | 52.6 | 156.4 | 44.0 | 48.1 | 144.1 |
| `h1-100k`: a file of 100 KiB | 59.9 | 68.2 | 188.2 | 69.6 | 73.2 | 202.2 |
| `h1-304`: `If-None-Match` with its tag | 43.5 | 46.1 | 142.7 | 42.4 | 49.0 | 126.4 |
| `h2c`: HTTP/2 with prior knowledge | 60.1 | 67.1 | 192.1 | 57.0 | 67.9 | 193.6 |
| `https-h2`: HTTP/2 over TLS | 66.9 | 70.9 | 212.5 | 67.5 | 75.1 | 210.8 |
| `h3`: HTTP/3 | 87.0 | 99.2 | 268.8 | 89.0 | 101.9 | 276.8 |

**HTTP/3 takes about 30 µs more than HTTP/2 over TLS, in both servers**: 99.2 against 70.9 in Rust, 101.9 against
75.1 in C++. Over HTTP/3 the two servers are close: Rust's median is lower in 4 of 5 rounds (96.0 to 99.9, against
96.9 to 108.6).

The other cases agree with the run of 12:28 above. Rust is slower with a small file over HTTP/1.1: `h1` 52.6
against 48.1, every round between 51.8 and 54.0, against 47.6 to 52.8. Rust is faster with 100 KiB (68.2 against
73.2) and over TLS (70.9 against 75.1). Here `h1-304` is faster in Rust too, 46.1 against 49.0, where the earlier run
had them equal: 48.2 against 48.5.

### The CPU of a request

[http_cpu.sh](../bench/http_cpu.sh) measures the CPU time of the server process, from `ps`, over 100000 GETs of the
small file by a Python client ([http_client.py](../bench/http_client.py)), and the allocations of the Rust server.
"hyper only" is the Rust server whose hyper service answers a fixed response of 1 KiB, without the layer of nodenative:
the body, the `Request`, the mounts, the routes, the timers and StaticFile. In µs a request, the medians of 3 turns,
2026-12-22 12:54, load 2.5 to 1.9: [2026-12-22-i9-9980HK-http-cpu-hyper.tsv](../bench/results/2026-12-22-i9-9980HK-http-cpu-hyper.tsv).

| Server | User | System | Allocations | Python round trip |
|---|---:|---:|---:|---:|
| Rust, hyper only | 8.0 | 10.7 | 6 | 31.2 |
| Rust | 10.0 | 11.4 | 10 | 34.4 |
| C++ | 9.9 | 9.6 | | 35.8 |

**hyper and tokio cost less than the C++ server; the layer of nodenative costs 2.7 µs.** Its user time is 2.0 µs, for
4 allocations and code spread over the layer: no single function stands out in a profile. That layer is what to make
lighter. A run of its own, before: [2026-12-22-i9-9980HK-http-cpu.tsv](../bench/results/2026-12-22-i9-9980HK-http-cpu.tsv).

### A lighter request

A timer around `respond` inside the server found where the 2.7 µs go, and measured each step against the one before,
in turns ([2026-12-22-i9-9980HK-http-respond-lighter.txt](../bench/results/2026-12-22-i9-9980HK-http-respond-lighter.txt)):

| Step | `respond`, ns |
|---|---:|
| Before | 2820 |
| No allocation for a body of bytes (`Body`), for the matches of the routes (on the stack), for the values of a template without parameters, nor for a second body in StaticFile: 6 allocations a request instead of 10, hyper's 5 and the box of the future of the route | −330 |
| The timer of `responseTimeout` only for a route that doesn't answer at once | −280 |
| StaticFile: the headers of each file and coding made at start, its files found with foldhash instead of SipHash | −250 |
| A body that ended (a GET) isn't collected | −80 |
| After | 2110 |

The rest is spread over the layer: the mount, the box of the future of the route, the moves of the `Request` (344
bytes), and the caches, cold after each wait for the next request.

The same benches as above, before and after, in turns, each with the C++ server; 2 turns of 5 rounds, 2026-12-22 13:45,
load 2.9, then 1.4 to 2.6: [2026-12-22-i9-9980HK-round-trip-lighter.tsv](../bench/results/2026-12-22-i9-9980HK-round-trip-lighter.tsv).
Medians in µs; C++ in the turns of each.

| Case | Rust before | Rust after | C++ | Rust after, fastest | C++, fastest |
|---|---:|---:|---:|---:|---:|
| `h1` | 50.2 | 50.0 | 49.2, 48.3 | 45.5 | 44.4 |
| `h1-100k` | 68.6 | 67.4 | 73.7, 73.0 | 62.0 | 62.9 |
| `h1-304` | 48.8 | 46.5 | 48.4, 48.5 | 42.4 | 41.9 |
| `h2c` | 65.1 | 64.7 | 65.1, 65.2 | 58.7 | 56.1 |
| `https-h2` | 71.7 | 68.2 | 77.8, 72.7 | 65.1 | 66.7 |

| Server | User | System | Allocations |
|---|---:|---:|---:|
| Rust before | 10.1 | 11.3 | 10 |
| Rust after | 9.3 | 10.9 | 6 |
| C++ | 9.9 | 9.5 | |

`http_cpu.sh`, medians of 3 turns: [2026-12-22-i9-9980HK-http-cpu-lighter-final.tsv](../bench/results/2026-12-22-i9-9980HK-http-cpu-lighter-final.tsv).

**Rust now uses less user time than C++, and answers a 304 faster; the medians of a small file are within 1 µs.** What
is left is system time: 1.4 µs more a request, in how tokio and hyper use the sockets and kqueue. The fastest
round trip of a small file is still about 1 µs behind, 2.5 in `h2c`. The first try, only the allocations, measured
with `ps`, showed nothing: its steps are below what `ps` can see ([2026-12-22-i9-9980HK-http-cpu-lighter.tsv](../bench/results/2026-12-22-i9-9980HK-http-cpu-lighter.tsv)).

### A POST through a thread that sleeps

Since 2026-12-27 the HTTP plugins that work on the node's thread, MsgPublisher and MsgSubscriber, say when they have
work ([http](http.md#writing-a-plugin)): a request or the ring wakes the thread, which no longer wakes every
`interval` to look. So do the MsgPrinter and the LatencyMonitor ([nodes](nodes.md#pollers)). The bench `idle` got the
case `http`: an HttpServer with a MsgPublisher, and one with a MsgSubscriber of its messages, each on a thread that
sleeps with the default interval of 50 µs, idle for 2 s. `round_trip` got the case `post`: a POST of a message to a
MsgPublisher whose node is on a thread that sleeps (`threads: [{ name: web }]`, the defaults; libuv in C++), 3 ms after
the last answer, 100 requests of warmup, then 1000. Before (`3ab9fef`, the timers of the nodes) and after, aligned
builds, in turns, the order swapped each round, 5 rounds, 2026-12-27 21:57 to 22:10, load 1.5 to 3.4 at the start of
the programs. C++ is nodenative `da435d7`. Medians of the rounds:
[2026-12-27-i9-9980HK-node-wakes-ab.tsv](../bench/results/2026-12-27-i9-9980HK-node-wakes-ab.tsv).

| Idle HTTP plugins, in a second | Wakes of the MsgPublisher's thread | Of the MsgSubscriber's | CPU of the process |
|---|---:|---:|---:|
| Before | 14858 | 14859 | 96 ms |
| After | 0 | 0 | 0.0 ms |

| Round trip, µs | Before: fastest / p50 / p99 | After | Rounds slower after, p50 |
|---|---:|---:|---:|
| `post`, the Rust server | 101 / 200 / 420 | 111 / 292 / 574 | 5 of 5 |
| `post`, the C++ server | 81 / 180 / 427 | 80 / 183 / 426 | 3 of 5 |
| `h1`, a GET of a file, the Rust server | 46.8 / 50.8 / 160 | 46.6 / 52.2 / 157 | 2 of 5 |

| `post`, the Rust server, µs p50 / p99 | Alone | Next to a process that wakes every 50 µs |
|---|---:|---:|
| Before | 199 / 415 | 149 / 372 |
| After | 459 / 577 | 163 / 358 |

- **Idle, the threads of the HTTP plugins sleep: 0 wakes instead of 15000 a second each, and no CPU instead of 96 ms a
  second.**
- **A POST after 3 ms without one takes 90 µs more at p50, because the machine sleeps deeper.** Before, the node's
  thread woke every 68 µs to look for requests, which kept the cores of the laptop out of their deep sleep: every
  thread that a request wakes, the client's, the server's, the node's, woke sooner. A diagnostic, both builds alone and
  next to a Python process that sleeps 50 µs in a loop, in turns, 3 rounds, 22:11 to 22:16, load 1.4 to 2.3
  ([results](../bench/results/2026-12-27-i9-9980HK-node-wakes-keepalive.tsv)): next to it, after takes 163 µs, and
  before 149: the wake costs 14 µs more than the look every 68 µs did; alone, after takes 326 to 459 µs, before 196
  to 200. A machine with other work doesn't sleep that deep; on an idle one, a thread that must answer
  fast after a pause has `wait: yield` or `spin` ([threads](threads.md#waiting)), and uses a core.
- **The C++ server takes 180 µs, in the same rounds.** Its loop thread publishes the request itself; the Rust server's
  threads are tokio's, and hand the request to the node's thread, then take the answer back: two more wakes.
- **A GET doesn't change**: a StaticFile has no poller.

## kdb IPC

The IPC of q without a socket, in ns per row: a batch of trades written as `.u.upd[`trade; (time; sym; price; size)]`
(write), the message checked by `read_message()` (check), then every value of its columns read (read, the check
included), for batches of 1, 16, 256 and 4096 rows; then q's compression of the batch of 4096 rows, and its expansion:
[kdb_ipc.rs](../crates/kdb/benches/kdb_ipc.rs) and [kdb_ipc.cpp](../bench/cpp/kdb_ipc.cpp), the cases of
`samples/kdb_ipc_benchmark.cpp` of nodenative. The design: [kdb+](kdb.md#the-ipc-of-q). 2026-12-29, 5 rounds, load 2.5
to 2.9 (3.6 over the 5 minutes before), C++ `251ba14`:
[2026-12-29-i9-9980HK-kdb-ipc-2.tsv](../bench/results/2026-12-29-i9-9980HK-kdb-ipc-2.tsv).

| Case | C++ | C++ LTO | Rust | Rust LTO |
|---|---:|---:|---:|---:|
| write 1 | 35.10 | 37.94 | 30.75 | 24.17 |
| check 1 | 62.38 | 79.88 | 75.96 | 75.54 |
| read 1 | 159.21 | 145.48 | 163.68 | 148.96 |
| write 16 | 7.32 | 7.94 | 7.26 | 5.79 |
| check 16 | 5.28 | 5.35 | 5.29 | 5.03 |
| read 16 | 17.67 | 13.93 | 14.66 | 13.14 |
| write 256 | 5.25 | 6.26 | 5.61 | 5.06 |
| check 256 | 1.49 | 1.58 | 1.12 | 0.90 |
| read 256 | 9.00 | 8.49 | 6.68 | 6.00 |
| write 4096 | 6.36 | 6.57 | 7.55 | 6.42 |
| check 4096 | 1.26 | 1.23 | 0.97 | 0.63 |
| read 4096 | 8.42 | 7.94 | 7.88 | 6.38 |
| compress 4096 | 56.03 | 41.58 | 58.45 | 56.22 |
| uncompress 4096 | 51.94 | 54.71 | 58.58 | 55.09 |

Rust writes in less time up to 256 rows, and the same at 4096, where copying the columns costs most. It checks and reads
in less from 16 rows on: checking 4096 rows takes half the time, the end of the symbol vector found with a multiply
(below). A message of one row is read in the same time; checked, it takes 6 to 13 ns more than C++, of 8 objects (C++
LTO took 65 to 68 ns in the 4 runs before this one at a load under 3, 80 here). The reader makes the same tests as C++,
and the check of the attribute, and reaches the code of each type through a jump table as C++ does; what is left of the
difference wasn't found.

`compress()` takes as long as C++ with `-O2`, the default build of nodenative; with `-O3 -flto` C++ takes 25% less. The
two loops make the same tests: Rust's moves 5 registers to the stack and back around the count of each match, and checks
the bounds of each byte it writes, where C++'s keeps them in registers. q compresses a message only for another host,
and the KdbPublisher only with `compress: true`. `uncompress()` is within 5% of C++.

### The steps of the reader

The first comparison found Rust slower on small messages, and each step was measured before and after, in turns, the
same programs ([bench](../bench/README.md#every-run) lists the files). In ns per row, Rust with the profile of the
workspace (LTO), and as `cargo build --release` builds it (default):

| Step | Build | write 1 | check 1 | read 1 | check 4096 | read 4096 | Kept |
|---|---|---:|---:|---:|---:|---:|---|
| `#[inline]` on small functions | default | 55.1 → 31.0 | 82.9 → 84.0 | 188.7 → 175.0 | 1.25 → 1.17 | 8.62 → 7.01 | yes |
| | LTO | 24.2 → 23.1 | 77.4 → 83.0 | 166.8 → 157.6 | 1.11 → 1.11 | 6.95 → 6.98 | |
| `read_header()` always inlined | LTO | 23.4 → 23.9 | 78.8 → 80.9 | 152.4 → 171.9 | 1.09 → 1.05 | 6.99 → 6.77 | no |
| Vectors tested first in `read()` | LTO | 22.9 → 22.8 | 78.1 → 74.0 | 155.4 → 142.3 | 1.09 → 1.24 | 6.83 → 7.08 | no |
| One `match` of the type codes | LTO | 23.5 → 23.1 | 78.1 → 71.6 | 156.1 → 142.2 | 1.11 → 1.22 | 6.97 → 7.07 | yes |
| | LTO, a64 | 23.3 → 23.3 | 80.0 → 72.8 | 159.1 → 144.6 | 1.06 → 1.24 | 6.92 → 7.08 | |
| The zeros of `after_texts()` summed by a multiply, not inlined | LTO | 26.1 → 28.2 | 87.2 → 91.0 | 176.8 → 164.9 | 1.19 → 0.68 | 7.82 → 6.53 | yes |
| | LTO, a64 | 27.8 → 27.0 | 92.0 → 86.7 | 175.9 → 167.9 | 1.16 → 0.90 | 7.78 → 7.37 | |

The last step ran at a load of 2.1 to 3.5: indicative, though its programs ran in turns.

- The packed `Object`, before these numbers, in the
  [smoke runs](../bench/results/2026-12-29-i9-9980HK-kdb-ipc-smoke.txt): its fields of 1 and 4 bytes, written one by
  one by the reader and copied as words of 8 bytes, stalled the loads of the copy, about 12 cycles each (a store is not
  forwarded to a larger load). Two words of 8 bytes: a message of one atom went from 27 to 20 ns. `read_header()`
  writes such a `Header` too, which `read_message()` reads as one word, and LLVM didn't inline it; always inlined, it
  gained nothing: those loads feed only the checks of the header, whose branches the CPU predicts, not the path that
  waits.
- `#[inline]` on the small public functions (`count()`, `items()`, `Writer::begin()`...): without, a crate that uses
  them calls each, without LTO. Writing one row took 55 ns, 31 with them. LTO inlined them already: its 77 → 83 for a
  check of one row is noise, 78.8 in the next run of the same build.
- One `match` of every type code in `Reader::read()`, a jump table as C++'s `switch`: the vectors were its last case,
  after 5 tests of other codes. A message of one row is read in 9% less, also with every function aligned to 64 bytes
  (`a64`), where the place of the code can't make the difference. Testing the vectors first, and then the match, each
  gained about as much, and each slowed the check of 4096 rows by 15%: `after_texts()`, which finds the end of the
  symbol vector, was inlined into `read()`, its loop with 6 constants among the registers of a large function.
- `after_texts()` not inlined, and its count of the zeros in 8 bytes: each byte of their mask is `0x80` or 0, so
  `(mask >> 7) * 0x0101_0101_0101_0101 >> 56` sums them in 3 instructions, where `count_ones()` takes 12 without the
  `popcnt` instruction, which the default target of x86-64 doesn't have. C++ calls `std::popcount`, the same 12.
  Checking 4096 rows: 0.63 ns a row in the table above, against 1.23 for C++.

### Columns of strings

A column of texts comes as a list of char vectors. `check strings 4096` checks a list of 4096 strings of 10 to 14
chars, in ns a string. Before, `read()` was called for each string, as C++ did before `e388fb6` (branch
kdb-subscriber). Now both test a char vector in the loop of the list. In turns, 11 rounds, load 2.4 to 3.0, every
Rust function aligned to 64 bytes, C++ before at `251ba14` and after at `e388fb6`:
[2026-12-29-i9-9980HK-kdb-ipc-strings.tsv](../bench/results/2026-12-29-i9-9980HK-kdb-ipc-strings.tsv).

| Build | Before | After |
|---|---:|---:|
| C++ | 7.17 | 1.82 |
| C++ LTO | 7.10 | 1.70 |
| Rust | 7.98 | 1.71 |
| Rust LTO | 7.79 | 1.74 |
| Rust LTO, the strings walked by an index | | 2.19 |

- The first port kept the place of the next string as an index into the message: 2.56 ns against 1.86 for C++ in
  [its run](../bench/results/2026-12-29-i9-9980HK-kdb-ipc-strings-index.tsv) (load 4.2 to 4.9), 2.19 above. Each
  string waits for the size of the last. A load at base + index takes a cycle more than one through a pointer, and
  rustc joined the two adds into a `lea` of 3 operands, which takes 3 cycles on this CPU; clang, which tunes for
  `generic`, kept two `add`s. With that tuning (`-Ctarget-feature=+slow-3ops-lea`, unstable) Rust took 2.31 ns
  ([smoke runs](../bench/results/2026-12-29-i9-9980HK-kdb-ipc-strings-smoke.txt)). The loop now keeps the rest of
  the message as a slice: 2.09 ns, and C++ 2.13, in the same smoke runs.
- Rust also checks the attribute and the depth of each string; C++ checks neither, which lets a string 257 deep
  through ([nodenative#122](https://github.com/nodenative/nodenative/issues/122)).
- The other cases have the same code but `Reader::read()`. `read 256` and `read 4096` took 10 to 13% more in the 11
  rounds: each process of either build runs them in about 6.3 or 7.9 ns, and more processes of the new build hit
  7.9. In 25 processes of each, only the read cases
  ([reads](../bench/results/2026-12-29-i9-9980HK-kdb-ipc-strings-reads.tsv), load 2.8 to 3.1), the medians are
  6.61 and 6.70 ns for `read 4096`, 6.70 and 6.98 for `read 256`.

## Engine

A message of 32 bytes in a whole engine: from before `publish()` to the handler of a node on the same thread, or of a
node on another thread through a Disruptor node. One message at a time for the latency: the next one once the reader
got the last. As fast as possible for the throughput. [engine.rs](../crates/nodenative/benches/engine.rs) is the
mirror of `samples/engine_benchmark.cpp` of nodenative, and [engine.sh](../bench/engine.sh) runs both in turns.

| Latency, ns | p50 | p99 | p99.9 |
|---|---:|---:|---:|
| same thread, C++ | 38 | 40 | 47 |
| same thread, Rust | 39 | 46 | 51 |
| Disruptor, reader thread spins, C++ (`busy`) | 111 | 243 | 288 |
| Disruptor, reader thread spins, Rust (`spin`) | 111 | 185 | 193 |
| Disruptor, reader thread yields, Rust (`yield`) | 113 | 281 | 306 |
| Disruptor, reader thread sleeps when idle, C++ (`libuv`) | 13048 | 37183 | 75599 |
| Disruptor, reader thread sleeps when idle, Rust (`sleep`) | 116 | 291 | 302 |

| Throughput | ns/message | million/s |
|---|---:|---:|
| same thread, C++ | 5.6 | 180 |
| same thread, Rust | 5.7 | 176 |
| Disruptor, reader thread spins, C++ | 35.4 | 28.2 |
| Disruptor, reader thread spins, Rust | 36.3 | 27.6 |
| Disruptor, reader thread sleeps when idle, C++ | 23.3 | 42.8 |
| Disruptor, reader thread sleeps when idle, Rust | 37.4 | 26.7 |

Median of 5 rounds, 100000 messages for the latency and 1 million for the throughput, 2026-12-23 17:14, at a load of
2.4 to 2.7 (10 to 11 over the 5 minutes before, from builds that had just ended):
[results](../bench/results/2026-12-23-i9-9980HK-engine-f75a551.tsv), [log](../bench/results/2026-12-23-i9-9980HK-engine-f75a551.log).
The p50 of the rounds move by up to 25% (Disruptor, spinning reader: Rust 108 to 132 ns, C++ 110 to 127); the
throughput by up to 45%: read differences under that as noise. A clock read costs 38 ns in both, and is in each
latency. C++ is nodenative `f75a551` (its master, after its PRs 40 and 43), built in a copy with its default build,
RelWithDebInfo (`-O2`). The maximums are tens of microseconds in both: the laptop's interrupts.

### What it says

**On one thread, both engines are a function call.** 38 ns is mostly the clock read in the handler: the dispatcher of
each language takes 5 to 6 ns a message, as the throughput shows, and as the [dispatcher](#dispatcher) bench measured.

**Between threads, the same: 111 ns.** Both take the ring of slots for one publisher and one subscriber, and the
throughput is the same too (35 to 36 ns a message). The p99 is lower in Rust, 185 against 243 ns, where the handler of
the reader runs in the loop of its thread; in C++ it runs in a poller of the engine. Before nodenative PR 40, the C++
Disruptor node used its `SpscRing` in that case, and took 225 ns, twice as long
([2026-12-22](../bench/results/2026-12-22-i9-9980HK-engine.tsv)): the [rings](#rings) bench found the slots faster in
both languages.

**A thread that sleeps when idle: two designs.** The C++ reader runs a libuv loop: when its ring is empty, it waits in
the kernel, and the publisher wakes it up, about 13 µs a message here. A Rust thread with `wait: sleep` spins first,
and sleeps only after a millisecond without messages: one message at a time never leaves it that long, so it answers as
fast as `spin`. Its cost is elsewhere: a message after a pause wakes it, see
[A thread that sleeps](#a-thread-that-sleeps). In the throughput, the sleeping C++ reader is the fastest, in every
round. Probably it takes the messages in large batches when it wakes up, while a spinning reader takes the cache line
of each slot as the publisher writes it: not measured.

### A thread that sleeps

Until 2026-12-25, a thread with `wait: sleep` slept 50 µs at a time after 1000 turns without work. Since then it sleeps
until a publisher wakes it, as in C++, after a millisecond without work ([threads](threads.md#waiting)). The engine
bench got cases with a pause between the messages, 100 µs and 3 ms, and the CPU of the process for a second while the
reader has nothing to do. `engine.sh 5`, C++ and Rust before and after in turns, 100000 messages (3333 for 3 ms apart,
as long as the others), 2026-12-25 23:56 to 00:06, at a load of 2.4 to 2.9:
[results](../bench/results/2026-12-25-i9-9980HK-engine-wake.tsv),
[log](../bench/results/2026-12-25-i9-9980HK-engine-wake.log). Both Rust builds with `-align-all-functions=6`; C++ is
nodenative `da435d7`.

| Latency, ns, median of 5 rounds | p50 | p99 | p99.9 |
|---|---:|---:|---:|
| `sleep`, one at a time, before | 232 | 277 | 835 |
| `sleep`, one at a time, after | 149 | 177 | 259 |
| C++ `libuv`, one at a time | 528 | 602 | 20202 |
| `sleep`, 100 µs apart, before | 354 | 33239 | 80000 |
| `sleep`, 100 µs apart, after | 342 | 33947 | 78396 |
| C++ `libuv`, 100 µs apart (a wake each) | 4078 | 50558 | 79410 |
| `sleep`, 3 ms apart, before | 42001 | 90081 | 140356 |
| `sleep`, 3 ms apart, after (a wake each) | 37319 | 68363 | 99308 |

| A reader thread that has nothing to do, for a second | CPU of a core | user | system |
|---|---:|---:|---:|
| `spin` | 99.6% | 998 ms | 0.6 ms |
| `yield` | 95.6% | 730 ms | 234 ms |
| `sleep`, before | 5.3% | 15.9 ms | 37.0 ms |
| `sleep`, after | 0.1% | 0.8 ms | 0.2 ms |

| Throughput into a reader that sleeps when idle, ns/message | median | fastest round |
|---|---:|---:|
| Disruptor, `sleep`, before | 39.7 | 37.8 |
| Disruptor, `sleep`, after | 46.5 | 42.9 |
| C++ `libuv` | 27.9 | |

- **A thread that sleeps uses almost no CPU now: 0.1% of a core.** Before, it woke every 50 µs to look: 5% of a core,
  mostly in the system.
- **The wake costs what it costs in C++.** In a scratch build that sleeps after 20 µs instead of 1 ms, so that it
  sleeps between messages 100 µs apart too, a message took 4.2 µs at p50, against 3.9 to 5.7 µs for C++ in the same
  runs ([diagnostic](../bench/results/2026-12-25-i9-9980HK-engine-wake-diagnostic.txt), 10000 messages, load 4 to 6:
  indicative).
- **3 ms apart, the core sleeps too.** A message took 37 µs at p50 after, 42 before: most of it is the wake of a core
  that had nothing to do for 3 ms. C++ takes as long: 38.8 µs at p50, in a scratch build of its bench with a case 3 ms
  apart (the same diagnostic). The tail is shorter than before: 68 against 90 µs at p99.
- **100 µs apart, Rust doesn't sleep.** It sleeps after a millisecond: a message took 342 ns, against 4.1 µs for C++,
  which sleeps at once (`spin: 0`). Its thread used a core meanwhile.
- **One at a time, 149 ns instead of 232.** It reads the clock in each turn without work, to know when the millisecond
  is over: the turns that spin before the backoff yields get longer, so the thread looks for work more often in the
  first microseconds. `yield` with a clock read in each turn too took 135 to 150 ns instead of 218 to 222, in 3 rounds
  in turns ([results](../bench/results/2026-12-26-i9-9980HK-engine-wake-yield-clock.txt)): the spins of the backoff, not
  the clock, cost the latency of `yield`. Not changed here.
- **The publisher pays a fence.** After each message, a fence then a load of the flag of each reader that sleeps when
  idle: about 5 ns a message in the fastest rounds, the price of a wake that is never lost. LLVM compiles the fence to
  `lock or` on the stack, the cheaper of the two full barriers of x86 (no `mfence` in the binary). A reader that spins
  or yields costs its publishers nothing: it isn't in the list. The ConflatedDisruptor varies too much between rounds
  (58 to 95 ns before, 75 to 93 after) to see it.

### A thread that watches its sockets

Since 2026-12-27 a thread that sleeps waits in a poller of the system while its nodes watch sockets or poll, and parks
otherwise ([threads](threads.md#waiting)). The engine bench got two cases: a UDP datagram 3 ms apart to a node on a
thread that sleeps, which polls its socket every 50 µs, or watches it (the `interval` of its thread is then 1 s: only
the socket wakes it). C++ has no such case. `engine.sh 5`, C++ and Rust before and after in turns, 100000 messages (3333
for 3 ms apart), 2026-12-27 16:58 to 17:14, at a load of 3.5 to 22 in the rounds, from other programs: indicative.
[Results](../bench/results/2026-12-27-i9-9980HK-engine-sockets-3.tsv),
[log](../bench/results/2026-12-27-i9-9980HK-engine-sockets-3.log). Both Rust builds with `-align-all-functions=6`; C++
is nodenative `da435d7`. The UDP diagnostic is a scratch build with three more cases, 3 rounds at a load of 4 to 5
([results](../bench/results/2026-12-27-i9-9980HK-engine-sockets-udp-diagnostic.txt)).

| Latency, µs, median of the rounds | p50 | p99 |
|---|---:|---:|
| Disruptor, `sleep`, 3 ms apart, before | 37.6 | 69.6 |
| Disruptor, `sleep`, 3 ms apart, after (it parks) | 37.7 | 71.3 |
| UDP, the reader polls every 50 µs, 3 ms apart | 40.7 | 132.5 |
| UDP, the socket wakes the reader, 3 ms apart | 57.1 | 142.4 |
| UDP to a reader that is awake, 100 µs apart (diagnostic) | 9.1 | 39.9 |
| UDP to a reader that spins, 3 ms apart (diagnostic) | 47.7 | 70.8 |

| A reader thread that has nothing to do, for a second | CPU of a core | user | system |
|---|---:|---:|---:|
| UDP, the reader polls every 50 µs | 9.7% | 35.5 ms | 66 ms |
| UDP, the socket wakes the reader | 0.1% | 0.5 ms | 0.5 ms |
| Disruptor, `sleep` (it parks) | 0.1% | 0.8 ms | 0.2 ms |

| A sleep, µs at p50 ([sleep](../crates/engine/benches/sleep.rs)) | 50 µs | 1 ms |
|---|---:|---:|
| parked (`thread::park_timeout`) | 78 | 1509 |
| in the poller (kqueue) | 65 | 1258 |

- **A watched socket costs nothing while it is quiet: 0.1% of a core.** A reader that polls every 50 µs uses 9.7% of a
  core, mostly in the system.
- **The socket wakes the thread 16 µs later than the poller finds the datagram.** Most of the 57 µs is not the thread's:
  a datagram to a reader that is awake takes 9 µs, but after 3 ms without traffic it takes 47.7 µs even to a reader that
  spins, through the loopback of macOS. A reader that polls every 50 µs keeps its core awake, and gets the datagram at
  40.7 µs, for 9.7% of a core.
- **A thread that watches nothing parks: a publisher wakes it a microsecond sooner.** In the first version, every thread
  that sleeps waited in its poller: 3 ms apart a message took 38.9 µs against 37.6 before, in each of 5 rounds in turns
  ([results](../bench/results/2026-12-27-i9-9980HK-engine-sockets-ab.txt), load 3.4 to 12.8). An unpark costs less than
  a wake through kqueue. Now 37.7 against 37.6.
- **A thread whose nodes poll waits in its poller: it keeps their interval more closely.** A sleep of 50 µs took 78 µs
  parked, 65 in kqueue, steady over 3 runs ([results](../bench/results/2026-12-27-i9-9980HK-sleep.txt), load 18 to 23).
  When the reader that polls parked, its datagram took 52 µs instead of 40 ([second
  run](../bench/results/2026-12-27-i9-9980HK-engine-sockets-2.tsv)). A sleep of 1 ms takes 1.26 ms in the poller: the
  pollers of a thread with an `interval` of 1 ms run every 1.26 ms.
- **The throughput didn't change.** Into a reader that sleeps, through a Disruptor: 46.2 ns a message against 45.4, the
  median of 5 rounds in turns at a load of 3 to 13
  ([results](../bench/results/2026-12-27-i9-9980HK-engine-sockets-ab.txt)); 44.0 against 43.4 in the fastest rounds of
  the run above. Through a ConflatedDisruptor: 84.1 against 100.2, the median of 9 rounds in turns at a load of 3.9
  ([results](../bench/results/2026-12-27-i9-9980HK-engine-sockets-conflated-ab.txt)), after a run at a load up to 22
  that had 123.5 against 80.8.

### ThrottleDisruptor

The ThrottleDisruptor added a check to each message that a thread forwards into a ring: whether it has a gate. The run
of 2026-12-22 ([results](../bench/results/2026-12-22-i9-9980HK-engine.tsv)) had the engine before it (`rust-before`
in the results) and with it (`rust`), in turns; and a case of its own, a ThrottleDisruptor of 1 ns, which lets every
message pass, so that each one goes through the gate.

| Reader thread spins | p50 | p99 | p99.9 | ns/message |
|---|---:|---:|---:|---:|
| Disruptor, before | 119 | 193 | 214 | 41.4 |
| Disruptor, with the ThrottleDisruptor | 122 | 197 | 240 | 39.9 |
| ThrottleDisruptor of 1 ns | 116 | 189 | 210 | 39.9 |

The differences are under the spread of the rounds (the p50 of a case moves by 8 to 22% from one round to the next):
the check and the gate cost nothing that this bench can see. The gate reads the time of the message, compares it with
that of its symbol and writes it back, on the publishing thread, in a cache line that only this thread writes when it
is the one publisher of the name.

### ConflatedDisruptor

The latest message of each symbol: the publisher writes a cell and queues its key, the reader takes the key and reads
the cell ([threads](threads.md#conflateddisruptor-node)). The feed publishes on 8 symbols, one after the other: in the
latency, the reader gets every message; in the throughput, it skips those that a newer one of the same symbol replaced.

| Latency, ns | p50 | p99 | p99.9 |
|---|---:|---:|---:|
| Disruptor, reader thread spins, C++ (`busy`) | 111 | 243 | 288 |
| Disruptor, reader thread spins, Rust (`spin`) | 111 | 185 | 193 |
| ConflatedDisruptor, reader thread spins, C++ (`busy`) | 246 | 285 | 14436 |
| ConflatedDisruptor, reader thread spins, Rust (`spin`) | 177 | 250 | 281 |
| ConflatedDisruptor, reader thread sleeps when idle, C++ (`libuv`) | 13053 | 35286 | 70331 |
| ConflatedDisruptor, reader thread sleeps when idle, Rust (`sleep`) | 163 | 339 | 379 |

| Throughput | ns/message | million/s | handled |
|---|---:|---:|---:|
| Disruptor, reader thread spins, C++ | 35.4 | 28.2 | 100% |
| Disruptor, reader thread spins, Rust | 36.3 | 27.6 | 100% |
| ConflatedDisruptor, reader thread spins, C++ | 92.3 | 10.8 | 93.4% |
| ConflatedDisruptor, reader thread spins, Rust | 66.1 | 15.1 | 97.0% |
| ConflatedDisruptor, reader thread sleeps when idle, Rust | 79.3 | 12.6 | 98.5% |

The run of the tables above, 2026-12-23 17:14: C++ at `f75a551`, after its PR 43, whose LastValueCache always
inlines its publish. The p50 of the spinning readers move by up to 25% from a round to the next (168 to 214 ns in
Rust, 191 to 267 in C++); the throughput by up to 50% (C++ 87 to 141 ns): noise. The run before, at 11:14, with C++
on its way to PR 40, gave 204 ns in Rust and 260 in C++
([results](../bench/results/2026-12-23-i9-9980HK-engine-conflated-2.tsv)).

**The ConflatedDisruptor costs about 65 ns more than a Disruptor in Rust, 135 in C++.** A message crosses three cache
lines instead of one: the cell, the flag of its key, and the slot of the key. Rust's cell holds the symbol and the
compact message, 40 bytes, and is read with atomic loads; the publisher queues a key only when the reader took the last
one, so a reader that keeps up takes one key for each message.

**The reader that sleeps when idle has two speeds.** Its p50 is 160 to 220 ns in some runs, and 300 to 350 in others:
163 is the median of the rounds here (157 to 167, and 287 once), 194 and 298 in the two runs before
([11:14](../bench/results/2026-12-23-i9-9980HK-engine-conflated-2.tsv),
[11:00](../bench/results/2026-12-23-i9-9980HK-engine-conflated.tsv)), and 15 runs of the two cases gave both
([results](../bench/results/2026-12-23-i9-9980HK-engine-conflated-repeat.txt)).
The spinning reader stays at 170 to 210. Such a thread spins longer after each empty turn (its backoff), and the
message of a ConflatedDisruptor comes later than that of a Disruptor: probably it finds the reader in a longer spin in
some runs. Not measured.

**The bench waited for the wrong message.** The reader waited until the last message it got was the last one published.
Through a ConflatedDisruptor, an older message of another symbol may come after it: a key queued before that of the
last message's cell, whose cell got the last message later. The bench then spun forever, once in about eight runs
([the run that stopped](../bench/results/2026-12-23-i9-9980HK-engine-conflated-sleep.txt)). It now waits for the
highest seq received, as the C++ bench does since nodenative PR 40; 15 runs since, none stopped. The node is right: it promises
the order of the messages of a symbol, not across symbols ([threads](threads.md#conflateddisruptor-node)).

## Tokio

The same work with nodenative and with [tokio](https://tokio.rs) 1.55, the async runtime of Rust: an order of 24 bytes
to handlers that add its price. In ns for one message: [tokio.rs](../crates/nodenative/benches/tokio.rs). The design:
[threads](threads.md#waiting).

On one thread, `Dispatcher::publish()` calls each subscriber. With tokio, a task for each subscriber receives from a
channel: the sender lets them take each message before the next (with `yield_now()`, or with channels of one message),
or sends until a channel is full (in bulk).

| One thread | 1 subscriber | 4 subscribers |
|---|---:|---:|
| dispatcher | 4.6 | 10.5 |
| tokio mpsc, 1 by 1 with `yield_now()` | 296 | 796 |
| tokio mpsc, channels of 1 | 347 | 852 |
| tokio broadcast, 1 by 1 with `yield_now()` | 303 | 707 |
| tokio mpsc, in bulk | 97 | 395 |

Between two threads, the ring of slots and a reader that spins, against tokio channels between tasks: on a runtime of
two threads, which puts the tasks where it wants, or on two runtimes of one thread each.

| Two threads | |
|---|---:|
| round trip: ring, spinning | 136 |
| round trip: tokio mpsc, runtime of 2 threads | 11061 |
| round trip: tokio mpsc, 2 runtimes of 1 thread | 8809 |
| 1 to 1: ring, spinning | 17.4 |
| 1 to 1: tokio mpsc, 2 runtimes of 1 thread | 157 |

Median of 3 runs, 2026-12-21, load about 4: indicative. The runs differ by less than 10%. Raw results:
[2026-12-21-i9-9980HK-tokio.tsv](../bench/results/2026-12-21-i9-9980HK-tokio.tsv). The ring here
carries 24 bytes with the harness of this bench: compare it with the tokio lines, not with the [ring](#rings) table.

### What it says

**On one thread, a subscriber of the dispatcher is a function call; a tokio task is a message through a channel and a
turn of the scheduler.** Each message goes through the channel, which is made for several threads, so it takes atomic
operations even on one; then the waker puts the task in the queue of the runtime, which polls its future. That costs 70
to 300 ns for each task and message, 20 to 70 times the dispatcher. Sending in bulk spreads the turns of the scheduler
over many messages, but tokio still makes a task give back its thread after 128 operations (its cooperative budget).

**Between threads, the ring spins, and tokio sleeps.** A tokio thread with nothing to do sleeps in the kernel, and the
thread that sends to it wakes it up: a round trip pays two wake-ups, about 4 µs each on macOS. A reader of the ring
looks at the next slot all the time, and the frame costs only the cache lines that move between the cores: 60 times
faster, but the reader takes a whole core even when nothing comes. The threads of the engine choose with
[`wait`](threads.md#waiting): `spin`, `yield`, or `sleep`, which spins first and sleeps after about a millisecond without
messages. tokio has no such choice.

**Each for its job.** tokio is made for many tasks that mostly wait for the network or for timers, with little CPU each;
there its cost per message doesn't matter, and the network and HTTP nodes of nodenative could use it. Between the nodes
of a strategy, where a message must reach its handlers in a few nanoseconds, a function call and a spinning ring are
what make it fast.

## Run them

On an idle machine (check `uptime` before and after), from the root of the repository. Each Rust bench alone:

```bash
cargo bench -p nodenative --bench dispatcher           # Dispatcher; CASE=book: the cases with this text
python3 bench/codegen.py                               # Typed publishers: the same instructions as untyped
cargo bench -p nodenative-channel --bench ring         # Rings
cargo bench -p nodenative-channel --bench lvc          # LVC
cargo bench -p nodenative-channel --bench lvc_cycle    # Cycle cache
cargo bench -p nodenative-channel --bench lvc_local    # Push or pull
cargo bench -p nodenative-core --bench symbols         # Symbols
cargo bench -p nodenative-core --bench latency         # Latency
cargo bench -p nodenative-net --bench relay            # TCP relay; CASE=plain, symbols, tls or udp
cargo bench -p nodenative-net --bench idle             # Idle nodes; CASE=none, tcp, udp, quic or http
cargo bench -p nodenative-net --bench announce         # An announcement of the symbols
cargo bench -p nodenative-net --bench announcing       # Messages during an announcement; CASE=announcing or quiet
cargo bench -p nodenative-net --bench send             # The stage send and bursts; CASE=tcp-burst-conflate...
cargo bench -p nodenative-net --bench snapshot         # Snapshots; ROUNDS=30, 50 by default
cargo bench -p nodenative-http --bench uri_template    # URI templates
cargo bench -p nodenative-kdb --bench kdb_ipc          # kdb IPC
cargo bench -p nodenative-http --bench round_trip      # HTTP round trip; CASE=h1, h1-100k, h1-304, h2c, https-h2, h3
                                                       # or post
cargo bench -p nodenative --bench engine -- 100000     # Engine: messages; `-- 100000 2 3` pins to CPUs 2, 3
cargo bench -p nodenative --bench tokio                # Tokio
```

`CASE` picks the cases whose name has the text; in `relay`, `announcing`, `send` and `round_trip`, the case of this
name. `relay` and `round_trip` run the C++ sample engine in turns with the Rust one when `NODENATIVE_CPP_ENGINE` names
it, e.g. `$PWD/../nodenative/out/cmake/engine_sample`.

Against the C++ nodenative, in turns, with the median of the rounds:

```bash
bench/compare.sh 7 bench/results/mine.tsv  # BENCHES="dispatcher ring lvc lvc_cycle lvc_local symbols latency"
                                           # and uri_template kdb_ipc
bench/engine.sh 5 bench/results/mine.tsv   # MESSAGES=100000, CPP_ENGINE=../nodenative/out/cmake/engine_benchmark
bench/http_cpu.sh 3 100000                 # rounds, requests: the CPU of an HTTP request
```

`bench/compare.sh` needs the sources of nodenative in `../nodenative`, or `NODENATIVE=folder`, and the headers of
OpenSSL, `OPENSSL_ROOT_DIR=folder` if it doesn't find them. It refuses to run when the machine is busy (a load above
3), and so does `engine.sh`: on a laptop, other programs also lower the speed of the CPU. `FORCE=1` runs anyway. More
in [bench/README.md](../bench/README.md#run-them).

The harness is the same code in both languages, e.g. [dispatcher.rs](../crates/nodenative/benches/dispatcher.rs) and
[dispatcher.cpp](../bench/cpp/dispatcher.cpp). It measures batches of calls, so a p99 in the results is the one of
batches, not of single calls.

To compare two versions, run both in turns for several rounds, and keep the bench code, the raw results (with the load
before and after) and what they say in `bench/results/`, with a line in [bench/README.md](../bench/README.md). Then
update the section here.
