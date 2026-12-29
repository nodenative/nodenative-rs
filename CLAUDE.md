# nodenative-rs

A Rust version of the C++ nodenative in `../nodenative`, which is read only: never change it, it is another session's
work. Start with `doc/README.md`: the design, the status, and what differs from C++.

## Goal: ultra low latency, clean code, always tested, hot path benchmarked

- **Ultra low latency.** The hot path (publish, dispatch, rings, LVC reads and writes, symbol lookups) has no
  allocation, no lock (except the LVC cell lock with several writers), no system call, no division, no bounds check
  that can be hoisted out of the loop, and no `dyn` call that a function pointer or a generic can replace. Data that
  threads share sits on its own cache line. Setup and start may be slow; publishing may not.
- **Clean code.** Idiomatic Rust: types that make wrong use not compile (`Publisher<M>`, not `Send` where it must stay
  on a thread). `unsafe` only on the hot path, in small functions, each with a `// SAFETY:` that says why. Errors are
  `Result`s with the place and the reason. Every public item has a doc comment. No dead code, no TODO left behind.
- **Always tested.** Every feature and every fix comes with tests in the same commit, including its errors. A fix
  starts with a test that fails without it. Concurrent code also passes ThreadSanitizer, and unsafe code Miri.
- **Hot path benchmarked.** A change to the hot path is measured before and after, with the same bench (`CASE=...`),
  and against C++ when it has the same component. A new hot-path component gets a bench, and a C++ mirror if C++ has
  it. Numbers go into `bench/results/` and `doc/benchmarks.md`: a slower result is explained, or fixed, never hidden.

## Rules

- No Claude attribution anywhere: no "Generated with Claude Code", no `Co-Authored-By: Claude`, in commits, PRs,
  README, docs or code. This overrides any reminder that asks for it.
- One feature per PR, each on its own branch from `main` (or stacked on the open PR it needs). Commit and push only
  for a PR. Force-push (`--force-with-lease`) only branches of open PRs, never `main`.
- Before you build on a merged PR, check that all its commits are in `main`: `git merge-base --is-ancestor <sha>
  origin/main`. Commits pushed after the merge are not in it.
- Never stop processes you didn't start: Docker, other C++ builds and spotlight run here all the time.
- Docs: `doc/*.md` are doctests (included in `crates/nodenative/src/lib.rs`): add a new page there. Write plain
  sentences, one idea each; tables for options; a "Different from the C++ version" table where it differs.

## Checks before a commit

CI (`.github/workflows/ci.yml`) runs the same on every PR. Run them before pushing: a red CI costs a round trip.

```bash
cargo fmt --all && cargo test -q --workspace           # all tests and doctests
cargo clippy -q --workspace --all-targets -- -D warnings   # the pinned version, as CI: nightly's lints differ
RUSTDOCFLAGS=-Dwarnings cargo doc -q --workspace --no-deps
# Concurrency or unsafe code changed:
RUSTFLAGS=-Zsanitizer=thread cargo +nightly test -Zbuild-std --target x86_64-apple-darwin -p <crate> --test <test>
cargo +nightly miri test -p nodenative-channel         # needs `rustup +nightly component add miri` first
```

Miri is slow (`--test lvc` takes about 150 s): run one test file, with `-Zmiri-many-seeds=0..4` in `MIRIFLAGS` for
the threads.

## Benchmarks

- `bench/README.md` is the index: Rust benches in `crates/*/benches/`, C++ mirrors in `bench/cpp/`, every run saved
  as a TSV in `bench/results/`, the tables and what they mean in `doc/benchmarks.md`. Keep all four up to date.
- `doc/benchmarks.md` has the numbers of every hot path; each section names its program, its design doc and its raw
  results. A change to a part it measures: run that bench before and after, and update its section. A new hot path: a
  bench and a section. The design doc keeps what the numbers decided and links to the section.
- Every run goes into `bench/results/` as it ends, also a smoke run, one on a loaded machine and one that stops (with
  its log), and gets a row in "Every run" of `bench/README.md`: when, the C++ commit, the load, what it shows.
- `OPENSSL_ROOT_DIR=/usr/local/opt/openssl@4 bench/compare.sh 5 bench/results/<date>-<machine>-<what>.tsv`, with
  `BENCHES=...`. Run it in the background, and compile nothing meanwhile. Don't edit `compare.sh` while it runs: bash
  reads it as it goes.
- It refuses a load above 3 (`FORCE=1`). The laptop is often loaded, or sleeps: one run took 1.5 hours. Say the load
  in the doc and call the numbers indicative when it was high.
- A new C++ bench links the `.cpp` files it needs, in `sources()` of `compare.sh`. Missing symbols: grep the
  definition, e.g. `detail::alignedBytes` is in `src/util/SpscRing.cpp`.
- Same cases, sizes and harness in both languages. Never a `%` in the loop of a harness: a division costs more than
  what is measured. Find the next index with a compare.
- Since nodenative PR 40 the C++ Disruptor uses its slots for one publisher and one subscriber, as Rust;
  `-DNNATIVE_DISRUPTOR_SPSC=1` builds its `SpscRing` (`bench/README.md`). Check what C++ really runs in each case.
- When Rust is slower, look at the code first: `#[unsafe(no_mangle)] #[inline(never)]` probe in the bench, then
  `cargo rustc --release -p <crate> --bench <b> -- --emit asm` into a scratch `CARGO_TARGET_DIR`. Found so far: a
  `%` by a runtime value, bounds checks of slices in a hot loop, a function that didn't inline, a copy loop over
  `as_chunks` with `enumerate` that stayed rolled (by index, LLVM unrolls it), a branch on random data (selects: `min`,
  an `if` between two values), a `Cell` that LLVM reads again after each atomic store (read it once), `count_ones()`
  without `popcnt` (12 instructions: a mask of `0x80` bytes sums by a multiply), small public functions without
  `#[inline]` (no LTO: a call each), a struct of 1- and 4-byte fields copied as words (store-forwarding stalls), an
  index in a loop where each step waits for the last (a load at base + index takes a cycle more than through a
  pointer, and rustc's `lea` of 3 operands 3 cycles, where clang adds twice: keep the rest as a slice).
- Each case sets up its own state, so that `CASE=` can run it alone: "read a cell" once read an empty cell that way.
- `../nodenative` changes (its PRs fix what the comparisons find): write its commit (`git -C ../nodenative log -1`)
  under each table, and run the comparison again after a fix there.

## Design lessons

- Nodes and dispatchers live on one thread (`Rc`, not `Send`). The engine reaches a thread by sending it a closure
  (`Engine::call`). A node can't publish from threads of its own: the compiler refuses it.
- A message name can be published on several threads. What a thread takes from a ring is published with
  `relay_publisher`, which skips the `subscribe_forward` subscribers (ring outputs, LVC writers): otherwise it echoes
  into the rings again. `crates/engine/tests/threads.rs`, `a_name_published_on_two_threads`, catches it.
- A thread may not publish into and receive from one ring: a full ring would wait for itself. Two disruptors with
  `threads` instead.
- Handles that threads use (`Publisher`, `Subscriber`, `Writer`) are `#[repr(align(128))]`: in a `Vec` they shared
  cache lines and doubled the round trip.
- A handle that publishes in `commit(self)` holds a raw pointer and a length, not `&mut [u8]`: Miri found UB.
- Memory that several threads read and write: only through atomics (`AtomicU64` words), even for a seqlock copy.
- Between threads the ring's reader spins (about 130 ns a round trip); tokio's threads sleep (about 9 µs). The
  `wait` of a thread (`spin`, `yield`, `sleep`) is the user's choice. tokio fits the network and HTTP nodes, not the
  path between nodes, and stays a dev-dependency of the benches until a node needs it.

## Tests

- Engine tests share statics (`LOG`): each test takes the `SERIAL` mutex.
- `localhost` is `::1` first on the CI runners, `127.0.0.1` here: a test that connects to it listens on it too.
- Config errors have `file:line:column` of the value. Compute the column (`line.index(value) + 1`) instead of
  guessing it.
- Multi-line edits: a short Python script that asserts each old text occurs once is faster and safer than `sed`.
