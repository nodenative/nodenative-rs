# LVC

An `LVC` node keeps the latest message of each symbol for the message names of its params. Nodes on any thread read
them, when they want, without waiting for the publisher: for prices, states, settings. Not for events: a reader misses
the messages that were replaced before it read. For every message, in order, subscribe to the name instead (a
[Disruptor node](threads.md#disruptor-node) brings it to another thread).

```yaml
symbols:
  - { type: main, capacity: 1000 }
nodes:
  - { type: FeedNode, name: feed, thread: io }
  - { type: RiskNode, name: risk, thread: risk }
  - type: LVC
    name: prices
    params:
      symbols: main                  # the symbol type: its table's capacity is the number of cells
      messages: [Quotes, /Status.*/] # names, or regular expressions between slashes for the whole name
      copies: 2                      # optional: of each cell, 1 to 4 (default 2)
```

A node gets a reader in `new()`, and reads it whenever it wants, e.g. in a poller:

```rust
use nodenative::{LvcReader, MainSymbol, Node, NodeContext, NodeResult, SymbolId, message};

#[message("md.Quote", version = 1)]
struct QuoteMsg {
    bid: i64,
    ask: i64,
}

struct RiskNode {
    quotes: LvcReader<QuoteMsg>,
    last: std::cell::Cell<u64>,
}

impl Node for RiskNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.poll(Self::check);
        Ok(Self { quotes: ctx.lvc::<_, MainSymbol>("Quotes"), last: Default::default() })
    }
}

impl RiskNode {
    fn check(&self) -> bool {
        let symbol = SymbolId(7);
        // A version that changed means a new quote: version() reads one word, get() copies the message
        if self.quotes.version(symbol) == self.last.get() {
            return false;
        }
        let Some((version, quote)) = self.quotes.get(symbol) else { return false };
        self.last.set(version);
        quote.ask - quote.bid > 100
    }
}
```

| Method of `LvcReader<M>` | |
|---|---|
| `get(symbol)` | the version and a copy of the latest message, for a message without arrays. `None` if there is none yet. |
| `read(symbol, &mut buffer)` | the same for any message, e.g. `LvcReader<Flex<BookMsg>>`: it is copied into a `Vec<u64>` that the caller keeps, and returned as `&M` |
| `version(symbol)` | the version of the latest message: it increases with each message of the symbol, 0 if none |

`M` is the type of the name, in its version or an older one, and `S` the [symbol type](nodes.md#symbols-of-a-message) of
its messages. A reader is `Clone`, `Send` and `Sync`: a node can give it to a thread of its own. Code outside the nodes
gets one with `engine.lvc_reader::<M, S>("Quotes")`. A read before the start panics.

A node that doesn't know the type of a name, e.g. to send its messages as JSON, gets a `RawLvcReader` with
`ctx.raw_lvc("Quotes", symbols)`. Its `info()` is the type of the name, in the version of its dispatchers, and
`read(symbol, &mut buffer)` gives the bytes of the latest message, with its arrays compacted:
`nodenative::text::to_json(reader.info(), record.bytes(), None)`, or with `ctx.symbol_tables()` for its
[`SymbolIdOf`](symbols.md#a-symbol-in-a-field-symbolidof) fields. The HTTP plugin [Lvc](http.md#lvc) is such a node.

## How

When the engine starts, the LVC creates the cells of each name that matches and has a publisher: one cell for each
symbol of the table, each large enough for the largest message, with the capacities of its arrays. On each thread that
publishes the name, its dispatcher gets a subscriber that writes each message into the cell of its symbol, before the
other subscribers get it. A message with arrays is compacted first: the cell has only the elements there are. A message
for a symbol beyond the table is not kept. A thread doesn't write the messages that come from another thread through a
ring: their own thread wrote them.

The cells are a `LastValueCache` of the [channel](../crates/channel) crate:

- each cell has 1 to 4 copies of its message. A writer writes the copy after the latest, then makes it the latest: the
  readers of the latest are not disturbed;
- each copy has a sequence, odd while it is written. A reader checks it before and after its copy, and reads again if
  it changed, so it never gets half of two messages. That happens only when more than `copies - 1` messages come for
  the symbol during one read;
- the message is copied in words of 8 bytes with atomic loads and stores: plain moves on x86, and no data race for the
  compiler or for ThreadSanitizer;
- a reader never writes: any number of them don't slow down the writer, or each other. Cells are 128 bytes apart, so
  writing one doesn't slow down the readers of another;
- a name published on one thread has one writer, which takes no lock. A name published on several threads has a
  writer on each, and a writer takes the lock of the cell while it writes it: a cell never has two writers at once.
  Writers of different symbols take different locks. Readers never lock, with any number of writers.

A write of a message of 32 bytes takes about 4 ns and a read 3.5 ns, as in C++. A read of a cell that another thread
writes all the time takes 55 to 80 ns ([benchmarks](benchmarks.md#lvc)).

## Cycle caches

A calculation that runs in cycles, a round of a busy loop for example, may read a cell in several places. Through an
`LvcCycleCache` of the channel crate, the first read of a cell in a cycle reads the `LastValueCache`, and the next ones
return the same value from the thread's own memory: the calculation sees one value per cell, and pays for one read.
That first read copies the value only if its version changed since the cycle cache last read the cell
(`read_changed()` of the cache): a cell that didn't change costs a load of its state.

```rust
use nodenative::channel::{LastValueCache, LvcCycleCache, LvcCycleTransform};

#[derive(Clone, Copy, bytemuck::Pod, bytemuck::Zeroable)]
#[repr(C)]
struct Quote {
    bid: f64,
    ask: f64,
    time: u64,
}

// In an engine: engine.lvc("prices").unwrap().cache("Quotes"), once it started
let (quotes, mut writers) = LastValueCache::new(1000, size_of::<Quote>(), 2, 1)?;
writers[0].write(42, bytemuck::bytes_of(&Quote { bid: 1.0, ask: 2.0, time: 7 }));

let mut cached = LvcCycleCache::new(quotes.clone()); // on the thread of the cycles
{
    let cycle = cached.begin(); // the cycle ends when it is dropped
    let quote: &Quote = cycle.get(42); // reads the cache
    writers[0].write(42, bytemuck::bytes_of(&Quote { bid: 3.0, ask: 4.0, time: 8 }));
    assert_eq!(cycle.get::<Quote>(42).bid, quote.bid); // the same value, from this thread's memory
    assert!(cycle.changed(42)); // newer than in the last cycle that read the cell
}

// What a function makes of each value: the mid price instead of the quote
let mut mids = LvcCycleTransform::new(quotes, |_cell, quote: &Quote| (quote.bid + quote.ask) / 2.0)?;
let cycle = mids.begin();
assert_eq!(*cycle.get(42), 3.5);
# Ok::<(), Box<dyn std::error::Error>>(())
```

A cycle borrows its cache: a second one doesn't compile while it is open, and nothing a cycle returns outlives it. The
cells are read when first asked for, at different moments, so two cells may come from different moments: values that
must agree belong in one cell. One thread uses a cycle cache (it is not `Sync`); it holds a copy of every cell,
`cells * (32 + value_size rounded up to 8)` bytes. `get::<T>()` takes any `T` that every bit pattern makes
(`bytemuck::AnyBitPattern`), and panics for a `T` larger than the cells. `view()` gives the bytes published.

To keep less than the whole value, an `LvcCycleTransform` keeps what a function makes of it. The function runs on the
thread of the cycles, once per new value of a cell, at its first read in a cycle; an unchanged cell keeps its result,
without a read of its value or a call. It takes the cell and the value; a value published shorter than its type reaches
it with zeros after its size. A cell never published reads `Out::default()` with version 0. If the function panics,
the cell keeps its last result, and the next `get()` calls it again. A cell takes `24 + size_of::<Out>()` bytes: with
many cells, they stay in the caches closer to the core.

With 16 cells and no writer, a cycle that reads each cell 8 times takes about 160 ns through a cycle cache, against 600
ns direct; a cell read again costs about 1 ns. With a writer that changes the cells all the time, the cycle cache wins
from 2 reads of each cell in a cycle, and loses with one: a cycle that reads each cell once, of cells that change all
the time, reads them directly. With 4096 quotes read 4 times for their mid price, the transform takes 33 µs, against
48 µs keeping the quotes and 107 µs direct ([benchmarks](benchmarks.md#cycle-cache)).

## One thread's table

An `LvcLocal` keeps the latest value of each cell for the one thread that sets and reads them: a plain table, without
atomics or copies between threads. The thread feeds it from what reaches it, for example a `Disruptor` it drains at
the start of each cycle, the cell in the kind of each frame; its calculation then reads its own memory only.

```rust
use nodenative::channel::{Disruptor, LvcLocal};

let (_ring, mut feeds, mut strategies) =
    Disruptor::builder(1024, 16).publisher("feed").subscriber("strategy").build()?;
let mut claim = feeds[0].claim(42, 16)?; // a quote of the symbol 42: bid, ask
claim.copy_from_slice(bytemuck::bytes_of(&[1.5_f64, 1.7]));
claim.commit();

let mut mids = LvcLocal::<f64>::new(1000)?; // on the thread of the strategy
// At the start of a cycle: the quotes that arrived since the last one
strategies[0].poll(1024, |frame| {
    let [bid, ask]: [f64; 2] = bytemuck::pod_read_unaligned(frame.bytes);
    mids.set(frame.kind as usize, (bid + ask) / 2.0);
});
assert_eq!((*mids.get(42), mids.version(42)), (1.6, 1)); // version: the number of set()
assert_eq!((*mids.get(7), mids.version(7)), (0.0, 0)); // never set: T::default()
# Ok::<(), Box<dyn std::error::Error>>(())
```

`set()` replaces a value and increments the version of its cell, `get()` and `version()` read them; a cell beyond the
table panics. `T` is `Copy + Default`. The cells start on a cache line, and no other data shares their lines:
`cells * size_of::<(u64, T)>()` bytes, rounded up to a cache line.

It is the push side of a choice. A cycle cache pulls: each cycle reads the cells it is asked for, a load of each cell's
state even when it didn't change, and the writer of the `LastValueCache` never waits. An `LvcLocal` fed by a ring is
pushed to: each cycle handles every value that arrived, then reads local memory, and a full ring makes its publisher
wait (`claim()`) or lose values (`try_claim()`).

With few cells changing, push wins: a cycle that reads each of 4096 quotes once for its mid price takes about 1 µs
pushed against 17 µs pulled, and with 16 quotes 9 against 57 ns. With 4096 cells and a writer that publishes all the
time push still wins about 5 times, and its writer waits for room in the ring; with 16 cells neither wins, as a push
cycle then handles up to 230 quotes for 16 cells ([benchmarks](benchmarks.md#push-or-pull)).

## Errors of the start

- a reader reads a name that no LVC keeps, or two do;
- a reader reads a name that its LVC matches but that has no publisher;
- a reader reads it as another type, or as a newer version than the name's;
- an LVC keeps no name: none with a publisher matches its `messages`;
- an LVC has no reader.

`engine.lvc(name)` gives an LVC node, its names, and the `LastValueCache` of each; its `Display` is the line of the log:

```text
lvc prices (symbols main, 1000 cells, 2 copies): Quotes published by feed, read by risk, strategy
```

## Different from the C++ version

| C++ | Rust | Why |
|---|---|---|
| `engine.addLvcSubscriber<StockSym>(this, "Quotes")`, then `subscriber.get<QuoteMsg>(symbol, msg)` | `ctx.lvc::<QuoteMsg, StockSym>("Quotes")`, then `reader.get(symbol)` | The type is checked once, at the start, not at each read |
| A wrong type throws at the read | The start fails | |
| Cells 64 bytes apart on x86 | 128 bytes | Intel CPUs fetch lines in pairs: two cells on one pair slow each other down |
| A second `begin()` of a cycle cache while a cycle is open throws `std::logic_error` | It doesn't compile | The cycle borrows the cache |
| `get<T>()` larger than the cells throws `std::length_error` | It panics | As a value too large for `Writer::write` |
| A transform takes `(const In &)` or `(uint32_t cell, const In &)` | It takes `(cell, &In)` | One signature, without overloads |
| A transform that reads its own cycle: undefined | It panics | Safe code can't make undefined behaviour |
| `subscriber.readChanged(cell, out, capacity, known)` | `cache.read_changed(cell, out, known)` | Readers read the cache itself |
| `LvcLocal(cells)` takes `cells > 0`, not checked | `LvcLocal::new(cells)` returns `LvcError::Cells` or `TooLarge` | As `LastValueCache::new` |
| `LvcLocal::get(cell)` beyond the table: undefined | It panics | Safe code can't make undefined behaviour |

Not there yet: `shm: true` (cells in shared memory, for other processes) and `from` (the LVC of another instance).
`from` maps the IDs of the other instance to local ones, and remembers a symbol it didn't find until the local table
has more symbols. Its port needs the count of the symbols in the index, as C++ `SymbolStore::indexed()` (its PR 100):
`len()` counts a new symbol a moment before `find()` finds it, and a miss counted that way stays until the next
symbol comes.
