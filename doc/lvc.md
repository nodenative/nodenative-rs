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
use nodenative::{LvcReader, Node, NodeContext, NodeResult, SymbolId, message};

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
        Ok(Self { quotes: ctx.lvc("Quotes"), last: Default::default() })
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

`M` is the type of the name, in its version or an older one. A reader is `Clone`, `Send` and `Sync`: a node can give it
to a thread of its own. Code outside the nodes gets one with `engine.lvc_reader::<M>("Quotes")`. A read before the start
panics.

A node that doesn't know the type of a name, e.g. to send its messages as JSON, gets a `RawLvcReader` with
`ctx.raw_lvc("Quotes")`. Its `info()` is the type of the name, in the version of its dispatchers, and `read(symbol, &mut
buffer)` gives the bytes of the latest message, with its arrays compacted: `nodenative::text::to_json(reader.info(),
record.bytes())`. The HTTP plugin [Lvc](http.md#lvc) is such a node.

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
| `engine.addLvcSubscriber(this, "Quotes")`, then `subscriber.get<QuoteMsg>(symbol, msg)` | `ctx.lvc::<QuoteMsg>("Quotes")`, then `reader.get(symbol)` | The type is checked once, at the start, not at each read |
| A wrong type throws at the read | The start fails | |
| Cells 64 bytes apart on x86 | 128 bytes | Intel CPUs fetch lines in pairs: two cells on one pair slow each other down |

Not there yet: `shm: true` (cells in shared memory, for other processes) and `from` (the LVC of another instance).
