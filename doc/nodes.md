# Nodes

A node is a part of an application: a feed handler, an order book, a risk check. The engine creates the nodes the
config lists.

```rust
use std::cell::Cell;
use nodenative::{MainSymbol, Node, NodeContext, NodeResult, Publisher, SymbolIdOf, message, register_node};

#[message("md.Trade", version = 1)]
struct TradeMsg { price: i64, qty: u64 }
#[message("md.Position", version = 1)]
struct PositionMsg { qty: u64 }

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    limit: u64,
}

struct RiskNode {
    params: Params,
    qty: Cell<u64>,
    position: Publisher<PositionMsg, MainSymbol>,
}

impl Node for RiskNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe::<_, MainSymbol>(&ctx.subscribe_name("trades", "Trades")?, Self::on_trade)?;
        let position = ctx.publisher::<_, MainSymbol>(&ctx.publish_name("position", None)?, &[])?;
        Ok(Self { params: ctx.params()?, qty: Cell::new(0), position })
    }
}

impl RiskNode {
    fn on_trade(&self, symbol: SymbolIdOf<MainSymbol>, trade: &TradeMsg) {
        self.qty.set(self.qty.get() + trade.qty);
        if self.qty.get() <= self.params.limit {
            let _ = self.position.publish(symbol, &PositionMsg { qty: self.qty.get() });
        }
    }
}
register_node!(RiskNode);
```

```yaml
nodes:
  - { name: riskUS, type: RiskNode, params: { limit: 100 }, subscribe: { trades: TradesUS }, publish: { position: US } }
  - { name: riskEU, type: RiskNode, params: { limit: 50 }, publish: { position: EU } }   # trades: Trades, the default
  - { type: AuditNode, enabled: false }   # not created; its type is still checked
```

## The context

`NodeContext` is how a node gets what it needs, while it is created:

| | |
|---|---|
| `name()`, `info()` | the name of the node, and its whole entry of the config |
| `params::<P>()` | its `params`, as a type with `serde::Deserialize` |
| `publish_name(role, default)`, `subscribe_name(...)` | the message name the config gives to a role of the node. Without a default (`None`) the config must have it. A role of the config that the node never asks for fails the start. |
| `publisher::<M, S>(name, capacities)` | a `Publisher<M, S>`, with the capacities the node needs for each array. `S` is the symbol type of the messages, see [Symbols of a message](#symbols-of-a-message). |
| `subscribe::<M, S>(name, Self::method)` | calls the method for each message; a closure works too. `M` can be `_`: the method gives it. |
| `symbol_table::<S>()` | a [symbol table](symbols.md) of the config |
| `poll(Self::method)` | calls the method in each turn of the thread, see [Pollers](#pollers) |
| `poll_input(Self::method)` | the same, from `start_receive` on, to read the node's ring |
| `poll_due(Self::method, Self::due)`, `poll_input_due` | the same, for a node that says when its next timer is due, see [Pollers](#pollers) |
| `ring(messages, capacity, symbols)` | a ring that brings the node the messages of these names from every thread, see [Rings of nodes](#rings-of-nodes) |
| `raw_publisher(name, info, symbols, capacities)` | a publisher of a type that the node finds in `registry()` when it runs |

It only exists in `new()`, `init()` and `on_message_name()`, so nothing can be added once the engine runs.

`on_message_name()` tells every node about every message name that has a publisher, whatever the order of the config. A
node that handles any message, e.g. to record them, subscribes there with `ctx.subscribe_raw(message, symbols, ...)`.

## Symbols of a message

A message comes with the `SymbolId` of the symbol it is about, an index in a [symbol table](symbols.md). Each publisher
and subscriber names the symbol type, so that the IDs mean the same symbols for all:
`ctx.publisher::<BookMsg, StockSym>("Book", &[])`, `ctx.subscribe::<_, StockSym>("Book", Self::on_book)`. `NoSymbol`
is for a message about no symbol, whose `SymbolId` is `SymbolId::UNDEFINED` or a number of its own.

The compiler checks the symbols a node publishes: `Publisher<BookMsg, StockSym>::publish()` takes a `BookMsg` and a
`SymbolIdOf<StockSym>`, the ID of a symbol of that table. A handler gets the symbol the same way: `fn on_book(&self,
stock: SymbolIdOf<StockSym>, book: &BookMsg)`, and `stock.id` is its `SymbolId`. A handler that gets a stock publishes
about it as it is. About `NoSymbol`, both take a `SymbolId`: `UNDEFINED`, or any number. `MsgSymbol::Id` is the type
that each takes. It costs nothing: the same instructions ([benchmarks](benchmarks.md#typed-publishers)).

A `SymbolId` doesn't compile; one from `get_index()` is made an ID of its table explicitly,
`SymbolIdOf::new(stocks.get_index(&key)?)`:

```rust,compile_fail
# use nodenative::{Dispatcher, MainSymbol, SymbolId, message, symbol};
# #[message("md.Book", version = 1)]
# struct BookMsg { bid: i64 }
# #[symbol("ms.Stock", version = 1)]
# struct StockSym { #[parent] h: MainSymbol, lot: u64 }
let book = Dispatcher::of::<BookMsg>("Book", &[])?;
let publisher = book.publisher::<BookMsg, StockSym>(None)?;
publisher.publish(SymbolId(7), &BookMsg { bid: 1 })?; // expected `SymbolIdOf<StockSym>`
# Ok::<(), Box<dyn std::error::Error>>(())
```

Nor does the ID of another table, or of another level of this one:

```rust,compile_fail
# use nodenative::{Dispatcher, MainSymbol, SymbolId, SymbolIdOf, message, symbol};
# #[message("md.Book", version = 1)]
# struct BookMsg { bid: i64 }
# #[symbol("ms.Stock", version = 1)]
# struct StockSym { #[parent] h: MainSymbol, lot: u64 }
let book = Dispatcher::of::<BookMsg>("Book", &[])?;
let publisher = book.publisher::<BookMsg, StockSym>(None)?;
let venue: SymbolIdOf<MainSymbol> = SymbolIdOf::new(SymbolId(7));
publisher.publish(venue, &BookMsg { bid: 1 })?; // expected `SymbolIdOf<StockSym>`
# Ok::<(), Box<dyn std::error::Error>>(())
```

Nor a handler that takes a `SymbolId` about a symbol type:

```rust,compile_fail
# use nodenative::{Dispatcher, MainSymbol, SymbolId, message, symbol};
# #[message("md.Book", version = 1)]
# struct BookMsg { bid: i64 }
# #[symbol("ms.Stock", version = 1)]
# struct StockSym { #[parent] h: MainSymbol, lot: u64 }
let book = Dispatcher::of::<BookMsg>("Book", &[])?;
book.subscribe::<BookMsg, StockSym>(None, |stock: SymbolId, _| println!("{stock}"))?; // takes `SymbolIdOf<StockSym>`
# Ok::<(), Box<dyn std::error::Error>>(())
```

The same, with the types of the table:

```rust
# use nodenative::{Dispatcher, MainSymbol, SymbolId, SymbolIdOf, message, symbol};
# #[message("md.Book", version = 1)]
# struct BookMsg { bid: i64 }
# #[symbol("ms.Stock", version = 1)]
# struct StockSym { #[parent] h: MainSymbol, lot: u64 }
let book = Dispatcher::of::<BookMsg>("Book", &[])?;
book.subscribe::<BookMsg, StockSym>(None, |stock: SymbolIdOf<StockSym>, _| println!("{}", stock.id))?;
let publisher = book.publisher::<BookMsg, StockSym>(None)?;
book.start()?;
publisher.publish(SymbolIdOf::new(SymbolId(7)), &BookMsg { bid: 1 })?;
# Ok::<(), Box<dyn std::error::Error>>(())
```

After `init`, the start checks each message name, and fails with every name whose nodes don't fit together:

- The symbol types of a name are levels of one hierarchy, any version: a publisher of `StockSym` and a subscriber of
  `MainSymbol`, its parent, fit; `StockSym` and `FutureSym`, neither the parent of the other, don't. A level or a
  version is only how a node reads the symbols: an ID is the same symbol in all of them.
- The most derived type has one table, its own or the only table derived from it. A type that has a table of its own,
  and a node that holds a table (from its config), name that one: with the tables `main` and `ms.Stock`, a subscriber
  of `MainSymbol` reads `main`, and doesn't fit a publisher of `StockSym`.
- A name is about symbols or about none: `NoSymbol` and a symbol type don't fit.

```text
the publishers, subscribers and readers of these messages name symbols that don't fit together, one table (any of its
levels and versions) or NoSymbol:
  Book: ms.Stock for publisher feed; ms.Future for subscriber watch
  Status: none for publisher status; ms.Stock for subscriber statusWatch
```

Readers name their symbols too: `ctx.lvc::<QuoteMsg, StockSym>("Quotes")` on an [LVC](lvc.md), and
`engine.lvc_reader::<QuoteMsg, StockSym>("Quotes")` outside the nodes. The nodes of the config that carry or bridge many
names take the table of their `symbols` param, and also the names about no symbol, whose messages share a key: the
ThrottleDisruptor and ConflatedDisruptor, the LVC, the network nodes, MsgPrinter and the HTTP plugins. Without `symbols`
they take any. Such a node gives `MsgSymbols::table_or_any(store.as_ref())` to `ctx.ring()` or `ctx.raw_publishers()`.
An entry of `messages` in the config can name the type too, `{ name: Book, type: md.Book, symbols: ms.Stock }`, or
`symbols: none`.

## Pollers

A node that does more than handle messages, e.g. reads a socket, gets called in each turn of its thread, from the end of
the start until the stop:

```rust,ignore
fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
    ctx.poll(Self::read);
    ...
}

fn read(&self) -> bool {
    // read what is there without blocking, publish it, return whether there was something
}
```

A poller must not block: the messages of the other nodes of its thread wait meanwhile. What a thread does when nothing
had anything to do is in [Threads](threads.md#waiting): one that sleeps runs the pollers every `interval`, and wakes
sooner for the sockets that its nodes watch, and for their wakers.

A node that knows when it has work says so with `poll_due`: its sockets, wakers and [ring](#rings-of-nodes) bring the
rest of its work, and `due` gives the time of its next timer, `None` without one. A thread that sleeps then runs the
poller at that time, not every `interval`: an idle node costs nothing until its timer. The thread asks `due` each time
before it sleeps, after the poller ran, so a timer that the poller handled must have moved on, or the thread doesn't
sleep.

```rust,ignore
ctx.poll_due(Self::step, Self::next_timer);

fn next_timer(&self) -> Option<Instant> {
    Some(self.last_send.get() + self.heartbeat) // the next heartbeat; the sockets wake the thread for the rest
}
```

The [network nodes](network.md) do this: their heartbeats, announcements, timeouts, the next attempts to connect and
the timers of QUIC wake the thread, at their time. So do the MsgPrinter, whose ring wakes it, the
[LatencyMonitor](latency.md#the-monitor), whose rounds are its timer, and the HTTP plugins MsgPublisher and
MsgSubscriber, which the requests and the ring wake ([http](http.md#writing-a-plugin)). The
[SymbolPublisher](symbols.md#changes-of-a-table-symbolpublisher) polls every `interval`: nothing wakes it for the
changes of its table.

```rust,ignore
let watcher = ctx.watcher();                                   // on the thread of the node
let socket = watcher.watch(socket, Interest::Read)?;          // a Watched<UdpSocket>, non-blocking
socket.set_interest(Interest::ReadWrite)?;                    // while there is something to send
if socket.ready() { /* ... */ }                                // the poller reported it since the last call
let waker = ctx.waker();                                       // Send: for another thread
waker.wake();                                                  // after it gave the node work
```

A `Watched` owns its socket and derefs to it; dropped, or given back by `into_inner()`, the socket is no longer
watched. Watch for `Write` only while there is something to send: a connected socket can send most of the time, and
wakes the thread each time. `ready()` says whether the poller reported the socket since the last call: a node with many
sockets, such as the TcpPublisher with its listener and its subscribers, looks at the others only when one is ready.

Only a thread whose `wait` is `sleep` puts the sockets in its poller. A thread that spins or yields never waits there,
and the system would mark a socket in it each time data comes: a round trip through a relay took 0.4 µs more on macOS
([benchmarks](benchmarks.md#tcp-nodes-that-watch-their-sockets)). There, `ready()` is false and `set_interest` does
nothing; `engine.sleeps(thread).watched` counts the sockets in the poller.

## Rings of nodes

A node that takes messages of any type off the hot path, such as the [TcpPublisher](network.md), asks for a ring of its
own with `ctx.ring(messages, capacity, symbols)`: `messages` are names or regular expressions between slashes, as for a
Disruptor. At the start, each thread that publishes one of these names gets a publisher of the ring, which writes the
message into it before the other subscribers of the thread get it, and wakes the node's thread if it sleeps. The node
takes the reading end with
`ring.take()` in `pre_start_receive`, and reads it in a `poll_input` poller, which runs from `start_receive` on: other
nodes may publish in their `start_publish`, and a ring that nobody reads would make them wait.

A frame of the ring has the index of its name in `RingStart::messages` as its kind, then the symbol (8 bytes) and the
record, with its arrays compacted. The start fails if no name with a publisher matches, or if the node's thread publishes
one of them: when the ring is full, it would wait for itself.

## Shared state

A node runs on one thread, given in the config: see [Threads](threads.md). It is shared by the engine and by the
dispatchers, so its methods get `&self`, and its state is in a `Cell` or a
`RefCell`. This is not a detail of the implementation: a handler that publishes calls other nodes, which can publish
back to the same node before the call returns. With `&mut self` there would be two mutable references to it. Don't hold
a borrow of a `RefCell` while you publish.

## Phases

The engine calls each phase on every node before the next phase, in the order of the config:

- `start()`: `init`, then the checks that every role is known, that every message name has a publisher, that its symbols
  fit together and that no subscriber is newer than a publisher of its thread ([versions](messages.md#versions)), the
  dispatchers start, `pre_start_receive`, `start_receive`, `pre_start_publish`, `start_publish`;
- `stop()`, in the reverse order: `pre_stop_publish`, `stop_publish`, `pre_stop_receive`, `stop_receive`.

So every node receives before any node publishes, and no node publishes once one stops receiving.

If a phase fails, `start()` stops the nodes and returns an error such as `node riskUS, init: ...`. A node then gets the
stop phases of each side whose `pre_start` phase it was called with. `stop()` runs every phase even if one fails, and
returns the first error. Dropping the engine stops it.

## Registry and engine

The registry has the types a config can name:

```rust
use nodenative::{Engine, MainSymbol, Registry, config, message, register_message};

#[message("bool", version = 1)]
struct BoolMsg { value: u64 }
register_message!(BoolMsg); // and register_symbol!, register_node!

let mut engine = Engine::new(Registry::collect()?);
engine.configure(&config::parse_yaml("symbols: [{ type: main, capacity: 10 }]", "test.yaml")?)?;
engine.start()?;
let venues = engine.symbol_table::<MainSymbol>()?;
engine.stop()?;
# Ok::<(), Box<dyn std::error::Error>>(())
```

- `Registry::collect()` has what the `register_*!` macros registered, in all crates that are linked. The linker drops a
  crate that the program never names: write `use my_nodes as _;`.
- `Registry::new()` is empty but for `MainSymbol`: a test adds its types with `add_message::<M>()`,
  `add_symbol::<S>()`, `add_node::<N>("name")`, or `add_node_with(name, function)` for a node that needs more than its
  config.
- Types that don't fit together are errors: one ID with two names, a newer version that doesn't only add fields.
- `engine.node::<RiskNode>("riskUS")` gives a node of the engine's thread to a test, `engine.with_node()` runs a
  function with a node of any thread, on its thread.
