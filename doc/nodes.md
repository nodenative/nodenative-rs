# Nodes

A node is a part of an application: a feed handler, an order book, a risk check. The engine creates the nodes the
config lists.

```rust
use std::cell::Cell;
use nodenative::{Node, NodeContext, NodeResult, Publisher, SymbolId, message, register_node};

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
    position: Publisher<PositionMsg>,
}

impl Node for RiskNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe(&ctx.subscribe_name("trades", "Trades")?, Self::on_trade)?;
        let position = ctx.publisher(&ctx.publish_name("position", None)?, &[])?;
        Ok(Self { params: ctx.params()?, qty: Cell::new(0), position })
    }
}

impl RiskNode {
    fn on_trade(&self, symbol: SymbolId, trade: &TradeMsg) {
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
| `publisher::<M>(name, capacities)` | a `Publisher<M>`, with the capacities the node needs for each array |
| `subscribe(name, Self::method)` | calls the method for each message; a closure works too |
| `symbol_table::<S>()` | a [symbol table](symbols.md) of the config |
| `poll(Self::method)` | calls the method in each turn of the thread, see [Pollers](#pollers) |
| `poll_input(Self::method)` | the same, from `start_receive` on, to read the node's ring |
| `ring(messages, capacity)` | a ring that brings the node the messages of these names from every thread, see [Rings of nodes](#rings-of-nodes) |
| `raw_publisher(name, info, capacities)` | a publisher of a type that the node finds in `registry()` when it runs |

It only exists in `new()`, `init()` and `on_message_name()`, so nothing can be added once the engine runs.

`on_message_name()` tells every node about every message name that has a publisher, whatever the order of the config. A
node that handles any message, e.g. to record them, subscribes there with `ctx.subscribe_raw(message, ...)`.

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
had anything to do is in [Threads](threads.md#waiting).

## Rings of nodes

A node that takes messages of any type off the hot path, such as the [TcpPublisher](network.md), asks for a ring of its
own with `ctx.ring(messages, capacity)`: `messages` are names or regular expressions between slashes, as for a
Disruptor. At the start, each thread that publishes one of these names gets a publisher of the ring, which writes the
message into it before the other subscribers of the thread get it. The node takes the reading end with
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

- `start()`: `init`, then the checks that every role is known and every message name has a publisher, the dispatchers
  start, `pre_start_receive`, `start_receive`, `pre_start_publish`, `start_publish`;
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
