# Messages

A message is a [record](records.md) that nodes send to each other, declared with `#[message]`.

## Message names

Messages have names. Several names can have the same type: `TradingStatus` and `ConnectionStatus` are both a `BoolMsg`.
One name has one type, one version, the capacities of its arrays, and one `Dispatcher`, which the config, the publishers
and the subscribers of the name share. The first of them creates it.

- The version is the one of the config, or the newest registered. A publisher or subscriber of a newer version is
  refused: it would read fields that nobody sets.
- Each publisher gives the capacities it needs, and each array gets the largest. A message with more elements is
  refused.
- `Display` shows the graph: `Trades (md.Trade v1): published by feed; subscribed by book, risk`.

## Publish and subscribe

Nodes do it through their [context](nodes.md). Without an engine, e.g. in a test:

```rust
use nodenative::{Dispatcher, MainSymbol, SymbolId, SymbolIdOf, message};

#[message("bool", version = 1)]
struct BoolMsg { value: u64 }

let trading = Dispatcher::of::<BoolMsg>("TradingStatus", &[])?;
trading.subscribe::<_, MainSymbol>(None, |venue, status: &BoolMsg| println!("{}: {}", venue.id, status.value))?;
let publisher = trading.publisher::<BoolMsg, MainSymbol>(None)?;
trading.start()?;

publisher.publish(SymbolIdOf::new(SymbolId(7)), &BoolMsg { value: 1 })?;
# Ok::<(), Box<dyn std::error::Error>>(())
```

- Subscribers and publishers are added before `start()`, which checks the versions and the symbols, and allocates
  everything.
- Each names the symbol type of the messages (`MainSymbol`), or `NoSymbol` for messages about no symbol. They must name
  one hierarchy, any of its levels and versions, or all `NoSymbol`: see
  [Symbols of a message](nodes.md#symbols-of-a-message). `subscribe_raw()` and `raw_publisher()` take a `MsgSymbols`;
  `subscribe_forward()` and `relay_publisher()` take any.
- `publish()` calls the subscribers before it returns, in the order they were added. It doesn't allocate or lock.
- A message is published with the symbol it is about, or `SymbolId::UNDEFINED`. A `Publisher<BoolMsg, MainSymbol>`
  takes a `BoolMsg` and a `SymbolIdOf<MainSymbol>`, and the handlers get the symbol as `SymbolIdOf` of their type,
  checked by the compiler ([Symbols of a message](nodes.md#symbols-of-a-message)).
- Handlers are `Fn`, not `FnMut`: a handler may publish, and get another message before that returns. State is in a
  `Cell` or `RefCell`.
- `subscribe_raw()` gets the bytes of any type, for nodes that record or forward messages.

A dispatcher and what belongs to it stay on one thread: they are not `Send`, so the compiler checks it.

## Versions

A `Publisher<M, S>` publishes the version `M`, and each subscriber gets its own:

- the publisher's version is the same or newer: a reference to the message itself, without copy;
- older: a copy whose new fields get their defaults, in memory allocated by `start()`, then the `upgrade()` of the
  subscriber's struct if it has one ([records](records.md#versions)). A handler that publishes again gets its own
  memory, up to 4 levels deep, then `PublishError::TooDeep`.

A subscriber may not be newer than a publisher of its thread: when both are built with their structs (`publisher::<M,
S>()`, `subscribe::<M, S>()`), the start fails, since the publisher would never set the new fields:

```text
message Orders: subscriber risk reads trading.Order version 2 (32 bytes), newer than publisher feed, trading.Order
version 1 (24 bytes): nothing would set its new fields
```

Older messages come from other processes, through the nodes that bridge them (the TCP and UDP subscribers), which
convert them with the defaults and the `upgrade()` of the local struct. The nodes that carry messages for others
(Disruptor nodes, LVC, the network publishers, MsgPrinter, the HTTP plugins) subscribe with `subscribe_raw()` or
`subscribe_forward()`, in the version of the name, and get the older messages converted. The version of the name is the
newest one the process knows: the slots of a ring and the cells of an LVC have its size, so the subscribers of other
threads and the readers of an LVC are never newer than what they read.

## How publish() is fast

`start()` builds one route for each version that is published: a list with a function pointer, its data and "copy or
not" for each subscriber. A `Publisher` points to its route.

```text
Publisher ──> Route { info, targets: [ {call, data, convert}, ... ], capacities, scratch }
                                          │     └──> the handler: Rc<node> and the method
                                          └──> code made for this message type and handler
```

- The type is checked when the publisher is created, not for each message.
- A function pointer and its data instead of `Box<dyn Fn>` saves the load of the vtable.
- The list is in a `RefCell`, borrowed while its handlers run: two additions on memory that is in the cache anyway. It
  makes dropping an engine safe, even in one of its own handlers.

One `publish()` takes about 5 ns to one subscriber and 10 ns to four, as in C++
([benchmarks](benchmarks.md#dispatcher)).
