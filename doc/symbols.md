# Symbols

A symbol is a [record](records.md) kept for the whole run, e.g. an instrument or a venue, declared with `#[symbol]`.
The engine has one table for each symbol type of the config. `get_index()` gives the `SymbolId` of a symbol: a new one
the first time, then always the same. A message carries the ID of its symbol, and its publishers and subscribers name
the symbol type: `ctx.publisher::<BookMsg, StockSym>` (see [Symbols of a message](nodes.md#symbols-of-a-message)).

```rust
use std::sync::Arc;
use nodenative::{MainSymbol, Record, SymbolStore, SymbolTable, symbol};

#[symbol("equity.Stock", version = 1)]
struct StockSym {
    #[parent]
    h: MainSymbol,
    currency: u32,
    lot_size: u32,
}

// The engine does this from the config: { type: equity.Stock, capacity: 5000 }
let store = Arc::new(SymbolStore::new(StockSym::INFO, 5000, &[])?);
let stocks = SymbolTable::<StockSym>::new(store.clone())?;
let aapl = stocks.get_index(&StockSym { h: MainSymbol::new("AAPL")?, currency: 840, lot_size: 1 })?;
assert_eq!(stocks.at(aapl).currency, 840);

// The same table, for a node that only needs names
let names = SymbolTable::<MainSymbol>::new(store)?;
assert_eq!(names.find(&MainSymbol::new("AAPL")?), Some(aapl));
# Ok::<(), Box<dyn std::error::Error>>(())
```

## Base and derived symbols

A symbol adds attributes to its parent, the first field, marked with `#[parent]`. `MainSymbol`, a name of up to 64
bytes, is the usual base. Applications can write others, and derive on several levels.

- What tells symbols apart is the `Eq` and `Hash` of the base. A symbol with a parent uses those of the parent, or its
  own with `#[symbol("...", version = 1, own_identity)]`.
- A table can be seen as its type, as a parent, or as an older version of them. A view that is newer than the table, or
  tells symbols apart in another way, is refused.
- `ctx.symbol_table::<MainSymbol>()` takes the table of `MainSymbol` if the config has one, otherwise the only table
  derived from it.
- One type of a hierarchy can declare arrays (`arrays(...)`); types derived from it say `inherit_arrays`. Such symbols
  are seen as `Flex<T>`, and `maxDims` in the config gives the capacities.

## Filling the levels

Nodes know a symbol at different levels: a feed that has only names adds `AAPL 150C` through the `MainSymbol` view, a
node that knows stocks gives its currency and lot size, an option pricer its strike. They get the same ID, and each
fills the fields of its level:

```rust
use std::sync::Arc;
use nodenative::{MainSymbol, Record, SymbolStore, SymbolTable, symbol};

#[symbol("equity.Stock", version = 1)]
struct StockSym {
    #[parent]
    h: MainSymbol,
    currency: u32,
    lot_size: u32,
}

#[symbol("equity.Option", version = 1)]
struct OptionSym {
    #[parent]
    h: StockSym,
    strike: i64,
}

let store = Arc::new(SymbolStore::new(OptionSym::INFO, 5000, &[])?);
let names = SymbolTable::<MainSymbol>::new(store.clone())?;
let stocks = SymbolTable::<StockSym>::new(store.clone())?;
let options = SymbolTable::<OptionSym>::new(store)?;

let id = names.get_index(&MainSymbol::new("AAPL 150C")?)?; // the feed: the name only
assert!(!stocks.filled(id)); // currency and lot_size are 0
let stock = StockSym { h: MainSymbol::new("AAPL 150C")?, currency: 840, lot_size: 100 };
assert_eq!(stocks.get_index(&stock)?, id);
assert_eq!(options.get_index(&OptionSym { h: stock, strike: 150 })?, id);
assert_eq!((options.at(id).h.currency, options.at(id).strike), (840, 150));
# Ok::<(), Box<dyn std::error::Error>>(())
```

- A parent is the first field, and a version adds fields at the end: each level, and each newer version, is a longer
  start of the struct. The table keeps for each symbol the bytes that keys filled: `store().filled(id)`.
- `get_index()` with a longer key fills the rest, once. A later key with other values for filled fields keeps the
  first ones, and the table logs a warning, once per symbol and level. The arrays are not filled this way: the thread
  that adds a symbol fills them, with `get_index_with()`.
- `filled(id)` of a view is true when the fields of its type are filled. Until then they read 0.
- A fill writes a new version of the symbol, a copy of the last one with the new fields, and publishes it. A
  reference to the symbol keeps the values it had; a later `at(id)` or `get(id)` has the new ones. The versions that
  fills replaced stay until the table goes: a copy of the slot, once per symbol and level filled after the add.
- The version of a symbol that nothing filled is its slot, so the store keeps pointers into its slots. They are raw
  words, not a `Box`: a store can move (into an `Arc`, a `Vec`) after it has symbols, and its pointers stay valid.
- `get_index()` of a known symbol with a key no longer than every symbol filled fills nothing, without a look at the
  symbol: a table whose nodes all add at one level pays nothing. A key longer than the identity compares its other
  fields with the symbol's. `find()` fills and compares nothing.

## A symbol in a field: SymbolIdOf

A message can name a symbol of another table without carrying its fields: an order names the parameters it was sent
with, kept once in their own table.

```rust
use std::sync::Arc;
use nodenative::{MainSymbol, Record, SymbolIdOf, SymbolStore, SymbolTable, message, symbol, text};

#[symbol("risk.Flow", version = 1)]
struct RiskFlowSym {
    #[parent]
    h: MainSymbol,
    max_qty: i64,
}

#[message("trading.OrderRequest", version = 1)]
struct OrderRequestMsg {
    order_id: u64,
    risk_flow: SymbolIdOf<RiskFlowSym>,
}

let flows = SymbolTable::<RiskFlowSym>::new(Arc::new(SymbolStore::new(RiskFlowSym::INFO, 16, &[])?))?;
let slow = flows.get_index(&RiskFlowSym { h: MainSymbol::new("slow")?, max_qty: 100 })?;
let request = OrderRequestMsg { order_id: 7, risk_flow: SymbolIdOf::new(slow) };
assert_eq!(flows.get(request.risk_flow.id).map(|flow| flow.max_qty), Some(100)); // None for UNDEFINED

assert_eq!(request.to_json(), r#"{"order_id":7,"risk_flow":0}"#);
// The tables of an engine: engine.symbol_tables(), or ctx.symbol_tables() in a node
let tables = vec![flows.store().clone()];
let json = text::to_json(OrderRequestMsg::INFO, request.raw().bytes(), Some(&tables));
assert_eq!(json, r#"{"order_id":7,"risk_flow":"slow"}"#);
# Ok::<(), Box<dyn std::error::Error>>(())
```

- `SymbolIdOf<T>` is 8 bytes: the ID of the symbol, in `id`. It is made from a `SymbolId` (`SymbolIdOf::new(id)`),
  and compared with another of its type. `SymbolId::UNDEFINED` by default, also in a field that an older version of the
  message doesn't have, when the message is converted ([versions](records.md#versions)); a record made from bytes has
  their value, as its other fields: 0 in a zeroed record. A symbol can name its own table.
- The symbol is in the table of `T`, or in the only table of a type derived from `T`, as for `symbol_table::<T>()`.
  Its fields are filled once ([filling the levels](#filling-the-levels)): other parameters are another symbol, and the
  messages sent before keep naming the first one.
- In the text forms ([text](text.md#fields): JSON, CSV, pretty print) it is the text of the symbol, its name (or its ID,
  in a table told apart by another type than `MainSymbol`), when they have the tables of the engine. The HTTP plugins,
  the MsgPrinter and the symbols of the config's tables pass them. Read back, a name is looked up, never added; a
  number is an ID. Without the tables, `to_json()` and the others write the ID. `SymbolId::UNDEFINED` is `null` in
  JSON, an empty cell in a CSV, `undefined` in a pretty print.
- A table of the config names the symbols of the tables before it by their text
  ([tables](tables.md#symbols-from-a-table)): options name their underlying stock, from a table loaded after the
  stocks.
- An ID is one of its process: between processes, the network nodes with `symbols` send the symbols that a field
  names, and the subscriber writes its own IDs ([network](network.md#symbolidof-fields)).

## Changes of a table: SymbolPublisher

A `SymbolPublisher` node publishes the symbols of a table as messages, for the nodes that keep them elsewhere: an
HttpServer's subscriber shows them in a browser ([HTTP](http.md)), a TcpPublisher sends them to another process.

```yaml
nodes:
  - type: SymbolPublisher
    name: flowChanges
    thread: symbols                   # required: it reads the changes of the table and publishes on it
    params:
      symbols: risk.Flow              # the table, by its type or the type of a level
      message: Flows                  # the message name
```

- The message has the type of the table (its version), and is about the symbol itself: its `SymbolId` is the
  symbol's, so nodes that keep the latest message of each symbol keep one per symbol.
- Each symbol comes when it is added, then again each time more of its levels are filled; first the symbols in the
  table at the start. The latest message of a symbol has everything filled; the fields not filled yet are 0.
- The message has the arrays of the symbol: a version of a symbol, arrays included, is complete before others see it.
- Nothing wakes the node's thread for a change: it comes at the next turn of the thread, after its `wait`. The threads
  that add and fill symbols don't wait for it.
- `published()` counts the messages, `rescans()` the times the node fell behind the log (below).

The table keeps a log of its changes: the ID of each symbol added or filled, in a ring of the last 4096
(`SymbolStore::CHANGE_LOG_SIZE`), written under the mutex that adds and fills take anyway. Lookups don't see it. A
reader, `SymbolChanges`, takes no lock:

```rust
use std::sync::Arc;
use nodenative::{MainSymbol, Record, SymbolChanges, SymbolStore, SymbolTable};

let store = Arc::new(SymbolStore::new(MainSymbol::INFO, 16, &[])?);
let names = SymbolTable::<MainSymbol>::new(store.clone())?;
names.get_index(&MainSymbol::new("AAPL")?)?;
let mut changes = SymbolChanges::new(store); // on one thread: first the symbols in the table now
names.get_index(&MainSymbol::new("MSFT")?)?;
let mut seen = Vec::new();
changes.poll(256, |change| {
    let symbol = names.at(change.id); // its last version: what is filled, and its arrays
    seen.push((symbol.name().into_owned(), change.filled)); // filled: bytes of the struct, 64 for a MainSymbol
});
assert_eq!(seen, [("AAPL".to_string(), 64), ("MSFT".to_string(), 64)]);
# Ok::<(), Box<dyn std::error::Error>>(())
```

- `poll()` gives a symbol once per change it sees: two fills between polls come as one, with the larger filled size.
- A change writes its entry, then the symbol or its fill, then the count of changes, after which readers read the
  entry. A reader that falls more than the ring behind, or that reads an entry while a later change takes its place,
  reads the whole table again (`rescans()`): it gets each symbol that changed meanwhile, as it is now. Only how many
  steps a symbol took is lost.
- An add or a fill costs 0.3 ns more for its entry, within the noise; a lookup costs nothing more
  ([benchmarks](benchmarks.md#the-log-of-changes)).

## Symbols from messages: SymbolSubscriber

A `SymbolSubscriber` node does the reverse: it adds the symbols of a message name to a table. They come from elsewhere:
the SymbolPublisher of another process, through a TcpSubscriber, or JSON posted to an HttpServer's MsgPublisher.

```yaml
nodes:
  - type: SymbolSubscriber
    name: flows
    params:
      symbols: risk.Flow              # the table it fills, by its type or the type of a level
      message: Flows                  # the message name, whose type is a level or a version of the table's type
```

- A message whose type is a symbol type is a symbol. Each one is added as a key of `get_index()`, with the arrays of a
  new symbol, or fills the levels that its symbol didn't fill. The `SymbolId` of the message is not read.
- Where the config names the type of the messages of a name (`messages:` of the network subscribers and of the
  MsgPublisher plugin), it may name a symbol type: `Registry::message_or_symbol`.
- A level whose fields are all 0, after the identity, is not filled. The SymbolPublisher writes 0 in the levels that a
  symbol didn't fill: a later message fills them. A level not filled reads as 0 anyway.
- The fields of a symbol are filled once. A message with other values for fields that its symbol filled changes
  nothing, not even the levels that the symbol didn't fill: it is counted in `dropped()`, and logged once per symbol
  and level, as a `get_index()` with other values. Values that change belong in messages, which an [LVC](lvc.md)
  keeps.
- It has no thread: a message is added on the thread that publishes it, as an LVC keeps it. A message that a thread
  takes from a ring is not added again there.
- The start fails if the message name has no publisher, or has a type that is not a level of the table's type, or
  that tells symbols apart with another type.
- The engine gives it: `engine.symbol_subscriber("flows")`. It counts `received()`, `dropped()`, and `refused()`, the
  messages of a new symbol when the table was full.

The store adds them with `intern_received_if_same()`: `intern_received()`, but a record that differs from what its
symbol filled fills nothing, and says so. It looks again under the lock before a fill, and when another thread added
the symbol meanwhile.

```rust
use nodenative::{Interned, MainSymbol, Record, SymbolStore, symbol};

#[symbol("equity.Stock", version = 1)]
struct StockSym {
    #[parent]
    h: MainSymbol,
    currency: u32,
    lot_size: u32,
}

let store = SymbolStore::new(StockSym::INFO, 16, &[])?;
let (size, mut key) = (StockSym::INFO.size, Vec::new());
let vod = StockSym { h: MainSymbol::new("VOD")?, currency: 826, lot_size: 100 };
let added = store.intern_received_if_same(size, size, bytemuck::bytes_of(&vod), &mut key)?;
assert!(!added.differs);
let other = StockSym { currency: 840, ..vod };
let found = store.intern_received_if_same(size, size, bytemuck::bytes_of(&other), &mut key)?;
assert_eq!(found, Interned { id: added.id, differs: true });
# Ok::<(), Box<dyn std::error::Error>>(())
```

`get_index()` and `intern_received()` are no slower for it
([benchmarks](benchmarks.md#symbols-filled-once)).

## Symbols from other processes

An ID is an index in the table of one process. Between processes, a symbol goes with its record, and the other process
finds it in its own table by its identity: `SymbolStore::intern_received`, which the TcpSubscriber uses (see
[Network](network.md#symbols)). The record may be of another version, as for messages: the fields of an older version
are not filled, and a later key fills them. A symbol goes with the bytes that its table filled, and goes again once a
node filled more ([Network](network.md#symbols)).

The other process's table can be of another level of the hierarchy: an option table there, a stock table here, or
the other way round. Every level and every version is a start of the struct, so the table reads the start that both
have: the struct of the most detailed type of both hierarchies, in the smaller of the two versions
(`RecordInfo::common_prefix`).

| The other's table | This table | Filled here |
|---|---|---|
| `OptionSym` | `StockSym` | the stock's fields; the strike is dropped |
| `StockSym` | `OptionSym` | the stock's fields; the strike is 0 until a `get_index()` here fills it |
| `OptionSym` | `FutureSym` | the name: siblings have their parent in common |

```rust
use nodenative::{MainSymbol, Record, symbol};

#[symbol("equity.Stock", version = 1)]
struct StockSym {
    #[parent]
    h: MainSymbol,
    currency: u32,
    lot_size: u32,
}

#[symbol("equity.Option", version = 1)]
struct OptionSym {
    #[parent]
    h: StockSym,
    strike: i64,
}

// What a process with a table of options sends: the levels of its type, and the one that tells symbols apart
let levels = OptionSym::INFO.symbol_levels();
let identity = levels[OptionSym::INFO.identity_level() as usize].type_id;
assert_eq!(identity, MainSymbol::INFO.id);
// A table of stocks reads the stock's struct of each option
assert_eq!(StockSym::INFO.common_prefix(&levels, Some(identity)), size_of::<StockSym>() as u32);
```

- Only what the other table filled comes, and what it fills later follows ([Network](network.md#symbols)).
- The arrays come with the struct of the type that declares them, or of a type derived from it: a parent's struct has
  no descriptors.
- Both tables tell symbols apart with the same type: a table of `TickerSym`, whose identity has the exchange too,
  doesn't read a table of `MainSymbol`, nor the other way round. It would merge symbols that the other keeps apart.
- A publisher gives the levels of its table in its Hello. From an older one, the type of each symbol alone: read if
  it is the type of this table or one of its parents.

Code that has only the bytes of a symbol finds its identity in `RecordInfo::key`, a `SymbolKey` that `#[symbol]` makes:
the `Hash` and `Eq` of the identity, as functions of the bytes. Its hash is the one of `SymbolTable`, so a symbol added
from bytes is found by `get_index()` and `find()`, and the other way around.

## Threads

Any thread can use a table, and it is allocated once.

- Looking up a symbol that is there takes no lock: the index never grows, and an entry gets its ID (release) after its
  symbol is written. A find takes about 33 ns in a table of 10000 symbols, also on 4 threads at once
  ([benchmarks](benchmarks.md#symbols)).
- Adding a symbol takes a mutex, which only the threads that add symbols wait for.
- A version of a symbol doesn't change once others can see it: a fill makes a new one. `get_index_with(key, |symbol|
  ...)` completes a new symbol, e.g. its arrays, before others can see it.

`get_index()` returns `TableFull` when the table has as many symbols as its capacity.

## Different from the C++ version

| C++ | Rust | Why |
|---|---|---|
| `RiskFlowSym::Id`, which `NN_FIELDS` declares: a `SymbolIdOf<RiskFlowSym>` | `SymbolIdOf<RiskFlowSym>` | Rust has no associated types in an inherent `impl` yet |
| The text forms take `const SymbolTables *tables = nullptr` | They take `tables: Option<&dyn SymbolTables>`; the methods of `Record` (`to_json()`...) write IDs | Rust has no default arguments |
| `SymbolTables::find` gives a pointer to the table | It gives an `Arc<SymbolStore>` | The engine's tables are behind a lock, and nodes keep them on their threads |
| A fill writes the fields of a level in place: `at(id)` gives a reference to fields that may change, read them once `filled(id)` is true | A fill writes a new version of the symbol: a reference keeps the values it had, a later `at(id)` has the new ones | Rust allows no reference to bytes that another thread writes. A version costs a slot, once per symbol and level filled after its add; `get()` loads a pointer more |
| The SymbolPublisher's message has empty arrays: the thread that adds a symbol fills them after the symbol has its ID | It has the symbol's arrays | A symbol, arrays included, is complete before its ID is visible (`get_index_with`) |
| `SymbolChanges::poll(std::span<SymbolChange> out)` fills `out` | `poll(max, \|change\| ...)` calls a closure, as the readers of rings do | No buffer to keep: the closure publishes |
| ShmSubscriber and an LVC with `from` read the levels of a table in shared memory too | The network nodes only | The segments of the tables have their levels ([shared memory](shm.md#symbol-tables)); the nodes that read them come later |
| A key with other values for filled fields keeps the first ones, logs a warning once per symbol and size of the key, and counts them in `SymbolStore::kept()` | It logs once per symbol and level, and has no count | The SymbolSubscriber counts its messages that differ, in `dropped()` |
| `SymbolSubscriberNode` is a node: `engine.findNode("flows")` | It is the engine's, as the LVCs: `engine.symbol_subscriber("flows")` | A node lives on one thread; this one adds symbols on every thread that publishes the name |
| Its counters are atomics that the threads that publish add to | Each thread has its own, on its own cache line; the node adds them up | The threads that publish don't share a line, and a thread counts without a locked add |
| `internRecordIfSame(record, fixedSize, filled, key, bool &differs)` | `intern_received_if_same(from_size, filled, record, key)` returns `Interned { id, differs }` | Rust returns the two results |
| `SymbolSubscriber: symbols is missing, the type of the table it fills` | ``missing field `symbols` ``, at the params | The errors of serde, as for the other nodes |
| The `tables:` of a PgSubscriber may name a symbol type | | Rust has no PostgreSQL nodes yet |
