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
- `get_index()` of a known symbol with a key no longer than every symbol filled fills nothing, without a look at the
  symbol: a table whose nodes all add at one level pays nothing. A key longer than the identity compares its other
  fields with the symbol's. `find()` fills and compares nothing.

## Symbols from other processes

An ID is an index in the table of one process. Between processes, a symbol goes with its record, and the other process
finds it in its own table by its identity: `SymbolStore::intern_received`, which the TcpSubscriber uses (see
[Network](network.md#symbols)). The record may be of another version, as for messages: the fields of an older version
are not filled, and a later key fills them. A symbol goes with the bytes that its table filled, and goes again once a
node filled more ([Network](network.md#symbols)).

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
| A fill writes the fields of a level in place: `at(id)` gives a reference to fields that may change, read them once `filled(id)` is true | A fill writes a new version of the symbol: a reference keeps the values it had, a later `at(id)` has the new ones | Rust allows no reference to bytes that another thread writes. A version costs a slot, once per symbol and level filled after its add; `get()` loads a pointer more |
| A key with other values for filled fields keeps the first ones without a word ([nodenative#65](https://github.com/nodenative/nodenative/issues/65)) | It keeps them, and logs a warning, once per symbol and level | Two nodes that disagree on a symbol learn it |
