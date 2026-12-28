# Records

Messages and symbols are records: structs of plain data, so that they can be copied, or cast from memory received from
the network or shared memory. They can have methods.

```rust
use nodenative::{Record, message};

#[message("trading.Order", version = 1)]
pub struct OrderMsg {
    pub order_id: u64,
    pub price: i64,
    pub qty: u32,
    pub _pad0: u32,
}

impl OrderMsg {
    pub fn notional(&self) -> i64 {
        self.price * i64::from(self.qty)
    }
}

assert_eq!(OrderMsg::INFO.to_string(), "trading.Order version 1 (24 bytes)");
```

The attribute makes the struct `#[repr(C)]`, `Copy` and [`Pod`](https://docs.rs/bytemuck), and describes it in a
`RecordInfo`, a constant. What it doesn't compile:

- padding bytes: add explicit fields (`_pad0`), so that no byte is undefined and the layout is the same everywhere;
- a field for which not every bit pattern is valid, such as `bool`, an enum or a reference: use `u8` or `u32`;
- an alignment above 8 bytes, a big endian CPU.

## IDs

The name is the type that configs use and logs show. The ID is computed from it at compile time, `RecordId::of("...")`:
the 64-bit FNV-1a hash. Every process computes the same, also the C++ version, so it can be sent with the data. The
registry refuses two names with the same ID.

## Versions

Several structs with the same name are versions of a type. A new version only adds fields at the end. A record copied
from an older version gets the defaults of the new fields: `#[default(...)]`, else 0, and `SymbolId::UNDEFINED` in a
[`SymbolIdOf`](symbols.md#a-symbol-in-a-field-symbolidof). `upgrade()` is optional, for what a default can't say, such
as a field computed from the older ones. It runs after the copy.

```rust
# use nodenative::{Record, message};
# #[message("trading.Order", version = 1)]
# struct OrderMsg { order_id: u64, price: i64, qty: u32, _pad0: u32 }
#[message("trading.Order", version = 2, upgrade)]
struct OrderV2Msg {
    order_id: u64,
    price: i64,
    qty: u32,
    _pad0: u32,
    #[default(1)]
    flags: u32, // new in version 2: a converted version 1 order gets 1
    _pad1: u32,
    notional: i64, // new in version 2
}

impl OrderV2Msg {
    fn upgrade(&mut self, from_version: u32) {
        self.notional = self.price * i64::from(self.qty); // a version 1 order, converted
    }
}
assert!(OrderV2Msg::INFO.reads_as(OrderMsg::INFO));
assert!(!OrderMsg::INFO.reads_as(OrderV2Msg::INFO));

let mut out = [0_u64; 5];
let order = OrderMsg { order_id: 7, price: 10, qty: 2, _pad0: 0 };
OrderV2Msg::INFO.convert_from(OrderMsg::INFO.size, 1, order.raw().bytes(), bytemuck::cast_slice_mut(&mut out));
let converted: &OrderV2Msg = bytemuck::from_bytes(bytemuck::cast_slice(&out));
assert_eq!((converted.order_id, converted.flags, converted.notional), (7, 1, 20));

let order = OrderV2Msg { order_id: 8, ..OrderV2Msg::DEFAULT }; // the defaults in the other fields
assert_eq!((order.qty, order.flags), (0, 1));
```

- A newer record is read as it is: an older reader sees the beginning of it.
- An older record is copied into the newer layout, the new fields with their defaults, then the `upgrade()` of the
  newer struct if it has one (`RecordInfo::convert_from`, `RecordInfo::defaults`, `RecordInfo::upgrade`). The new
  fields of the elements of an array too, with the defaults of the element's struct. A message with arrays has
  `fn upgrade(record: &mut Flex<Self>, from_version: u32)`: the arrays are in place, so it can set the new fields of
  their elements too.
- Each struct of the macros has `T::DEFAULT`, with the defaults of its fields: a struct in a field has its own. A
  default is a constant of the field's type. `#[derive(Default)]` doesn't read them: it gives 0, and `UNDEFINED` to a
  `SymbolIdOf`. `impl Default` can return `Self::DEFAULT`.
- A field whose name starts with `_` has no text form, and is 0 in `T::DEFAULT` without a `#[default(...)]`, also a
  `SymbolIdOf`.
- The records that the engine makes get the defaults too: `T::boxed()`, `RecordInfo::init_record`, the keys that a
  JSON text doesn't have (`from_json`, the HTTP MsgPublisher plugin), a null cell of a table (`RowReader`).
  `ArrayMut::push` takes the element: `Level { price: 10, ..Level::DEFAULT }`.
- The defaults are those of the reader's version, as `upgrade()` is. Symbols are not converted this way: the fields
  that a table hasn't filled yet stay 0 ([filling the levels](symbols.md#filling-the-levels)). The macros refuse a
  default in a symbol:

```rust,compile_fail
# use nodenative::{MainSymbol, symbol};
#[symbol("equity.Stock", version = 1)]
struct StockSym {
    #[parent]
    h: MainSymbol,
    #[default(100)] // the fields of a symbol have no default: those that its table hasn't filled are 0
    lot: u64,
}
```

A default has a value:

```rust,compile_fail
# use nodenative::message;
#[message("trading.Order", version = 2)]
struct OrderV2Msg {
    order_id: u64,
    #[default] // give the default of the field: #[default(1)]
    flags: u64,
}
```

### Different from the C++ version

| | C++ | Rust |
|---|---|---|
| The default of a field | Its member initializer, `uint32_t flags = 1;` | `#[default(1)]` |
| The struct with the defaults | `T{}`, kept in `RecordInfo::defaults` | `T::DEFAULT`, its bytes in `RecordInfo::defaults` |
| Defaults that are all 0 | Copied from `T{}` | `RecordInfo::defaults` is `None`: the new fields are filled with 0, as before |
| A `SymbolIdOf` field whose name starts with `_` | `UndefinedSymbol` | 0: the macros give the defaults of the fields with a text form |
| A default in a symbol | Allowed, not used by its table | Refused by the macros |
| A new element | `push()` gives it `E{}` | `push(element)` takes it: `..E::DEFAULT` |

## Flex

A record can have up to 8 arrays, whose sizes are chosen when it is created. The record is then a `Flex<T>`: the struct,
and after it the memory of the arrays, in one block.

```rust
use nodenative::{Flex, element, message};

#[element]
pub struct BookLevel { pub price: i64, pub qty: u64 }
#[element]
pub struct TradeItem { pub price: i64, pub qty: u32, pub side: u32 }

#[message("md.Book", version = 1, arrays(levels: BookLevel, trades: TradeItem))]
pub struct BookMsg {
    pub instrument_id: u64,
    pub seq: u64,
}

let mut book: Box<Flex<BookMsg>> = BookMsg::boxed(64, 256); // the capacities: one allocation
book.seq = 1;
book.array_mut(BookMsg::LEVELS).push(BookLevel { price: 100, qty: 5 })?;
for level in book.array(BookMsg::LEVELS) {
    println!("{} x {}", level.price, level.qty);
}
book.clear(); // for the next message
# Ok::<(), Box<dyn std::error::Error>>(())
```

### Is this Rust's flexible array?

C has flexible array members (`struct { int n; T items[]; }`). Rust has no feature of that name, up to 1.100, but it has
what is needed: the last field of a struct may have no size known at compile time.

```rust,ignore
#[repr(C)]
pub struct Flex<H> {
    header: H,
    tail: [u64],
}
```

`&Flex<BookMsg>` is a pointer and a length, 16 bytes. That is why it is better than the C++ way here: in Rust a
`&BookMsg` gives access to the bytes of the struct only, and reading an array after it through this reference is
undefined behavior. A `&Flex<BookMsg>` covers the arrays, so the compiler and
[Miri](https://github.com/rust-lang/miri) can check the accesses, and `Box`, `&mut` and slices work with it. The
pointer is made with `ptr::slice_from_raw_parts` and a cast, which are stable; only the nicer `ptr::from_raw_parts` is
not yet ([ptr_metadata](https://github.com/rust-lang/rust/issues/81513)).

A struct can have one such field, but a record has several arrays, and their elements can get new fields. So the
memory of all arrays is the one tail, and a descriptor for each array says where it is:

```rust
#[repr(C)]
struct Dim { offset: u32, count: u32, capacity: u32, elem_size: u32 }
```

The attribute adds the descriptors as the first field of a message, or after the parent of a symbol: at the same place
in all versions. It is the layout of the C++ version.

- `array()` steps with the element size of the writer, so an older reader can read newer elements. When both are the
  same version, `as_slice()` gives a `&[E]`.
- The descriptors are data, which may come from another process one day: `array()` checks that the array is inside the
  record before it gives access to it, once for each call, and panics if not. The dispatcher refuses such a message
  before (`PublishError::Invalid`).

## Text

`record.pretty()`, `to_json()`, `to_csv()` and `read_json()`, `read_csv()` write a record as text and read it back,
from the fields that the macros describe: see [Text](text.md).
