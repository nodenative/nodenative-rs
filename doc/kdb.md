# kdb+

The crate `nodenative-kdb` (the feature `kdb` of `nodenative`, on by default) speaks to kdb+. Today it has the IPC of
q: what q sends and receives on a connection, without a server. The link to a q process and the KdbPublisher and
KdbSubscriber nodes, which publish to tick.q and subscribe to it, come next. It is a port of the C++ `KdbIpc`
(`src/engine/KdbIpc.cpp`).

## The IPC of q

A message has a header of 8 bytes, then one object. The header says its byte order, its type (async, sync or
response), whether it is compressed, and its size. Only little endian: every machine q runs on is. A message is at
most 2 GiB, as q's capabilities up to 3 of the handshake allow.

```rust
use nodenative::kdb::ipc::{read_message, Attribute, MessageType, Type, Writer};

// .u.upd[`trade; (`AAPL`MSFT; 101.5 99.25)], as a publisher sends it to tick.q
let mut out = Vec::new();
let mut writer = Writer::new(&mut out);
writer.begin(MessageType::Async);
writer.list(3)?;
writer.chars(".u.upd")?;
writer.symbol("trade");
writer.list(2)?;
writer.symbols(2, Attribute::None)?;
writer.symbol_item("AAPL");
writer.symbol_item("MSFT");
let prices = writer.vector(Type::Float, 2, Attribute::None)?;
prices[..8].copy_from_slice(&101.5f64.to_le_bytes());
prices[8..].copy_from_slice(&99.25f64.to_le_bytes());
writer.end()?;
drop(writer);

// as a subscriber reads it: in place, every object checked first
let update = read_message(&out)?;
assert_eq!(update.ty(), Type::List);
let columns = update.objects().nth(2).unwrap();
let mut columns = columns.objects();
let syms: Vec<&[u8]> = columns.next().unwrap().symbols().collect();
assert_eq!(syms, [b"AAPL", b"MSFT"]);
let prices: Vec<f64> = columns.next().unwrap().items().collect();
assert_eq!(prices, [101.5, 99.25]);
# Ok::<(), nodenative::kdb::ipc::IpcError>(())
```

### Reading

`read_message()` checks the whole message before it gives its object: its header, then every object in it. A count,
a type or a size that doesn't fit, objects nested deeper than 256, a table that isn't a dict of symbols to columns of
one size: each is an `IpcError` that says what is wrong, as `q IPC: a count of -1 in an object of type 7`. Any bytes
give an object or an error, never a panic.

The items of a list are checked in one loop. A char vector, a string of a column of texts, needs no call of its own:
its type, attribute and size are tested in the loop, which keeps the rest of the message as a slice. A column of
4096 strings is checked in about 2 ns a string, as C++.

An `Object` is a view into the message: it copies nothing. Its accessors read what was checked.

| Method | Gives |
|---|---|
| `ty()`, `is_atom()`, `attribute()` | The type; an atom has the type of its vector, `-7` in the message is a long atom |
| `count()` | The count of q: items of a vector or a list, rows of a table, keys of a dict; 1 for the others |
| `at::<T>(i)`, `items::<T>()` | Item `i` of a vector of a fixed width, or all of them; an atom's value is its item 0 |
| `data()` | The bytes of the items of a vector of a fixed width |
| `text()` | The text of a symbol atom, an error, a char vector or atom, the source of a lambda |
| `symbols()` | The items of a symbol vector |
| `objects()` | The objects in it: the items of a list, the keys and values of a dict, the dict of a table... |
| `keys()`, `values()` | Of a dict: its keys and values. Of a table: its column names and its columns |
| `bytes()` | All its bytes in the message |

`T` has the width of an item: `i64` for a long, a timestamp or a timespan, `f64` for a float, `[u8; 16]` for a GUID.
Another width panics, as an item past the count does. Texts are bytes, `&[u8]`: q doesn't check that they are UTF-8.

`objects()` reads each object as it goes: the ones before the last are walked again to find their end, as in C++.
The last one ends with the object that holds it, so it isn't.

### Writing

A `Writer` writes messages at the end of a `Vec<u8>`: `begin()`, one object, `end()`. An object is written in its
order: the header of a list, then its objects; `dict()`, then the keys and the values; `table()`, then the column
names and a list of the columns. `vector()` gives the bytes of its items, zeros, to fill.

Until `end()` the vector is longer than what is written: it grows ahead with zeros, so that a small write is a copy.
`end()` sets the size of the message and cuts the vector to it. A writer dropped before `end()` takes the message
begun away, as an `end()` that fails does: the vector only holds whole messages.

| Refused | How |
|---|---|
| A count of more than 2^31 - 1 (`list`, `symbols`, `vector`, `chars`) | `IpcError` |
| A message of more than 2 GiB, at `end()` | `IpcError`, and the message is taken away |
| `atom()` of a value of another width than the type's, or of a type without one | panic: a bug of the caller |
| `vector()` of a type without a width (symbols, lists) | panic |

A symbol is cut at its first `'\0'`, which q's symbols can't have.

### Compression

q compresses the messages of more than 2000 bytes that go to another host. `compress()` does as q does, byte for
byte, and gives false when the message doesn't take half of its size or less: then q sends it as it is.
`uncompress()` checks what it expands: a message cut short, a copy of bytes not written yet or past the size, a size
above the maximum the caller gives.

The tests read every example of qPython's tests (the bytes of q for 118 expressions), write them back byte for byte,
and compress and expand q's compressed examples.

## Speed

Against C++ in [Benchmarks](benchmarks.md#kdb-ipc): writing a batch of trades, checking it and reading every value.

## Different from the C++ version

| C++ | Rust | Why |
|---|---|---|
| Throws `std::runtime_error` | `Result<_, IpcError>`, with the same texts | |
| `Writer::atom()` of another width throws `std::logic_error` | A panic | A bug of the caller, not of the data. |
| An attribute above 4 is read as an `Attribute` without a name | Refused: `an attribute of 5 in an object of type 7` | q has 5 attributes; a Rust enum holds only its values. |
| `at<T>(i)` reads `sizeof(T)` bytes at `i`, wherever they are | `at::<T>(i)` and `items::<T>()` panic for another width or an item past the count | Safe Rust reads only within the object. |
| `keys()` and `values()` of any object | Panic but for a dict or a table | As above. |
| `symbols()` of any object | Empty but for a symbol vector | As above. |
| `std::string_view` for texts | `&[u8]` | q's texts are bytes, not always UTF-8. |
| `vector()` gives a `std::byte*`, valid until the next write | `&mut [u8]` borrowed from the writer | The next write doesn't compile while it is held. |
| The `Writer` leaves a message begun in the string | It takes it away when dropped, or when `end()` fails | The vector holds whole messages only. |
| `Object` keeps its fields of 1 and 4 bytes as they are | Packed into two words of 8 bytes | A copy of an object reads it by words: fields written by smaller stores stall those loads. |
| The end of a symbol vector: the `'\0'` of 8 bytes counted by `std::popcount`, 12 instructions without `popcnt` | Summed by a multiply, 3 | Checking 4096 trades: 0.63 ns a row against 1.23. |
| `afterItem()` (`e388fb6`, branch kdb-subscriber) takes a string of a list without the check of its depth: a string 257 deep is read, any other object refused ([#122](https://github.com/nodenative/nodenative/issues/122)) | The loop checks the depth of a string, as `read()` does | Every object deeper than 256 is refused. |
| `uncompress()` also refuses a copy from `r >= s - 1` | A `debug_assert!` | The table of pairs holds only places before `s - 1`: it can't be. |
