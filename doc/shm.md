# Shared memory

An engine instance can put its symbol tables and the containers of its nodes in shared memory: files mapped in memory,
which tools and other processes on the host read while the engine runs, without asking it and without slowing it down.
This page describes the folder of an instance, its lock, its segments and its symbol tables, which the C++ version
shares. The containers of the nodes and the tool come next: see [Status](#status).

```yaml
shm: true                      # or { dir: /dev/shm }; false or none: no shared memory
```

```text
myengine -c engine.yaml -i demo
```

## The instance and its folder

The shared memory takes its name from the instance: `-i NAME` on the command line, `Engine::set_instance()` in code.
An instance has 1 to 63 letters, digits, `-`, `_` and `.`. A config with `shm` and no instance is refused:

```text
engine.yaml:1:6: shared memory needs the name of the instance (-i NAME)
```

All the files of an instance are in one folder, `<dir>/nodenative.<instance>`:

| | |
|---|---|
| `dir` | `/dev/shm` on Linux (a tmpfs, kept in memory), `$TMPDIR` on macOS, the temporary folder of the user on Windows, or `shm: { dir: ... }` |
| `lock` | the lock of the instance, and the pid of its process |
| the segments | a file for each symbol table and each shared container |

Bytes of a node or message name other than letters, digits, `-` and `_` become `%XX` in the file name of a segment:
`lvc.prices.a%2Fb`.

The engine holds the lock while it lives: `flock`, or `LockFileEx` on Windows. The system releases it when the process
ends, however it ends, so a tool can always tell a running instance from one whose process ended. A second process with
the same instance, of either version, is refused:

```text
engine.yaml:1:6: shared memory: instance demo runs already, in process 4242 (/dev/shm/nodenative.demo)
```

A crashed process leaves its files. Tools can still read its last state, and the next start of the instance removes
them. The folder goes with the engine.

## Segments

Each file is a segment. Its first 4 KiB are a header (`ShmHeader`), byte for byte that of the C++ version:
- a magic number and a layout version,
- the kind of segment, the pid, and the creation time,
- the cache line size of the engine,
- the state: starting, running or stopped,
- the record type: ID, name, version, size, and the capacities of its arrays,
- the parameters of the container, and counters that it changes while it runs.

The engine writes a segment under a hidden name (`.new.` and its name), and renames it once the first fields of its
header are written: a reader finds no file, or one with its magic number and size. `ShmReader::open()` checks the
magic number, the layout, the size and the cache line. The reader then waits for the state running before it reads the
rest. When the engine stops, the state is stopped: what a reader still maps doesn't change anymore.

The payload comes after the header. Its container uses offsets in the segment, never pointers, so every process can
map the file at its own address. Every page is written once when the engine creates the segment, so the first writes
don't page-fault. On Linux, `/dev/shm` never goes to the disk. On macOS, the system writes `$TMPDIR` files back to the
disk from time to time, but the threads that write them never wait for that.

## Symbol tables

With `shm`, each symbol table of the engine has a segment, `symbols.<type>`: `symbols.main` for the table of `main`.
Its payload is that of the C++ store:

| Part | |
|---|---|
| the slots | one per symbol, as many as the capacity, of the size of the type's struct and its arrays |
| what they filled | a `u32` per symbol: the bytes of its struct that keys filled, which don't change anymore |
| the levels | a `SymbolLevel` for the type and each of its parents, up to the root: a table of another level reads the start of the symbols |

The header has the record of the table and the capacities of its arrays, and the type as its name. Its params are the
capacity, the size of a slot, the offsets of what the symbols filled and of the levels, the number of levels, and the
index of the level that tells the symbols apart. Its first counter is the number of symbols.

The table writes a new symbol into its slot, then what it filled, then the number of symbols. A fill writes the
symbol, then what it filled. So a reader that reads the number reads whole symbols below it, and the fields of a
symbol up to what it filled. The copy costs an add 7 to 8 ns, a fill 17 to 23
([benchmarks](benchmarks.md#shared-memory)). `ShmSymbols` reads a segment so, in this process or another:

```rust
use std::sync::Arc;

use nodenative::shm::{SharedMemory, ShmSymbols, symbol_segment};
use nodenative::{MainSymbol, Record, SymbolStore, SymbolTable};

let dir = std::env::temp_dir().join(format!("nn-doc-shm-symbols-{}", std::process::id()));
std::fs::create_dir_all(&dir)?;
let memory = SharedMemory::new("demo", Some(&dir))?;
// What the engine does for each table, with shm
let mut store = SymbolStore::new(MainSymbol::INFO, 100, &[])?;
store.set_mirror(symbol_segment(&memory, &store)?)?;
let table = SymbolTable::<MainSymbol>::new(Arc::new(store))?;
let id = table.get_index(&MainSymbol::new("AAPL")?)?;

let symbols = ShmSymbols::open(memory.path().join("symbols.main"))?;
let mut slot = vec![0; symbols.slot_size() / 8];
assert_eq!((symbols.len(), symbols.read(id.0, &mut slot)), (1, Some(MainSymbol::INFO.size)));
assert_eq!(&bytemuck::cast_slice::<u64, u8>(&slot)[..5], b"AAPL\0");
# drop((table, memory));
# std::fs::remove_dir_all(&dir)?;
# Ok::<(), Box<dyn std::error::Error>>(())
```

## In code

`Engine::share_memory(dir)` does what `shm` of the config does, once and before the symbol tables. The pieces are in
`nodenative::shm`: `SharedMemory` (the folder and its lock), `ShmSegment` (a header and its payload, which the engine
writes), `ShmReader` (one that another process writes), `symbol_segment()` and `ShmSymbols` (the segment of a symbol
table, and its reader), and `list_shared_memory()`, `find_shared_memory()` and `shared_memory_running()` for tools.

```rust
use nodenative::shm::{SharedMemory, ShmKind, ShmReader, ShmState, list_shared_memory};

let dir = std::env::temp_dir().join(format!("nn-doc-shm-{}", std::process::id()));
std::fs::create_dir_all(&dir)?;
let memory = SharedMemory::new("demo", Some(&dir))?;
let segment = memory.create("symbols.main", ShmKind::Symbols, 4096)?;
segment.ready();

let listed = list_shared_memory(&dir);
assert_eq!((listed[0].instance.as_str(), listed[0].running), ("demo", true));
assert_eq!(listed[0].segments, ["symbols.main"]);
let reader = ShmReader::open(memory.path().join("symbols.main"))?;
assert_eq!(reader.header().state(), Some(ShmState::Running));
drop((segment, memory));
assert_eq!(reader.header().state(), Some(ShmState::Stopped));
assert!(list_shared_memory(&dir).is_empty());
# Ok::<(), Box<dyn std::error::Error>>(())
```

## Status

| Part | State |
|---|---|
| The folder of an instance, its lock, the segments and their header, `shm` in the config | done |
| Symbol tables in shared memory | done |
| LVC, Disruptor and ConflatedDisruptor nodes with `shm: true` | next |
| The tool: `ls`, `symbols`, `lvc`, `tail` | planned |
| The ShmSubscriber node, and an LVC that reads another instance (`from`) | planned |

## Different from the C++ version

| C++ | Rust | Why |
|---|---|---|
| `MappedFile::close()` removes its file | It removes it only while its path still names it | A segment that another of the same name replaced keeps it. |
| The slots of a symbol table are in its segment | The table copies its symbols into the segment as it adds and fills them (`SymbolMirror`) | A fill writes a new version of the symbol in Rust, so that a reference to a symbol keeps its values: the segment has the last version. A table takes twice the memory with `shm`, and an add copies its slot once more. |
