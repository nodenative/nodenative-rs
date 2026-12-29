# Shared memory

An engine instance can put its symbol tables and the containers of its nodes in shared memory: files mapped in memory,
which tools and other processes on the host read while the engine runs, without asking it and without slowing it down.
This page describes the folder of an instance, its lock and its segments, which the C++ version shares. The symbol
tables, the containers of the nodes and the tool come next: see [Status](#status).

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

## In code

`Engine::share_memory(dir)` does what `shm` of the config does, once and before the symbol tables. The pieces are in
`nodenative::shm`: `SharedMemory` (the folder and its lock), `ShmSegment` (a header and its payload, which the engine
writes), `ShmReader` (one that another process writes), and `list_shared_memory()`, `find_shared_memory()` and
`shared_memory_running()` for tools.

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
| Symbol tables in shared memory | next |
| LVC, Disruptor and ConflatedDisruptor nodes with `shm: true` | planned |
| The tool: `ls`, `symbols`, `lvc`, `tail` | planned |
| The ShmSubscriber node, and an LVC that reads another instance (`from`) | planned |

## Different from the C++ version

| C++ | Rust | Why |
|---|---|---|
| `util::CacheLineSize`: 64 bytes on x86-64, 128 on Apple's arm64 | 128 bytes on x86-64 and arm64, as `CachePadded` | Containers are aligned to it, and a reader checks it: on x86-64, a tool of one version refuses the segments of the other. The folders, the locks and the headers are the same: the tools of each list the instances of the other, and an instance runs in one process, of either. |
| `MappedFile::close()` removes its file | It removes it only while its path still names it | A segment that another of the same name replaced keeps it. |
