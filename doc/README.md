# How nodenative-rs works

The engine runs nodes, the parts of an application, from a config file. The config says which symbols, message names and
nodes exist. Nodes talk to each other only with messages: each message name has a dispatcher, and a message is
published with the symbol it is about.

```text
config.yaml ──> Engine ──> symbol tables     (instruments, venues, ...)
   Registry ──>        ──> message names     (one Dispatcher each)
                       ──> nodes             (subscribe and publish)
```

The publish path is built for low latency: no allocation, no lock, no copy when the versions allow it.

| Page | Content |
|---|---|
| [Records](records.md) | Plain data structs, IDs, versions, arrays (`Flex`) |
| [Text](text.md) | Records as text and back: a pretty print, JSON, CSV; the MsgPrinter node |
| [Messages](messages.md) | Message names, dispatchers, publish and subscribe |
| [Symbols](symbols.md) | Symbol tables and `get_index()`, parents |
| [Nodes](nodes.md) | `Node`, `NodeContext`, phases, the registry and the engine |
| [Threads](threads.md) | Nodes on threads, Disruptor nodes between them |
| [LVC](lvc.md) | The latest message of each symbol, for nodes of any thread |
| [Tables](tables.md) | Reference data from CSV, JSON or the config, in typed columns, for nodes of any thread |
| [DuckDB](duckdb.md) | Tables in a database of DuckDB, and SQL over them, whose results are tables; the DuckDbPublisher node, messages into its tables |
| [Network](network.md) | TcpPublisher, TcpSubscriber, UdpPublisher, UdpSubscriber: messages to other processes, also C++ ones, with TLS |
| [HTTP](http.md) | The HttpServer node: HTTP/1.1, HTTP/2 and HTTP/3, TLS, plugins at paths, routes, users and roles, URI templates, static files, WebSockets, messages, LVCs and symbol tables as JSON, messages streamed to browsers |
| [kdb+](kdb.md) | The IPC of q: its messages read in place with every check, written, compressed as q does. The link to q, which never blocks its thread. |
| [Latency](latency.md) | Latencies measured by the nodes, logged and published by the LatencyMonitor |
| [PostgreSQL](postgres.md) | The crate `nodenative-postgres`: the messages of logical replication, and the link of libpq (feature `libpq`) that never blocks its thread |
| [Config](config.md) | Config files, interpolation, JSON Schema, the command line |
| [Shared memory](shm.md) | The folder of an instance, its lock, its segments and its symbol tables, which tools and other processes read |
| [Benchmarks](benchmarks.md) | The numbers of each hot path in one place, most against C++, with links to the raw results |

## Crates

```text
nodenative ──> nodenative-net ───> nodenative-engine ──> nodenative-core ──> nodenative-macros
          ├──> nodenative-http ──┤       ├────────────> nodenative-config
          ├──> nodenative-kdb ───┤       ├────────────> nodenative-channel
          └──> nodenative-duckdb ┘       └────────────> nodenative-shm ──> nodenative-core
                └──> libduckdb-sys (the C API of DuckDB, and its library)
```

`nodenative-core` knows nothing about configs, nodes or logs, so that the hot path stays small. An application depends
on `nodenative` only: the macros generate paths that start with `::nodenative`.

| Used for | Crate |
|---|---|
| Plain data, checked at compile time | [bytemuck](https://docs.rs/bytemuck) |
| Hash of symbols | [foldhash](https://docs.rs/foldhash), the hash of `hashbrown` |
| Mutex for new symbols | [parking_lot](https://docs.rs/parking_lot) |
| Cache lines, backoff of waiting loops | [crossbeam-utils](https://docs.rs/crossbeam-utils) |
| The `messages` of a Disruptor or an LVC node | [regex-lite](https://docs.rs/regex-lite) |
| Registration without a list in `main()` | [inventory](https://docs.rs/inventory) |
| YAML 1.2 with positions | [saphyr-parser](https://docs.rs/saphyr-parser) |
| JSON with comments | [jsonc-parser](https://docs.rs/jsonc-parser), of dprint and Deno |
| Params as Rust types | [serde](https://serde.rs) |
| JSON Schema of the config, drafts 4 to 2020-12 | [jsonschema](https://docs.rs/jsonschema), without its fetching of remote schemas |
| Files mapped in memory, for the shared memory | [memmap2](https://docs.rs/memmap2) |
| Sockets that don't block, connected in the background | [socket2](https://docs.rs/socket2) |
| The sockets that wake a thread that sleeps; the waits of a link to q before the start | [polling](https://docs.rs/polling) |
| TLS, the authorities of the system | [rustls](https://docs.rs/rustls) with aws-lc-rs, [rustls-native-certs](https://docs.rs/rustls-native-certs) |
| HTTP/1.1 and HTTP/2, its threads | [hyper](https://docs.rs/hyper) and [hyper-util](https://docs.rs/hyper-util), on [tokio](https://docs.rs/tokio), with [tokio-rustls](https://docs.rs/tokio-rustls) |
| HTTP/3 and QUIC | [quinn](https://docs.rs/quinn) and [h3](https://docs.rs/h3), with [h3-quinn](https://docs.rs/h3-quinn), over rustls |
| QUIC of the UDP nodes, driven by the node's thread | [quinn-proto](https://docs.rs/quinn-proto), the protocol of quinn without I/O, over rustls |
| WebSocket frames | [tokio-tungstenite](https://docs.rs/tokio-tungstenite), its handshake left to the server |
| The JSON of a WebSocket message, its `id` kept as it came | [serde_json](https://docs.rs/serde_json) with `raw_value` |
| SQL over the tables | [libduckdb-sys](https://docs.rs/libduckdb-sys), the C API of DuckDB 2.0.1 and its library, downloaded |
| Log, command line, signals, errors | [tracing](https://docs.rs/tracing), [clap](https://docs.rs/clap), [signal-hook](https://docs.rs/signal-hook), [thiserror](https://docs.rs/thiserror) |

## Different from the C++ version

| C++ | Rust | Why |
|---|---|---|
| `NN_MSG("a", 1)` in the struct | `#[message("a", version = 1)]` on it | Also makes it `#[repr(C)]` and `Pod`. Padding bytes don't compile. |
| `BookMsg` with `levels()` | `Flex<BookMsg>` with `.array(BookMsg::LEVELS)` | A `&BookMsg` may not read past the struct in Rust. See [Records](records.md#flex). |
| `PublishResult` | `Result<(), PublishError>` | The compiler warns when it is ignored. |
| `MsgPublisher<T, S>`, whose `publish()` takes `S::Id`; kept as a `Publisher`, any type and `SymbolId` | `Publisher<M, S>`, whose `publish()` takes `SymbolIdOf<S>`, and nothing else | A wrong type or symbol doesn't compile, so publishing doesn't check it. A node whose params choose the symbol type keeps a publisher of each. |
| A handler takes the symbol as a `SymbolId` or as `S::Id` | As `SymbolIdOf<S>`, whose `id` is the `SymbolId` (a `SymbolId` about `NoSymbol`) | A closure gets the types of its arguments from the bound: one type, the one a publisher of `S` takes. See [Symbols of a message](nodes.md#symbols-of-a-message). |
| `publish(msg)` about `NoSymbol`: `UndefinedSymbol` | `publish(SymbolId::UNDEFINED, &msg)` | Rust has no overloading. |
| `hash()` and `operator==` | `Hash` and `Eq` | The traits of the standard library. |
| `table.at(id).x = 1` | `table.get_index_with(key, \|symbol\| ...)` | Other threads read a symbol once it has an ID, so it is filled before, and never changes after. |
| Constructor, then `init()` | `Node::new(ctx)`, and `init()` if needed | The publishers are fields that always exist, not `Publisher()` until `init()`. |
| `registerMsg` after the start throws | Doesn't compile | The `NodeContext` only exists before the start. |
| `subscribeMsg<T, S, &Node::method>(name)` | `ctx.subscribe::<_, S>(name, Self::method)` | The method gives the message type. |
| `store ? MsgSymbols::ofOrNone(*store) : MsgSymbols::any()` | `MsgSymbols::table_or_any(store.as_ref())` | One call for the nodes with an optional `symbols`. |
| `void upgrade(uint32_t fromVersion)` in the struct, found by a template | `#[message(..., upgrade)]` and `fn upgrade(&mut self, from_version: u32)`, or `(record: &mut Flex<Self>, ...)` with arrays | The macro makes `RecordInfo` a constant, so it is told. A `Flex` reaches the arrays. |
| `RiskFlowSym::Id`, a `SymbolIdOf<RiskFlowSym>` | `SymbolIdOf<RiskFlowSym>` | No associated types in an inherent `impl` yet. See [Symbols](symbols.md#a-symbol-in-a-field-symbolidof). |
| A bridge publishes an older version: `publisher(msgInfo<T>(), symbols)` | A bridge converts what it gets, and publishes the version of the name | A raw publisher has the version of its dispatcher. The network subscribers already converted. |
| Virtual methods | A trait with defaults | |
| `params()["depth"].asUnsigned(1000)` | `ctx.params::<Params>()` | A struct with `serde`. The errors have the file and line too. |
| Exceptions | `Result` | |

Kept as they are, so that both can exchange data later: the IDs of the types (FNV-1a of the name), the layout of
records and of the descriptors of their arrays, and the rules for versions.

## Status

| Step | State |
|---|---|
| Records, messages, arrays, conversion between versions | done |
| Dispatcher on one thread, `Publisher`, raw subscribers | done |
| Symbols of a message: publishers, subscribers and readers name the symbol type, the start checks that they fit | done |
| Versions in a process: no subscriber newer than a publisher of its thread, `upgrade()` sets new fields | done |
| Defaults of the fields that an older version doesn't have: `#[default(...)]`, `T::DEFAULT`, elements too | done |
| `SymbolIdOf<T>`: a field that names a symbol, its text with the engine's tables | done |
| The changes of a symbol table (`SymbolChanges`), the SymbolPublisher node | done |
| The SymbolSubscriber node: symbols from messages, each field filled once; symbol types in `messages:` of the config | done |
| Symbols over the network between tables of different levels of one hierarchy (the levels in the Hello) | done |
| SymbolIdOf over the network: the subscriber's IDs in the messages and in the symbols | done |
| Threads of the nodes, Disruptor, ThrottleDisruptor and ConflatedDisruptor nodes between them | done |
| LVC nodes | done, without shared memory |
| Symbol tables, hierarchies, views by a parent or an older version, any thread | done |
| Registry, `register_*!` | done |
| Nodes: context, phases, roles, `on_message_name` | done |
| Config: YAML, JSON with comments, interpolation, durations | done |
| JSON Schema of the config: `--schema FILE`, `doc/engine.schema.json`, `validate()` | done |
| Shared memory: the folder of an instance, its lock, segments with the header of the C++ version, symbol tables | done; LVC and Disruptor nodes, the tool next |
| Latencies of the nodes, the LatencyMonitor, `LatencyMsg` | done |
| `run()`: command line, log, signals | done |
| Text forms of records (`NN_FIELDS`): pretty print, JSON, CSV | done |
| MsgPrinter | done |
| Pinning threads to cores | done: Linux and Windows, macOS can't pin |
| Windows: the tests in CI, the sockets of the network nodes as on Linux and macOS | done |
| TcpPublisher and TcpSubscriber, the frames of the C++ version, symbols between processes, TLS, conflation, the snapshot at connect, `sendBuffer` and `receiveBuffer` | done |
| UdpPublisher and UdpSubscriber: multicast or one address, announcements, gaps, frames larger than a datagram in Parts | done |
| UDP recovery and snapshot: the latest values after a gap, and at each session of a publisher | done |
| QUIC of the UDP nodes: a connection for each subscriber, the messages in DATAGRAM frames | done |
| QUIC recovery and snapshot: the latest values on a stream of the connection | done |
| Threads that sleep until a message wakes them, as `io: libuv` | done |
| Threads that wait for sockets: a poller (epoll, kqueue, IOCP), `watch`, wakers, `interval` | done |
| Nodes that say when they have work (`poll_due`): the network nodes watch their sockets and give their timers; MsgPrinter, LatencyMonitor and the HTTP plugins too | done; SymbolPublisher polls every `interval` |
| HTTP server: HTTP/1.1, HTTP/2, HTTP/3, TLS, plugins, routes, roles, URI templates, WebSockets | done |
| The plugin StaticFile of the HTTP server | done |
| The plugins MsgPublisher, Lvc and Symbols of the HTTP server: JSON to messages, the LVC and the symbol tables as JSON | done |
| The plugin MsgSubscriber of the HTTP server: messages to browsers, streamed, by WebSocket or long polling | done |
| The plugins BasicAuth, TokenAuth and SslAuth of the HTTP server: users and tokens of tables, PBKDF2 passwords, `nn-auth`, client certificates | done |
| The plugin Table of the HTTP server: the rows of the queries of the config, of tables and of SQL | done |
| The plugin OAuth of the HTTP server: JWTs of an issuer, its keys of a URL or a file | done, without Ed448 keys |
| The plugin KerberosAuth of the HTTP server: SPNEGO with the GSSAPI of MIT Kerberos, the feature `gssapi` | done |
| PostgreSQL: the messages of logical replication (`pgoutput`) decoded, in `nodenative-postgres` | done |
| PostgreSQL: the link of libpq, the feature `libpq`, a server of its own in the tests | done |
| PostgreSQL: the text forms of values, the PgPublisher and PgSubscriber nodes | next |
| Tables of reference data: csv, json, rows, parquet, sql, formats of the registry, `columns`, `types`; kept by column, `cells::<T>()`, `validity()`, `set_cells::<T>()` | done |
| Rows of a table as records, symbol tables from a table | done, without symbols with arrays |
| Records into a table: the columns of their type (`RecordSchema`), renamed, of other types, and paths through arrays and symbols (`FieldPath`) | done |
| DuckDB: tables in, query results out as tables, by chunks of columns (`nodenative-duckdb`) | done |
| DuckDB in the engine: its tables, `sql` and `parquet` tables, `Engine::query()`, `Queries` for the nodes | done |
| The DuckDbPublisher node: messages into DuckDB, by the columns of a `RecordSchema`, `append` and `latest` | done |
| The files of the DuckDbPublisher: its tables rolled into Parquet, CSV or JSON, by period, by rows and at the stop | done |
| kdb+: the IPC of q, in `nodenative-kdb`: messages read in place with every check, written, compressed as q does | done |
| kdb+: the link to q, in `nodenative-kdb`: the login, ordered sends, the messages of q framed and expanded | done |
| kdb+: the KdbPublisher and KdbSubscriber nodes | next |

Threads are different too: see [Threads](threads.md#different-from-the-c-version).

The log is [tracing](https://docs.rs/tracing), which formats on the thread that logs. The C++ version uses Quill, whose
own thread formats: don't log on the hot path here.
