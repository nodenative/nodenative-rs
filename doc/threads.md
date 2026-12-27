# Threads

The config says on which thread each node runs. Nodes talk to each other with messages in the same way on any thread:
the code of a node doesn't change when it moves to another thread. Between two threads, a **Disruptor** node of the
config carries the messages, in a lock-free ring.

```yaml
threads:
  - { name: feed, wait: spin, cpu: 3 }  # optional: what the thread does when it has nothing to do, its CPU
nodes:
  - { type: FeedNode, name: feed, thread: feed }
  - { type: StrategyNode, name: strategy, thread: strategy }
  - { type: ReportNode, name: report }                 # no thread: the engine's own
  - type: Disruptor
    name: toStrategy
    params:
      capacity: 1024                    # slots in the ring
      messages: [Orders, "/Book.*/"]    # message names, or regular expressions between slashes
```

## A thread owns its nodes

The engine starts a thread for each `thread` name of the nodes. A node is created on its thread, all its phases and
handlers run there, and it is dropped there. So a node doesn't need to be `Send` or `Sync`: it can keep an `Rc` or a
`RefCell`, as on one thread. Each thread has its own dispatcher for each message name it uses, which calls the
subscribers of the thread.

| What | Where |
|---|---|
| `Node::new`, `init`, `on_message_name`, the phases, the handlers, the pollers, `Drop` | the thread of the node |
| A `Publisher`, a `Dispatcher` | the thread that created it: they are not `Send` |
| A `SymbolTable` | any thread |

The engine's own thread, `engine` in the config, has the nodes without a `thread`. It is the thread that calls
`Engine::start()`: [`run()`](config.md#the-main) runs its nodes until a signal, an application with its own loop calls
`engine.poll()`.

The engine runs each [phase](nodes.md#phases) of every node in the order of the config, as on one thread: it sends the
phase to the thread of the node, and waits until it returns. `engine.with_node::<N>(name, |node| ...)` runs a function
on the thread of a node, for tests.

## How messages cross

At the start, once every node ran `init`, the engine looks at each message name: on which threads it is published, and
on which threads it is subscribed. For each thread that subscribes and where another thread publishes, it looks for the
Disruptor node whose `messages` match the name, and whose `threads` (all without) has the thread. Then:

- on each thread that publishes, the Disruptor node subscribes to the name first, before the nodes: each message goes
  into the ring, with its symbol, in the version of the name and its arrays compacted;
- on each thread that receives, it publishes what it takes from the ring to the dispatcher of the thread, whose
  subscribers get the message as from a publisher there, in their own version.

A name can be published on several threads, by several nodes or by nodes of one type. A thread that subscribes gets
the messages of its own thread directly, and those of the others through the ring, each thread's in the order it
published them. What a thread takes from a ring goes to its nodes only, not into the rings of that thread nor into an
[LVC](lvc.md), so that no message comes twice. The threads that need it get it from the thread that published it.

```text
thread feed                                   thread strategy
FeedNode ──publish──> Dispatcher Orders ──┐
                         └──> nodes        └──> ring toStrategy ──poll──> Dispatcher Orders ──> StrategyNode
```

The log of the start shows the route of each name:

```text
message Orders (trading.Order v1): published by feed (thread feed); subscribed by strategy (thread strategy, through toStrategy)
disruptor toStrategy: messages Book, Orders; from feed; to strategy; 1024 slots of 168 bytes
```

The start fails, with the name of the message, the threads and the nodes, if:

- no Disruptor node carries a name to a thread that subscribes it, or two do;
- a Disruptor node carries nothing, or a name of its `threads` has no node;
- a thread publishes into a Disruptor node and receives from it: when the ring is full, it would wait for itself. Use a
  Disruptor node for each direction, or `threads`. For a name that threads `a` and `b` both publish and subscribe:

```yaml
  - { type: Disruptor, name: toA, params: { capacity: 1024, messages: [Quotes], threads: [a] } }
  - { type: Disruptor, name: toB, params: { capacity: 1024, messages: [Quotes], threads: [b] } }
```

### Disruptor node

| Param | |
|---|---|
| `capacity` | slots in the ring, 2 to 2^31, rounded up to a power of 2 |
| `messages` | message names, or regular expressions between slashes that match the whole name: `/Book.*/` matches `BookUS`, not `MyBook` |
| `threads` | optional: carries only to these threads |
| `fullDisruptorReport` | optional: logs when a publisher finds the ring full, with the thread it waits for (default false) |
| `fullDisruptorInterval` | optional: at most one such log in this interval (default `10m`, `0s` every time) |

A slot holds the largest message of the names it carries, with the capacities of their arrays, and the symbol. The ring
is the one of the [channel](../crates/channel) crate:

- every thread that receives gets every message, in the order of the ring, at its own pace;
- with one publishing thread, the publisher counts its slots itself; with several, each takes its slot with a
  compare-and-swap, and none waits for another;
- a thread that receives takes up to a quarter of the ring at a time (256 at most), and publishers can use the slots
  again after each batch;
- when the ring is full, the publisher waits (it spins, then yields) for the slowest thread. Messages are never lost.

`engine.disruptor(name)` gives the ring of a Disruptor node, its message names, and `full_count()`.

From `publish()` to the handler of a node on a thread that spins, a message takes about 110 ns at p50 and 190 ns at
p99 ([benchmarks](benchmarks.md#engine)).

### ThrottleDisruptor node

A Disruptor node that forwards at most one message in an interval for each message name and symbol, and drops the
others. Its interval is measured with the field `time` of the messages, a `#[timestamp]`, not with a clock: a message
passes if its time is at least the interval after the time of the last one that passed, of the same name and symbol.

```yaml
symbols: [{ type: main, capacity: 1000 }]
nodes:
  - { type: Feed, thread: io }
  - { type: Chart }
  - type: ThrottleDisruptor
    name: slow
    params:
      capacity: 1024
      symbols: main
      messages: { Quotes: 100ms, '/Book.*/': 1s }
```

| Param | |
|---|---|
| `capacity` | as for a Disruptor node |
| `symbols` | the symbol type: one interval for each symbol of its table, and one that the symbols outside it share |
| `messages` | a map of message names, or regular expressions, to their interval: the first entry that matches a name gives it |
| `threads`, `fullDisruptorReport`, `fullDisruptorInterval` | as for a Disruptor node |

- It runs on the publishing thread, before the ring: a dropped message takes no slot.
- Nodes on the publisher's thread get every message; only those of other threads get one in an interval.
- When several threads publish a name, each passes a message with a compare-and-swap: a time passes once.
- A message name whose type has no field `time` that is a timestamp can't go through it: the start fails.
- It costs nothing that the engine bench can see: [benchmarks](benchmarks.md#throttledisruptor).

`engine.disruptor(name)` also gives `dropped(message)`, the messages of a name it dropped, and `interval(message)`. Its
log line: `throttle disruptor slow (main, 4 symbols): messages Ticks every 100ns, Trades every 1us; from io; to engine;
64 slots of 32 bytes` (from `crates/engine/tests/throttle.rs`).

### ConflatedDisruptor node

It gives each thread the latest message of each message name and symbol: when a newer message replaces one that a
thread didn't take yet, the thread gets only the newer one. It never waits, however slow a thread is.

```yaml
symbols: [{ type: main, capacity: 1000 }]
nodes:
  - { type: Feed, thread: io }
  - { type: Chart }
  - type: ConflatedDisruptor
    name: prices
    params:
      symbols: main
      messages: [Quotes, '/Book.*/']
      copies: 2
```

| Param | |
|---|---|
| `symbols` | the symbol type: a cell for each symbol of its table, and one that the symbols outside it share; at most 2^30 |
| `messages` | as for a Disruptor node |
| `copies` | copies of each cell, 1 to 4 (default 2), as in an [LVC node](lvc.md) |
| `threads` | as for a Disruptor node |

- The latest message of each name and symbol is in a cell of a last value cache of the
  [channel](../crates/channel) crate, after its `SymbolId`, with its arrays compacted.
- Each thread that receives has a ring of keys (name, cell), and a flag for each key. A publisher writes the cell,
  then, for each thread that receives the name, sets the flag, and queues the key only if the flag was not set. A key is
  at most once in a ring, so a ring never fills.
- The thread takes a key, clears its flag, reads the cell, and publishes the message to its nodes, unless it published
  that version already. So a thread never gets a message twice, and the messages of a symbol never go back.
- Keys come in the order in which their cells got a message that the thread hadn't taken yet. So the messages of a
  symbol never go back, but across symbols an older message may come after a newer one: its key was queued first, and
  the cell of the newer one got it later.
- Nodes on the publisher's thread get every message, as for the other Disruptor nodes.
- A thread may publish a name into it and receive the name from it: it never waits.
- Several threads may publish a name: each writes the cells under the lock of the cell. With one, the cells are not
  locked.
- The messages need no `time` field. There is no `capacity` (a ring holds every key, and a batch more) and no
  `fullDisruptorReport` (it is never full).

`engine.disruptor(name)` gives `cache(message)`: the cells of a name, which a test can read. Its log line:
`conflated disruptor prices (main, 4 symbols, 3 copies): messages Books, Quotes; from io; to r; rings of 512 keys`
(from `crates/engine/tests/conflated.rs`).

To a thread that spins, a message takes about 180 ns at p50, 65 ns more than through a Disruptor node: it crosses three
cache lines instead of one, the cell, the flag of its key and the slot of the key
([benchmarks](benchmarks.md#conflateddisruptor)).

### The stop

The engine stops the pollers of the nodes, runs the publish stop phases, then lets every thread take what is in the
rings, then runs the receive stop phases. So a node gets every message published before the stop, also those of other
threads. Messages that threads send in a circle may go on: the engine lets each one pass each thread once.

## Waiting

A thread runs its turns in a loop: it takes the messages of its rings, then calls the pollers of its nodes
(`ctx.poll(Self::read)`, see [nodes](nodes.md#pollers)). When a turn finds nothing, it waits:

| `wait` | |
|---|---|
| `spin` | looks again at once: the lowest latency. Needs a core that nothing else uses. |
| `yield` | the same, and after a few rounds lets other threads run between two looks. Always uses a core. |
| `sleep` | the default: the same, and after a millisecond without work, sleeps until a message comes. The thread uses little of a core. |

A thread that sleeps wakes when:

- a message comes into a ring it reads: its publisher wakes it;
- the engine sends it something: a phase, a `with_node`, the stop;
- the [latency monitor](latency.md#the-monitor) asks for the latencies of its nodes;
- a socket that a node of the thread watches is ready ([nodes](nodes.md#pollers));
- another thread wakes it with the waker of a node (`ctx.waker()`);
- the next timer of a node is due, which the node gives with `ctx.poll_due` ([nodes](nodes.md#pollers)): the
  [network nodes](network.md) do, for their heartbeats, timeouts and the timers of QUIC, and the latency monitor for
  its rounds;
- `interval` passed, if nodes poll without saying when (`ctx.poll`, `ctx.poll_input`). 50 µs by default,
  `threads: [{ name: io, interval: 1ms }]` for another;
- 10 ms passed, on the engine's own thread in [`run()`](config.md#the-main): it calls `stop`.

While its nodes watch sockets or poll, the thread sleeps in a poller of the system: epoll on Linux, kqueue on macOS, an
I/O completion port on Windows (the `polling` crate). The sockets wake it, and it keeps the times of its nodes more
closely than a parked thread: on macOS a sleep of 50 µs took 65 µs there, 78 µs parked. Otherwise it parks: a publisher
wakes it about a microsecond sooner ([benchmarks](benchmarks.md#a-thread-that-watches-its-sockets)). A thread whose
poller the system refused always parks, and its nodes can't watch sockets: it logs `thread io can't wait for sockets, it
parks: a poller: ...`. A thread that spins or yields keeps the sockets of its nodes out of its poller, as C++ with `io:
busy`: it never waits there ([nodes](nodes.md#pollers)).

The publisher of a ring wakes the threads that read it and sleep when idle, after each message, as in C++: a fence,
then a load of a flag of each such thread, and a call to the system only for a thread that sleeps. The thread sets its
flag, then looks for work once more before it sleeps: either it sees the message, or the publisher sees the flag. The
readers that spin or yield cost the publishers nothing more. An application that calls `engine.poll()` in its own loop
never sleeps in the engine: `wait: spin` or `yield` for `engine` saves the fence to the publishers of its rings, and
keeps its sockets out of the poller.

The wake takes about 4 µs on macOS, as in C++. After 3 ms without work, the core itself sleeps, and a message takes
about 37 µs to reach the thread, in both languages. One that comes in the millisecond after the last work costs no
wake. A thread that sleeps uses 0.1% of a core: until 2026-12-25 it woke every 50 µs to look, 5% of a core
([benchmarks](benchmarks.md#a-thread-that-sleeps)). On a machine that has nothing else to do, the cores sleep deeper
when no thread wakes every few microseconds: a POST to a MsgPublisher 3 ms after the last one took 290 µs at p50
instead of 200 when its thread stopped looking every 50 µs, and 160 µs next to a process that wakes every 50 µs
([benchmarks](benchmarks.md#a-post-through-a-thread-that-sleeps)). A thread that must answer fast after a pause spins
or yields.

`engine.sleeps(thread)` says how often a thread slept, how often a publisher woke it, whether it sleeps now, and how
many sockets are in its poller.

A thread without rings and without pollers waits for the engine to send it something.

## Cores

`cpu` pins a thread to a CPU when it starts, before its first node. `engine`, the engine's own thread, is pinned when
`Engine::start()` begins: the thread that calls it stays pinned.

```yaml
threads:
  - { name: feed, wait: spin, cpu: 3 }
  - { name: engine, cpu: 2 }
```

A pinned thread keeps its caches, and the scheduler doesn't move it: one source of latency spikes less. Give a thread
that spins a CPU that nothing else uses (`isolcpus` or a cgroup on Linux). Linux and Windows can pin a thread, Windows
to one of its first 64 CPUs (its first processor group). macOS has no call for it, and Apple Silicon ignores its
affinity tags. A thread that can't be pinned, there or to a CPU that is not there, logs a warning and runs unpinned:

```text
WARN thread feed runs unpinned: cpu 3: only Linux and Windows can pin a thread
```

`pin_thread(cpu)` pins a thread of your own, and `current_cpu()` tells which CPU runs the calling thread, on Linux and
Windows.

## Panics

A thread whose node panics ends, and drops its nodes; the rings don't wait for it anymore. `Engine::run()` returns
`the thread strategy panicked`, and the next calls to that thread return the same error, so `run()` and `stop()` end.

## Different from the C++ version

| C++ | Rust | Why |
|---|---|---|
| A node subscribes to a Disruptor node: `engine().addDisruptorSubscriber(this, "toStrategy")`, `subscribeMsg`, `poll()` | A node subscribes to the name, the engine finds the Disruptor node | The code of a node doesn't depend on the threads |
| One subscriber of the ring for each node | One for each thread | A message crosses once, then the dispatcher of the thread calls its nodes |
| A Disruptor node carries all the names that match | Only those that a thread needs | A message that no other thread wants costs nothing |
| A Disruptor node takes a message name from one thread | From any number of threads | Each publishing thread has a publisher of the ring |
| A ThrottleDisruptor takes a message name from one thread | From any number of threads | Each compares and swaps the time of the next message that may pass |
| A ConflatedDisruptor takes a message name from one thread, and its cells are not locked | From any number of threads: the cells are locked when there are several | The same as the other Disruptor nodes |
| A ConflatedDisruptor has a queue of keys for each subscriber node | One ring of keys for each thread | A message crosses once, as in a Disruptor node |
| Its log: `...; subscribers strategy, risk` | `...; from io; to r; rings of 512 keys` | The threads, as for the other Disruptor nodes |
| `threads: [{ name, io, cpu, interval }]`, a libuv loop for each thread | `threads: [{ name, wait, cpu }]` | There is no event loop yet |
| `io: libuv` sleeps as soon as it has nothing to do, or after `spin` | `wait: sleep` sleeps after a millisecond without work | No `spin` option yet |
| `EngineThread::wakeups()` | `Engine::sleeps(thread)`: the sleeps, the wakes, whether it sleeps now, the sockets in its poller | For tests and monitoring |
| `watch(fd, readable, writable)`, `unwatch(fd)`; a socket closed while watched is a bug | `ctx.watcher().watch(socket, Interest::Read)` gives a `Watched<S>` that owns the socket and stops watching it when dropped | Wrong use doesn't compile |
| `EngineThread::wake()` | `ctx.waker()`, a `ThreadWaker` for other threads | A node doesn't see its thread |
| `interval` (1ms by default, 1ms at least): periodic pollers; a libuv timer for each timer of a node: every 100 ms for the network nodes, and one for each QUIC connection | `interval` (50 µs by default): the pollers of `ctx.poll`; `ctx.poll_due` for a node that says when its next timer is due | A network node wakes its thread at the time of its next timer, not every 100 ms |
| `cpu` for the threads of the nodes | Also for `engine`, the engine's own thread | Its nodes may spin too |

Not there yet: Disruptor and ConflatedDisruptor nodes in shared memory (`shm: true` is a configuration error).

The latest message of each symbol, without every message: an [LVC node](lvc.md).
