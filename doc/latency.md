# Latency

Nodes measure the latency of a stage of their hot path, on their own thread. The LatencyMonitor node collects the
measures every interval, on a thread of its own, then logs them or publishes them as messages. The thread that measures
only reads the clock and counts the latency in a histogram of its own: no lock, no allocation, no atomic
read-modify-write, no wait for the monitor.

## Measuring a node

`latency` in the params of a node turns it on. `true` logs; `{publish: true}` publishes; `{log: true, publish: true}`
does both. The map may also give the buckets of the node's histogram. By default they are those of the `latency`
section.

```yaml
latency:                        # optional, the defaults
  interval: 10s                 # how often the monitor logs and publishes, 1ms at least
  thread: latency               # the monitor's thread; the threads section may set its wait
  message: Latency              # the name of the LatencyMsg it publishes
  startOffset: 0ns              # the buckets of the nodes: from startOffset,
  bucketSize: 32ns              # of a power of 2 nanoseconds,
  bucketCount: 4096             # 4096 of them: up to 131us

nodes:
  - type: TcpPublisher
    name: quotesOut
    thread: out
    params:
      listen: 0.0.0.0:9000
      messages: [Quotes]
      latency: true                         # logged
  - type: TcpSubscriber
    name: quotesIn
    thread: in
    params:
      connect: feedhost:9001
      messages: { Quotes: md.Quote }
      latency: { log: true, publish: true, startOffset: 1us, bucketSize: 8ns, bucketCount: 1024 }
```

Latencies below `startOffset` count as lower outliers. Those from the end of the last bucket on count as upper outliers.
Without `latency`, a node doesn't read the clock.

| Node | Stage | From | To |
|---|---|---|---|
| TcpPublisher | `send` | the publish of the message, on the thread of its publisher | the end of the write to the sockets, on the node's thread (or into the buffer of a slow subscriber) |
| UdpPublisher | `send` | the publish of the message, on the thread of its publisher | the end of the send of its datagram, on the node's thread |
| TcpSubscriber | `publish` | the read from the socket that completed the message | the end of its publish: the subscribers on the node's thread, or its entry into a ring |

The `send` stage includes the wait in the ring of the node. The frames of that ring then start with the clock of the
publish (`NodeContext::timed_ring`): the publishers read the clock, about 6 ns.

## The monitor

The engine adds the monitor at the start, as the last node, named `latency`, when the config has the `latency` section
or a node measures. Every interval it logs one line for each stage that measured something:

```text
quotesOut send in 10s: 120000 measures (0 below the buckets, 12 above), min 3.9us, p1 4us, p5 4.3us, p10 6.1us, p25 6.4us, p50 6.7us, p75 7.7us, p90 8.3us, p95 8.6us, p99 8.8us, p99.9 9.2us, max 25us, mean 6.9us
```

For the stages with `publish`, it publishes a `LatencyMsg` (type `nn.Latency`, in every registry) with the same values,
without symbol. Its layout is that of the C++ version, so a TcpPublisher can send it to a C++ process.

| Field | |
|---|---|
| `time` | the end of the interval, in nanoseconds since 1970 |
| `interval` | since the previous message of the stage, or the start, in nanoseconds |
| `count` | measures in the interval |
| `lower_outliers`, `upper_outliers` | of them, below `startOffset`, and from the end of the last bucket on |
| `min`, `p1`, `p5`, `p10`, `p25`, `p50`, `p75`, `p90`, `p95`, `p99`, `p999`, `max`, `mean` | nanoseconds |
| `node`, `stage` | text: `node_name()` and `stage_name()`; the node is cut to 47 bytes |

At the stop, the monitor collects once more, so a short run also reports what it measured. `LatencyMonitor::collect()`
collects at once, e.g. in a test.

The monitor asks each histogram, and the thread of each node hands it over in its next turn: it switches to a second
histogram that the monitor cleared. A thread with a stage to measure therefore turns all the time, and waits as its
`wait` says (`spin`, `yield`, `sleep`). A thread that sleeps is woken after the request: woken before, it could find
nothing to answer and sleep again. The monitor waits for the answers up to half the interval, at most 200 ms, and
looks for them every millisecond meanwhile: nothing wakes its thread for them. Between two rounds, its thread sleeps
if its `wait` is `sleep`, and wakes for the next round, not every `interval`. A stage
that doesn't answer in time is reported at the next interval, with the measures of both: none is lost. The engine's own
thread answers when the program calls `Engine::poll`, or when its node measures again.

## The clock

The measures are in ticks of `latency::cpu_ticks()`: `rdtsc` on x86-64, `cntvct_el0` on arm64. It is the fastest clock:
6 ns per read on an i9-9980HK, against 32 ns for `Instant::now()` ([benchmarks](benchmarks.md#latency)). A record
converts the ticks to nanoseconds with a multiply and a shift. The monitor logs the clock and its rate at the start:

```text
latencies of 2 stages every 10s; clock rdtsc at 2.400000 GHz
```

The ticks of one stage may come from two cores: the `send` stage starts on the publishing thread and ends on the node's
thread. The x86-64 CPUs of the last 15 years have an invariant counter that the cores share; the monitor logs a warning
on one that doesn't. Apple Silicon counts at 24 MHz: there, a measure is a multiple of 42 ns.

## Measuring in code

A node measures its own stages with `NodeContext::latency`, and records on its thread:

```rust
use std::rc::Rc;

use nodenative::config::parse_yaml;
use nodenative::latency::{LatencyRecorder, cpu_ticks};
use nodenative::{Engine, LatencyMonitor, LatencyOptions, Node, NodeContext, NodeResult, Registry};

struct OrderNode {
    latency: Rc<LatencyRecorder>,
}

impl Node for OrderNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let options = LatencyOptions { log: true, ..LatencyOptions::default() };
        Ok(Self { latency: ctx.latency("order", options)? })
    }
}

impl OrderNode {
    fn order(&self) {
        let start = cpu_ticks();
        // ... the stage
        self.latency.record_since(start);
    }
}

let mut registry = Registry::new();
registry.add_node::<OrderNode>("Order").unwrap();
let mut engine = Engine::new(registry);
let config = "nodes:\n  - { type: Order, name: orders, thread: work }";
engine.configure(&parse_yaml(config, "app.yaml").unwrap()).unwrap();
engine.start().unwrap();
engine.with_node("orders", |node: &OrderNode| node.order()).unwrap();
let logged = engine.with_node("latency", |monitor: &LatencyMonitor| {
    monitor.collect();
    monitor.logged()
});
assert_eq!(logged.unwrap(), 1);
engine.stop().unwrap();
```

A stage has 1 to 15 bytes, once per node. `NodeContext::latency_param` reads `latency` of the params, as the network
nodes do. Without the engine, `latency::latency_reporter` gives the two ends of one histogram: a `LatencyRecorder` for
the thread that measures, and a `LatencyCollector` for the one that reads the stats.

## Different from the C++ version

| C++ | Rust | Why |
|---|---|---|
| `LatencyReporter`, one object | `LatencyRecorder` and `LatencyCollector` | The recorder can't be shared between threads (`!Sync`), so only its thread records. |
| `engine.addLatency(node, stage, options)` | `ctx.latency(stage, options)` | The context knows the node. |
| A node that measures nothing answers on a timer of the monitor | Its thread answers in each turn | A thread with a stage turns all the time, with its `wait`. |
| `thread`: libuv by default | `thread`: `latency` by default | The engine has no libuv thread. |
| Stages of the UdpPublisher, UdpSubscriber and ShmSubscriber | Those of the UDP nodes, `send` and `publish`; not the ShmSubscriber's | Shared memory comes later. |
