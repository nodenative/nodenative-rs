//! Latencies that nodes measure, and the LatencyMonitor: the cases of `test/engine/Latency_test.cpp` of the C++
//! nodenative

use std::rc::Rc;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use nodenative_config::parse_yaml;
use nodenative_core::latency::{LatencyBuckets, LatencyMsg, LatencyRecorder};
use nodenative_core::{NoSymbol, Record, SymbolId};
use nodenative_engine::{
    Engine, LatencyConfig, LatencyMonitor, LatencyOptions, Node, NodeContext, NodeResult, Registry,
};
use serde::Deserialize;

/// The tests share SINK
static SERIAL: Mutex<()> = Mutex::new(());
/// What the sinks got, also after the stop
static SINK: Mutex<Vec<LatencyMsg>> = Mutex::new(Vec::new());

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TimedParams {
    #[serde(default = "yes")]
    log: bool,
    #[serde(default)]
    publish: bool,
    #[serde(default)]
    stage: Option<String>,
    /// Each turn of its thread takes this long, in ms: it answers the monitor that late
    #[serde(default)]
    busy: u64,
}

fn yes() -> bool {
    true
}

/// Measures the stage `work` (or the one of its params), as its params say; polls `busy` ms each turn
struct TimedNode {
    latency: Rc<LatencyRecorder>,
}

impl Node for TimedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let TimedParams { log, publish, stage, busy } = ctx.params()?;
        if busy > 0 {
            ctx.poll(move |_| {
                std::thread::sleep(Duration::from_millis(busy));
                false
            });
        }
        let stage = stage.unwrap_or_else(|| "work".into());
        let latency = ctx.latency(&stage, LatencyOptions { log, publish, buckets: None })?;
        if stage == "twice" {
            ctx.latency(&stage, LatencyOptions { log, publish, buckets: None })?;
        }
        Ok(Self { latency })
    }
}

/// Measures as `latency` of its params says
struct ParamNode {
    latency: Option<Rc<LatencyRecorder>>,
}

impl Node for ParamNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        Ok(Self { latency: ctx.latency_param("send")? })
    }
}

/// Keeps the LatencyMsg it gets in SINK
struct SinkNode;

impl Node for SinkNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let name = ctx.subscribe_name("latency", "Latency")?;
        ctx.subscribe::<_, NoSymbol>(&name, |_: &Self, symbol, message: &LatencyMsg| {
            assert_eq!(symbol, SymbolId::UNDEFINED);
            SINK.lock().unwrap().push(*message);
        })?;
        Ok(Self)
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry.add_node::<TimedNode>("Timed").unwrap();
    registry.add_node::<ParamNode>("Param").unwrap();
    registry.add_node::<SinkNode>("Sink").unwrap();
    registry
}

fn configured(config: &str) -> Result<Engine, String> {
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(config, "a.yaml").unwrap()).map_err(|e| e.to_string())?;
    Ok(engine)
}

fn error(config: &str) -> String {
    match configured(config) {
        Ok(mut engine) => engine.start().map_or_else(|e| e.to_string(), |()| "no error".into()),
        Err(e) => e,
    }
}

/// The column of `text` in the line `line` (from 1) of `config`
fn column(config: &str, line: usize, text: &str) -> usize {
    config.lines().nth(line - 1).unwrap().find(text).unwrap() + 1
}

fn record(engine: &mut Engine, node: &str, nanos: &'static [u64]) {
    engine
        .with_node(node, move |node: &TimedNode| {
            for &value in nanos {
                node.latency.record_nanos(value);
            }
        })
        .unwrap();
}

/// A round of the monitor, now: logged, published
fn collect(engine: &mut Engine) -> (u64, u64) {
    engine
        .with_node("latency", |monitor: &LatencyMonitor| {
            monitor.collect();
            (monitor.logged(), monitor.published())
        })
        .unwrap()
}

#[test]
fn no_monitor_without_latency() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine = configured("nodes:\n  - { type: Param, thread: a }").unwrap();
    engine.start().unwrap();
    assert_eq!(engine.node_names().collect::<Vec<_>>(), ["Param"]);
    assert!(engine.with_node("Param", |node: &ParamNode| node.latency.is_none()).unwrap());
}

#[test]
fn errors() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let node =
        |params: &str| format!("nodes:\n  - {{ type: Timed, name: t, thread: a, params: {{ {params} }} }}");
    assert_eq!(error(&node("stage: twice")), "node t, new: the latency twice is there twice");
    assert_eq!(
        error(&node("log: false")),
        "node t, new: a latency work that is neither logged nor published"
    );
    assert_eq!(
        error(&node("stage: a stage too long")),
        "node t, new: a latency stage of 1 to 15 bytes, not \"a stage too long\""
    );

    // The section of the config
    let section = |text: &str| error(&format!("latency: {{ {text} }}"));
    assert!(section("every: 1s").starts_with("a.yaml:1:"), "{}", section("every: 1s"));
    assert!(section("every: 1s").contains("unknown field `every`"), "{}", section("every: 1s"));
    let size = "bucketSize: 100ns";
    assert_eq!(
        section(size),
        format!(
            "a.yaml:1:{}: bucketSize: a power of 2 nanoseconds (1ns, 2ns, 4ns ... 32ns, 64ns ...), not 100ns",
            12 + size.find("100").unwrap()
        )
    );
    assert_eq!(section("bucketCount: 0"), "a.yaml:1:25: bucketCount: 1 to 16777216, not 0");
    assert_eq!(section("interval: 100us"), "a.yaml:1:22: interval: 1ms at least");
    assert_eq!(section("message: ''"), "a.yaml:1:21: the latency message needs a name");
    assert_eq!(section("thread: ''"), "a.yaml:1:20: the latency monitor needs a thread of its own");
    let monitor = "nodes:\n  - { type: LatencyMonitor, thread: x }";
    assert_eq!(
        error(monitor),
        format!(
            "a.yaml:2:{}: the engine adds the LatencyMonitor: the latency section of the config sets it",
            column(monitor, 2, "LatencyMonitor")
        )
    );
    let named = "latency: {}\nnodes:\n  - { type: Param, name: latency }";
    assert_eq!(error(named), "latency: a node is named latency: the latency monitor needs that name");

    // In the params of a node
    let param = |text: &str| {
        format!("nodes:\n  - {{ type: Param, name: p, thread: a, params: {{ latency: {text} }} }}")
    };
    let neither = param("{ bucketSize: 64ns }");
    assert_eq!(
        error(&neither),
        format!(
            "node p, new: a.yaml:2:{}: latency: log, publish or both",
            column(&neither, 2, "{ bucketSize")
        )
    );
    let count = param("{ log: true, bucketCount: 0 }");
    assert_eq!(
        error(&count),
        format!("node p, new: a.yaml:2:{}: bucketCount: 1 to 16777216, not 0", column(&count, 2, "0 }"))
    );
    let text = param("often");
    assert_eq!(
        error(&text),
        format!(
            "node p, new: a.yaml:2:{}: latency: true, or a map with log, publish, startOffset, bucketSize, bucketCount",
            column(&text, 2, "often")
        )
    );
    assert!(error(&param("{ log: true, every: 1s }")).contains("unknown field `every`"));

    let mut engine = Engine::new(registry());
    let wrong = LatencyConfig { interval: Duration::ZERO, ..LatencyConfig::default() };
    assert_eq!(engine.set_latency(wrong).unwrap_err().to_string(), "latency: interval: 1ms at least");
    engine.start().unwrap();
    assert_eq!(
        engine.set_latency(LatencyConfig::default()).unwrap_err().to_string(),
        "the latency config is added after the start"
    );
}

/// The section alone adds the monitor, on a thread of the threads section, with the buckets of the nodes; it logs and
/// publishes what the nodes ask
#[test]
fn monitor() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    SINK.lock().unwrap().clear();
    let mut engine = configured(
        "
threads:
  - { name: stats, wait: yield }
latency: { interval: 1h, thread: stats, message: Lat, startOffset: 1us, bucketSize: 1ns, bucketCount: 200000 }
nodes:
  - { type: Timed, name: logged, thread: work }
  - { type: Timed, name: published, thread: work, params: { log: false, publish: true } }
  - { type: Timed, name: both, thread: work, params: { publish: true } }
  - { type: Timed, name: engine }
  - { type: Param, name: param, thread: work, params: { latency: { publish: true, bucketCount: 10 } } }
  - { type: Sink, thread: stats, subscribe: { latency: Lat } }
",
    )
    .unwrap();
    assert_eq!(engine.latency_config().buckets.bucket_count, 200_000);
    engine.start().unwrap();
    assert_eq!(engine.node_names().last(), Some("latency"), "added at the start, as the last node");
    assert_eq!(engine.node_info("latency").unwrap().thread.as_deref(), Some("stats"));

    record(&mut engine, "logged", &[1, 2, 3]); // lower outliers
    let micros: &'static [u64] = Vec::leak((1..=100).map(|i| i * 1000).collect());
    record(&mut engine, "published", micros);
    record(&mut engine, "both", &[5000]);
    record(&mut engine, "engine", &[3000]); // this thread: it answers when it records again, or polls
    let buckets = engine
        .with_node("param", |node: &ParamNode| {
            node.latency.as_ref().unwrap().record_nanos(10);
        })
        .map(|()| LatencyBuckets { bucket_count: 10, ..engine.latency_config().buckets });
    assert_eq!(buckets.unwrap().end(), Duration::from_nanos(1010));
    assert_eq!(collect(&mut engine), (2, 3), "logged: logged and both; published: published, both and param");
    assert_eq!(collect(&mut engine), (2, 3), "nothing measured: nothing reported");
    {
        let sink = SINK.lock().unwrap();
        assert_eq!(sink.len(), 3);
        let first = &sink[0];
        assert_eq!((first.node_name(), first.stage_name()), ("published", "work"));
        assert_eq!((first.count, first.lower_outliers, first.upper_outliers), (100, 0, 0));
        assert_eq!(
            (first.min, first.max, first.mean, first.p50, first.p99),
            (1000, 100_000, 50_500, 50_000, 99_000)
        );
        assert!(first.interval > 0 && first.time > 0);
        assert_eq!((sink[1].node_name(), sink[1].count), ("both", 1));
        assert_eq!((sink[2].node_name(), sink[2].stage_name(), sink[2].lower_outliers), ("param", "send", 1));
    }

    // The node of the engine's thread answers when the thread turns: its first measure is reported then, not lost
    engine.poll();
    assert_eq!(collect(&mut engine), (3, 3));

    // What is measured before the stop is reported at the stop
    record(&mut engine, "both", &[7000]);
    engine.stop().unwrap();
    let sink = SINK.lock().unwrap();
    assert_eq!(sink.len(), 4);
    assert_eq!((sink[3].node_name(), sink[3].count, sink[3].min), ("both", 1, 7000));
}

/// The monitor asks, then wakes the thread: a thread that wakes before the request would find nothing to answer, and
/// sleep again until a message comes. Windows often runs the woken thread before the one that wakes it; here it
/// happened about once in a thousand rounds.
#[test]
fn a_thread_that_sleeps_answers_each_round() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine = configured(
        "
threads: [{ name: work, wait: sleep }]
latency: { interval: 1h }
nodes:
  - { type: Timed, name: timed, thread: work }
",
    )
    .unwrap();
    engine.start().unwrap();
    for round in 1..=1000 {
        record(&mut engine, "timed", &[1000]);
        let deadline = Instant::now() + Duration::from_secs(10);
        while !engine.sleeps("work").unwrap().asleep {
            assert!(Instant::now() < deadline, "round {round}: the thread sleeps");
            std::thread::yield_now();
        }
        assert_eq!(collect(&mut engine), (round, 0), "round {round}: the thread answered");
    }
    engine.stop().unwrap();
}

/// The monitor wakes its thread for its rounds, and to look for the answers: not every interval of the thread
#[test]
fn the_monitor_wakes_its_thread_for_its_rounds() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let config = |rounds: &str, interval: &str| {
        format!(
            "
threads: [{{ name: work, wait: sleep }}, {{ name: latency, interval: {interval} }}]
latency: {{ interval: {rounds} }}
nodes:
  - {{ type: Timed, name: timed, thread: work, params: {{ busy: 5, publish: true }} }}
  - {{ type: Sink, thread: latency }}
"
        )
    };
    // A round a second, on a thread whose interval is 10 s: it publishes when the answer comes, 5 ms after the
    // question, not at the next round. The test reads SINK: a call to the monitor would wake its thread.
    SINK.lock().unwrap().clear();
    let mut engine = configured(&config("1s", "10s")).unwrap();
    engine.start().unwrap();
    let start = Instant::now();
    record(&mut engine, "timed", &[1000]);
    while SINK.lock().unwrap().is_empty() {
        assert!(start.elapsed() < Duration::from_millis(1500), "no round in 1.5 s");
        std::thread::sleep(Duration::from_millis(1));
    }
    engine.stop().unwrap();

    // No round for an hour: the thread sleeps, also with an interval of 1 ms
    let mut engine = configured(&config("1h", "1ms")).unwrap();
    engine.start().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !engine.sleeps("latency").unwrap().asleep {
        assert!(Instant::now() < deadline, "the thread sleeps");
        std::thread::yield_now();
    }
    // The commands of the start rouse it: its next sleep returns at once
    std::thread::sleep(Duration::from_millis(20));
    let before = engine.sleeps("latency").unwrap().slept;
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(engine.sleeps("latency").unwrap().slept, before);
    engine.stop().unwrap();
}

/// A long node name is cut at a character in the message
#[test]
fn message() {
    let stats = Default::default();
    let message =
        LatencyMsg::new(&"é".repeat(30), "send", std::time::SystemTime::now(), Duration::ZERO, &stats);
    assert_eq!(message.node_name(), "é".repeat(23), "46 bytes, then 0");
    assert_eq!(message.stage_name(), "send");
    assert_eq!(LatencyMsg::INFO.size, 18 * 8 + 48 + 16, "the layout of the C++ LatencyMsg");
}
