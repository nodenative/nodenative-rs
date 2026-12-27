//! Pollers that say when they have work: a thread that sleeps wakes for their timers, and not every interval

use std::cell::Cell;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use nodenative::config::parse_yaml;
use nodenative::{Engine, Node, NodeContext, NodeResult, Registry};
use serde::Deserialize;

/// The runs of the timers of all nodes
static FIRED: AtomicU64 = AtomicU64::new(0);
/// The tests run one after the other: they share the statics
static SERIAL: Mutex<()> = Mutex::new(());

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    /// Milliseconds from one run of its timer to the next; none: no timer
    every: Option<u64>,
    /// With `poll_input_due`, not `poll_due`
    #[serde(default)]
    input: bool,
    /// With `poll`: it doesn't say when it has work
    #[serde(default)]
    plain: bool,
}

/// A timer: it runs `every` after its last run, which `due` says
struct TimerNode {
    every: Option<Duration>,
    next: Cell<Option<Instant>>,
    fired: Cell<u64>,
}

impl Node for TimerNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let Params { every, input, plain } = ctx.params()?;
        match (plain, input) {
            (true, _) => ctx.poll(Self::poll),
            (false, false) => ctx.poll_due(Self::poll, Self::due),
            (false, true) => ctx.poll_input_due(Self::poll, Self::due),
        }
        let every = every.map(Duration::from_millis);
        Ok(Self { every, next: Cell::new(every.map(|every| Instant::now() + every)), fired: Cell::new(0) })
    }
}

impl TimerNode {
    fn poll(&self) -> bool {
        let (Some(every), Some(next)) = (self.every, self.next.get()) else { return false };
        let now = Instant::now();
        if now < next {
            return false;
        }
        self.next.set(Some(now + every));
        self.fired.set(self.fired.get() + 1);
        FIRED.fetch_add(1, Ordering::Relaxed);
        true
    }

    fn due(&self) -> Option<Instant> {
        self.next.get()
    }
}

fn engine(config: &str) -> Engine {
    FIRED.store(0, Ordering::Relaxed);
    let mut registry = Registry::new();
    registry.add_node::<TimerNode>("Timer").unwrap();
    let mut engine = Engine::new(registry);
    engine.configure(&parse_yaml(config, "due.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    engine
}

/// The runs of the timer of a node
fn fired(engine: &mut Engine, node: &str) -> u64 {
    engine.with_node(node, |node: &TimerNode| node.fired.get()).unwrap()
}

/// Sleeps of thread `io` over `time`, from when it sleeps
fn slept_over(engine: &Engine, time: Duration) -> u64 {
    thread::sleep(Duration::from_millis(10)); // it sleeps after 1 ms
    let before = engine.sleeps("io").unwrap().slept;
    thread::sleep(time);
    engine.sleeps("io").unwrap().slept - before
}

/// The thread sleeps 10 s at a time when its nodes poll without a due: the timers wake it in time
#[test]
fn a_thread_that_sleeps_wakes_for_the_timers_of_its_nodes() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    for input in [false, true] {
        let mut engine = engine(&format!(
            "
threads: [{{ name: io, interval: 10s }}]
nodes:
  - {{ type: Timer, name: fast, thread: io, params: {{ every: 20, input: {input} }} }}
  - {{ type: Timer, name: slow, thread: io, params: {{ every: 70, input: {input} }} }}
"
        ));
        let slept = slept_over(&engine, Duration::from_millis(300));
        let (fast, slow) = (fired(&mut engine, "fast"), fired(&mut engine, "slow"));
        // 15 and 4 runs in 300 ms, each after a sleep. Windows rounds a wait up to the tick of its clock, 15.6 ms by
        // default: 20 ms take 31, 70 take 78, and 9 and 3 runs came on its CI.
        let (least_fast, least_slow) = if cfg!(windows) { (6, 2) } else { (10, 3) };
        assert!(fast >= least_fast && slow >= least_slow, "input {input}: {fast} and {slow} runs in 300 ms");
        assert!(slept <= 2 * (fast + slow) + 5, "input {input}: {slept} sleeps for {fast} and {slow} runs");
        engine.stop().unwrap();
    }
}

/// Without a timer, nothing wakes it: its interval is for the nodes that poll without a due
#[test]
fn a_node_without_a_timer_does_not_wake_its_thread() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine = engine(
        "
threads: [{ name: io, interval: 1ms }]
nodes: [{ type: Timer, name: idle, thread: io, params: {} }]
",
    );
    let slept = slept_over(&engine, Duration::from_millis(100));
    assert!(slept <= 2, "{slept} sleeps in 100 ms, of 1 ms with the interval");
    engine.stop().unwrap();
}

/// A node that polls without a due on the thread: the interval goes on
#[test]
fn a_node_that_polls_without_a_due_keeps_the_interval() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine = engine(
        "
threads: [{ name: io, interval: 20ms }]
nodes:
  - { type: Timer, name: idle, thread: io, params: {} }
  - { type: Timer, name: plain, thread: io, params: { plain: true } }
",
    );
    let slept = slept_over(&engine, Duration::from_millis(300));
    assert!((3..=30).contains(&slept), "{slept} sleeps in 300 ms: 15 of 20 ms");
    engine.stop().unwrap();
}

/// `Engine::run` looks for its stop every 10 ms at least: a timer of 2 ms comes before. Not on Windows, which rounds
/// both waits up to the tick of its clock, 15.6 ms by default: 20 runs took 272 ms on its CI.
#[test]
#[cfg_attr(windows, ignore = "Windows rounds a wait of 2 ms and one of 10 ms up to the same tick")]
fn the_engine_thread_wakes_for_the_timers_of_its_nodes() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine = engine(
        "
threads: [{ name: engine, interval: 10s }]
nodes: [{ type: Timer, name: fast, params: { every: 2 } }]
",
    );
    let start = Instant::now();
    engine.run(|| FIRED.load(Ordering::Relaxed) >= 20).unwrap();
    let time = start.elapsed();
    // 40 ms; 200 ms when it wakes every 10 ms
    assert!(time < Duration::from_millis(150), "20 runs in {time:?}");
    engine.stop().unwrap();
}
