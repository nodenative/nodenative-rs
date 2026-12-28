//! ThrottleDisruptor nodes: at most one message in an interval for each message name and symbol, between threads

use std::cell::{Cell, RefCell};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use nodenative::config::parse_yaml;
use nodenative::{
    Engine, MainSymbol, Node, NodeContext, NodeResult, Publisher, Registry, SymbolId, SymbolIdOf, message,
};
use serde::Deserialize;

#[message("md.Tick", version = 1)]
struct TickMsg {
    /// Always 0: the throttle reads `time`, not the first timestamp
    #[timestamp]
    sent: i64,
    #[timestamp]
    time: i64,
    seq: u64,
}

#[message("md.Plain", version = 1)]
struct PlainMsg {
    seq: u64,
}

#[message("md.Times", version = 1)]
struct TimesMsg {
    /// Two of them
    #[timestamp]
    time: [i64; 2],
}

#[message("md.Clock", version = 1)]
struct ClockMsg {
    /// Not a timestamp
    time: i64,
}

/// The tests run one after the other: their threads spin, and the feeds in lockstep share `ARRIVED`
static SERIAL: Mutex<()> = Mutex::new(());
/// How many times the feeds in lockstep came to the barrier
static ARRIVED: AtomicU64 = AtomicU64::new(0);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FeedParams {
    /// `[symbol, time]`, -1 for no symbol: the seq of a tick is its index
    ticks: Vec<(i64, i64)>,
    #[serde(default)]
    name: Option<String>,
    /// Rounds in its poller, in lockstep with another feed: each publishes the same time twice, of symbol 0
    #[serde(default)]
    lockstep: u64,
}

/// Publishes its ticks at the start, then its rounds
struct FeedNode {
    ticks: Vec<(i64, i64)>,
    lockstep: u64,
    rounds: Cell<u64>,
    publisher: Publisher<TickMsg, MainSymbol>,
}

impl Node for FeedNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let params: FeedParams = ctx.params()?;
        let name = params.name.as_deref().unwrap_or("Ticks");
        ctx.poll(Self::poll);
        Ok(Self {
            ticks: params.ticks,
            lockstep: params.lockstep,
            rounds: Cell::new(0),
            publisher: ctx.publisher::<_, MainSymbol>(name, &[])?,
        })
    }

    fn start_publish(&self) -> NodeResult {
        for (seq, &(symbol, time)) in self.ticks.iter().enumerate() {
            let symbol = u64::try_from(symbol).map_or(SymbolId::UNDEFINED, SymbolId);
            self.publisher
                .publish(SymbolIdOf::new(symbol), &TickMsg { sent: 0, time, seq: seq as u64 })
                .unwrap();
        }
        Ok(())
    }
}

impl FeedNode {
    /// A round: both feeds publish time 10 * round at once, then again. One passes; then both drop it at once.
    fn poll(&self) -> bool {
        let round = self.rounds.get();
        if round >= self.lockstep {
            return false;
        }
        self.rounds.set(round + 1);
        ARRIVED.fetch_add(1, Ordering::SeqCst);
        while ARRIVED.load(Ordering::SeqCst) < 2 * (round + 1) {
            std::hint::spin_loop();
        }
        let tick = TickMsg { sent: 0, time: 10 * round as i64, seq: round };
        self.publisher.publish(SymbolIdOf::new(SymbolId(0)), &tick).unwrap();
        self.publisher.publish(SymbolIdOf::new(SymbolId(0)), &tick).unwrap();
        true
    }
}

/// Keeps the name, symbol and seq of each tick it gets
#[derive(Default)]
struct KeepNode {
    got: RefCell<Vec<(&'static str, u64, u64)>>,
}

impl Node for KeepNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        for name in ["Ticks", "Trades"] {
            ctx.subscribe::<_, MainSymbol>(name, move |node: &Self, symbol, tick: &TickMsg| {
                node.got.borrow_mut().push((name, symbol.id.0, tick.seq))
            })?;
        }
        Ok(Self::default())
    }
}

/// Publishes other types
struct OtherNode {
    _plain: Publisher<PlainMsg, MainSymbol>,
    _clock: Publisher<ClockMsg, MainSymbol>,
    _times: Publisher<TimesMsg, MainSymbol>,
}

impl Node for OtherNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        Ok(Self {
            _plain: ctx.publisher::<_, MainSymbol>("Plain", &[])?,
            _clock: ctx.publisher::<_, MainSymbol>("Clock", &[])?,
            _times: ctx.publisher::<_, MainSymbol>("Times", &[])?,
        })
    }
}

/// Subscribes the other types
struct OtherKeepNode;

impl Node for OtherKeepNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe::<_, MainSymbol>("Plain", |_: &Self, _, _: &PlainMsg| {})?;
        ctx.subscribe::<_, MainSymbol>("Clock", |_: &Self, _, _: &ClockMsg| {})?;
        ctx.subscribe::<_, MainSymbol>("Times", |_: &Self, _, _: &TimesMsg| {})?;
        Ok(Self)
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry.add_message::<TickMsg>().unwrap().add_message::<PlainMsg>().unwrap();
    registry.add_message::<ClockMsg>().unwrap().add_message::<TimesMsg>().unwrap();
    registry.add_node::<FeedNode>("Feed").unwrap().add_node::<KeepNode>("Keep").unwrap();
    registry.add_node::<OtherNode>("Other").unwrap().add_node::<OtherKeepNode>("OtherKeep").unwrap();
    registry
}

fn start(config: &str) -> Engine {
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(config, "a.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    engine.stop().unwrap();
    engine
}

fn got(engine: &mut Engine, node: &str) -> Vec<(&'static str, u64, u64)> {
    engine.with_node(node, |node: &KeepNode| node.got.borrow().clone()).unwrap()
}

fn start_error(config: &str) -> String {
    let mut engine = Engine::new(registry());
    match engine.configure(&parse_yaml(config, "a.yaml").unwrap()) {
        Ok(()) => engine.start().unwrap_err().to_string(),
        Err(e) => e.to_string(),
    }
}

#[test]
fn one_message_in_an_interval_for_each_symbol() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // Symbols 0 and 1 apart; 7, 9 and none are outside the table of 4 and share one interval, not the one of 3
    let ticks = "[[0, 1000], [1, 1000], [0, 1050], [0, 1099], [1, 1100], [0, 1100], [0, 1150], [0, 1300], \
                 [7, 0], [9, 50], [-1, 100], [9, 100], [0, -5], [2, -1000000], [3, 150]]";
    let config = format!(
        "
symbols: [{{ type: main, capacity: 4 }}]
nodes:
  - {{ type: Feed, name: feed, thread: io, params: {{ ticks: {ticks} }} }}
  - {{ type: Feed, name: trades, thread: io, params: {{ ticks: [[0, 0], [0, 999], [0, 1000]], name: Trades }} }}
  - {{ type: Keep, name: here, thread: io }}
  - {{ type: Keep, name: there }}
  - {{ type: ThrottleDisruptor, name: slow, params: {{ capacity: 64, symbols: main, messages: {{ Ticks: 100ns, '/T.*/': 1us }} }} }}
"
    );
    let mut engine = start(&config);
    let slow = engine.disruptor("slow").unwrap();
    assert_eq!(
        slow.to_string(),
        "throttle disruptor slow (main, 4 symbols): messages Ticks every 100ns, Trades every 1us; from io; to engine; \
         64 slots of 32 bytes"
    );
    assert_eq!(slow.messages(), ["Ticks", "Trades"]);
    assert_eq!(
        (slow.interval("Ticks"), slow.interval("Trades"), slow.interval("Other")),
        (Some(Duration::from_nanos(100)), Some(Duration::from_micros(1)), None)
    );
    assert_eq!((slow.dropped("Ticks"), slow.dropped("Trades"), slow.dropped("Other")), (6, 1, 0));
    let mut there = got(&mut engine, "there");
    there.sort();
    let passed = [
        ("Ticks", 0, 0),
        ("Ticks", 0, 5),
        ("Ticks", 0, 7),
        ("Ticks", 1, 1),
        ("Ticks", 1, 4),
        ("Ticks", 2, 13),
        ("Ticks", 3, 14),
        ("Ticks", 7, 8),
        ("Ticks", SymbolId::UNDEFINED.0, 10),
        ("Trades", 0, 0),
        ("Trades", 0, 2),
    ];
    assert_eq!(there, passed);
    assert_eq!(got(&mut engine, "here").len(), 18, "on its own thread, a node gets them all");
    let disruptor = "  - { type: Disruptor, name: bus, params: { capacity: 8, messages: [Ticks] } }";
    let plain = config
        .replace("ThrottleDisruptor, name: slow", "Disruptor, name: slow")
        .replace("symbols: main, messages: { Ticks: 100ns, '/T.*/': 1us }", "messages: [Ticks, Trades]");
    assert!(!plain.contains(disruptor));
    let mut engine = start(&plain);
    assert_eq!(got(&mut engine, "there").len(), 18, "a Disruptor drops none");
    assert_eq!(engine.disruptor("slow").unwrap().dropped("Ticks"), 0);
    assert_eq!(engine.disruptor("slow").unwrap().interval("Ticks"), None);
}

/// Two threads publish the same times of one symbol at once: each time passes once, and every drop is counted
#[test]
fn two_publishing_threads() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    ARRIVED.store(0, Ordering::SeqCst);
    const ROUNDS: u64 = 20_000;
    let config = format!(
        "
symbols: [{{ type: main, capacity: 1 }}]
threads: [{{ name: a, wait: spin }}, {{ name: b, wait: spin }}]
nodes:
  - {{ type: Feed, name: a, thread: a, params: {{ ticks: [], lockstep: {ROUNDS} }} }}
  - {{ type: Feed, name: b, thread: b, params: {{ ticks: [], lockstep: {ROUNDS} }} }}
  - {{ type: Feed, name: trades, thread: b, params: {{ ticks: [], name: Trades }} }}
  - {{ type: Keep, name: there }}
  - {{ type: ThrottleDisruptor, name: slow, params: {{ capacity: 2, symbols: main, messages: {{ Ticks: 10ns }}, fullDisruptorReport: true }} }}
  - {{ type: Disruptor, name: bus, params: {{ capacity: 8, messages: [Trades] }} }}
"
    );
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(&config, "a.yaml").unwrap()).unwrap();
    engine.start().unwrap();
    let rounds =
        |engine: &mut Engine, feed| engine.with_node(feed, |feed: &FeedNode| feed.rounds.get()).unwrap();
    while rounds(&mut engine, "a") < ROUNDS || rounds(&mut engine, "b") < ROUNDS {
        engine.poll();
    }
    engine.stop().unwrap();
    let slow = engine.disruptor("slow").unwrap();
    assert_eq!(slow.dropped("Ticks"), 3 * ROUNDS);
    assert!(slow.full_count() > 0, "a ring of 2 slots");
    assert_eq!(slow.messages(), ["Ticks"], "Trades go through the other one");
    let mut seqs: Vec<u64> = got(&mut engine, "there").iter().map(|&(_, _, seq)| seq).collect();
    seqs.sort_unstable();
    assert_eq!(seqs, (0..ROUNDS).collect::<Vec<_>>());
}

#[test]
fn errors() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let nodes = "symbols: [{ type: main, capacity: 4 }]\nnodes:\n  - { type: Other, thread: io }\n  - { type: \
                 OtherKeep }\n";
    let throttle = |params: &str| {
        format!("{nodes}  - {{ type: ThrottleDisruptor, name: slow, params: {{ {params} }} }}\n")
    };
    let others = "  - { type: Disruptor, name: bus, params: { capacity: 8, messages: [Clock, Times] } }";
    assert_eq!(
        start_error(&(throttle("capacity: 8, symbols: main, messages: { Plain: 1ms }") + others)),
        "disruptor slow: message Plain of type md.Plain v1 has no timestamp field time: a ThrottleDisruptor needs it \
         to measure the interval"
    );
    assert_eq!(
        start_error(&throttle("capacity: 8, symbols: main, messages: { '/.*/': 1ms }")),
        "disruptor slow: message Clock of type md.Clock v1 has no timestamp field time: a ThrottleDisruptor needs it \
         to measure the interval"
    );
    assert_eq!(
        start_error(
            &(throttle("capacity: 8, symbols: main, messages: { Times: 1ms }")
                + &others.replace("Times", "Plain"))
        ),
        "disruptor slow: message Times of type md.Times v1 has no timestamp field time: a ThrottleDisruptor needs it \
         to measure the interval"
    );
    let map = "a.yaml:5:92: messages: a map of message names or /regular expressions/ to intervals, e.g. Quotes: 100ms";
    assert_eq!(start_error(&throttle("capacity: 8, symbols: main, messages: [Plain]")), map);
    assert_eq!(start_error(&throttle("capacity: 8, symbols: main, messages: {}")), map);
    assert_eq!(
        start_error(&throttle("capacity: 8, symbols: main, messages: { Plain: 1ms, '': 1ms }")),
        "a.yaml:5:106: a message name can't be empty"
    );
    assert_eq!(
        start_error(&throttle("capacity: 8, symbols: main, messages: { Plain: 1ms, '/(/': 1ms }"))
            .split(':')
            .take(4)
            .collect::<Vec<_>>()
            .join(":"),
        "a.yaml:5:106: wrong regular expression /(/"
    );
    assert_eq!(
        start_error(&throttle("capacity: 8, symbols: main, messages: { Plain: 1ms, Clock: '0' }")),
        "a.yaml:5:113: an interval must be positive"
    );
    assert_eq!(
        start_error(&throttle("capacity: 8, symbols: main, messages: { Plain: 1 }")),
        "a.yaml:5:101: the duration 1 has no unit"
    );
    assert_eq!(
        start_error(&throttle("capacity: 8, symbols: main, messages: { Plain: 1x }")),
        "a.yaml:5:101: wrong duration 1x: the units are ns, us, ms, s, m, h, d, w, M, Y"
    );
    assert_eq!(
        start_error(&throttle("capacity: 8, symbols: main, messages: { Plain: [1ms] }"))
            .split(", ")
            .next()
            .unwrap(),
        "a.yaml:5:101: invalid type: sequence"
    );
    assert_eq!(
        start_error(&throttle("capacity: 8, symbols: other, messages: { Plain: 1ms }")),
        "a.yaml:5:76: unknown symbol type other"
    );
    assert_eq!(
        start_error(&throttle("capacity: 1, symbols: main, messages: { Plain: 1ms }")),
        "a.yaml:5:64: capacity: from 2 to 2^31 slots"
    );
    assert!(
        start_error(&throttle("capacity: 8, messages: { Plain: 1ms }")).contains("missing field `symbols`"),
        "{}",
        start_error(&throttle("capacity: 8, messages: { Plain: 1ms }"))
    );
    assert!(
        start_error(&throttle("capacity: 8, symbols: main, messages: { Plain: 1ms }, shm: true"))
            .contains("unknown field `shm`")
    );
    assert_eq!(
        start_error("nodes: [{ type: ThrottleDisruptor, publish: { a: A } }]"),
        "a.yaml:1:45: a ThrottleDisruptor has no publish: it is between the threads"
    );
    assert_eq!(
        start_error("nodes: [{ type: ThrottleDisruptor }]"),
        "a.yaml:1:9: a ThrottleDisruptor needs params: capacity, symbols and messages"
    );
    assert_eq!(
        Registry::new().add_node::<FeedNode>("ThrottleDisruptor").map(drop).unwrap_err().to_string(),
        "node ThrottleDisruptor is a type of nodenative"
    );
}
