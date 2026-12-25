//! The `Disruptor`, `ThrottleDisruptor` and `ConflatedDisruptor` nodes of a config: they carry messages between the
//! threads of the engine. See `doc/threads.md`.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use nodenative_channel as channel;
use nodenative_config::{ConfigError, duration};
use nodenative_core::text::format_duration;
use nodenative_core::{FieldType, RecordInfo, SymbolId};
use parking_lot::Mutex;
use serde::Deserialize;
use tracing::warn;

use crate::filter::Filter;
use crate::local::Shared;
use crate::node::NodeInfo;

/// The node type of the config
pub(crate) const TYPE: &str = "Disruptor";
/// The same, which forwards at most one message in an interval for each message name and symbol
pub(crate) const THROTTLE: &str = "ThrottleDisruptor";
/// The same, which gives each thread the latest message of each name and symbol, and never waits
pub(crate) const CONFLATED: &str = "ConflatedDisruptor";
/// Whether a node type of the config is one of them
pub(crate) fn is_disruptor(node_type: &str) -> bool {
    [TYPE, THROTTLE, CONFLATED].contains(&node_type)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Params {
    capacity: usize,
    #[serde(rename = "messages")]
    _messages: serde::de::IgnoredAny,
    threads: Option<Vec<String>>,
    #[serde(default)]
    full_disruptor_report: bool,
    #[serde(default = "ten_minutes", deserialize_with = "duration::deserialize")]
    full_disruptor_interval: Duration,
    #[serde(default)]
    shm: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ThrottleParams {
    capacity: usize,
    symbols: String,
    #[serde(rename = "messages")]
    _messages: serde::de::IgnoredAny,
    threads: Option<Vec<String>>,
    #[serde(default)]
    full_disruptor_report: bool,
    #[serde(default = "ten_minutes", deserialize_with = "duration::deserialize")]
    full_disruptor_interval: Duration,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConflatedParams {
    symbols: String,
    #[serde(rename = "messages")]
    _messages: serde::de::IgnoredAny,
    threads: Option<Vec<String>>,
    #[serde(default = "two")]
    copies: usize,
    #[serde(default)]
    shm: bool,
}

fn two() -> usize {
    2
}

/// An interval of `messages` in the params of a ThrottleDisruptor
#[derive(Deserialize)]
struct Interval(#[serde(deserialize_with = "duration::deserialize")] Duration);

fn ten_minutes() -> Duration {
    Duration::from_secs(600)
}

/// What a `ThrottleDisruptor` has more
#[derive(Debug)]
struct Throttle {
    symbols: String,
    /// The capacity of the symbol table
    capacity: u64,
    /// By entry of `messages`
    intervals: Vec<Duration>,
}

/// What a `ConflatedDisruptor` has more
#[derive(Debug)]
struct Conflated {
    symbols: String,
    /// Of each message name: the symbols of the table, and one that those outside it share
    cells: u64,
    copies: usize,
}

/// A `Disruptor` of the config: a ring that carries message names to other threads. The engine creates it, and connects
/// it when it starts. A `ThrottleDisruptor` and a `ConflatedDisruptor` are one too.
///
/// Its `Display`: `disruptor toStrategy: messages Orders, Book; from feed; to strategy, risk; 1024 slots of 168 bytes`
#[derive(Debug)]
pub struct DisruptorNode {
    pub(crate) info: Arc<NodeInfo>,
    filter: Filter,
    /// Only to these; to any for `None`
    threads: Option<Vec<String>>,
    capacity: usize,
    report_interval: Option<Duration>,
    throttle: Option<Throttle>,
    conflated: Option<Conflated>,
    /// From the start
    running: Option<Running>,
}

#[derive(Debug)]
struct Running {
    messages: Vec<String>,
    carrier: Carrier,
}

/// What carries the messages
#[derive(Debug)]
enum Carrier {
    Ring {
        ring: channel::Disruptor,
        report: Option<Arc<FullReport>>,
        /// Of a ThrottleDisruptor, by message name
        gates: Vec<Arc<Gate>>,
    },
    Conflated {
        /// By message name
        caches: Vec<Arc<channel::LastValueCache>>,
        from: Vec<String>,
        to: Vec<String>,
        /// The slots of the ring of keys of each thread that receives
        slots: usize,
    },
}

impl DisruptorNode {
    /// A `Disruptor`, a `ThrottleDisruptor` or a `ConflatedDisruptor`. `shared` has the symbol tables.
    pub(crate) fn new(info: Arc<NodeInfo>, shared: &Shared) -> Result<Self, ConfigError> {
        let kind = info.node_type.as_str();
        for key in ["thread", "publish", "subscribe"] {
            if let Some(value) = info.config.get(key) {
                return Err(value.error(format!("a {kind} has no {key}: it is between the threads")));
            }
        }
        let needs = match kind {
            THROTTLE => "capacity, symbols and messages",
            CONFLATED => "symbols and messages",
            _ => "capacity and messages",
        };
        let params = info
            .config
            .get("params")
            .ok_or_else(|| info.config.error(format!("a {kind} needs params: {needs}")))?;
        let at = |key| params.get(key).unwrap_or(params);
        if kind == CONFLATED {
            let ConflatedParams { symbols, threads, copies, shm, .. } = params.to()?;
            if shm {
                return Err(at("shm").error("a ConflatedDisruptor in shared memory is not there yet"));
            }
            if !(1..=4).contains(&copies) {
                return Err(at("copies").error("copies: from 1 to 4"));
            }
            let capacity = shared.symbol_capacity(&symbols).map_err(|reason| at("symbols").error(reason))?;
            let cells = crate::conflated::cells(capacity).map_err(|reason| at("symbols").error(reason))?;
            return Ok(Self {
                filter: Filter::new(at("messages"))?,
                threads,
                capacity: 0,
                report_interval: None,
                throttle: None,
                conflated: Some(Conflated { symbols, cells, copies }),
                running: None,
                info,
            });
        }
        let (capacity, threads, report, interval, filter, throttle) = if kind == THROTTLE {
            let ThrottleParams {
                capacity,
                symbols,
                threads,
                full_disruptor_report,
                full_disruptor_interval,
                ..
            } = params.to()?;
            let (filter, values) = Filter::of_map(
                at("messages"),
                "messages: a map of message names or /regular expressions/ to intervals, e.g. Quotes: 100ms",
            )?;
            let mut intervals = Vec::new();
            for value in values {
                let Interval(interval) = value.to()?;
                if interval.is_zero() {
                    return Err(value.error("an interval must be positive"));
                }
                intervals.push(interval);
            }
            let capacity_of =
                shared.symbol_capacity(&symbols).map_err(|reason| at("symbols").error(reason))?;
            let throttle = Throttle { symbols, capacity: capacity_of, intervals };
            (capacity, threads, full_disruptor_report, full_disruptor_interval, filter, Some(throttle))
        } else {
            let Params { capacity, threads, full_disruptor_report, full_disruptor_interval, shm, .. } =
                params.to()?;
            if shm {
                return Err(at("shm").error("a Disruptor in shared memory is not there yet"));
            }
            (
                capacity,
                threads,
                full_disruptor_report,
                full_disruptor_interval,
                Filter::new(at("messages"))?,
                None,
            )
        };
        if !(2..=1 << 31).contains(&capacity) {
            return Err(at("capacity").error("capacity: from 2 to 2^31 slots"));
        }
        Ok(Self {
            filter,
            threads,
            capacity,
            report_interval: report.then_some(interval),
            throttle,
            conflated: None,
            running: None,
            info,
        })
    }

    pub fn name(&self) -> &str {
        &self.info.name
    }

    /// Whether it carries a message name to a thread
    pub(crate) fn carries(&self, message: &str, thread: &str) -> bool {
        self.filter.matches(message)
            && self.threads.as_ref().is_none_or(|threads| threads.iter().any(|known| known == thread))
    }

    /// The params `messages`
    pub(crate) fn filter(&self) -> String {
        self.filter.to_string()
    }

    /// The symbol type of the table of a ThrottleDisruptor or a ConflatedDisruptor: it keeps a time or a message for
    /// each symbol
    pub(crate) fn symbols(&self) -> Option<&str> {
        let throttle = self.throttle.as_ref().map(|throttle| throttle.symbols.as_str());
        throttle.or(self.conflated.as_ref().map(|conflated| conflated.symbols.as_str()))
    }

    /// The threads of its params
    pub(crate) fn threads(&self) -> &[String] {
        self.threads.as_deref().unwrap_or_default()
    }

    /// The gates of a ThrottleDisruptor, by message name, each with the threads that publish it: `None` for a
    /// Disruptor. Refuses a message without a field `time` that is a timestamp.
    pub(crate) fn gates(
        &self,
        messages: &[(&str, &'static RecordInfo, usize)],
    ) -> Result<Option<Vec<Arc<Gate>>>, String> {
        let Some(throttle) = &self.throttle else { return Ok(None) };
        let mut gates = Vec::new();
        for &(name, info, threads) in messages {
            let time = info.fields.iter().find(|field| field.name == "time");
            let Some(time) = time.filter(|field| field.ty == FieldType::Timestamp && field.count == 1) else {
                return Err(format!(
                    "message {name} of type {} v{} has no timestamp field time: a ThrottleDisruptor needs it to \
                     measure the interval",
                    info.name, info.version
                ));
            };
            let entry = self.filter.position(name).expect("it carries the name");
            let interval = throttle.intervals[entry];
            gates.push(Arc::new(Gate::new(name, interval, time.offset as usize, throttle.capacity, threads)));
        }
        Ok(Some(gates))
    }

    /// Creates the ring; `gates` of a ThrottleDisruptor
    pub(crate) fn build(
        &mut self,
        messages: Vec<String>,
        gates: Vec<Arc<Gate>>,
        frame_size: usize,
        from: &[String],
        to: &[String],
    ) -> Result<Handles, channel::DisruptorError> {
        let builder = channel::Disruptor::builder(self.capacity, frame_size);
        let builder = from.iter().fold(builder, |builder, thread| builder.publisher(thread));
        let builder = to.iter().fold(builder, |builder, thread| builder.subscriber(thread));
        let (ring, publishers, subscribers) = builder.build()?;
        let report = self
            .report_interval
            .map(|interval| Arc::new(FullReport::new(self.name().into(), ring.clone(), interval)));
        let carrier = Carrier::Ring { ring, report: report.clone(), gates };
        self.running = Some(Running { messages, carrier });
        Ok(Handles { publishers, subscribers, report })
    }

    /// Of a ConflatedDisruptor: the cells of each message name (the symbols of the table, and one that those outside it
    /// share), and the copies of each cell
    pub(crate) fn conflation(&self) -> Option<(u64, usize)> {
        self.conflated.as_ref().map(|conflated| (conflated.cells, conflated.copies))
    }

    /// A ConflatedDisruptor started: its caches by message name
    pub(crate) fn conflated(
        &mut self,
        messages: Vec<String>,
        caches: Vec<Arc<channel::LastValueCache>>,
        from: Vec<String>,
        to: Vec<String>,
        slots: usize,
    ) {
        let carrier = Carrier::Conflated { caches, from, to, slots };
        self.running = Some(Running { messages, carrier });
    }

    /// The messages a thread takes at once: publishers get their slots back after each batch
    pub(crate) fn batch(&self) -> usize {
        (self.capacity / 4).clamp(1, 256)
    }

    /// The message names it carries, once the engine started
    pub fn messages(&self) -> &[String] {
        self.running.as_ref().map_or(&[], |running| &running.messages)
    }

    /// The threads that publish into it and those that receive from it, once the engine started. `None` for a
    /// ConflatedDisruptor.
    pub fn ring(&self) -> Option<&channel::Disruptor> {
        match self.running.as_ref().map(|running| &running.carrier) {
            Some(Carrier::Ring { ring, .. }) => Some(ring),
            _ => None,
        }
    }

    /// The cells of a message name that a ConflatedDisruptor carries: the latest message of each symbol, after its
    /// `SymbolId`. The last cell is that of the symbols outside the table.
    pub fn cache(&self, message: &str) -> Option<&Arc<channel::LastValueCache>> {
        let running = self.running.as_ref()?;
        let Carrier::Conflated { caches, .. } = &running.carrier else { return None };
        let index = running.messages.iter().position(|known| known == message)?;
        caches.get(index)
    }

    /// The interval of a message name that a ThrottleDisruptor carries
    pub fn interval(&self, message: &str) -> Option<Duration> {
        self.gate(message).map(|gate| gate.interval())
    }

    /// The messages of a name that a ThrottleDisruptor dropped. Exact once its publishers stopped.
    pub fn dropped(&self, message: &str) -> u64 {
        self.gate(message).map_or(0, |gate| gate.dropped())
    }

    fn gate(&self, message: &str) -> Option<&Gate> {
        let gates = match self.running.as_ref().map(|running| &running.carrier) {
            Some(Carrier::Ring { gates, .. }) => &gates[..],
            _ => &[],
        };
        gates.iter().find(|gate| gate.message == message).map(Arc::as_ref)
    }

    /// How many times a publisher found the ring full. Only counted with `fullDisruptorReport`.
    pub fn full_count(&self) -> u64 {
        match self.running.as_ref().map(|running| &running.carrier) {
            Some(Carrier::Ring { report: Some(report), .. }) => report.count.load(Ordering::Relaxed),
            _ => 0,
        }
    }
}

impl fmt::Display for DisruptorNode {
    /// A ThrottleDisruptor: `throttle disruptor quotes (main, 1000 symbols): messages Quotes every 100ms; ...`. A
    /// ConflatedDisruptor: `conflated disruptor prices (main, 1000 symbols, 2 copies): messages Quotes; from io; to
    /// engine; rings of 2048 keys`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (&self.throttle, &self.conflated) {
            (Some(throttle), _) => write!(
                f,
                "throttle disruptor {} ({}, {} symbols)",
                self.name(),
                throttle.symbols,
                throttle.capacity
            )?,
            (_, Some(conflated)) => write!(
                f,
                "conflated disruptor {} ({}, {} symbols, {} copies)",
                self.name(),
                conflated.symbols,
                conflated.cells - 1,
                conflated.copies
            )?,
            (None, None) => write!(f, "disruptor {}", self.name())?,
        }
        let Some(Running { messages, carrier }) = &self.running else {
            return write!(f, ": messages {}", self.filter);
        };
        match carrier {
            Carrier::Ring { ring, gates, .. } => {
                let messages: Vec<String> = match self.throttle {
                    Some(_) => gates
                        .iter()
                        .map(|gate| format!("{} every {}", gate.message, format_duration(gate.interval)))
                        .collect(),
                    None => messages.clone(),
                };
                write!(
                    f,
                    ": messages {}; from {}; to {}; {} slots of {} bytes",
                    messages.join(", "),
                    ring.publishers().join(", "),
                    ring.subscribers().join(", "),
                    ring.slots(),
                    ring.frame_size()
                )
            }
            Carrier::Conflated { from, to, slots, .. } => write!(
                f,
                ": messages {}; from {}; to {}; rings of {slots} keys",
                messages.join(", "),
                from.join(", "),
                to.join(", ")
            ),
        }
    }
}

/// The throttle of a message name in a ThrottleDisruptor: the time of the next message that may pass, for each symbol.
/// It runs on the threads that publish the name, before the ring.
#[derive(Debug)]
pub(crate) struct Gate {
    message: String,
    /// In nanoseconds
    interval: i64,
    /// Of the field `time` in the record
    time_at: usize,
    /// By symbol; the last one for the symbols outside the table
    next: Box<[AtomicI64]>,
    /// Several threads publish the name: they compare and swap
    shared: bool,
    /// Messages dropped, by thread that publishes the name: each thread writes its own
    dropped: Box<[AtomicU64]>,
}

impl Gate {
    fn new(message: &str, interval: Duration, time_at: usize, symbols: u64, threads: usize) -> Self {
        let cells = usize::try_from(symbols).expect("a symbol table fits in memory") + 1;
        Self {
            message: message.into(),
            interval: i64::try_from(interval.as_nanos()).expect("the config reads at most 2^63 ns"),
            time_at,
            next: (0..cells).map(|_| AtomicI64::new(i64::MIN)).collect(),
            shared: threads > 1,
            dropped: (0..threads).map(|_| AtomicU64::new(0)).collect(),
        }
    }

    fn interval(&self) -> Duration {
        Duration::from_nanos(self.interval as u64)
    }

    fn dropped(&self) -> u64 {
        self.dropped.iter().map(|count| count.load(Ordering::Relaxed)).sum()
    }

    /// Whether a message passes: its time is at least the interval after the last one of its symbol that passed. Else
    /// the thread `thread` (its index among the publishers of the name) counts it.
    #[inline]
    pub(crate) fn pass(&self, thread: usize, symbol: SymbolId, record: &[u8]) -> bool {
        let time = &record[self.time_at..self.time_at + size_of::<i64>()];
        let time = i64::from_ne_bytes(time.try_into().expect("8 bytes"));
        let last = self.next.len() as u64 - 1;
        let next = &self.next[symbol.0.min(last) as usize];
        let allowed = time.saturating_add(self.interval);
        let passed = if self.shared {
            let mut current = next.load(Ordering::Relaxed);
            loop {
                if time < current {
                    break false;
                }
                match next.compare_exchange_weak(current, allowed, Ordering::Relaxed, Ordering::Relaxed) {
                    Ok(_) => break true,
                    Err(found) => current = found,
                }
            }
        } else if time < next.load(Ordering::Relaxed) {
            false
        } else {
            next.store(allowed, Ordering::Relaxed);
            true
        };
        if !passed {
            // Only this thread writes it
            let count = &self.dropped[thread];
            count.store(count.load(Ordering::Relaxed) + 1, Ordering::Relaxed);
        }
        passed
    }
}

/// The ends of a ring, for its threads
pub(crate) struct Handles {
    pub publishers: Vec<channel::Publisher>,
    pub subscribers: Vec<channel::Subscriber>,
    pub report: Option<Arc<FullReport>>,
}

/// Logs that a ring is full, at most once in each interval
#[derive(Debug)]
pub(crate) struct FullReport {
    disruptor: String,
    ring: channel::Disruptor,
    interval: Duration,
    count: AtomicU64,
    /// When, and the count then
    last: Mutex<Option<(Instant, u64)>>,
}

impl FullReport {
    fn new(disruptor: String, ring: channel::Disruptor, interval: Duration) -> Self {
        Self { disruptor, ring, interval, count: AtomicU64::new(0), last: Mutex::new(None) }
    }

    #[cold]
    #[inline(never)]
    pub(crate) fn full(&self, message: &str) {
        let count = self.count.fetch_add(1, Ordering::Relaxed) + 1;
        // Another publisher that reports right now is enough
        let Some(mut last) = self.last.try_lock() else { return };
        let now = Instant::now();
        let reported = match *last {
            Some((at, _)) if now.duration_since(at) < self.interval => return,
            Some((_, reported)) => reported,
            None => 0,
        };
        *last = Some((now, count));
        warn!(
            "disruptor {} is full: message {message} waits for thread {}; full {} times since the last report",
            self.disruptor,
            self.ring.slowest_subscriber().unwrap_or("(none)"),
            count - reported
        );
    }
}
