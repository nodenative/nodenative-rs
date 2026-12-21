//! The `Disruptor` nodes of a config: they carry messages between the threads of the engine. See `doc/threads.md`.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use nodenative_channel as channel;
use nodenative_config::{ConfigError, Value, duration};
use parking_lot::Mutex;
use regex_lite::Regex;
use serde::Deserialize;
use tracing::warn;

use crate::node::NodeInfo;

/// The node type of the config
pub(crate) const TYPE: &str = "Disruptor";

/// A list of message names. An entry between slashes is a regular expression for the whole name.
#[derive(Debug)]
struct Filter(Vec<Pattern>);

#[derive(Debug)]
enum Pattern {
    Name(String),
    Regex(Regex, String),
}

impl Filter {
    fn new(messages: &Value) -> Result<Self, ConfigError> {
        let pattern = |value: &Value| {
            let text: String = value.to()?;
            let Some(regex) = text.strip_prefix('/').and_then(|text| text.strip_suffix('/')) else {
                return if text.is_empty() {
                    Err(value.error("a message name can't be empty"))
                } else {
                    Ok(Pattern::Name(text))
                };
            };
            match Regex::new(&format!("^(?:{regex})$")) {
                Ok(regex) => Ok(Pattern::Regex(regex, text)),
                Err(e) => Err(value.error(format!("wrong regular expression {text}: {e}"))),
            }
        };
        let patterns = messages.items()?.iter().map(pattern).collect::<Result<Vec<_>, _>>()?;
        if patterns.is_empty() {
            return Err(messages.error("messages: at least one message name or /regular expression/"));
        }
        Ok(Self(patterns))
    }

    fn matches(&self, name: &str) -> bool {
        self.0.iter().any(|pattern| match pattern {
            Pattern::Name(known) => known == name,
            Pattern::Regex(regex, _) => regex.is_match(name),
        })
    }
}

impl fmt::Display for Filter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, pattern) in self.0.iter().enumerate() {
            let (Pattern::Name(text) | Pattern::Regex(_, text)) = pattern;
            write!(f, "{}{text}", if i == 0 { "" } else { ", " })?;
        }
        Ok(())
    }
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

fn ten_minutes() -> Duration {
    Duration::from_secs(600)
}

/// A `Disruptor` of the config: a ring that carries message names to other threads. The engine creates it, and connects
/// it when it starts.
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
    /// From the start
    running: Option<Running>,
}

#[derive(Debug)]
struct Running {
    ring: channel::Disruptor,
    messages: Vec<String>,
    report: Option<Arc<FullReport>>,
}

impl DisruptorNode {
    pub(crate) fn new(info: Arc<NodeInfo>) -> Result<Self, ConfigError> {
        for key in ["thread", "publish", "subscribe"] {
            if let Some(value) = info.config.get(key) {
                return Err(value.error(format!("a Disruptor has no {key}: it is between the threads")));
            }
        }
        let params = info
            .config
            .get("params")
            .ok_or_else(|| info.config.error("a Disruptor needs params: capacity and messages"))?;
        let at = |key| params.get(key).unwrap_or(params);
        let Params { capacity, threads, full_disruptor_report, full_disruptor_interval, shm, .. } =
            params.to()?;
        if !(2..=1 << 31).contains(&capacity) {
            return Err(at("capacity").error("capacity: from 2 to 2^31 slots"));
        }
        if shm {
            return Err(at("shm").error("a Disruptor in shared memory is not there yet"));
        }
        Ok(Self {
            filter: Filter::new(at("messages"))?,
            threads,
            capacity,
            report_interval: full_disruptor_report.then_some(full_disruptor_interval),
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

    /// The threads of its params
    pub(crate) fn threads(&self) -> &[String] {
        self.threads.as_deref().unwrap_or_default()
    }

    /// Creates the ring
    pub(crate) fn build(
        &mut self,
        messages: Vec<String>,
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
        self.running = Some(Running { ring, messages, report: report.clone() });
        Ok(Handles { publishers, subscribers, report })
    }

    /// The messages a thread takes at once: publishers get their slots back after each batch
    pub(crate) fn batch(&self) -> usize {
        (self.capacity / 4).clamp(1, 256)
    }

    /// The message names it carries, once the engine started
    pub fn messages(&self) -> &[String] {
        self.running.as_ref().map_or(&[], |running| &running.messages)
    }

    /// The threads that publish into it and those that receive from it, once the engine started
    pub fn ring(&self) -> Option<&channel::Disruptor> {
        self.running.as_ref().map(|running| &running.ring)
    }

    /// How many times a publisher found the ring full. Only counted with `fullDisruptorReport`.
    pub fn full_count(&self) -> u64 {
        let report = self.running.as_ref().and_then(|running| running.report.as_ref());
        report.map_or(0, |report| report.count.load(Ordering::Relaxed))
    }
}

impl fmt::Display for DisruptorNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "disruptor {}", self.name())?;
        let Some(Running { ring, messages, .. }) = &self.running else {
            return write!(f, ": messages {}", self.filter);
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
