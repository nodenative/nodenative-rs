//! Latencies that nodes measure, and the LatencyMonitor node that collects them. See `doc/latency.md`.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use nodenative_config::{ConfigError, Kind, Value, duration};
use nodenative_core::latency::{
    BucketsError, LatencyBuckets, LatencyCollector, LatencyMsg, LatencyStats, format_nanos, ticks_invariant,
    ticks_per_second, ticks_source,
};
use nodenative_core::{NoSymbol, Publisher};
use serde::{Deserialize, Deserializer};
use tracing::{info, warn};

use crate::node::{Node, NodeContext, NodeResult};
use crate::thread::Sleeper;

/// The node type of the monitor, which the engine adds
pub(crate) const TYPE: &str = "LatencyMonitor";
/// Its name
pub(crate) const NAME: &str = "latency";
/// While the monitor waits for the answers of the threads, it looks for them this often: nothing wakes it for them
const ANSWERS: Duration = Duration::from_millis(1);

/// The `latency` section of the config: how often the monitor collects, on which thread, the name of its messages, and
/// the buckets of the nodes that don't give theirs
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LatencyConfig {
    pub interval: Duration,
    pub thread: String,
    pub message: String,
    pub buckets: LatencyBuckets,
}

/// Every 10 s, on the thread `latency`, as the message `Latency`, with the default buckets
impl Default for LatencyConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(10),
            thread: NAME.into(),
            message: "Latency".into(),
            buckets: LatencyBuckets::default(),
        }
    }
}

impl LatencyConfig {
    pub fn check(&self) -> Result<(), String> {
        if self.interval < Duration::from_millis(1) {
            return Err("interval: 1ms at least".into());
        }
        if self.thread.is_empty() {
            return Err("the latency monitor needs a thread of its own".into());
        }
        if self.message.is_empty() {
            return Err("the latency message needs a name".into());
        }
        self.buckets.check().map_err(|e| e.to_string())
    }
}

/// What a node does with the latencies of a stage, for [`NodeContext::latency`]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LatencyOptions {
    /// The monitor logs them every interval
    pub log: bool,
    /// The monitor publishes a `LatencyMsg` every interval
    pub publish: bool,
    /// `None`: those of the `latency` section of the config
    pub buckets: Option<LatencyBuckets>,
}

/// A duration of the config, for an `Option`
pub(crate) struct ConfigDuration(pub Duration);

impl<'de> Deserialize<'de> for ConfigDuration {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        duration::deserialize(deserializer).map(Self)
    }
}

/// The keys of the buckets in a map of the config
type BucketKeys = (Option<ConfigDuration>, Option<ConfigDuration>, Option<u32>);

/// The buckets of a map of the config, from `defaults`. Errors are at the key.
fn buckets_of(
    map: &Value,
    keys: BucketKeys,
    defaults: LatencyBuckets,
) -> Result<LatencyBuckets, ConfigError> {
    let (start_offset, bucket_size, bucket_count) = keys;
    let buckets = LatencyBuckets {
        start_offset: start_offset.map_or(defaults.start_offset, |value| value.0),
        bucket_size: bucket_size.map_or(defaults.bucket_size, |value| value.0),
        bucket_count: bucket_count.unwrap_or(defaults.bucket_count),
    };
    buckets.check().map_err(|e| {
        let key = match e {
            BucketsError::BucketSize(_) => "bucketSize",
            BucketsError::BucketCount(_) => "bucketCount",
            BucketsError::StartOffset(_) => "startOffset",
        };
        map.get(key).unwrap_or(map).error(e.to_string())
    })?;
    Ok(buckets)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Section {
    interval: Option<ConfigDuration>,
    thread: Option<String>,
    message: Option<String>,
    start_offset: Option<ConfigDuration>,
    bucket_size: Option<ConfigDuration>,
    bucket_count: Option<u32>,
}

/// Reads the `latency` section of the config
pub(crate) fn read_section(value: &Value) -> Result<LatencyConfig, ConfigError> {
    let section: Section = value.to()?;
    let defaults = LatencyConfig::default();
    let config = LatencyConfig {
        interval: section.interval.map_or(defaults.interval, |value| value.0),
        thread: section.thread.unwrap_or(defaults.thread),
        message: section.message.unwrap_or(defaults.message),
        buckets: buckets_of(
            value,
            (section.start_offset, section.bucket_size, section.bucket_count),
            defaults.buckets,
        )?,
    };
    config.check().map_err(|e| {
        let key = ["interval", "thread", "message"].into_iter().find(|key| e.contains(key));
        key.and_then(|key| value.get(key)).unwrap_or(value).error(e)
    })?;
    Ok(config)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Param {
    #[serde(default)]
    log: bool,
    #[serde(default)]
    publish: bool,
    start_offset: Option<ConfigDuration>,
    bucket_size: Option<ConfigDuration>,
    bucket_count: Option<u32>,
}

/// `latency` of the params of a node: `true` logs, `false` or none measures nothing, a map says `log`, `publish` and
/// the buckets
pub(crate) fn read_param(
    value: &Value,
    defaults: LatencyBuckets,
) -> Result<Option<LatencyOptions>, ConfigError> {
    match &value.kind {
        Kind::Null | Kind::Bool(false) => Ok(None),
        Kind::Bool(true) => Ok(Some(LatencyOptions { log: true, ..LatencyOptions::default() })),
        Kind::Map(_) => {
            let param: Param = value.to()?;
            if !param.log && !param.publish {
                return Err(value.error("latency: log, publish or both"));
            }
            let keys = (param.start_offset, param.bucket_size, param.bucket_count);
            let buckets = Some(buckets_of(value, keys, defaults)?);
            Ok(Some(LatencyOptions { log: param.log, publish: param.publish, buckets }))
        }
        _ => {
            Err(value
                .error("latency: true, or a map with log, publish, startOffset, bucketSize, bucketCount"))
        }
    }
}

/// A stage that a node measures, until the monitor takes it
pub(crate) struct LatencyEntry {
    pub node: String,
    pub stage: String,
    pub options: LatencyOptions,
    pub collector: LatencyCollector,
    /// The thread of the node, which answers in its turns: the monitor wakes it when it asks
    pub thread: Arc<Sleeper>,
}

/// A stage, as the monitor has it
struct Stage {
    entry: LatencyEntry,
    /// The end of the interval of its last report, or the start
    since: Instant,
    /// Asked in this round, without answer yet
    pending: bool,
}

/// Collects the latencies that the nodes measure ([`NodeContext::latency`], `latency` in their params) every interval,
/// on a thread of its own, so that the threads that measure only count them in a histogram. Then it logs them, or
/// publishes a `LatencyMsg` each, as each node asks. The engine adds it at the start, as the last node, named
/// `latency`, if a node measures latencies or the config has the `latency` section.
///
/// A thread that records answers in each turn of its loop. The monitor waits for the answers up to half the interval,
/// at most 200 ms; a stage that doesn't answer in time is reported at the next interval, with the measures of both.
pub struct LatencyMonitor {
    interval: Duration,
    /// For the answers of a round
    wait: Duration,
    stages: RefCell<Vec<Stage>>,
    publisher: Option<Publisher<LatencyMsg, NoSymbol>>,
    next: Cell<Instant>,
    /// Of the round that waits for answers
    deadline: Cell<Option<Instant>>,
    logged: Cell<u64>,
    published: Cell<u64>,
}

impl Node for LatencyMonitor {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        if let Some(params) = ctx.info().config.get("params") {
            return Err(params
                .error("a LatencyMonitor has no params: the latency section of the config has them")
                .into());
        }
        let (config, entries) = ctx.take_latencies();
        let publisher = match entries.iter().any(|entry| entry.options.publish) {
            true => Some(ctx.publisher::<_, NoSymbol>(&config.message, &[])?),
            false => None,
        };
        let now = Instant::now();
        let stages: Vec<Stage> =
            entries.into_iter().map(|entry| Stage { entry, since: now, pending: false }).collect();
        info!(
            "latencies of {} stage{} every {}; clock {} at {:.6} GHz",
            stages.len(),
            if stages.len() == 1 { "" } else { "s" },
            format_nanos(config.interval.as_nanos()),
            ticks_source(),
            ticks_per_second() / 1e9
        );
        if !ticks_invariant() {
            warn!("the counter of this CPU is not invariant: latencies between two cores may be wrong");
        }
        ctx.poll_due(Self::step, Self::next_step);
        Ok(Self {
            interval: config.interval,
            wait: (config.interval / 2).min(Duration::from_millis(200)),
            stages: RefCell::new(stages),
            publisher,
            next: Cell::new(now + config.interval),
            deadline: Cell::new(None),
            logged: Cell::new(0),
            published: Cell::new(0),
        })
    }

    /// What the nodes measured until now
    fn pre_stop_publish(&self) -> NodeResult {
        self.collect();
        Ok(())
    }
}

impl LatencyMonitor {
    /// Collects every stage now, and waits for the answers up to half the interval, at most 200 ms: as each interval,
    /// and at the stop
    pub fn collect(&self) {
        let deadline = Instant::now() + self.wait;
        self.ask();
        while self.answers(Instant::now()) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        self.deadline.set(None);
    }

    /// Reports logged, since the start
    pub fn logged(&self) -> u64 {
        self.logged.get()
    }

    /// Messages published, since the start
    pub fn published(&self) -> u64 {
        self.published.get()
    }

    /// In each turn of its thread: a round every interval, then the answers until the deadline
    fn step(&self) -> bool {
        let now = Instant::now();
        let deadline = match self.deadline.get() {
            Some(deadline) => deadline,
            None if now >= self.next.get() => {
                self.next.set((self.next.get() + self.interval).max(now));
                self.ask();
                now + self.wait
            }
            None => return false,
        };
        let waiting = self.answers(now);
        self.deadline.set((waiting && now < deadline).then_some(deadline));
        false // never busy: the thread waits as it would
    }

    /// When the step has work: the next round, or a look for the answers while it waits for them
    fn next_step(&self) -> Option<Instant> {
        Some(match self.deadline.get() {
            Some(_) => Instant::now() + ANSWERS,
            None => self.next.get(),
        })
    }

    fn ask(&self) {
        for stage in self.stages.borrow_mut().iter_mut() {
            stage.pending = true;
            // The request first: the thread that wakes answers in its next turn
            stage.entry.collector.request();
            stage.entry.thread.rouse();
        }
    }

    /// Reports the stages that answered. Returns whether some didn't.
    fn answers(&self, now: Instant) -> bool {
        let mut waiting = false;
        for stage in self.stages.borrow_mut().iter_mut().filter(|stage| stage.pending) {
            match stage.entry.collector.collect() {
                Some(stats) => {
                    stage.pending = false;
                    self.report(stage, &stats, now);
                }
                None => waiting = true,
            }
        }
        waiting
    }

    fn report(&self, stage: &mut Stage, stats: &LatencyStats, now: Instant) {
        if stats.count == 0 {
            return; // nothing measured: nothing to say
        }
        let interval = now - stage.since;
        stage.since = now;
        let LatencyEntry { node, stage: name, options, .. } = &stage.entry;
        if options.log {
            info!("{node} {name} in {}: {stats}", format_nanos(interval.as_nanos()));
            self.logged.set(self.logged.get() + 1);
        }
        if let (true, Some(publisher)) = (options.publish, &self.publisher) {
            let message = LatencyMsg::new(node, name, SystemTime::now(), interval, stats);
            if let Err(e) = publisher.publish(nodenative_core::SymbolId::UNDEFINED, &message) {
                warn!("latency of {node} {name}: {e}");
            }
            self.published.set(self.published.get() + 1);
        }
    }
}

impl fmt::Debug for LatencyMonitor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LatencyMonitor({} stages every {:?})", self.stages.borrow().len(), self.interval)
    }
}
