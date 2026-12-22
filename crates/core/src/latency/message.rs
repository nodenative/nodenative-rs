//! The message of the latencies of a stage

use std::time::{Duration, SystemTime};

use nodenative_macros::message;

use super::LatencyStats;

/// What a stage of a node measured in an interval, as the latency monitor publishes it: the layout of `LatencyMsg` of
/// the C++ nodenative, so that a network node can send it to a C++ process. Durations and the time are in nanoseconds.
#[message("nn.Latency", version = 1)]
#[derive(Debug)]
pub struct LatencyMsg {
    /// The end of the interval, since the Unix epoch
    #[timestamp]
    pub time: i64,
    /// Since the previous message of the stage, or the start
    #[duration]
    pub interval: i64,
    /// Measures in the interval
    pub count: u64,
    /// Of them, below the buckets
    pub lower_outliers: u64,
    /// And from the end of the buckets on
    pub upper_outliers: u64,
    #[duration]
    pub min: i64,
    #[duration]
    pub p1: i64,
    #[duration]
    pub p5: i64,
    #[duration]
    pub p10: i64,
    #[duration]
    pub p25: i64,
    #[duration]
    pub p50: i64,
    #[duration]
    pub p75: i64,
    #[duration]
    pub p90: i64,
    #[duration]
    pub p95: i64,
    #[duration]
    pub p99: i64,
    #[duration]
    pub p999: i64,
    #[duration]
    pub max: i64,
    #[duration]
    pub mean: i64,
    /// The node that measures, cut to 47 bytes, then 0
    #[text]
    pub node: [u8; 48],
    /// Then 0
    #[text]
    pub stage: [u8; 16],
}

fn nanos(duration: Duration) -> i64 {
    i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX)
}

/// The bytes of a text, cut at a character to leave a 0 at the end
fn text<const N: usize>(text: &str) -> [u8; N] {
    let mut bytes = [0; N];
    let length = text.floor_char_boundary(N - 1);
    bytes[..length].copy_from_slice(&text.as_bytes()[..length]);
    bytes
}

/// The text of the bytes, up to the first 0
fn read(bytes: &[u8]) -> &str {
    let end = bytes.iter().position(|&byte| byte == 0).unwrap_or(bytes.len());
    std::str::from_utf8(&bytes[..end]).unwrap_or("")
}

impl LatencyMsg {
    /// The message of the stats of a stage
    pub fn new(node: &str, stage: &str, time: SystemTime, interval: Duration, stats: &LatencyStats) -> Self {
        let [p1, p5, p10, p25, p50, p75, p90, p95, p99, p999] = stats.percentiles.map(nanos);
        Self {
            time: time.duration_since(SystemTime::UNIX_EPOCH).map_or(0, nanos),
            interval: nanos(interval),
            count: stats.count,
            lower_outliers: stats.lower_outliers,
            upper_outliers: stats.upper_outliers,
            min: nanos(stats.min),
            p1,
            p5,
            p10,
            p25,
            p50,
            p75,
            p90,
            p95,
            p99,
            p999,
            max: nanos(stats.max),
            mean: nanos(stats.mean),
            node: text(node),
            stage: text(stage),
        }
    }

    /// The node, without its 0s; empty if it is not UTF-8
    pub fn node_name(&self) -> &str {
        read(&self.node)
    }

    pub fn stage_name(&self) -> &str {
        read(&self.stage)
    }
}
