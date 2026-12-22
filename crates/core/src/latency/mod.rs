//! Latencies of the hot path: the clock of the CPU, and histograms that one thread records and another collects. See
//! `doc/latency.md`.

mod message;
mod reporter;
mod ticks;

pub use message::LatencyMsg;
pub use reporter::{
    BucketsError, LatencyBuckets, LatencyCollector, LatencyRecorder, LatencyStats, MAX_BUCKETS, TICK_SHIFT,
    format_nanos, latency_reporter, nanos_per_tick_of,
};
pub use ticks::{cpu_ticks, ticks_invariant, ticks_per_second, ticks_source, ticks_to_duration};
