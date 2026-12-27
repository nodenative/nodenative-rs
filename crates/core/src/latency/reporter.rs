//! Latencies that one thread records and another collects

use std::cell::Cell;
use std::fmt;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crossbeam_utils::CachePadded;

use super::ticks::{cpu_ticks, ticks_per_second};

/// The most buckets of a histogram
pub const MAX_BUCKETS: u32 = 1 << 24;

/// `ticks * nanos_per_tick >> TICK_SHIFT` makes ticks nanoseconds: the scale of [`nanos_per_tick_of`]
pub const TICK_SHIFT: u32 = 24;

/// The buckets of a histogram of latencies: `bucket_count` of `bucket_size` from `start_offset`. Below are the lower
/// outliers, from [`end`](Self::end) on the upper ones.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LatencyBuckets {
    pub start_offset: Duration,
    /// A power of 2 nanoseconds, 1 ns at least
    pub bucket_size: Duration,
    /// 1 to [`MAX_BUCKETS`]
    pub bucket_count: u32,
}

/// 4096 buckets of 32 ns from 0: up to 131 µs
impl Default for LatencyBuckets {
    fn default() -> Self {
        Self { start_offset: Duration::ZERO, bucket_size: Duration::from_nanos(32), bucket_count: 4096 }
    }
}

/// Wrong [`LatencyBuckets`]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum BucketsError {
    #[error("bucketSize: a power of 2 nanoseconds (1ns, 2ns, 4ns ... 32ns, 64ns ...), not {}", format_nanos(.0.as_nanos()))]
    BucketSize(Duration),
    #[error("bucketCount: 1 to 16777216, not {0}")]
    BucketCount(u32),
    #[error("startOffset: {} is too long", format_nanos(.0.as_nanos()))]
    StartOffset(Duration),
}

impl LatencyBuckets {
    /// Where the upper outliers start
    pub fn end(&self) -> Duration {
        self.start_offset + self.bucket_size * self.bucket_count
    }

    pub fn check(&self) -> Result<(), BucketsError> {
        let size = self.bucket_size.as_nanos();
        if !size.is_power_of_two() || self.bucket_size.subsec_nanos() as u128 != size {
            return Err(BucketsError::BucketSize(self.bucket_size));
        }
        if !(1..=MAX_BUCKETS).contains(&self.bucket_count) {
            return Err(BucketsError::BucketCount(self.bucket_count));
        }
        // The end in nanoseconds holds in 64 bits
        let end = self.start_offset.as_nanos() + size * u128::from(self.bucket_count);
        if end > u128::from(u64::MAX) {
            return Err(BucketsError::StartOffset(self.start_offset));
        }
        Ok(())
    }
}

/// What a [`LatencyCollector`] got for an interval
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LatencyStats {
    pub count: u64,
    /// Measures below the start of the buckets, and from their end on
    pub lower_outliers: u64,
    pub upper_outliers: u64,
    pub min: Duration,
    pub max: Duration,
    /// The integer part, in nanoseconds
    pub mean: Duration,
    /// One for each of [`PERCENTILES`](Self::PERCENTILES): the latency of the measure of rank `ceil(p * count)`
    pub percentiles: [Duration; 10],
}

impl LatencyStats {
    /// The percentiles, in percent
    pub const PERCENTILES: [f64; 10] = [1.0, 5.0, 10.0, 25.0, 50.0, 75.0, 90.0, 95.0, 99.0, 99.9];
    /// The same in tenths of a percent, for exact ranks
    const PER_MILLE: [u64; 10] = [10, 50, 100, 250, 500, 750, 900, 950, 990, 999];

    pub fn p1(&self) -> Duration {
        self.percentiles[0]
    }

    pub fn p50(&self) -> Duration {
        self.percentiles[4]
    }

    pub fn p99(&self) -> Duration {
        self.percentiles[8]
    }

    pub fn p999(&self) -> Duration {
        self.percentiles[9]
    }
}

/// `1000 measures (2 below the buckets, 3 above), min 120ns, p1 130ns, ..., p99.9 2.1us, max 15us, mean 180ns`, without
/// the parenthesis when there is no outlier: as the C++ nodenative
impl fmt::Display for LatencyStats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} measures", self.count)?;
        if self.lower_outliers != 0 || self.upper_outliers != 0 {
            write!(f, " ({} below the buckets, {} above)", self.lower_outliers, self.upper_outliers)?;
        }
        write!(f, ", min {}", format_nanos(self.min.as_nanos()))?;
        for (p, value) in Self::PERCENTILES.iter().zip(&self.percentiles) {
            write!(f, ", p{p} {}", format_nanos(value.as_nanos()))?;
        }
        write!(f, ", max {}, mean {}", format_nanos(self.max.as_nanos()), format_nanos(self.mean.as_nanos()))
    }
}

/// A duration in the largest unit that shows it exactly, with up to 9 decimals: `0s`, `120ns`, `1.25us`, `131.072us`,
/// `2m`. As `formatDuration` of the C++ nodenative.
pub fn format_nanos(nanos: u128) -> String {
    const SECOND: u128 = 1_000_000_000;
    // A month and a year are the averages of the Gregorian calendar, as std::chrono's
    const UNITS: [(&str, u128); 10] = [
        ("Y", 31_556_952 * SECOND),
        ("M", 2_629_746 * SECOND),
        ("w", 7 * 86_400 * SECOND),
        ("d", 86_400 * SECOND),
        ("h", 3_600 * SECOND),
        ("m", 60 * SECOND),
        ("s", SECOND),
        ("ms", 1_000_000),
        ("us", 1_000),
        ("ns", 1),
    ];
    if nanos == 0 {
        return "0s".into();
    }
    for (name, unit) in UNITS {
        if nanos < unit {
            continue;
        }
        let mut scale = 1;
        for decimals in 0..=9 {
            if (nanos * scale).is_multiple_of(unit) {
                let whole = nanos / unit;
                if decimals == 0 {
                    return format!("{whole}{name}");
                }
                let fraction = nanos % unit * scale / unit;
                return format!("{whole}.{fraction:0decimals$}{name}");
            }
            scale *= 10;
        }
    }
    format!("{nanos}ns") // not reached: ns always fits
}

/// The scale of a rate for [`LatencyRecorder::to_nanos`]: nanoseconds per tick, times 2^[`TICK_SHIFT`]
pub fn nanos_per_tick_of(ticks_per_second: f64) -> u64 {
    (1e9 / ticks_per_second * f64::from(1u32 << TICK_SHIFT)).round() as u64
}

/// The counts of one interval: the buckets, then the slots of [`Tail`]. One array, as in the C++ version: a record
/// reaches all of it from one pointer, and picks its slot without a branch. Its owner is the recording thread until it
/// hands it over, then the collector until it clears it: atomics, but loads and stores only, plain moves.
struct Histogram {
    counts: Box<[AtomicU64]>,
}

/// The slots after the buckets
#[derive(Clone, Copy)]
enum Tail {
    Upper,
    Lower,
    Sum,
    Min,
    Max,
}

const TAIL: usize = Tail::Max as usize + 1;

impl Histogram {
    fn new(buckets: u32) -> Self {
        let histogram = Self { counts: (0..buckets as usize + TAIL).map(|_| AtomicU64::new(0)).collect() };
        histogram.clear();
        histogram
    }

    fn clear(&self) {
        for count in &self.counts {
            count.store(0, Ordering::Relaxed);
        }
        self.tail(Tail::Min).store(u64::MAX, Ordering::Relaxed);
    }

    fn buckets(&self) -> &[AtomicU64] {
        &self.counts[..self.counts.len() - TAIL]
    }

    fn tail(&self, slot: Tail) -> &AtomicU64 {
        &self.counts[self.counts.len() - TAIL + slot as usize]
    }
}

/// A count of the recording thread, which only it writes: a load and a store, no read-modify-write
#[inline(always)]
fn add(count: &AtomicU64, value: u64) {
    count.store(count.load(Ordering::Relaxed).wrapping_add(value), Ordering::Relaxed);
}

struct Shared {
    histograms: [Histogram; 2],
    /// Written by the collector once per collect(), read by every record()
    requested: CachePadded<AtomicU64>,
    /// Written by the recording thread once per collect()
    answered: CachePadded<AtomicU64>,
    /// Written by the collector, read by any thread
    collected: CachePadded<AtomicU64>,
}

/// Creates the two ends of the latencies of one stage: the [`LatencyRecorder`] for the thread of the stage, and the
/// [`LatencyCollector`] for another thread, which gets their stats every interval.
///
/// ```
/// use nodenative_core::latency::{cpu_ticks, latency_reporter, LatencyBuckets};
///
/// let (recorder, mut collector) = latency_reporter(LatencyBuckets::default()).unwrap();
/// let start = cpu_ticks(); // the hot path, on one thread
/// recorder.record_since(start);
/// assert!(collector.collect().is_none()); // another thread asks; the recorder answers at its next record
/// recorder.service();
/// assert_eq!(collector.collect().unwrap().count, 1);
/// ```
///
/// A linear histogram counts the latencies, in nanoseconds; outliers below and above the buckets are counted, and min,
/// max and mean are exact. `bucket_size` is a power of 2, so a bucket is a shift, not a division.
///
/// Each thread has its own memory: no atomic read-modify-write, no cache line that both write for each latency. The
/// recording thread writes plain counters in its histogram, and its only atomic is a relaxed load of the collector's
/// request. `collect()` asks for the histogram; at its next record or `service()`, the recording thread switches to a
/// second histogram, cleared by the collector, and hands over the full one (a release store). A latency is counted in
/// one interval, never lost. As `util::LatencyReporter` of the C++ nodenative, two handles instead of one.
pub fn latency_reporter(
    buckets: LatencyBuckets,
) -> Result<(LatencyRecorder, LatencyCollector), BucketsError> {
    buckets.check()?;
    let shared = Arc::new(Shared {
        histograms: [Histogram::new(buckets.bucket_count), Histogram::new(buckets.bucket_count)],
        requested: CachePadded::new(AtomicU64::new(0)),
        answered: CachePadded::new(AtomicU64::new(0)),
        collected: CachePadded::new(AtomicU64::new(0)),
    });
    let nanos_per_tick = nanos_per_tick_of(ticks_per_second());
    let recorder = LatencyRecorder {
        shared: shared.clone(),
        active: Cell::new(first_count(&shared.histograms[0])),
        second: Cell::new(false),
        handled: Cell::new(0),
        start: buckets.start_offset.as_nanos() as u64,
        buckets: u64::from(buckets.bucket_count),
        shift: buckets.bucket_size.as_nanos().trailing_zeros(),
        nanos_per_tick,
        max_ticks: u64::MAX / nanos_per_tick.max(1),
    };
    let collector = LatencyCollector { shared, buckets, requests: 0, taken: 0, full: 0 };
    Ok((recorder, collector))
}

/// The end of a [`latency_reporter`] that records, on one thread: it can move to another thread, but not be shared.
#[repr(align(128))]
pub struct LatencyRecorder {
    shared: Arc<Shared>,
    /// The first count of the histogram it writes, in `shared`
    active: Cell<NonNull<AtomicU64>>,
    /// The histogram it writes: the second one
    second: Cell<bool>,
    /// The last request it answered
    handled: Cell<u64>,
    /// `start_offset` in ns
    start: u64,
    /// `bucket_count`: the slot of the upper outliers
    buckets: u64,
    /// log2 of `bucket_size` in ns
    shift: u32,
    /// times 2^TICK_SHIFT
    nanos_per_tick: u64,
    /// The product of ticks and `nanos_per_tick` holds in 64 bits
    max_ticks: u64,
}

impl LatencyRecorder {
    /// A latency in nanoseconds
    #[inline]
    pub fn record_nanos(&self, nanos: u64) {
        self.service();
        // Two selects, as in the C++ version: branches on random latencies would be mispredicted
        let tail = self.buckets;
        let slot = nanos.wrapping_sub(self.start) >> self.shift; // huge below the start
        let slot = slot.min(tail + Tail::Upper as u64);
        let slot = if nanos < self.start { tail + Tail::Lower as u64 } else { slot };
        // Read once: a store to a count could change a Cell, for all the compiler knows
        let h = self.active.get();
        add(self.count(h, slot), 1);
        add(self.count(h, tail + Tail::Sum as u64), nanos);
        // Stored only when they change, rarely: a store each time would chain every record to the previous one
        let min = self.count(h, tail + Tail::Min as u64);
        if nanos < min.load(Ordering::Relaxed) {
            min.store(nanos, Ordering::Relaxed);
        }
        let max = self.count(h, tail + Tail::Max as u64);
        if nanos > max.load(Ordering::Relaxed) {
            max.store(nanos, Ordering::Relaxed);
        }
    }

    /// A count of the histogram it writes, from `active`: `at` at most `buckets + Tail::Max`
    #[inline(always)]
    fn count(&self, active: NonNull<AtomicU64>, at: u64) -> &AtomicU64 {
        debug_assert!(active == self.active.get() && at < self.buckets + TAIL as u64);
        // SAFETY: `active` is the first of the `buckets + TAIL` counts of a histogram of `shared`, which lives as long
        // as `self`; `at` is less, as the callers compute it
        unsafe { active.add(at as usize).as_ref() }
    }

    /// A latency in ticks of [`cpu_ticks`]: a multiply and a shift make it nanoseconds
    #[inline]
    pub fn record(&self, ticks: u64) {
        self.record_nanos(self.to_nanos(ticks));
    }

    /// The latency from `start` ([`cpu_ticks`]) to now. A start later than now (two cores whose counters differ)
    /// counts as 0.
    #[inline]
    pub fn record_since(&self, start: u64) {
        self.record(cpu_ticks().saturating_sub(start));
    }

    /// Answers a `collect()` that waits, without recording: call it now and then on a thread that records rarely
    #[inline]
    pub fn service(&self) {
        let requested = self.shared.requested.load(Ordering::Relaxed);
        if requested != self.handled.get() {
            self.hand_over(requested);
        }
    }

    #[cold]
    #[inline(never)]
    fn hand_over(&self, requested: u64) {
        // Pairs with the release of the request: the collector cleared the other histogram before it
        self.shared.requested.load(Ordering::Acquire);
        self.second.set(!self.second.get());
        self.active.set(first_count(&self.shared.histograms[usize::from(self.second.get())]));
        self.handled.set(requested);
        // The writes to the full histogram happen before the collector reads it
        self.shared.answered.store(requested, Ordering::Release);
    }

    /// Ticks of [`cpu_ticks`] in nanoseconds, within a millionth. Ticks beyond 2^(64 - TICK_SHIFT) ns (18 minutes),
    /// which 64 bits of the product hold, count as that.
    #[inline]
    pub fn to_nanos(&self, ticks: u64) -> u64 {
        (ticks.min(self.max_ticks) * self.nanos_per_tick) >> TICK_SHIFT
    }
}

// SAFETY: `active` points into `shared`, which the recorder keeps alive wherever it goes, and whose counts are atomics
unsafe impl Send for LatencyRecorder {}

/// The first count of a histogram, for [`LatencyRecorder::count`]
fn first_count(histogram: &Histogram) -> NonNull<AtomicU64> {
    NonNull::from(&*histogram.counts).cast() // from the whole slice: the pointer may reach all of it
}

impl fmt::Debug for LatencyRecorder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LatencyRecorder(handled {})", self.handled.get())
    }
}

/// The end of a [`latency_reporter`] that collects, on another thread than the recorder's
pub struct LatencyCollector {
    shared: Arc<Shared>,
    buckets: LatencyBuckets,
    /// The last request it made
    requests: u64,
    /// The last request whose histogram it took
    taken: u64,
    /// The histogram the recording thread hands over next
    full: usize,
}

impl LatencyCollector {
    pub fn buckets(&self) -> &LatencyBuckets {
        &self.buckets
    }

    /// Asks the recording thread for its histogram, unless a request waits already: it hands it over in its next
    /// turn, and `collect()` gets it. Ask before waking the thread, or it may wake to nothing.
    pub fn request(&mut self) {
        if self.taken == self.requests {
            self.requests += 1;
            self.shared.requested.store(self.requests, Ordering::Release);
        }
    }

    /// The latencies since the previous `collect()`, or since the start: asks the recording thread for its histogram
    /// (see `request()`), and returns its stats if it handed it over (at once if it did already). Otherwise `None`:
    /// the request stays, and a later call gets the histogram.
    pub fn collect(&mut self) -> Option<LatencyStats> {
        self.request();
        if self.shared.answered.load(Ordering::Acquire) != self.requests {
            return None;
        }
        let full = &self.shared.histograms[self.full];
        let stats = self.stats_of(full);
        full.clear(); // the next spare of the recording thread
        self.full ^= 1;
        self.taken = self.requests;
        let collected = &self.shared.collected;
        collected.store(collected.load(Ordering::Relaxed) + stats.count, Ordering::Relaxed);
        Some(stats)
    }

    /// Whether the recording thread handed over its histogram: `collect()` then returns its stats
    pub fn ready(&self) -> bool {
        self.taken != self.requests && self.shared.answered.load(Ordering::Acquire) == self.requests
    }

    /// The latencies collected since the start
    pub fn collected(&self) -> u64 {
        self.shared.collected.load(Ordering::Relaxed)
    }

    fn stats_of(&self, h: &Histogram) -> LatencyStats {
        let load = |count: &AtomicU64| count.load(Ordering::Relaxed);
        let counts: Vec<u64> = h.buckets().iter().map(load).collect();
        let (lower, upper) = (load(h.tail(Tail::Lower)), load(h.tail(Tail::Upper)));
        let count = lower + upper + counts.iter().sum::<u64>();
        let mut stats =
            LatencyStats { count, lower_outliers: lower, upper_outliers: upper, ..LatencyStats::default() };
        if count == 0 {
            return stats;
        }
        let (min, max) = (load(h.tail(Tail::Min)), load(h.tail(Tail::Max)));
        (stats.min, stats.max) = (Duration::from_nanos(min), Duration::from_nanos(max));
        stats.mean = Duration::from_nanos(load(h.tail(Tail::Sum)) / count);

        // The measures in order: the lower outliers, the buckets, the upper outliers. A percentile is the middle of the
        // range of the measure of its rank, narrowed to min and max; the first and the last are min and max.
        let start = self.buckets.start_offset.as_nanos() as u64;
        let size = self.buckets.bucket_size.as_nanos() as u64;
        let end = start + size * counts.len() as u64;
        let mut seen = lower;
        let mut bucket = 0;
        for (k, per_mille) in LatencyStats::PER_MILLE.iter().enumerate() {
            let rank = (count * per_mille).div_ceil(1000).max(1);
            let (low, high) = if rank == 1 {
                (min, min)
            } else if rank == count {
                (max, max)
            } else if rank <= lower {
                (min, start - 1)
            } else {
                while bucket < counts.len() && seen + counts[bucket] < rank {
                    seen += counts[bucket];
                    bucket += 1;
                }
                if bucket < counts.len() {
                    let low = start + bucket as u64 * size;
                    (low, low + size - 1)
                } else {
                    (end, max)
                }
            };
            let low = low.clamp(min, max);
            let high = high.clamp(low, max);
            stats.percentiles[k] = Duration::from_nanos(low + (high - low) / 2);
        }
        stats
    }
}

impl fmt::Debug for LatencyCollector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LatencyCollector({} collected)", self.collected())
    }
}
