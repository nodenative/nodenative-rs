//! The clock of the CPU and the latency histograms: the cases of `test/util/LatencyReporter_test.cpp` of the C++
//! nodenative

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use nodenative_core::latency::{
    BucketsError, LatencyBuckets, LatencyCollector, LatencyRecorder, LatencyStats, TICK_SHIFT, cpu_ticks,
    format_nanos, latency_reporter, nanos_per_tick_of, ticks_invariant, ticks_per_second, ticks_source,
    ticks_to_duration,
};

const NS: Duration = Duration::from_nanos(1);

fn reporter(start: u64, size: u64, count: u32) -> (LatencyRecorder, LatencyCollector) {
    let buckets = LatencyBuckets {
        start_offset: Duration::from_nanos(start),
        bucket_size: Duration::from_nanos(size),
        bucket_count: count,
    };
    latency_reporter(buckets).unwrap()
}

/// collect() on the recording thread: the request, the answer of service(), then the stats
fn collect_now(recorder: &LatencyRecorder, collector: &mut LatencyCollector) -> LatencyStats {
    if let Some(stats) = collector.collect() {
        return stats;
    }
    assert!(!collector.ready());
    recorder.service();
    assert!(collector.ready());
    collector.collect().expect("handed over")
}

#[test]
fn clock() {
    assert!(ticks_per_second() > 1e6);
    assert!(ticks_invariant());
    assert!(["rdtsc", "cntvct_el0", "monotonic"].contains(&ticks_source()));
    let mut last = cpu_ticks();
    for _ in 0..1000 {
        let now = cpu_ticks();
        assert!(now >= last);
        last = now;
    }
    // A sleep of 20 ms, measured in ticks: at least 20 ms, and close to what Instant measured
    let start = cpu_ticks();
    let instant = Instant::now();
    std::thread::sleep(Duration::from_millis(20));
    let measured = ticks_to_duration(cpu_ticks() - start);
    let elapsed = instant.elapsed();
    assert!(measured >= Duration::from_micros(19_900), "{measured:?}");
    if cfg!(miri) {
        return; // its clock advances with the code it runs: a read takes more than the 50 µs allowed
    }
    let error = measured.as_secs_f64() - elapsed.as_secs_f64();
    assert!(error.abs() < elapsed.as_secs_f64() * 0.01 + 50e-6, "{measured:?} against {elapsed:?}");
}

#[test]
fn buckets() {
    let error = |start: u64, size: u64, count: u32| {
        let buckets = LatencyBuckets {
            start_offset: Duration::from_nanos(start),
            bucket_size: Duration::from_nanos(size),
            bucket_count: count,
        };
        latency_reporter(buckets).err().map(|e| e.to_string())
    };
    let size = "bucketSize: a power of 2 nanoseconds (1ns, 2ns, 4ns ... 32ns, 64ns ...), not";
    assert_eq!(error(0, 100, 4096), Some(format!("{size} 100ns")));
    assert_eq!(error(0, 0, 4096), Some(format!("{size} 0s")));
    let second = LatencyBuckets { bucket_size: Duration::from_secs(1), ..LatencyBuckets::default() };
    assert_eq!(second.check(), Err(BucketsError::BucketSize(Duration::from_secs(1))), "2^30 ns would be");
    assert_eq!(error(0, 32, 0), Some("bucketCount: 1 to 16777216, not 0".into()));
    assert_eq!(error(0, 32, (1 << 24) + 1), Some("bucketCount: 1 to 16777216, not 16777217".into()));
    let largest = LatencyBuckets {
        start_offset: Duration::from_nanos(1000),
        bucket_size: Duration::from_nanos(1024),
        bucket_count: 1 << 24,
    };
    assert_eq!(largest.check(), Ok(()), "checked only: 2 histograms of 128 MiB");
    let long = u64::MAX - 10;
    assert_eq!(error(long, 1, 100), Some(format!("startOffset: {} is too long", format_nanos(long.into()))));
    assert_eq!(LatencyBuckets::default().end(), Duration::from_micros(131) + Duration::from_nanos(72));
}

#[test]
fn format() {
    assert_eq!(format_nanos(0), "0s");
    assert_eq!(format_nanos(120), "120ns");
    assert_eq!(format_nanos(1250), "1.25us");
    assert_eq!(format_nanos(131_072), "131.072us");
    assert_eq!(format_nanos(1_000_001), "1.000001ms");
    assert_eq!(format_nanos(120_000_000_000), "2m");
    assert_eq!(format_nanos(90_000_000_000), "1.5m");
}

#[test]
fn percentiles() {
    let (recorder, mut collector) = reporter(0, 1, 1000);
    assert_eq!(collect_now(&recorder, &mut collector).count, 0);
    for v in (1..=100).rev() {
        recorder.record_nanos(v);
    }
    let stats = collect_now(&recorder, &mut collector);
    assert_eq!((stats.count, stats.lower_outliers + stats.upper_outliers), (100, 0));
    assert_eq!(
        (stats.min, stats.max, stats.mean),
        (NS, 100 * NS, 50 * NS),
        "a mean of 50.5: the integer part"
    );
    // The measure of rank ceil(p * count), exact with buckets of 1 ns
    let expected = [1, 5, 10, 25, 50, 75, 90, 95, 99, 100].map(|ns| ns * NS);
    assert_eq!(stats.percentiles, expected);
    let text = stats.to_string();
    assert!(text.starts_with("100 measures, min 1ns, p1 1ns, p5 5ns,"), "{text}");
    assert!(text.ends_with(", p99.9 100ns, max 100ns, mean 50ns"), "{text}");

    // The next interval has only what came after
    assert_eq!(collect_now(&recorder, &mut collector).count, 0);
    recorder.record_nanos(30);
    let stats = collect_now(&recorder, &mut collector);
    assert_eq!((stats.count, stats.min, stats.max, stats.percentiles), (1, 30 * NS, 30 * NS, [30 * NS; 10]));
    assert_eq!(collector.collected(), 101);

    // Ranks without a rounding error of floating point: 0.1 * 30 is 3.0000000000000004
    for v in 1..=30 {
        recorder.record_nanos(v);
    }
    assert_eq!(collect_now(&recorder, &mut collector).percentiles[2], 3 * NS);
}

/// Buckets of 8 ns from 100 to 180 ns: what is below or above counts as an outlier, with its exact min and max
#[test]
fn outliers() {
    let (recorder, mut collector) = reporter(100, 8, 10);
    recorder.record_nanos(50); // below
    recorder.record_nanos(60); // below
    for v in 100..180 {
        recorder.record_nanos(v); // 8 in each bucket
    }
    recorder.record_nanos(180); // above: the end is excluded
    for v in (5000..=9000).step_by(1000) {
        recorder.record_nanos(v);
    }
    let stats = collect_now(&recorder, &mut collector);
    assert_eq!((stats.count, stats.lower_outliers, stats.upper_outliers), (88, 2, 6));
    assert_eq!((stats.min, stats.max), (50 * NS, 9000 * NS));
    // p1: rank 1, the min. p5: rank 5, in the first bucket [100, 107], its middle. p50: rank 44, bucket 5 [140, 147].
    assert_eq!((stats.p1(), stats.percentiles[1], stats.p50()), (50 * NS, 103 * NS, 143 * NS));
    // p90: rank 80, the last bucket [172, 179]. p95: rank 84, the second upper outlier: between the end and the max.
    // p99: rank 88, the max.
    assert_eq!(stats.percentiles[6], 175 * NS);
    assert_eq!(stats.percentiles[7], (180 + (9000 - 180) / 2) * NS);
    assert_eq!(stats.p99(), 9000 * NS);
    assert_eq!(stats.mean, (50 + 60 + (100 + 179) * 40 + 180 + 35000) / 88 * NS);
    assert!(stats.to_string().starts_with("88 measures (2 below the buckets, 6 above), min 50ns"), "{stats}");

    // Lower outliers: a percentile among them is between the min and the start, or the max if lower
    let (low, mut collector) = reporter(1000, 1, 10);
    for i in 0..10 {
        low.record_nanos(100 + i);
    }
    assert_eq!(collect_now(&low, &mut collector).p50(), 104 * NS);
    for v in [100, 110, 5000] {
        low.record_nanos(v);
    }
    assert_eq!(collect_now(&low, &mut collector).p50(), (100 + (999 - 100) / 2) * NS);
}

#[test]
fn ticks() {
    let (recorder, mut collector) = latency_reporter(LatencyBuckets::default()).unwrap();
    let second = ticks_per_second() as u64;
    assert!((recorder.to_nanos(second) as f64 - 1e9).abs() < 1e3);
    assert!((recorder.to_nanos(second / 1000) as f64 - 1e6).abs() <= 2.0);
    assert_eq!(recorder.to_nanos(0), 0);
    // Longer than the product holds: clamped, not wrapped
    assert!(recorder.to_nanos(u64::MAX) >= 60_000_000_000);
    assert!(recorder.to_nanos(u64::MAX) >= recorder.to_nanos(second * 60));
    recorder.record(second / 1_000_000); // 1 µs
    // A start after now: another core's counter, counted as 0
    recorder.record_since(cpu_ticks() + 1_000_000_000);
    let stats = collect_now(&recorder, &mut collector);
    assert_eq!((stats.count, stats.min), (2, Duration::ZERO));
    assert!((stats.max.as_nanos() as f64 - 1000.0).abs() <= 2.0, "{:?}", stats.max);
}

/// The scale of to_nanos(): within a millionth for any rate of x86-64 counters (calibrated on Linux, e.g. 2.397348 GHz)
/// and arm64's (24 MHz on Apple Silicon)
#[test]
fn tick_scale() {
    for rate in [24e6, 1e9, 2.397348e9, 2.4e9, 2.49991e9, 3.7e9, 5e9] {
        let nanos = (rate as u64 * nanos_per_tick_of(rate)) >> TICK_SHIFT;
        assert!((nanos as f64 - 1e9).abs() < 1e3, "{rate}: {nanos}");
    }
}

/// The collector asks; the recording thread answers at its next record or service. Until then collect() waits, and
/// nothing is lost.
#[test]
fn idle_recorder() {
    let (recorder, mut collector) = latency_reporter(LatencyBuckets::default()).unwrap();
    recorder.record_nanos(10);
    let mut collect = || std::thread::scope(|scope| scope.spawn(|| collector.collect()).join().unwrap());
    assert_eq!(collect(), None, "another thread asks");
    recorder.record_nanos(20); // the answer: the histogram with 10 goes, 20 counts in the next
    let stats = collect().unwrap();
    assert_eq!((stats.count, stats.max), (1, 10 * NS));
    assert_eq!(collect(), None);
    recorder.service();
    let stats = collect().unwrap();
    assert_eq!((stats.count, stats.min), (1, 20 * NS));
}

/// request() asks without collecting: the recording thread hands over at its next service, and collect() takes it.
/// A request that waits for collect() is not made again.
#[test]
fn request() {
    let (recorder, mut collector) = latency_reporter(LatencyBuckets::default()).unwrap();
    recorder.record_nanos(10);
    collector.request();
    assert!(!collector.ready());
    recorder.service();
    assert!(collector.ready());
    collector.request(); // the answer waits for collect(): no new request
    assert!(collector.ready());
    recorder.record_nanos(20); // in the next histogram
    let stats = collector.collect().unwrap();
    assert_eq!((stats.count, stats.max), (1, 10 * NS));
    assert_eq!(collector.collect(), None, "a new request");
}

/// One thread records while another collects: every latency counts in one interval, and each interval's min, max and
/// percentiles are in order and within the values recorded
#[test]
fn collect_while_recording() {
    let total: u64 = if cfg!(miri) { 2_000 } else { 400_000 };
    let (recorder, mut collector) = reporter(200, 16, 256);
    let done = &AtomicBool::new(false);
    let (mut counted, mut intervals) = (0, 0);
    let mut check = |stats: Option<LatencyStats>| {
        let Some(stats) = stats.filter(|stats| stats.count != 0) else { return };
        intervals += 1;
        counted += stats.count;
        assert!(stats.min >= 100 * NS && stats.max <= 5099 * NS, "{stats}");
        let mut last = stats.min;
        for p in stats.percentiles {
            assert!(p >= last, "{stats}");
            last = p;
        }
        assert!(last <= stats.max && stats.mean >= stats.min && stats.mean <= stats.max, "{stats}");
    };
    let recorder = std::thread::scope(|scope| {
        let writer = scope.spawn(move || {
            for i in 0..total {
                recorder.record_nanos(100 + i % 5000); // outliers on both sides
            }
            done.store(true, Ordering::Release);
            recorder
        });
        while !done.load(Ordering::Acquire) {
            check(collector.collect());
        }
        writer.join().unwrap()
    });
    // The last interval: this thread records now, so it answers
    check(collector.collect());
    recorder.service();
    check(collector.collect());
    recorder.service();
    check(collector.collect());
    assert_eq!((counted, collector.collected()), (total, total));
    assert!(intervals >= 1);
}
