//! The cost of measuring latencies on the hot path, in nanoseconds: a read of the clocks, and the record of a latency,
//! alone and while another thread collects every millisecond (a handover of the histogram each time).
//! `bench/cpp/latency.cpp` has the same cases and the same harness for the C++ nodenative; `bench/compare.sh` runs
//! both.

use std::hint::black_box;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use nodenative_core::latency::{LatencyBuckets, LatencyRecorder, cpu_ticks, latency_reporter};

/// Operations in a sample
const OPERATIONS: u64 = 100_000;
const SAMPLES: usize = 201;

/// Prints the time of one operation: the fastest sample, the median and the 99th percentile. `CASE=...` runs only the
/// cases that contain the text.
fn measure(name: &str, samples: usize, mut sample: impl FnMut() -> f64) {
    if std::env::var("CASE").is_ok_and(|case| !name.contains(&case)) {
        return;
    }
    sample(); // warm up
    let mut times: Vec<f64> = (0..samples).map(|_| sample()).collect();
    times.sort_by(f64::total_cmp);
    println!("{name}\t{:.2}\t{:.2}\t{:.2}", times[0], times[samples / 2], times[samples * 99 / 100]);
}

/// The time of one of OPERATIONS calls of `f`, with the index of the call
fn each(mut f: impl FnMut(u64)) -> f64 {
    let start = Instant::now();
    for i in 0..OPERATIONS {
        f(i);
    }
    start.elapsed().as_nanos() as f64 / OPERATIONS as f64
}

/// Latencies from 100 ticks to 1 million, about log-normal, so that a record touches many buckets. An array: the
/// index `i & 4095` needs no bounds check.
fn latencies() -> Box<[u64; 4096]> {
    let mut state: u64 = 88172645463325252;
    let mut values = Box::new([0; 4096]);
    for value in values.iter_mut() {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        *value = 100u64 << (state % 14);
        *value += state % *value;
    }
    values
}

/// Records the latencies, while another thread collects every millisecond if `collecting`; checks that every latency
/// was collected
fn record(name: &str, collecting: bool) {
    let values = latencies();
    let (recorder, mut collector) = latency_reporter(LatencyBuckets::default()).unwrap();
    let done = AtomicBool::new(false);
    let mut runs = 0;
    thread::scope(|scope| {
        let collecting = collecting.then(|| {
            scope.spawn(|| {
                while !done.load(Ordering::Relaxed) {
                    collector.collect();
                    thread::sleep(Duration::from_millis(1));
                }
            })
        });
        measure(name, SAMPLES, || {
            runs += 1;
            each(|i| recorder.record(values[(i & 4095) as usize]))
        });
        done.store(true, Ordering::Relaxed);
        if let Some(thread) = collecting {
            thread.join().unwrap();
        }
    });
    // The last interval: this thread records, so it answers
    collector.collect();
    recorder.service();
    collector.collect();
    recorder.service();
    collector.collect();
    if runs != 0 && collector.collected() != runs * OPERATIONS {
        eprintln!("{name}: lost records, {} of {}", collector.collected(), runs * OPERATIONS);
        std::process::exit(1);
    }
}

/// A recorder, and nobody that collects
fn recorder() -> LatencyRecorder {
    latency_reporter(LatencyBuckets::default()).unwrap().0
}

fn main() {
    measure("read the cpu ticks", SAMPLES, || {
        each(|_| {
            black_box(cpu_ticks());
        })
    });
    measure("read the monotonic clock", SAMPLES, || {
        each(|_| {
            black_box(Instant::now());
        })
    });
    record("record", false);
    record("record, collect every 1 ms", true);
    let values = latencies();
    let nanos = recorder();
    measure("record nanos", SAMPLES, || each(|i| nanos.record_nanos(values[(i & 4095) as usize] / 4)));
    let since = recorder();
    measure("record since cpu ticks", SAMPLES, || each(|_| since.record_since(cpu_ticks())));
}
