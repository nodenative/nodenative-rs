//! Push against pull, for a calculation that runs in cycles and uses the mid price of quotes of 64 bytes: the cost of
//! a cycle, in nanoseconds.
//!
//! - `pull`: a [`LastValueCache`] of the quotes, read through an [`LvcCycleTransform`] that keeps their mids. Each
//!   cycle reads the cells it is asked for: a load of each cell's state, and a copy of the quotes that changed.
//! - `push`: a [`Disruptor`] of 1024 slots of the quotes, the cell in the kind of each frame, drained at the start of
//!   each cycle into an [`LvcLocal`] of mids. Each cycle handles the quotes that arrived, then reads its own memory.
//!
//! A cycle reads each of 16 or 4096 cells 1 or 4 times. Another thread writes the cells in turn: `idle` not at all,
//! `sparse` one quote every microsecond, `busy` all the time. A Disruptor's writer waits for room in the ring (it
//! loses no quote), a LastValueCache's never waits. After each case a line on stderr says how many quotes a push cycle
//! handled, and how many millions of quotes per second the writer published.
//!
//! The cases of `lvc_local_benchmark` of the C++ nodenative. `bench/cpp/lvc_local.cpp` has the same cases and the
//! same harness; `BENCHES=lvc_local bench/compare.sh` runs both.

use std::hint::{black_box, spin_loop};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use crossbeam_utils::CachePadded;
use nodenative_channel::{ClaimError, Disruptor, LastValueCache, LvcCycleTransform, LvcLocal, Subscriber};

const COPIES: usize = 2;
const SIZE: usize = 64;
/// Of the Disruptor
const SLOTS: usize = 1024;
/// Reads of a sample, whatever the cells and the reads of a cycle
const READS: usize = 1 << 16;
/// Between two quotes of the sparse writer
const SPARSE_PERIOD: Duration = Duration::from_micros(1);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Writer {
    Idle,
    Sparse,
    Busy,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Method {
    Pull,
    Push,
}

/// Whether `CASE` asks for the case: `CASE=...` runs only the cases that contain the text
fn wanted(name: &str) -> bool {
    std::env::var("CASE").map_or(true, |case| name.contains(&case))
}

/// Prints the time of one cycle: the fastest sample, the median and the 99th percentile
fn measure(name: &str, samples: usize, mut sample: impl FnMut() -> f64) {
    sample(); // warm up
    let mut times: Vec<f64> = (0..samples).map(|_| sample()).collect();
    times.sort_by(f64::total_cmp);
    println!("{name}\t{:.2}\t{:.2}\t{:.2}", times[0], times[samples / 2], times[samples * 99 / 100]);
}

/// The next cell, without a division: it would take longer than a write
#[inline(always)]
fn next(cell: &mut usize, cells: usize) -> usize {
    let at = *cell;
    *cell = if at + 1 == cells { 0 } else { at + 1 };
    at
}

/// A quote: its bid and ask, then zeros (timestamps, status...)
#[inline(always)]
fn quote(bid: f64) -> [u8; SIZE] {
    let mut bytes = [0; SIZE];
    bytes[..8].copy_from_slice(&bid.to_ne_bytes());
    bytes[8..16].copy_from_slice(&(bid + 1.0).to_ne_bytes());
    bytes
}

#[inline(always)]
fn mid_of(quote: &[u8]) -> f64 {
    let [bid, ask]: [f64; 2] = bytemuck::pod_read_unaligned(&quote[..16]);
    (bid + ask) / 2.0
}

// One cycle of each method, in a function of its own, as in the cycle cache bench: inlined into the closure of a
// case, the registers of its loop would depend on the rest of the closure

#[inline(never)]
fn pulled(
    mids: &mut LvcCycleTransform<[u8; SIZE], f64, impl FnMut(usize, &[u8; SIZE]) -> f64>,
    cells: usize,
    reads: usize,
) -> u64 {
    let mut kept = 0;
    let cycle = mids.begin();
    for _ in 0..reads {
        for cell in 0..cells {
            kept ^= cycle.get(cell).to_bits();
        }
    }
    kept
}

#[inline(never)]
fn pushed(
    ring: &mut Subscriber,
    mids: &mut LvcLocal<f64>,
    cells: usize,
    reads: usize,
    handled: &mut u64,
) -> u64 {
    *handled += ring.poll(SLOTS, |frame| mids.set(frame.kind as usize, mid_of(frame.bytes))) as u64;
    let mut kept = 0;
    for _ in 0..reads {
        for cell in 0..cells {
            kept ^= mids.get(cell).to_bits();
        }
    }
    kept
}

/// The writer's loop: `publish(cell, quote)` returns false when it should stop (a Disruptor's writer, waiting for
/// room). Returns the quotes it published.
fn write_loop(
    cells: usize,
    writer: Writer,
    stop: &AtomicBool,
    mut publish: impl FnMut(usize, &[u8; SIZE]) -> bool,
) -> u64 {
    let (mut n, mut cell) = (0_u64, 0);
    let mut at = Instant::now();
    while !stop.load(Ordering::Relaxed) {
        if !publish(next(&mut cell, cells), &quote(n as f64)) {
            break;
        }
        n += 1;
        if writer == Writer::Sparse {
            at += SPARSE_PERIOD;
            while Instant::now() < at && !stop.load(Ordering::Relaxed) {
                spin_loop();
            }
        }
    }
    n
}

fn case(cells: usize, reads: usize, writer_kind: Writer, method: Method) {
    let writer_name = match writer_kind {
        Writer::Idle => "idle",
        Writer::Sparse => "sparse",
        Writer::Busy => "busy",
    };
    let method_name = if method == Method::Pull { "pull" } else { "push" };
    let name = format!("{cells} quotes, mid {reads}x, {writer_name}: {method_name}");
    if !wanted(&name) {
        return;
    }
    let (cache, mut writers) = LastValueCache::new(cells, SIZE, COPIES, 1).unwrap();
    let mut lvc_out = writers.remove(0);
    let mut mids = LvcCycleTransform::new(cache, |_, quote: &[u8; SIZE]| mid_of(quote)).unwrap();
    let (_ring, mut publishers, mut subscribers) =
        Disruptor::builder(SLOTS, SIZE).publisher("w").subscriber("push").build().unwrap();
    let (mut ring_out, mut ring_in) = (publishers.remove(0), subscribers.remove(0));
    let mut local = LvcLocal::<f64>::new(cells).unwrap();

    // Every cell once, before the clock
    let mut handled = 0;
    for cell in 0..cells {
        let quote = quote(cell as f64);
        if method == Method::Pull {
            lvc_out.write(cell, &quote);
        } else {
            let mut claim = ring_out.claim(cell as u32, SIZE).unwrap();
            claim.copy_from_slice(&quote);
            claim.commit();
            if cell % (SLOTS / 2) == SLOTS / 2 - 1 {
                pushed(&mut ring_in, &mut local, 0, 0, &mut handled);
            }
        }
    }
    pushed(&mut ring_in, &mut local, 0, 0, &mut handled);
    handled = 0;

    // On a line of their own: the writer loads `stop` in its loop, and the reader writes next to it otherwise
    let (stop, started) =
        (CachePadded::new(AtomicBool::new(false)), CachePadded::new(AtomicBool::new(false)));
    let (writes, write_time) = (AtomicU64::new(0), AtomicU64::new(0));
    let cycles = (READS / (cells * reads)).max(1);
    let mut all_cycles = 0;
    thread::scope(|scope| {
        if writer_kind != Writer::Idle {
            let (stop, started, writes, write_time) = (&stop, &started, &writes, &write_time);
            scope.spawn(move || {
                started.store(true, Ordering::Release);
                let start = Instant::now();
                let n = if method == Method::Pull {
                    write_loop(cells, writer_kind, stop, |cell, quote| {
                        lvc_out.write(cell, quote);
                        true
                    })
                } else {
                    write_loop(cells, writer_kind, stop, |cell, quote| {
                        loop {
                            match ring_out.try_claim(cell as u32, SIZE) {
                                Ok(mut claim) => {
                                    claim.copy_from_slice(quote);
                                    claim.commit();
                                    return true;
                                }
                                Err(ClaimError::Full) if !stop.load(Ordering::Relaxed) => spin_loop(),
                                Err(ClaimError::Full) => return false,
                                Err(error) => panic!("{error}"),
                            }
                        }
                    })
                };
                write_time.store(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
                writes.store(n, Ordering::Relaxed);
            });
            while !started.load(Ordering::Acquire) {}
        }
        measure(&name, 101, || {
            let mut kept = 0_u64;
            let start = Instant::now();
            for _ in 0..cycles {
                kept ^= match method {
                    Method::Pull => pulled(&mut mids, cells, reads),
                    Method::Push => pushed(&mut ring_in, &mut local, cells, reads, &mut handled),
                };
            }
            let time = start.elapsed().as_nanos() as f64 / cycles as f64;
            black_box(kept);
            all_cycles += cycles;
            time
        });
        stop.store(true, Ordering::Relaxed);
    });
    let per_cycle = handled as f64 / all_cycles as f64;
    let mpub =
        writes.load(Ordering::Relaxed) as f64 * 1000.0 / write_time.load(Ordering::Relaxed).max(1) as f64;
    eprintln!("# rust {name}: {per_cycle:.1} quotes per cycle, writer {mpub:.1} Mpub/s");
}

fn main() {
    for cells in [16, 4096] {
        for writer in [Writer::Idle, Writer::Sparse, Writer::Busy] {
            for reads in [1, 4] {
                for method in [Method::Pull, Method::Push] {
                    case(cells, reads, writer, method);
                }
            }
        }
    }
}
