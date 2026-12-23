//! The cost of a cycle that reads each of its cells `reads` times, in nanoseconds: straight from a [`LastValueCache`]
//! (direct), through an [`LvcCycleCache`] (cycle), or through an [`LvcCycleTransform`] that keeps the mid price of each
//! quote (transform). Values of 2 copies.
//!
//! - `16 cells of N B, Mx`: a read keeps the first word of the value.
//! - `4096 quotes, mid Mx`: quotes of 64 bytes; a read keeps the mid price of the quote.
//! - `idle`: nobody writes, so after the first cycle no cell changes. `busy`: another thread writes the cells in turn,
//!   all the time.
//!
//! The cases of `lvc_cycle_benchmark` of the C++ nodenative, fewer. `bench/cpp/lvc_cycle.cpp` has the same cases and
//! the same harness; `BENCHES=lvc_cycle bench/compare.sh` runs both.

use std::hint::black_box;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Instant;

use crossbeam_utils::CachePadded;
use nodenative_channel::{LastValueCache, LvcCycleCache, LvcCycleTransform};

const COPIES: usize = 2;
/// Reads of a sample, whatever the cells and the reads of a cycle
const READS: usize = 1 << 16;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Method {
    Direct,
    Cycle,
    Transform,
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

/// A quote of SIZE bytes: its bid and ask, then zeros (timestamps, status...)
#[inline(always)]
fn quote<const SIZE: usize>(bid: f64) -> [u8; SIZE] {
    let mut bytes = [0; SIZE];
    bytes[..8].copy_from_slice(&bid.to_ne_bytes());
    bytes[8..16].copy_from_slice(&(bid + 1.0).to_ne_bytes());
    bytes
}

#[inline(always)]
fn mid_of<const SIZE: usize>(quote: &[u8; SIZE]) -> f64 {
    let bid = f64::from_ne_bytes(quote[..8].try_into().unwrap());
    let ask = f64::from_ne_bytes(quote[8..16].try_into().unwrap());
    (bid + ask) / 2.0
}

#[inline(always)]
fn first_word<const SIZE: usize>(value: &[u8; SIZE]) -> u64 {
    u64::from_ne_bytes(value[..8].try_into().unwrap())
}

// One cycle of each method, in a function of its own: inlined into the closure of a case, the registers that LLVM gave
// to its loop depended on the rest of the closure (`kept` on the stack with values of 256 bytes, not with 32)

/// `mid`: reads keep the mid of the quote, else its first word
#[inline(never)]
fn direct<const SIZE: usize>(cache: &LastValueCache, cells: usize, mid: bool, reads: usize) -> u64 {
    let (mut kept, mut buffer) = (0, [0; SIZE]);
    for _ in 0..reads {
        for cell in 0..cells {
            cache.read(cell, &mut buffer);
            kept ^= if mid { mid_of(&buffer).to_bits() } else { first_word(&buffer) };
        }
    }
    kept
}

#[inline(never)]
fn cycled(quotes: &mut LvcCycleCache, cells: usize, mid: bool, reads: usize) -> u64 {
    let mut kept = 0;
    let cycle = quotes.begin();
    for _ in 0..reads {
        for cell in 0..cells {
            kept ^= if mid {
                let [bid, ask] = *cycle.get::<[f64; 2]>(cell);
                ((bid + ask) / 2.0).to_bits()
            } else {
                *cycle.get::<u64>(cell)
            };
        }
    }
    kept
}

#[inline(never)]
fn transformed<const SIZE: usize>(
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

/// `mid`: reads keep the mid of the quote, else its first word
fn case<const SIZE: usize>(cells: usize, mid: bool, reads: usize, busy: bool, method: Method) {
    let method_name = match method {
        Method::Direct => "direct",
        Method::Cycle => "cycle",
        Method::Transform => "transform",
    };
    let state = if busy { "busy" } else { "idle" };
    let name = if mid {
        format!("{cells} quotes, mid {reads}x, {state}: {method_name}")
    } else {
        format!("{cells} cells of {SIZE} B, {reads}x, {state}: {method_name}")
    };
    if !wanted(&name) {
        return;
    }
    let (cache, mut writers) = LastValueCache::new(cells, SIZE, COPIES, 1).unwrap();
    let mut writer = writers.remove(0);
    for cell in 0..cells {
        writer.write(cell, &quote::<SIZE>(cell as f64));
    }
    let mut quotes = LvcCycleCache::new(cache.clone());
    let mut mids = LvcCycleTransform::new(cache.clone(), |_, quote: &[u8; SIZE]| mid_of(quote)).unwrap();
    // On a line of their own: the writer loads `stop` after each write, and the reader writes next to it otherwise
    let (stop, started) =
        (CachePadded::new(AtomicBool::new(false)), CachePadded::new(AtomicBool::new(false)));
    let cycles = (READS / (cells * reads)).max(1);
    thread::scope(|scope| {
        if busy {
            let (stop, started) = (&stop, &started);
            scope.spawn(move || {
                started.store(true, Ordering::Release);
                let (mut n, mut cell) = (0_u64, 0);
                while !stop.load(Ordering::Relaxed) {
                    writer.write(next(&mut cell, cells), &quote::<SIZE>(n as f64));
                    n += 1;
                }
            });
            while !started.load(Ordering::Acquire) {}
        }
        measure(&name, 101, || {
            let mut kept = 0_u64;
            let start = Instant::now();
            for _ in 0..cycles {
                kept ^= match method {
                    Method::Direct => direct::<SIZE>(&cache, cells, mid, reads),
                    Method::Cycle => cycled(&mut quotes, cells, mid, reads),
                    Method::Transform => transformed(&mut mids, cells, reads),
                };
            }
            let time = start.elapsed().as_nanos() as f64 / cycles as f64;
            black_box(kept);
            time
        });
        stop.store(true, Ordering::Relaxed);
    });
}

fn main() {
    for busy in [false, true] {
        for reads in [1, 2, 8] {
            for method in [Method::Direct, Method::Cycle] {
                case::<32>(16, false, reads, busy, method);
            }
        }
    }
    for busy in [false, true] {
        for reads in [1, 2, 8] {
            for method in [Method::Direct, Method::Cycle] {
                case::<256>(16, false, reads, busy, method);
            }
        }
    }
    for busy in [false, true] {
        for reads in [1, 4] {
            for method in [Method::Direct, Method::Cycle, Method::Transform] {
                case::<64>(4096, true, reads, busy, method);
            }
        }
    }
}
