//! The cost of a write and a read of a [`LastValueCache`] of values of 32 bytes with 2 copies, in nanoseconds.
//! `bench/cpp/lvc.cpp` has the same cases and the same harness for the C++ nodenative; `bench/compare.sh lvc` runs both.

use std::hint::black_box;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Instant;

use nodenative_channel::{LastValueCache, Writer};

const SIZE: usize = 32;
const COPIES: usize = 2;
const OPERATIONS: u64 = 100_000;

fn cache(cells: usize, writers: usize) -> (Arc<LastValueCache>, Vec<Writer>) {
    LastValueCache::new(cells, SIZE, COPIES, writers).unwrap()
}

#[inline(always)]
fn write(writer: &mut Writer, cell: usize, value: u64) {
    let words = black_box([value; SIZE / 8]);
    let mut bytes = [0; SIZE];
    for (out, word) in bytes.as_chunks_mut::<8>().0.iter_mut().zip(words) {
        *out = word.to_ne_bytes();
    }
    writer.write(cell, &bytes);
}

#[inline(always)]
fn read(cache: &LastValueCache, cell: usize, sum: &mut u64) {
    let mut out = [0; SIZE];
    let value = cache.read(cell, &mut out);
    *sum = sum.wrapping_add(value.version).wrapping_add(u64::from_ne_bytes(out[..8].try_into().unwrap()));
}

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

fn per_operation(start: Instant) -> f64 {
    start.elapsed().as_nanos() as f64 / OPERATIONS as f64
}

/// The next cell, without a division: it would take longer than a write
#[inline(always)]
fn next(cell: &mut usize, cells: usize) -> usize {
    let at = *cell;
    *cell = if at + 1 == cells { 0 } else { at + 1 };
    at
}

/// Writes and reads on one thread: the instructions, without cache lines that move between cores
fn one_thread() {
    let (cache, mut writers) = cache(1000, 1);
    measure("write a cell", 101, || {
        let start = Instant::now();
        for value in 0..OPERATIONS {
            write(&mut writers[0], 7, value);
        }
        per_operation(start)
    });
    write(&mut writers[0], 7, 1); // also when CASE skips the writes
    let mut sum = 0;
    measure("read a cell", 101, || {
        let start = Instant::now();
        for _ in 0..OPERATIONS {
            read(&cache, 7, &mut sum);
        }
        per_operation(start)
    });
    measure("write 1000 cells in turn", 101, || {
        let (start, mut cell) = (Instant::now(), 0);
        for value in 0..OPERATIONS {
            write(&mut writers[0], next(&mut cell, 1000), value);
        }
        per_operation(start)
    });
    black_box(sum);
}

/// Reads 10000 cells in turn, written before: memory more than cache lines
fn many_cells() {
    const CELLS: usize = 10_000;
    let (cache, mut writers) = cache(CELLS, 1);
    for cell in 0..CELLS {
        write(&mut writers[0], cell, cell as u64);
    }
    let mut sum = 0;
    measure("read 10000 cells in turn", 101, || {
        let (start, mut cell) = (Instant::now(), 0);
        for _ in 0..OPERATIONS {
            read(&cache, next(&mut cell, CELLS), &mut sum);
        }
        per_operation(start)
    });
    black_box(sum);
}

/// Readers on their threads while writers write as fast as they can: the time of a read, or of a write, as each thread
/// sees it
fn contended(name: &str, cells: usize, writers: usize, readers: usize, time_writes: bool) {
    measure(name, 41, || {
        let (cache, handles) = cache(cells, writers);
        let ready = Barrier::new(writers + readers + 1);
        let done = AtomicBool::new(false);
        thread::scope(|scope| {
            let timed = |writer: bool| if writer == time_writes { OPERATIONS } else { u64::MAX };
            let mut threads = Vec::new();
            for mut writer in handles {
                let (ready, done, count) = (&ready, &done, timed(true));
                threads.push((
                    time_writes,
                    scope.spawn(move || {
                        ready.wait();
                        let (mut value, mut cell) = (0, 0);
                        while value < count && !done.load(Ordering::Relaxed) {
                            write(&mut writer, next(&mut cell, cells), value);
                            value += 1;
                        }
                    }),
                ));
            }
            for reader in 0..readers {
                let (cache, ready, done, count) = (&cache, &ready, &done, timed(false));
                threads.push((
                    !time_writes,
                    scope.spawn(move || {
                        ready.wait();
                        let (mut sum, mut i, mut cell) = (0, 0, reader % cells);
                        while i < count && !done.load(Ordering::Relaxed) {
                            read(cache, next(&mut cell, cells), &mut sum);
                            i += 1;
                        }
                        black_box(sum);
                    }),
                ));
            }
            ready.wait();
            let start = Instant::now();
            for (_, thread) in threads.extract_if(.., |(timed, _)| *timed) {
                thread.join().unwrap();
            }
            let time = per_operation(start);
            done.store(true, Ordering::Relaxed);
            time
        })
    });
}

fn main() {
    one_thread();
    many_cells();
    contended("read a cell that another thread writes", 1, 1, 1, false);
    contended("4 readers, 1 writer, 100 cells", 100, 1, 4, false);
    contended("write a cell that 3 threads read", 1, 1, 3, true);
    contended("3 writers of 1 cell", 1, 3, 0, true);
}
