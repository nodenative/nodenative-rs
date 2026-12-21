//! The cost of a frame of 32 bytes through a ring of 1024 slots, in nanoseconds. `bench/cpp/ring.cpp` has the same
//! cases and the same harness for the C++ nodenative; `bench/compare.sh ring` runs both.

use std::hint::{black_box, spin_loop};
use std::sync::Barrier;
use std::thread;
use std::time::Instant;

use nodenative_channel::{Disruptor, Publisher, Subscriber};

const SLOTS: usize = 1024;
const SIZE: usize = 32;

fn ring(publishers: usize, subscribers: usize) -> (Vec<Publisher>, Vec<Subscriber>) {
    let builder = (0..publishers).fold(Disruptor::builder(SLOTS, SIZE), |b, _| b.publisher("p"));
    let (_, p, s) = (0..subscribers).fold(builder, |b, _| b.subscriber("s")).build().unwrap();
    (p, s)
}

#[inline(always)]
fn publish(publisher: &mut Publisher, value: u64) {
    let frame = black_box([value; SIZE / 8]);
    let mut claim = publisher.claim(1, SIZE).unwrap();
    for (out, word) in claim.as_chunks_mut::<8>().0.iter_mut().zip(frame) {
        out.copy_from_slice(&word.to_ne_bytes());
    }
    claim.commit();
}

#[inline(always)]
fn poll(subscriber: &mut Subscriber, sum: &mut u64) -> usize {
    subscriber.poll(SLOTS, |frame| {
        *sum = sum.wrapping_add(u64::from_ne_bytes(frame.bytes[..8].try_into().unwrap()));
    })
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

/// Publishes and polls on one thread: the instructions, without the cache lines that move between cores
fn one_thread(name: &str, batch: u64) {
    let (mut p, mut s) = ring(1, 1);
    let mut sum = 0;
    measure(name, 201, || {
        let start = Instant::now();
        for _ in 0..200_000 / batch {
            for value in 0..batch {
                publish(&mut p[0], value);
            }
            poll(&mut s[0], &mut sum);
        }
        start.elapsed().as_nanos() as f64 / 200_000.0
    });
    black_box(sum);
}

/// The time of a frame when all threads run as fast as they can
fn throughput(name: &str, publishers: usize, subscribers: usize) {
    const FRAMES: u64 = 3_000_000;
    measure(name, 21, || {
        let (p, s) = ring(publishers, subscribers);
        let ready = Barrier::new(publishers + subscribers + 1);
        thread::scope(|scope| {
            for mut publisher in p {
                let ready = &ready;
                scope.spawn(move || {
                    ready.wait();
                    for value in 0..FRAMES / publishers as u64 {
                        publish(&mut publisher, value);
                    }
                });
            }
            let readers: Vec<_> = s
                .into_iter()
                .map(|mut subscriber| {
                    let ready = &ready;
                    scope.spawn(move || {
                        ready.wait();
                        let (mut left, mut sum) = (FRAMES as usize, 0);
                        while left > 0 {
                            match poll(&mut subscriber, &mut sum) {
                                0 => spin_loop(),
                                taken => left -= taken,
                            }
                        }
                        black_box(sum);
                    })
                })
                .collect();
            ready.wait();
            let start = Instant::now();
            for reader in readers {
                reader.join().unwrap();
            }
            start.elapsed().as_nanos() as f64 / FRAMES as f64
        })
    });
}

/// A frame to another thread and one back: two times the latency
fn round_trip() {
    const TRIPS: u64 = 200_000;
    measure("round trip between 2 threads", 41, || {
        let ((mut p, mut s), (mut back_p, mut back_s)) = (ring(1, 1), ring(1, 1));
        thread::scope(|scope| {
            scope.spawn(move || {
                for value in 0..TRIPS {
                    while poll(&mut s[0], &mut 0) == 0 {
                        spin_loop();
                    }
                    publish(&mut back_p[0], value);
                }
            });
            let start = Instant::now();
            for value in 0..TRIPS {
                publish(&mut p[0], value);
                while poll(&mut back_s[0], &mut 0) == 0 {
                    spin_loop();
                }
            }
            start.elapsed().as_nanos() as f64 / TRIPS as f64
        })
    });
}

fn main() {
    one_thread("publish and poll on 1 thread, 1 by 1", 1);
    one_thread("publish and poll on 1 thread, 100 by 100", 100);
    round_trip();
    throughput("1 publisher, 1 subscriber", 1, 1);
    throughput("1 publisher, 3 subscribers", 1, 3);
    throughput("3 publishers, 1 subscriber", 3, 1);
}
