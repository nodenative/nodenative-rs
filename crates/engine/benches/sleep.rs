//! How long a short sleep really takes: parked (`thread::park_timeout`) or in a poller of the system
//! (`polling::Poller::wait`: epoll, kqueue or an I/O completion port), for 50 µs and 1 ms. A thread of the engine
//! sleeps in its poller while its nodes poll: it keeps their interval more closely there (`doc/threads.md`).
//! usage: `cargo bench -p nodenative-engine --bench sleep [-- SLEEPS]`, 2000 of each by default. `CASE=...` runs only
//! the cases that contain the text.

use std::time::{Duration, Instant};

use polling::{Events, Poller};

/// Prints how long `sleeps` calls of `sleep` took each, in microseconds: p10, p50, p90 and p99
fn measure(name: &str, sleeps: usize, mut sleep: impl FnMut()) {
    if std::env::var("CASE").is_ok_and(|case| !name.contains(&case)) {
        return;
    }
    let mut took: Vec<u128> = (0..sleeps)
        .map(|_| {
            let start = Instant::now();
            sleep();
            start.elapsed().as_nanos()
        })
        .collect();
    took.sort_unstable();
    let at = |percent: usize| took[(took.len() - 1) * percent / 100] / 1000;
    println!("{name:<16} {:>8} {:>8} {:>8} {:>8}", at(10), at(50), at(90), at(99));
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).filter(|arg| !arg.starts_with('-')).collect();
    let Some(sleeps) = args.first().map_or(Some(2000), |arg| arg.parse().ok().filter(|&sleeps| sleeps > 0))
    else {
        eprintln!("usage: sleep [SLEEPS]");
        std::process::exit(2);
    };
    let poller = Poller::new().expect("a poller");
    let mut events = Events::new();
    println!("How long a sleep takes, {sleeps} of each (µs)");
    println!("{:<16} {:>8} {:>8} {:>8} {:>8}", "", "p10", "p50", "p90", "p99");
    for micros in [50, 1000] {
        let timeout = Duration::from_micros(micros);
        measure(&format!("parked, {micros} us"), sleeps, || std::thread::park_timeout(timeout));
        measure(&format!("poller, {micros} us"), sleeps, || {
            // Nothing wakes it but the timeout: an error would be the poller's, and the numbers would show it
            let _ = poller.wait(&mut events, Some(timeout));
            events.clear();
        });
    }
}
