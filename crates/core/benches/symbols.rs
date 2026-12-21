//! The cost of looking up and adding symbols, in nanoseconds. `bench/cpp/symbols.cpp` has the same cases and the same
//! harness for the C++ nodenative; `bench/compare.sh` runs both.

use std::hint::black_box;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Instant;

use nodenative_core::{MainSymbol, Record, SymbolStore, SymbolTable};

const SYMBOLS: usize = 10_000;
const CAPACITY: u64 = 16_384;

fn names(count: usize, prefix: &str) -> Vec<MainSymbol> {
    (0..count).map(|i| MainSymbol::new(&format!("{prefix}{i:06}.XLON")).unwrap()).collect()
}

fn table() -> SymbolTable<MainSymbol> {
    SymbolTable::new(Arc::new(SymbolStore::new(MainSymbol::INFO, CAPACITY, &[]).unwrap())).unwrap()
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

/// The time of one call of `f` for each symbol
fn each(symbols: &[MainSymbol], mut f: impl FnMut(&MainSymbol)) -> f64 {
    let start = Instant::now();
    for symbol in symbols {
        f(black_box(symbol));
    }
    start.elapsed().as_nanos() as f64 / symbols.len() as f64
}

fn main() {
    let known = names(SYMBOLS, "SYM");
    let missing = names(SYMBOLS, "NONE");
    let table = table();
    for symbol in &known {
        table.get_index(symbol).unwrap();
    }

    measure("find, 10000 symbols", 201, || {
        each(&known, |symbol| {
            black_box(table.find(symbol));
        })
    });
    measure("find a symbol that is not there", 201, || {
        each(&missing, |symbol| {
            black_box(table.find(symbol));
        })
    });
    measure("get_index of a symbol that is there", 201, || {
        each(&known, |symbol| {
            black_box(table.get_index(symbol).unwrap());
        })
    });
    measure("get_index of a new symbol", 51, || {
        let empty = self::table();
        each(&known, |symbol| {
            black_box(empty.get_index(symbol).unwrap());
        })
    });
    measure("find on 4 threads at once", 51, || {
        let ready = Barrier::new(5);
        thread::scope(|scope| {
            let threads: Vec<_> = (0..4)
                .map(|_| {
                    scope.spawn(|| {
                        ready.wait();
                        let rounds: f64 = (0..10)
                            .map(|_| {
                                each(&known, |symbol| {
                                    black_box(table.find(symbol));
                                })
                            })
                            .sum();
                        rounds / 10.0
                    })
                })
                .collect();
            ready.wait();
            threads.into_iter().map(|thread| thread.join().unwrap()).sum::<f64>() / 4.0
        })
    });
}
