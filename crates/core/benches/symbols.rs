//! The cost of looking up and adding symbols, in nanoseconds. `bench/cpp/symbols.cpp` has the same cases and the same
//! harness for the C++ nodenative; `bench/compare.sh` runs both.

// The macros name the crate `nodenative`
extern crate nodenative_core as nodenative;

use std::hint::black_box;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Instant;

use nodenative::{MainSymbol, Record, Symbol, SymbolId, SymbolStore, SymbolTable};

/// As `BenchStock` of the C++ `samples/symbol_benchmark.cpp`
#[nodenative::symbol("bench.Stock", version = 1)]
struct BenchStock {
    #[parent]
    h: MainSymbol,
    currency: u32,
    lot_size: u32,
}

/// A table of 3 levels: main, stock, option
#[nodenative::symbol("bench.Option", version = 1)]
struct BenchOption {
    #[parent]
    h: BenchStock,
    strike: i64,
}

const SYMBOLS: usize = 10_000;
const CAPACITY: u64 = 16_384;

fn names(count: usize, prefix: &str) -> Vec<MainSymbol> {
    (0..count).map(|i| MainSymbol::new(&format!("{prefix}{i:06}.XLON")).unwrap()).collect()
}

fn table() -> SymbolTable<MainSymbol> {
    SymbolTable::new(Arc::new(SymbolStore::new(MainSymbol::INFO, CAPACITY, &[]).unwrap())).unwrap()
}

/// A table of options, and its view by names
fn options() -> (SymbolTable<BenchOption>, SymbolTable<MainSymbol>) {
    let store = Arc::new(SymbolStore::new(BenchOption::INFO, CAPACITY, &[]).unwrap());
    (SymbolTable::new(store.clone()).unwrap(), SymbolTable::new(store).unwrap())
}

/// The option of a name, with all its fields
fn option(name: &MainSymbol) -> BenchOption {
    BenchOption { h: BenchStock { h: *name, currency: 840, lot_size: 100 }, strike: 150 }
}

/// The first byte of a symbol, to read it
fn first_byte<S: Symbol>(symbol: &S) -> u8 {
    // SAFETY: a symbol has at least one byte, all initialized: Pod
    unsafe { *std::ptr::from_ref(symbol).cast::<u8>() }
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

/// The time of one call of `f` for each item
fn each<T>(items: &[T], mut f: impl FnMut(&T)) -> f64 {
    let start = Instant::now();
    for item in items {
        f(black_box(item));
    }
    start.elapsed().as_nanos() as f64 / items.len() as f64
}

fn main() {
    let known = names(SYMBOLS, "SYM");
    let missing = names(SYMBOLS, "NONE");
    let table = table();
    let ids: Vec<SymbolId> = known.iter().map(|symbol| table.get_index(symbol).unwrap()).collect();
    let option_keys: Vec<BenchOption> = known.iter().map(option).collect();
    let (full, full_names) = options();
    for key in &option_keys {
        full.get_index(key).unwrap();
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
    measure("at, 10000 symbols", 201, || {
        each(&ids, |&id| {
            black_box(first_byte(table.at(id)));
        })
    });
    measure("get_index through a parent view, 3 levels", 201, || {
        each(&known, |symbol| {
            black_box(full_names.get_index(symbol).unwrap());
        })
    });
    measure("get_index of a known symbol, all its fields", 201, || {
        each(&option_keys, |key| {
            black_box(full.get_index(key).unwrap());
        })
    });
    // As a SymbolSubscriber adds a message: the symbol is there, with the same values
    let (size, mut key) = (BenchOption::INFO.size, Vec::new());
    measure("intern_received_if_same of a known symbol, all its fields", 201, || {
        each(&option_keys, |option| {
            let record = bytemuck::bytes_of(option);
            black_box(full.store().intern_received_if_same(size, size, record, &mut key).unwrap());
        })
    });
    measure("get_index that fills the levels a parent added", 51, || {
        let (options, names) = options();
        for symbol in &known {
            names.get_index(symbol).unwrap();
        }
        each(&option_keys, |key| {
            black_box(options.get_index(key).unwrap());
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
