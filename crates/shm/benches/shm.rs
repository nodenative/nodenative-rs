//! The cost of adding and filling symbols in a table that copies them into its segment of shared memory, in
//! nanoseconds, next to the same table without. `bench/cpp/shm.cpp` has the same cases and the same harness for the C++
//! nodenative, whose table is in its segment; `BENCHES=shm bench/compare.sh` runs both.

use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use nodenative::shm::{SharedMemory, symbol_segment};
use nodenative::{MainSymbol, Record, RecordInfo, SymbolStore, SymbolTable};

/// As `BenchStock` of `crates/core/benches/symbols.rs`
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

/// A store of `info`, with its segment in `memory` if any
fn store(info: &'static RecordInfo, memory: Option<&SharedMemory>) -> Arc<SymbolStore> {
    let mut store = SymbolStore::new(info, CAPACITY, &[]).unwrap();
    if let Some(memory) = memory {
        store.set_mirror(symbol_segment(memory, &store).unwrap()).unwrap();
    }
    Arc::new(store)
}

/// The option of a name, with all its fields
fn option(name: &MainSymbol) -> BenchOption {
    BenchOption { h: BenchStock { h: *name, currency: 840, lot_size: 100 }, strike: 150 }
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
    // In the default folder: /dev/shm on Linux, $TMPDIR on macOS
    let memory = SharedMemory::new(&format!("nn-bench-{}", std::process::id()), None).unwrap();
    let known = names(SYMBOLS, "SYM");
    let option_keys: Vec<BenchOption> = known.iter().map(option).collect();
    for (shared, memory) in [("", None), (", in shared memory", Some(&memory))] {
        measure(&format!("get_index of a new symbol{shared}"), 51, || {
            let empty = SymbolTable::<MainSymbol>::new(store(MainSymbol::INFO, memory)).unwrap();
            each(&known, |symbol| {
                black_box(empty.get_index(symbol).unwrap());
            })
        });
        measure(&format!("get_index that fills the levels a parent added{shared}"), 51, || {
            let store = store(BenchOption::INFO, memory);
            let names = SymbolTable::<MainSymbol>::new(store.clone()).unwrap();
            for symbol in &known {
                names.get_index(symbol).unwrap();
            }
            let options = SymbolTable::<BenchOption>::new(store).unwrap();
            each(&option_keys, |key| {
                black_box(options.get_index(key).unwrap());
            })
        });
    }
}
