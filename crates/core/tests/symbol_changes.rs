//! The changes of a symbol table, read by SymbolChanges: the cases of `SymbolChanges_test.cpp` of the C++ nodenative

extern crate nodenative_core as nodenative;

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};

use nodenative::{
    MainSymbol, Record, SymbolChange, SymbolChanges, SymbolId, SymbolStore, SymbolTable, symbol,
};

#[symbol("changes.Stock", version = 1)]
struct ChStockSym {
    #[parent]
    h: MainSymbol,
    currency: u32,
    lot_size: u32,
}

#[symbol("changes.Option", version = 1)]
struct ChOptionSym {
    #[parent]
    h: ChStockSym,
    strike: i64,
}

fn name(text: &str) -> MainSymbol {
    MainSymbol::new(text).unwrap()
}

fn stock(text: &str, currency: u32) -> ChStockSym {
    ChStockSym { h: name(text), currency, lot_size: 0 }
}

fn option(text: &str, strike: i64) -> ChOptionSym {
    ChOptionSym { h: stock(text, 840), strike }
}

/// A table of options, and its views
struct Options {
    store: Arc<SymbolStore>,
    names: SymbolTable<MainSymbol>,
    stocks: SymbolTable<ChStockSym>,
    options: SymbolTable<ChOptionSym>,
}

impl Options {
    fn new(capacity: u64) -> Self {
        let store = Arc::new(SymbolStore::new(ChOptionSym::INFO, capacity, &[]).unwrap());
        Self {
            names: SymbolTable::new(store.clone()).unwrap(),
            stocks: SymbolTable::new(store.clone()).unwrap(),
            options: SymbolTable::new(store.clone()).unwrap(),
            store,
        }
    }
}

const NAME_SIZE: u32 = size_of::<MainSymbol>() as u32;
const STOCK_SIZE: u32 = size_of::<ChStockSym>() as u32;
const OPTION_SIZE: u32 = size_of::<ChOptionSym>() as u32;

/// The changes of one poll with room for `max`, as (ID, filled)
fn poll(changes: &mut SymbolChanges, max: usize) -> Vec<(u64, u32)> {
    let mut seen = Vec::new();
    let n = changes.poll(max, |change| seen.push((change.id.0, change.filled)));
    assert_eq!(n, seen.len());
    seen
}

/// Each symbol when it is added, then each time more of its levels are filled; the symbols there at the start first
#[test]
fn adds_and_fills() {
    let t = Options::new(16);
    let aapl = t.names.get_index(&name("AAPL")).unwrap().0;
    let msft = t.options.get_index(&option("MSFT", 300)).unwrap().0;
    let mut changes = SymbolChanges::new(t.store.clone());
    assert_eq!(poll(&mut changes, 64), [(aapl, NAME_SIZE), (msft, OPTION_SIZE)], "those in the table first");
    assert_eq!(poll(&mut changes, 64), []);

    t.names.get_index(&name("AAPL")).unwrap();
    t.options.get_index(&option("MSFT", 300)).unwrap();
    assert_eq!(poll(&mut changes, 64), [], "a symbol that is there, and filled: no change");
    assert_eq!(t.store.changes(), 2);

    t.stocks.get_index(&stock("AAPL", 840)).unwrap();
    assert_eq!(poll(&mut changes, 64), [(aapl, STOCK_SIZE)], "a level filled");
    t.stocks.get_index(&stock("AAPL", 978)).unwrap();
    assert_eq!(poll(&mut changes, 64), [], "filled once: other values change nothing");

    t.options.get_index(&option("AAPL", 150)).unwrap();
    let ibm = t.names.get_index(&name("IBM")).unwrap().0;
    assert_eq!(poll(&mut changes, 1), [(aapl, OPTION_SIZE)], "at most the room given");
    assert_eq!(poll(&mut changes, 1), [(ibm, NAME_SIZE)]);
    assert_eq!(poll(&mut changes, 1), []);
    assert_eq!(poll(&mut changes, 0), [], "no room");

    t.stocks.get_index(&stock("IBM", 840)).unwrap();
    t.options.get_index(&option("IBM", 120)).unwrap();
    assert_eq!(poll(&mut changes, 64), [(ibm, OPTION_SIZE)], "two fills between polls come as one");
    assert_eq!(t.store.changes(), 7, "3 adds, 4 fills");
    assert_eq!(changes.rescans(), 0);

    let mut later = SymbolChanges::new(t.store.clone());
    assert_eq!(
        poll(&mut later, 64),
        [(aapl, OPTION_SIZE), (msft, OPTION_SIZE), (ibm, OPTION_SIZE)],
        "a reader created later: the table as it is"
    );
}

/// A received symbol is a change too, and so is its fill
#[test]
fn received() {
    let t = Options::new(16);
    let mut changes = SymbolChanges::new(t.store.clone());
    let mut key = Vec::new();
    let record = option("AAPL", 150);
    let id = t.store.intern_received(OPTION_SIZE, STOCK_SIZE, bytemuck::bytes_of(&record), &mut key).unwrap();
    assert_eq!(poll(&mut changes, 64), [(id.0, STOCK_SIZE)]);
    t.store.intern_received(OPTION_SIZE, OPTION_SIZE, bytemuck::bytes_of(&record), &mut key).unwrap();
    assert_eq!(poll(&mut changes, 64), [(id.0, OPTION_SIZE)]);
    assert_eq!(t.store.changes(), 2);
}

/// A new symbol whose fill panics is no change: the next one takes its entry of the log
#[test]
fn a_fill_that_panics() {
    let t = Options::new(16);
    let mut changes = SymbolChanges::new(t.store.clone());
    let panicked = catch_unwind(AssertUnwindSafe(|| {
        t.names.get_index_with(&name("AAPL"), |_| panic!("the fill fails")).unwrap();
    }));
    assert!(panicked.is_err());
    assert_eq!(t.store.changes(), 0);
    assert_eq!(poll(&mut changes, 64), []);
    let msft = t.names.get_index(&name("MSFT")).unwrap().0;
    assert_eq!(t.store.changes(), 1);
    assert_eq!(poll(&mut changes, 64), [(msft, NAME_SIZE)]);
}

/// A reader that falls more than the log behind reads the whole table again
#[test]
fn falls_behind() {
    const LOG: u64 = SymbolStore::CHANGE_LOG_SIZE;
    let t = Options::new(2 * LOG + 8);
    let mut changes = SymbolChanges::new(t.store.clone());
    for i in 0..LOG {
        t.names.get_index(&name(&format!("S{i}"))).unwrap();
    }
    assert_eq!(poll(&mut changes, 2 * LOG as usize).len() as u64, LOG, "the log holds them all");
    assert_eq!(changes.rescans(), 0);

    // The size of the log and one more: the oldest is gone. The fill of a symbol read before comes too.
    t.stocks.get_index(&stock("S7", 840)).unwrap();
    for i in LOG..2 * LOG {
        t.names.get_index(&name(&format!("S{i}"))).unwrap();
    }
    let all = poll(&mut changes, 2 * LOG as usize + 8);
    assert_eq!(changes.rescans(), 1);
    assert_eq!(all.len() as u64, LOG + 1);
    assert_eq!(all[0], (7, STOCK_SIZE));
    for (i, &change) in all.iter().enumerate().skip(1) {
        assert_eq!(change, (LOG + i as u64 - 1, NAME_SIZE));
    }
    assert_eq!(poll(&mut changes, 64), []);
}

/// The change that replaces the entry a reader reads first is under way while the reader reads it: the entry holds the
/// ID of a symbol that is not there yet, and the change it held is gone. The reader reads the whole table instead.
#[test]
fn entry_replaced_while_read() {
    const LOG: u64 = SymbolStore::CHANGE_LOG_SIZE;
    let t = Options::new(LOG + 8);
    let mut changes = SymbolChanges::new(t.store.clone());
    for i in 0..LOG {
        t.names.get_index(&name(&format!("S{i}"))).unwrap();
    }
    let mut seen: Vec<SymbolChange> = Vec::new();
    let mut size_then = 0;
    // The fill of a new symbol runs under the lock of the table, after its entry is written and before the count
    let id = t
        .names
        .get_index_with(&name("late"), |_| {
            size_then = t.store.len();
            changes.poll(16, |change| seen.push(change));
        })
        .unwrap();
    assert_eq!(id, SymbolId(LOG));
    assert_eq!(size_then, LOG);
    assert_eq!(seen.len(), 16);
    assert!(seen.iter().all(|change| change.id.0 < size_then), "only symbols that are there: {seen:?}");
    assert_eq!(seen[0].id, SymbolId(0), "the change the entry had comes through the table");
    assert_eq!(changes.rescans(), 1);

    let mut given = vec![false; LOG as usize + 1];
    for change in &seen {
        given[change.id.0 as usize] = true;
    }
    for (id, _) in poll(&mut changes, 2 * LOG as usize) {
        assert!(!given[id as usize], "{id} twice");
        given[id as usize] = true;
    }
    assert!(given.iter().all(|&given| given), "every symbol once, the late one too");
}

/// Threads add and fill symbols while a reader polls: it gets each symbol, with more filled each time, and last with
/// what the table has
#[test]
fn threads() {
    const WRITERS: usize = 4;
    const NAMES: usize = if cfg!(miri) { 40 } else { 3000 };
    let t = Options::new((WRITERS * NAMES + 8) as u64);
    let writing = AtomicBool::new(true);
    let go = Barrier::new(WRITERS);
    let (given, rescans) = std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let mut changes = SymbolChanges::new(t.store.clone());
            let mut given: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
            let mut read = |changes: &mut SymbolChanges| {
                changes.poll(7, |change| given.entry(change.id.0).or_default().push(change.filled))
            };
            while writing.load(Ordering::Acquire) {
                read(&mut changes);
            }
            while read(&mut changes) != 0 {}
            (given, changes.rescans())
        });
        let writers: Vec<_> = (0..WRITERS)
            .map(|w| {
                let (t, go) = (&t, &go);
                scope.spawn(move || {
                    go.wait();
                    for i in 0..NAMES {
                        let text = format!("W{w}-{i}");
                        t.names.get_index(&name(&text)).unwrap();
                        if i % 2 == 0 {
                            t.stocks.get_index(&stock(&text, 840)).unwrap();
                        }
                        if i % 3 == 0 {
                            t.options.get_index(&option(&text, i as i64)).unwrap();
                        }
                    }
                })
            })
            .collect();
        for writer in writers {
            writer.join().unwrap();
        }
        writing.store(false, Ordering::Release);
        reader.join().unwrap()
    });
    assert_eq!(t.store.len(), (WRITERS * NAMES) as u64);
    assert_eq!(given.len() as u64, t.store.len());
    for (&id, filled) in &given {
        assert!(filled.is_sorted_by(|a, b| a < b), "{id}: {filled:?}");
        assert_eq!(filled.last().copied(), t.store.filled(SymbolId(id)), "{id}");
    }
    println!("changes {}, rescans {rescans}", t.store.changes());
}
