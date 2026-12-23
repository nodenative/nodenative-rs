use std::cell::Cell;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use bytemuck::{Pod, Zeroable, bytes_of};
use nodenative_channel::{LastValueCache, LvcCycleCache, LvcCycleTransform, LvcError, Value};

/// Fewer writes under Miri, which is slow
const WRITES: u64 = if cfg!(miri) { 300 } else { 200_000 };

#[derive(Clone, Copy, Debug, PartialEq, Pod, Zeroable)]
#[repr(C)]
struct Price {
    bid: f64,
    ask: f64,
    venue: u64,
}

fn price(bid: f64, venue: u64) -> Price {
    Price { bid, ask: bid + 0.1, venue }
}

/// The message of a panic
fn panic_of(f: impl FnOnce()) -> String {
    let payload = catch_unwind(AssertUnwindSafe(f)).expect_err("a panic");
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap()
}

#[test]
fn read_changed_copies_only_a_version_it_was_not_given() {
    let (cache, mut writers) = LastValueCache::new(2, 16, 2, 1).unwrap();
    let mut out = [7; 16];
    assert_eq!(cache.read_changed(0, &mut out, 0), Value { version: 0, size: 0 }, "never written");
    assert_eq!(out, [7; 16]);
    writers[0].write(0, &41_u64.to_ne_bytes());
    assert_eq!(cache.read_changed(0, &mut out, 0), Value { version: 1, size: 8 });
    assert_eq!(out[..8], 41_u64.to_ne_bytes());
    out[0] = 99;
    assert_eq!(cache.read_changed(0, &mut out, 1), Value { version: 1, size: 0 }, "the version known");
    assert_eq!(out[0], 99, "not copied");
    writers[0].write(0, &42_u64.to_ne_bytes());
    assert_eq!(cache.read_changed(0, &mut out, 1), Value { version: 2, size: 8 });
    assert_eq!(out[..8], 42_u64.to_ne_bytes());
}

#[test]
fn a_cycle_sees_one_value_per_cell() {
    let (cache, mut writers) = LastValueCache::new(3, size_of::<Price>(), 2, 1).unwrap();
    let feed = &mut writers[0];
    let mut prices = LvcCycleCache::new(cache);
    assert_eq!((prices.cells(), prices.value_size()), (3, 24));
    {
        let cycle = prices.begin();
        assert_eq!(cycle.version(0), 0, "never written");
        assert!(!cycle.changed(0));
        assert!(cycle.view(0).value.is_empty());
        assert_eq!(*cycle.get::<Price>(0), Price::zeroed());
        feed.write(0, bytes_of(&price(1.5, 1)));
        assert_eq!(cycle.version(0), 0, "the cycle read the cell already");
    }
    {
        let cycle = prices.begin();
        let first = cycle.get::<Price>(0);
        assert_eq!((cycle.version(0), cycle.changed(0), first.bid), (1, true, 1.5));
        feed.write(0, bytes_of(&price(2.5, 2)));
        assert_eq!(cycle.get::<Price>(0).bid, 1.5, "the value of the cycle");
        assert!(std::ptr::eq(cycle.get::<Price>(0), first));
        assert_eq!(first.bid, 1.5, "a value stays while its cycle is open");
    }
    {
        let cycle = prices.begin();
        assert_eq!((cycle.get::<Price>(0).venue, cycle.version(0), cycle.changed(0)), (2, 2, true));
    }
    let copies = prices.copies();
    assert_eq!(copies, 2);
    {
        let cycle = prices.begin();
        assert_eq!(cycle.get::<Price>(0).venue, 2);
        assert!(!cycle.changed(0), "nothing written since the last cycle");
    }
    assert_eq!(prices.copies(), copies, "an unchanged cell is not copied");
    assert_eq!(prices.unchanged(), 2, "cell 0 in the first cycle (never written) and now");

    // A cell not read for some cycles: changed since the last cycle that read it
    feed.write(0, bytes_of(&price(3.5, 3)));
    for _ in 0..3 {
        let _cycle = prices.begin();
        feed.write(0, bytes_of(&price(4.5, 4)));
    }
    {
        let cycle = prices.begin();
        assert_eq!((cycle.version(0), cycle.changed(0)), (6, true));
    }

    // A shorter value: its size, and its bytes
    feed.write(2, b"abcdefghijk");
    let cycle = prices.begin();
    let view = cycle.view(2);
    assert_eq!((view.value, view.version), (&b"abcdefghijk"[..], 1));
    assert_eq!(view.value.as_ptr() as usize % 8, 0, "aligned to 8");
    assert_eq!(cycle.version(1), 0, "the cells are separate");
}

#[test]
fn cycle_cache_errors() {
    let (cache, _writers) = LastValueCache::new(2, 8, 2, 1).unwrap();
    let mut prices = LvcCycleCache::new(cache);
    let cycle = prices.begin();
    assert_eq!(panic_of(|| _ = cycle.get::<Price>(0)), "a value of 24 bytes, cells of 8");
    assert_eq!(panic_of(|| _ = cycle.view(2)), "cell 2 of a cycle cache of 2 cells");
    assert_eq!(*cycle.get::<u64>(1), 0);
    drop(cycle);
    assert_eq!(*prices.begin().get::<u64>(0), 0, "the next cycle");
}

/// A writer writes every word of 2 cells all the time. In a cycle, each read of a cell gives the same value and
/// version; values are never torn, versions never go back, and the value is the one of its version.
fn cycles_while_a_thread_writes(copies: usize) {
    const WORDS: usize = 9;
    const CELLS: u64 = 2;
    let (cache, mut writers) = LastValueCache::new(CELLS as usize, WORDS * 8, copies, 1).unwrap();
    let mut prices = LvcCycleCache::new(cache);
    let writing = AtomicBool::new(true);
    thread::scope(|scope| {
        let mut feed = writers.remove(0);
        let writing = &writing;
        scope.spawn(move || {
            for i in 1..=WRITES {
                feed.write((i % CELLS) as usize, bytes_of(&[i; WORDS]));
            }
            writing.store(false, Ordering::Release);
        });
        let mut last = [0; CELLS as usize];
        loop {
            let done = !writing.load(Ordering::Acquire);
            let cycle = prices.begin();
            for (cell, last) in last.iter_mut().enumerate() {
                let version = cycle.version(cell);
                if version == 0 {
                    continue;
                }
                let words = cycle.get::<[u64; WORDS]>(cell);
                assert!(words.iter().all(|&word| word == words[0]), "torn: {words:?}");
                // Write i is version i / CELLS (rounded up) of cell i % CELLS
                assert_eq!(words[0], CELLS * version - (CELLS - cell as u64) % CELLS);
                assert!(version >= *last, "back from {last} to {version}");
                *last = version;
                for _ in 0..3 {
                    assert_eq!((cycle.version(cell), cycle.get::<[u64; WORDS]>(cell)), (version, words));
                }
            }
            if done {
                assert_eq!(last, [WRITES / CELLS; CELLS as usize], "the last versions, after the writer");
                break;
            }
        }
    });
}

#[test]
fn cycles_while_a_thread_writes_1_copy() {
    cycles_while_a_thread_writes(1);
}

#[test]
fn cycles_while_a_thread_writes_2_copies() {
    cycles_while_a_thread_writes(2);
}

#[test]
fn cycles_while_a_thread_writes_4_copies() {
    cycles_while_a_thread_writes(4);
}

#[derive(Clone, Copy, Pod, Zeroable)]
#[repr(C)]
struct Quote {
    bid: f64,
    ask: f64,
    time: u64,
    status: u64,
}

fn quote(bid: f64, ask: f64) -> Quote {
    Quote { bid, ask, time: 7, status: 0 }
}

#[test]
fn a_transform_runs_once_per_new_value() {
    let (cache, mut writers) = LastValueCache::new(3, size_of::<Quote>(), 2, 1).unwrap();
    let feed = &mut writers[0];
    let calls = Cell::new(0);
    let mut mids = LvcCycleTransform::new(cache, |_, q: &Quote| {
        calls.set(calls.get() + 1);
        (q.bid + q.ask) / 2.0
    })
    .unwrap();
    assert_eq!(mids.cells(), 3);
    {
        let cycle = mids.begin();
        assert_eq!((*cycle.get(0), cycle.version(0), cycle.changed(0)), (0.0, 0, false), "never written");
        feed.write(0, bytes_of(&quote(1.0, 2.0)));
        assert_eq!(*cycle.get(0), 0.0, "the cycle read the cell already");
    }
    assert_eq!(calls.get(), 0);
    {
        let cycle = mids.begin();
        let first = cycle.get(0);
        assert_eq!((*first, cycle.version(0), cycle.changed(0)), (1.5, 1, true));
        feed.write(0, bytes_of(&quote(3.0, 4.0)));
        assert!(std::ptr::eq(cycle.get(0), first));
    }
    assert_eq!(calls.get(), 1, "once, for 3 reads");
    {
        let cycle = mids.begin();
        assert_eq!((*cycle.get(0), cycle.changed(0)), (3.5, true));
    }
    for _ in 0..3 {
        let cycle = mids.begin();
        assert_eq!((*cycle.get(0), cycle.changed(0)), (3.5, false));
    }
    assert_eq!(calls.get(), 2, "not called for an unchanged cell");
    assert_eq!((mids.copies(), mids.unchanged()), (2, 4));

    // A shorter value reaches the function with zeros after its size
    feed.write(2, bytes_of(&quote(9.0, 9.0))); // the input holds a whole quote before
    feed.write(1, &5.0_f64.to_ne_bytes());
    let cycle = mids.begin();
    assert_eq!(*cycle.get(2), 9.0);
    assert_eq!(*cycle.get(1), 2.5, "ask 0");
}

#[test]
fn a_transform_that_panics_is_called_again() {
    let (cache, mut writers) = LastValueCache::new(2, size_of::<Quote>(), 2, 1).unwrap();
    let feed = &mut writers[0];
    let fail = Cell::new(false);
    let mut scaled = LvcCycleTransform::new(cache, |cell, q: &Quote| {
        assert!(!fail.get(), "a bad quote");
        q.bid * (cell + 1) as f64
    })
    .unwrap();
    feed.write(0, bytes_of(&quote(2.0, 0.0)));
    feed.write(1, bytes_of(&quote(2.0, 0.0)));
    {
        let cycle = scaled.begin();
        assert_eq!((*cycle.get(0), *cycle.get(1)), (2.0, 4.0));
    }
    feed.write(1, bytes_of(&quote(3.0, 0.0)));
    let cycle = scaled.begin();
    fail.set(true);
    assert_eq!(panic_of(|| _ = cycle.get(1)), "a bad quote");
    fail.set(false);
    assert_eq!(*cycle.get(1), 6.0, "called again");
    assert_eq!((cycle.version(1), cycle.changed(1)), (2, true));
    drop(cycle);
    assert_eq!(scaled.copies(), 3);
}

#[test]
fn transform_errors() {
    let (small, _writers) = LastValueCache::new(2, 8, 2, 1).unwrap();
    let error = LvcCycleTransform::new(small.clone(), |_, q: &Quote| q.bid).unwrap_err();
    assert_eq!(error, LvcError::LargerThanCells { size: 32, value_size: 8 });
    assert_eq!(error.to_string(), "a value of 32 bytes, cells of 8");
    let mut words = LvcCycleTransform::new(small, |_, word: &u64| *word).unwrap();
    let cycle = words.begin();
    assert_eq!(panic_of(|| _ = cycle.get(2)), "cell 2 of a cycle cache of 2 cells");

    // A function that reads its own cycle: through a reference of 'static, which safe code can make by leaking
    let (cache, mut writers) = LastValueCache::new(2, 8, 2, 1).unwrap();
    writers[0].write(0, &1_u64.to_ne_bytes());
    writers[0].write(1, &2_u64.to_ne_bytes());
    type Reader = Rc<Cell<Option<&'static dyn Fn(usize) -> u64>>>;
    type Transform = Box<dyn FnMut(usize, &u64) -> u64>;
    let reader: Reader = Rc::default();
    let inner = reader.clone();
    let transform: Transform =
        Box::new(move |cell, value| if cell == 0 { inner.get().map_or(0, |read| read(1)) } else { *value });
    let doubled = Box::into_raw(Box::new(LvcCycleTransform::new(cache, transform).unwrap()));
    // SAFETY: freed at the end, after the cycle that borrows it
    let cycle = Box::into_raw(Box::new(unsafe { &mut *doubled }.begin()));
    // SAFETY: as above, after the function that reads it
    let shared: &'static _ = unsafe { &*cycle };
    let read: *mut (dyn Fn(usize) -> u64 + 'static) = Box::into_raw(Box::new(move |cell| *shared.get(cell)));
    // SAFETY: as above, after the transform's last call
    reader.set(Some(unsafe { &*read }));
    assert_eq!(panic_of(|| _ = shared.get(0)), "the function of an LvcCycleTransform reads its own cycle");
    assert_eq!(*shared.get(1), 2, "the function runs again after the panic");
    reader.set(None);
    // SAFETY: allocated above, freed once, each after what uses it
    unsafe {
        drop(Box::from_raw(read));
        drop(Box::from_raw(cycle));
        drop(Box::from_raw(doubled));
    }
}

/// The function sees whole values only, once per version, and a cycle sees one result per cell
fn transforms_while_a_thread_writes(copies: usize) {
    const WORDS: usize = 9;
    const CELLS: u64 = 2;
    let (cache, mut writers) = LastValueCache::new(CELLS as usize, WORDS * 8, copies, 1).unwrap();
    let mut firsts = LvcCycleTransform::new(cache, |_, words: &[u64; WORDS]| {
        assert!(words.iter().all(|&word| word == words[0]), "torn: {words:?}");
        words[0]
    })
    .unwrap();
    let writing = AtomicBool::new(true);
    thread::scope(|scope| {
        let mut feed = writers.remove(0);
        let writing = &writing;
        scope.spawn(move || {
            for i in 1..=WRITES {
                feed.write((i % CELLS) as usize, bytes_of(&[i; WORDS]));
            }
            writing.store(false, Ordering::Release);
        });
        let mut last = [0; CELLS as usize];
        loop {
            let done = !writing.load(Ordering::Acquire);
            let cycle = firsts.begin();
            for (cell, last) in last.iter_mut().enumerate() {
                let version = cycle.version(cell);
                if version == 0 {
                    continue;
                }
                let value = *cycle.get(cell);
                assert_eq!(value, CELLS * version - (CELLS - cell as u64) % CELLS);
                assert!(version >= *last, "back from {last} to {version}");
                *last = version;
                for _ in 0..3 {
                    assert_eq!((*cycle.get(cell), cycle.version(cell)), (value, version));
                }
            }
            if done {
                assert_eq!(last, [WRITES / CELLS; CELLS as usize]);
                break;
            }
        }
    });
}

#[test]
fn transforms_while_a_thread_writes_1_copy() {
    transforms_while_a_thread_writes(1);
}

#[test]
fn transforms_while_a_thread_writes_2_copies() {
    transforms_while_a_thread_writes(2);
}

#[test]
fn transforms_while_a_thread_writes_4_copies() {
    transforms_while_a_thread_writes(4);
}
