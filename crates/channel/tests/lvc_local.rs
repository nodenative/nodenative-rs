use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use crossbeam_utils::CachePadded;
use nodenative_channel::{Disruptor, LvcError, LvcLocal};

/// Fewer quotes under Miri, which is slow
const QUOTES: u64 = if cfg!(miri) { 300 } else { 200_000 };

/// `T::default()` is not all zero bytes, which the memory of the table starts with
#[derive(Clone, Copy, Debug, PartialEq)]
struct Mid(f64);

impl Default for Mid {
    fn default() -> Self {
        Self(-1.0)
    }
}

/// The message of a panic
fn panic_of(f: impl FnOnce()) -> String {
    let payload = catch_unwind(AssertUnwindSafe(f)).expect_err("a panic");
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|text| text.to_string()))
        .unwrap()
}

#[test]
fn a_table_keeps_the_last_value_of_each_cell_and_counts_them() {
    let mut mids = LvcLocal::<Mid>::new(3).unwrap();
    assert_eq!(mids.cells(), 3);
    for cell in 0..3 {
        assert_eq!(mids.version(cell), 0, "never set");
        assert_eq!(*mids.get(cell), Mid(-1.0), "T::default()");
    }
    mids.set(1, Mid(1.5));
    assert_eq!((mids.version(1), *mids.get(1)), (1, Mid(1.5)));
    mids.set(1, Mid(2.5));
    assert_eq!((mids.version(1), *mids.get(1)), (2, Mid(2.5)));
    assert_eq!((mids.version(0), *mids.get(0)), (0, Mid(-1.0)), "cells are apart");
    assert_eq!((mids.version(2), *mids.get(2)), (0, Mid(-1.0)));

    // Its own cache lines: the first entry (the version, then the value) starts a line
    let line = align_of::<CachePadded<u8>>();
    assert_eq!((mids.get(0) as *const Mid as usize - 8) % line, 0);
    // Moved to another thread, it keeps its cells
    let moved = thread::spawn(move || mids).join().unwrap();
    assert_eq!((moved.version(1), *moved.get(1)), (2, Mid(2.5)));
    assert_eq!(format!("{moved:?}"), "LvcLocal { cells: 3, .. }");
}

/// Too large for any table of many cells; never made
#[derive(Clone, Copy)]
struct Huge {
    _bytes: [u8; 1 << 40],
}

impl Default for Huge {
    fn default() -> Self {
        unreachable!("no table of it can be made")
    }
}

#[test]
fn table_errors() {
    assert_eq!(LvcLocal::<f64>::new(0).unwrap_err(), LvcError::Cells(0));
    assert_eq!(LvcLocal::<f64>::new((1 << 32) + 1).unwrap_err(), LvcError::Cells((1 << 32) + 1));
    // More bytes than a usize counts, and more than a program can have
    for cells in [1 << 32, 1 << 23] {
        assert_eq!(
            LvcLocal::<Huge>::new(cells).unwrap_err(),
            LvcError::TooLarge { cells, value_size: 1 << 40 }
        );
    }
    assert_eq!(
        LvcError::TooLarge { cells: 1 << 23, value_size: 1 << 40 }.to_string(),
        "8388608 cells of 1099511627776 bytes are too large"
    );

    let mut mids = LvcLocal::<f64>::new(2).unwrap();
    assert_eq!(panic_of(|| _ = mids.get(2)), "cell 2 of an LvcLocal of 2 cells");
    assert_eq!(panic_of(|| _ = mids.version(3)), "cell 3 of an LvcLocal of 2 cells");
    assert_eq!(
        panic_of(|| mids.set(usize::MAX, 1.0)),
        format!("cell {} of an LvcLocal of 2 cells", usize::MAX)
    );
    assert_eq!((mids.version(1), *mids.get(1)), (0, 0.0), "untouched");
}

/// Fed by a Disruptor from another thread, the cell in the kind of each frame and the value in its bytes. The reader
/// drains the ring into its table, which no other thread touches: it ends with the last value and the count of each
/// cell, and never sees one go back.
#[test]
fn a_table_fed_by_a_disruptor() {
    const CELLS: u64 = 5;
    let (_ring, mut publishers, mut subscribers) =
        Disruptor::builder(64, 8).publisher("feed").subscriber("strategy").build().unwrap();
    let (mut feed, mut strategy) = (publishers.remove(0), subscribers.remove(0));
    let writing = CachePadded::new(AtomicBool::new(true));
    let mut mids = LvcLocal::<f64>::new(CELLS as usize).unwrap();
    let mut backwards = 0;
    thread::scope(|scope| {
        let writing = &writing;
        scope.spawn(move || {
            for i in 1..=QUOTES {
                let mut claim = feed.claim((i % CELLS) as u32, 8).unwrap();
                claim.copy_from_slice(&(i as f64).to_ne_bytes());
                claim.commit();
            }
            writing.store(false, Ordering::Release);
        });
        let mut drain = || {
            strategy.poll(strategy.slots(), |frame| {
                let value = f64::from_ne_bytes(frame.bytes.try_into().unwrap());
                let cell = frame.kind as usize;
                backwards += usize::from(value < *mids.get(cell));
                mids.set(cell, value);
            })
        };
        while writing.load(Ordering::Acquire) {
            drain();
        }
        while drain() != 0 {}
    });
    assert_eq!(backwards, 0);
    for cell in 0..CELLS {
        let mut quotes = (1..=QUOTES).filter(|i| i % CELLS == cell);
        assert_eq!(mids.version(cell as usize), quotes.clone().count() as u64, "cell {cell}");
        assert_eq!(*mids.get(cell as usize), quotes.next_back().unwrap() as f64, "cell {cell}");
    }
}
