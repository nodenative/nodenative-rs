use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use nodenative_channel::{LastValueCache, LvcError, Value};

/// Fewer writes under Miri, which is slow
const WRITES: u64 = if cfg!(miri) { 300 } else { 200_000 };

/// A value whose words all hold its number: a read that mixes two values shows
fn value(number: u64, words: usize) -> Vec<u8> {
    (0..words).flat_map(|_| number.to_ne_bytes()).collect()
}

/// The number of a value, after checking that its words agree
fn number(bytes: &[u8]) -> u64 {
    let (words, _) = bytes.as_chunks::<8>();
    let first = u64::from_ne_bytes(words[0]);
    assert!(words.iter().all(|word| u64::from_ne_bytes(*word) == first), "a torn value: {words:?}");
    first
}

#[test]
fn reads_the_last_value() {
    let (cache, mut writers) = LastValueCache::new(10, 24, 2, 1).unwrap();
    let mut out = [0; 24];
    assert_eq!(cache.read(3, &mut out), Value { version: 0, size: 0 });
    assert_eq!(cache.version(3), 0);
    for n in 1..=5 {
        writers[0].write(3, &value(n, 3));
        assert_eq!(cache.version(3), n);
    }
    assert_eq!(cache.read(3, &mut out), Value { version: 5, size: 24 });
    assert_eq!(number(&out), 5);
    // The other cells are untouched
    assert_eq!(cache.read(2, &mut out).version, 0);
    assert_eq!(cache.read(4, &mut out).version, 0);
    assert_eq!((cache.cells(), cache.value_size(), cache.copies()), (10, 24, 2));
}

#[test]
fn sizes_that_are_not_words() {
    for copies in 1..=4 {
        let (cache, mut writers) = LastValueCache::new(2, 13, copies, 1).unwrap();
        let bytes: Vec<u8> = (1..=13).collect();
        writers[0].write(1, &bytes);
        let mut out = [0; 13];
        assert_eq!(cache.read(1, &mut out), Value { version: 1, size: 13 });
        assert_eq!(out.as_slice(), bytes);
        // A shorter value, then a shorter buffer: the size is the one written
        writers[0].write(1, &bytes[..5]);
        let mut short = [0; 3];
        assert_eq!(cache.read(1, &mut short), Value { version: 2, size: 5 });
        assert_eq!(short, [1, 2, 3]);
        // A buffer that ends inside the second word, and one longer than the value: the bytes after it stay
        writers[0].write(1, &bytes);
        let mut ten = [0xff; 10];
        assert_eq!(cache.read(1, &mut ten), Value { version: 3, size: 13 });
        assert_eq!(ten.as_slice(), &bytes[..10]);
        writers[0].write(1, &bytes[..5]);
        let mut long = [0xff; 16];
        assert_eq!(cache.read(1, &mut long), Value { version: 4, size: 5 });
        assert_eq!(long[..5], bytes[..5]);
        assert_eq!(long[5..], [0xff; 11]);
    }
}

#[test]
fn errors() {
    let new = |cells, size, copies, writers| {
        LastValueCache::new(cells, size, copies, writers).map(|_| ()).unwrap_err()
    };
    assert_eq!(new(1, 8, 0, 1), LvcError::Copies(0));
    assert_eq!(new(1, 8, 5, 1), LvcError::Copies(5));
    assert_eq!(new(0, 8, 2, 1), LvcError::Cells(0));
    assert_eq!(new(1, 0, 2, 1), LvcError::ValueSize(0));
    assert_eq!(new(1, (1 << 30) + 1, 2, 1), LvcError::ValueSize((1 << 30) + 1));
    assert_eq!(new(1, 8, 2, 0), LvcError::NoWriter);
    assert!(matches!(new(1 << 32, 1 << 30, 4, 1), LvcError::TooLarge { .. }));
    assert_eq!(new(1, 8, 5, 1).to_string(), "5 copies of a value: from 1 to 4");
}

#[test]
#[should_panic(expected = "cell 10 of 10")]
fn a_cell_that_is_not_there() {
    let (cache, _) = LastValueCache::new(10, 8, 2, 1).unwrap();
    cache.read(10, &mut [0; 8]);
}

#[test]
#[should_panic(expected = "a value of 9 bytes, at most 8")]
fn a_value_too_large() {
    let (_, mut writers) = LastValueCache::new(10, 8, 2, 1).unwrap();
    writers[0].write(0, &[0; 9]);
}

/// Readers on other threads see whole values, and versions that never go back
fn readers_see_whole_values(copies: usize, writers: usize, readers: usize) {
    const WORDS: usize = 5;
    let (cache, handles) = LastValueCache::new(2, WORDS * 8, copies, writers).unwrap();
    let done = AtomicBool::new(false);
    thread::scope(|scope| {
        for reader in 0..readers {
            let (cache, done) = (&cache, &done);
            scope.spawn(move || {
                let mut out = [0; WORDS * 8];
                let mut last = 0;
                let mut reads = 0_u64;
                // At least a few reads, also when the writers are done before this thread starts
                while !done.load(Ordering::Relaxed) || reads < 10 {
                    let value = cache.read(reader % 2, &mut out);
                    assert!(value.version >= last, "version {} after {last}", value.version);
                    last = value.version;
                    if value.version > 0 {
                        assert_eq!(value.size, WORDS * 8);
                        number(&out);
                    }
                    reads += 1;
                }
            });
        }
        let writing: Vec<_> = handles
            .into_iter()
            .enumerate()
            .map(|(w, mut writer)| {
                scope.spawn(move || {
                    for n in 0..WRITES / writers as u64 {
                        let number = n * writers as u64 + w as u64;
                        writer.write(0, &value(number, WORDS));
                        writer.write(1, &value(number, WORDS));
                    }
                })
            })
            .collect();
        for writer in writing {
            writer.join().unwrap();
        }
        done.store(true, Ordering::Relaxed);
    });
    let total = WRITES / writers as u64 * writers as u64;
    assert_eq!((cache.version(0), cache.version(1)), (total, total));
    if writers == 1 {
        let mut out = [0; WORDS * 8];
        cache.read(0, &mut out);
        assert_eq!(number(&out), WRITES - 1);
    }
}

#[test]
fn threads_1_copy() {
    readers_see_whole_values(1, 1, 2);
}

#[test]
fn threads_2_copies() {
    readers_see_whole_values(2, 1, 3);
}

#[test]
fn threads_4_copies() {
    readers_see_whole_values(4, 1, 2);
}

#[test]
fn threads_3_writers() {
    readers_see_whole_values(2, 3, 2);
}
