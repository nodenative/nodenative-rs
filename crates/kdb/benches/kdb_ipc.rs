//! The IPC of kdb+ without a socket, in nanoseconds per row: what a publisher writes for a batch of trades,
//! `.u.upd[`trade; columns]` as tick.q takes it (write), and what a subscriber reads of one: the message checked
//! (check), then every value of its columns (read, the check included). For batches of 1, 16, 256 and 4096 rows;
//! then q's compression of the batch of 4096 rows and its expansion; then the check of a column of 4096 strings.
//!
//! `bench/cpp/kdb_ipc.cpp` has the same cases and the same harness for the C++ nodenative (as its
//! `samples/kdb_ipc_benchmark.cpp`); `bench/compare.sh` runs both.

use std::hint::black_box;
use std::time::Instant;

use nodenative_kdb::ipc::{Attribute, MessageType, Type, Writer, compress, read_message, uncompress};

struct Trade {
    /// Nanoseconds since 2000-01-01
    time: i64,
    sym: &'static str,
    price: f64,
    size: i64,
}

const SYMS: [&str; 8] = ["AAPL", "MSFT", "IBM", "GOOG", "AMZN", "META", "NVDA", "TSLA"];
/// Each sample writes or reads as many batches as make these rows
const ROWS_PER_SAMPLE: usize = 1 << 16;
const SAMPLES: usize = 25;

fn trades(count: usize) -> Vec<Trade> {
    let mut state = 1u64;
    (0..count)
        .map(|i| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            Trade {
                time: 851558400000000000 + i as i64 * 1237,
                sym: SYMS[(state >> 61) as usize],
                price: 100.0 + (state >> 54) as f64 / 64.0,
                size: (state >> 57) as i64 * 100,
            }
        })
        .collect()
}

/// `.u.upd[`trade; (time; sym; price; size)]`
fn write(out: &mut Vec<u8>, rows: &[Trade]) {
    out.clear();
    let mut writer = Writer::new(out);
    writer.begin(MessageType::Async);
    writer.list(3).unwrap();
    writer.chars(".u.upd").unwrap();
    writer.symbol("trade");
    writer.list(4).unwrap();
    let times = writer.vector(Type::Timestamp, rows.len(), Attribute::None).unwrap();
    for (item, row) in times.as_chunks_mut::<8>().0.iter_mut().zip(rows) {
        *item = row.time.to_le_bytes();
    }
    writer.symbols(rows.len(), Attribute::None).unwrap();
    for row in rows {
        writer.symbol_item(row.sym);
    }
    let prices = writer.vector(Type::Float, rows.len(), Attribute::None).unwrap();
    for (item, row) in prices.as_chunks_mut::<8>().0.iter_mut().zip(rows) {
        *item = row.price.to_le_bytes();
    }
    let sizes = writer.vector(Type::Long, rows.len(), Attribute::None).unwrap();
    for (item, row) in sizes.as_chunks_mut::<8>().0.iter_mut().zip(rows) {
        *item = row.size.to_le_bytes();
    }
    writer.end().unwrap();
}

/// A column of `count` strings, as a subscriber gets the notes of orders: `("order-0"; "order-7919"; ...)`
fn strings(out: &mut Vec<u8>, count: usize) {
    out.clear();
    let mut writer = Writer::new(out);
    writer.begin(MessageType::Async);
    writer.list(count).unwrap();
    for i in 0..count {
        writer.chars(format!("order-{}", i * 7919)).unwrap();
    }
    writer.end().unwrap();
}

/// Every value of the columns, summed so that the compiler keeps the reads
fn read(message: &[u8]) -> i64 {
    let update = read_message(message).unwrap();
    let mut columns = update.objects().nth(2).unwrap().objects();
    let mut sum = columns.next().unwrap().items::<i64>().fold(0, i64::wrapping_add);
    for sym in columns.next().unwrap().symbols() {
        sum = sum.wrapping_add(sym.len() as i64);
    }
    for price in columns.next().unwrap().items::<f64>() {
        sum = sum.wrapping_add(price as i64);
    }
    columns.next().unwrap().items::<i64>().fold(sum, i64::wrapping_add)
}

/// Prints the time of one row: the fastest sample, the median and the 99th percentile. `CASE=...` runs only the
/// cases that contain the text.
fn measure(name: &str, mut sample: impl FnMut() -> f64) {
    if std::env::var("CASE").is_ok_and(|case| !name.contains(&case)) {
        return;
    }
    sample(); // warm up
    let mut times: Vec<f64> = (0..SAMPLES).map(|_| sample()).collect();
    times.sort_by(f64::total_cmp);
    println!("{name}\t{:.2}\t{:.2}\t{:.2}", times[0], times[SAMPLES / 2], times[SAMPLES * 99 / 100]);
}

/// The time of `f` for each row of `batches` batches of `rows`
fn per_row(batches: usize, rows: usize, mut f: impl FnMut()) -> f64 {
    let start = Instant::now();
    for _ in 0..batches {
        f();
    }
    start.elapsed().as_nanos() as f64 / (batches * rows) as f64
}

fn main() {
    let rows = trades(4096);
    let mut message = Vec::new();
    for size in [1, 16, 256, 4096] {
        let batch = &rows[..size];
        let batches = ROWS_PER_SAMPLE / size;
        write(&mut message, batch);
        measure(&format!("write {size}"), || {
            per_row(batches, size, || write(&mut message, black_box(batch)))
        });
        measure(&format!("check {size}"), || {
            per_row(batches, size, || {
                black_box(read_message(black_box(&message)).unwrap().count());
            })
        });
        measure(&format!("read {size}"), || {
            per_row(batches, size, || _ = black_box(read(black_box(&message))))
        });
    }

    write(&mut message, &rows);
    let mut compressed = Vec::new();
    assert!(compress(&message, &mut compressed), "the batch doesn't compress to half");
    let mut other = Vec::new();
    let batches = ROWS_PER_SAMPLE / 4096;
    measure("compress 4096", || {
        per_row(batches, 4096, || _ = black_box(compress(black_box(&message), &mut other)))
    });
    measure("uncompress 4096", || {
        per_row(batches, 4096, || uncompress(black_box(&compressed), &mut other, message.len()).unwrap())
    });
    uncompress(&compressed, &mut other, message.len()).unwrap();
    assert!(other == message, "the batch expands to other bytes");

    strings(&mut message, 4096);
    measure("check strings 4096", || {
        per_row(batches, 4096, || {
            black_box(read_message(black_box(&message)).unwrap().count());
        })
    });
}
