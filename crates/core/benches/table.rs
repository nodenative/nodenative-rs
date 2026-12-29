//! Tables of reference data: what loading a table and reading it cost, and the memory it holds. The mirror of
//! `samples/table_benchmark.cpp` of nodenative: the same table, the same cases, the same output. A table of ROWS rows
//! (200000) and 8 columns: symbol (a text of 9 bytes), venue (4 bytes), note (41 bytes), price (float), qty (int),
//! limit (int, null in one row of 10), active (bool) and traded (timestamp):
//!   csv      parse_csv() of its CSV text, then convert() of traded to a timestamp
//!   scan     every cell with `cell()`, by row: its length, its value, or 1 for a null
//!   columns  the same sums by column, with `cells::<T>()` and the bits of `validity()`: no call per cell
//!   rows     rows::<T>(): each row into a record
//!   schema   the records of rows::<T>() back into a table, by the columns of their type (`RecordSchema`), one per call
//!   batch    the same, 1000 records per call
//!   paths    records with a symbol and an array into a table, 1000 per call, by their columns (an ID and the name of
//!            the symbol) and three paths: through the symbol (venue.lot), to an element (legs[1].qty), and to all
//!            (legs[].qty, a JSON array). Rust only: C++ has no such case.
//! C++ has more cases, which Rust doesn't have yet: add and query (DuckDB). The times are per row. The cases run in
//! turns, ROUNDS times: the raw rounds are printed first, then the median, min and max of each case. The bytes that the
//! table holds are counted once (the allocator's size of each block, as C++ counts them), and printed per row.
//!
//!     ROUNDS=5 ROWS=200000 CASE=rows cargo bench -p nodenative-core --bench table
//!
//! `bench/table.sh` runs it and the C++ program in turns. The machine must be idle: check uptime before and after.

// The macros name the crate `nodenative`
extern crate nodenative_core as nodenative;

use std::alloc::{GlobalAlloc, Layout, System};
use std::fmt::Write;
use std::hint::black_box;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Instant;

use std::sync::Arc;

use nodenative::table::{Cell, ColumnType, RecordSchema, SchemaRow, Table, parse_csv};
use nodenative::{Flex, MainSymbol, Record, SymbolIdOf, SymbolStore, SymbolTable};

/// The bytes allocated and not freed yet, as the allocator counts them
static LIVE_BYTES: AtomicI64 = AtomicI64::new(0);

/// The system's allocator, which counts [`LIVE_BYTES`]
struct Counting;

#[cfg(target_os = "macos")]
unsafe extern "C" {
    fn malloc_size(block: *const u8) -> usize;
}

#[cfg(target_os = "linux")]
unsafe extern "C" {
    fn malloc_usable_size(block: *mut u8) -> usize;
}

/// The size of a block as the allocator counts it, as C++ `allocatedSize()`. Windows: the size asked, since Rust's
/// allocator there is not `malloc`.
fn block_size(block: *mut u8, layout: Layout) -> i64 {
    #[cfg(target_os = "macos")]
    // SAFETY: `block` was allocated by the system's `malloc` (System, on macOS), and is not freed yet
    let size = unsafe { malloc_size(block) };
    #[cfg(target_os = "linux")]
    // SAFETY: the same, with glibc or musl
    let size = unsafe { malloc_usable_size(block) };
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    let size = {
        let _ = block;
        layout.size()
    };
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    let _ = layout;
    size as i64
}

// SAFETY: every call goes to `System`; the counter only adds what it gets
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's contract, passed on
        let block = unsafe { System.alloc(layout) };
        if !block.is_null() {
            LIVE_BYTES.fetch_add(block_size(block, layout), Ordering::Relaxed);
        }
        block
    }

    unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
        LIVE_BYTES.fetch_sub(block_size(block, layout), Ordering::Relaxed);
        // SAFETY: the caller's contract, passed on
        unsafe { System.dealloc(block, layout) };
    }

    unsafe fn realloc(&self, block: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let before = block_size(block, layout);
        // SAFETY: the caller's contract, passed on
        let moved = unsafe { System.realloc(block, layout, size) };
        if !moved.is_null() {
            // SAFETY: realloc's contract: `size` with the alignment of `layout` is a layout
            let after = block_size(moved, unsafe { Layout::from_size_align_unchecked(size, layout.align()) });
            LIVE_BYTES.fetch_add(after - before, Ordering::Relaxed);
        }
        moved
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// A row, as `BenchRow` of the C++ benchmark: `active` is a `u8`, since a record has no `bool`
#[nodenative::message("bench.Row", version = 1)]
struct BenchRow {
    #[text]
    symbol: [u8; 16],
    #[text]
    venue: [u8; 8],
    #[text]
    note: [u8; 48],
    price: f64,
    qty: i64,
    limit: i64,
    active: u8,
    _pad0: [u8; 7],
    #[timestamp]
    traded: i64,
}

/// A venue, which the records of the case `paths` name
#[nodenative::symbol("bench.Venue", version = 1)]
struct BenchVenue {
    #[parent]
    h: MainSymbol,
    lot: i64,
}

#[nodenative::element]
struct BenchLeg {
    qty: i64,
}

/// A record of the case `paths`: its paths go through a symbol and an array
#[nodenative::message("bench.Basket", version = 1, arrays(legs: BenchLeg))]
struct BenchBasket {
    id: u64,
    venue: SymbolIdOf<BenchVenue>,
}

/// `rows` baskets of two legs, which name 4 venues in turn, and the table of the venues
fn baskets(rows: usize) -> (Vec<Box<Flex<BenchBasket>>>, Arc<SymbolStore>) {
    let venues = Arc::new(SymbolStore::new(BenchVenue::INFO, 4, &[]).unwrap());
    let table = SymbolTable::<BenchVenue>::new(venues.clone()).unwrap();
    let ids: Vec<_> = (0..4)
        .map(|v| table.get_index(&BenchVenue { h: MainSymbol::new(&format!("V{v}")).unwrap(), lot: 100 * v }))
        .collect::<Result<_, _>>()
        .unwrap();
    let baskets = (0..rows)
        .map(|row| {
            let mut basket = BenchBasket::boxed(2);
            (basket.id, basket.venue) = (row as u64, SymbolIdOf::new(ids[row & 3]));
            let mut legs = basket.array_mut(BenchBasket::LEGS);
            legs.push(BenchLeg { qty: row as i64 }).unwrap();
            legs.push(BenchLeg { qty: 2 * row as i64 }).unwrap();
            basket
        })
        .collect();
    (baskets, venues)
}

/// The CSV text of `rows` rows, the same bytes as `csvOf()` of the C++ benchmark
fn csv_of(rows: usize) -> String {
    const VENUES: [&str; 4] = ["XNAS", "XNYS", "ARCX", "BATS"];
    let mut text = String::from("symbol,venue,note,price,qty,limit,active,traded\n");
    for i in 0..rows {
        let limit = if i % 10 == 3 { String::new() } else { (1000 + i % 977).to_string() };
        let active = if i % 3 == 0 { "true" } else { "false" };
        writeln!(
            text,
            "SYM{i:06},{},a note of forty bytes about symbol {i:06},{}.{:02},{},{limit},{active},\
             2026-12-27T{:02}:{:02}:{:02}.123456789Z",
            VENUES[i % 4],
            10 + i % 500,
            i % 100,
            100 * (1 + i % 50),
            8 + i % 9,
            i % 60,
            (i / 60) % 60,
        )
        .unwrap();
    }
    text
}

fn load(csv: &str) -> Table {
    let mut table = parse_csv("t", csv, b',', "t.csv").unwrap();
    let traded = table.find("traded").unwrap();
    table.convert(traded, ColumnType::Timestamp).unwrap();
    table
}

/// Every cell, by row: the sum of what they give, as `scan()` of the C++ benchmark
fn scan(table: &Table) -> u64 {
    let mut kept = 0_u64;
    let columns = table.columns().len();
    for row in 0..table.len() {
        for column in 0..columns {
            kept = kept.wrapping_add(match table.cell(row, column) {
                Cell::Null => 1,
                Cell::Text(text) => text.len() as u64,
                Cell::Float(value) => value as u64,
                Cell::Bool(value) => u64::from(value),
                Cell::Int(value) | Cell::Timestamp(value) | Cell::Duration(value) => value as u64,
                Cell::UInt(value) => value,
            });
        }
    }
    kept
}

/// The sum of `of` for the rows with a value, and 1 for each null, as the lambda `sum` of `scanColumns()`
#[inline(always)]
fn sum(valid: &[u64], rows: usize, of: impl Fn(usize) -> u64) -> u64 {
    let mut kept = 0_u64;
    for row in 0..rows {
        let has = valid.is_empty() || valid[row / 64] >> (row % 64) & 1 != 0;
        kept = kept.wrapping_add(if has { of(row) } else { 1 });
    }
    kept
}

/// The same sums as [`scan`], by column, as `scanColumns()` of the C++ benchmark
fn scan_columns(table: &Table) -> u64 {
    let mut kept = 0_u64;
    for (column, about) in table.columns().iter().enumerate() {
        let valid = table.validity(column); // empty: no null
        kept = kept.wrapping_add(match about.column_type() {
            ColumnType::String => {
                let cells = table.cells::<str>(column).unwrap();
                sum(valid, cells.len(), |row| cells.get(row).len() as u64)
            }
            ColumnType::Float => {
                let cells = table.cells::<f64>(column).unwrap();
                sum(valid, cells.len(), |row| cells[row] as u64)
            }
            ColumnType::Bool => {
                let cells = table.cells::<bool>(column).unwrap();
                sum(valid, cells.len(), |row| u64::from(cells[row]))
            }
            ColumnType::UInt => {
                let cells = table.cells::<u64>(column).unwrap();
                sum(valid, cells.len(), |row| cells[row])
            }
            _ => {
                let cells = table.cells::<i64>(column).unwrap();
                sum(valid, cells.len(), |row| cells[row] as u64)
            }
        });
    }
    kept
}

const NAMES: [&str; 7] = ["csv", "scan", "columns", "rows", "schema", "batch", "paths"];

fn main() {
    let env = |name: &str, default: usize| std::env::var(name).map_or(default, |v| v.parse().unwrap());
    let (rounds, rows) = (env("ROUNDS", 5), env("ROWS", 200_000));
    let filter = std::env::var("CASE").unwrap_or_default();
    let cases: Vec<usize> = (0..NAMES.len()).filter(|&c| NAMES[c].contains(filter.as_str())).collect();
    let csv = csv_of(rows);
    {
        let before = LIVE_BYTES.load(Ordering::Relaxed);
        let table = load(&csv);
        let bytes = LIVE_BYTES.load(Ordering::Relaxed) - before;
        println!(
            "table of {} rows, {} columns: {bytes} bytes, {:.1} per row",
            table.len(),
            table.columns().len(),
            bytes as f64 / rows as f64
        );
        let records = table.rows::<BenchRow>().unwrap();
        assert_eq!(records.len(), rows);
        assert_eq!(scan(&table), black_box(scan_columns(&table)));
    }
    // No symbol tables: BenchRow has no SymbolIdOf
    let schema = RecordSchema::new(
        BenchRow::INFO,
        &[],
        &Vec::<std::sync::Arc<SymbolStore>>::new(),
        "type BenchRow",
        None,
    )
    .unwrap();
    let (baskets, venues) = baskets(if cases.contains(&6) { rows } else { 0 });
    let paths = RecordSchema::new(
        <Flex<BenchBasket>>::INFO,
        &[("venue.lot", "lot"), ("legs[1].qty", "second"), ("legs[].qty", "qtys")],
        &vec![venues],
        "message bench.Basket",
        None,
    )
    .unwrap();
    let basket_rows: Vec<SchemaRow<'_>> =
        baskets.iter().map(|basket| SchemaRow { symbol: None, record: basket.raw().bytes() }).collect();
    let mut results: Vec<Vec<f64>> = vec![Vec::new(); cases.len()];
    let mut sink = 0_u64;
    for round in 0..rounds {
        print!("round {}:", round + 1);
        for (c, &case) in cases.iter().enumerate() {
            let mut table = if case == 0 || case == 6 { Table::default() } else { load(&csv) };
            let records = if case == 4 || case == 5 { table.rows::<BenchRow>().unwrap() } else { Vec::new() };
            let batch: Vec<SchemaRow<'_>> = records
                .iter()
                .map(|record| SchemaRow { symbol: None, record: bytemuck::bytes_of(record) })
                .collect();
            let start = Instant::now();
            match case {
                0 => table = load(black_box(&csv)),
                1 => sink = sink.wrapping_add(scan(black_box(&table))),
                2 => sink = sink.wrapping_add(scan_columns(black_box(&table))),
                3 => sink = sink.wrapping_add(table.rows::<BenchRow>().unwrap().len() as u64),
                4 => {
                    let mut written = schema.table("t");
                    for row in black_box(&batch) {
                        schema.append(&mut written, std::slice::from_ref(row));
                    }
                    sink = sink.wrapping_add(written.len() as u64);
                }
                5 => {
                    let mut written = schema.table("t");
                    for rows in black_box(&batch).chunks(1000) {
                        schema.append(&mut written, rows);
                    }
                    sink = sink.wrapping_add(written.len() as u64);
                }
                _ => {
                    let mut written = paths.table("t");
                    for rows in black_box(&basket_rows).chunks(1000) {
                        paths.append(&mut written, rows);
                    }
                    sink = sink.wrapping_add(written.len() as u64);
                }
            }
            let per_row = start.elapsed().as_nanos() as f64 / rows as f64;
            black_box(&table);
            results[c].push(per_row);
            print!(" {} {per_row:.1}", NAMES[case]);
        }
        println!();
    }
    println!("{:<8} {:>10} {:>10} {:>10}   (ns per row)", "case", "median", "min", "max");
    for (c, &case) in cases.iter().enumerate() {
        let sorted = &mut results[c];
        sorted.sort_by(f64::total_cmp);
        println!(
            "{:<8} {:>10.1} {:>10.1} {:>10.1}",
            NAMES[case],
            sorted[sorted.len() / 2],
            sorted[0],
            sorted[sorted.len() - 1]
        );
    }
    black_box(sink);
}
