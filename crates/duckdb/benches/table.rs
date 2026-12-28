//! A table into DuckDB and back: the cases add and query of `samples/table_benchmark.cpp` of nodenative, on the table
//! of `crates/core/benches/table.rs` (200000 rows of 8 columns, ROWS), which has the other cases:
//!   add      Database::add(): the table into DuckDB
//!   query    Database::query("SELECT * FROM t"): from DuckDB into a table
//! The times are per row. The cases run in turns, ROUNDS times: the raw rounds are printed first, then the median, min
//! and max of each case, as table.rs prints them.
//!
//!     ROUNDS=5 ROWS=200000 CASE=query cargo bench -p nodenative-duckdb --bench table
//!
//! `bench/table.sh` runs it with table.rs and the C++ program, in turns. The machine must be idle: check uptime before
//! and after.

use std::hint::black_box;
use std::path::Path;
use std::time::Instant;

use nodenative_core::table::Table;
use nodenative_duckdb::Database;

#[path = "../../core/benches/common/table_csv.rs"]
mod table_csv;

use table_csv::{csv_of, load};

const NAMES: [&str; 2] = ["add", "query"];

fn main() {
    let env = |name: &str, default: usize| std::env::var(name).map_or(default, |v| v.parse().unwrap());
    let (rounds, rows) = (env("ROUNDS", 5), env("ROWS", 200_000));
    let filter = std::env::var("CASE").unwrap_or_default();
    let cases: Vec<usize> = (0..NAMES.len()).filter(|&c| NAMES[c].contains(filter.as_str())).collect();
    let csv = csv_of(rows);
    let mut database = Database::new().unwrap();
    {
        let table = load(&csv);
        database.add(&table).unwrap();
        let mut back = database.query("SELECT * FROM t", Path::new(""), &[]).unwrap();
        back.set_name("t");
        assert!(back == table, "the table back from DuckDB is another");
    }
    let mut results: Vec<Vec<f64>> = vec![Vec::new(); cases.len()];
    let mut sink = 0_usize;
    for round in 0..rounds {
        print!("round {}:", round + 1);
        for (c, &case) in cases.iter().enumerate() {
            // Each case its own table in DuckDB, as in C++
            let table = load(&csv);
            if case == 1 {
                database.add(&table).unwrap();
            }
            let start = Instant::now();
            match case {
                0 => database.add(black_box(&table)).unwrap(),
                _ => {
                    let back: Table =
                        database.query(black_box("SELECT * FROM t"), Path::new(""), &[]).unwrap();
                    sink = sink.wrapping_add(back.len());
                }
            }
            let per_row = start.elapsed().as_nanos() as f64 / rows as f64;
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
