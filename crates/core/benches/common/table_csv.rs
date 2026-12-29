//! The table of the table benches: its CSV text, the same bytes as `csvOf()` of `samples/table_benchmark.cpp` of
//! nodenative, and the table loaded from it. In `crates/core/benches/table.rs` and `crates/duckdb/benches/table.rs`.

use std::fmt::Write;

use nodenative_core::table::{ColumnType, Table, parse_csv};

/// The CSV text of `rows` rows, the same bytes as `csvOf()` of the C++ benchmark
pub fn csv_of(rows: usize) -> String {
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

/// The table `t` of a CSV text, `traded` converted to a timestamp
pub fn load(csv: &str) -> Table {
    let mut table = parse_csv("t", csv, b',', "t.csv").unwrap();
    let traded = table.find("traded").unwrap();
    table.convert(traded, ColumnType::Timestamp).unwrap();
    table
}
