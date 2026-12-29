//! DuckDB as the database of an engine: its tables, `Engine::query()`, and the `sql` and `parquet` tables, as the C++
//! tests of DuckDb_test.cpp

use std::path::{Path, PathBuf};

use nodenative_config::parse_yaml;
use nodenative_core::MainSymbol;
use nodenative_core::table::{Table, parse_csv};
use nodenative_engine::{Engine, EngineError, Registry};

/// `name:type` of each column
fn types_of(table: &Table) -> String {
    let types = table.columns().iter().map(|column| format!("{}:{}", column.name(), column.column_type()));
    types.collect::<Vec<_>>().join(" ")
}

/// The texts of a row, `null` for a null cell
fn row_of(table: &Table, row: usize) -> String {
    let cells = (0..table.columns().len()).map(|column| {
        if table.is_null(row, column) { "null".to_owned() } else { table.to_text(row, column) }
    });
    cells.collect::<Vec<_>>().join("|")
}

/// An engine whose database is DuckDB
fn with_duckdb() -> Engine {
    let mut registry = Registry::new();
    nodenative_duckdb::add_to(&mut registry).unwrap();
    Engine::new(registry)
}

fn query(engine: &Engine, sql: &str) -> Result<Table, EngineError> {
    engine.query(sql, Path::new(""), &[])
}

/// A folder of its own, removed at the end
struct Folder(PathBuf);

impl Folder {
    fn new(name: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("nodenative-duckdb-engine-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn query_over_tables() {
    let mut engine = with_duckdb();
    engine
        .add_table(
            parse_csv("venues", "name,country\nXLON,GB\nXNYS,US\nXPAR,FR\n", b',', "venues.csv").unwrap(),
        )
        .unwrap();
    let config = "tables: [{ name: fees, rows: [{ venue: XLON, fee: 1.5 }, { venue: XNYS, fee: 2 }] }]";
    engine.configure(&parse_yaml(config, "test.yaml").unwrap()).unwrap();
    let joined = query(
        &engine,
        "SELECT v.name, v.country, f.fee FROM venues v LEFT JOIN fees f ON f.venue = v.name ORDER BY v.name",
    )
    .unwrap();
    assert_eq!(types_of(&joined), "name:string country:string fee:float");
    assert_eq!(joined.len(), 3);
    assert_eq!((row_of(&joined, 0), row_of(&joined, 1)), ("XLON|GB|1.5".into(), "XNYS|US|2".into()));
    assert_eq!(row_of(&joined, 2), "XPAR|FR|null");
    // A table added after the first query is in the database too
    engine.add_table(parse_csv("late", "a\n1\n", b',', "late.csv").unwrap()).unwrap();
    assert_eq!(row_of(&query(&engine, "SELECT count(*) AS n FROM late").unwrap(), 0), "1");
    let params = engine.query("SELECT name FROM venues WHERE country = $1", Path::new(""), &["FR"]).unwrap();
    assert_eq!(row_of(&params, 0), "XPAR");
    // One database for all queries
    query(&engine, "CREATE TABLE made AS SELECT 2 AS b").unwrap();
    assert_eq!(row_of(&query(&engine, "SELECT b FROM made").unwrap(), 0), "2");
    let missing = query(&engine, "SELECT * FROM none").unwrap_err().to_string();
    assert!(missing.contains("Table with name none does not exist"), "{missing}");
}

#[test]
fn sql_and_parquet_tables() {
    let folder = Folder::new("tables");
    std::fs::write(folder.0.join("venues.csv"), "name,country,lotSize\nXLON,GB,100\nXNYS,US,1\nXPAR,FR,10\n")
        .unwrap();
    let ticks = folder.0.join("ticks.parquet").display().to_string();
    let copy =
        format!("COPY (SELECT 'XLON' AS venue, 0.5 AS tick UNION ALL SELECT 'XNYS', 0.01) TO '{ticks}'");
    query(&with_duckdb(), &copy).unwrap();
    let config = "tables:
  - { name: venues, csv: venues.csv }
  - { name: ticks, parquet: ticks.parquet }
  - name: listed
    sql: >
      SELECT v.name, v.lotSize, t.tick FROM venues v JOIN ticks t ON t.venue = v.name
      WHERE v.country <> 'FR' ORDER BY v.name
  - { name: raw, sql: \"SELECT * FROM read_csv('venues.csv') ORDER BY name\" }
symbols:
  - { type: main, capacity: 8, table: listed }
";
    let file = folder.0.join("engine.yaml").display().to_string();
    let mut engine = with_duckdb();
    engine.configure(&parse_yaml(config, &file).unwrap()).unwrap();
    assert_eq!(types_of(&engine.table("ticks").unwrap()), "venue:string tick:float");
    let listed = engine.table("listed").unwrap();
    assert_eq!(types_of(&listed), "name:string lotSize:int tick:float");
    assert_eq!(listed.len(), 2);
    assert_eq!(row_of(&listed, 1), "XNYS|1|0.01");
    assert_eq!(engine.table("raw").unwrap().len(), 3, "read_csv() in the folder of the config");
    assert_eq!(engine.symbol_table::<MainSymbol>().unwrap().len(), 2);

    let error =
        |config: &str| with_duckdb().configure(&parse_yaml(config, &file).unwrap()).unwrap_err().to_string();
    let parse = error("tables: [{ name: t, sql: SELEC 1 }]");
    assert!(parse.starts_with(&format!("{file}:1:26: table t: Parser Error: ")), "{parse}");
    let missing = error("tables: [{ name: t, parquet: none.parquet }]");
    let path = folder.0.join("none.parquet").display().to_string();
    assert!(missing.starts_with(&format!("{file}:1:30: table t: IO Error: ")), "{missing}");
    assert!(missing.contains(&path), "the path of the file: {missing}");
}

#[test]
fn tables_that_duckdb_refuses() {
    // DuckDB's names are not case-sensitive: two columns a and A are one too many
    let twice = || {
        let mut table = Table::new("twice");
        table.add_column("a", nodenative_core::table::ColumnType::Int).unwrap();
        table.add_column("A", nodenative_core::table::ColumnType::Int).unwrap();
        table
    };
    // Before the first query: the query fails, as long as the table is there
    let mut engine = with_duckdb();
    engine.add_table(twice()).unwrap();
    for _ in 0..2 {
        let error = query(&engine, "SELECT 1").unwrap_err().to_string();
        assert!(error.starts_with("table twice: "), "{error}");
    }
    // After: the table is refused
    let mut engine = with_duckdb();
    query(&engine, "SELECT 1").unwrap();
    let error = engine.add_table(twice()).unwrap_err().to_string();
    assert!(error.starts_with("table twice: "), "{error}");
    assert!(engine.table_names().is_empty());
}

#[test]
fn the_registry_collects_duckdb() {
    let registry = Registry::collect().unwrap();
    assert!(
        format!("{registry:?}").contains("table_database: Some(\"nodenative_duckdb::Database\")"),
        "{registry:?}"
    );
    let engine = Engine::new(registry);
    assert_eq!(row_of(&query(&engine, "SELECT 1 + 1 AS two").unwrap(), 0), "2");
    // add_to() after collect() changes nothing
    let mut registry = Registry::collect().unwrap();
    nodenative_duckdb::add_to(&mut registry).unwrap();
}
