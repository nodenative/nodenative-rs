//! The tables section of the config: formats, columns, types, the registry of formats, the database of the queries
//! and the errors

use std::error::Error;
use std::path::{Path, PathBuf};

use nodenative::config::{ConfigError, Value, parse_yaml};
use nodenative::table::{Cell, ColumnType, Table, TableBuilder};
use nodenative::{
    Engine, EngineError, MainSymbol, Node, NodeContext, NodeResult, Queries, Registry, TableDatabase,
    TableSource, register_table_format, symbol,
};

#[symbol("test.Venue", version = 1)]
struct VenueSym {
    #[parent]
    h: MainSymbol,
    lot: u32,
    _pad0: u32,
}

/// A folder of its own for each test, with the files given
fn folder(test: &str, files: &[(&str, &str)]) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("tables").join(test);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("ref")).unwrap();
    for (name, text) in files {
        std::fs::write(dir.join(name), text).unwrap();
    }
    dir
}

/// The config of a folder: its file is `engine.yaml` there
struct Config {
    file: String,
    text: String,
}

impl Config {
    fn new(dir: &std::path::Path, text: &str) -> Self {
        Self { file: dir.join("engine.yaml").display().to_string(), text: text.into() }
    }

    fn value(&self) -> Value {
        parse_yaml(&self.text, &self.file).unwrap()
    }

    /// `file:line:column` of the n-th occurrence of a text, counted from 0
    fn at(&self, text: &str, n: usize) -> String {
        let offset = self.text.match_indices(text).nth(n).expect("the text is in the config").0;
        let before = &self.text[..offset];
        let line = before.matches('\n').count() + 1;
        let column = before.rsplit('\n').next().unwrap().chars().count() + 1;
        format!("{}:{line}:{column}", self.file)
    }

    fn engine(&self, registry: Registry) -> Result<Engine, String> {
        let mut engine = Engine::new(registry);
        engine.configure(&self.value()).map_err(|e| e.to_string())?;
        Ok(engine)
    }

    fn error(&self) -> String {
        self.error_with(Registry::new())
    }

    fn error_with(&self, registry: Registry) -> String {
        match self.engine(registry) {
            Err(error) => error,
            Ok(_) => panic!("no error for {}", self.text),
        }
    }
}

fn texts(table: &Table) -> Vec<Vec<String>> {
    (0..table.len()).map(|row| (0..table.columns().len()).map(|c| table.to_text(row, c)).collect()).collect()
}

fn types(table: &Table) -> Vec<(&str, ColumnType)> {
    table.columns().iter().map(|column| (column.name(), column.column_type())).collect()
}

/// Reads a table in new(): its rows, or the error
struct Reader {
    rows: Result<usize, String>,
}

#[derive(serde::Deserialize)]
struct ReaderParams {
    table: String,
}

impl Node for Reader {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let params: ReaderParams = ctx.params()?;
        Ok(Self { rows: ctx.table(&params.table).map(|table| table.len()).map_err(|e| e.to_string()) })
    }
}

#[test]
fn tables_of_each_format() {
    let dir = folder(
        "formats",
        &[
            ("ref/venues.csv", "mic;name;tick;opens\nXNAS;Nasdaq;0.01;2025-12-20 14:30\nXLON;LSE;0.5;\n"),
            (
                "ref/fees.json",
                "{\"venue\": \"XNAS\", \"fee\": {\"maker\": -0.2}}\n{\"venue\": \"XLON\", \"fee\": {\"maker\": 1}}\n",
            ),
        ],
    );
    let absolute = dir.join("ref/fees.json").display().to_string();
    let config = Config::new(
        &dir,
        &format!(
            "tables:
  - name: venues
    csv: ref/venues.csv
    delimiter: ';'
    columns: {{ venue: mic, mic: name }}
    types: {{ opens: timestamp, tick: string }}
  - {{ name: fees, json: ref/fees.json }}
  - {{ name: fees2, json: '{absolute}' }}
  - name: limits
    rows:
      - {{ symbol: AAPL, max: 100, ok: true, tiers: [1, 2], at: {{ x: 1.5 }} }}
      - {{ symbol: MSFT, max: ~, ok: false }}
nodes:
  - {{ type: Reader, name: a, params: {{ table: limits }} }}
  - {{ type: Reader, name: b, thread: other, params: {{ table: nothing }} }}
"
        ),
    );
    let mut registry = Registry::new();
    registry.add_node::<Reader>("Reader").unwrap();
    let mut engine = config.engine(registry).unwrap();
    assert_eq!(engine.table_names(), ["venues", "fees", "fees2", "limits"]);

    let venues = engine.table("venues").unwrap();
    assert_eq!(venues.name(), "venues");
    assert_eq!(
        types(&venues),
        [
            ("venue", ColumnType::String),
            ("mic", ColumnType::String),
            ("tick", ColumnType::String),
            ("opens", ColumnType::Timestamp)
        ]
    );
    assert_eq!(
        texts(&venues),
        [["XNAS", "Nasdaq", "0.01", "2025-12-20T14:30:00Z"], ["XLON", "LSE", "0.5", ""]]
    );

    let fees = engine.table("fees").unwrap();
    assert_eq!(types(&fees), [("venue", ColumnType::String), ("fee.maker", ColumnType::Float)]);
    assert_eq!(fees.cell(1, 1), Cell::Float(1.0));
    let mut expected = (*fees).clone();
    expected.set_name("fees2");
    assert_eq!(*engine.table("fees2").unwrap(), expected, "an absolute path");

    let limits = engine.table("limits").unwrap();
    assert_eq!(
        types(&limits),
        [
            ("symbol", ColumnType::String),
            ("max", ColumnType::Int),
            ("ok", ColumnType::Bool),
            ("tiers.0", ColumnType::Int),
            ("tiers.1", ColumnType::Int),
            ("at.x", ColumnType::Float),
        ]
    );
    assert_eq!(texts(&limits), [["AAPL", "100", "true", "1", "2", "1.5"], ["MSFT", "", "false", "", "", ""]]);

    // Nodes read them on their threads
    engine.start().unwrap();
    let rows = engine.with_node("a", |reader: &Reader| reader.rows.clone()).unwrap();
    assert_eq!(rows, Ok(2));
    let rows = engine.with_node("b", |reader: &Reader| reader.rows.clone()).unwrap();
    assert_eq!(rows, Err("no table nothing: the tables are venues, fees, fees2, limits".into()));
    let error = engine.add_table(Table::new("late")).unwrap_err();
    assert_eq!(error.to_string(), "table late is added after the start");
    engine.stop().unwrap();
}

#[test]
fn tables_added_by_code() {
    let mut engine = Engine::new(Registry::new());
    assert_eq!(engine.table("x").unwrap_err().to_string(), "no table x");
    let added = engine.add_table(Table::new("a")).unwrap();
    assert_eq!(engine.table("a").unwrap().name(), added.name());
    assert_eq!(engine.add_table(Table::new("a")).unwrap_err().to_string(), "two tables a");
    assert_eq!(engine.add_table(Table::new("")).unwrap_err().to_string(), "a table without a name");
    engine.add_table(Table::new("b")).unwrap();
    assert_eq!(engine.table("x").unwrap_err().to_string(), "no table x: the tables are a, b");
}

/// The error of a config with one table, at the n-th occurrence of a text
fn check(dir: &std::path::Path, tables: &str, at: (&str, usize), message: &str) {
    let config = Config::new(dir, &format!("tables:\n{tables}"));
    assert_eq!(config.error(), format!("{}: {message}", config.at(at.0, at.1)), "{tables}");
}

#[test]
fn entry_errors() {
    let dir = folder("entries", &[("ref/v.csv", "a,b\n1,2\n")]);
    let dir = dir.as_path();
    check(dir, "  - 1", ("1", 0), "a table is a map: {name: venues, csv: ref/venues.csv}");
    check(dir, "  - { csv: ref/v.csv }", ("{", 0), "missing field `name`");
    check(dir, "  - { name: [1], csv: ref/v.csv }", ("[", 0), "invalid type: sequence, expected a string");
    check(dir, "  - { name: v }", ("{", 0), "table v has no format: csv, json, parquet, rows, sql");
    check(
        dir,
        "  - { name: v, csv: ref/v.csv, rows: [] }",
        ("[]", 0),
        "table v has two formats, csv and rows",
    );
    check(dir, "  - { name: v, json: ~, csv: ref/v.csv }", ("~", 0), "table v has two formats, csv and json");
    check(
        dir,
        "  - { name: v, csv: ref/v.csv, delimeter: ';' }",
        ("';'", 0),
        "unknown key delimeter in table v: name, csv, delimiter, columns, types",
    );
    check(
        dir,
        "  - { name: v, rows: [], delimiter: ';' }",
        ("';'", 0),
        "unknown key delimiter in table v: name, rows, columns, types",
    );
    check(dir, "  - { name: v, rows: [] }\n  - { name: v, rows: [] }", ("{", 1), "two tables v");
    check(dir, "  - { name: '', rows: [] }", ("{", 0), "a table without a name");
    check(
        dir,
        "  - { name: v, rows: [] }\n  - 7",
        ("7", 0),
        "a table is a map: {name: venues, csv: ref/venues.csv}",
    );
    let config = Config::new(dir, "tables: 1");
    assert_eq!(config.error(), format!("{}: expected a list, found an integer", config.at("1", 0)));
    // Not a section of the config: an error before any table
    let config = Config::new(dir, "tables: [{ name: v, rows: [] }]\ntabels: []");
    let error = config.error();
    assert!(error.starts_with(&format!("{}: unknown field `tabels`", config.at("tabels", 0))), "{error}");
}

#[test]
fn format_errors() {
    let dir = folder(
        "formats_errors",
        &[("ref/v.csv", "a,b\n1\n"), ("ref/v.json", "[1]"), ("ref/ok.csv", "a\n1\n")],
    );
    let path = |name: &str| dir.join(name).display().to_string();
    let dir = dir.as_path();
    check(
        dir,
        "  - { name: v, csv: ref/v.csv }",
        ("ref", 0),
        &format!("table v: {}:2: 1 cell, the header has 2", path("ref/v.csv")),
    );
    check(
        dir,
        "  - { name: v, json: ref/v.json }",
        ("ref", 0),
        &format!("table v: {}: a row is an object", path("ref/v.json")),
    );
    check(
        dir,
        "  - { name: v, csv: ref/none.csv }",
        ("ref", 0),
        &format!("table v: can't read {}: {}", path("ref/none.csv"), std::io::Error::from_raw_os_error(2)),
    );
    check(dir, "  - { name: v, csv: [1] }", ("[", 0), "invalid type: sequence, expected a string");
    check(
        dir,
        "  - { name: v, csv: ref/ok.csv, delimiter: '\"' }",
        ("'\"'", 0),
        "delimiter: one character, not a quote or a line break",
    );
    check(
        dir,
        "  - { name: v, csv: ref/ok.csv, delimiter: ';;' }",
        ("';;'", 0),
        "delimiter: one character, not a quote or a line break",
    );
    check(
        dir,
        "  - { name: v, csv: ref/ok.csv, delimiter: 1 }",
        ("1 }", 0),
        "invalid type: integer `1`, expected a string",
    );
    check(dir, "  - { name: v, rows: { a: 1 } }", ("{ a", 0), "rows: a list of maps, one per row");
    check(dir, "  - { name: v, rows: [{ a: 1 }, 2] }", ("2", 0), "a row is a map of its columns");
}

#[test]
fn columns_and_types_errors() {
    let dir = folder("columns", &[]);
    let dir = dir.as_path();
    let rows = "rows: [{ a: 1, b: x }]";
    check(
        dir,
        &format!("  - {{ name: v, {rows}, columns: [a] }}"),
        ("[a]", 0),
        "columns: a map of fields and their columns, e.g. {price: px}",
    );
    check(
        dir,
        &format!("  - {{ name: v, {rows}, columns: {{ c: d }} }}"),
        ("d }", 0),
        "table v has no column d",
    );
    check(
        dir,
        &format!("  - {{ name: v, {rows}, columns: {{ c: [a] }} }}"),
        ("[a]", 0),
        "invalid type: sequence, expected a string",
    );
    check(
        dir,
        &format!("  - {{ name: v, {rows}, columns: {{ b: a }} }}"),
        ("{ b", 0),
        "table v would have two columns b",
    );
    check(
        dir,
        &format!("  - {{ name: v, {rows}, columns: {{ c: a, d: a }} }}"),
        ("{ c", 0),
        "table v: the column a is renamed twice",
    );
    check(
        dir,
        &format!("  - {{ name: v, {rows}, types: [a] }}"),
        ("[a]", 0),
        "types: a map of columns and their types, e.g. {price: float}",
    );
    check(
        dir,
        &format!("  - {{ name: v, {rows}, types: {{ a: double }} }}"),
        ("double", 0),
        "unknown type double: bool, int, uint, float, string, timestamp, duration",
    );
    check(
        dir,
        &format!("  - {{ name: v, {rows}, types: {{ c: int }} }}"),
        ("int", 0),
        "table v has no column c",
    );
    check(
        dir,
        &format!("  - {{ name: v, {rows}, types: {{ b: int }} }}"),
        ("int", 0),
        "table v, row 1, column b: x doesn't convert to int",
    );
    // Renamed before the types: the types name the new columns
    let config = Config::new(
        dir,
        &format!("tables: [{{ name: v, {rows}, columns: {{ c: a }}, types: {{ c: float }} }}]"),
    );
    let engine = config.engine(Registry::new()).unwrap();
    assert_eq!(types(&engine.table("v").unwrap()), [("c", ColumnType::Float), ("b", ColumnType::String)]);
}

/// A format of the tests: a text of the config, a row per word, in the column the option says
fn read_words(source: &TableSource<'_>) -> Result<Table, Box<dyn Error + Send + Sync>> {
    let column = source.entry.get("column").map_or(Ok("word".to_owned()), Value::to::<String>)?;
    let text: String = source.value.to()?;
    if text == "wrong" {
        return Err("no words".into());
    }
    let mut table = Table::new("ignored");
    let index = table.add_column(column, ColumnType::String)?;
    for word in text.split_whitespace() {
        let row = table.add_row();
        table.set(row, index, Cell::Text(word))?;
    }
    Ok(table)
}

fn read_nothing(_: &TableSource<'_>) -> Result<Table, Box<dyn Error + Send + Sync>> {
    Err(Box::new(ConfigError::new("a reader's own error")))
}

register_table_format!("words", read_words, ["column"]);
register_table_format!("nothing", read_nothing);

#[test]
fn formats_of_the_registry() {
    let dir = folder("registry", &[]);
    let config = Config::new(&dir, "tables: [{ name: w, words: 'a b', column: x }, { name: v, words: c }]");
    let engine = config.engine(Registry::collect().unwrap()).unwrap();
    assert_eq!(texts(&engine.table("w").unwrap()), [["a"], ["b"]]);
    let v = engine.table("v").unwrap();
    assert_eq!(
        (v.name(), types(&v)),
        ("v", vec![("word", ColumnType::String)]),
        "the engine names the table"
    );

    let error = |text: &str| Config::new(&dir, text).error_with(Registry::collect().unwrap());
    let config = Config::new(&dir, "tables: [{ name: w, words: wrong }]");
    assert_eq!(error(&config.text), format!("{}: table w: no words", config.at("wrong", 0)));
    // A ConfigError is the reader's: without a location here
    assert_eq!(error("tables: [{ name: w, nothing: 1 }]"), "a reader's own error");
    let config = Config::new(&dir, "tables: [{ name: w }]");
    assert_eq!(
        error(&config.text),
        format!(
            "{}: table w has no format: csv, json, nothing, parquet, rows, sql, words",
            config.at("{", 0)
        )
    );

    let mut registry = Registry::new();
    let twice = registry.add_table_format("csv", read_words, &[]).unwrap_err();
    assert_eq!(twice.to_string(), "table format csv is registered twice");
    let twice = registry.add_table_format("types", read_words, &[]).unwrap_err();
    assert_eq!(twice.to_string(), "table format types: types is a key of every table");
    let twice = registry.add_table_format("x", read_words, &["sheet", "name"]).unwrap_err();
    assert_eq!(twice.to_string(), "table format x: name is a key of every table");
    let twice = registry.add_table_format("y", read_words, &["columns"]).unwrap_err();
    assert_eq!(twice.to_string(), "table format y: columns is a key of every table");
    assert!(format!("{registry:?}").contains(r#"table_formats: ["csv", "json", "parquet", "rows", "sql"]"#));
}

fn with_venues() -> Registry {
    let mut registry = Registry::new();
    registry.add_symbol::<VenueSym>().unwrap();
    registry
}

#[test]
fn symbols_from_a_table() {
    let dir = folder("symbols", &[]);
    // The tables are loaded first, wherever the section is
    let config = Config::new(
        &dir,
        "symbols: [{ type: test.Venue, capacity: 8, table: venues }]
tables:
  - name: venues
    rows: [{ name: XNAS, lot: 100 }, { name: XLON, lot: 1 }]
",
    );
    let engine = config.engine(with_venues()).unwrap();
    let venues = engine.symbol_table::<VenueSym>().unwrap();
    assert_eq!(venues.len(), 2);
    let xlon = venues.store().find_text("XLON").unwrap();
    assert_eq!(venues.at(xlon).lot, 1);

    let check = |rows: &str, symbols: &str, at: &str, message: &str| {
        let text = format!("tables: [{{ name: venues, rows: [{rows}] }}]\nsymbols: [{symbols}]");
        let config = Config::new(&dir, &text);
        assert_eq!(config.error_with(with_venues()), format!("{}: {message}", config.at(at, 0)), "{symbols}");
    };
    let rows = "{ name: XNAS, lot: 1 }, { name: XLON, lot: 2 }";
    let venues = "{ type: test.Venue, capacity: 8, table: venues }";
    check(
        rows,
        "{ type: test.Venue, capacity: 8, table: nope }",
        "nope",
        "no table nope: the tables are venues",
    );
    check(
        rows,
        "{ type: test.Venue, capacity: 1, table: venues }",
        "venues }",
        "table venues has 2 symbols, the symbol table test.Venue has room for 1",
    );
    check(
        rows,
        "{ type: test.Venue, capacity: 8, table: [venues] }",
        "[venues]",
        "invalid type: sequence, expected a string",
    );
    check("{ name: XNAS }", venues, "venues }", "table venues has no column lot for test.Venue");
    check(
        "{ name: XNAS, lot: -1 }",
        venues,
        "venues }",
        "table venues, row 1, column lot: -1 is not an unsigned integer",
    );
    check(
        "{ name: XNAS, lot: 1 }, { name: XNAS, lot: 2 }",
        venues,
        "venues }",
        "table venues, row 2: symbol XNAS is there already, in row 1",
    );
}

/// A database that keeps the names of its tables, and answers a query with a row of what it got
#[derive(Default)]
struct Names(Vec<String>);

impl TableDatabase for Names {
    fn open() -> Result<Self, Box<dyn Error + Send + Sync>> {
        Ok(Self::default())
    }

    fn add(&mut self, table: &Table) -> Result<(), Box<dyn Error + Send + Sync>> {
        if table.name() == "refused" {
            return Err("table refused: no room".into());
        }
        self.0.push(table.name().to_owned());
        Ok(())
    }

    fn query(
        &mut self,
        sql: &str,
        dir: &Path,
        params: &[&str],
    ) -> Result<Table, Box<dyn Error + Send + Sync>> {
        if sql == "wrong" {
            return Err("Parser Error: wrong".into());
        }
        let mut builder = TableBuilder::new("");
        let mut row = builder.add_row();
        let dir = dir.display().to_string();
        let tables = self.0.join(",");
        for (name, text) in [("sql", sql), ("dir", &dir), ("params", &params.join(",")), ("tables", &tables)]
        {
            let column = row.column(name);
            row.set_text(column, text);
        }
        Ok(builder.finish())
    }
}

/// A database that doesn't open
struct Closed;

impl TableDatabase for Closed {
    fn open() -> Result<Self, Box<dyn Error + Send + Sync>> {
        Err("can't open".into())
    }

    fn add(&mut self, _: &Table) -> Result<(), Box<dyn Error + Send + Sync>> {
        unreachable!("never opened")
    }

    fn query(&mut self, _: &str, _: &Path, _: &[&str]) -> Result<Table, Box<dyn Error + Send + Sync>> {
        unreachable!("never opened")
    }
}

fn with_names() -> Registry {
    let mut registry = Registry::new();
    registry.set_table_database::<Names>().unwrap();
    registry
}

/// The text of a column of the one row of a result of [`Names`]
fn got(result: &Table, column: &str) -> String {
    result.to_text(0, result.find(column).unwrap())
}

#[test]
fn queries_over_the_tables() {
    let dir = folder("queries", &[]);
    let mut engine = Engine::new(with_names());
    engine.add_table(Table::new("venues")).unwrap();
    let config = Config::new(
        &dir,
        "tables:
  - { name: fees, rows: [{ fee: 1 }] }
  - { name: listed, sql: SELECT listed }
  - { name: ticks, parquet: \"ref/it's.parquet\" }
",
    );
    engine.configure(&config.value()).unwrap();
    // The first query opened the database with the tables above it, and gave it the folder of the config
    let listed = engine.table("listed").unwrap();
    assert_eq!(
        (got(&listed, "sql"), got(&listed, "tables"), got(&listed, "dir")),
        ("SELECT listed".into(), "venues,fees".into(), dir.display().to_string())
    );
    let ticks = engine.table("ticks").unwrap();
    let path = dir.join("ref/it's.parquet").display().to_string().replace('\'', "''");
    assert_eq!(got(&ticks, "sql"), format!("SELECT * FROM read_parquet('{path}')"), "a quote doubled");
    assert_eq!((got(&ticks, "tables"), got(&ticks, "dir")), ("venues,fees,listed".into(), String::new()));

    // A table added later goes into the database too, once, and the params are passed
    engine.add_table(Table::new("late")).unwrap();
    assert_eq!(engine.add_table(Table::new("late")).unwrap_err().to_string(), "two tables late");
    let result = engine.query("SELECT 1", Path::new("in"), &["a", "b"]).unwrap();
    assert_eq!(
        (got(&result, "tables"), got(&result, "dir"), got(&result, "params")),
        ("venues,fees,listed,ticks,late".into(), "in".into(), "a,b".into())
    );

    // A table that the database refuses is not added
    let error = engine.add_table(Table::new("refused")).unwrap_err();
    assert!(matches!(error, EngineError::Database(_)));
    assert_eq!(error.to_string(), "table refused: no room");
    assert_eq!(engine.table_names(), ["venues", "fees", "listed", "ticks", "late"]);
    let error = engine.query("wrong", Path::new(""), &[]).unwrap_err();
    assert_eq!(error.to_string(), "Parser Error: wrong");

    let config = Config::new(&dir, "tables: [{ name: t, sql: wrong }]");
    assert_eq!(
        config.error_with(with_names()),
        format!("{}: table t: Parser Error: wrong", config.at("wrong", 0))
    );
    let config = Config::new(&dir, "tables: [{ name: t, sql: [1] }]");
    assert_eq!(
        config.error_with(with_names()),
        format!("{}: invalid type: sequence, expected a string", config.at("[1]", 0)),
        "the location of the value"
    );
}

/// Queries as it is created, and keeps its queries for later
struct Querier {
    first: Result<String, String>,
    queries: Queries,
}

impl Node for Querier {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let queries = ctx.queries();
        let first = queries.query("SELECT 1", Path::new(""), &[]);
        Ok(Self { first: first.map(|result| got(&result, "tables")).map_err(|e| e.to_string()), queries })
    }
}

#[test]
fn queries_of_nodes() {
    let dir = folder("node-queries", &[]);
    let text =
        "tables: [{ name: venues, rows: [{ a: 1 }] }]\nnodes: [{ type: Querier, name: q, thread: other }]";
    let mut registry = with_names();
    registry.add_node::<Querier>("Querier").unwrap();
    let mut engine = Config::new(&dir, text).engine(registry).unwrap();
    engine.start().unwrap();
    let (first, queries) =
        engine.with_node("q", |node: &Querier| (node.first.clone(), node.queries.clone())).unwrap();
    assert_eq!(first, Ok("venues".into()), "on the thread of the node");
    // From threads of their own, while the engine runs
    let threads: Vec<_> = (0..4)
        .map(|k| {
            let queries = queries.clone();
            std::thread::spawn(move || {
                let param = k.to_string();
                got(&queries.query("SELECT 1", Path::new(""), &[&param]).unwrap(), "params")
            })
        })
        .collect();
    let mut params: Vec<String> = threads.into_iter().map(|thread| thread.join().unwrap()).collect();
    params.sort();
    assert_eq!(params, ["0", "1", "2", "3"]);
    assert_eq!(format!("{queries:?}"), "Queries { .. }");
    // The database itself, of the type of the registry
    let tables = queries.with_database(|database| {
        let names =
            (database as &mut dyn std::any::Any).downcast_mut::<Names>().expect("the type of the registry");
        names.0.join(",")
    });
    assert_eq!(tables.unwrap(), "venues");
    engine.stop().unwrap();
}

#[test]
fn a_database_that_fails_to_open() {
    // A table that the database refuses when it opens: every query fails, until another database opens
    let mut engine = Engine::new(with_names());
    engine.add_table(Table::new("refused")).unwrap();
    for _ in 0..2 {
        let error = engine.query("SELECT 1", Path::new(""), &[]).unwrap_err();
        assert_eq!(error.to_string(), "table refused: no room");
    }
    let mut registry = Registry::new();
    registry.set_table_database::<Closed>().unwrap();
    let engine = Engine::new(registry);
    assert_eq!(engine.query("SELECT 1", Path::new(""), &[]).unwrap_err().to_string(), "can't open");
}

#[test]
fn queries_without_a_database() {
    let engine = Engine::new(Registry::new());
    let error = engine.query("SELECT 1", Path::new(""), &[]).unwrap_err();
    assert!(matches!(error, EngineError::NoDatabase));
    let need = "SQL and Parquet need DuckDB: a registry with its database, from nodenative::duckdb::add_to() or \
                Registry::collect() with the feature duckdb of nodenative";
    assert_eq!(error.to_string(), need);
    let dir = folder("no-database", &[]);
    check(&dir, "  - { name: t, sql: SELECT 1 }", ("SELECT", 0), &format!("table t: {need}"));
    check(&dir, "  - { name: t, parquet: t.parquet }", ("t.parquet", 0), &format!("table t: {need}"));
}

#[test]
fn one_database_in_a_registry() {
    assert!(!Registry::new().has_table_database());
    let mut registry = with_names();
    assert!(registry.has_table_database());
    registry.set_table_database::<Names>().unwrap();
    let error = registry.set_table_database::<Closed>().unwrap_err();
    assert_eq!(error.to_string(), "two table databases, tables::Names and tables::Closed");
    assert!(format!("{registry:?}").contains("table_database: Some(\"tables::Names\")"), "{registry:?}");
    assert!(format!("{:?}", Registry::new()).contains("table_database: None"));
}
