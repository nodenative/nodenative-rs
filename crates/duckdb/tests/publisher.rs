//! DuckDbPublisher: messages into tables of the engine's database of DuckDB, or of a file, as the C++ tests of
//! `DuckDbPublisher_test.cpp` but its files

// The macros of the records name `::nodenative`
extern crate nodenative_core as nodenative;

use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use nodenative_config::parse_yaml;
use nodenative_core::table::Table;
use nodenative_core::text::format_timestamp;
use nodenative_core::{
    Flex, MainSymbol, NoSymbol, Publisher, SymbolId, SymbolIdOf, SymbolTable, element, message, symbol,
};
use nodenative_duckdb::{DuckDbCounters, DuckDbPublisher};
use nodenative_engine::{Engine, Node, NodeContext, NodeResult, Registry};

#[element]
struct Inner {
    x: i32,
    y: i32,
}

#[message("ducktest.Trade", version = 1)]
struct TradeMsg {
    id: u64,
    price: i64,
    qty: f64,
    #[text]
    note: [u8; 16],
    #[timestamp]
    time: i64,
    #[duration]
    age: i64,
    inner: Inner,
    levels: [i32; 2],
}

/// The parameters of a flow: a field of a symbol that a column names by a path
#[symbol("ducktest.Flow", version = 1)]
struct FlowSym {
    #[parent]
    h: MainSymbol,
    max_qty: i64,
}

#[element]
struct Leg {
    qty: i64,
}

#[message("ducktest.Basket", version = 1, arrays(legs: Leg))]
struct BasketMsg {
    id: u64,
    flow: SymbolIdOf<FlowSym>,
}

/// Publishes Trades, Positions and Baskets from the engine's thread
struct Source {
    trades: Publisher<TradeMsg, MainSymbol>,
    positions: Publisher<TradeMsg, MainSymbol>,
    baskets: Publisher<Flex<BasketMsg>, MainSymbol>,
    symbols: SymbolTable<MainSymbol>,
}

impl Node for Source {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        Ok(Self {
            trades: ctx.publisher("Trades", &[])?,
            positions: ctx.publisher("Positions", &[])?,
            baskets: ctx.publisher("Baskets", &[8])?,
            symbols: ctx.symbol_table()?,
        })
    }
}

impl Source {
    fn id(&self, name: Option<&str>) -> SymbolIdOf<MainSymbol> {
        let id =
            name.map_or(SymbolId::UNDEFINED, |name| self.symbols.store().find_text(name).expect("A, B or C"));
        SymbolIdOf::new(id)
    }

    fn trade(&self, name: Option<&str>, msg: &TradeMsg) {
        self.trades.publish(self.id(name), msg).unwrap();
    }

    fn position(&self, name: Option<&str>, msg: &TradeMsg) {
        self.positions.publish(self.id(name), msg).unwrap();
    }

    fn basket(&self, name: &str, id: u64, flow: SymbolId, qtys: &[i64]) {
        let mut msg = BasketMsg::boxed(8);
        msg.id = id;
        msg.flow = SymbolIdOf::new(flow);
        for &qty in qtys {
            msg.array_mut(BasketMsg::LEGS).push(Leg { qty }).unwrap();
        }
        self.baskets.publish(self.id(Some(name)), &msg).unwrap();
    }
}

/// Publishes a trade of symbol ID 7, without a table of symbols
struct IdSource {
    trades: Publisher<TradeMsg, NoSymbol>,
}

impl Node for IdSource {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        Ok(Self { trades: ctx.publisher("Trades", &[])? })
    }
}

/// Holds its thread while the test publishes, so that the publisher of that thread takes a batch of all
struct Pause {
    /// 1: asked, 2: holding the thread, 0: let go
    state: Arc<AtomicU8>,
}

impl Node for Pause {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.poll(Self::poll);
        Ok(Self { state: Arc::new(AtomicU8::new(0)) })
    }
}

impl Pause {
    fn poll(&self) -> bool {
        if self.state.compare_exchange(1, 2, Ordering::AcqRel, Ordering::Acquire).is_err() {
            return false;
        }
        while self.state.load(Ordering::Acquire) == 2 {
            std::hint::spin_loop();
        }
        true
    }
}

fn trade(id: u64) -> TradeMsg {
    let mut note = [0; 16];
    let text = format!("it's #{id}");
    note[..text.len()].copy_from_slice(text.as_bytes());
    TradeMsg {
        id,
        price: -(id as i64) * 100,
        qty: 1.5 * id as f64,
        note,
        time: 1_766_224_800_123_456_001 + id as i64 * 1_000, // TIMESTAMP_NS keeps the nanoseconds
        age: -1_500_000 * id as i64,
        inner: Inner { x: id as i32, y: -(id as i32) },
        levels: [7, id as i32],
    }
}

/// The rows of a result, each `a|b|c`, null as `null`
fn rows_of(table: &Table) -> Vec<String> {
    let row = |row| {
        let cells = (0..table.columns().len()).map(|column| {
            if table.is_null(row, column) { "null".to_owned() } else { table.to_text(row, column) }
        });
        cells.collect::<Vec<_>>().join("|")
    };
    (0..table.len()).map(row).collect()
}

/// CREATE TABLE with the columns of Trades, some of other types or without some: `("id", "INTEGER")`, `("qty", "")`
fn trades_table(table: &str, types: &[(&str, &str)]) -> String {
    let columns = [
        ("symbol", "VARCHAR"),
        ("id", "UBIGINT"),
        ("price", "BIGINT"),
        ("qty", "DOUBLE"),
        ("note", "VARCHAR"),
        ("time", "TIMESTAMP_NS"),
        ("age", "INTERVAL"),
        ("inner.x", "BIGINT"),
        ("inner.y", "BIGINT"),
        ("levels.0", "BIGINT"),
        ("levels.1", "BIGINT"),
    ];
    let columns = columns.iter().map(|&(name, sql)| {
        let sql = types.iter().find(|(column, _)| *column == name).map_or(sql, |(_, sql)| sql);
        (name, sql)
    });
    let columns: Vec<String> =
        columns.filter(|(_, sql)| !sql.is_empty()).map(|(name, sql)| format!("\"{name}\" {sql}")).collect();
    format!("CREATE TABLE {table} ({})", columns.join(", "))
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Counts {
    written: u64,
    commits: u64,
    failed: u64,
    dropped: u64,
    files: u64,
    file_errors: u64,
}

/// An engine with the symbols A, B and C, a source on the engine's thread, and a publisher and a Pause on the thread
/// `db`
struct Fixture {
    engine: Engine,
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry.add_message::<TradeMsg>().unwrap().add_message::<Flex<BasketMsg>>().unwrap();
    registry.add_symbol::<FlowSym>().unwrap();
    registry.add_node::<Source>("Source").unwrap().add_node::<Pause>("Pause").unwrap();
    nodenative_duckdb::add_to(&mut registry).unwrap();
    registry
}

fn config(params: &str, file: &str) -> Result<Engine, String> {
    let mut engine = Engine::new(registry());
    engine.configure(&parse_yaml(&config_text(params), file).unwrap()).map_err(|e| e.to_string())?;
    Ok(engine)
}

fn config_text(params: &str) -> String {
    format!(
        "tables:
  - {{ name: symbols, rows: [{{ name: A }}, {{ name: B }}, {{ name: C }}] }}
symbols:
  - {{ type: main, capacity: 16, table: symbols }}
  - {{ type: ducktest.Flow, capacity: 8 }}
threads:
  - {{ name: db }}
nodes:
  - {{ name: source, type: Source }}
  - {{ name: pause, type: Pause, thread: db }}
  - {{ name: toDuck, type: DuckDbPublisher, thread: db, params: {{ {params} }} }}
"
    )
}

impl Fixture {
    /// Configured, started
    fn new(params: &str) -> Self {
        let mut fixture = Self::configured(params);
        fixture.engine.start().unwrap();
        fixture
    }

    fn configured(params: &str) -> Self {
        Self { engine: config(params, "test.yaml").unwrap() }
    }

    fn source(&self) -> Rc<Source> {
        self.engine.node("source").expect("on the engine's thread")
    }

    fn rows(&self, sql: &str) -> Vec<String> {
        rows_of(&self.engine.query(sql, Path::new(""), &[]).unwrap())
    }

    fn sql(&self, sql: &str) {
        self.engine.query(sql, Path::new(""), &[]).unwrap();
    }

    /// Its counters, which the test's thread reads, also after the stop
    fn counters(&mut self) -> DuckDbCounters {
        self.engine.with_node("toDuck", |node: &DuckDbPublisher| node.counters()).unwrap()
    }

    /// Read on the test's thread: `written` first
    fn counts(&mut self) -> Counts {
        counts_of(&self.counters())
    }

    /// Waits until `done`, 10 s at most. Reads the counters without a call to the node's thread, which would wake it.
    fn wait(&mut self, done: impl Fn(&Counts) -> bool) -> Counts {
        let counters = self.counters();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let counts = counts_of(&counters);
            if done(&counts) {
                return counts;
            }
            assert!(Instant::now() < deadline, "{counts:?}");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Publishes while the thread of the publisher waits: then it takes them all in one batch
    fn batch(&mut self, publish: impl FnOnce(&Source)) {
        let state = self.engine.with_node("pause", |pause: &Pause| pause.state.clone()).unwrap();
        state.store(1, Ordering::Release);
        while state.load(Ordering::Acquire) != 2 {
            std::thread::sleep(Duration::from_micros(100));
        }
        publish(&self.source());
        state.store(0, Ordering::Release);
    }
}

/// The error of the start
fn start_error(params: &str, sql: &str) -> String {
    let mut fixture = Fixture::configured(params);
    if !sql.is_empty() {
        fixture.sql(sql);
    }
    match fixture.engine.start() {
        Ok(()) => "no error".into(),
        Err(error) => error.to_string(),
    }
}

// Every message of append, the latest of each symbol of latest, in tables of the types of the fields
#[test]
fn append_and_latest() {
    let mut f = Fixture::new("messages: { Trades: {}, Positions: { table: positions, mode: latest } }");
    // In one batch: 3 trades, and the latest positions of A and B
    f.batch(|source| {
        for id in 1..=3 {
            source.trade(if id == 3 { None } else { Some("A") }, &trade(id));
        }
        source.position(Some("A"), &trade(1));
        source.position(Some("B"), &trade(2));
        source.position(Some("A"), &trade(3));
    });
    assert_eq!(f.wait(|counts| counts.written == 5).commits, 2, "a commit for each table");
    assert_eq!(
        f.rows("SELECT column_name, column_type FROM (DESCRIBE trades)"),
        [
            "symbol|VARCHAR",
            "id|UBIGINT",
            "price|BIGINT",
            "qty|DOUBLE",
            "note|VARCHAR",
            "time|TIMESTAMP_NS",
            "age|INTERVAL",
            "inner.x|BIGINT",
            "inner.y|BIGINT",
            "levels.0|BIGINT",
            "levels.1|BIGINT"
        ]
    );
    assert_eq!(
        f.rows("SELECT * FROM trades ORDER BY id"),
        [
            "A|1|-100|1.5|it's #1|2025-12-20T10:00:00.123457001Z|-1.5ms|1|-1|7|1",
            "A|2|-200|3|it's #2|2025-12-20T10:00:00.123458001Z|-3ms|2|-2|7|2",
            "null|3|-300|4.5|it's #3|2025-12-20T10:00:00.123459001Z|-4.5ms|3|-3|7|3"
        ]
    );
    assert_eq!(f.rows("SELECT symbol, id FROM positions ORDER BY symbol"), ["A|3", "B|2"]);
    f.source().position(Some("B"), &trade(4));
    let counts = f.wait(|counts| counts.written == 6);
    assert_eq!(f.rows("SELECT symbol, id, price FROM positions ORDER BY symbol"), ["A|3|-300", "B|4|-400"]);
    assert_eq!((counts.failed, counts.dropped), (0, 0));
}

// latest: a message without a symbol has no row, and is counted
#[test]
fn latest_without_symbol() {
    let mut f = Fixture::new("messages: { Positions: { mode: latest, symbol: sym } }");
    f.source().position(None, &trade(1));
    f.source().position(Some("C"), &trade(2));
    let counts = f.wait(|counts| counts.written == 1);
    assert_eq!(f.rows("SELECT sym, id FROM positions"), ["C|2"]);
    assert_eq!(counts.dropped, 1);
}

// A table that exists, with its columns in another order, one more, and other types: DuckDB casts the values
#[test]
fn columns_of_other_types() {
    let mut f = Fixture::configured(
        "messages: { Trades: { table: md.cast_trades }, Positions: { table: more } }, create: false",
    );
    f.sql("CREATE SCHEMA md");
    f.sql(
        "CREATE TABLE md.cast_trades (extra VARCHAR DEFAULT 'x', \"levels.1\" VARCHAR, \"levels.0\" INTEGER, \
         \"inner.y\" SMALLINT, \"inner.x\" HUGEINT, age INTERVAL, time TIMESTAMP, note VARCHAR, qty DECIMAL(10, 2), \
         price DOUBLE, id UINTEGER, symbol VARCHAR)",
    );
    f.sql(&trades_table("more", &[("time", "DATE"), ("note", "ENUM('x', 'it''s #1')"), ("price", "FLOAT")]));
    f.engine.start().unwrap();
    f.source().trade(Some("A"), &trade(1));
    f.source().position(Some("B"), &trade(1));
    let counts = f.wait(|counts| counts.written == 2);
    assert_eq!(
        f.rows("SELECT * FROM md.cast_trades"),
        ["x|1|7|-1|1|-1.5ms|2025-12-20T10:00:00.123457Z|it's #1|1.5|-100|1|A"]
    );
    assert_eq!(f.rows("SELECT symbol, price, note, time FROM more"), ["B|-100|it's #1|2025-12-20T00:00:00Z"]);
    assert_eq!(counts.failed, 0);
}

// A batch that DuckDB refuses fails whole, and is counted; the next one is written
#[test]
fn failed_batches() {
    let mut f = Fixture::configured("messages: { Trades: {} }, create: false");
    f.sql(&trades_table("trades", &[("id", "UINTEGER UNIQUE"), ("symbol", "VARCHAR NOT NULL")]));
    f.engine.start().unwrap();
    f.source().trade(Some("A"), &trade(5_000_000_000)); // more than a UINTEGER
    f.wait(|counts| counts.failed == 1);
    f.source().trade(None, &trade(3)); // NULL into NOT NULL
    f.wait(|counts| counts.failed == 2);
    f.source().trade(Some("B"), &trade(4));
    f.wait(|counts| counts.written == 1);
    f.source().trade(Some("C"), &trade(4)); // a key that is there
    f.wait(|counts| counts.failed == 3);
    // A text that is not UTF-8 is written with U+FFFD, as every text of a record in a table
    let mut text = trade(5);
    text.note[..3].copy_from_slice(b"\xff\xfe\0");
    f.source().trade(Some("C"), &text);
    let counts = f.wait(|counts| counts.written == 2);
    assert_eq!(
        f.rows("SELECT symbol, id, note FROM trades ORDER BY id"),
        ["B|4|it's #4", "C|5|\u{fffd}\u{fffd}"]
    );
    assert_eq!((counts.failed, counts.commits), (3, 2));
}

// A table that can't take the messages fails the start, which says why
#[test]
fn start_errors() {
    let has = |error: &str, part: &str| assert!(error.contains(part), "{part}: {error}");
    let error = start_error("messages: { Trades: { table: missing } }, create: false", "");
    has(&error, "table missing (create: false): Catalog Error: Table with name missing does not exist");
    let missing = trades_table("t", &[("qty", ""), ("inner.x", ""), ("levels.1", "")]);
    let error = start_error("messages: { Trades: { table: t } }, create: false", &missing);
    has(&error, "table t has no column qty, inner.x, levels.1 for message Trades");
    // create: IF NOT EXISTS
    let error = start_error("messages: { Trades: { table: t, symbol: s } }", &trades_table("t", &[]));
    has(&error, "table t has no column s for message Trades");
    let error = start_error("messages: { Trades: { table: t } }", &trades_table("t", &[("id", "INTEGER")]));
    has(&error, "node toDuck, pre_start_receive: test.yaml:");
    has(&error, "table t: the column id (INTEGER) can't take the field id (u64) of message Trades");
    let blob = trades_table("t", &[("price", "")]) + "; ALTER TABLE t ADD COLUMN p BLOB";
    let error = start_error("messages: { Trades: { table: t, columns: { price: p } } }", &blob);
    has(&error, "table t: the column p (BLOB) can't take the field price (i64) of message Trades");
    let error =
        start_error("messages: { Trades: { table: t } }", &trades_table("t", &[("symbol", "BIGINT")]));
    has(&error, "table t: the column symbol (BIGINT) is not a VARCHAR, for the names of the symbols");
    let latest = "messages: { Positions: { table: t, mode: latest } }";
    let error = start_error(latest, &trades_table("t", &[]));
    has(
        &error,
        "table t has no primary key, unique constraint or unique index of the column symbol alone, which mode latest \
         needs",
    );
    let two = trades_table("t", &[])
        + "; CREATE UNIQUE INDEX t_two ON t (symbol, id); CREATE INDEX t_s ON t (symbol)";
    has(&start_error(latest, &two), "which mode latest needs"); // not of the column alone, or not unique
    assert_eq!(start_error(latest, &trades_table("t", &[("symbol", "VARCHAR UNIQUE")])), "no error");
    let named = trades_table("t", &[("symbol", "")])
        + "; ALTER TABLE t ADD COLUMN \"Sym\" VARCHAR; CREATE UNIQUE INDEX t_s ON t (\"Sym\")";
    assert_eq!(
        start_error("messages: { Positions: { table: t, mode: latest, symbol: Sym } }", &named),
        "no error"
    );
}

// Errors of the config: where the value is
#[test]
fn config_errors() {
    let error = |params: &str| config(params, "test.yaml").err().unwrap_or_else(|| "no error".into());
    let has = |params: &str, part: &str| {
        let error = error(params);
        assert!(error.contains(part), "{part}: {error}");
    };
    // The place of the value: the node is the last line of the config
    let params = "messages: { Trades: { table: a.b.c } }";
    let text = config_text(params);
    let line = text.lines().count();
    let column = text.lines().last().unwrap().find("a.b.c").unwrap() + 1;
    assert_eq!(
        error(params),
        format!("node toDuck, new: test.yaml:{line}:{column}: table: a name, or schema.name: a.b.c")
    );
    has("messages: { Trades: { table: .b } }", "table: a name, or schema.name: .b");
    has("messages: { Trades: { tables: t } }", "unknown field `tables`, expected one of `table`, `mode`");
    has("messages: { Trades: { mode: last } }", "unknown variant `last`, expected `append` or `latest`");
    has("messages: { Trades: { symbol: '' } }", "symbol: the name of a column");
    has("messages: { Trades: { columns: [price] } }", "columns: a map of fields and their columns");
    has("messages: { Trades: 1 }", "messages: Trades: {table, mode, symbol, columns}");
    has("messages: [Trades]", "messages: a map of message names to {table, mode}");
    has("messages: {}", "messages: a map of message names to {table, mode}");
    has("file: '', messages: { Trades: {} }", "file: a .duckdb file, e.g. data/trades.duckdb");
    has("messages: { Trades: {} }, fullDisruptorReport: true", "fullDisruptorReport is not there yet");
    has("messages: { Trades: {} }, other: 1", "unknown field `other`");
    has("create: true", "messages: the names to write");
    let mut engine = Engine::new(registry());
    let no_thread = "nodes: [{ name: d, type: DuckDbPublisher, params: { messages: { Trades: {} } } }]";
    let error = engine.configure(&parse_yaml(no_thread, "test.yaml").unwrap()).unwrap_err().to_string();
    assert!(error.contains("a DuckDbPublisher writes from a thread of its own"), "{error}");
}

// A file: its tables are in the engine's database too, under the name of the file; they last. The schema of a table is
// created in it; a file that the database has already is taken as it is.
#[test]
fn file() {
    let dir = std::env::temp_dir().join(format!("nodenative-duckpub-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("trades.duckdb");
    let params = format!(
        "file: '{}', messages: {{ Trades: {{ table: md.trades }}, Positions: {{ mode: latest }} }}",
        file.display()
    );
    {
        let mut f = Fixture::new(&params);
        f.source().trade(Some("A"), &trade(1));
        f.source().position(Some("A"), &trade(1));
        f.wait(|counts| counts.written == 2);
        assert_eq!(f.rows("SELECT symbol, id FROM trades.md.trades"), ["A|1"]);
    }
    let mut f = Fixture::configured(&params);
    f.sql(&format!("ATTACH '{}' AS trades", file.display()));
    f.engine.start().unwrap();
    f.source().trade(Some("B"), &trade(2));
    f.source().position(Some("A"), &trade(2));
    f.wait(|counts| counts.written == 2);
    assert_eq!(f.rows("SELECT symbol, id FROM trades.md.trades ORDER BY id"), ["A|1", "B|2"]);
    assert_eq!(f.rows("SELECT symbol, id FROM trades.positions"), ["A|2"]);
    drop(f);
    // A file that DuckDB can't open
    let error = start_error(&format!("file: '{}', messages: {{ Trades: {{}} }}", dir.display()), "");
    assert!(error.contains(&format!("file {}: ", dir.display())), "{error}");
    let _ = std::fs::remove_dir_all(&dir);
}

// Paths: a field of the symbol that a field names, the elements of an array of the message
#[test]
fn paths() {
    let mut f = Fixture::configured(
        "messages: { Baskets: { columns: { flow.max_qty: max_qty, 'legs[].qty': qtys, 'legs[1].qty': second } } }",
    );
    f.engine.start().unwrap();
    let flows = f.engine.symbol_table::<FlowSym>().unwrap();
    let f1 = flows.get_index(&FlowSym { h: MainSymbol::new("F1").unwrap(), max_qty: 500 }).unwrap();
    f.source().basket("A", 1, f1, &[10, 20]);
    f.source().basket("B", 2, SymbolId::UNDEFINED, &[]);
    f.wait(|counts| counts.written == 2);
    assert_eq!(
        f.rows("SELECT column_name, column_type FROM (DESCRIBE baskets)"),
        ["symbol|VARCHAR", "id|UBIGINT", "flow|VARCHAR", "max_qty|BIGINT", "qtys|VARCHAR", "second|BIGINT"]
    );
    assert_eq!(
        f.rows("SELECT * FROM baskets ORDER BY id"),
        ["A|1|F1|500|[10,20]|20", "B|2|null|null|[]|null"]
    );
}

// A batch goes in chunks of 2048 rows, and fails whole: from a value out of range in its second chunk too
#[test]
fn chunks_of_a_batch() {
    let mut f = Fixture::configured("messages: { Trades: {} }, create: false");
    f.sql(&trades_table("trades", &[("id", "UINTEGER")]));
    f.engine.start().unwrap();
    f.batch(|source| {
        for id in 1..=3000 {
            source.trade(Some("A"), &trade(if id == 2500 { 5_000_000_000 } else { id }));
        }
    });
    f.wait(|counts| counts.failed == 3000);
    f.batch(|source| {
        for id in 1..=3000 {
            source.trade(Some(if id % 2 == 0 { "A" } else { "B" }), &trade(id));
        }
    });
    let counts = f.wait(|counts| counts.written == 3000);
    assert_eq!(counts.commits, 1);
    assert_eq!(
        f.rows("SELECT count(*), sum(id), count(DISTINCT note), max(symbol) FROM trades"),
        ["3000|4501500|3000|B"]
    );
}

// The stop writes what waits in the ring
#[test]
fn stop_writes_what_waits() {
    let mut f = Fixture::new("messages: { Trades: {} }");
    for id in 1..=1000 {
        f.source().trade(Some("A"), &trade(id));
    }
    f.engine.stop().unwrap();
    assert_eq!(f.rows("SELECT count(*), sum(id) FROM trades"), ["1000|500500"]);
}

/// An engine of a source of IDs without a table of symbols, and a publisher of `params` alone on its thread
fn id_engine(registry: Registry, params: &str) -> Engine {
    let mut engine = Engine::new(registry);
    let text = format!(
        "threads: [{{ name: db }}]
nodes:
  - {{ name: source, type: IdSource }}
  - {{ name: toDuck, type: DuckDbPublisher, thread: db, params: {{ {params} }} }}"
    );
    engine.configure(&parse_yaml(&text, "test.yaml").unwrap()).unwrap();
    engine
}

fn id_registry() -> Registry {
    let mut registry = Registry::new();
    registry.add_message::<TradeMsg>().unwrap().add_node::<IdSource>("IdSource").unwrap();
    registry
}

// Without a table of symbols, a symbol is its ID; a registry without DuckDB's database can't start the node
#[test]
fn symbols_and_databases() {
    let mut registry = id_registry();
    nodenative_duckdb::add_to(&mut registry).unwrap();
    let mut f = Fixture { engine: id_engine(registry, "messages: { Trades: {} }") };
    f.engine.start().unwrap();
    let source: Rc<IdSource> = f.engine.node("source").unwrap();
    source.trades.publish(SymbolId(7), &trade(1)).unwrap();
    f.wait(|counts| counts.written == 1);
    assert_eq!(f.rows("SELECT symbol, id FROM trades"), ["7|1"]);

    let mut registry = id_registry();
    registry.add_node::<DuckDbPublisher>("DuckDbPublisher").unwrap();
    let error = id_engine(registry, "messages: { Trades: {} }").start().unwrap_err().to_string();
    assert!(error.contains("node toDuck, pre_start_receive: SQL and Parquet need DuckDB"), "{error}");
}

// latest: the record of a symbol by its ID below the capacity of the table, else in a map. Without a table an ID can
// be any number, and a vector of that length doesn't fit in memory.
#[test]
fn latest_of_any_id() {
    let mut registry = id_registry();
    nodenative_duckdb::add_to(&mut registry).unwrap();
    let mut f = Fixture { engine: id_engine(registry, "messages: { Trades: { mode: latest } }") };
    f.engine.start().unwrap();
    let source: Rc<IdSource> = f.engine.node("source").unwrap();
    // The largest first: a vector of that length fails at once, without filling the memory
    for (symbol, id) in [(u64::MAX - 1, 1), (1 << 40, 2), (7, 3)] {
        source.trades.publish(SymbolId(symbol), &trade(id)).unwrap();
    }
    f.wait(|counts| counts.written == 3);
    for (symbol, id) in [(1 << 40, 4), (u64::MAX - 1, 5)] {
        source.trades.publish(SymbolId(symbol), &trade(id)).unwrap();
    }
    f.wait(|counts| counts.written == 5);
    let rows = f.rows("SELECT symbol, id FROM trades ORDER BY id");
    assert_eq!(rows, ["7|3", "1099511627776|4", "18446744073709551614|5"]);
    drop(f);

    // An ID beyond the table: no name, its number
    let mut f = Fixture::new("messages: { Positions: { mode: latest } }");
    f.source().positions.publish(SymbolIdOf::new(SymbolId(u64::MAX - 1)), &trade(1)).unwrap();
    f.source().position(Some("A"), &trade(2));
    f.wait(|counts| counts.written == 2);
    assert_eq!(f.rows("SELECT symbol, id FROM positions ORDER BY id"), ["18446744073709551614|1", "A|2"]);
}

fn counts_of(counters: &DuckDbCounters) -> Counts {
    let written = counters.written();
    Counts {
        written,
        commits: counters.commits(),
        failed: counters.failed(),
        dropped: counters.dropped(),
        files: counters.files(),
        file_errors: counters.file_errors(),
    }
}

/// A folder of its own for the files of a test, removed with it
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("nodenative-duckfiles-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    /// Its path in a config or a query: `/` between folders
    fn text(&self) -> String {
        self.0.to_string_lossy().replace('\\', "/")
    }

    /// The files under it, by their paths from it, sorted
    fn files(&self) -> Vec<String> {
        fn walk(dir: &Path, root: &Path, files: &mut Vec<String>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walk(&path, root, files);
                } else {
                    files.push(path.strip_prefix(root).unwrap().to_string_lossy().replace('\\', "/"));
                }
            }
        }
        let mut files = Vec::new();
        walk(&self.0, &self.0, &mut files);
        files.sort();
        files
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Today in UTC: `2026-12-28`
fn today() -> String {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as i64;
    format_timestamp(now)[..10].to_owned()
}

// Files by rows: a batch rolls whole, the table empties into the file, and the stop writes the last one
#[test]
fn files_by_rows() {
    let dir = TempDir::new("rows");
    {
        let params =
            "messages: { Trades: {} }, files: { path: 'DIR/{table}/{date}-{time}.parquet', rows: 20 }";
        let mut f = Fixture::new(&params.replace("DIR", &dir.text()));
        f.batch(|source| {
            for id in 1..=25 {
                source.trade(Some("A"), &trade(id));
            }
        });
        f.wait(|counts| counts.files == 1);
        assert_eq!(f.rows("SELECT count(*) FROM trades"), ["0"]);
        for id in 26..=28 {
            f.source().trade(Some("B"), &trade(id));
        }
        let counts = f.wait(|counts| counts.written == 28);
        assert_eq!(counts.files, 1, "3 rows wait for 20");
        assert_eq!(f.rows("SELECT count(*) FROM trades"), ["3"]);
        let counters = f.counters();
        f.engine.stop().unwrap();
        assert_eq!((counters.files(), counters.file_errors()), (2, 0));
        assert_eq!(f.rows("SELECT count(*) FROM trades"), ["0"]);
    }
    let files = dir.files();
    assert_eq!(files.len(), 2, "{files:?}");
    for file in &files {
        // trades/2026-12-28-205812.parquet, or -1 before .parquet if the second is that of the first file
        let name = file.strip_prefix("trades/").and_then(|name| name.strip_suffix(".parquet")).unwrap_or("");
        let name = name.strip_suffix("-1").unwrap_or(name);
        let (date, time) = name.split_at(name.len().min(10));
        let digits = |text: &str| text.bytes().all(|byte| byte.is_ascii_digit());
        let shape = date.len() == 10 && date.as_bytes()[4] == b'-' && date.as_bytes()[7] == b'-';
        assert!(shape && time.len() == 7 && time.starts_with('-') && digits(&time[1..]), "{file}");
    }
    // A duration as its nanoseconds: Parquet's INTERVAL has milliseconds, and none below 0
    let reader = Fixture::new("messages: { Trades: {} }");
    let sql = "SELECT count(*), sum(id), min(time), max(note), min(age), typeof(min(age)) \
               FROM read_parquet('DIR/trades/*.parquet')";
    assert_eq!(
        reader.rows(&sql.replace("DIR", &dir.text())),
        ["28|406|2025-12-20T10:00:00.123457001Z|it's #9|-42000000|BIGINT"]
    );
}

// Files by time: at the end of each period, append empties its table, latest writes all its rows when some changed;
// a name that is taken gets -1, -2...
#[test]
fn files_every_period() {
    let dir = TempDir::new("every");
    let params = "messages: { Trades: {}, Positions: { mode: latest } }, \
                  files: { path: 'DIR/{table}.csv', every: 600ms }";
    let mut f = Fixture::new(&params.replace("DIR", &dir.text()));
    // Written together: in the files of one period
    f.batch(|source| {
        source.trade(Some("A"), &trade(1));
        source.position(Some("A"), &trade(1));
        source.position(Some("B"), &trade(2));
    });
    f.wait(|counts| counts.files == 2);
    f.source().position(Some("A"), &trade(3)); // at the start of the next period: in a file at its end
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(f.counts().files, 2);
    assert_eq!(f.rows("SELECT count(*) FROM trades"), ["0"]);
    assert_eq!(f.rows("SELECT count(*) FROM positions"), ["2"]);
    f.wait(|counts| counts.files == 3);
    std::thread::sleep(Duration::from_millis(1300)); // two periods without a change: no file
    assert_eq!(f.counts().files, 3);
    assert_eq!(dir.files(), ["positions-1.csv", "positions.csv", "trades.csv"]);
    let read = |file: &str, columns: &str| {
        f.rows(&format!("SELECT {columns} FROM read_csv('{}/{file}') ORDER BY symbol", dir.text()))
    };
    assert_eq!(read("positions-1.csv", "symbol, id"), ["A|3", "B|2"]);
    assert_eq!(read("positions.csv", "symbol, id"), ["A|1", "B|2"]);
    assert_eq!(read("trades.csv", "symbol, id, \"inner.y\""), ["A|1|-1"]);
    // The text of an interval, the nanoseconds of a time
    let text = std::fs::read_to_string(dir.0.join("trades.csv")).unwrap();
    assert!(text.contains(",2025-12-20 10:00:00.123457001,-00:00:00.0015,"), "{text}");
}

// A file of a period waits for its end, and is named by its start, in UTC
#[test]
fn files_of_a_period() {
    let dir = TempDir::new("period");
    let params = "messages: { Trades: {}, Positions: { mode: latest } }, \
                  files: { path: 'DIR/{table}-{date}-{time}.parquet', every: 1d }";
    let mut f = Fixture::new(&params.replace("DIR", &dir.text()));
    f.source().trade(Some("A"), &trade(1));
    f.source().position(Some("A"), &trade(1));
    f.wait(|counts| counts.written == 2);
    std::thread::sleep(Duration::from_millis(1100)); // its ticks: a second at most
    let counters = f.counters();
    assert_eq!(counters.files(), 0);
    f.engine.stop().unwrap();
    assert_eq!(counters.files(), 2);
    let today = today();
    assert_eq!(
        dir.files(),
        [format!("positions-{today}-000000.parquet"), format!("trades-{today}-000000.parquet")]
    );
}

// JSON, a row per line; a roll that fails is undone: its rows wait for the next one
#[test]
fn files_that_fail() {
    let dir = TempDir::new("fail");
    std::fs::create_dir(dir.0.join("trades.jsonl.tmp")).unwrap(); // COPY can't write it
    let mut f = Fixture::new(&format!(
        "messages: {{ Trades: {{}} }}, files: {{ path: '{}/{{table}}.jsonl', rows: 2 }}",
        dir.text()
    ));
    f.source().trade(Some("A"), &trade(1));
    f.source().trade(Some("A"), &trade(2));
    let counts = f.wait(|counts| counts.file_errors == 1);
    assert_eq!(counts.files, 0);
    assert_eq!(f.rows("SELECT count(*) FROM trades"), ["2"], "not deleted");
    std::fs::remove_dir(dir.0.join("trades.jsonl.tmp")).unwrap();
    f.source().trade(Some("B"), &trade(3));
    let counts = f.wait(|counts| counts.files == 1);
    assert_eq!(counts.file_errors, 1);
    assert_eq!(f.rows("SELECT count(*) FROM trades"), ["0"]);
    assert_eq!(dir.files(), ["trades.jsonl"]);
    let sql = format!("SELECT symbol, id, note FROM read_json('{}/trades.jsonl') ORDER BY id", dir.text());
    assert_eq!(f.rows(&sql), ["A|1|it's #1", "A|2|it's #2", "B|3|it's #3"]);
    // An object per line
    let text = std::fs::read_to_string(dir.0.join("trades.jsonl")).unwrap();
    assert_eq!(text.lines().filter(|line| line.starts_with('{') && line.ends_with('}')).count(), 3, "{text}");
    assert!(text.contains(r#""time":"2025-12-20 10:00:00.123457001","age":"-00:00:00.0015""#), "{text}");
}

// A roll that fails after its COPY, at the DELETE: the file.tmp is removed, and the rows wait in the table
#[test]
fn files_that_fail_after_the_copy() {
    let dir = TempDir::new("delete");
    let mut f = Fixture::configured(&format!(
        "messages: {{ Trades: {{}} }}, create: false, files: {{ path: '{}/{{table}}.csv', rows: 3 }}",
        dir.text()
    ));
    f.sql(&trades_table("trades", &[("id", "UBIGINT PRIMARY KEY")]));
    f.sql("CREATE TABLE refs (id UBIGINT REFERENCES trades (id))");
    f.engine.start().unwrap();
    f.source().trade(Some("A"), &trade(1));
    f.source().trade(Some("A"), &trade(2));
    f.wait(|counts| counts.written == 2);
    f.sql("INSERT INTO refs VALUES (1)"); // the DELETE of trade 1 fails
    f.source().trade(Some("B"), &trade(3));
    let counts = f.wait(|counts| counts.file_errors == 1);
    assert_eq!(counts.files, 0);
    assert_eq!(dir.files(), Vec::<String>::new(), "the file of the COPY removed");
    assert_eq!(f.rows("SELECT count(*) FROM trades"), ["3"]);
    f.sql("DELETE FROM refs");
    f.source().trade(Some("B"), &trade(4));
    f.wait(|counts| counts.files == 1);
    assert_eq!(dir.files(), ["trades.csv"]);
    let sql = format!("SELECT count(*), sum(id) FROM read_csv('{}/trades.csv')", dir.text());
    assert_eq!(f.rows(&sql), ["4|10"]);
}

// The node alone on its thread, which sleeps: it wakes at the end of the period for the file
#[test]
fn files_wake_the_thread() {
    let dir = TempDir::new("wake");
    let mut registry = id_registry();
    nodenative_duckdb::add_to(&mut registry).unwrap();
    let params = format!(
        "messages: {{ Trades: {{}} }}, files: {{ path: '{}/{{table}}.csv', every: 300ms }}",
        dir.text()
    );
    let mut f = Fixture { engine: id_engine(registry, &params) };
    f.engine.start().unwrap();
    let source: Rc<IdSource> = f.engine.node("source").unwrap();
    source.trades.publish(SymbolId(7), &trade(1)).unwrap();
    f.wait(|counts| counts.files == 1);
    assert_eq!(dir.files(), ["trades.csv"]);
}

// In a .duckdb file, the rows that an earlier run couldn't roll go into the next file
#[test]
fn files_of_an_earlier_run() {
    let dir = TempDir::new("earlier");
    let params = "file: 'DIR/store.duckdb', messages: { Trades: {} }, \
                  files: { path: 'DIR/out/{table}.parquet', format: parquet }";
    let params = params.replace("DIR", &dir.text());
    std::fs::create_dir_all(dir.0.join("out/trades.parquet.tmp")).unwrap();
    {
        let mut f = Fixture::new(&params);
        f.source().trade(Some("A"), &trade(1));
        f.source().trade(Some("A"), &trade(2));
        f.wait(|counts| counts.written == 2);
        let counters = f.counters();
        f.engine.stop().unwrap();
        assert_eq!((counters.files(), counters.file_errors()), (0, 1));
    }
    std::fs::remove_dir(dir.0.join("out/trades.parquet.tmp")).unwrap();
    let mut f = Fixture::new(&params); // nothing new
    let counters = f.counters();
    f.engine.stop().unwrap();
    assert_eq!(counters.files(), 1);
    let sql = format!("SELECT count(*), sum(id) FROM read_parquet('{}/out/trades.parquet')", dir.text());
    assert_eq!(f.rows(&sql), ["2|3"]);
}

#[test]
fn files_errors() {
    let error = |files: &str, messages: &str| {
        config(&format!("messages: {{ {messages} }}, files: {files}"), "test.yaml")
            .err()
            .unwrap_or_else(|| "no error".into())
    };
    let has = |files: &str, part: &str| {
        let error = error(files, "Trades: {}");
        assert!(error.contains(part), "{part}: {error}");
    };
    has("{ every: 1h }", "files: {format, path, every, rows}");
    has("[a.csv]", "files: {format, path, every, rows}");
    has("{ path: a.csv, size: 1 }", "files: unknown key size (format, path, every, rows)");
    has("{ path: '{table}-{hour}.csv' }", "files: path: unknown {hour}: {table}, {date} or {time}");
    has("{ path: '{table}.txt' }", "files: format: parquet, csv or json, or a path that ends with one");
    has("{ path: '{table}.csv', format: xml }", "files: format: parquet, csv or json");
    has("{ path: '{table}.csv', format: jsonl }", "files: format: parquet, csv or json");
    has("{ path: '{table}.csv', every: 0 }", "files: every: a duration, e.g. 1h");
    has("{ path: '{table}.csv', every: 0s }", "files: every: a duration, e.g. 1h");
    has("{ path: '{table}.csv', every: 1x }", "files: every: a duration, e.g. 1h");
    has("{ path: '{table}.csv', rows: 0 }", "files: rows: 1 or more");
    has("{ path: '{table}.csv', rows: -1 }", "files: rows: 1 or more");
    let two = error("{ path: 'all-{date}.csv' }", "Trades: {}, Positions: {}");
    assert!(two.contains("files: path: {table} in it, for the files of each table"), "{two}");
    assert_eq!(error("{ path: 'all-{date}.csv' }", "Trades: {}"), "no error", "one table");
    assert_eq!(error("{ path: 'all.ndjson' }", "Trades: {}"), "no error");
    assert_eq!(
        error("{ path: '{table}/{date}/{time}.out', format: json, every: 1d, rows: 10 }", "Trades: {}"),
        "no error"
    );
    // The place of the value: the node is the last line of the config
    let params = "messages: { Trades: {} }, files: { path: '{table.csv' }";
    let text = config_text(params);
    let (line, column) =
        (text.lines().count(), text.lines().last().unwrap().find("'{table.csv'").unwrap() + 1);
    let expected = format!("node toDuck, new: test.yaml:{line}:{column}: files: path: a {{ without }}");
    assert_eq!(config(params, "test.yaml").err().unwrap(), expected);
}
