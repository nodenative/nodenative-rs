//! The JSON Schema of the config, doc/engine.schema.json: the configs it takes run, and the engine refuses what it
//! refuses. `--schema FILE` of the main.

use std::path::{Path, PathBuf};

use clap::Parser;
use nodenative::config::{Kind, Value, load, validate};
use nodenative::{
    Args, Flex, MainSymbol, NoSymbol, Node, NodeContext, NodeResult, Registry, element, load_config, message,
    run_with, symbol,
};

#[element]
struct Coupon {
    amount: i64,
}

#[symbol("schema.Bond", version = 1, arrays(coupons: Coupon))]
struct BondSym {
    #[parent]
    h: MainSymbol,
    maturity: i64,
}

#[symbol("schema.Venue", version = 1)]
struct VenueSym {
    #[parent]
    h: MainSymbol,
    lot: u32,
    _pad0: u32,
}

#[element]
struct Level {
    price: i64,
}

#[message("schema.Book", version = 1, arrays(levels: Level))]
struct BookMsg {
    seq: u64,
}

#[message("schema.Status", version = 1)]
struct StatusMsg {
    open: u64,
}

/// Publishes books and statuses, by the roles `book` and `out`, and subscribes to statuses by the role `status`
struct BookNode;

impl Node for BookNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.publisher::<Flex<BookMsg>, Flex<BondSym>>(&ctx.publish_name("book", "Books")?, &[8])?;
        ctx.publisher::<StatusMsg, NoSymbol>(&ctx.publish_name("out", "Status")?, &[])?;
        ctx.subscribe::<_, NoSymbol>(
            &ctx.subscribe_name("status", "Status")?,
            |_: &Self, _, _: &StatusMsg| {},
        )?;
        Ok(Self)
    }
}

/// Does nothing
struct Idle;

impl Node for Idle {
    fn new(_: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        Ok(Self)
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry.add_symbol::<Flex<BondSym>>().unwrap().add_symbol::<VenueSym>().unwrap();
    registry.add_message::<Flex<BookMsg>>().unwrap().add_message::<StatusMsg>().unwrap();
    registry.add_node::<BookNode>("BookNode").unwrap().add_node::<Idle>("Idle").unwrap();
    registry
}

/// The schema of the engine, in doc/
fn schema() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../doc/engine.schema.json")
}

/// A folder of its own for each test, with the files given
fn folder(test: &str, files: &[(&str, &str)]) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("schema").join(test);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    for (name, text) in files {
        std::fs::write(dir.join(name), text).unwrap();
    }
    dir
}

fn args(config: PathBuf, schema: Option<PathBuf>) -> Args {
    Args { config, instance: Some("test".into()), vars: Vec::new(), schema, check: true }
}

#[test]
fn the_examples_match() {
    let examples = Path::new(env!("CARGO_MANIFEST_DIR")).join("../nodenative/examples/engine");
    for file in ["engine.yaml", "engine.jsonc"] {
        load_config(&args(examples.join(file), Some(schema()))).unwrap();
    }
}

/// A config with every key that the schema has
const EVERY_KEY: &str = r#"
$schema: ../../../../doc/engine.schema.json
vars: { venue: XLON, depth: 5, on: true, ratio: 1.5 }
logging:
  level: info
  levels: { nodenative_engine::thread: warn, nodenative_engine: warning, other: off }
shm: { dir: "${var:shm}" }
tables:
  - { name: venues, rows: [{ name: XLON, size: 100 }], columns: { lot: size }, types: { lot: int } }
  - { name: csv, csv: ref.csv, delimiter: ";", types: { a: float } }
  - { name: json, json: ref.json }
symbols:
  - { type: schema.Venue, capacity: 8, version: 1, table: venues }
  - { type: schema.Bond, capacity: 16, maxDims: { coupons: 4 } }
messages:
  - { name: Books, type: schema.Book, version: 1, capacity: [8], symbols: schema.Bond }
  - { name: Status, type: schema.Status, capacity: {}, symbols: none }
threads:
  - { name: books, wait: spin }
  - { name: io, wait: sleep, interval: 1ms }
  - { name: pinned, wait: yield, cpu: 0 }
latency: { interval: 1s, thread: latency, message: Latency, startOffset: 0ns, bucketSize: 32ns, bucketCount: 4096 }
nodes:
  - name: book-${arg:instance}
    type: BookNode
    thread: books
    enabled: true
    params: { depth: "${var:depth}" }
    publish: { book: Books, out: Status }
    subscribe: { status: Status }
  - { type: Idle, thread: 1 }
  - { name: off, type: Idle, enabled: false }
"#;

#[test]
fn every_key_of_the_schema() {
    let files = [("engine.yaml", EVERY_KEY), ("ref.csv", "a;b\n1.5;x\n"), ("ref.json", "[{\"a\": 1}]")];
    let dir = folder("every_key", &files);
    let mut args = args(dir.join("engine.yaml"), Some(schema()));
    // A folder of the test's own for the shared memory
    args.vars.push(("shm".into(), dir.display().to_string()));
    run_with(registry(), &args).unwrap();
    let mut keys = Vec::new();
    properties(&load(schema()).unwrap(), &mut keys);
    let missing: Vec<_> = keys.iter().filter(|key| !EVERY_KEY.contains(&format!("{key}:"))).collect();
    assert!(missing.is_empty(), "keys of the schema that the config doesn't have: {missing:?}");
}

/// The keys of every `properties` of a schema
fn properties(schema: &Value, keys: &mut Vec<String>) {
    match &schema.kind {
        Kind::Map(entries) => {
            for entry in entries {
                if let ("properties", Kind::Map(properties)) = (entry.key.as_str(), &entry.value.kind) {
                    keys.extend(properties.iter().map(|property| property.key.clone()));
                }
                properties(&entry.value, keys);
            }
        }
        Kind::List(items) => items.iter().for_each(|item| properties(item, keys)),
        _ => {}
    }
}

/// What only the schema refuses: a table without room for a symbol, which C++ takes too
const STRICTER: [&str; 1] = ["symbols: [{ type: schema.Venue, capacity: 0 }]"];

#[test]
fn what_the_schema_refuses_the_engine_refuses() {
    let mut wrong = Vec::new();
    for (config, path) in [
        ("shm: 5", "/shm"),
        ("shm: { dirr: a }", "/shm/dirr"),
        ("shm: { dir: 5 }", "/shm/dir"),
        ("nodes: [{ type: BookNode, tread: books }]", "/nodes/0/tread"),
        ("nodes: [{ name: book }]", "/nodes/0"),
        ("nodes: [{ type: BookNode, enabled: 1 }]", "/nodes/0/enabled"),
        ("nodes: [{ type: BookNode, thread: -1 }]", "/nodes/0/thread"),
        ("nodes: [{ type: BookNode, publish: [Books] }]", "/nodes/0/publish"),
        ("nodes: [{ type: BookNode, publish: { book: '' } }]", "/nodes/0/publish/book"),
        ("threads: [{ name: t, wait: busy }]", "/threads/0/wait"),
        ("threads: [{ name: t, io: busy }]", "/threads/0/io"),
        ("threads: [{ wait: spin }]", "/threads/0"),
        ("threads: [{ name: t, cpu: -1 }]", "/threads/0/cpu"),
        ("logging: { level: notice }", "/logging/level"),
        ("logging: { file: engine.log }", "/logging/file"),
        ("symbols: [{ type: schema.Venue }]", "/symbols/0"),
        ("symbols: [{ type: schema.Venue, capacity: 0 }]", "/symbols/0/capacity"),
        ("symbols: [{ type: schema.Bond, capacity: 4, maxDims: { coupons: 0 } }]", "/symbols/0/maxDims"),
        ("symbols: [{ type: schema.Venue, capacity: 4, version: 0 }]", "/symbols/0/version"),
        ("messages: [{ name: Books }]", "/messages/0"),
        ("messages: [{ name: Books, type: schema.Book, capacity: [0] }]", "/messages/0/capacity"),
        ("messages: [{ name: Books, type: schema.Book, symbol: none }]", "/messages/0/symbol"),
        ("latency: { bucketCount: 0 }", "/latency/bucketCount"),
        ("latency: { buckets: 1 }", "/latency/buckets"),
        ("tables: [{ csv: ref.csv }]", "/tables/0"),
        ("tables: [{ name: t, rows: [{ a: 1 }], types: { a: decimal } }]", "/tables/0/types/a"),
        ("vars: { list: [1] }", "/vars/list"),
    ] {
        let dir = folder("refused", &[("engine.yaml", config), ("ref.csv", "a\n1\n")]);
        let file = dir.join("engine.yaml");
        let why = validate(&load(&file).unwrap(), &load(schema()).unwrap()).map_err(|e| e.to_string());
        let refused =
            why.as_ref().is_err_and(|why| why.contains(&format!("doesn't match the schema at {path}: ")));
        let engine = run_with(registry(), &args(file, None)).is_err();
        if !(refused && engine == !STRICTER.contains(&config)) {
            wrong.push(format!("{config}: schema {why:?}, the engine refused: {engine}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn load_config_checks_the_schema() {
    let schema = "properties: { nodes: { items: { properties: { params: \
                  { properties: { n: { type: integer } } } } } } }";
    // After the interpolation: ${var:n} alone is an integer
    let config = "vars: { n: 5, s: x }\nnodes:\n  - { type: A, params: { n: \"${var:n}\" } }\n";
    let dir = folder("load_config", &[("engine.yaml", config), ("schema.yaml", schema)]);
    let (file, schema) = (dir.join("engine.yaml"), Some(dir.join("schema.yaml")));
    load_config(&args(file.clone(), schema.clone())).unwrap();
    let mut wrong = args(file.clone(), schema.clone());
    wrong.vars.push(("n".into(), "five".into()));
    let why = load_config(&wrong).unwrap_err().to_string();
    let column = config.lines().nth(2).unwrap().find("\"${var:n}\"").unwrap() + 1;
    let at = format!("{}:3:{column}", file.display());
    assert_eq!(
        why,
        format!("{at}: doesn't match the schema at /nodes/0/params/n: \"five\" is not of type \"integer\"")
    );
    // Without --schema, nothing is checked
    load_config(&args(file.clone(), None)).unwrap();
    // A schema that isn't there
    let why = load_config(&args(file, Some(dir.join("none.json")))).unwrap_err().to_string();
    assert!(why.starts_with(&format!("{}: can't read the file", dir.join("none.json").display())), "{why}");
}

#[test]
fn the_command_line() {
    let args =
        Args::try_parse_from(["engine", "-c", "engine.yaml", "--schema", "engine.schema.json"]).unwrap();
    assert_eq!(args.schema, Some(PathBuf::from("engine.schema.json")));
    assert_eq!(Args::try_parse_from(["engine", "-c", "engine.yaml"]).unwrap().schema, None);
}
