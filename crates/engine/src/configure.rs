//! The sections of the config. See `doc/config.md`.

use std::collections::BTreeMap;
use std::path::PathBuf;

use nodenative_config::{ConfigError, Kind, Value};
use nodenative_core::table::add_symbols;
use nodenative_core::{MsgSymbols, RecordInfo};
use serde::Deserialize;
use serde::de::IgnoredAny;
use tracing::warn;

use crate::engine::Engine;
use crate::error::EngineError;
use crate::latency::ConfigDuration;
use crate::node::NodeInfo;
use crate::thread::Wait;
use crate::{disruptor, latency, lvc, symbol_subscriber};

/// The keys of the config. The sections are read from the `Value`, which knows where they are.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Sections {
    #[serde(rename = "$schema")]
    _schema: Option<IgnoredAny>,
    #[serde(rename = "vars")]
    _vars: Option<IgnoredAny>,
    #[serde(rename = "logging")]
    _logging: Option<IgnoredAny>,
    #[serde(rename = "shm")]
    _shm: Option<IgnoredAny>,
    #[serde(rename = "tables")]
    _tables: Option<IgnoredAny>,
    #[serde(rename = "symbols")]
    _symbols: Option<IgnoredAny>,
    #[serde(rename = "messages")]
    _messages: Option<IgnoredAny>,
    #[serde(rename = "threads")]
    _threads: Option<IgnoredAny>,
    #[serde(rename = "nodes")]
    _nodes: Option<IgnoredAny>,
    #[serde(rename = "latency")]
    _latency: Option<IgnoredAny>,
}

/// `shm: { dir: ... }`
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ShmEntry {
    dir: Option<PathBuf>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ThreadEntry {
    name: String,
    #[serde(default)]
    wait: Wait,
    cpu: Option<usize>,
    interval: Option<ConfigDuration>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SymbolEntry {
    #[serde(rename = "type")]
    type_name: String,
    capacity: u64,
    #[serde(rename = "maxDims")]
    _max_dims: Option<IgnoredAny>,
    version: Option<u32>,
    /// A table of the config: a symbol for each row
    table: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MessageEntry {
    name: String,
    #[serde(rename = "type")]
    type_name: String,
    #[serde(rename = "capacity")]
    _capacity: Option<IgnoredAny>,
    version: Option<u32>,
    /// The symbol type of the messages, or `none`
    symbols: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NodeEntry {
    name: Option<String>,
    #[serde(rename = "type")]
    type_name: String,
    #[serde(rename = "thread")]
    _thread: Option<IgnoredAny>,
    enabled: Option<bool>,
    #[serde(rename = "params")]
    _params: Option<IgnoredAny>,
    #[serde(rename = "publish")]
    _publish: Option<IgnoredAny>,
    #[serde(rename = "subscribe")]
    _subscribe: Option<IgnoredAny>,
}

/// Gives an error the location of the value it is about
fn at(value: Option<&Value>, error: impl Into<EngineError>) -> EngineError {
    match (error.into(), value) {
        // Has its own, or names the node
        (error @ (EngineError::Config(_) | EngineError::Node { .. }), _) | (error, None) => error,
        (error, Some(value)) => value.error(error.to_string()).into(),
    }
}

/// The capacities of the arrays of a type: a list in the order of the arrays, or a map by array name
fn capacities(value: Option<&Value>, info: &RecordInfo) -> Result<Vec<u32>, ConfigError> {
    let Some(value) = value else { return Ok(Vec::new()) };
    if !matches!(value.kind, Kind::Map(_)) {
        let list: Vec<u32> = value.to()?;
        if list.len() != info.arrays.len() {
            let (arrays, given) = (info.arrays.len(), list.len());
            return Err(value.error(format!("{} has {arrays} arrays, {given} capacities given", info.name)));
        }
        return Ok(list);
    }
    let map: BTreeMap<String, u32> = value.to()?;
    if let Some(unknown) = map.keys().find(|key| !info.arrays.iter().any(|array| array.name == **key)) {
        let names: Vec<_> = info.arrays.iter().map(|array| array.name).collect();
        let at = value.get(unknown).unwrap_or(value);
        return Err(at.error(format!("{} has no array {unknown}, only: {}", info.name, names.join(", "))));
    }
    let capacity = |name: &str| map.get(name).copied().filter(|&capacity| capacity > 0);
    let missing = |name: &str| value.error(format!("no capacity for the array {name}"));
    info.arrays.iter().map(|array| capacity(array.name).ok_or_else(|| missing(array.name))).collect()
}

fn section<'a>(config: &'a Value, key: &str) -> Result<&'a [Value], ConfigError> {
    config.get(key).map_or(Ok(&[]), Value::items)
}

pub(crate) fn configure(engine: &mut Engine, config: &Value) -> Result<(), EngineError> {
    config.to::<Sections>()?;
    if let Some(value) = config.get("shm") {
        // true, or a map: { dir: /dev/shm }
        let dir = match &value.kind {
            Kind::Bool(false) => None,
            Kind::Bool(true) => Some(None),
            Kind::Map(_) => Some(value.to::<ShmEntry>()?.dir),
            _ => return Err(value.error("shm: true, false or { dir: DIR }").into()),
        };
        if let Some(dir) = dir {
            engine.share_memory(dir.as_deref()).map_err(|e| at(Some(value), e))?;
        }
    }
    for value in section(config, "tables")? {
        engine.load_table(value)?;
    }
    for value in section(config, "symbols")? {
        let entry: SymbolEntry = value.to()?;
        let info = engine.registry().symbol(&entry.type_name, entry.version);
        let info = info.map_err(|e| at(value.get("type"), e))?;
        let max_dims = capacities(value.get("maxDims"), info)?;
        let added = engine.add_symbol_table(&entry.type_name, entry.capacity, &max_dims, entry.version);
        let store = added.map_err(|e| at(Some(value), e))?;
        if let Some(name) = &entry.table {
            let table = engine.table(name).map_err(|e| at(value.get("table"), e))?;
            // Its SymbolIdOf fields name symbols of the tables before it, by their text
            add_symbols(&store, &table, Some(&*engine.shared)).map_err(|e| at(value.get("table"), e))?;
        }
    }
    for value in section(config, "messages")? {
        let entry: MessageEntry = value.to()?;
        let info = engine.registry().message(&entry.type_name, entry.version);
        let info = info.map_err(|e| at(value.get("type"), e))?;
        let capacities = capacities(value.get("capacity"), info)?;
        let added = engine.add_message(&entry.name, &entry.type_name, &capacities, entry.version);
        added.map_err(|e| at(Some(value), e))?;
        if let Some(symbols) = &entry.symbols {
            // Checked at the start with those of the nodes
            let symbols = match symbols.as_str() {
                "none" => MsgSymbols::None,
                name => MsgSymbols::Type(
                    engine.registry().symbol(name, None).map_err(|e| at(value.get("symbols"), e))?,
                ),
            };
            engine.shared.configure_symbols(&entry.name, symbols);
        }
    }
    let mut threads = Vec::new();
    for value in section(config, "threads")? {
        let entry: ThreadEntry = value.to()?;
        if threads.iter().any(|(name, _)| *name == entry.name) {
            return Err(value.error(format!("the thread {} is there twice", entry.name)).into());
        }
        engine.set_wait(&entry.name, entry.wait);
        if let Some(cpu) = entry.cpu {
            engine.set_cpu(&entry.name, cpu);
        }
        if let Some(ConfigDuration(interval)) = entry.interval {
            if interval.is_zero() {
                return Err(value.get("interval").unwrap_or(value).error("interval: more than 0").into());
            }
            engine.set_interval(&entry.name, interval);
        }
        threads.push((entry.name, value));
    }
    if let Some(value) = config.get("latency") {
        let latency = latency::read_section(value)?;
        engine.set_latency(latency).map_err(|e| at(Some(value), e))?;
    }
    for value in section(config, "nodes")? {
        add_node(engine, value)?;
    }
    for (name, value) in threads {
        if !engine.thread_names().any(|known| known == name) {
            let at = value.location.as_ref().map_or(String::new(), |at| format!("{at}: "));
            warn!("{at}no node runs on the thread {name}");
        }
    }
    Ok(())
}

pub(crate) fn add_node(engine: &mut Engine, value: &Value) -> Result<bool, EngineError> {
    let entry: NodeEntry = value.to()?;
    let disruptor = disruptor::is_disruptor(&entry.type_name);
    let lvc = entry.type_name == lvc::TYPE;
    let symbols = entry.type_name == symbol_subscriber::TYPE;
    if !disruptor && !lvc && !symbols && engine.registry().factory(&entry.type_name).is_none() {
        let error = EngineError::UnknownType { kind: "node", name: entry.type_name };
        return Err(at(value.get("type"), error)); // also for a node that is not enabled
    }
    if entry.type_name == latency::TYPE {
        let error = "the engine adds the LatencyMonitor: the latency section of the config sets it";
        return Err(value.get("type").unwrap_or(value).error(error).into());
    }
    if entry.enabled == Some(false) {
        return Ok(false);
    }
    let name = entry.name.as_ref().unwrap_or(&entry.type_name).clone();
    let name_value = value.get("name").unwrap_or(value);
    if name.is_empty() {
        return Err(name_value.error("a node name can't be empty").into());
    }
    if engine.node_info(&name).is_some() {
        return Err(name_value
            .error(format!("two nodes are named {name}: give each a different name"))
            .into());
    }
    let thread = match value.get("thread") {
        Some(Value { kind: Kind::Int(cpu @ 0..), .. }) => Some(cpu.to_string()),
        Some(thread) => Some(thread.to()?),
        None => None,
    };
    let info = NodeInfo::new(name, entry.type_name, thread, value.clone());
    let added = match () {
        _ if disruptor => engine.add_disruptor(info),
        _ if lvc => engine.add_lvc(info),
        _ if symbols => engine.add_symbol_subscriber(info),
        _ => engine.add_node_info(info),
    };
    added.map_err(|e| at(Some(value), e))?;
    Ok(true)
}
