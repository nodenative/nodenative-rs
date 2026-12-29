use nodenative_config::ConfigError;
use nodenative_core::{DispatchError, SymbolError};

use crate::RegistryError;

/// Why the engine can't be created, configured, started or stopped
#[derive(Debug, thiserror::Error)]
pub enum EngineError {
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error(transparent)]
    Registry(#[from] RegistryError),
    #[error(transparent)]
    Message(#[from] DispatchError),
    #[error(transparent)]
    Symbol(#[from] SymbolError),
    #[error("unknown {kind} type {name}")]
    UnknownType { kind: &'static str, name: String },
    #[error("{kind} type {name} has no version {version}")]
    UnknownVersion { kind: &'static str, name: String, version: u32 },
    #[error("message {message} is version {current}, not {asked}")]
    OtherVersion { message: String, current: u32, asked: u32 },
    #[error("symbol type {0} is activated twice")]
    TwoTables(&'static str),
    #[error("symbol type {0} is not activated")]
    NoTable(&'static str),
    #[error("symbol type {parent} is the parent of two tables, {first} and {second}: use their types")]
    ManyTables { parent: &'static str, first: &'static str, second: &'static str },
    #[error(transparent)]
    Table(#[from] nodenative_core::table::TableError),
    #[error("a table without a name")]
    TableWithoutName,
    #[error("two tables {0}")]
    TwoTableNames(String),
    #[error(
        "SQL and Parquet need DuckDB: a registry with its database, from nodenative::duckdb::add_to() or \
         Registry::collect() with the feature duckdb of nodenative"
    )]
    NoDatabase,
    /// An error of the database of [`Engine::query`](crate::Engine::query): a query or a table it refuses
    #[error("{0}")]
    Database(Box<dyn std::error::Error + Send + Sync>),
    /// The name, and the names of the tables there are
    #[error("no table {0}")]
    NoTableNamed(String),
    #[error("unknown message {0}")]
    UnknownMessage(String),
    /// An error of a node, and the phase it happened in
    #[error("node {node}, {phase}: {source}")]
    Node { node: String, phase: &'static str, source: Box<dyn std::error::Error + Send + Sync> },
    #[error("no publisher for these messages:{0}")]
    NoPublisher(String),
    #[error(
        "the publishers, subscribers and readers of these messages name symbols that don't fit together, one table \
         (any of its levels and versions) or NoSymbol:{0}"
    )]
    Symbols(String),
    #[error(
        "message {message} is published on the thread {from} and subscribed on the thread {to}, by {nodes}: add a node \
         of type Disruptor that carries it"
    )]
    NoDisruptor { message: String, from: String, to: String, nodes: String },
    #[error("message {message} comes to the thread {thread} through two disruptors, {first} and {second}")]
    TwoDisruptors { message: String, thread: String, first: String, second: String },
    #[error("disruptor {disruptor}: {reason}")]
    Disruptor { disruptor: String, reason: String },
    #[error("lvc {lvc}: {reason}")]
    Lvc { lvc: String, reason: String },
    #[error("symbol subscriber {node}: {reason}")]
    SymbolSubscriber { node: String, reason: String },
    #[error("latency: {0}")]
    Latency(String),
    #[error("the ring of node {node}: {reason}")]
    Ring { node: String, reason: String },
    #[error("node {node} reads {message} from an LVC: {reason}")]
    LvcReader { node: String, message: String, reason: String },
    #[error("can't start the thread {thread}: {source}")]
    Thread { thread: String, source: std::io::Error },
    #[error("the thread {0} panicked")]
    Panicked(String),
    #[error("no node {0} of this type")]
    NoNode(String),
    #[error("{0} is added after the start")]
    Started(String),
    #[error("the engine is already started")]
    AlreadyStarted,
    #[error("a stopped engine can't start again")]
    Stopped,
    #[error(transparent)]
    SharedMemory(#[from] nodenative_shm::ShmError),
    #[error("shared memory needs the name of the instance (-i NAME)")]
    NoInstance,
    #[error("shared memory: once, before the symbol tables")]
    SharedMemoryLate,
}
