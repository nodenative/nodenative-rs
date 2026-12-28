//! Nodes, the parts of an application, and the engine that creates them from a config and runs them.
//!
//! - [`Registry`]: the types a config can name, registered by [`register_message!`], [`register_symbol!`] and
//!   [`register_node!`]
//! - [`Node`], [`NodeContext`]: a part of an application, and how it gets its params, publishers and subscriptions
//! - [`Engine`]: symbol tables, message names and nodes, and the phases of their start and stop
//! - [`DisruptorNode`], [`Wait`]: messages between the threads of the nodes
//! - [`pin_thread`], [`current_cpu`]: threads pinned to CPUs, as `cpu` of the threads of a config does
//! - [`LvcNode`], [`LvcReader`], [`RawLvcReader`]: the latest message of each symbol, for nodes of any thread
//! - [`NodeRing`]: the messages of any names, from all threads, for one node
//! - [`Engine::table`], [`TableSource`]: tables of reference data from the config, in the formats of the registry
//! - [`Engine::query`], [`Queries`], [`TableDatabase`]: SQL over the tables, in the database of the registry (DuckDB)
//! - [`LatencyMonitor`], [`NodeContext::latency`]: latencies that nodes measure, logged or published every interval
//! - [`MsgPrinter`]: logs messages in their text form
//! - [`SymbolPublisher`]: publishes the changes of a symbol table as messages
//! - [`run`]: the `main()` of an application (feature `runner`)

mod configure;
mod conflated;
mod cpu;
mod disruptor;
mod engine;
mod error;
mod filter;
mod latency;
mod local;
mod lvc;
mod node;
mod printer;
mod registry;
mod ring;
#[cfg(feature = "runner")]
mod runner;
mod symbol_publisher;
mod symbol_subscriber;
mod tables;
mod thread;
mod wiring;

pub use cpu::{current_cpu, pin_thread};
pub use disruptor::DisruptorNode;
pub use engine::Engine;
pub use error::EngineError;
pub use latency::{LatencyConfig, LatencyMonitor, LatencyOptions};
pub use local::{Queries, SymbolStores};
pub use lvc::{LvcNode, LvcReader, RawLvcReader};
pub use node::{NamedPublisher, Node, NodeContext, NodeInfo, NodeResult};
pub use printer::MsgPrinter;
pub use registry::{Registry, RegistryError};
pub use ring::{NodeRing, RingMessage, RingStart};
#[cfg(feature = "runner")]
pub use runner::{Args, load_config, run, run_with};
pub use symbol_publisher::SymbolPublisher;
pub use symbol_subscriber::SymbolSubscriberNode;
pub use tables::{TableDatabase, TableReader, TableSource, table_from_config};
pub use thread::{Interest, Sleeps, ThreadWaker, Wait, Watched, Watcher};

/// For the code the macros generate
#[doc(hidden)]
pub mod __private {
    pub use crate::registry::Registration;
    pub use inventory;
}
