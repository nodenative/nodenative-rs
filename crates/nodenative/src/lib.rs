#![doc = include_str!("../../../README.md")]

pub use nodenative_channel as channel;
pub use nodenative_config as config;
pub use nodenative_core::*;
/// SQL over the tables, in DuckDB (feature `duckdb`)
#[cfg(feature = "duckdb")]
pub use nodenative_duckdb as duckdb;
pub use nodenative_engine::*;
/// The HttpServer node, its plugins and URI templates (feature `http`)
#[cfg(feature = "http")]
pub use nodenative_http as http;
/// kdb+: the IPC of q and the link to q (feature `kdb`)
#[cfg(feature = "kdb")]
pub use nodenative_kdb as kdb;
/// Nodes that send messages to other processes and receive them (feature `net`)
#[cfg(feature = "net")]
pub use nodenative_net as net;
/// The shared memory of an instance: its folder, its lock and its segments
pub use nodenative_shm as shm;

/// For the code the macros generate
#[doc(hidden)]
pub mod __private {
    pub use nodenative_core::__private::*;
    pub use nodenative_engine::__private::*;
}

/// Compiles and runs the code of the documentation
#[cfg(doctest)]
mod doc {
    #[doc = include_str!("../../../doc/records.md")]
    mod records {}
    #[doc = include_str!("../../../doc/text.md")]
    mod text {}
    #[doc = include_str!("../../../doc/messages.md")]
    mod messages {}
    #[doc = include_str!("../../../doc/symbols.md")]
    mod symbols {}
    #[doc = include_str!("../../../doc/nodes.md")]
    mod nodes {}
    #[doc = include_str!("../../../doc/config.md")]
    mod config {}
    #[doc = include_str!("../../../doc/threads.md")]
    mod threads {}
    #[doc = include_str!("../../../doc/lvc.md")]
    mod lvc {}
    #[doc = include_str!("../../../doc/tables.md")]
    mod tables {}
    #[cfg(feature = "duckdb")]
    #[doc = include_str!("../../../doc/duckdb.md")]
    mod duckdb {}
    #[doc = include_str!("../../../doc/network.md")]
    mod network {}
    #[doc = include_str!("../../../doc/http.md")]
    mod http {}
    #[doc = include_str!("../../../doc/kdb.md")]
    mod kdb {}
    #[doc = include_str!("../../../doc/latency.md")]
    mod latency {}
    #[doc = include_str!("../../../doc/postgres.md")]
    mod postgres {}
    #[doc = include_str!("../../../doc/shm.md")]
    mod shm {}
}
