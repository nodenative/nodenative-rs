//! Nodes that send messages to other processes and receive them, over TCP: [`TcpPublisher`], [`TcpSubscriber`]. See
//! `doc/network.md`. [`wire`] has their frames, the same as the C++ nodenative's, so that a Rust process and a C++ one
//! can talk.
//!
//! A program gets the node types with [`add_nodes`], or with `Registry::collect` if it names this crate
//! (`use nodenative_net as _;`).

mod params;
mod publisher;
mod subscriber;
mod tls;
pub mod wire;

use nodenative_engine::{Registry, RegistryError};

pub use publisher::TcpPublisher;
pub use subscriber::TcpSubscriber;

nodenative_engine::register_node!(TcpPublisher, TcpSubscriber);

/// Adds the node types of this crate to a registry
pub fn add_nodes(registry: &mut Registry) -> Result<&mut Registry, RegistryError> {
    registry.add_node::<TcpPublisher>("TcpPublisher")?.add_node::<TcpSubscriber>("TcpSubscriber")
}
