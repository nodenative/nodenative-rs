//! Nodes that send messages to other processes and receive them: over TCP, [`TcpPublisher`] and [`TcpSubscriber`]; over
//! UDP, [`UdpPublisher`] and [`UdpSubscriber`]. See `doc/network.md`. [`wire`] has their frames, the same as the C++ nodenative's, so that a Rust process and a C++ one
//! can talk.
//!
//! A program gets the node types with [`add_nodes`], or with `Registry::collect` if it names this crate
//! (`use nodenative_net as _;`).

mod decode;
mod params;
mod publisher;
mod quic;
mod sockets;
mod stream;
mod subscriber;
mod tables;
mod tls;
mod udp_publisher;
mod udp_subscriber;
pub mod wire;

use nodenative_engine::{Registry, RegistryError};

pub use publisher::TcpPublisher;
#[doc(hidden)]
pub use stream::BenchStream;
pub use subscriber::TcpSubscriber;
pub use udp_publisher::UdpPublisher;
#[doc(hidden)]
pub use udp_subscriber::BenchSource;
pub use udp_subscriber::UdpSubscriber;

nodenative_engine::register_node!(TcpPublisher, TcpSubscriber, UdpPublisher, UdpSubscriber);

/// Adds the node types of this crate to a registry
pub fn add_nodes(registry: &mut Registry) -> Result<&mut Registry, RegistryError> {
    registry
        .add_node::<TcpPublisher>("TcpPublisher")?
        .add_node::<TcpSubscriber>("TcpSubscriber")?
        .add_node::<UdpPublisher>("UdpPublisher")?
        .add_node::<UdpSubscriber>("UdpSubscriber")
}
