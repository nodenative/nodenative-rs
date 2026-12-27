//! What the network nodes read from their config

use std::hash::{BuildHasher, Hasher, RandomState};
use std::net::{Ipv4Addr, SocketAddr, ToSocketAddrs};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use nodenative_config::{ConfigError, Kind, Value};
use nodenative_core::SymbolStore;
use nodenative_engine::{Node, NodeContext, NodeInfo};

/// The params of a node, or an empty map
pub(crate) fn params(info: &NodeInfo) -> Value {
    let none = Value::new(Kind::Map(Vec::new()), info.config.location.clone());
    info.config.get("params").cloned().unwrap_or(none)
}

/// Keys of the C++ nodenative that the Rust one doesn't have yet: refused, rather than ignored
pub(crate) fn refuse_later(params: &Value, keys: &[&str]) -> Result<(), ConfigError> {
    match keys.iter().find_map(|key| params.get(key).map(|value| (key, value))) {
        Some((key, value)) => Err(value.error(format!("{key} is not there yet"))),
        None => Ok(()),
    }
}

/// The I/O thread of a node is its own: the config gives it
pub(crate) fn require_thread(info: &NodeInfo, what: &str) -> Result<(), ConfigError> {
    match &info.thread {
        Some(_) => Ok(()),
        None => Err(info.config.error(format!("a {} {what}: give the node a thread", info.node_type))),
    }
}

/// `host:port` of a param, resolved now: a wrong address fails the configuration, not the start
pub(crate) fn address(params: &Value, key: &str) -> Result<SocketAddr, ConfigError> {
    let value = params.get(key).ok_or_else(|| params.error(format!("{key}: host:port is missing")))?;
    let text: String = value.to()?;
    let mut addresses =
        text.to_socket_addrs().map_err(|e| value.error(format!("{key}: {text} is not host:port: {e}")))?;
    addresses.next().ok_or_else(|| value.error(format!("{key}: {text} has no address")))
}

/// `interface`, the IPv4 address of the interface of multicast
pub(crate) fn interface(params: &Value) -> Result<Option<Ipv4Addr>, ConfigError> {
    let Some(value) = params.get("interface") else { return Ok(None) };
    let text: String = value.to()?;
    let address = text
        .parse()
        .map_err(|_| value.error(format!("interface {text}: an IPv4 address, e.g. 127.0.0.1")))?;
    Ok(Some(address))
}

/// A size in bytes, at most `max`
pub(crate) fn bytes(params: &Value, key: &str, max: usize) -> Result<Option<usize>, ConfigError> {
    let Some(value) = params.get(key) else { return Ok(None) };
    let size: u64 = value.to()?;
    match usize::try_from(size) {
        Ok(size) if size <= max => Ok(Some(size)),
        _ => Err(value.error(format!("{key}: at most {max} bytes"))),
    }
}

/// SO_SNDBUF or SO_RCVBUF in bytes, at most `i32::MAX`; none, or 0, for the system's default
pub(crate) fn buffer_size(params: &Value, key: &str) -> Result<Option<usize>, ConfigError> {
    Ok(bytes(params, key, i32::MAX as usize)?.filter(|&size| size > 0))
}

/// The table of `symbols`, a symbol type of the config, or of the only type of the config derived from it
pub(crate) fn symbol_store<N: Node>(
    ctx: &NodeContext<'_, N>,
    params: &Value,
) -> Result<Option<Arc<SymbolStore>>, ConfigError> {
    let Some(value) = params.get("symbols") else { return Ok(None) };
    let name: String = value.to()?;
    ctx.symbol_store(&name).map(Some).map_err(|e| value.error(format!("symbols: {e}")))
}

pub(crate) fn one_second() -> Duration {
    Duration::from_secs(1)
}

/// Random, never 0: a publisher that starts again has another one
pub(crate) fn random_session() -> u64 {
    let mut hasher = RandomState::new().build_hasher();
    hasher
        .write_u128(SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default().as_nanos());
    hasher.finish().max(1)
}
