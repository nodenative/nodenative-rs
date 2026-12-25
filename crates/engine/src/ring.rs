//! A ring of a node: it brings the node the messages of the names it matches, from every thread that publishes them.
//! For nodes that take messages of any type off the hot path, such as the network publishers.

use std::fmt;
use std::sync::Arc;

use nodenative_channel as channel;
use nodenative_config::{ConfigError, Value};
use nodenative_core::{MsgSymbols, RecordInfo};
use parking_lot::Mutex;

use crate::filter::Filter;

/// The ring of a node, from [`NodeContext::ring`](crate::NodeContext::ring). The start creates it with a publisher on
/// each thread that publishes a name it matches, and the node [`take`](Self::take)s its reading end.
///
/// A frame is a message: its `kind` is the index of its name in [`RingStart::messages`], its bytes the symbol
/// (`SymbolId`, 8 bytes) then the record, with its arrays compacted. In a [timed](RingStart::timed) ring, 8 bytes of
/// [`cpu_ticks`](nodenative_core::latency::cpu_ticks) come first: when the message was published. A publisher waits
/// when the ring is full: the node reads it often, on a thread that publishes none of these names.
pub struct NodeRing {
    slot: Arc<RingSlot>,
}

/// The reading end of the ring of a node, and the names its frames have
#[derive(Debug)]
pub struct RingStart {
    pub reader: channel::Subscriber,
    /// By kind of frame
    pub messages: Vec<RingMessage>,
    /// The frames start with the `cpu_ticks` of the publish, before the symbol
    pub timed: bool,
}

/// A message name that a ring carries
#[derive(Clone, Debug)]
pub struct RingMessage {
    pub name: String,
    /// The version of its dispatchers
    pub info: &'static RecordInfo,
    /// Of its arrays, on all threads
    pub capacities: Vec<u32>,
}

impl NodeRing {
    pub(crate) fn new(slot: Arc<RingSlot>) -> Self {
        Self { slot }
    }

    /// The reading end, once the dispatchers started (from `pre_start_receive`), the first time only
    pub fn take(&self) -> Option<RingStart> {
        self.slot.started.lock().take()
    }
}

impl fmt::Debug for NodeRing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "NodeRing({}: {})", self.slot.node, self.slot.filter)
    }
}

/// What a node asked for, until the start creates the ring
#[derive(Debug)]
pub(crate) struct RingSlot {
    pub node: String,
    /// `None`: the engine's thread
    pub thread: Option<String>,
    pub filter: Filter,
    pub capacity: usize,
    /// What the node reads: the start checks them with those of each name it matches
    pub symbols: MsgSymbols,
    /// The frames start with the `cpu_ticks` of the publish
    pub timed: bool,
    pub started: Mutex<Option<RingStart>>,
}

impl RingSlot {
    pub(crate) fn new(
        node: String,
        thread: Option<String>,
        messages: &Value,
        capacity: usize,
        symbols: MsgSymbols,
        timed: bool,
    ) -> Result<Self, ConfigError> {
        let filter = Filter::new(messages)?;
        Ok(Self { node, thread, filter, capacity, symbols, timed, started: Mutex::new(None) })
    }
}
