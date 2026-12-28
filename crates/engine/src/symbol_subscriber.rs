//! The `SymbolSubscriber` nodes of a config: the symbols of a message name, added to a table on the threads that
//! publish it. See `doc/symbols.md`.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crossbeam_utils::CachePadded;
use nodenative_config::ConfigError;
use nodenative_core::{Dim, RecordInfo, SymbolStore};
use serde::Deserialize;

use crate::local::Shared;
use crate::node::NodeInfo;

/// The node type of the config
pub(crate) const TYPE: &str = "SymbolSubscriber";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    symbols: String,
    message: String,
}

/// A `SymbolSubscriber` of the config: it adds the symbols that a message name carries to a table, as a
/// [`SymbolPublisher`](crate::SymbolPublisher) of another process sends them. The engine creates it, and connects it
/// when it starts.
///
/// ```yaml
/// - type: SymbolSubscriber
///   name: flows
///   params:
///     symbols: risk.Flow            # the table it fills, by its type or the type of a level
///     message: Flows                # the message name, whose type is a level or a version of the table's type
/// ```
///
/// Each message is a symbol: as a key of [`get_index`](nodenative_core::SymbolTable::get_index), it adds the symbol,
/// with its arrays, or fills the levels that the symbol didn't fill. A level whose fields are all 0 is not filled,
/// after the identity: a `SymbolPublisher` writes 0 in the levels that a symbol didn't fill. The fields of a symbol are
/// filled once: a message with other values for fields that the symbol filled changes nothing, is counted
/// ([`dropped`](Self::dropped)) and logged once per symbol and level. Values that change belong in messages, which an
/// LVC keeps. The `SymbolId` of a message is not read.
///
/// It has no thread: a message is added on the thread that publishes it. The start fails if the message has no
/// publisher, or has a type that is not a symbol type of the table's hierarchy.
#[derive(Debug)]
pub struct SymbolSubscriberNode {
    pub(crate) info: Arc<NodeInfo>,
    store: Arc<SymbolStore>,
    message: String,
    /// One for each thread that publishes the message, from the start
    counts: Vec<Arc<CachePadded<Counts>>>,
}

/// What one thread did with the messages: only it writes them
#[derive(Debug, Default)]
pub(crate) struct Counts {
    received: AtomicU64,
    dropped: AtomicU64,
    refused: AtomicU64,
}

impl SymbolSubscriberNode {
    pub(crate) fn new(info: Arc<NodeInfo>, shared: &Shared) -> Result<Self, ConfigError> {
        for key in ["thread", "publish", "subscribe"] {
            if let Some(value) = info.config.get(key) {
                return Err(value.error(format!(
                    "a SymbolSubscriber has no {key}: it adds the symbols on the threads that publish them"
                )));
            }
        }
        let params = info
            .config
            .get("params")
            .ok_or_else(|| info.config.error("a SymbolSubscriber needs params: symbols and message"))?;
        let Params { symbols, message } = params.to()?;
        let at = params.get("symbols").expect("Params has symbols");
        let store = shared.symbol_store(&symbols).map_err(|e| at.error(e.to_string()))?;
        Ok(Self { info, store, message, counts: Vec::new() })
    }

    pub fn name(&self) -> &str {
        &self.info.name
    }

    /// The table it fills
    pub fn store(&self) -> &Arc<SymbolStore> {
        &self.store
    }

    /// The message name
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Messages received
    pub fn received(&self) -> u64 {
        self.sum(|counts| &counts.received)
    }

    /// Messages with other values for fields that their symbol filled: they changed nothing
    pub fn dropped(&self) -> u64 {
        self.sum(|counts| &counts.dropped)
    }

    /// Messages of a new symbol when the table was full
    pub fn refused(&self) -> u64 {
        self.sum(|counts| &counts.refused)
    }

    fn sum(&self, counter: impl Fn(&Counts) -> &AtomicU64) -> u64 {
        self.counts.iter().map(|counts| counter(counts).load(Ordering::Relaxed)).sum()
    }

    /// What adds the messages of the name, of type `info`, to the table: one for each of the `threads` that publish
    /// it. Why the type doesn't fit, otherwise.
    pub(crate) fn fillers(
        &mut self,
        info: &'static RecordInfo,
        threads: usize,
    ) -> Result<Vec<Filler>, String> {
        let table = self.store.info();
        if info.key.is_none() {
            return Err(format!(
                "message {} of type {info} is not a symbol type: it adds its messages to the table {} as symbols",
                self.message, table.name
            ));
        }
        let levels = info.symbol_levels();
        let prefix = table.common_prefix(&levels, info.identity);
        if prefix == 0 {
            return Err(format!(
                "message {} of type {info} is not a level of the table {}, or tells its symbols apart with another \
                 type",
                self.message, table.name
            ));
        }
        // The end of the identity, which is always filled, then those of the next levels up to the prefix. The table
        // reads the prefix at most.
        let identity = info.identity.and_then(|id| info.level(id)).map_or(info.size, |level| level.size);
        let mut level_ends = vec![identity];
        let between = levels.iter().rev().map(|level| level.size);
        level_ends.extend(between.filter(|&size| size > identity && size < prefix));
        if prefix > identity {
            level_ends.push(prefix);
        }
        // Empty without arrays
        let begin = info.dims_offset as usize;
        let dims = begin..begin + info.arrays.len() * size_of::<Dim>();
        let fillers = (0..threads).map(|_| {
            let counts = Arc::new(CachePadded::new(Counts::default()));
            self.counts.push(counts.clone());
            let (store, level_ends, dims) = (self.store.clone(), level_ends.clone(), dims.clone());
            Filler { store, prefix, level_ends, dims, counts, key: Vec::new() }
        });
        Ok(fillers.collect())
    }
}

impl fmt::Display for SymbolSubscriberNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (name, message, table) = (self.name(), &self.message, self.store.info().name);
        write!(f, "symbol subscriber {name}: adds the symbols of {message} to the table {table}")
    }
}

/// Adds the messages of one thread to the table
pub(crate) struct Filler {
    store: Arc<SymbolStore>,
    /// The bytes of a message that the table reads ([`RecordInfo::common_prefix`])
    prefix: u32,
    /// The ends of the levels of a message: the identity's, then those of the next levels up to the prefix
    level_ends: Vec<u32>,
    /// The descriptors of the arrays of a message, which are not values
    dims: Range<usize>,
    counts: Arc<CachePadded<Counts>>,
    /// For the struct in the table's version
    key: Vec<u64>,
}

impl Filler {
    /// Adds a message, in the version of its name, to the table
    pub(crate) fn add(&mut self, record: &[u8]) {
        let filled = self.filled(record);
        let added = self.store.intern_received_if_same(self.prefix, filled, record, &mut self.key);
        let counts = &**self.counts;
        bump(&counts.received);
        match added {
            Err(_) => bump(&counts.refused),
            Ok(interned) if interned.differs => bump(&counts.dropped),
            Ok(_) => {}
        }
    }

    /// The bytes of a message up to its last level with a field that is not 0, at least the identity
    fn filled(&self, record: &[u8]) -> u32 {
        let set = |range: Range<usize>| record[range].iter().any(|&byte| byte != 0);
        for ends in self.level_ends.windows(2).rev() {
            let (begin, end) = (ends[0] as usize, ends[1] as usize);
            if set(begin..self.dims.start.clamp(begin, end)) || set(self.dims.end.clamp(begin, end)..end) {
                return end as u32;
            }
        }
        self.level_ends[0]
    }
}

/// One more, in a counter that only this thread writes: without the lock of an atomic add
fn bump(counter: &AtomicU64) {
    counter.store(counter.load(Ordering::Relaxed) + 1, Ordering::Relaxed);
}
