//! The `LVC` nodes of a config: the latest message of each symbol, for nodes of any thread. See `doc/lvc.md`.

use std::fmt;
use std::marker::PhantomData;
use std::sync::{Arc, OnceLock};

use bytemuck::Pod;
use nodenative_channel::LastValueCache;
use nodenative_config::ConfigError;
use nodenative_core::{Message, MsgSymbols, RawRecord, RecordInfo, SymbolId};
use serde::Deserialize;

use crate::filter::Filter;
use crate::local::Shared;
use crate::node::NodeInfo;

/// The node type of the config
pub(crate) const TYPE: &str = "LVC";

/// The largest message a cell holds
const MAX_VALUE: usize = 1 << 30;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    symbols: String,
    #[serde(rename = "messages")]
    _messages: serde::de::IgnoredAny,
    #[serde(default = "two")]
    copies: usize,
    #[serde(default)]
    shm: bool,
    #[serde(rename = "from")]
    _from: Option<serde::de::IgnoredAny>,
}

fn two() -> usize {
    2
}

/// An `LVC` of the config: it keeps the latest message of each symbol for the message names of its params, and nodes on
/// any thread read them with an [`LvcReader`]. The engine creates it, and connects it when it starts.
///
/// Its `Display`: `lvc prices (symbols main, 1000 cells, 2 copies): Quotes published by feed, read by strategy, risk`
#[derive(Debug)]
pub struct LvcNode {
    pub(crate) info: Arc<NodeInfo>,
    filter: Filter,
    symbols: String,
    cells: usize,
    copies: usize,
    /// From the start
    kept: Vec<Kept>,
}

/// A message name in an LVC
#[derive(Debug)]
struct Kept {
    message: String,
    cache: Arc<LastValueCache>,
    publishers: Vec<String>,
    readers: Vec<String>,
}

impl LvcNode {
    /// `symbols` is the capacity of the table of each symbol type that the engine has
    pub(crate) fn new(info: Arc<NodeInfo>, shared: &Shared) -> Result<Self, ConfigError> {
        for key in ["thread", "publish", "subscribe"] {
            if let Some(value) = info.config.get(key) {
                return Err(value.error(format!(
                    "an LVC has no {key}: it keeps messages on the thread of their publisher, and its readers read \
                     them on theirs"
                )));
            }
        }
        let params = info
            .config
            .get("params")
            .ok_or_else(|| info.config.error("an LVC needs params: symbols and messages"))?;
        let at = |key| params.get(key).unwrap_or(params);
        let Params { symbols, copies, shm, _from, .. } = params.to()?;
        if !(1..=4).contains(&copies) {
            return Err(at("copies").error("copies: from 1 to 4"));
        }
        if shm {
            return Err(at("shm").error("an LVC in shared memory is not there yet"));
        }
        if _from.is_some() {
            return Err(at("from").error("an LVC that reads another instance is not there yet"));
        }
        let capacity = shared.symbol_capacity(&symbols).map_err(|reason| at("symbols").error(reason))?;
        let cells = usize::try_from(capacity).ok().filter(|&cells| cells <= 1 << 32);
        let cells = cells.ok_or_else(|| {
            at("symbols")
                .error(format!("a symbol table of {capacity} symbols: an LVC has at most 2^32 cells"))
        })?;
        Ok(Self { filter: Filter::new(at("messages"))?, symbols, cells, copies, kept: Vec::new(), info })
    }

    /// The symbol type of its cells
    pub(crate) fn symbols(&self) -> &str {
        &self.symbols
    }

    pub fn name(&self) -> &str {
        &self.info.name
    }

    /// Whether it keeps a message name, if it has a publisher
    pub(crate) fn keeps(&self, message: &str) -> bool {
        self.filter.matches(message)
    }

    /// The params `messages`
    pub(crate) fn filter(&self) -> String {
        self.filter.to_string()
    }

    /// Cells for each message name: the capacity of the symbol table
    pub fn cells(&self) -> usize {
        self.cells
    }

    pub fn copies(&self) -> usize {
        self.copies
    }

    /// The message names it keeps, once the engine started
    pub fn messages(&self) -> impl Iterator<Item = &str> {
        self.kept.iter().map(|kept| kept.message.as_str())
    }

    /// The cells of a message name, once the engine started
    pub fn cache(&self, message: &str) -> Option<&Arc<LastValueCache>> {
        self.kept.iter().find(|kept| kept.message == message).map(|kept| &kept.cache)
    }

    /// Creates the cells of a message name, with `value_size` bytes each, and a writer for each publishing thread.
    /// With several, a writer takes the lock of a cell while it writes it.
    pub(crate) fn keep(
        &mut self,
        message: String,
        value_size: usize,
        threads: usize,
        publishers: Vec<String>,
        readers: Vec<String>,
    ) -> Result<Vec<nodenative_channel::Writer>, String> {
        if value_size > MAX_VALUE {
            return Err(format!("message {message} of {value_size} bytes, at most 1 GiB"));
        }
        let (cache, writers) =
            LastValueCache::new(self.cells, value_size, self.copies, threads).map_err(|e| e.to_string())?;
        self.kept.push(Kept { message, cache, publishers, readers });
        Ok(writers)
    }
}

impl fmt::Display for LvcNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "lvc {} (symbols {}, {} cells, {} copies):",
            self.name(),
            self.symbols,
            self.cells,
            self.copies
        )?;
        if self.kept.is_empty() {
            return write!(f, " messages {}", self.filter);
        }
        let join = |names: &[String]| if names.is_empty() { "none".into() } else { names.join(", ") };
        for (i, kept) in self.kept.iter().enumerate() {
            let separator = if i == 0 { " " } else { "; " };
            let (publishers, readers) = (join(&kept.publishers), join(&kept.readers));
            write!(f, "{separator}{} published by {publishers}, read by {readers}", kept.message)?;
        }
        Ok(())
    }
}

/// What a reader asked for, and what it gets when the engine starts
#[derive(Debug)]
pub(crate) struct ReaderSlot {
    pub node: String,
    pub message: String,
    /// Of the reader's type; `None` for a reader of any type
    pub info: Option<&'static RecordInfo>,
    /// Those it reads: the start checks them with those of the name
    pub symbols: MsgSymbols,
    pub started: OnceLock<Started>,
}

#[derive(Debug)]
pub(crate) struct Started {
    pub cache: Arc<LastValueCache>,
    /// Of the message name
    pub info: &'static RecordInfo,
}

/// Reads the latest message of each symbol of a message name, from the `LVC` node that keeps it: a node gets one with
/// [`NodeContext::lvc`](crate::NodeContext::lvc), and can read it on any thread once the engine started. It never waits
/// for the publisher and never writes, and misses the messages that were replaced before it reads.
///
/// `M` is the type of the message name, in its version or an older one. Clones read the same cells.
pub struct LvcReader<M: Message + ?Sized> {
    slot: Arc<ReaderSlot>,
    _message: PhantomData<fn() -> *const M>,
}

impl<M: Message + ?Sized> Clone for LvcReader<M> {
    fn clone(&self) -> Self {
        Self { slot: self.slot.clone(), _message: PhantomData }
    }
}

impl<M: Message + ?Sized> fmt::Debug for LvcReader<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LvcReader({} of node {})", self.slot.message, self.slot.node)
    }
}

impl<M: Message + ?Sized> LvcReader<M> {
    pub(crate) fn new(slot: Arc<ReaderSlot>) -> Self {
        Self { slot, _message: PhantomData }
    }

    #[inline]
    fn cache(&self) -> &LastValueCache {
        match self.slot.started.get() {
            Some(started) => &started.cache,
            None => self.not_started(),
        }
    }

    #[cold]
    #[inline(never)]
    fn not_started(&self) -> ! {
        panic!("node {} reads {} from an LVC before the engine started", self.slot.node, self.slot.message)
    }

    /// Copies the latest message of a symbol into `buffer`, and returns its version and the message there. The version
    /// increases with each message of the symbol. `None` if there is none yet, or the symbol is beyond the table. For
    /// any message; [`get`](Self::get) is simpler for one without arrays. Panics before the engine started.
    pub fn read<'b>(&self, symbol: SymbolId, buffer: &'b mut Vec<u64>) -> Option<(u64, &'b M)> {
        let cache = self.cache();
        let cell = usize::try_from(symbol.0).ok().filter(|&cell| cell < cache.cells())?;
        buffer.resize(cache.value_size().div_ceil(8), 0);
        let bytes: &mut [u8] = bytemuck::cast_slice_mut(buffer.as_mut_slice());
        let value = cache.read(cell, bytes);
        if value.version == 0 {
            return None;
        }
        let record = RawRecord::from(&bytes[..value.size]);
        // SAFETY: the start checked that the message name has the type of M, in its version or a newer one, which
        // reads as M. Its writer wrote whole records of that version, with their arrays compacted, and a read gets a
        // whole one. The buffer is aligned to 8.
        Some((value.version, unsafe { M::from_raw(record) }))
    }

    /// The version of the latest message of a symbol, 0 if none: whether it changed since the last read
    pub fn version(&self, symbol: SymbolId) -> u64 {
        let cache = self.cache();
        usize::try_from(symbol.0)
            .ok()
            .filter(|&cell| cell < cache.cells())
            .map_or(0, |cell| cache.version(cell))
    }

    /// The message name
    pub fn message(&self) -> &str {
        &self.slot.message
    }
}

impl<M: Message + Pod> LvcReader<M> {
    /// The version and a copy of the latest message of a symbol, for a message without arrays. `None` if there is none
    /// yet, or the symbol is beyond the table. Panics before the engine started.
    #[inline]
    pub fn get(&self, symbol: SymbolId) -> Option<(u64, M)> {
        let cache = self.cache();
        let cell = usize::try_from(symbol.0).ok().filter(|&cell| cell < cache.cells())?;
        let mut message = M::zeroed();
        // A cell of a newer version is larger: its first bytes are M
        let value = cache.read(cell, bytemuck::bytes_of_mut(&mut message));
        (value.version != 0).then_some((value.version, message))
    }
}

/// The same for a message name whose type the node knows only when it runs, e.g. to send its messages as text: a node
/// gets one with [`NodeContext::raw_lvc`](crate::NodeContext::raw_lvc). Clones read the same cells.
#[derive(Clone)]
pub struct RawLvcReader {
    slot: Arc<ReaderSlot>,
}

impl fmt::Debug for RawLvcReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RawLvcReader({} of node {})", self.slot.message, self.slot.node)
    }
}

impl RawLvcReader {
    pub(crate) fn new(slot: Arc<ReaderSlot>) -> Self {
        Self { slot }
    }

    #[inline]
    fn started(&self) -> &Started {
        match self.slot.started.get() {
            Some(started) => started,
            None => panic!(
                "node {} reads {} from an LVC before the engine started",
                self.slot.node, self.slot.message
            ),
        }
    }

    /// The type of the message name, in the version of its dispatchers. Panics before the engine started.
    pub fn info(&self) -> &'static RecordInfo {
        self.started().info
    }

    /// Copies the latest message of a symbol into `buffer`, and returns its version and its bytes there, a record of
    /// [`info`](Self::info) with its arrays compacted. `None` if there is none yet, or the symbol is beyond the table.
    /// Panics before the engine started.
    pub fn read<'b>(&self, symbol: SymbolId, buffer: &'b mut Vec<u64>) -> Option<(u64, RawRecord<'b>)> {
        let cache = &self.started().cache;
        let cell = usize::try_from(symbol.0).ok().filter(|&cell| cell < cache.cells())?;
        buffer.resize(cache.value_size().div_ceil(8), 0);
        let bytes: &mut [u8] = bytemuck::cast_slice_mut(buffer.as_mut_slice());
        let value = cache.read(cell, bytes);
        (value.version != 0).then(|| (value.version, RawRecord::from(&bytes[..value.size])))
    }

    /// The version of the latest message of a symbol, 0 if none
    pub fn version(&self, symbol: SymbolId) -> u64 {
        let cache = &self.started().cache;
        usize::try_from(symbol.0)
            .ok()
            .filter(|&cell| cell < cache.cells())
            .map_or(0, |cell| cache.version(cell))
    }

    /// The message name
    pub fn message(&self) -> &str {
        &self.slot.message
    }
}
