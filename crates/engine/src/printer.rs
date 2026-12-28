//! The MsgPrinter node: logs the messages of the names it matches, in their text form. See `doc/text.md`.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::sync::Arc;

use nodenative_core::text;
use nodenative_core::{MsgSymbols, SymbolId, SymbolStore, SymbolTables};
use serde::Deserialize;
use tracing::{Level, info};

use crate::node::{Node, NodeContext, NodeResult};
use crate::ring::{NodeRing, RingMessage, RingStart};

/// The node type of the config
pub(crate) const TYPE: &str = "MsgPrinter";

/// Messages taken from the ring in one call of the poller
const BATCH: usize = 256;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    #[serde(rename = "messages")]
    _messages: serde::de::IgnoredAny,
    #[serde(default)]
    format: Format,
    symbols: Option<String>,
    #[serde(default = "capacity")]
    capacity: usize,
}

fn capacity() -> usize {
    4096
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Format {
    #[default]
    Pretty,
    Json,
}

/// Logs each message of the names that `messages` matches, on one line, in the text form of its type:
///
/// ```yaml
/// - type: MsgPrinter
///   name: printTrades
///   thread: printer
///   params:
///     messages: [Trades, "/Book.*/"]   # message names, or regular expressions between slashes
///     format: pretty                   # optional: pretty (default) or json
///     symbols: main                    # optional: the symbol table of the messages, to log symbols by name
///     capacity: 4096                   # optional: of its ring, in messages
/// ```
///
/// `INFO printTrades Trades AAPL: md.Trade{price: 101, qty: 3}`
///
/// The publishers write each message into a ring, and the node formats and logs them on its own thread: a publisher
/// pays a copy, and waits only if the ring is full. The thread of the node publishes none of these names. The log
/// level `INFO` of the target `nodenative_engine::printer` turns it off. The start fails if no message name with a
/// publisher matches. A [`SymbolIdOf`](nodenative_core::SymbolIdOf) field is the text of its symbol.
pub struct MsgPrinter {
    name: String,
    format: Format,
    symbols: Option<Arc<SymbolStore>>,
    /// For the text of the symbols of SymbolIdOf fields
    tables: Arc<dyn SymbolTables + Send + Sync>,
    ring: NodeRing,
    /// From the start
    started: RefCell<Option<RingStart>>,
    printed: Cell<u64>,
}

impl Node for MsgPrinter {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let info = ctx.info().clone();
        let params = info.config.get("params").ok_or_else(|| {
            info.config.error("a MsgPrinter needs params: messages, and maybe format, symbols, capacity")
        })?;
        let Params { format, symbols, capacity, .. } = params.to()?;
        let messages = params.get("messages").expect("Params has messages");
        let symbols = match &symbols {
            Some(table) => Some(
                ctx.symbol_store(table)
                    .map_err(|e| params.get("symbols").unwrap_or(params).error(e.to_string()))?,
            ),
            None => None,
        };
        // Prints the names of the symbols of its table, and the messages about no symbol
        let ring = ctx.ring(messages, capacity, MsgSymbols::table_or_any(symbols.as_ref()))?;
        // The publishers of the ring wake the thread: no timer
        ctx.poll_due(Self::step, |_| None);
        Ok(Self {
            name: info.name.clone(),
            format,
            symbols,
            tables: ctx.symbol_tables(),
            ring,
            started: RefCell::new(None),
            printed: Cell::new(0),
        })
    }

    fn pre_start_receive(&self) -> NodeResult {
        let started = self.ring.take().ok_or("the start gives the ring")?;
        let names: Vec<&str> = started.messages.iter().map(|message| message.name.as_str()).collect();
        let format = if self.format == Format::Json { "json" } else { "pretty" };
        info!("msg printer {}: {} ({format})", self.name, names.join(", "));
        *self.started.borrow_mut() = Some(started);
        Ok(())
    }

    /// The messages still in the ring
    fn stop_receive(&self) -> NodeResult {
        while self.step() {}
        Ok(())
    }
}

impl fmt::Debug for MsgPrinter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MsgPrinter")
            .field("name", &self.name)
            .field("format", &self.format)
            .field("symbols", &self.symbols)
            .field("printed", &self.printed)
            .finish_non_exhaustive()
    }
}

impl MsgPrinter {
    /// The message names it prints, once the engine started
    pub fn messages(&self) -> Vec<String> {
        let started = self.started.borrow();
        started.iter().flat_map(|started| &started.messages).map(|message| message.name.clone()).collect()
    }

    /// Messages taken from the ring, and logged if the level of the log lets them
    pub fn printed(&self) -> u64 {
        self.printed.get()
    }

    /// Logs the messages in the ring, a batch at most. Whether there were some.
    fn step(&self) -> bool {
        let mut started = self.started.borrow_mut();
        let Some(RingStart { reader, messages, .. }) = started.as_mut() else { return false };
        let logged = tracing::enabled!(Level::INFO);
        let taken = reader.poll(BATCH, |frame| {
            let (symbol, record) = frame.bytes.split_at(size_of::<SymbolId>());
            if logged {
                let message = &messages[frame.kind as usize];
                let text = self.text(message, bytemuck::pod_read_unaligned(symbol), record);
                info!("{} {text}", self.name);
            }
        });
        self.printed.set(self.printed.get() + taken as u64);
        taken > 0
    }

    /// The text of a message of a name it prints, as it logs it without the prefix of the log:
    /// `Trades AAPL: md.Trade{price: 101, qty: 3}`. `None` for another name, or before the
    /// start. `record` is in the version of the name's dispatchers, its arrays compacted.
    pub fn format(&self, message: &str, symbol: SymbolId, record: &[u8]) -> Option<String> {
        let started = self.started.borrow();
        let message = started.as_ref()?.messages.iter().find(|known| known.name == message)?;
        Some(self.text(message, symbol, record))
    }

    fn text(&self, message: &RingMessage, symbol: SymbolId, record: &[u8]) -> String {
        let tables = Some(&*self.tables as &dyn SymbolTables);
        let body = match self.format {
            Format::Pretty => text::pretty(message.info, record, tables),
            Format::Json => text::to_json(message.info, record, tables),
        };
        format!("{} {}: {body}", message.name, SymbolText(symbol, self.symbols.as_deref()))
    }
}

/// `-` without symbol, the name of a symbol of the table, else `#7`
struct SymbolText<'a>(SymbolId, Option<&'a SymbolStore>);

impl fmt::Display for SymbolText<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self(id, table) = *self;
        let name = table.and_then(|table| Some(text::symbol_name(table.info(), table.get(id)?.bytes())));
        match name {
            Some(name) if !name.is_empty() => f.write_str(&name),
            _ => write!(f, "{id}"),
        }
    }
}
