//! The SymbolPublisher node: publishes the changes of a symbol table as messages. See `doc/symbols.md`.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::sync::Arc;

use nodenative_core::{MsgSymbols, RawPublisher, SymbolChanges, SymbolStore};
use serde::Deserialize;
use tracing::info;

use crate::node::{Node, NodeContext, NodeResult};

/// The node type of the config
pub(crate) const TYPE: &str = "SymbolPublisher";

/// Changes published in one call of the poller
const BATCH: usize = 256;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    symbols: String,
    message: String,
}

/// Publishes the symbols of a table as messages, for the nodes that keep them elsewhere: an HttpServer's subscriber
/// shows them in a browser, a TcpPublisher sends them to another process.
///
/// ```yaml
/// - type: SymbolPublisher
///   name: stockChanges
///   thread: symbols                 # required: it reads the changes of the table and publishes on it
///   params:
///     symbols: equity.Stock         # the table, by its type or the type of a level
///     message: Stocks               # the message name
/// ```
///
/// The message has the type of the table (its version), and is about the symbol itself: its `SymbolId` is the
/// symbol's. Each symbol comes when it is added, then again each time more of its levels are filled, the symbols
/// already in the table first ([`SymbolChanges`]): the latest message of a symbol has all that is filled. The fields
/// not filled yet are 0; the arrays are those of the symbol. Nothing wakes the thread of the node: a change comes at
/// its next turn, after its `wait`.
pub struct SymbolPublisher {
    store: Arc<SymbolStore>,
    message: String,
    publisher: RawPublisher,
    /// From `start_publish` to `pre_stop_publish`
    changes: RefCell<Option<SymbolChanges>>,
    published: Cell<u64>,
    rescans: Cell<u64>,
}

impl Node for SymbolPublisher {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let info = ctx.info().clone();
        if info.thread.is_none() {
            let error = "a SymbolPublisher reads the changes of its table on a thread of its own: give the node \
                         a thread";
            return Err(info.config.error(error).into());
        }
        let params = info
            .config
            .get("params")
            .ok_or_else(|| info.config.error("a SymbolPublisher needs params: symbols and message"))?;
        let Params { symbols, message } = params.to()?;
        let at = params.get("symbols").expect("Params has symbols");
        let store = ctx.symbol_store(&symbols).map_err(|e| at.error(e.to_string()))?;
        // The capacities of the table: those of a node that publishes the same type with its arrays
        let symbols = MsgSymbols::Table { store: store.clone(), or_none: false };
        let (_, publisher) = ctx.raw_publisher(&message, store.info(), symbols, store.max_dims())?;
        ctx.poll(Self::step);
        Ok(Self {
            store,
            message,
            publisher,
            changes: RefCell::new(None),
            published: Cell::new(0),
            rescans: Cell::new(0),
        })
    }

    fn start_publish(&self) -> NodeResult {
        let changes = SymbolChanges::new(self.store.clone());
        info!(
            "symbol publisher: the symbols of the table {} as {}: {} now",
            self.store.info().name,
            self.message,
            self.store.len()
        );
        *self.changes.borrow_mut() = Some(changes);
        Ok(())
    }

    fn pre_stop_publish(&self) -> NodeResult {
        *self.changes.borrow_mut() = None;
        Ok(())
    }
}

impl SymbolPublisher {
    /// The table it publishes
    pub fn store(&self) -> &Arc<SymbolStore> {
        &self.store
    }

    /// The message name
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Messages published
    pub fn published(&self) -> u64 {
        self.published.get()
    }

    /// Times the node fell behind the changes of the table, and read the whole table again
    pub fn rescans(&self) -> u64 {
        self.rescans.get()
    }

    /// Publishes the next changes, a batch at most. Whether there were some.
    fn step(&self) -> bool {
        let mut changes = self.changes.borrow_mut();
        let Some(changes) = changes.as_mut() else { return false };
        let count = changes.poll(BATCH, |change| {
            let symbol = self.store.get(change.id).expect("a change of a symbol of the table");
            // SAFETY: a version of a symbol of the table, aligned to 8: its struct, then its arrays. The dispatcher has
            // the type of the table, which raw_publisher() checked.
            if unsafe { self.publisher.publish(change.id, symbol) }.is_ok() {
                self.published.set(self.published.get() + 1);
            }
        });
        self.rescans.set(changes.rescans());
        count != 0
    }
}

impl fmt::Debug for SymbolPublisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SymbolPublisher")
            .field("store", &self.store)
            .field("message", &self.message)
            .field("published", &self.published)
            .field("rescans", &self.rescans)
            .finish_non_exhaustive()
    }
}
