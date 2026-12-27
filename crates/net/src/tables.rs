//! The symbol tables of a network node with `symbols`: the one of the messages' symbols, and those that the
//! `SymbolIdOf` fields of the messages and of the symbols name. Another process has its own IDs: the publisher sends
//! the symbols that the fields name, and the subscriber finds them in its own tables.

use std::sync::Arc;

use nodenative_config::{ConfigError, Value};
use nodenative_core::{RecordInfo, SymbolIdPlace, SymbolStore};
use nodenative_engine::{Node, NodeContext, SymbolStores};

use crate::params::symbol_store;

/// The tables of a node, found from the one of its messages' symbols through the `SymbolIdOf` fields
pub(crate) struct RefTables {
    /// 0: the table of the messages' symbols; then those that `SymbolIdOf` fields name
    pub(crate) tables: Vec<RefTable>,
    stores: SymbolStores,
    /// `go to` (publishers) or `come from` (subscribers), for the errors
    way: &'static str,
}

/// A table of a node
pub(crate) struct RefTable {
    pub(crate) store: Arc<SymbolStore>,
    /// The `SymbolIdOf` fields of its symbols
    pub(crate) places: Vec<SymbolIdPlace>,
    /// By place: the index of its table
    pub(crate) refs: Vec<u32>,
}

impl RefTables {
    /// With `symbols` in the params: its table, and those that the `SymbolIdOf` fields of its symbols name. An error at
    /// `symbols` for a field whose table the engine doesn't have. `way`: `go to` for a publisher, `come from` for a
    /// subscriber.
    pub(crate) fn of_params<N: Node>(
        ctx: &NodeContext<'_, N>,
        params: &Value,
        way: &'static str,
    ) -> Result<Option<Self>, ConfigError> {
        let Some(main) = symbol_store(ctx, params)? else { return Ok(None) };
        let mut tables = Self { tables: Vec::new(), stores: ctx.symbol_stores(), way };
        tables.add(main).map_err(|e| params.get("symbols").unwrap_or(params).error(e))?;
        Ok(Some(tables))
    }

    /// The table of the messages' symbols
    pub(crate) fn main(&self) -> &Arc<SymbolStore> {
        &self.tables[0].store
    }

    /// The `SymbolIdOf` fields of a record type, and the index of the table of each: those that are new are added. `of`
    /// names the record, for the error.
    pub(crate) fn places_of(
        &mut self,
        info: &RecordInfo,
        of: &str,
    ) -> Result<(Vec<SymbolIdPlace>, Vec<u32>), String> {
        let places = info.symbol_id_places();
        let tables = places.iter().map(|place| self.table_of(place, of)).collect::<Result<_, _>>()?;
        Ok((places, tables))
    }

    /// A table, then those that the `SymbolIdOf` fields of its symbols name, if they are new. Returns its index.
    fn add(&mut self, store: Arc<SymbolStore>) -> Result<u32, String> {
        let index = self.tables.len() as u32;
        let info = store.info();
        self.tables.push(RefTable { store, places: Vec::new(), refs: Vec::new() });
        // Pushed first: a field that names its own table, or one before it, finds it
        let (places, refs) = self.places_of(info, &format!("symbol type {}", info.name))?;
        self.tables[index as usize].places = places;
        self.tables[index as usize].refs = refs;
        Ok(index)
    }

    /// The index of the table of the symbols that a field names, added if it is new
    fn table_of(&mut self, place: &SymbolIdPlace, of: &str) -> Result<u32, String> {
        let store = self.stores.of(place.symbols).map_err(|e| {
            format!(
                "the SymbolIdOf fields of {of} {} other processes by the symbols they name, and {e}",
                self.way
            )
        })?;
        match self.tables.iter().position(|table| Arc::ptr_eq(&table.store, &store)) {
            Some(at) => Ok(at as u32),
            None => self.add(store),
        }
    }
}
