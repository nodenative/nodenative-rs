//! A field that names a symbol of a table, and the tables that give its text

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::sync::Arc;

use bytemuck::{Pod, Zeroable};

use super::{Symbol, SymbolId, SymbolStore};
use crate::record::RecordInfo;

/// A field that names a symbol of type `T` without carrying its fields: the ID of the symbol, 8 bytes. An order names
/// the parameters it was sent with, kept once in their table. See `doc/symbols.md`.
///
/// ```
/// # extern crate nodenative_core as nodenative;
/// use nodenative::{MainSymbol, SymbolId, SymbolRef, message, symbol};
///
/// #[symbol("risk.Flow", version = 1)]
/// struct RiskFlowSym {
///     #[parent]
///     h: MainSymbol,
///     max_qty: i64,
/// }
///
/// #[message("trading.OrderRequest", version = 1)]
/// struct OrderRequestMsg {
///     order_id: u64,
///     risk_flow: SymbolRef<RiskFlowSym>,
/// }
///
/// let mut request = OrderRequestMsg { order_id: 1, risk_flow: SymbolRef::default() };
/// assert_eq!(request.risk_flow.value, SymbolId::UNDEFINED);
/// request.risk_flow = SymbolRef::new(SymbolId(2));
/// assert_eq!(request.risk_flow.value, SymbolId(2));
/// ```
///
/// [`SymbolId::UNDEFINED`] by default. A record made from bytes has their value, as its other fields: 0 in a field
/// that an older version of a message doesn't have, or in a zeroed record. The symbol is in the table of `T`, or in
/// the only table of a type derived from `T`. The text forms write the text of the symbol when they have the
/// [`SymbolTables`] of an engine, else its ID. An ID is one of its process.
#[repr(transparent)]
pub struct SymbolRef<T: ?Sized> {
    /// The ID of the symbol in its table
    pub value: SymbolId,
    _symbol: PhantomData<fn() -> T>,
}

impl<T: Symbol + ?Sized> SymbolRef<T> {
    /// The symbol of this ID
    pub const fn new(value: SymbolId) -> Self {
        Self { value, _symbol: PhantomData }
    }

    /// The type of the symbols it names, for the field of a record
    pub(crate) fn symbol_type() -> &'static RecordInfo {
        T::INFO
    }
}

impl<T: Symbol + ?Sized> Default for SymbolRef<T> {
    /// [`SymbolId::UNDEFINED`]
    fn default() -> Self {
        Self::new(SymbolId::UNDEFINED)
    }
}

// By hand: derives would ask the same of `T`
impl<T: ?Sized> Clone for SymbolRef<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T: ?Sized> Copy for SymbolRef<T> {}

impl<T: ?Sized> PartialEq for SymbolRef<T> {
    fn eq(&self, other: &Self) -> bool {
        self.value == other.value
    }
}

impl<T: ?Sized> Eq for SymbolRef<T> {}

impl<T: ?Sized> PartialOrd for SymbolRef<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T: ?Sized> Ord for SymbolRef<T> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.value.cmp(&other.value)
    }
}

impl<T: ?Sized> Hash for SymbolRef<T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.value.hash(state);
    }
}

impl<T: ?Sized> fmt::Debug for SymbolRef<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SymbolRef({})", self.value)
    }
}

// SAFETY: one `SymbolId`, which is Pod, and a PhantomData of no size: `repr(transparent)`
unsafe impl<T: ?Sized + 'static> Zeroable for SymbolRef<T> {}
// SAFETY: as Zeroable: the bytes of a `SymbolId`, any of them, without padding
unsafe impl<T: ?Sized + 'static> Pod for SymbolRef<T> {}

/// The symbol tables of a process, for the [`SymbolRef`] fields of records in their text forms
/// (`Engine::symbol_tables()`)
pub trait SymbolTables {
    /// The table of a symbol type, or the only table of a type derived from it: `None` if there is none
    fn find(&self, symbol_type: &RecordInfo) -> Option<Arc<SymbolStore>>;
}

/// Tables of distinct types
impl SymbolTables for Vec<Arc<SymbolStore>> {
    fn find(&self, symbol_type: &RecordInfo) -> Option<Arc<SymbolStore>> {
        if let Some(own) = self.iter().find(|store| store.info().id == symbol_type.id) {
            return Some(own.clone());
        }
        let mut derived = self.iter().filter(|store| store.info().level(symbol_type.id).is_some());
        match (derived.next(), derived.next()) {
            (Some(only), None) => Some(only.clone()),
            _ => None,
        }
    }
}
