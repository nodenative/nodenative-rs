//! The symbols of a message name: each publisher, subscriber and reader names the symbol type of the messages, and the
//! start checks that those of a name fit together. See `doc/nodes.md`, "Symbols of a message".

use std::fmt;
use std::sync::Arc;

use crate::record::{Record, RecordInfo};
use crate::symbol::{Symbol, SymbolId, SymbolIdOf, SymbolStore};

/// The symbol type of messages about no symbol: `ctx.publisher::<StatusMsg, NoSymbol>("Status", &[])`. Their
/// [`SymbolId`](crate::SymbolId) is `UNDEFINED`, or a number of their own that is not the ID of a symbol.
#[derive(Clone, Copy, Debug)]
pub enum NoSymbol {}

/// A symbol type, or [`NoSymbol`]: what the messages of a name are about
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a symbol type",
    note = "name a type declared with `#[symbol]`, or `NoSymbol` for messages about no symbol"
)]
pub trait MsgSymbol {
    /// The ID of a symbol of this type, as a [`Publisher`](crate::Publisher) and the handlers of a subscriber take it:
    /// [`SymbolIdOf<Self>`](crate::SymbolIdOf), checked by the compiler. A [`SymbolId`] for [`NoSymbol`]: any number.
    type Id: Copy + fmt::Debug;

    /// What a publisher or subscriber that names this type names
    fn msg_symbols() -> MsgSymbols;

    /// The ID that the dispatcher carries
    fn to_symbol_id(id: Self::Id) -> SymbolId;

    /// A [`SymbolId`] of this type's table as an [`Id`](Self::Id): `StockSym::from_symbol_id(stocks.get_index(&key)?)`
    fn from_symbol_id(symbol: SymbolId) -> Self::Id;
}

impl<S: Symbol + ?Sized> MsgSymbol for S {
    type Id = SymbolIdOf<S>;

    fn msg_symbols() -> MsgSymbols {
        MsgSymbols::Type(<S as Record>::INFO)
    }

    #[inline(always)]
    fn to_symbol_id(id: SymbolIdOf<S>) -> SymbolId {
        id.id
    }

    #[inline(always)]
    fn from_symbol_id(symbol: SymbolId) -> SymbolIdOf<S> {
        SymbolIdOf::new(symbol)
    }
}

impl MsgSymbol for NoSymbol {
    type Id = SymbolId;

    fn msg_symbols() -> MsgSymbols {
        MsgSymbols::None
    }

    #[inline(always)]
    fn to_symbol_id(id: SymbolId) -> SymbolId {
        id
    }

    #[inline(always)]
    fn from_symbol_id(symbol: SymbolId) -> SymbolId {
        symbol
    }
}

/// The symbols that a publisher, subscriber or reader of a message name names. The engine checks at the start that
/// those of a name fit together ([`fit`](Self::fit)): one table, any of its levels and versions, or none.
#[derive(Clone, Debug)]
pub enum MsgSymbols {
    /// A node that carries the messages without reading their symbols, e.g. a Disruptor
    Any,
    /// Messages about no symbol: [`NoSymbol`]
    None,
    /// A symbol type: any level or version of the table whose IDs the messages carry
    Type(&'static RecordInfo),
    /// The table of a node (its `symbols` param). `or_none`: messages about no symbol too, for a node of the config
    /// that carries several names and keeps their messages by symbol (those without one share a key), or gives the
    /// names of their symbols.
    Table { store: Arc<SymbolStore>, or_none: bool },
}

impl MsgSymbols {
    /// What a publisher or subscriber of `S` names
    pub fn of<S: MsgSymbol + ?Sized>() -> Self {
        S::msg_symbols()
    }

    /// The symbols of a node's table, or [`Any`](Self::Any) without one, for a node that carries several names: also
    /// those about no symbol
    pub fn table_or_any(store: Option<&Arc<SymbolStore>>) -> Self {
        store.map_or(Self::Any, |store| Self::Table { store: store.clone(), or_none: true })
    }

    /// The symbol type, of `Type` or `Table`
    pub fn info(&self) -> Option<&'static RecordInfo> {
        match self {
            Self::Type(info) => Some(info),
            Self::Table { store, .. } => Some(store.info()),
            Self::Any | Self::None => None,
        }
    }

    /// A table that takes messages about no symbol too
    fn or_none(&self) -> bool {
        matches!(self, Self::Table { or_none: true, .. })
    }

    /// The symbols of a message name, from what its publishers, subscribers and readers name, in this order, each with
    /// who names them (`publisher feed`): the most derived symbol type, none, or any if they all carry any. The levels
    /// and versions of one table fit together: an ID is the same symbol in all of them. A table that takes messages
    /// about no symbol too fits if the others name none.
    ///
    /// The error says why they don't fit, with who names each: `equity.Stock for publisher feed; equity.Order for
    /// subscriber risk`, for types of two tables (neither is a level of the other), or a type and none.
    pub fn fit(named: &[(String, MsgSymbols)]) -> Result<Self, String> {
        let mut found = Self::Any;
        let mut fits = true;
        // Those that take messages about no symbol too come last: they fit if the others name none
        for late in [false, true] {
            for (_, symbols) in named {
                if matches!(symbols, Self::Any)
                    || symbols.or_none() != late
                    || (late && matches!(found, Self::None))
                {
                    continue;
                }
                match (found.info(), symbols.info()) {
                    _ if matches!(found, Self::Any) => found = symbols.clone(),
                    (None, None) => {}
                    (None, Some(_)) | (Some(_), None) => fits = false,
                    (Some(known), Some(info)) => {
                        if info.id == known.id {
                            if info.version > known.version {
                                found = symbols.clone();
                            }
                        } else if info.level(known.id).is_some() {
                            found = symbols.clone(); // derived from the one found
                        } else if known.level(info.id).is_none() {
                            fits = false; // neither is a level of the other
                        }
                    }
                }
            }
        }
        if fits {
            return Ok(found);
        }
        // Each symbols with who names them, in the order they come
        let mut listed: Vec<(String, String)> = Vec::new();
        for (who, symbols) in named {
            if matches!(symbols, Self::Any) || (symbols.or_none() && matches!(found, Self::None)) {
                continue;
            }
            let text = symbols.to_string();
            match listed.iter_mut().find(|(known, _)| *known == text) {
                Some((_, whom)) => *whom += &format!(", {who}"),
                None => listed.push((text, who.clone())),
            }
        }
        Err(listed.iter().map(|(text, who)| format!("{text} for {who}")).collect::<Vec<_>>().join("; "))
    }
}

/// The same type and version; the same table, which takes messages about no symbol or not
impl PartialEq for MsgSymbols {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Any, Self::Any) | (Self::None, Self::None) => true,
            (Self::Type(a), Self::Type(b)) => a.id == b.id && a.version == b.version,
            (Self::Table { store: a, or_none: x }, Self::Table { store: b, or_none: y }) => {
                Arc::ptr_eq(a, b) && x == y
            }
            _ => false,
        }
    }
}

impl Eq for MsgSymbols {}

/// The type name (`equity.Stock`, `equity.Stock or none`), `none` or `any`
impl fmt::Display for MsgSymbols {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Any => f.write_str("any"),
            Self::None => f.write_str("none"),
            Self::Type(info) => f.write_str(info.name),
            Self::Table { store, or_none } => {
                write!(f, "{}{}", store.info().name, if *or_none { " or none" } else { "" })
            }
        }
    }
}
