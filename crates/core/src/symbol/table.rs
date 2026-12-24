use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

use super::key::hash_identity;
use super::{Symbol, SymbolError, SymbolHeader, SymbolId, SymbolStore, TableFull};
use crate::record::{RawRecord, RecordInfo};

/// The table of symbol type `S`, a view of the store of the engine. The store has the version of the config; `S` may be
/// an older version, or a parent type: they read the symbols as they are. A clone sees the same table.
pub struct SymbolTable<S: ?Sized> {
    store: Arc<SymbolStore>,
    _symbol: PhantomData<fn(&S)>,
}

fn check_view(table: &RecordInfo, view: &RecordInfo) -> Result<(), SymbolError> {
    let level = table.level(view.id).ok_or(SymbolError::NotA { table: table.name, view: view.name })?;
    // A view without arrays doesn't look at those of the table
    let reads = if view.arrays.is_empty() {
        level.size >= view.size && level.align >= view.align
    } else {
        level.reads_as(view)
    };
    if view.version > level.version || !reads {
        return Err(SymbolError::Newer { view: view.to_string(), table: level.to_string() });
    }
    if view.identity != table.identity {
        let identity = table.identity.and_then(|id| table.level(id)).map_or("another type", |info| info.name);
        return Err(SymbolError::Identity { table: table.name, identity, view: view.name });
    }
    Ok(())
}

impl<S: Symbol + ?Sized> SymbolTable<S> {
    /// Fails if `S` is not the type of the store or a parent of it, is newer than the store, or has another identity
    pub fn new(store: Arc<SymbolStore>) -> Result<Self, SymbolError> {
        check_view(store.info(), S::INFO)?;
        Ok(Self { store, _symbol: PhantomData })
    }

    #[inline]
    fn hash(key: &S::Header) -> u64 {
        hash_identity(key.identity())
    }

    #[inline]
    fn equal(raw: RawRecord<'_>, key: &S::Header) -> bool {
        // SAFETY: new() checked that the symbols of the store read as S
        unsafe { S::from_raw(raw) }.header().identity() == key.identity()
    }

    /// The ID of the symbol: a new one the first time, then the same one. The fields of the struct are copied, the
    /// arrays are empty with the capacities of the config. Fields of a derived type are 0 until a `get_index` of that
    /// type fills them: the first one does, later ones keep its values, and one with other values is logged.
    #[inline]
    pub fn get_index(&self, key: &S::Header) -> Result<SymbolId, TableFull> {
        self.get_index_with(key, |_| ())
    }

    /// The same. `fill` completes a new symbol, e.g. its arrays, before other threads can see it; after, only the
    /// fields of levels that no key filled yet change, in a new version. It must not add a symbol to the same table:
    /// the threads that do wait for each other.
    #[inline]
    pub fn get_index_with(&self, key: &S::Header, fill: impl FnOnce(&mut S)) -> Result<SymbolId, TableFull> {
        self.store.intern(
            bytemuck::bytes_of(key),
            Self::hash(key),
            |raw| Self::equal(raw, key),
            |ptr, len| {
                // SAFETY: intern() gives the only access to a slot, which reads as S (new())
                fill(unsafe { S::from_raw_mut(ptr, len) });
            },
        )
    }

    /// The ID of the symbol, if it is in the table. Takes no lock, and fills nothing.
    #[inline]
    pub fn find(&self, key: &S::Header) -> Option<SymbolId> {
        self.store.find(Self::hash(key), |raw| Self::equal(raw, key))
    }

    /// The symbol, `None` for an ID that is not in the table. The fields of the levels of `S` that no key filled yet
    /// are 0 ([`filled`](Self::filled)); a reference keeps the values it had, a later `get` has those of later fills.
    #[inline]
    pub fn get(&self, id: SymbolId) -> Option<&S> {
        // SAFETY: new() checked that the symbols of the store read as S
        self.store.get(id).map(|raw| unsafe { S::from_raw(raw) })
    }

    /// A symbol of the table. Panics for an ID that is not in it.
    #[inline]
    pub fn at(&self, id: SymbolId) -> &S {
        self.get(id).expect("the symbol is in the table")
    }

    /// Whether the fields of `S` are filled: by a `get_index` of `S`, or of a type derived from it. `false` for an ID
    /// that is not in the table.
    #[inline]
    pub fn filled(&self, id: SymbolId) -> bool {
        self.store.filled(id).is_some_and(|filled| filled as usize >= size_of::<S::Header>())
    }

    pub fn len(&self) -> u64 {
        self.store.len()
    }

    pub fn is_empty(&self) -> bool {
        self.store.is_empty()
    }

    pub fn capacity(&self) -> u64 {
        self.store.capacity()
    }

    pub fn store(&self) -> &Arc<SymbolStore> {
        &self.store
    }
}

impl<S: ?Sized> Clone for SymbolTable<S> {
    fn clone(&self) -> Self {
        Self { store: self.store.clone(), _symbol: PhantomData }
    }
}

impl<S: ?Sized> fmt::Debug for SymbolTable<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SymbolTable({:?})", self.store)
    }
}
