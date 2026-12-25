use std::ops::Range;
use std::sync::Arc;

use super::{SymbolId, SymbolStore};

/// A symbol of a table that was added, or more of whose levels were filled
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SymbolChange {
    pub id: SymbolId,
    /// [`SymbolStore::filled`] when it was read
    pub filled: u32,
}

/// Reads the changes of a table on one thread, e.g. to publish them (the `SymbolPublisher` node): each symbol when it
/// is added, then again each time more of its levels are filled (two fills between polls come as one), first the
/// symbols in the table when it is created. It takes no lock, and costs the threads that add and fill symbols nothing:
/// they write the log of the table anyway. A reader that falls more than
/// [`SymbolStore::CHANGE_LOG_SIZE`] changes behind reads the whole table again ([`rescans`](Self::rescans)), and gets
/// each symbol that changed meanwhile, as it is now.
///
/// ```
/// # use std::sync::Arc;
/// # use nodenative_core::{MainSymbol, Record, SymbolChanges, SymbolStore, SymbolTable};
/// let store = Arc::new(SymbolStore::new(MainSymbol::INFO, 16, &[]).unwrap());
/// let names = SymbolTable::<MainSymbol>::new(store.clone()).unwrap();
/// let aapl = names.get_index(&MainSymbol::new("AAPL").unwrap()).unwrap();
/// let mut changes = SymbolChanges::new(store.clone());
/// let mut seen = Vec::new();
/// assert_eq!(changes.poll(256, |change| seen.push(change.id)), 1);
/// assert_eq!(seen, [aapl]);
/// assert_eq!(changes.poll(256, |_| ()), 0, "nothing new");
/// ```
pub struct SymbolChanges {
    store: Arc<SymbolStore>,
    /// The next change of the log to read
    next: u64,
    /// The symbols still to read after a rescan
    scan: Range<u64>,
    rescans: u64,
    /// `filled` of each symbol when it was last given, `NEVER` if never
    given: Vec<u32>,
}

/// In `given`: a symbol not given yet
const NEVER: u32 = u32::MAX;

/// Entries of the log read before their check
const BATCH: usize = 64;

impl SymbolChanges {
    /// From the symbols in the table now, which the first polls give
    pub fn new(store: Arc<SymbolStore>) -> Self {
        let mut changes = Self { store, next: 0, scan: 0..0, rescans: 0, given: Vec::new() };
        changes.rescan();
        changes.rescans = 0;
        changes
    }

    pub fn store(&self) -> &Arc<SymbolStore> {
        &self.store
    }

    /// Times it fell behind the log and read the whole table again
    pub fn rescans(&self) -> u64 {
        self.rescans
    }

    /// Calls `f` with the next changes, at most `max` of them: returns how many. `f` may add and fill symbols, those
    /// of this table too.
    pub fn poll(&mut self, max: usize, mut f: impl FnMut(SymbolChange)) -> usize {
        let mut n = 0;
        while n < max {
            if let Some(id) = self.scan.next() {
                if let Some(change) = self.take(id) {
                    f(change);
                    n += 1;
                }
                continue;
            }
            let end = self.store.changes(); // acquire: the symbols and fills of these changes are written
            if end == self.next {
                break;
            }
            // At most one change of `f` per entry
            let count = (end - self.next).min((max - n) as u64).min(BATCH as u64) as usize;
            let mut ids = [0; BATCH];
            for (i, id) in ids[..count].iter_mut().enumerate() {
                *id = self.store.logged(self.next + i as u64);
            }
            // A later change that wrote over one of these entries claimed its place first: the acquire of its entry
            // shows the claim, and so does the count of a reader more than the log behind. The IDs read are then not
            // all those of the changes from `next`, and may be of a symbol that is not there yet.
            if self.store.change_claim() > self.next + SymbolStore::CHANGE_LOG_SIZE {
                self.rescan();
                continue;
            }
            self.next += count as u64;
            for &id in &ids[..count] {
                if let Some(change) = self.take(id) {
                    f(change);
                    n += 1;
                }
            }
        }
        n
    }

    /// The log from here on, and the table as it is now: a change in between comes twice, the second time without
    /// effect
    fn rescan(&mut self) {
        self.next = self.store.changes();
        self.scan = 0..self.store.len();
        self.rescans += 1;
    }

    /// The change of a symbol, if more of it is filled than when it was last given
    fn take(&mut self, id: u64) -> Option<SymbolChange> {
        let filled = self.store.filled(SymbolId(id))?; // acquire: the symbol and its fill are written
        let index = id as usize;
        if index >= self.given.len() {
            self.given.resize(index + 1, NEVER);
        }
        let given = &mut self.given[index];
        if *given != NEVER && filled <= *given {
            return None;
        }
        *given = filled;
        Some(SymbolChange { id: SymbolId(id), filled })
    }
}

impl std::fmt::Debug for SymbolChanges {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SymbolChanges")
            .field("store", &self.store)
            .field("next", &self.next)
            .field("rescans", &self.rescans)
            .finish_non_exhaustive()
    }
}
