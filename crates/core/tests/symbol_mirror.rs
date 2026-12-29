//! A symbol store copies its symbols into a mirror, for other processes: here plain memory, which the tests read as
//! another process would. Miri runs them.

extern crate nodenative_core as nodenative;

use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::thread;

use nodenative::{MainSymbol, Record, SymbolError, SymbolId, SymbolMirror, SymbolStore, symbol};

#[symbol("m.Stock", version = 1)]
struct StockSym {
    #[parent]
    h: MainSymbol,
    currency: u32,
    lot_size: u32,
}

const MAIN: u32 = size_of::<MainSymbol>() as u32;
const STOCK: u32 = size_of::<StockSym>() as u32;

/// The memory of a mirror: the slots, what they filled, then the number of symbols, in words
struct Memory {
    words: Arc<[AtomicU64]>,
    slot_words: usize,
    filled_at: usize,
}

impl Memory {
    /// Memory for `capacity` symbols of `slot_size` bytes, and its mirror
    fn new(capacity: u64, slot_size: usize) -> (Self, SymbolMirror) {
        let slot_words = slot_size / 8;
        let filled_at = capacity as usize * slot_words;
        let len_at = filled_at + (capacity as usize).div_ceil(2);
        let words: Arc<[AtomicU64]> = (0..=len_at).map(|_| AtomicU64::new(0)).collect();
        // From the whole slice: a pointer from one word covers that word only
        let at =
            |word: usize| NonNull::new(words.as_ptr().wrapping_add(word).cast_mut().cast::<u8>()).unwrap();
        // SAFETY: the words have room for the slots, what they filled and the number, aligned to 8; the Arc they are
        // in keeps them, and the test only reads them
        let mirror = unsafe {
            SymbolMirror::new(at(0), at(filled_at), at(len_at), capacity, slot_size, Box::new(words.clone()))
        };
        (Self { words, slot_words, filled_at }, mirror)
    }

    /// With acquire, as a reader
    fn len(&self) -> u64 {
        self.words[self.words.len() - 1].load(Ordering::Acquire)
    }

    fn filled(&self, id: SymbolId) -> u32 {
        let filled = self.words[self.filled_at..].as_ptr().cast::<AtomicU32>();
        // SAFETY: the u32 of the symbol, in the words after the slots
        unsafe { (*filled.add(id.0 as usize)).load(Ordering::Acquire) }
    }

    fn slot(&self, id: SymbolId) -> Vec<u8> {
        let words = &self.words[id.0 as usize * self.slot_words..][..self.slot_words];
        words.iter().flat_map(|word| word.load(Ordering::Relaxed).to_ne_bytes()).collect()
    }

    /// The mirror has the symbols of the store, and what they filled
    fn check(&self, store: &SymbolStore) {
        assert_eq!(self.len(), store.len());
        for id in (0..store.len()).map(SymbolId) {
            assert_eq!(self.slot(id), store.get(id).unwrap().bytes(), "{id:?}");
            assert_eq!(Some(self.filled(id)), store.filled(id), "{id:?}");
        }
    }
}

fn stock(name: &str, currency: u32) -> StockSym {
    StockSym { h: MainSymbol::new(name).unwrap(), currency, lot_size: 100 }
}

/// A symbol whose first `filled` bytes are set
fn add(store: &SymbolStore, symbol: &StockSym, filled: u32) -> SymbolId {
    store.intern_received(STOCK, filled, bytemuck::bytes_of(symbol), &mut Vec::new()).unwrap()
}

#[test]
fn symbols_and_their_fills() {
    let mut store = SymbolStore::new(StockSym::INFO, 4, &[]).unwrap();
    let (memory, mirror) = Memory::new(4, store.slot_size());
    store.set_mirror(mirror).unwrap();
    assert_eq!(memory.len(), 0);
    let a = add(&store, &stock("A", 840), MAIN);
    memory.check(&store);
    assert_eq!((memory.len(), memory.filled(a)), (1, MAIN), "its name only");
    assert_eq!(&memory.slot(a)[..2], b"A\0");
    assert_eq!(add(&store, &stock("A", 840), STOCK), a);
    memory.check(&store);
    assert_eq!(memory.filled(a), STOCK, "filled");
    let b = add(&store, &stock("B", 978), STOCK);
    memory.check(&store);
    assert_eq!((memory.len(), memory.filled(b)), (2, STOCK));
    assert_eq!(add(&store, &stock("A", 1), STOCK), a, "other values fill nothing");
    memory.check(&store);
}

/// A fill that ends in the middle of a word, then one that starts there: the mirror has the whole words
#[test]
fn fills_inside_a_word() {
    let mut store = SymbolStore::new(StockSym::INFO, 4, &[]).unwrap();
    let (memory, mirror) = Memory::new(4, store.slot_size());
    store.set_mirror(mirror).unwrap();
    assert_eq!((MAIN % 8, STOCK - MAIN), (0, 8), "the currency and the lot size share a word");
    let a = add(&store, &stock("A", 840), MAIN);
    assert_eq!(add(&store, &stock("A", 840), MAIN + 4), a);
    memory.check(&store);
    assert_eq!(memory.filled(a), MAIN + 4, "the currency");
    assert_eq!(add(&store, &stock("A", 840), STOCK), a);
    memory.check(&store);
    let lot_size = &memory.slot(a)[MAIN as usize + 4..][..4];
    assert_eq!((memory.filled(a), lot_size), (STOCK, &100u32.to_ne_bytes()[..]), "then the lot size");
}

/// The symbols that the store has when it gets a mirror are copied into it, in their last version
#[test]
fn symbols_from_before() {
    let mut store = SymbolStore::new(StockSym::INFO, 4, &[]).unwrap();
    let a = add(&store, &stock("A", 840), MAIN);
    add(&store, &stock("B", 978), STOCK);
    add(&store, &stock("A", 840), STOCK);
    let (memory, mirror) = Memory::new(4, store.slot_size());
    store.set_mirror(mirror).unwrap();
    memory.check(&store);
    assert_eq!((memory.len(), memory.filled(a)), (2, STOCK));
    let currency = &memory.slot(a)[MAIN as usize..][..4];
    assert_eq!(currency, 840u32.to_ne_bytes(), "a field that a fill wrote");
    add(&store, &stock("C", 392), STOCK);
    memory.check(&store);
}

#[test]
fn a_mirror_of_another_size() {
    let mut store = SymbolStore::new(StockSym::INFO, 4, &[]).unwrap();
    let slot = store.slot_size();
    for (capacity, slot_size) in [(3, slot), (4, slot + 8)] {
        let (_memory, mirror) = Memory::new(capacity, slot_size);
        assert_eq!(format!("{mirror:?}"), format!("SymbolMirror({capacity} symbols of {slot_size} bytes)"));
        let error = store.set_mirror(mirror).unwrap_err();
        assert_eq!(
            error,
            SymbolError::Mirror {
                table: "m.Stock",
                capacity: 4,
                slot_size: slot,
                mirror_capacity: capacity,
                mirror_slot_size: slot_size
            }
        );
        assert_eq!(
            error.to_string(),
            format!(
                "symbol table m.Stock has room for 4 symbols of {slot} bytes, its mirror for {capacity} of {slot_size}"
            )
        );
    }
}

/// A reader of the mirror sees every symbol below the number whole, and the fields that it filled
#[test]
fn a_reader_while_threads_add() {
    let symbols = if cfg!(miri) { 16 } else { 1000 };
    let mut store = SymbolStore::new(StockSym::INFO, 2 * symbols, &[]).unwrap();
    let (memory, mirror) = Memory::new(2 * symbols, store.slot_size());
    store.set_mirror(mirror).unwrap();
    let store = Arc::new(store);
    let done = AtomicBool::new(false);
    thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let mut seen = 0;
            while !done.load(Ordering::Acquire) || seen < memory.len() {
                let len = memory.len();
                // All of them each time: their fills come later
                for id in (0..len).map(SymbolId) {
                    let filled = memory.filled(id);
                    let slot = memory.slot(id);
                    assert!(slot[0] == b'A' || slot[0] == b'B', "{slot:?}");
                    assert!(filled >= MAIN);
                    // The currency of the fill, once filled says so
                    let currency = u32::from_ne_bytes(slot[MAIN as usize..][..4].try_into().unwrap());
                    assert!(filled < STOCK || currency == 2, "{filled} {currency}");
                }
                seen = len;
            }
            seen
        });
        let adders: Vec<_> = b"AB"
            .iter()
            .map(|&first| {
                let store = &store;
                scope.spawn(move || {
                    for k in 0..symbols {
                        let name = format!("{}{k}", char::from(first));
                        add(store, &stock(&name, 1), MAIN);
                        add(store, &stock(&name, 2), STOCK);
                    }
                })
            })
            .collect();
        adders.into_iter().for_each(|adder| adder.join().unwrap());
        done.store(true, Ordering::Release);
        assert_eq!(reader.join().unwrap(), 2 * symbols);
    });
    memory.check(&store);
}
