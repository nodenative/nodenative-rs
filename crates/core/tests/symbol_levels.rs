//! Symbols of another process whose table is of another level of the hierarchy: the levels of a type, the start of the
//! struct that two tables have in common, and the records read from it. The cases of `SymbolHierarchy_test.cpp` of the
//! C++ nodenative.

extern crate nodenative_core as nodenative;

use std::sync::{Arc, Barrier};

use nodenative::{
    Dim, Flex, Interned, MainSymbol, Record, RecordId, RecordInfo, Symbol, SymbolId, SymbolLevel,
    SymbolStore, SymbolTable, TableFull, element, symbol,
};

#[symbol("h.Stock", version = 1)]
struct StockSym {
    #[parent]
    h: MainSymbol,
    currency: u32,
    lot_size: u32,
}

#[symbol("h.Stock", version = 2)]
struct StockV2Sym {
    #[parent]
    h: MainSymbol,
    currency: u32,
    lot_size: u32,
    tick_size: f64,
}

/// A third level
#[symbol("h.Option", version = 1)]
struct OptionSym {
    #[parent]
    h: StockSym,
    strike: i64,
}

#[symbol("h.Future", version = 1)]
struct FutureSym {
    #[parent]
    h: MainSymbol,
    expiry: u64,
}

#[element]
struct VenueRef {
    venue: u64,
}

/// Arrays declared after the parent
#[symbol("h.Listed", version = 1, arrays(venues: VenueRef))]
struct ListedSym {
    #[parent]
    h: MainSymbol,
    lot_size: u32,
    _pad0: u32,
}

/// Tells its symbols apart with more than the name
#[symbol("h.Ticker", version = 1, own_identity)]
#[derive(PartialEq, Eq, Hash)]
struct TickerSym {
    #[parent]
    h: MainSymbol,
    exchange: u32,
    _pad0: u32,
}

fn table<S: Symbol + ?Sized>(capacity: u64, max_dims: &[u32]) -> SymbolTable<S> {
    SymbolTable::new(Arc::new(SymbolStore::new(S::INFO, capacity, max_dims).unwrap())).unwrap()
}

fn name(text: &str) -> MainSymbol {
    MainSymbol::new(text).unwrap()
}

const fn size<T>() -> u32 {
    size_of::<T>() as u32
}

#[test]
fn levels() {
    let level = |info: &RecordInfo| SymbolLevel { type_id: info.id, version: info.version, size: info.size };
    assert_eq!(
        OptionSym::INFO.symbol_levels(),
        [level(OptionSym::INFO), level(StockSym::INFO), level(MainSymbol::INFO)]
    );
    assert_eq!(
        OptionSym::INFO.symbol_levels()[1],
        SymbolLevel { type_id: RecordId::of("h.Stock"), version: 1, size: size::<StockSym>() }
    );
    assert_eq!(OptionSym::INFO.identity_level(), 2, "the name");
    assert_eq!(TickerSym::INFO.identity_level(), 0, "its own");
    assert_eq!(MainSymbol::INFO.identity_level(), 0);
}

/// The start of the struct of the most detailed type both have, in the smaller version
#[test]
fn common_prefix() {
    let prefix = |theirs: &RecordInfo, ours: &RecordInfo| {
        let levels = theirs.symbol_levels();
        ours.common_prefix(&levels, Some(levels[theirs.identity_level() as usize].type_id))
    };
    assert_eq!(prefix(OptionSym::INFO, OptionSym::INFO), size::<OptionSym>());
    assert_eq!(prefix(OptionSym::INFO, StockSym::INFO), size::<StockSym>(), "a parent reads its start");
    assert_eq!(prefix(StockSym::INFO, OptionSym::INFO), size::<StockSym>(), "the rest is not filled");
    assert_eq!(prefix(OptionSym::INFO, FutureSym::INFO), size::<MainSymbol>(), "siblings: the name");
    assert_eq!(prefix(OptionSym::INFO, MainSymbol::INFO), size::<MainSymbol>());
    assert_eq!(prefix(StockV2Sym::INFO, OptionSym::INFO), size::<StockSym>(), "the older version");
    assert_eq!(prefix(StockSym::INFO, StockV2Sym::INFO), size::<StockSym>());
    assert_eq!(prefix(StockV2Sym::INFO, StockSym::INFO), size::<StockSym>());
    // A table would merge the symbols that the other keeps apart, or keep apart those it merges
    assert_eq!(prefix(TickerSym::INFO, StockSym::INFO), 0);
    assert_eq!(prefix(StockSym::INFO, TickerSym::INFO), 0);
    assert_eq!(prefix(TickerSym::INFO, TickerSym::INFO), size::<TickerSym>());

    // Their type alone, from an older process: of ours or a parent, with the identity of that type here
    let stock = SymbolLevel { type_id: StockSym::INFO.id, version: 1, size: size::<StockSym>() };
    assert_eq!(OptionSym::INFO.common_prefix(&[stock], None), size::<StockSym>());
    let option = SymbolLevel { type_id: OptionSym::INFO.id, version: 1, size: size::<OptionSym>() };
    assert_eq!(StockSym::INFO.common_prefix(&[option], None), 0, "its parents are not known");
    let main = SymbolLevel { type_id: MainSymbol::INFO.id, version: 1, size: size::<MainSymbol>() };
    assert_eq!(
        TickerSym::INFO.common_prefix(&[main], None),
        0,
        "a parent that tells symbols apart in another way"
    );
    let other = SymbolLevel { type_id: RecordId::of("h.Other"), version: 1, size: 8 };
    assert_eq!(OptionSym::INFO.common_prefix(&[other], None), 0);
    assert_eq!(OptionSym::INFO.common_prefix(&[], None), 0);
}

/// A symbol of a parent fills the fields of that level only; one of a derived type gives the fields of ours
#[test]
fn received_of_another_level() {
    let mut key = Vec::new();
    let options = table::<OptionSym>(4, &[]);
    let store = options.store();
    let stock = StockSym { h: name("A"), currency: 840, lot_size: 100 };
    let a = store
        .intern_received(size::<StockSym>(), size::<StockSym>(), bytemuck::bytes_of(&stock), &mut key)
        .unwrap();
    assert_eq!(store.filled(a), Some(size::<StockSym>()));
    assert_eq!((options.at(a).h.currency, options.at(a).strike), (840, 0));
    assert!(!options.filled(a));

    let named = StockSym { h: name("B"), currency: 978, lot_size: 10 };
    let bytes = bytemuck::bytes_of(&named);
    let b = store.intern_received(size::<StockSym>(), size::<MainSymbol>(), bytes, &mut key).unwrap();
    assert_eq!(store.filled(b), Some(size::<MainSymbol>()), "only what the other table filled");
    assert_eq!(options.at(b).h.currency, 0);
    assert_eq!(
        store.intern_received(size::<StockSym>(), size::<StockSym>(), bytes, &mut key),
        Ok(b),
        "fills the rest"
    );
    assert_eq!((store.filled(b), options.at(b).h.currency), (Some(size::<StockSym>()), 978));

    let stocks = table::<StockSym>(4, &[]);
    let option = OptionSym { h: StockSym { h: name("C"), currency: 392, lot_size: 1 }, strike: 150 };
    let bytes = bytemuck::bytes_of(&option);
    let c = stocks.store().intern_received(size::<StockSym>(), size::<OptionSym>(), bytes, &mut key).unwrap();
    assert_eq!(stocks.store().filled(c), Some(size::<StockSym>()));
    assert!(stocks.filled(c));
    assert_eq!(stocks.at(c).currency, 392);
}

/// The arrays come with the struct of the type that declares them: a parent's has no descriptors to read
#[test]
fn arrays_of_another_level() {
    let listed = table::<Flex<ListedSym>>(4, &[3]);
    let store = listed.store();
    let info = store.info();
    let mut key = Vec::new();
    assert!(!info.has_descriptors(size::<MainSymbol>()));
    assert!(info.has_descriptors(info.size));
    assert!(info.has_descriptors(info.dims_offset + size_of::<Dim>() as u32), "up to their end");
    assert!(!info.has_descriptors(info.dims_offset + size_of::<Dim>() as u32 - 1));
    assert!(!MainSymbol::INFO.has_descriptors(u32::MAX), "no arrays");

    // Nothing after the name to read
    let vod = name("VOD");
    let main = size::<MainSymbol>();
    let id = store.intern_received(main, main, bytemuck::bytes_of(&vod), &mut key).unwrap();
    assert!(listed.at(id).array(ListedSym::VENUES).is_empty());
    assert_eq!(info.dim(store.get(id).unwrap().bytes(), 0).capacity, 3, "of the table");

    // From another table of the type: its arrays, compacted after its struct
    let mut bp = ListedSym::boxed(2);
    (bp.h, bp.lot_size) = (name("BP"), 5);
    for venue in [7, 8] {
        bp.array_mut(ListedSym::VENUES).push(VenueRef { venue }).unwrap();
    }
    let bytes = bp.raw().bytes();
    let mut words = vec![0u64; bytes.len().div_ceil(8)];
    bytemuck::cast_slice_mut::<u64, u8>(&mut words)[..bytes.len()].copy_from_slice(bytes);
    let bytes = &bytemuck::cast_slice::<u64, u8>(&words)[..bytes.len()];
    assert!(info.check_received(info.size, bytes));
    let id = store.intern_received(info.size, info.size, bytes, &mut key).unwrap();
    let venues = listed.at(id).array(ListedSym::VENUES);
    assert_eq!(venues.iter().map(|venue| venue.venue).collect::<Vec<_>>(), [7, 8]);
}

/// Each field of a symbol is filled once: a record with other values for fields that the symbol filled fills nothing,
/// and says so. The same values fill the next levels. As `internRecordIfSame` of the C++ nodenative.
#[test]
fn received_if_same() {
    let mut key = Vec::new();
    let options = table::<OptionSym>(2, &[]);
    let store = options.store();
    let (stock_size, option_size) = (size::<StockSym>(), size::<OptionSym>());
    let mut add =
        |record: &[u8], from_size| store.intern_received_if_same(from_size, from_size, record, &mut key);

    let stock = StockSym { h: name("A"), currency: 840, lot_size: 100 };
    let a = add(bytemuck::bytes_of(&stock), stock_size).unwrap();
    assert!(!a.differs, "added");
    assert_eq!(add(bytemuck::bytes_of(&stock), stock_size), Ok(a), "the same values");
    let other = StockSym { currency: 978, ..stock };
    assert_eq!(add(bytemuck::bytes_of(&other), stock_size), Ok(Interned { differs: true, ..a }), "filled");
    assert_eq!(options.at(a.id).h.currency, 840);

    // The next level, with other values for the filled fields: nothing is filled
    let option = OptionSym { h: other, strike: 150 };
    assert_eq!(add(bytemuck::bytes_of(&option), option_size), Ok(Interned { differs: true, ..a }));
    assert_eq!((store.filled(a.id), options.at(a.id).strike), (Some(stock_size), 0));
    let option = OptionSym { h: stock, strike: 150 };
    assert_eq!(add(bytemuck::bytes_of(&option), option_size), Ok(a), "the same values: filled");
    assert_eq!((store.filled(a.id), options.at(a.id).strike), (Some(option_size), 150));
    let option = OptionSym { h: stock, strike: 155 };
    assert_eq!(add(bytemuck::bytes_of(&option), option_size), Ok(Interned { differs: true, ..a }));
    assert_eq!(options.at(a.id).strike, 150);

    // A parent's struct has nothing to compare with the next levels
    let b = add(bytemuck::bytes_of(&name("B")), size::<MainSymbol>()).unwrap();
    assert!(!b.differs);
    assert_eq!(add(bytemuck::bytes_of(&StockSym { h: name("B"), ..stock }), stock_size), Ok(b));
    assert_eq!(add(bytemuck::bytes_of(&name("B")), size::<MainSymbol>()), Ok(b));
    assert_eq!(add(bytemuck::bytes_of(&name("C")), size::<MainSymbol>()), Err(TableFull("h.Option")));

    // Without if_same, the record fills the next level, and the filled fields keep their values
    let mut key = Vec::new();
    let option = OptionSym { h: StockSym { h: name("B"), ..other }, strike: 7 };
    assert_eq!(
        store.intern_received(option_size, option_size, bytemuck::bytes_of(&option), &mut key),
        Ok(b.id)
    );
    assert_eq!((options.at(b.id).h.currency, options.at(b.id).strike), (840, 7));

    // A table whose symbols were all added whole compares the values of the slot
    let whole = table::<OptionSym>(2, &[]);
    let store = whole.store();
    let mut add = |record: &[u8]| store.intern_received_if_same(option_size, option_size, record, &mut key);
    let vod = OptionSym { h: StockSym { h: name("VOD"), ..stock }, strike: 1 };
    let added = add(bytemuck::bytes_of(&vod)).unwrap();
    assert_eq!(add(bytemuck::bytes_of(&vod)), Ok(added));
    assert_eq!(
        add(bytemuck::bytes_of(&OptionSym { strike: 2, ..vod })),
        Ok(Interned { differs: true, ..added })
    );
    assert_eq!(whole.at(added.id).strike, 1);
}

/// Two threads add the same symbols, one with the stock's level, the other with the option's level and another
/// currency: whichever comes first, the other fills nothing, also when it finds the symbol under the lock, added
/// meanwhile
#[test]
fn received_if_same_on_two_threads() {
    let symbols: u64 = if cfg!(miri) { 20 } else { 2000 };
    let options = table::<OptionSym>(symbols, &[]);
    let store = options.store();
    let names: Vec<MainSymbol> = (0..symbols).map(|i| name(&format!("S{i}"))).collect();
    let ready = Barrier::new(2);
    let add = |h: MainSymbol, currency, strike: Option<i64>| {
        let stock = StockSym { h, currency, lot_size: 100 };
        let option = OptionSym { h: stock, strike: strike.unwrap_or(0) };
        let from_size = if strike.is_some() { size::<OptionSym>() } else { size::<StockSym>() };
        let bytes = &bytemuck::bytes_of(&option)[..from_size as usize];
        store.intern_received_if_same(from_size, from_size, bytes, &mut Vec::new()).unwrap();
    };
    // Both at each symbol at once: one adds it while the other waits for the lock, then finds it under the lock
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for &h in &names {
                ready.wait();
                add(h, 840, None);
            }
        });
        for &h in &names {
            ready.wait();
            add(h, 978, Some(1));
        }
    });
    assert_eq!(store.len(), symbols);
    for id in 0..symbols {
        let option = options.at(SymbolId(id));
        let values = (option.h.currency, option.strike);
        assert!(values == (840, 0) || values == (978, 1), "{}: {values:?}", option.h.h.name());
    }
}
