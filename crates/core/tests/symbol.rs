extern crate nodenative_core as nodenative;

use std::hash::{Hash, Hasher};
use std::sync::{Arc, Barrier};

use nodenative::{
    Flex, MainSymbol, NameTooLong, Record, RecordId, Symbol, SymbolError, SymbolId, SymbolStore, SymbolTable,
    TableFull, element, message, symbol,
};

#[symbol("venue", version = 1)]
#[derive(Debug, PartialEq, Eq, Hash)]
struct VenueSym {
    mic: [u8; 8],
}

/// All symbols have the same hash: `Eq` tells them apart
#[symbol("test.Collide", version = 1)]
#[derive(PartialEq, Eq)]
struct CollideSym {
    key: u64,
}
impl Hash for CollideSym {
    fn hash<H: Hasher>(&self, state: &mut H) {
        7.hash(state);
    }
}

#[element]
struct Listing {
    venue: SymbolId,
    lot_size: u64,
}

#[symbol("equity.Stock", version = 1, arrays(listings: Listing))]
struct StockSym {
    #[parent]
    h: MainSymbol,
    currency: u64,
}

#[symbol("equity.Stock", version = 2, arrays(listings: Listing))]
struct StockV2Sym {
    #[parent]
    h: MainSymbol,
    currency: u64,
    tick_size: f64,
}

#[symbol("equity.Option", version = 1, inherit_arrays)]
struct OptionSym {
    #[parent]
    h: StockSym,
    strike: i64,
}

/// Tells its symbols apart with more than the name
#[symbol("equity.Ticker", version = 1, own_identity)]
#[derive(PartialEq, Eq, Hash)]
struct TickerSym {
    #[parent]
    h: MainSymbol,
    exchange: u64,
}

fn table<S: Symbol + ?Sized>(capacity: u64, max_dims: &[u32]) -> SymbolTable<S> {
    SymbolTable::new(Arc::new(SymbolStore::new(S::INFO, capacity, max_dims).unwrap())).unwrap()
}

fn name(text: &str) -> MainSymbol {
    MainSymbol::new(text).unwrap()
}

fn stock(text: &str, currency: u64) -> StockSym {
    // The descriptors in a key are not used
    StockSym { h: name(text), currency, ..bytemuck::Zeroable::zeroed() }
}

#[test]
fn get_index() {
    let venues = table::<VenueSym>(3, &[]);
    let venue = |mic: &[u8; 4]| VenueSym { mic: [mic[0], mic[1], mic[2], mic[3], 0, 0, 0, 0] };
    assert_eq!(venues.get_index(&venue(b"XLON")), Ok(SymbolId(0)));
    assert_eq!(venues.get_index(&venue(b"XPAR")), Ok(SymbolId(1)));
    assert_eq!(venues.get_index(&venue(b"XLON")), Ok(SymbolId(0)), "the first ID, every time");
    assert_eq!(venues.len(), 2);
    assert_eq!(venues.at(SymbolId(1)), &venue(b"XPAR"));
    assert_eq!(venues.find(&venue(b"XNYS")), None);
    assert_eq!(venues.get(SymbolId(5)), None);
    assert_eq!(venues.get(SymbolId::UNDEFINED), None);
    assert_eq!(venues.get_index(&venue(b"XNYS")), Ok(SymbolId(2)));
    assert_eq!(venues.get_index(&venue(b"XCBO")), Err(TableFull("venue")));
    assert_eq!(venues.get_index(&venue(b"XNYS")), Ok(SymbolId(2)), "still found when full");
}

#[test]
fn same_hash() {
    let table = table::<CollideSym>(100, &[]);
    for key in 0..100 {
        assert_eq!(table.get_index(&CollideSym { key }), Ok(SymbolId(key)));
    }
    for key in 0..100 {
        assert_eq!(table.find(&CollideSym { key }), Some(SymbolId(key)));
    }
}

#[test]
fn main_symbol() {
    let longest = "x".repeat(64);
    assert_eq!(name(&longest).name(), longest, "64 bytes, without a 0 at the end");
    let longer = longest + "y";
    assert_eq!(MainSymbol::new(&longer), Err(NameTooLong(longer)));
    assert_eq!(name("AAPL").to_string(), "AAPL");
    assert_eq!(MainSymbol::INFO.id, RecordId::of("main"));
}

/// The text of a symbol, e.g. in a URL: its name where MainSymbol tells symbols apart, else its ID
#[test]
fn symbols_by_text() {
    let main = table::<MainSymbol>(4, &[]);
    for text in ["AAPL", "BRK B"] {
        main.get_index(&name(text)).unwrap();
    }
    let store = main.store();
    assert_eq!(store.find_text("BRK B"), Some(SymbolId(1)));
    assert_eq!(
        (store.find_text("IBM"), store.find_text("0"), store.find_text(&"x".repeat(65))),
        (None, None, None)
    );
    assert_eq!((store.text(SymbolId(1)).as_str(), store.text(SymbolId(2)).as_str()), ("BRK B", "2"));

    // A derived type: by the name of its MainSymbol, whatever its other fields
    let stocks = table::<Flex<StockSym>>(4, &[2]);
    stocks.get_index(&stock("AAPL", 840)).unwrap();
    let msft = stocks.get_index(&stock("MSFT", 840)).unwrap();
    assert_eq!((stocks.store().find_text("MSFT"), stocks.store().text(msft).as_str()), (Some(msft), "MSFT"));
    let mut key = vec![0u64; stocks.store().slot_size() / 8];
    let other = stock("MSFT", 1);
    bytemuck::cast_slice_mut::<u64, u8>(&mut key)[..size_of::<StockSym>()]
        .copy_from_slice(bytemuck::bytes_of(&other));
    assert_eq!(stocks.store().find_record(bytemuck::cast_slice(&key)), Some(msft));
    let ibm = stock("IBM", 840);
    bytemuck::cast_slice_mut::<u64, u8>(&mut key)[..size_of::<StockSym>()]
        .copy_from_slice(bytemuck::bytes_of(&ibm));
    assert_eq!(stocks.store().find_record(bytemuck::cast_slice(&key)), None);

    // Its own identity, or no MainSymbol: the ID
    let tickers = table::<TickerSym>(4, &[]);
    tickers.get_index(&TickerSym { h: name("AAPL"), exchange: 1 }).unwrap();
    let store = tickers.store();
    assert_eq!(
        (store.find_text("0"), store.find_text("1"), store.find_text("AAPL")),
        (Some(SymbolId(0)), None, None)
    );
    assert_eq!(
        (store.find_text(""), store.find_text("+0"), store.find_text("00")),
        (None, None, Some(SymbolId(0)))
    );
    assert_eq!(store.text(SymbolId(0)), "0");
    let venues = table::<VenueSym>(4, &[]);
    venues.get_index(&VenueSym { mic: *b"XNYS\0\0\0\0" }).unwrap();
    assert_eq!(
        (venues.store().find_text("0"), venues.store().text(SymbolId(0)).as_str()),
        (Some(SymbolId(0)), "0")
    );
    assert_eq!(
        venues.store().find_record(bytemuck::bytes_of(&VenueSym { mic: *b"XNYS\0\0\0\0" })),
        Some(SymbolId(0))
    );
}

#[test]
fn arrays() {
    let stocks = table::<Flex<StockSym>>(10, &[100]);
    let fill = |stock: &mut Flex<StockSym>| {
        let mut listings = stock.array_mut(StockSym::LISTINGS);
        assert_eq!(listings.capacity(), 100, "of the table");
        for lot_size in 0..100 {
            listings.push(Listing { venue: SymbolId(1), lot_size }).unwrap();
        }
    };
    let aapl = stocks.get_index_with(&stock("AAPL", 840), fill).unwrap();
    // The next symbol doesn't overlap the arrays of the first
    let msft = stocks.get_index(&stock("MSFT", 840)).unwrap();
    assert_eq!(stocks.at(aapl).currency, 840);
    assert_eq!(stocks.at(aapl).array(StockSym::LISTINGS)[99].lot_size, 99);
    assert!(stocks.at(msft).array(StockSym::LISTINGS).is_empty());
    assert_eq!(stocks.get_index_with(&stock("AAPL", 1), |_| panic!("already there")), Ok(aapl));
    assert_eq!(stocks.at(aapl).currency, 840, "get_index doesn't change a symbol");
}

#[test]
fn a_fill_that_panics_adds_nothing() {
    let stocks = table::<Flex<StockSym>>(1, &[1]);
    let add = || stocks.get_index_with(&stock("AAPL", 840), |_| panic!("boom"));
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(add)).unwrap_err();
    assert_eq!((stocks.len(), stocks.find(&stock("AAPL", 0))), (0, None));
    assert_eq!(stocks.get_index(&stock("MSFT", 1)), Ok(SymbolId(0)));
}

#[test]
fn views_of_parents() {
    let options = table::<Flex<OptionSym>>(10, &[4]);
    let stocks = SymbolTable::<Flex<StockSym>>::new(options.store().clone()).unwrap();
    let names = SymbolTable::<MainSymbol>::new(options.store().clone()).unwrap();
    let id = names.get_index(&name("AAPL 150C")).unwrap();
    assert_eq!(options.at(id).strike, 0, "the fields of the derived types are 0");
    let key = OptionSym { h: stock("MSFT 90P", 840), strike: 90 };
    let msft = options.get_index_with(&key, |option| {
        option.array_mut(StockSym::LISTINGS).push(Listing { venue: SymbolId(3), lot_size: 1 }).unwrap();
    });
    let msft = msft.unwrap();
    assert_eq!(names.find(&name("MSFT 90P")), Some(msft), "the same name: the same symbol");
    assert_eq!(names.at(msft).name(), "MSFT 90P");
    assert_eq!(stocks.at(msft).currency, 840);
    assert_eq!(stocks.at(msft).array(StockSym::LISTINGS)[0].venue, SymbolId(3));
    assert_eq!(options.at(msft).array(StockSym::LISTINGS).len(), 1);
}

#[test]
fn versions() {
    let v2 = table::<Flex<StockV2Sym>>(4, &[2]);
    let v1 = SymbolTable::<Flex<StockSym>>::new(v2.store().clone()).unwrap();
    let id = v1.get_index(&stock("AAPL", 840)).unwrap();
    assert_eq!((v2.at(id).currency, v2.at(id).tick_size), (840, 0.0), "an older key: the new field is 0");
    let old = table::<Flex<StockSym>>(4, &[2]);
    assert_eq!(
        SymbolTable::<Flex<StockV2Sym>>::new(old.store().clone()).unwrap_err().to_string(),
        "equity.Stock version 2 (96 bytes) is newer than the version of the table, equity.Stock version 1 (88 bytes)"
    );
}

#[test]
fn view_errors() {
    let tickers = table::<TickerSym>(4, &[]);
    assert_eq!(
        SymbolTable::<MainSymbol>::new(tickers.store().clone()).unwrap_err().to_string(),
        "equity.Ticker tells its symbols apart with the identity of equity.Ticker, main with another"
    );
    let a = tickers.get_index(&TickerSym { h: name("VOD"), exchange: 1 }).unwrap();
    let b = tickers.get_index(&TickerSym { h: name("VOD"), exchange: 2 }).unwrap();
    assert_ne!(a, b);
    assert_eq!(
        SymbolTable::<VenueSym>::new(tickers.store().clone()).unwrap_err(),
        SymbolError::NotA { table: "equity.Ticker", view: "venue" }
    );
    assert_eq!(
        SymbolStore::new(<Flex<StockSym>>::INFO, 1, &[]).unwrap_err().to_string(),
        "symbol type equity.Stock has 1 arrays, max_dims has 0 values"
    );
    assert!(matches!(SymbolStore::new(MainSymbol::INFO, u64::MAX, &[]), Err(SymbolError::TooLarge("main"))));
}

/// Threads that add the same symbols and look them up: each symbol gets one ID, which every thread sees
#[test]
fn threads() {
    const THREADS: usize = 4;
    const NAMES: usize = if cfg!(miri) { 40 } else { 2000 };
    let table = table::<MainSymbol>(NAMES as u64 + 10, &[]);
    let go = Barrier::new(THREADS);
    let add = |thread: usize| {
        let mut ids = vec![SymbolId::UNDEFINED; NAMES];
        go.wait();
        for i in 0..NAMES {
            let n = if thread.is_multiple_of(2) { i } else { NAMES - 1 - i }; // half the threads from the end
            ids[n] = table.get_index(&name(&format!("S{n}"))).unwrap();
            // What another thread added is complete
            let other = format!("S{}", n * 7 % NAMES);
            if let Some(id) = table.find(&name(&other)) {
                assert_eq!(table.at(id).name(), other);
            }
        }
        ids
    };
    let ids: Vec<_> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..THREADS).map(|thread| scope.spawn(move || add(thread))).collect();
        threads.into_iter().map(|thread| thread.join().unwrap()).collect()
    });
    assert_eq!(table.len(), NAMES as u64);
    assert!(ids.iter().all(|other| *other == ids[0]), "one ID per symbol");
    for (n, id) in ids[0].iter().enumerate() {
        assert_eq!(table.at(*id).name(), format!("S{n}"));
    }
}

#[message("test.Plain", version = 1)]
struct PlainMsg {
    value: u64,
}

/// What another process sends: the bytes of a symbol, in words as a receive buffer has them
fn sent<S: Symbol + ?Sized>(symbol: &S) -> Vec<u64> {
    let bytes = symbol.raw().bytes();
    let mut words = vec![0u64; bytes.len().div_ceil(8)];
    bytemuck::cast_slice_mut::<u64, u8>(&mut words)[..bytes.len()].copy_from_slice(bytes);
    words
}

#[test]
fn symbols_from_another_process() {
    let stocks = table::<Flex<StockSym>>(2, &[2]);
    let store = stocks.store();
    let mut key = Vec::new();
    // A newer version, with more listings than the table has room for
    let mut aapl = StockV2Sym::boxed(3);
    aapl.h = name("AAPL");
    (aapl.currency, aapl.tick_size) = (840, 0.01);
    for lot_size in 1..=3 {
        aapl.array_mut(StockV2Sym::LISTINGS).push(Listing { venue: SymbolId(7), lot_size }).unwrap();
    }
    let words = sent(&*aapl);
    let bytes: &[u8] = bytemuck::cast_slice(&words);
    let from_size = <Flex<StockV2Sym>>::INFO.size;
    assert!(store.info().check_received(from_size, bytes));
    let id = store.intern_received(from_size, bytes, &mut key).unwrap();
    assert_eq!((stocks.at(id).h.name(), stocks.at(id).currency), ("AAPL".into(), 840));
    let listings = stocks.at(id).array(StockSym::LISTINGS);
    assert_eq!(
        listings.iter().map(|listing| listing.lot_size).collect::<Vec<_>>(),
        [1, 2],
        "up to the capacity"
    );
    assert_eq!(store.info().dim(store.get(id).unwrap().bytes(), 0).capacity, 2, "of the table");
    assert_eq!(stocks.find(&stock("AAPL", 0)), Some(id), "the same hash as a key of this process");
    assert_eq!(store.intern_received(from_size, bytes, &mut key), Ok(id), "found");

    // An older version into a newer table: the new field is 0
    let newer = table::<Flex<StockV2Sym>>(1, &[2]);
    let mut msft = StockSym::boxed(1);
    (msft.h, msft.currency) = (name("MSFT"), 978);
    let words = sent(&*msft);
    let id = newer
        .store()
        .intern_received(<Flex<StockSym>>::INFO.size, bytemuck::cast_slice(&words), &mut key)
        .unwrap();
    assert_eq!(
        (newer.at(id).h.name(), newer.at(id).currency, newer.at(id).tick_size),
        ("MSFT".into(), 978, 0.0)
    );
    assert!(newer.at(id).array(StockV2Sym::LISTINGS).is_empty());

    let words = sent(&*msft);
    assert_eq!(
        store.intern_received(<Flex<StockSym>>::INFO.size, bytemuck::cast_slice(&words), &mut key),
        Ok(SymbolId(1))
    );
    msft.h = name("VOD");
    let words = sent(&*msft);
    let full = store.intern_received(<Flex<StockSym>>::INFO.size, bytemuck::cast_slice(&words), &mut key);
    assert_eq!(full, Err(TableFull("equity.Stock")));
}

#[test]
fn only_symbol_types_have_tables() {
    assert_eq!(
        SymbolStore::new(PlainMsg::INFO, 1, &[]).unwrap_err().to_string(),
        "test.Plain is not a symbol type: declare it with #[symbol]"
    );
}
