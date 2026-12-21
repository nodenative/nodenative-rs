extern crate nodenative_core as nodenative;

use std::hash::{Hash, Hasher};
use std::sync::{Arc, Barrier};

use nodenative::{
    Flex, MainSymbol, NameTooLong, Record, RecordId, Symbol, SymbolError, SymbolId, SymbolStore, SymbolTable,
    TableFull, element, symbol,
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
