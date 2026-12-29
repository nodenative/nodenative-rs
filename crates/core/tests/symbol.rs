extern crate nodenative_core as nodenative;

use std::hash::{Hash, Hasher};
use std::sync::{Arc, Barrier, Mutex};

use bytemuck::Zeroable;
use nodenative::{
    Dim, Flex, MainSymbol, NameTooLong, Record, RecordId, Symbol, SymbolError, SymbolId, SymbolStore,
    SymbolTable, TableFull, element, message, symbol,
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

fn option(text: &str, currency: u64, strike: i64) -> OptionSym {
    OptionSym { h: stock(text, currency), strike }
}

/// The table of options, and its views as stocks and as names
fn levels(
    capacity: u64,
) -> (SymbolTable<Flex<OptionSym>>, SymbolTable<Flex<StockSym>>, SymbolTable<MainSymbol>) {
    let options = table::<Flex<OptionSym>>(capacity, &[3]);
    let stocks = SymbolTable::new(options.store().clone()).unwrap();
    let names = SymbolTable::new(options.store().clone()).unwrap();
    (options, stocks, names)
}

/// What `run` logs on this thread, without times and colors
fn logs(run: impl FnOnce()) -> String {
    #[derive(Clone, Default)]
    struct Buffer(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Buffer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let buffer = Buffer::default();
    let writer = buffer.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, run);
    String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap()
}

/// A feed adds a symbol by its name; nodes that know more give the fields of their level: the same ID, each level
/// filled once
#[test]
fn levels_are_filled_once() {
    let (options, stocks, names) = levels(10);
    let id = names.get_index(&name("AAPL 150C")).unwrap();
    let before = options.at(id);
    assert_eq!((names.filled(id), stocks.filled(id), options.filled(id)), (true, false, false));
    assert_eq!((before.h.currency, before.strike), (0, 0), "not filled: 0");
    assert_eq!(options.store().filled(id), Some(size_of::<MainSymbol>() as u32));

    assert_eq!(stocks.get_index(&stock("AAPL 150C", 840)), Ok(id));
    assert_eq!((stocks.filled(id), options.filled(id)), (true, false));
    assert_eq!((options.at(id).h.currency, options.at(id).strike), (840, 0));
    assert_eq!(options.get_index(&option("AAPL 150C", 840, 150)), Ok(id));
    assert!(options.filled(id));
    assert_eq!((options.at(id).h.currency, options.at(id).strike), (840, 150));
    assert_eq!((before.h.currency, before.strike), (0, 0), "a reference keeps the values it had");
    assert_eq!(options.store().filled(id), Some(<Flex<OptionSym>>::INFO.size));
    assert_eq!((names.at(id).name(), options.len()), ("AAPL 150C".into(), 1));
    assert_eq!((options.filled(SymbolId(1)), options.store().filled(SymbolId(1))), (false, None));

    // A symbol added whole fills nothing more; one added by name after it is filled as the first
    let msft = options.get_index(&option("MSFT 90P", 978, 90)).unwrap();
    let ibm = names.get_index(&name("IBM")).unwrap();
    assert_eq!(stocks.get_index(&stock("IBM", 840)), Ok(ibm));
    assert_eq!((stocks.at(ibm).currency, options.filled(ibm), options.at(msft).strike), (840, false, 90));
}

/// A fill keeps the arrays of a symbol, and the capacities of the table: the descriptors of a key are not used
#[test]
fn a_fill_keeps_the_arrays() {
    let (options, stocks, _) = levels(4);
    let add = |stock: &mut Flex<StockSym>| {
        stock.array_mut(StockSym::LISTINGS).push(Listing { venue: SymbolId(2), lot_size: 100 }).unwrap();
    };
    let id = stocks.get_index_with(&stock("MSFT 90P", 978), add).unwrap();
    let mut key = option("MSFT 90P", 978, 90);
    let dims = <Flex<OptionSym>>::INFO.dims_offset as usize;
    bytemuck::bytes_of_mut(&mut key)[dims..dims + size_of::<Dim>()].fill(0xff);
    let logs = logs(|| assert_eq!(options.get_index(&key), Ok(id)));
    assert_eq!(logs, "", "the descriptors don't differ");
    assert_eq!(options.at(id).strike, 90);
    let listings = options.at(id).array(StockSym::LISTINGS);
    assert_eq!((listings.len(), listings[0].lot_size), (1, 100));
    let store = options.store();
    assert_eq!(store.info().dim(store.get(id).unwrap().bytes(), 0).capacity, 3, "of the table");
}

/// A symbol larger than a chunk of versions (64 KiB) gets one of its own, and the next fills a new chunk
#[test]
fn large_symbols_are_filled() {
    let options = table::<Flex<OptionSym>>(3, &[5000]);
    let stocks = SymbolTable::<Flex<StockSym>>::new(options.store().clone()).unwrap();
    assert!(options.store().slot_size() > 64 << 10);
    let ids: Vec<_> =
        ["A", "B", "C"].iter().map(|text| stocks.get_index(&stock(text, 840)).unwrap()).collect();
    for (strike, (text, &id)) in ["A", "B", "C"].iter().zip(&ids).enumerate() {
        assert_eq!(options.get_index(&option(text, 840, strike as i64 + 1)), Ok(id));
    }
    let strikes: Vec<_> = ids.iter().map(|&id| options.at(id).strike).collect();
    assert_eq!(strikes, [1, 2, 3]);
}

/// Keys with other values for filled fields: the symbol keeps the first ones, and it is logged once per symbol and
/// level
#[test]
fn other_values_are_logged() {
    let (options, stocks, names) = levels(4);
    let logs = logs(|| {
        let id = names.get_index(&name("AAPL 150C")).unwrap();
        assert_eq!(stocks.get_index(&stock("AAPL 150C", 840)), Ok(id));
        assert_eq!(stocks.get_index(&stock("AAPL 150C", 840)), Ok(id), "the same values");
        assert_eq!(stocks.get_index(&stock("AAPL 150C", 978)), Ok(id));
        assert_eq!(stocks.get_index(&stock("AAPL 150C", 36)), Ok(id), "logged before");
        // Fills the option's level, and has another currency
        assert_eq!(options.get_index(&option("AAPL 150C", 978, 150)), Ok(id));
        assert_eq!(options.get_index(&option("AAPL 150C", 840, 155)), Ok(id));
        assert_eq!((options.at(id).h.currency, options.at(id).strike), (840, 150), "the first values");
        let msft = options.get_index(&option("MSFT", 978, 90)).unwrap();
        assert_eq!(stocks.get_index(&stock("MSFT", 840)), Ok(msft));
        assert_eq!(names.get_index(&name("MSFT")), Ok(msft), "a name has nothing to compare");
        // The first other value comes with a fill
        let ibm = stocks.get_index(&stock("IBM", 840)).unwrap();
        assert_eq!(options.get_index(&option("IBM", 978, 1)), Ok(ibm));
        assert_eq!((options.at(ibm).h.currency, options.at(ibm).strike), (840, 1));
        // A table whose symbols were all added whole
        let whole = table::<Flex<OptionSym>>(2, &[1]);
        let vod = whole.get_index(&option("VOD", 826, 1)).unwrap();
        assert_eq!(whole.get_index(&option("VOD", 826, 2)), Ok(vod));
        assert_eq!(whole.at(vod).strike, 1);
    });
    let warnings: Vec<_> = logs.lines().map(|line| line.split_once(": ").unwrap()).collect();
    let other = |symbol, level| {
        format!(
            "symbol table equity.Option: symbol {symbol}: a key has other values for the fields of {level}, filled \
             before: they keep the first ones"
        )
    };
    assert_eq!(
        warnings,
        [
            (" WARN nodenative_core::symbol::store", other("AAPL 150C", "equity.Stock").as_str()),
            (" WARN nodenative_core::symbol::store", other("AAPL 150C", "equity.Option").as_str()),
            (" WARN nodenative_core::symbol::store", other("MSFT", "equity.Stock").as_str()),
            (" WARN nodenative_core::symbol::store", other("IBM", "equity.Stock").as_str()),
            (" WARN nodenative_core::symbol::store", other("VOD", "equity.Option").as_str()),
        ]
    );
}

/// A key of an older version fills the fields it has; one of a newer version fills the others
#[test]
fn a_newer_version_fills_its_fields() {
    let v2 = table::<Flex<StockV2Sym>>(4, &[2]);
    let v1 = SymbolTable::<Flex<StockSym>>::new(v2.store().clone()).unwrap();
    let id = v1.get_index(&stock("AAPL", 840)).unwrap();
    assert_eq!((v1.filled(id), v2.filled(id)), (true, false));
    let key = StockV2Sym { h: name("AAPL"), currency: 840, tick_size: 0.01, ..Zeroable::zeroed() };
    assert_eq!(v2.get_index(&key), Ok(id));
    assert_eq!((v2.filled(id), v2.at(id).tick_size), (true, 0.01));

    // From another process: a record of the older version
    let mut msft = StockSym::boxed(1);
    (msft.h, msft.currency) = (name("MSFT"), 978);
    let words = sent(&*msft);
    let from_size = <Flex<StockSym>>::INFO.size;
    let id = v2
        .store()
        .intern_received(from_size, from_size, bytemuck::cast_slice(&words), &mut Vec::new())
        .unwrap();
    assert_eq!((v2.store().filled(id), v2.filled(id)), (Some(from_size), false));
    let key = StockV2Sym { h: name("MSFT"), currency: 978, tick_size: 0.05, ..Zeroable::zeroed() };
    assert_eq!(v2.get_index(&key), Ok(id));
    assert_eq!((v2.at(id).currency, v2.at(id).tick_size), (978, 0.05));
}

/// A record from another process fills what the table of its publisher filled; the rest comes with a later record
#[test]
fn received_records_fill_what_was_set() {
    let stocks = table::<Flex<StockSym>>(2, &[2]);
    let store = stocks.store();
    let mut key = Vec::new();
    let mut msft = StockSym::boxed(2);
    (msft.h, msft.currency) = (name("MSFT"), 978);
    msft.array_mut(StockSym::LISTINGS).push(Listing { venue: SymbolId(3), lot_size: 100 }).unwrap();
    let words = sent(&*msft);
    let (size, main) = (<Flex<StockSym>>::INFO.size, MainSymbol::INFO.size);
    // Its name only: the currency in the record is not set
    let id = store.intern_received(size, main, bytemuck::cast_slice(&words), &mut key).unwrap();
    assert_eq!((store.filled(id), stocks.filled(id), stocks.at(id).currency), (Some(main), false, 0));
    assert_eq!(stocks.at(id).array(StockSym::LISTINGS).len(), 1, "the arrays of a new symbol");
    // The rest, later
    assert_eq!(store.intern_received(size, size, bytemuck::cast_slice(&words), &mut key), Ok(id));
    assert_eq!((stocks.filled(id), stocks.at(id).currency), (true, 978));
    // Less than the identity: the identity is set all the same
    let mut ibm = StockSym::boxed(2);
    (ibm.h, ibm.currency) = (name("IBM"), 840);
    let ibm_id = store.intern_received(size, 2, bytemuck::cast_slice(&sent(&*ibm)), &mut key).unwrap();
    assert_eq!((store.filled(ibm_id), stocks.find(&stock("IBM", 0))), (Some(main), Some(ibm_id)));
}

/// A store keeps its symbols when it moves, also into an Arc: the version of a symbol that no key filled points into
/// the slots of the store, and stays valid (Miri checks the pointer)
#[test]
fn a_store_moves_with_its_symbols() {
    let store = SymbolStore::new(<Flex<StockSym>>::INFO, 2, &[2]).unwrap();
    let mut key = Vec::new();
    let mut msft = StockSym::boxed(2);
    (msft.h, msft.currency) = (name("MSFT"), 978);
    let words = sent(&*msft);
    let (size, main) = (<Flex<StockSym>>::INFO.size, MainSymbol::INFO.size);
    // Its name only: its version is its slot
    let id = store.intern_received(size, main, bytemuck::cast_slice(&words), &mut key).unwrap();
    let store = Arc::new(store);
    assert_eq!(store.text(id), "MSFT");
    // The rest, after the move: the fill copies the slot
    assert_eq!(store.intern_received(size, size, bytemuck::cast_slice(&words), &mut key), Ok(id));
    let stocks = SymbolTable::<Flex<StockSym>>::new(store).unwrap();
    assert_eq!((stocks.filled(id), stocks.at(id).currency), (true, 978));
    assert_eq!(stocks.find(&stock("MSFT", 0)), Some(id));
    // It goes to other threads, and through catch_unwind
    fn owned<T: Send + Sync + std::panic::UnwindSafe>() {}
    owned::<SymbolStore>();
}

/// Threads that fill the levels of symbols while others read them: a reader sees each level whole, or 0
#[test]
fn fills_while_others_read() {
    const SYMBOLS: u64 = if cfg!(miri) { 20 } else { 2000 };
    let (options, stocks, names) = levels(SYMBOLS);
    let text = |n: u64| format!("S{n}");
    let ids: Vec<_> = (0..SYMBOLS).map(|n| names.get_index(&name(&text(n))).unwrap()).collect();
    let currency = |n: u64| 1000 + n;
    let strike = |n: u64| 2000 + n as i64;
    let go = Barrier::new(4);
    std::thread::scope(|scope| {
        // One fills the stocks then the options, from the start; the other the options at once, from the end
        scope.spawn(|| {
            go.wait();
            for n in 0..SYMBOLS {
                stocks.get_index(&stock(&text(n), currency(n))).unwrap();
            }
            for n in 0..SYMBOLS {
                options.get_index(&option(&text(n), currency(n), strike(n))).unwrap();
            }
        });
        scope.spawn(|| {
            go.wait();
            for n in (0..SYMBOLS).rev() {
                options.get_index(&option(&text(n), currency(n), strike(n))).unwrap();
            }
        });
        for _ in 0..2 {
            scope.spawn(|| {
                go.wait();
                for _ in 0..3 {
                    for (n, &id) in ids.iter().enumerate() {
                        let n = n as u64;
                        let filled = options.filled(id);
                        let symbol = options.at(id);
                        assert!(symbol.h.currency == 0 || symbol.h.currency == currency(n), "{n}");
                        assert!(symbol.strike == 0 || symbol.strike == strike(n), "{n}");
                        assert!(!filled || symbol.strike == strike(n), "filled: a get has the fields");
                    }
                }
            });
        }
    });
    for (n, &id) in ids.iter().enumerate() {
        let n = n as u64;
        assert_eq!((options.at(id).h.currency, options.at(id).strike), (currency(n), strike(n)));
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
    let id = store.intern_received(from_size, from_size, bytes, &mut key).unwrap();
    assert_eq!((stocks.at(id).h.name(), stocks.at(id).currency), ("AAPL".into(), 840));
    let listings = stocks.at(id).array(StockSym::LISTINGS);
    assert_eq!(
        listings.iter().map(|listing| listing.lot_size).collect::<Vec<_>>(),
        [1, 2],
        "up to the capacity"
    );
    assert_eq!(store.info().dim(store.get(id).unwrap().bytes(), 0).capacity, 2, "of the table");
    assert_eq!(stocks.find(&stock("AAPL", 0)), Some(id), "the same hash as a key of this process");
    assert_eq!(store.intern_received(from_size, from_size, bytes, &mut key), Ok(id), "found");

    // An older version into a newer table: the new field is 0
    let newer = table::<Flex<StockV2Sym>>(1, &[2]);
    let mut msft = StockSym::boxed(1);
    (msft.h, msft.currency) = (name("MSFT"), 978);
    let words = sent(&*msft);
    let id = newer
        .store()
        .intern_received(
            <Flex<StockSym>>::INFO.size,
            <Flex<StockSym>>::INFO.size,
            bytemuck::cast_slice(&words),
            &mut key,
        )
        .unwrap();
    assert_eq!(
        (newer.at(id).h.name(), newer.at(id).currency, newer.at(id).tick_size),
        ("MSFT".into(), 978, 0.0)
    );
    assert!(newer.at(id).array(StockV2Sym::LISTINGS).is_empty());

    let words = sent(&*msft);
    assert_eq!(
        store.intern_received(
            <Flex<StockSym>>::INFO.size,
            <Flex<StockSym>>::INFO.size,
            bytemuck::cast_slice(&words),
            &mut key
        ),
        Ok(SymbolId(1))
    );
    msft.h = name("VOD");
    let words = sent(&*msft);
    let full = store.intern_received(
        <Flex<StockSym>>::INFO.size,
        <Flex<StockSym>>::INFO.size,
        bytemuck::cast_slice(&words),
        &mut key,
    );
    assert_eq!(full, Err(TableFull("equity.Stock")));
}

#[test]
fn only_symbol_types_have_tables() {
    assert_eq!(
        SymbolStore::new(PlainMsg::INFO, 1, &[]).unwrap_err().to_string(),
        "test.Plain is not a symbol type: declare it with #[symbol]"
    );
}
