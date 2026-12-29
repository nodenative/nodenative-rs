//! Symbol tables in shared memory: the segment where a table copies its symbols, as the C++ store, and its reader

use std::fs;
use std::path::{Path, PathBuf};

use nodenative::{Flex, MainSymbol, Record, SymbolId, SymbolStore, element, symbol};
use nodenative_shm::{SharedMemory, ShmKind, ShmState, ShmSymbols, symbol_segment};

/// A folder of the test's own, empty
fn dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("nn-shm-symbols-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[symbol("s.Stock", version = 1)]
struct StockSym {
    #[parent]
    h: MainSymbol,
    currency: u32,
    lot_size: u32,
}

#[element]
struct VenueRef {
    venue: u64,
}

/// Three levels, and an array
#[symbol("s.Listed", version = 2, arrays(venues: VenueRef))]
struct ListedSym {
    #[parent]
    h: StockSym,
    strike: i64,
}

const MAIN: u32 = size_of::<MainSymbol>() as u32;
const STOCK: u32 = size_of::<StockSym>() as u32;

/// A symbol whose first `filled` bytes are set
fn add(store: &SymbolStore, name: &str, filled: u32) -> SymbolId {
    let stock = StockSym { h: MainSymbol::new(name).unwrap(), currency: 840, lot_size: 100 };
    store.intern_received(STOCK, filled, bytemuck::bytes_of(&stock), &mut Vec::new()).unwrap()
}

#[test]
fn a_table_in_shared_memory() {
    let dir = dir("table");
    let memory = SharedMemory::new("demo", Some(&dir)).unwrap();
    let info = Flex::<ListedSym>::INFO;
    let mut store = SymbolStore::new(info, 3, &[2]).unwrap();
    store.set_mirror(symbol_segment(&memory, &store).unwrap()).unwrap();
    let path = memory.path().join("symbols.s%2EListed");
    let symbols = ShmSymbols::open(&path).unwrap();
    assert_eq!(symbols.path(), path);
    let header = symbols.header();
    assert_eq!((header.kind(), header.state()), (Some(ShmKind::Symbols), Some(ShmState::Running)));
    assert_eq!((header.name(), header.type_name()), ("s.Listed".into(), "s.Listed".into()));
    assert_eq!((header.type_id, header.version, header.record_size), (info.id.0, 2, info.size));
    assert_eq!((header.dims, header.max_dims[0]), (1, 2));
    let slot = store.slot_size();
    let slot_bytes = slot as u64;
    // 3 symbols filled 12 bytes, 16 with the padding to 8
    let levels_at = 3 * slot_bytes + 16;
    assert_eq!(header.params[..6], [3, slot_bytes, 3 * slot_bytes, levels_at, 3, 2]);
    assert_eq!(header.file_size, 4096 + levels_at + 3 * 16);
    assert_eq!((symbols.capacity(), symbols.slot_size()), (3, slot));
    assert_eq!(symbols.levels(), info.symbol_levels());
    assert_eq!(symbols.identity_level(), 2, "the name");
    let mut out = vec![0; slot / 8];
    assert_eq!((symbols.len(), symbols.is_empty(), symbols.read(0, &mut out)), (0, true, None));

    let a = add(&store, "A", MAIN);
    assert_eq!((symbols.len(), symbols.is_empty()), (1, false));
    assert_eq!(symbols.read(a.0, &mut out), Some(MAIN));
    assert_eq!(bytemuck::cast_slice::<u64, u8>(&out), store.get(a).unwrap().bytes());
    assert_eq!(add(&store, "A", STOCK), a);
    assert_eq!(symbols.read(a.0, &mut out), Some(STOCK), "filled");
    assert_eq!(bytemuck::cast_slice::<u64, u8>(&out), store.get(a).unwrap().bytes());
    let mut start = [0; 2];
    assert_eq!(symbols.read(a.0, &mut start), Some(STOCK));
    assert_eq!(start, out[..2], "the words it has room for");
    assert_eq!(symbols.read(1, &mut out), None);
    let b = add(&store, "B", MAIN);
    assert_eq!((symbols.len(), symbols.read(b.0, &mut out)), (2, Some(MAIN)));
    assert_eq!(bytemuck::cast_slice::<u64, u8>(&out), store.get(b).unwrap().bytes());

    // The table goes, and its segment: stopped, its file removed
    drop(store);
    assert_eq!(symbols.header().state(), Some(ShmState::Stopped));
    assert!(!path.exists());
}

/// A number of symbols above the capacity reads the capacity
#[test]
fn a_number_above_the_capacity() {
    let dir = dir("above");
    let memory = SharedMemory::new("demo", Some(&dir)).unwrap();
    let mut segment = memory.create("symbols.x", ShmKind::Symbols, 56).unwrap();
    // 2 symbols of 16 bytes and a level
    segment.header_mut().params[..5].copy_from_slice(&[2, 16, 32, 40, 1]);
    segment.ready();
    segment.header().counters[0].store(5, std::sync::atomic::Ordering::Release);
    let symbols = ShmSymbols::open(segment.path()).unwrap();
    let mut out = [0; 2];
    assert_eq!((symbols.len(), symbols.read(1, &mut out), symbols.read(2, &mut out)), (2, Some(0), None));
}

#[test]
fn segments_that_are_not_symbol_tables() {
    let dir = dir("not");
    let memory = SharedMemory::new("demo", Some(&dir)).unwrap();
    let error = |path: &Path| ShmSymbols::open(path).unwrap_err().to_string();
    let lvc = memory.create("lvc.x", ShmKind::Lvc, 8).unwrap();
    lvc.ready();
    assert_eq!(error(lvc.path()), format!("{}: a segment of lvc, not of symbols", lvc.path().display()));
    let mut other = memory.create("other", ShmKind::Symbols, 8).unwrap();
    other.header_mut().kind = 9;
    assert_eq!(
        error(other.path()),
        format!("{}: a segment of kind 9, not of symbols", other.path().display())
    );
    assert!(ShmSymbols::open(dir.join("missing")).is_err());

    let mut segment = memory.create("symbols.x", ShmKind::Symbols, 4096).unwrap();
    let path = segment.path().to_owned();
    assert_eq!(error(&path), format!("{}: still starting", path.display()));
    segment.ready();
    // Each breaks one rule: a slot of 0 bytes, or of a size that isn't a multiple of 8, what they filled or the
    // levels elsewhere, too many levels, more than the payload, sizes past 64 bits
    for params in [
        [2, 0, 0, 8, 1],
        [2, 12, 24, 32, 1],
        [2, 16, 33, 41, 1],
        [2, 16, 32, 48, 1],
        [2, 16, 32, 40, 17],
        [1000, 16, 16000, 20000, 1],
        [u64::MAX, 16, 0, 0, 1],
        [1 << 61, 16, 0, 1 << 63, 1],
    ] {
        segment.header_mut().params[..5].copy_from_slice(&params);
        let [capacity, slot_size, filled, levels_at, levels] = params;
        assert_eq!(
            error(&path),
            format!(
                "{}: {capacity} symbols of {slot_size} bytes at 0, what they filled at {filled} and {levels} levels \
                 at {levels_at} don't fit in a payload of 4096 bytes",
                path.display()
            ),
            "{params:?}"
        );
    }
    // 2 symbols of 16 bytes, what they filled and 1 level: 56 bytes
    let fits = [2, 16, 32, 40, 1];
    segment.header_mut().params[..5].copy_from_slice(&fits);
    let symbols = ShmSymbols::open(&path).unwrap();
    assert_eq!((symbols.capacity(), symbols.slot_size(), symbols.levels().len()), (2, 16, 1));
    let mut short = memory.create("symbols.short", ShmKind::Symbols, 55).unwrap();
    short.header_mut().params[..5].copy_from_slice(&fits);
    short.ready();
    let error = ShmSymbols::open(short.path()).unwrap_err().to_string();
    assert!(error.ends_with("at 40 don't fit in a payload of 55 bytes"), "{error}");
}
