extern crate nodenative_core as nodenative;

mod common;

use common::*;
use nodenative::{ArrayFull, Flex, Record, RecordId, message};

#[test]
fn ids_are_those_of_the_cpp_nodenative() {
    // typeIdOf() of Record.hpp: FNV-1a, 64 bits
    assert_eq!(RecordId::of(""), RecordId(0xcbf2_9ce4_8422_2325));
    assert_eq!(RecordId::of("a"), RecordId(0xaf63_dc4c_8601_ec8c));
    assert_eq!(OrderMsg::INFO.id, OrderV2Msg::INFO.id);
}

#[test]
fn layout() {
    assert_eq!(OrderMsg::INFO.to_string(), "trading.Order version 1 (24 bytes)");
    let info = <Flex<BookMsg>>::INFO;
    assert_eq!((info.size, info.dims_offset, info.arrays.len()), (48, 0, 2));
    assert_eq!((info.arrays[1].name, info.arrays[1].elem_size), ("trades", 16));
    assert_eq!(info.required_size(&[64, 256]), Some(48 + 64 * 16 + 256 * 16));
    assert_eq!(info.required_size(&[64]), None, "one for each array");
    assert_eq!(info.required_size(&[u32::MAX, u32::MAX]), None, "too large");
}

#[test]
fn flex() {
    let mut book = BookMsg::boxed(3, 2);
    assert_eq!(size_of_val(&*book), 48 + 3 * 16 + 2 * 16, "a reference covers the arrays");
    assert_eq!(size_of::<&Flex<BookMsg>>(), 16, "a pointer and a length");
    book.seq = 9;
    let mut levels = book.array_mut(BookMsg::LEVELS);
    for price in 1..=3 {
        levels.push(level(price)).unwrap();
    }
    assert_eq!(levels.push(level(4)), Err(ArrayFull(level(4))), "full");
    levels.get_mut(1).unwrap().qty = 5;
    assert!(levels.get_mut(3).is_none());
    book.array_mut(BookMsg::TRADES).push(TradeItem { price: 7, qty: 1, side: 2 }).unwrap();

    let levels = book.array(BookMsg::LEVELS);
    assert_eq!(levels.iter().map(|level| level.price).collect::<Vec<_>>(), [1, 2, 3]);
    assert_eq!((levels.len(), levels[1].qty, levels.get(3)), (3, 5, None));
    assert_eq!(levels.as_slice().unwrap().len(), 3);
    assert_eq!(book.array(BookMsg::TRADES)[0].side, 2);
    assert_eq!(book.seq, 9);

    book.clear();
    assert!(book.array(BookMsg::LEVELS).is_empty() && book.array(BookMsg::TRADES).is_empty());
    assert_eq!(book.array_mut(BookMsg::LEVELS).capacity(), 3);
}

#[test]
fn an_older_reader_sees_the_beginning_of_a_newer_record() {
    let mut book = BookV2Msg::boxed(2, 1);
    book.seq = 3;
    book.array_mut(BookV2Msg::LEVELS)
        .push(BookLevelV2 { price: 1, orders: 8, ..Default::default() })
        .unwrap();
    book.array_mut(BookV2Msg::LEVELS)
        .push(BookLevelV2 { price: 2, orders: 9, ..Default::default() })
        .unwrap();
    assert!(<Flex<BookV2Msg>>::INFO.reads_as(<Flex<BookMsg>>::INFO));
    // SAFETY: checked in the line before
    let old = unsafe { <Flex<BookMsg>>::from_raw(book.raw()) };
    assert_eq!(old.seq, 3);
    let levels = old.array(BookMsg::LEVELS);
    assert_eq!(
        levels.iter().map(|level| level.price).collect::<Vec<_>>(),
        [1, 2],
        "steps with the writer's size"
    );
    assert!(levels.as_slice().is_none());
}

/// An older writer of a newer record: `push()` writes what its version has, and 0 in the fields that it doesn't know
#[test]
fn an_older_writer_pushes_into_a_newer_record() {
    let mut book = BookV2Msg::boxed(2, 1);
    book.array_mut(BookV2Msg::LEVELS)
        .push(BookLevelV2 { price: 1, orders: 8, ..Default::default() })
        .unwrap();
    book.clear(); // the level stays in the memory of the array
    let mut words = received(book.raw().bytes());
    let old = Flex::<BookMsg>::from_bytes_mut(bytemuck::cast_slice_mut(&mut words));
    old.array_mut(BookMsg::LEVELS).push(level(5)).unwrap();
    let newer = Flex::<BookV2Msg>::from_bytes_mut(bytemuck::cast_slice_mut(&mut words));
    let levels = newer.array(BookV2Msg::LEVELS);
    assert_eq!((levels.len(), levels[0].price, levels[0].orders), (1, 5, 0), "orders was 8");
}

/// Any code can write the descriptors, e.g. by swapping the headers of two records: that must not read outside
#[test]
#[should_panic = "doesn't fit its record"]
fn descriptors_of_a_larger_record() {
    let mut small = BookMsg::boxed(1, 1);
    let mut large = BookMsg::boxed(100, 1);
    for price in 0..100 {
        large.array_mut(BookMsg::LEVELS).push(level(price)).unwrap();
    }
    std::mem::swap(&mut **small, &mut **large);
    small.array(BookMsg::LEVELS);
}

#[test]
#[should_panic = "doesn't fit its record"]
fn descriptors_of_a_larger_record_mut() {
    let mut small = BookMsg::boxed(1, 1);
    let large = BookMsg::boxed(100, 1);
    **small = **large;
    small.array_mut(BookMsg::LEVELS);
}

#[test]
fn versions() {
    #[message("trading.Order", version = 3)]
    struct ShrunkOrderMsg {
        a: u32,
    }
    let conflict = |a: &nodenative::RecordInfo, b| a.conflict(b).unwrap_or_default();
    assert_eq!(conflict(OrderMsg::INFO, OrderV2Msg::INFO), "");
    assert_eq!(conflict(OrderMsg::INFO, BoolMsg::INFO), "", "two types");
    assert_eq!(
        conflict(OrderMsg::INFO, ShrunkOrderMsg::INFO),
        "a newer version must only add fields at the end: trading.Order version 1 (24 bytes) and trading.Order \
         version 3 (4 bytes)"
    );
    let mut renamed = *OrderMsg::INFO;
    renamed.name = "other";
    assert!(
        conflict(OrderMsg::INFO, &renamed).starts_with("same ID, different types: trading.Order version 1")
    );
}

/// Bytes of a record in a buffer aligned to 8, as they come from another process
fn received(record: &[u8]) -> Vec<u64> {
    let mut words = vec![0u64; record.len().div_ceil(8)];
    bytemuck::cast_slice_mut::<u64, u8>(&mut words)[..record.len()].copy_from_slice(record);
    words
}

#[test]
fn bytes_from_another_process() {
    let info = <Flex<BookMsg>>::INFO;
    let mut book = BookMsg::boxed(2, 1);
    book.seq = 4;
    book.array_mut(BookMsg::LEVELS).push(level(1)).unwrap();
    book.array_mut(BookMsg::LEVELS).push(level(2)).unwrap();
    let words = received(book.raw().bytes());
    let bytes: &[u8] = bytemuck::cast_slice(&words);
    assert!(info.check_received(info.size, bytes));
    assert!(info.read_as_is(info.size, bytes));
    assert_eq!(bytes.len(), 48 + 2 * 16 + 16, "the struct, 2 levels, room for a trade");
    assert!(info.check_received(info.size, &bytes[..80]), "without the room of the empty trades");
    assert!(!info.check_received(info.size, &bytes[..72]), "the levels go past the end");
    assert!(!info.check_received(16, bytes), "the descriptors go past the struct");
    let misaligned = received(&[[0; 4].as_slice(), bytes].concat());
    assert!(!info.check_received(info.size, &bytemuck::cast_slice::<u64, u8>(&misaligned)[4..]));

    // A descriptor that another process wrote: each wrong field alone
    let wrong = |change: fn(&mut nodenative::Dim)| {
        let mut words = words.clone();
        let bytes: &mut [u8] = bytemuck::cast_slice_mut(&mut words);
        let mut dim: nodenative::Dim = bytemuck::pod_read_unaligned(&bytes[..16]);
        change(&mut dim);
        bytes[..16].copy_from_slice(bytemuck::bytes_of(&dim));
        info.check_received(info.size, bytes)
    };
    assert!(wrong(|_| {}), "unchanged");
    assert!(!wrong(|dim| dim.count = dim.capacity + 1));
    assert!(!wrong(|dim| dim.elem_size = 0));
    assert!(!wrong(|dim| dim.offset += 4), "not aligned");
    assert!(!wrong(|dim| dim.offset -= 8), "inside the struct");
    assert!(!wrong(|dim| dim.count = u32::MAX), "past the end, with any capacity");
}

/// A record in bytes of its own, e.g. a copy: checked, since the arrays are found through their descriptors
#[test]
fn flex_from_bytes() {
    let mut book = BookMsg::boxed(2, 1);
    book.seq = 4;
    book.array_mut(BookMsg::LEVELS).push(BookLevel { price: 1, qty: 3, _pad0: 0 }).unwrap();
    let mut words = received(book.raw().bytes());
    let bytes: &mut [u8] = bytemuck::cast_slice_mut(&mut words);
    let len = bytes.len();
    let copy = Flex::<BookMsg>::from_bytes_mut(bytes);
    copy.seq = 5;
    assert_eq!((copy.seq, copy.array(BookMsg::LEVELS)[0].qty), (5, 3));

    // The panic of the check, not another one later
    let refused = |range: std::ops::Range<usize>| {
        let mut words = words.clone();
        let bytes = &mut bytemuck::cast_slice_mut::<u64, u8>(&mut words)[range];
        let read = std::panic::AssertUnwindSafe(|| Flex::<BookMsg>::from_bytes_mut(bytes).seq);
        std::panic::catch_unwind(read).err().map(|panic| *panic.downcast::<String>().unwrap())
    };
    assert_eq!(refused(0..len), None, "the whole record");
    for (range, why) in
        [(4..len - 4, "not aligned"), (0..len - 4, "not whole words"), (0..8, "shorter than the struct")]
    {
        let refused = refused(range).expect(why);
        assert!(refused.ends_with("are not a record md.Book"), "{why}: {refused}");
    }
}

#[test]
fn bytes_of_another_version() {
    let (v1, v2) = (<Flex<BookMsg>>::INFO, <Flex<BookV2Msg>>::INFO);
    let mut book = BookMsg::boxed(2, 1);
    book.seq = 4;
    book.array_mut(BookMsg::LEVELS).push(BookLevel { price: 1, qty: 3, _pad0: 0 }).unwrap();
    let words = received(book.raw().bytes());
    let bytes: &[u8] = bytemuck::cast_slice(&words);
    assert!(v2.check_received(v1.size, bytes), "any version");
    assert!(!v2.read_as_is(v1.size, bytes), "an older struct, and smaller levels");

    let mut out = vec![0u64; v2.required_size(&[1, 0]).unwrap() / 8];
    let size = v2.convert_from(v1.size, v1.version, bytes, bytemuck::cast_slice_mut(&mut out));
    assert_eq!(size, 56 + 24, "the struct, one level");
    // SAFETY: convert_from wrote a record of this layout
    let newer = unsafe {
        <Flex<BookV2Msg>>::from_raw(nodenative::RawRecord::from(&bytemuck::cast_slice(&out)[..size]))
    };
    assert_eq!((newer.seq, newer.flags), (4, 0));
    assert_eq!(newer.array(BookV2Msg::LEVELS)[0], BookLevelV2 { price: 1, qty: 3, ..Default::default() });
    assert!(newer.array(BookV2Msg::TRADES).is_empty());

    // The newer record, read by the older version as it is
    let words = received(newer.raw().bytes());
    assert!(v1.check_received(v2.size, bytemuck::cast_slice(&words)));
    assert!(v1.read_as_is(v2.size, bytemuck::cast_slice(&words)));
}
