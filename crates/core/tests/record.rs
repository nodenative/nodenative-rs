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
