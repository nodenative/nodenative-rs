//! Where a record holds IDs of symbols, its `SymbolIdOf` fields: in the struct, in a fixed array, in a struct it holds,
//! in the elements of an array. The case `SymbolRefPlaces.OfARecord` of `NetSymbolRef_test.cpp` of the C++ nodenative.

extern crate nodenative_core as nodenative;

use std::mem::offset_of;

use nodenative::{Dim, Flex, MainSymbol, Record, RecordInfo, SymbolId, SymbolIdOf, element, message, symbol};

#[symbol("xref.Stock", version = 1)]
struct StockSym {
    #[parent]
    h: MainSymbol,
    currency: u32,
    lot_size: u32,
}

/// Its symbols name a stock
#[symbol("xref.Option", version = 1)]
struct OptionSym {
    #[parent]
    h: MainSymbol,
    underlying: SymbolIdOf<StockSym>,
    strike: i64,
}

#[symbol("xref.Node", version = 1)]
struct NodeSym {
    #[parent]
    h: MainSymbol,
}

/// Names a symbol of its parent's type
#[symbol("xref.Link", version = 1)]
struct LinkSym {
    #[parent]
    h: NodeSym,
    next: SymbolIdOf<NodeSym>,
}

#[message("xref.Fill", version = 1)]
struct FillMsg {
    qty: u64,
    stock: SymbolIdOf<StockSym>,
    option: SymbolIdOf<OptionSym>,
    legs: [SymbolIdOf<StockSym>; 2],
}

#[element]
struct Leg {
    qty: i64,
    stock: SymbolIdOf<StockSym>,
}

#[message("xref.Basket", version = 1, arrays(legs: Leg))]
struct BasketMsg {
    id: u64,
    /// Structs that hold IDs
    pair: [Leg; 2],
}

fn id(value: u64) -> SymbolIdOf<StockSym> {
    SymbolIdOf::new(SymbolId(value))
}

/// The IDs `symbol_ids` gives, with their places
fn ids_of(info: &RecordInfo, record: &[u8], fixed_size: usize) -> Vec<(usize, u64)> {
    let places = info.symbol_id_places();
    let mut ids = Vec::new();
    info.symbol_ids(&places, record, fixed_size as u32, |place, id| ids.push((place, id.0)));
    ids
}

#[test]
fn places_of_a_record() {
    let fill = FillMsg::INFO.symbol_id_places();
    assert_eq!(fill.len(), 3);
    assert_eq!((fill[0].offset, fill[0].count, fill[0].array), (offset_of!(FillMsg, stock) as u32, 1, None));
    assert_eq!(fill[0].symbols.id, StockSym::INFO.id);
    assert_eq!(
        (fill[1].offset, fill[1].symbols.id),
        (offset_of!(FillMsg, option) as u32, OptionSym::INFO.id)
    );
    assert_eq!((fill[2].offset, fill[2].count, fill[2].array), (offset_of!(FillMsg, legs) as u32, 2, None));

    // The structs of the fixed array, one after the other, then the elements of the array
    let basket = <Flex<BasketMsg>>::INFO.symbol_id_places();
    let pair = offset_of!(BasketMsg, pair) + offset_of!(Leg, stock);
    let at: Vec<_> = basket.iter().map(|place| (place.offset as usize, place.count, place.array)).collect();
    assert_eq!(
        at,
        [(pair, 1, None), (pair + size_of::<Leg>(), 1, None), (offset_of!(Leg, stock), 1, Some(0))]
    );

    assert!(StockSym::INFO.symbol_id_places().is_empty());
    let link = LinkSym::INFO.symbol_id_places();
    assert_eq!(link.len(), 1, "none in the parent's struct");
    assert_eq!((link[0].offset, link[0].symbols.id), (offset_of!(LinkSym, next) as u32, NodeSym::INFO.id));
    assert_eq!(OptionSym::INFO.symbol_id_places()[0].offset, offset_of!(OptionSym, underlying) as u32);
}

/// `all_symbol_ids` reads the IDs as `symbol_ids` does, and stops at the first that fails, in the struct or in the
/// elements
#[test]
fn all_the_ids_of_a_record() {
    let info = <Flex<BasketMsg>>::INFO;
    let mut basket = BasketMsg::boxed(4);
    basket.pair = [Leg { qty: 0, stock: id(1) }, Leg { qty: 0, stock: id(2) }];
    let mut legs = basket.array_mut(BasketMsg::LEGS);
    legs.push(Leg { qty: 1, stock: id(3) }).unwrap();
    legs.push(Leg { qty: 2, stock: id(5) }).unwrap();
    let places = info.symbol_id_places();
    let all_below = |limit: u64| {
        let mut read = Vec::new();
        let all = info.all_symbol_ids(&places, basket.raw().bytes(), info.size, |place, id| {
            read.push((place, id.0));
            id.0 < limit
        });
        (all, read)
    };
    assert_eq!(all_below(6), (true, vec![(0, 1), (1, 2), (2, 3), (2, 5)]));
    assert_eq!(all_below(5), (false, vec![(0, 1), (1, 2), (2, 3), (2, 5)]), "the last element");
    assert_eq!(all_below(3), (false, vec![(0, 1), (1, 2), (2, 3)]), "the first element");
    assert_eq!(all_below(2), (false, vec![(0, 1), (1, 2)]), "the struct");
    let dims_end = info.dims_offset as usize + size_of::<Dim>();
    let elements = info.all_symbol_ids(&places, basket.raw().bytes(), dims_end as u32, |_, id| id.0 >= 3);
    assert!(elements, "the elements only: the pair is beyond the bytes read");
}

/// Each ID, in the elements too, read or written; none beyond the bytes read
#[test]
fn ids_of_a_record() {
    let info = <Flex<BasketMsg>>::INFO;
    let mut basket = BasketMsg::boxed(4);
    basket.pair = [Leg { qty: 0, stock: id(1) }, Leg { qty: 0, stock: id(2) }];
    let mut legs = basket.array_mut(BasketMsg::LEGS);
    legs.push(Leg { qty: 1, stock: id(3) }).unwrap();
    legs.push(Leg { qty: 2, stock: id(5) }).unwrap();
    let places = info.symbol_id_places();
    let mut ids = Vec::new();
    info.map_symbol_ids(&places, basket.bytes_mut(), info.size, |place, id| {
        ids.push((place, id.0));
        SymbolId(id.0 + 10)
    });
    assert_eq!(ids, [(0, 1), (1, 2), (2, 3), (2, 5)]);
    assert_eq!(basket.array(BasketMsg::LEGS)[1].stock, id(15), "written");
    assert_eq!(basket.pair[1].stock, id(12));
    assert_eq!(basket.array(BasketMsg::LEGS)[1].qty, 2, "only the IDs");

    let bytes = basket.raw().bytes();
    let dims_end = info.dims_offset as usize + size_of::<Dim>();
    assert_eq!(ids_of(info, bytes, dims_end).len(), 2, "the elements: their descriptors are read");
    assert!(
        ids_of(info, bytes, dims_end - 1).is_empty(),
        "the descriptors of the arrays are beyond the bytes read"
    );
    assert_eq!(
        ids_of(info, bytes, pair_end(1) - 1),
        [(0, 11), (2, 13), (2, 15)],
        "the second of the pair is beyond"
    );

    // An older element, smaller than the end of the ID
    let mut older = bytes.to_vec();
    let elem_size = info.dims_offset as usize + offset_of!(Dim, elem_size);
    older[elem_size..elem_size + 4].copy_from_slice(&8_u32.to_ne_bytes());
    assert_eq!(ids_of(info, &older, info.size as usize), [(0, 11), (1, 12)]);

    let mut fill = FillMsg { qty: 0, stock: id(1), option: SymbolIdOf::default(), legs: [id(2), id(7)] };
    let all = offset_of!(FillMsg, legs) + 16;
    assert_eq!(ids_of(FillMsg::INFO, fill.raw().bytes(), all), [(0, 1), (1, u64::MAX), (2, 2), (2, 7)]);
    assert_eq!(
        ids_of(FillMsg::INFO, fill.raw().bytes(), all - 1),
        [(0, 1), (1, u64::MAX)],
        "the legs end beyond"
    );
    FillMsg::INFO.map_symbol_ids(&FillMsg::INFO.symbol_id_places(), fill.bytes_mut(), all as u32, |_, _| {
        SymbolId::UNDEFINED
    });
    assert_eq!(fill.legs[1], SymbolIdOf::default());
}

/// The end of the ID of the struct `i` of the pair
fn pair_end(i: usize) -> usize {
    offset_of!(BasketMsg, pair) + i * size_of::<Leg>() + offset_of!(Leg, stock) + 8
}
