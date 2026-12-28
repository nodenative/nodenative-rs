//! The defaults of the fields that an older version doesn't have, and of the records that the engine makes

extern crate nodenative_core as nodenative;

use std::cell::RefCell;
use std::rc::Rc;

use bytemuck::Zeroable;
use nodenative::table::parse_csv;
use nodenative::{
    Dispatcher, Flex, MainSymbol, MsgSymbols, NoSymbol, RawRecord, Record, SymbolId, SymbolIdOf, element,
    message, symbol, text,
};

#[symbol("defaults.Risk", version = 1)]
struct RiskSym {
    #[parent]
    h: MainSymbol,
    max_qty: i64,
}

/// A symbol keeps 0 in the fields that its table hasn't filled: its `RecordInfo` has no defaults
#[symbol("defaults.Option", version = 1)]
struct OptionSym {
    #[parent]
    h: MainSymbol,
    underlying: SymbolIdOf<RiskSym>,
}

#[element]
#[derive(Debug, PartialEq)]
struct Leg {
    qty: u32,
    #[default(1)]
    ratio: u32,
    risk: SymbolIdOf<RiskSym>,
}

#[message("defaults.Order", version = 1)]
#[derive(Debug, PartialEq)]
struct OrderMsg {
    order_id: u64,
    price: i64,
    qty: u32,
    _pad0: u32,
}

#[message("defaults.Order", version = 2, upgrade)]
#[derive(Debug, PartialEq)]
struct OrderV2Msg {
    order_id: u64,
    price: i64,
    /// Version 1 has it: a converted record keeps its value
    #[default(100)]
    qty: u32,
    _pad0: u32,
    #[default(1)]
    flags: u32,
    #[default(-1)]
    time_in_force: i32,
    risk: SymbolIdOf<RiskSym>,
    risks: [SymbolIdOf<RiskSym>; 2],
    leg: Leg,
    legs: [Leg; 2],
    /// Computed by upgrade()
    notional: i64,
    /// The flags that upgrade() saw
    upgraded_flags: u64,
    plain: u64,
}

impl OrderV2Msg {
    fn upgrade(&mut self, _from_version: u32) {
        self.notional = self.price * i64::from(self.qty);
        self.upgraded_flags = u64::from(self.flags);
    }
}

const UNDEFINED: SymbolIdOf<RiskSym> = SymbolIdOf::new(SymbolId::UNDEFINED);
const LEG: Leg = Leg { qty: 0, ratio: 1, risk: UNDEFINED };

#[test]
fn the_defaults_of_the_fields() {
    let order = OrderV2Msg {
        order_id: 0,
        price: 0,
        qty: 100,
        _pad0: 0,
        flags: 1,
        time_in_force: -1,
        risk: UNDEFINED,
        risks: [UNDEFINED; 2],
        leg: LEG,
        legs: [LEG; 2],
        notional: 0,
        upgraded_flags: 0,
        plain: 0,
    };
    assert_eq!(OrderV2Msg::DEFAULT, order);
    assert_eq!(Leg::DEFAULT, LEG);
    assert_eq!(OrderV2Msg { order_id: 7, ..OrderV2Msg::DEFAULT }, OrderV2Msg { order_id: 7, ..order });

    assert_eq!(OrderV2Msg::INFO.defaults, Some(bytemuck::bytes_of(&order)));
    assert_eq!(OrderMsg::INFO.defaults, None, "all 0");
    assert_eq!(OrderMsg::DEFAULT, OrderMsg { order_id: 0, price: 0, qty: 0, _pad0: 0 });
    assert_eq!(<Flex<DepthV2Msg>>::INFO.arrays[0].fields.defaults, Some(bytemuck::bytes_of(&LEVEL)));
    assert_eq!(<Flex<DepthMsg>>::INFO.arrays[0].fields.defaults, None);

    assert_eq!(OptionSym::DEFAULT.underlying, UNDEFINED, "the value of the struct");
    assert_eq!(OptionSym::INFO.defaults, None, "none for its table");
    assert_eq!(RiskSym::INFO.defaults, None);
}

#[test]
fn a_converted_record_gets_the_defaults_of_its_new_fields() {
    let order = OrderMsg { order_id: 7, price: 10, qty: 3, _pad0: 0 };
    let mut out = [0_u64; size_of::<OrderV2Msg>() / 8];
    let size = OrderV2Msg::INFO.convert_from(
        OrderMsg::INFO.size,
        1,
        order.raw().bytes(),
        bytemuck::cast_slice_mut(&mut out),
    );
    assert_eq!(size, size_of::<OrderV2Msg>());
    let converted: &OrderV2Msg = bytemuck::from_bytes(bytemuck::cast_slice(&out));
    let expected =
        OrderV2Msg { order_id: 7, price: 10, qty: 3, notional: 30, upgraded_flags: 1, ..OrderV2Msg::DEFAULT };
    assert_eq!(*converted, expected, "the defaults, then upgrade()");

    // The same version keeps its values
    let newer = OrderV2Msg { flags: 0, risk: SymbolIdOf::new(SymbolId(2)), ..expected };
    OrderV2Msg::INFO.convert_from(
        OrderV2Msg::INFO.size,
        2,
        newer.raw().bytes(),
        bytemuck::cast_slice_mut(&mut out),
    );
    assert_eq!(*bytemuck::from_bytes::<OrderV2Msg>(bytemuck::cast_slice(&out)), newer);
}

#[message("defaults.Small", version = 1)]
struct SmallMsg {
    a: u32,
}

#[message("defaults.Small", version = 2)]
struct SmallV2Msg {
    a: u32,
    #[default(2)]
    b: u32,
    c: u32,
}

/// Without defaults
#[message("defaults.Small", version = 3)]
struct SmallV3Msg {
    a: u32,
    b: u32,
    c: u32,
}

#[test]
fn the_padding_after_the_struct_is_0() {
    let mut out = [u32::MAX; 4];
    let size = SmallV2Msg::INFO.convert_from(
        4,
        1,
        SmallMsg { a: 7 }.raw().bytes(),
        bytemuck::cast_slice_mut(&mut out),
    );
    assert_eq!((size, out), (16, [7, 2, 0, 0]));

    // The same version, and one without defaults
    let mut out = [u32::MAX; 4];
    let small = SmallV2Msg { a: 1, b: 2, c: 3 };
    SmallV2Msg::INFO.convert_from(12, 2, small.raw().bytes(), bytemuck::cast_slice_mut(&mut out));
    assert_eq!(out, [1, 2, 3, 0]);
    let mut out = [u32::MAX; 4];
    SmallV3Msg::INFO.convert_from(4, 1, SmallMsg { a: 7 }.raw().bytes(), bytemuck::cast_slice_mut(&mut out));
    assert_eq!(out, [7, 0, 0, 0]);
}

#[element]
struct Level {
    price: i64,
}

#[element]
#[derive(Debug, PartialEq)]
struct LevelV2 {
    price: i64,
    #[default(1)]
    orders: u32,
    _pad0: u32,
    risk: SymbolIdOf<RiskSym>,
}

#[element]
struct LevelV3 {
    price: i64,
    orders: u32,
    _pad0: u32,
    risk: SymbolIdOf<RiskSym>,
    venue: u64,
}

const LEVEL: LevelV2 = LevelV2 { price: 0, orders: 1, _pad0: 0, risk: UNDEFINED };

#[message("defaults.Depth", version = 1, arrays(levels: Level))]
struct DepthMsg {
    seq: u64,
}

#[message("defaults.Depth", version = 2, arrays(levels: LevelV2))]
struct DepthV2Msg {
    seq: u64,
    #[default(9)]
    source: u64,
}

#[message("defaults.Depth", version = 3, arrays(levels: LevelV3))]
struct DepthV3Msg {
    seq: u64,
    source: u64,
}

/// Converts a record of `M` into version 2
fn depth_v2<M: Record + ?Sized>(record: &M) -> (u64, u64, Vec<LevelV2>) {
    let info = <Flex<DepthV2Msg>>::INFO;
    let mut out = vec![0_u64; 64];
    let size = info.convert_from(
        M::INFO.size,
        M::INFO.version,
        record.raw().bytes(),
        bytemuck::cast_slice_mut(&mut out),
    );
    let depth = Flex::<DepthV2Msg>::from_bytes_mut(&mut bytemuck::cast_slice_mut(&mut out)[..size]);
    (depth.seq, depth.source, depth.array(DepthV2Msg::LEVELS).iter().copied().collect())
}

#[test]
fn the_new_fields_of_the_elements_get_their_defaults() {
    let mut depth = DepthMsg::boxed(4);
    depth.seq = 3;
    for price in [10, 11] {
        depth.array_mut(DepthMsg::LEVELS).push(Level { price }).unwrap();
    }
    let levels = vec![LevelV2 { price: 10, ..LEVEL }, LevelV2 { price: 11, ..LEVEL }];
    assert_eq!(depth_v2(&*depth), (3, 9, levels));

    // Elements of a newer version are cut, and keep their values
    let mut newer = DepthV3Msg::boxed(2);
    newer.source = 4;
    let risk = SymbolIdOf::new(SymbolId(5));
    newer
        .array_mut(DepthV3Msg::LEVELS)
        .push(LevelV3 { price: 1, orders: 2, _pad0: 0, risk, venue: 6 })
        .unwrap();
    assert_eq!(depth_v2(&*newer), (0, 4, vec![LevelV2 { price: 1, orders: 2, _pad0: 0, risk }]));
}

#[test]
fn a_subscriber_of_a_newer_version_gets_the_defaults() {
    let orders = Dispatcher::of::<OrderV2Msg>("Orders", &[]).unwrap();
    let seen = Rc::new(RefCell::new(Vec::new()));
    let keep = seen.clone();
    let read = move |_: SymbolId, raw: RawRecord<'_>| {
        // SAFETY: a raw subscriber gets records of the dispatcher's version
        keep.borrow_mut().push(*unsafe { <OrderV2Msg as Record>::from_raw(raw) });
    };
    orders.subscribe_raw(None, MsgSymbols::Any, read).unwrap();
    let old = orders.publisher::<OrderMsg, NoSymbol>(None).unwrap();
    orders.start().unwrap();
    old.publish(SymbolId(1), &OrderMsg { order_id: 4, price: 2, qty: 5, _pad0: 0 }).unwrap();
    let expected =
        OrderV2Msg { order_id: 4, price: 2, qty: 5, notional: 10, upgraded_flags: 1, ..OrderV2Msg::DEFAULT };
    assert_eq!(*seen.borrow(), [expected]);
}

/// A symbol with arrays: its elements have no defaults either
#[symbol("defaults.Ladder", version = 1, arrays(levels: Level))]
struct LadderSym {
    #[parent]
    h: MainSymbol,
}

#[symbol("defaults.Ladder", version = 2, arrays(levels: LevelV2))]
struct LadderV2Sym {
    #[parent]
    h: MainSymbol,
}

/// The bytes of a record of `info` with these capacities, made by `init_record` in memory of other values
fn made(info: &nodenative::RecordInfo, capacities: &[u32]) -> Vec<u64> {
    let mut words = vec![u64::MAX; info.required_size(capacities).unwrap() / 8];
    info.init_record(bytemuck::cast_slice_mut(&mut words), capacities);
    words
}

#[test]
fn the_records_that_the_engine_makes_get_the_defaults() {
    let mut depth = DepthV2Msg::boxed(4);
    assert_eq!((depth.seq, depth.source, depth.array_mut(DepthV2Msg::LEVELS).capacity()), (0, 9, 4));

    let order = made(OrderV2Msg::INFO, &[]);
    assert_eq!(*bytemuck::from_bytes::<OrderV2Msg>(bytemuck::cast_slice(&order)), OrderV2Msg::DEFAULT);
    let mut words = made(<Flex<DepthV2Msg>>::INFO, &[2]);
    let depth = Flex::<DepthV2Msg>::from_bytes_mut(bytemuck::cast_slice_mut(&mut words));
    assert_eq!((depth.source, depth.array_mut(DepthV2Msg::LEVELS).capacity()), (9, 2));
    assert!(words[size_of::<DepthV2Msg>() / 8..].iter().all(|&word| word == 0), "0 after the struct");

    // A symbol has none: 0
    let option = made(OptionSym::INFO, &[]);
    assert!(option.iter().all(|&word| word == 0));
    assert_eq!(<Flex<LadderV2Sym>>::INFO.element_defaults(0), None);
    assert_eq!(<Flex<DepthV2Msg>>::INFO.element_defaults(0), Some(bytemuck::bytes_of(&LEVEL)));
}

#[test]
fn the_keys_that_a_json_text_doesnt_have_get_their_defaults() {
    let mut order = OrderV2Msg { flags: 3, qty: 4, ..OrderV2Msg::DEFAULT };
    text::from_json(
        OrderV2Msg::INFO,
        r#"{"order_id": 4, "price": 2}"#,
        bytemuck::bytes_of_mut(&mut order),
        None,
    )
    .unwrap();
    assert_eq!(order, OrderV2Msg { order_id: 4, price: 2, ..OrderV2Msg::DEFAULT }, "over other values");

    let json = r#"{"seq": 1, "levels": [{"price": 10}, {"price": 11, "orders": 2}]}"#;
    let info = <Flex<DepthV2Msg>>::INFO;
    let mut words = made(info, &[4]);
    words[std::mem::offset_of!(DepthV2Msg, source) / 8] = 5;
    text::from_json(info, json, bytemuck::cast_slice_mut(&mut words), None).unwrap();
    let depth = Flex::<DepthV2Msg>::from_bytes_mut(bytemuck::cast_slice_mut(&mut words));
    assert_eq!((depth.seq, depth.source), (1, 9));
    let levels: Vec<LevelV2> = depth.array(DepthV2Msg::LEVELS).iter().copied().collect();
    assert_eq!(
        levels,
        [LevelV2 { price: 10, ..LEVEL }, LevelV2 { price: 11, orders: 2, ..LEVEL }],
        "in the elements"
    );

    // A symbol: 0, in its elements too
    let mut option = OptionSym::zeroed();
    text::from_json(OptionSym::INFO, r#"{"h": {"name": "X"}}"#, bytemuck::bytes_of_mut(&mut option), None)
        .unwrap();
    assert_eq!(option.underlying.id, SymbolId(0));
    let info = <Flex<LadderV2Sym>>::INFO;
    let mut words = made(info, &[1]);
    words[size_of::<LadderV2Sym>() / 8..].fill(u64::MAX); // the element of a JSON text read before
    text::from_json(
        info,
        r#"{"h": {"name": "L"}, "levels": [{"price": 1}]}"#,
        bytemuck::cast_slice_mut(&mut words),
        None,
    )
    .unwrap();
    let ladder = Flex::<LadderV2Sym>::from_bytes_mut(bytemuck::cast_slice_mut(&mut words));
    let level = ladder.array(LadderV2Sym::LEVELS)[0];
    assert_eq!((level.price, level.orders, level.risk.id), (1, 0, SymbolId(0)));
}

#[test]
fn a_null_cell_leaves_the_default() {
    let table = parse_csv("small", "a,b,c\n1,,3\n", b',', "small.csv").unwrap();
    let rows: Vec<SmallV2Msg> = table.rows().unwrap();
    assert_eq!((rows[0].a, rows[0].b, rows[0].c), (1, 2, 3));
}

#[test]
fn the_elements_of_a_symbol_are_converted_without_defaults() {
    let mut ladder = LadderSym::boxed(2);
    ladder.h = MainSymbol::new("L").unwrap();
    ladder.array_mut(LadderSym::LEVELS).push(Level { price: 4 }).unwrap();
    let info = <Flex<LadderV2Sym>>::INFO;
    let mut out = vec![0_u64; 32];
    let size = info.convert_from(
        <Flex<LadderSym>>::INFO.size,
        1,
        ladder.raw().bytes(),
        bytemuck::cast_slice_mut(&mut out),
    );
    let newer = Flex::<LadderV2Sym>::from_bytes_mut(&mut bytemuck::cast_slice_mut(&mut out)[..size]);
    let level = newer.array(LadderV2Sym::LEVELS)[0];
    assert_eq!((level.price, level.orders, level.risk.id), (4, 0, SymbolId(0)));
}
