//! The messages of the tests, the same as in the tests of the C++ nodenative
#![allow(dead_code)]

use nodenative::{element, message};

#[message("trading.Order", version = 1)]
#[derive(Debug, Default, PartialEq)]
pub struct OrderMsg {
    pub order_id: u64,
    pub price: i64,
    pub qty: u32,
    pub _pad0: u32,
}

#[message("trading.Order", version = 2, upgrade)]
#[derive(Debug, Default, PartialEq)]
pub struct OrderV2Msg {
    pub order_id: u64,
    pub price: i64,
    pub qty: u32,
    pub _pad0: u32,
    pub flags: u32,
    pub _pad1: u32,
}

impl OrderV2Msg {
    /// The default of the new field for a message of an older version, converted
    fn upgrade(&mut self, from_version: u32) {
        if from_version < 2 {
            self.flags = 7;
        }
    }
}

#[message("bool", version = 1)]
#[derive(Debug, Default, PartialEq)]
pub struct BoolMsg {
    pub value: u8,
    pub _pad0: [u8; 7],
}

impl BoolMsg {
    pub const ON: Self = Self { value: 1, _pad0: [0; 7] };
}

#[element]
#[derive(Debug, Default, PartialEq)]
pub struct BookLevel {
    pub price: i64,
    pub qty: u32,
    pub _pad0: u32,
}

#[element]
#[derive(Debug, Default, PartialEq)]
pub struct BookLevelV2 {
    pub price: i64,
    pub qty: u32,
    pub _pad0: u32,
    pub orders: u32,
    pub _pad1: u32,
}

#[element]
#[derive(Debug, Default, PartialEq)]
pub struct TradeItem {
    pub price: i64,
    pub qty: u32,
    pub side: u32,
}

#[message("md.Book", version = 1, arrays(levels: BookLevel, trades: TradeItem))]
#[derive(Debug)]
pub struct BookMsg {
    pub instrument_id: u64,
    pub seq: u64,
}

#[message("md.Book", version = 2, arrays(levels: BookLevelV2, trades: TradeItem))]
#[derive(Debug)]
pub struct BookV2Msg {
    pub instrument_id: u64,
    pub seq: u64,
    pub flags: u64,
}

pub fn level(price: i64) -> BookLevel {
    BookLevel { price, ..Default::default() }
}
