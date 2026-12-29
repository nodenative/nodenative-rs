extern crate nodenative_core as nodenative;

mod common;

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use common::*;
use std::sync::Arc;

use nodenative::{
    DispatchError, Dispatcher, Flex, MainSymbol, Message, MsgSymbol, MsgSymbols, NoSymbol, PublishError,
    Publisher, RawRecord, Record, SymbolId, SymbolIdOf, SymbolStore, element, message, symbol,
};

/// The symbol of a message, its content, and where it was
type Seen<T> = (SymbolId, T, *const T);

/// What a subscriber received
struct Received<T> {
    messages: Rc<RefCell<Vec<Seen<T>>>>,
}

impl<T: nodenative::Message + Copy> Received<T> {
    fn new(dispatcher: &Dispatcher) -> Self {
        let messages = Rc::new(RefCell::new(Vec::<Seen<T>>::new()));
        let keep = messages.clone();
        dispatcher
            .subscribe::<T, NoSymbol>(None, move |symbol, message| {
                keep.borrow_mut().push((symbol, *message, message))
            })
            .unwrap();
        Self { messages }
    }
    /// The same for a node that carries the messages for others, in the version of the dispatcher: it gets the older
    /// ones of this thread converted
    fn carried(dispatcher: &Dispatcher) -> Self {
        let messages = Rc::new(RefCell::new(Vec::<Seen<T>>::new()));
        let keep = messages.clone();
        carry(dispatcher, move |symbol, message: &T| keep.borrow_mut().push((symbol, *message, message)));
        Self { messages }
    }
    fn len(&self) -> usize {
        self.messages.borrow().len()
    }
    fn at(&self, index: usize) -> Seen<T> {
        self.messages.borrow()[index]
    }
}

/// Subscribes as a node that carries the messages for others (a Disruptor, an LVC): a raw subscriber, in the version of
/// the dispatcher, `M`'s
fn carry<M: Message + ?Sized>(dispatcher: &Dispatcher, handler: impl Fn(SymbolId, &M) + 'static) {
    assert!(M::INFO.same_layout(dispatcher.info()));
    let read = move |symbol: SymbolId, raw: RawRecord<'_>| {
        // SAFETY: a raw subscriber gets records of the dispatcher's version, M's
        handler(symbol, unsafe { M::from_raw(raw) })
    };
    dispatcher.subscribe_raw(None, MsgSymbols::Any, read).unwrap();
}

fn start_error(dispatcher: &Dispatcher) -> String {
    dispatcher.start().map_or_else(|e| e.to_string(), |()| "no error".into())
}

#[test]
fn names_of_one_type() {
    let trading = Dispatcher::of::<BoolMsg>("TradingStatus", &[]).unwrap();
    let connection = Dispatcher::of::<BoolMsg>("ConnectionStatus", &[]).unwrap();
    let trading_received = Received::<BoolMsg>::new(&trading);
    let connection_received = Received::<BoolMsg>::new(&connection);
    let on = BoolMsg::ON;
    assert_eq!(trading.publish(SymbolId(0), &on), Err(PublishError::NotStarted));
    trading.start().unwrap();
    connection.start().unwrap();

    trading.publish(SymbolId(5), &on).unwrap();
    trading.publish(SymbolId::UNDEFINED, &on).unwrap();
    connection.publish(SymbolId(2), &BoolMsg::default()).unwrap();
    assert_eq!((trading_received.len(), connection_received.len()), (2, 1), "only the messages of its name");
    assert_eq!(trading_received.at(0), (SymbolId(5), on, &raw const on), "same version: no copy");
    assert_eq!(trading_received.at(1).0, SymbolId::UNDEFINED);
    assert_eq!(trading.publish(SymbolId(0), &OrderMsg::default()), Err(PublishError::WrongType));
}

#[test]
fn newer_publisher_older_subscriber() {
    let orders = Dispatcher::of::<OrderV2Msg>("Orders", &[]).unwrap();
    let v1 = Received::<OrderMsg>::new(&orders);
    let v2 = Received::<OrderV2Msg>::new(&orders);
    let publisher = orders.publisher::<OrderV2Msg, NoSymbol>(None).unwrap();
    orders.start().unwrap();
    let order = OrderV2Msg { order_id: 1, flags: 3, ..Default::default() };
    publisher.publish(SymbolId(0), &order).unwrap();
    assert_eq!(v1.at(0).2, (&raw const order).cast(), "a newer message is read as it is");
    assert_eq!(v1.at(0).1.order_id, 1);
    assert_eq!(v2.at(0).1.flags, 3);
}

#[test]
fn older_publisher_newer_carrier() {
    let orders = Dispatcher::of::<OrderV2Msg>("Orders", &[]).unwrap();
    let v2 = Received::<OrderV2Msg>::carried(&orders);
    let old = orders.publisher::<OrderMsg, NoSymbol>(None).unwrap();
    orders.start().unwrap();
    old.publish(SymbolId(7), &OrderMsg { order_id: 4, price: -2, ..Default::default() }).unwrap();
    let (symbol, order, _) = v2.at(0);
    assert_eq!(symbol, SymbolId(7));
    let upgraded = OrderV2Msg { order_id: 4, price: -2, flags: 7, ..Default::default() };
    assert_eq!(order, upgraded, "the new field 0, then set by upgrade()");
}

/// A node built with a newer struct than a node of its thread publishes would read fields that nothing sets
#[test]
fn newer_than_a_typed_publisher() {
    let orders = Dispatcher::of::<OrderV2Msg>("Orders", &[]).unwrap();
    Received::<OrderV2Msg>::new(&orders);
    orders.publisher::<OrderV2Msg, NoSymbol>(Some("feed")).unwrap();
    orders.publisher::<OrderMsg, NoSymbol>(None).unwrap();
    assert_eq!(
        start_error(&orders),
        "message Orders: subscriber (no node) reads trading.Order version 2 (32 bytes), newer than publisher (no \
         node), trading.Order version 1 (24 bytes): nothing would set its new fields"
    );

    // An older subscriber reads a newer message as it is, and a raw publisher has the version of the dispatcher
    let orders = Dispatcher::of::<OrderV2Msg>("Orders", &[]).unwrap();
    Received::<OrderMsg>::new(&orders);
    Received::<OrderV2Msg>::new(&orders);
    orders.publisher::<OrderV2Msg, NoSymbol>(None).unwrap();
    orders.raw_publisher(None, MsgSymbols::None).unwrap();
    orders.relay_publisher(None).unwrap();
    assert_eq!(start_error(&orders), "no error");
}

#[element]
struct DepthLevel {
    price: i64,
}

#[element]
struct DepthLevelV2 {
    price: i64,
    orders: u32,
    _pad0: u32,
}

#[message("test.Depth", version = 1, arrays(levels: DepthLevel))]
struct DepthMsg {
    seq: u64,
}

/// Sets its new fields, those of its elements too, when it is converted from version 1
#[message("test.Depth", version = 2, arrays(levels: DepthLevelV2), upgrade)]
struct DepthV2Msg {
    seq: u64,
    source: u32,
    upgraded_from: u32,
}

impl DepthV2Msg {
    fn upgrade(record: &mut Flex<Self>, from_version: u32) {
        record.source = 1;
        record.upgraded_from = from_version;
        let mut levels = record.array_mut(Self::LEVELS);
        for i in 0..levels.len() {
            levels.get_mut(i).unwrap().orders = 1;
        }
    }
}

#[test]
fn upgrade() {
    let depth = Dispatcher::of::<Flex<DepthV2Msg>>("Depth", &[4]).unwrap();
    type Seen = (u32, u32, Vec<u32>); // source, upgraded_from, orders
    let seen = Rc::new(RefCell::new(Vec::<Seen>::new()));
    let keep = seen.clone();
    carry(&depth, move |_, message: &Flex<DepthV2Msg>| {
        let orders = message.array(DepthV2Msg::LEVELS).iter().map(|level| level.orders).collect();
        keep.borrow_mut().push((message.source, message.upgraded_from, orders));
    });
    let old = depth.publisher::<Flex<DepthMsg>, NoSymbol>(None).unwrap();
    let current = depth.publisher::<Flex<DepthV2Msg>, NoSymbol>(None).unwrap();
    depth.start().unwrap();

    let mut message = DepthMsg::boxed(4);
    message.array_mut(DepthMsg::LEVELS).push(DepthLevel { price: 10 }).unwrap();
    message.array_mut(DepthMsg::LEVELS).push(DepthLevel { price: 11 }).unwrap();
    old.publish(SymbolId(0), &message).unwrap();
    let mut newer = DepthV2Msg::boxed(4);
    newer.source = 5;
    newer.array_mut(DepthV2Msg::LEVELS).push(DepthLevelV2 { price: 1, orders: 3, _pad0: 0 }).unwrap();
    current.publish(SymbolId(0), &newer).unwrap();
    assert_eq!(
        *seen.borrow(),
        [(1, 1, vec![1, 1]), (5, 0, vec![3])],
        "upgrade() of a converted message only"
    );

    // convert_from() calls it only from an older version
    let info = <Flex<DepthV2Msg>>::INFO;
    let mut out = vec![0_u64; 16];
    let size = info.convert_from(info.size, 2, newer.raw().bytes(), bytemuck::cast_slice_mut(&mut out));
    assert_eq!(Flex::<DepthV2Msg>::from_bytes_mut(&mut bytemuck::cast_slice_mut(&mut out)[..size]).source, 5);
    let size = info.convert_from(
        <Flex<DepthMsg>>::INFO.size,
        1,
        message.raw().bytes(),
        bytemuck::cast_slice_mut(&mut out),
    );
    let upgraded = Flex::<DepthV2Msg>::from_bytes_mut(&mut bytemuck::cast_slice_mut(&mut out)[..size]);
    assert_eq!(
        (upgraded.source, upgraded.upgraded_from, upgraded.array(DepthV2Msg::LEVELS).len()),
        (1, 1, 2)
    );
}

#[test]
fn versions_with_arrays() {
    #[derive(Default)]
    struct Seen {
        flags: Cell<u64>,
        prices: RefCell<Vec<i64>>,
        orders: RefCell<Vec<u32>>,
        sides: RefCell<Vec<u32>>,
    }
    let books = Dispatcher::of::<Flex<BookV2Msg>>("Book", &[4, 2]).unwrap();
    let (v1, v2) = (Rc::new(Seen::default()), Rc::new(Seen::default()));
    let seen = v1.clone();
    let on_v1 = move |_: SymbolId, book: &Flex<BookMsg>| {
        *seen.prices.borrow_mut() = book.array(BookMsg::LEVELS).iter().map(|level| level.price).collect();
        *seen.sides.borrow_mut() = book.array(BookMsg::TRADES).iter().map(|trade| trade.side).collect();
    };
    let seen = v2.clone();
    let on_v2 = move |_: SymbolId, book: &Flex<BookV2Msg>| {
        seen.flags.set(book.flags);
        *seen.prices.borrow_mut() = book.array(BookV2Msg::LEVELS).iter().map(|level| level.price).collect();
        *seen.orders.borrow_mut() = book.array(BookV2Msg::LEVELS).iter().map(|level| level.orders).collect();
        *seen.sides.borrow_mut() = book.array(BookV2Msg::TRADES).iter().map(|trade| trade.side).collect();
    };
    books.subscribe::<_, NoSymbol>(None, on_v1).unwrap();
    carry(&books, on_v2);
    let new_publisher = books.publisher::<Flex<BookV2Msg>, NoSymbol>(None).unwrap();
    let old_publisher = books.publisher::<Flex<BookMsg>, NoSymbol>(None).unwrap();
    books.start().unwrap();

    let mut old = BookMsg::boxed(4, 2);
    for price in 1..=3 {
        old.array_mut(BookMsg::LEVELS).push(level(price)).unwrap();
    }
    old.array_mut(BookMsg::TRADES).push(TradeItem { side: 2, ..Default::default() }).unwrap();
    old_publisher.publish(SymbolId(0), &old).unwrap();
    assert_eq!(*v1.prices.borrow(), [1, 2, 3]);
    assert_eq!(*v2.prices.borrow(), [1, 2, 3]);
    assert_eq!(*v2.orders.borrow(), [0, 0, 0], "new element fields are 0");
    assert_eq!(*v2.sides.borrow(), [2]);

    let mut book = BookV2Msg::boxed(4, 2);
    book.flags = 8;
    book.array_mut(BookV2Msg::LEVELS)
        .push(BookLevelV2 { price: 50, orders: 6, ..Default::default() })
        .unwrap();
    new_publisher.publish(SymbolId(0), &book).unwrap();
    assert_eq!(*v1.prices.borrow(), [50]);
    assert_eq!((v2.flags.get(), &*v2.orders.borrow()), (8, &vec![6]));
}

/// Elements whose sizes are not a multiple of 8, and an odd number of them
#[test]
fn versions_with_small_elements() {
    #[element]
    struct Tick {
        qty: u32,
    }
    #[element]
    struct TickV2 {
        qty: u32,
        venue: u16,
        side: u16,
        id: u32,
    }
    #[message("md.Ticks", version = 1, arrays(ticks: Tick, more: Tick))]
    struct TicksMsg {
        seq: u64,
    }
    #[message("md.Ticks", version = 2, arrays(ticks: TickV2, more: Tick))]
    struct TicksV2Msg {
        seq: u64,
    }
    let ticks = Dispatcher::of::<Flex<TicksV2Msg>>("Ticks", &[3, 3]).unwrap();
    let seen = Rc::new(RefCell::new(Vec::new()));
    let keep = seen.clone();
    let on_ticks = move |_: SymbolId, message: &Flex<TicksV2Msg>| {
        let new = |tick: &TickV2| (tick.qty, u32::from(tick.venue) + u32::from(tick.side) + tick.id);
        keep.borrow_mut().extend(message.array(TicksV2Msg::TICKS).iter().map(new));
        keep.borrow_mut().extend(message.array(TicksV2Msg::MORE).iter().map(|tick| (tick.qty, 0)));
    };
    carry(&ticks, on_ticks);
    let old = ticks.publisher::<Flex<TicksMsg>, NoSymbol>(None).unwrap();
    ticks.start().unwrap();
    let mut message = TicksMsg::boxed(3, 3);
    for qty in 1..=3 {
        message.array_mut(TicksMsg::TICKS).push(Tick { qty }).unwrap();
        message.array_mut(TicksMsg::MORE).push(Tick { qty: qty + 3 }).unwrap();
    }
    for _ in 0..2 {
        seen.borrow_mut().clear();
        old.publish(SymbolId(0), &message).unwrap();
        assert_eq!(*seen.borrow(), [(1, 0), (2, 0), (3, 0), (4, 0), (5, 0), (6, 0)]);
        message.array_mut(TicksMsg::TICKS).get_mut(0).unwrap().qty = 1;
    }
}

#[test]
fn capacities() {
    let small = Dispatcher::of::<Flex<BookMsg>>("Book.Small", &[2, 1]).unwrap();
    let large = Dispatcher::of::<Flex<BookMsg>>("Book.Large", &[3, 1]).unwrap();
    let calls = Rc::new(Cell::new(0));
    for dispatcher in [&small, &large] {
        let calls = calls.clone();
        dispatcher
            .subscribe::<Flex<BookMsg>, NoSymbol>(None, move |_, _| calls.set(calls.get() + 1))
            .unwrap();
        dispatcher.start().unwrap();
    }
    let mut book = BookMsg::boxed(3, 1);
    for price in 0..3 {
        book.array_mut(BookMsg::LEVELS).push(level(price)).unwrap();
    }
    assert_eq!(small.publish(SymbolId(0), &*book), Err(PublishError::Invalid), "3 levels, the name has 2");
    large.publish(SymbolId(0), &*book).unwrap();
    assert_eq!(calls.get(), 1);

    // The descriptors of a larger record
    let mut larger = BookMsg::boxed(100, 1);
    larger.array_mut(BookMsg::LEVELS).push(level(1)).unwrap();
    let mut tiny = BookMsg::boxed(0, 0);
    **tiny = **larger;
    assert_eq!(
        large.publish(SymbolId(0), &*tiny),
        Err(PublishError::Invalid),
        "the array is outside the message"
    );
}

#[test]
fn nested_conversions() {
    // A handler publishes again: each converted message keeps its own memory
    let orders = Dispatcher::of::<OrderV2Msg>("Orders", &[]).unwrap();
    let old: Publisher<OrderMsg, NoSymbol> = orders.publisher::<_, NoSymbol>(None).unwrap();
    let seen = Rc::new(RefCell::new(Vec::new()));
    let deepest = Rc::new(Cell::new(Ok(())));
    let (publisher, keep, result) = (old.clone(), seen.clone(), deepest.clone());
    carry(&orders, move |symbol, order: &OrderV2Msg| {
        let id = order.order_id;
        if id > 1
            && let Err(error) =
                publisher.publish(symbol, &OrderMsg { order_id: id - 1, ..Default::default() })
        {
            result.set(Err(error));
        }
        assert_eq!(order.order_id, id, "not overwritten by the nested message");
        keep.borrow_mut().push(id);
    });
    orders.start().unwrap();
    old.publish(SymbolId(0), &OrderMsg { order_id: 3, ..Default::default() }).unwrap();
    assert_eq!(*seen.borrow(), [1, 2, 3]);
    assert_eq!(deepest.get(), Ok(()));

    seen.borrow_mut().clear();
    old.publish(SymbolId(0), &OrderMsg { order_id: 10, ..Default::default() }).unwrap();
    assert_eq!(seen.borrow().len(), 4, "the limit");
    assert_eq!(deepest.get(), Err(PublishError::TooDeep));
    orders.close(); // the handler owns a publisher of its dispatcher
}

#[test]
fn a_panic_in_a_handler_gives_its_memory_back() {
    let orders = Dispatcher::of::<OrderV2Msg>("Orders", &[]).unwrap();
    carry(&orders, |_, order: &OrderV2Msg| assert!(order.order_id != 13));
    let old = orders.publisher::<OrderMsg, NoSymbol>(None).unwrap();
    orders.start().unwrap();
    for _ in 0..10 {
        let publish = || old.publish(SymbolId(0), &OrderMsg { order_id: 13, ..Default::default() });
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(publish)).unwrap_err();
    }
    assert_eq!(old.publish(SymbolId(0), &OrderMsg::default()), Ok(()));
}

#[test]
fn raw_subscribers() {
    let orders = Dispatcher::of::<OrderV2Msg>("Orders", &[]).unwrap();
    let sizes = Rc::new(RefCell::new(Vec::new()));
    let keep = sizes.clone();
    orders
        .subscribe_raw(None, MsgSymbols::None, move |_, message| {
            keep.borrow_mut().push(message.bytes().len())
        })
        .unwrap();
    let old = orders.publisher::<OrderMsg, NoSymbol>(None).unwrap();
    orders.start().unwrap();
    old.publish(SymbolId(0), &OrderMsg::default()).unwrap();
    orders.publish(SymbolId(0), &OrderV2Msg::default()).unwrap();
    assert_eq!(*sizes.borrow(), [32, 32], "in the version of the dispatcher");
}

#[test]
fn errors() {
    let error = |result: Result<(), DispatchError>| result.unwrap_err().to_string();
    assert_eq!(
        error(Dispatcher::of::<Flex<BookMsg>>("Books", &[1, 2, 3]).map(drop)),
        "message Books of type md.Book has 2 arrays, 3 capacities given"
    );
    let orders = Dispatcher::of::<OrderMsg>("Orders", &[]).unwrap();
    assert_eq!(
        error(orders.subscribe::<_, NoSymbol>(None, |_, _: &BoolMsg| ())),
        "message Orders has type trading.Order, not bool"
    );
    assert_eq!(
        error(orders.publisher::<OrderV2Msg, NoSymbol>(Some("risk")).map(drop)),
        "node risk uses trading.Order version 2 (32 bytes), newer than message Orders, trading.Order version 1 (24 \
         bytes)"
    );
    orders.start().unwrap();
    assert_eq!(error(orders.publisher::<OrderMsg, NoSymbol>(None).map(drop)), "message Orders is started");

    let books = Dispatcher::of::<Flex<BookMsg>>("Book", &[]).unwrap();
    assert_eq!(
        error(books.start()),
        "message Book has no capacity for its array levels: give it in the config or to the publisher"
    );
    books.add_capacities(&[10, 1]).unwrap();
    books.add_capacities(&[4, 8]).unwrap();
    assert_eq!(books.capacities(), [10, 8], "the largest of each array");
    books.start().unwrap();
    assert_eq!(error(books.add_capacities(&[1, 1])), "message Book is started");
}

#[test]
fn describe() {
    let orders = Dispatcher::of::<OrderV2Msg>("Orders", &[]).unwrap();
    assert_eq!(orders.to_string(), "Orders (trading.Order v2)");
    orders.subscribe::<_, NoSymbol>(Some("risk"), |_, _: &OrderMsg| ()).unwrap();
    assert_eq!(orders.to_string(), "Orders (trading.Order v2): subscribed by risk v1");
    for _ in 0..2 {
        orders.publisher::<OrderV2Msg, NoSymbol>(Some("feed")).unwrap();
    }
    orders.publisher::<OrderMsg, NoSymbol>(None).unwrap();
    assert_eq!(
        orders.to_string(),
        "Orders (trading.Order v2): published by feed, (no node) v1; subscribed by risk v1"
    );
}

#[test]
fn close_drops_the_handlers() {
    let owned = Rc::new(());
    let orders = Rc::new(Dispatcher::of::<OrderMsg>("Orders", &[]).unwrap());
    let (keep, itself) = (owned.clone(), orders.clone());
    orders
        .subscribe::<_, NoSymbol>(None, move |_, _: &OrderMsg| drop((keep.clone(), itself.clone())))
        .unwrap();
    let publisher = orders.publisher::<OrderMsg, NoSymbol>(None).unwrap();
    orders.start().unwrap();
    publisher.publish(SymbolId(0), &OrderMsg::default()).unwrap();
    orders.close();
    assert_eq!((Rc::strong_count(&owned), Rc::strong_count(&orders)), (1, 1), "no cycle");
    assert_eq!(publisher.publish(SymbolId(0), &OrderMsg::default()), Err(PublishError::NotStarted));
}

#[test]
fn close_while_publishing() {
    let orders = Rc::new(Dispatcher::of::<OrderMsg>("Orders", &[]).unwrap());
    let (itself, value) = (orders.clone(), Box::new(Cell::new(1)));
    let seen = Rc::new(Cell::new(0));
    let keep = seen.clone();
    orders
        .subscribe::<_, NoSymbol>(None, move |_, _: &OrderMsg| {
            itself.close();
            value.set(value.get() + 1); // still there
            keep.set(value.get());
        })
        .unwrap();
    let publisher = orders.publisher::<OrderMsg, NoSymbol>(None).unwrap();
    orders.start().unwrap();
    publisher.publish(SymbolId(0), &OrderMsg::default()).unwrap();
    assert_eq!(seen.get(), 2);
    orders.close(); // now nothing publishes: frees them
    assert_eq!(Rc::strong_count(&orders), 1);
}

/// A message as bytes, to a dispatcher that is e.g. on another thread
#[test]
fn raw_records() {
    let from = Dispatcher::of::<Flex<BookV2Msg>>("Book", &[4, 8]).unwrap();
    let to = Dispatcher::of::<Flex<BookV2Msg>>("Book", &[4, 8]).unwrap();
    let frames = Rc::new(RefCell::new(Vec::<(SymbolId, Vec<u64>)>::new()));
    let order = Rc::new(RefCell::new(Vec::new()));
    let (keep, seen) = (frames.clone(), order.clone());
    from.subscribe::<Flex<BookMsg>, NoSymbol>(None, move |_, _| seen.borrow_mut().push("node")).unwrap();
    let (info, seen) = (from.info(), order.clone());
    from.subscribe_forward(Some("bus"), move |symbol, record| {
        seen.borrow_mut().push("bus");
        let mut frame = vec![u64::MAX; info.compact_size(record.bytes()) / 8];
        info.compact(record.bytes(), bytemuck::cast_slice_mut(&mut frame));
        keep.borrow_mut().push((symbol, frame));
    })
    .unwrap();
    let received = Rc::new(RefCell::new(Vec::new()));
    let keep = received.clone();
    to.subscribe::<_, NoSymbol>(None, move |symbol, book: &Flex<BookMsg>| {
        let prices: Vec<_> = book.array(BookMsg::LEVELS).iter().map(|level| level.price).collect();
        keep.borrow_mut().push((symbol, book.instrument_id, prices));
    })
    .unwrap();
    // What forwards the messages of `to` elsewhere doesn't get those that came from elsewhere
    let forwarded = Rc::new(Cell::new(0));
    let count = forwarded.clone();
    to.subscribe_forward(Some("out"), move |_, _| count.set(count.get() + 1)).unwrap();
    let publisher = from.publisher::<Flex<BookMsg>, NoSymbol>(None).unwrap();
    let raw = to.relay_publisher(Some("bus")).unwrap();
    let local = to.publisher::<Flex<BookMsg>, NoSymbol>(Some("here")).unwrap();
    assert_eq!(
        to.to_string(),
        "Book (md.Book v2): published by bus, here v1; subscribed by out, (no node) v1"
    );
    from.start().unwrap();
    to.start().unwrap();

    let mut book = BookMsg::boxed(4, 8);
    book.instrument_id = 7;
    book.array_mut(BookMsg::LEVELS).push(level(100)).unwrap();
    publisher.publish(SymbolId(3), &book).unwrap();
    assert_eq!(*order.borrow(), ["bus", "node"]);
    for (symbol, frame) in &*frames.borrow() {
        let bytes: &[u8] = bytemuck::cast_slice(frame);
        assert_eq!(bytes.len(), info.required_size(&[1, 0]).unwrap(), "compacted");
        // SAFETY: compact() of the same type
        unsafe { raw.publish(*symbol, bytes.into()) }.unwrap();
    }
    assert_eq!(*received.borrow(), [(SymbolId(3), 7, vec![100])]);
    assert_eq!(forwarded.get(), 0, "a relayed message is not forwarded again");
    local.publish(SymbolId(4), &BookMsg::boxed(4, 8)).unwrap();
    assert_eq!((received.borrow().len(), forwarded.get()), (2, 1), "a message of this thread is");
}

#[symbol("ms.Stock", version = 1)]
struct StockSym {
    #[parent]
    h: MainSymbol,
    currency: u32,
    lot_size: u32,
}

#[symbol("ms.Stock", version = 2)]
struct StockV2Sym {
    #[parent]
    h: MainSymbol,
    currency: u32,
    lot_size: u32,
    tick_size: f64,
}

/// A third level
#[symbol("ms.Option", version = 1)]
struct OptionSym {
    #[parent]
    h: StockSym,
    strike: i64,
}

/// A sibling of StockSym
#[symbol("ms.Future", version = 1)]
struct FutureSym {
    #[parent]
    h: MainSymbol,
    expiry: u64,
}

#[test]
fn symbols_of_publishers_and_subscribers() {
    let book = Dispatcher::of::<BoolMsg>("Book", &[]).unwrap();
    book.publisher::<BoolMsg, StockSym>(None).unwrap();
    book.publisher::<BoolMsg, StockSym>(None).unwrap();
    assert_eq!(book.publishers().len(), 1, "kept once");
    book.publisher::<BoolMsg, OptionSym>(Some("options")).unwrap();
    book.subscribe::<BoolMsg, MainSymbol>(None, |_, _| ()).unwrap();
    book.subscribe::<BoolMsg, StockV2Sym>(None, |_, _| ()).unwrap();
    let symbols = book.symbols().unwrap();
    assert_eq!(symbols, MsgSymbols::Type(OptionSym::INFO), "the most derived type");
    assert_eq!(symbols.to_string(), "ms.Option");

    book.subscribe::<BoolMsg, NoSymbol>(Some("watch"), |_, _| ()).unwrap();
    assert_eq!(
        book.start().unwrap_err().to_string(),
        "message Book: symbols that don't fit together, ms.Stock for publisher (no node), subscriber (no node); \
         ms.Option for publisher options; main for subscriber (no node); none for subscriber watch"
    );
    assert!(!book.started());

    let status = Dispatcher::of::<BoolMsg>("Status", &[]).unwrap();
    status.publisher::<BoolMsg, NoSymbol>(None).unwrap();
    status.subscribe_forward(None, |_, _| ()).unwrap();
    status.subscribe_raw(None, MsgSymbols::Any, |_, _| ()).unwrap();
    assert_eq!(status.symbols(), Ok(MsgSymbols::None));
    status.start().unwrap();
}

#[test]
fn ids_of_the_symbol_type() {
    let book = Dispatcher::of::<BoolMsg>("Book", &[]).unwrap();
    let got = Rc::new(RefCell::new(Vec::new()));
    let keep = got.clone();
    book.subscribe::<BoolMsg, StockSym>(None, move |stock: SymbolIdOf<StockSym>, _| {
        keep.borrow_mut().push(stock.id)
    })
    .unwrap();
    let keep = got.clone();
    book.subscribe::<BoolMsg, MainSymbol>(None, move |symbol, _| keep.borrow_mut().push(symbol.id)).unwrap();
    let options = book.publisher::<BoolMsg, OptionSym>(None).unwrap();
    book.start().unwrap();
    options.publish(SymbolIdOf::new(SymbolId(3)), &BoolMsg::default()).unwrap();
    assert_eq!(*got.borrow(), [SymbolId(3), SymbolId(3)], "one ID at every level");

    let status = Dispatcher::of::<BoolMsg>("Status", &[]).unwrap();
    let keep = got.clone();
    status
        .subscribe::<BoolMsg, NoSymbol>(None, move |symbol: SymbolId, _| keep.borrow_mut().push(symbol))
        .unwrap();
    let publisher = status.publisher::<BoolMsg, NoSymbol>(None).unwrap();
    status.start().unwrap();
    publisher.publish(SymbolId(42), &BoolMsg::default()).unwrap();
    publisher.publish(SymbolId::UNDEFINED, &BoolMsg::default()).unwrap();
    assert_eq!(got.borrow()[2..], [SymbolId(42), SymbolId::UNDEFINED], "any number about no symbol");

    assert_eq!(StockSym::from_symbol_id(SymbolId(5)), SymbolIdOf::<StockSym>::new(SymbolId(5)));
    assert_eq!(StockSym::to_symbol_id(SymbolIdOf::new(SymbolId(5))), SymbolId(5));
    assert_eq!(NoSymbol::from_symbol_id(SymbolId(5)), SymbolId(5));
}

#[test]
fn symbols_that_fit() {
    let named = |list: &[(&str, MsgSymbols)]| -> Vec<(String, MsgSymbols)> {
        list.iter().map(|(who, symbols)| ((*who).to_string(), symbols.clone())).collect()
    };
    let fit = |list: &[(&str, MsgSymbols)]| MsgSymbols::fit(&named(list));
    let (stock, stock_v2) = (MsgSymbols::of::<StockSym>(), MsgSymbols::of::<StockV2Sym>());
    let (future, main) = (MsgSymbols::of::<FutureSym>(), MsgSymbols::of::<MainSymbol>());
    assert_eq!(fit(&[]), Ok(MsgSymbols::Any));
    assert_eq!(fit(&[("a", MsgSymbols::Any), ("b", MsgSymbols::Any)]), Ok(MsgSymbols::Any));
    assert_eq!(
        fit(&[("a", stock_v2.clone()), ("b", stock.clone())]),
        Ok(stock_v2.clone()),
        "the newest version"
    );
    assert_eq!(fit(&[("a", main.clone()), ("b", stock.clone())]), Ok(stock.clone()), "the derived type");
    assert_eq!(
        fit(&[
            ("publisher feed", stock.clone()),
            ("subscriber a", future.clone()),
            ("reader b", stock.clone())
        ]),
        Err("ms.Stock for publisher feed, reader b; ms.Future for subscriber a".into()),
        "siblings"
    );
    assert_eq!(
        fit(&[("publisher feed", MsgSymbols::None), ("the config", main.clone())]),
        Err("none for publisher feed; main for the config".into())
    );

    // A table that takes messages about no symbol too
    let store = Arc::new(SymbolStore::new(MainSymbol::INFO, 4, &[]).unwrap());
    let table = MsgSymbols::Table { store: store.clone(), or_none: true };
    assert_eq!(table.to_string(), "main or none");
    assert_eq!(fit(&[("lvc", table.clone()), ("feed", MsgSymbols::None)]), Ok(MsgSymbols::None));
    assert_eq!(fit(&[("lvc", table.clone()), ("feed", stock.clone())]), Ok(stock.clone()));
    assert_eq!(fit(&[("lvc", table.clone())]), Ok(table.clone()));
    assert_eq!(
        fit(&[
            ("subscriber lvc", table.clone()),
            ("publisher feed", future.clone()),
            ("subscriber x", stock)
        ]),
        Err("main or none for subscriber lvc; ms.Future for publisher feed; ms.Stock for subscriber x".into())
    );
    assert_eq!(
        fit(&[("subscriber lvc", table), ("publisher feed", MsgSymbols::None), ("subscriber x", future)]),
        Err("none for publisher feed; ms.Future for subscriber x".into()),
        "the table that takes none too isn't in the conflict"
    );
    let only = MsgSymbols::Table { store, or_none: false };
    assert_eq!(
        fit(&[("lvc", only.clone()), ("feed", MsgSymbols::None)]).unwrap_err(),
        "main for lvc; none for feed"
    );
    assert_eq!(only.to_string(), "main");
}
