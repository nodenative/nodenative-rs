//! The code of a typed publisher, and of the call of a handler that takes `SymbolIdOf<S>`, against the same about no
//! symbol, which takes a `SymbolId`: the mirror of `samples/msg_publisher_codegen.cpp` of nodenative.
//! `bench/codegen.py` compiles it to assembly and compares the instructions of each pair. Run, it checks that the
//! probes publish and that the handlers get the messages.

use std::cell::Cell;
use std::hint::black_box;

use nodenative::{
    Dispatcher, MainSymbol, NoSymbol, PublishError, Publisher, SymbolId, SymbolIdOf, message, symbol,
};

#[message("bench.Order", version = 1)]
struct OrderMsg {
    order_id: u64,
    qty: u64,
}

#[symbol("bench.Stock", version = 1)]
struct StockSym {
    #[parent]
    h: MainSymbol,
    lot: u64,
}

thread_local! {
    /// The sum of the quantities the handlers got
    static GOT: Cell<u64> = const { Cell::new(0) };
}

/// A publish about a stock: `SymbolIdOf<StockSym>`
#[unsafe(no_mangle)]
#[inline(never)]
fn probe_publish_typed(
    publisher: &Publisher<OrderMsg, StockSym>,
    stock: SymbolIdOf<StockSym>,
    order: &OrderMsg,
) -> Result<(), PublishError> {
    publisher.publish(stock, order)
}

/// A publish about no symbol: a `SymbolId`
#[unsafe(no_mangle)]
#[inline(never)]
fn probe_publish_untyped(
    publisher: &Publisher<OrderMsg, NoSymbol>,
    symbol: SymbolId,
    order: &OrderMsg,
) -> Result<(), PublishError> {
    publisher.publish(symbol, order)
}

/// What the handler of the stocks calls
#[unsafe(no_mangle)]
#[inline(never)]
fn probe_sink_typed(stock: SymbolIdOf<StockSym>, order: &OrderMsg) {
    GOT.set(GOT.get() + black_box(stock.id.0 & order.qty));
}

/// What the handler about no symbol calls
#[unsafe(no_mangle)]
#[inline(never)]
fn probe_sink_untyped(symbol: SymbolId, order: &OrderMsg) {
    GOT.set(GOT.get() + black_box(symbol.0 & order.qty));
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let typed = Dispatcher::of::<OrderMsg>("Orders", &[])?;
    typed.subscribe::<OrderMsg, StockSym>(None, probe_sink_typed)?;
    let stocks = typed.publisher::<OrderMsg, StockSym>(None)?;
    typed.start()?;
    let untyped = Dispatcher::of::<OrderMsg>("Status", &[])?;
    untyped.subscribe::<OrderMsg, NoSymbol>(None, probe_sink_untyped)?;
    let status = untyped.publisher::<OrderMsg, NoSymbol>(None)?;
    untyped.start()?;

    let order = OrderMsg { order_id: 1, qty: 3 };
    probe_publish_typed(&stocks, SymbolIdOf::new(SymbolId(5)), black_box(&order))?;
    probe_publish_untyped(&status, SymbolId(6), black_box(&order))?;
    assert_eq!(GOT.get(), (5 & 3) + (6 & 3), "each handler got its message");
    println!("the probes publish; bench/codegen.py compares their instructions");
    Ok(())
}
