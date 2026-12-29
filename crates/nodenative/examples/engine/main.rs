//! An engine with the standard `main()`: this file only adds its messages and nodes.
//!
//!     cargo run --example engine -- -c crates/nodenative/examples/engine/engine.yaml -i demo
//!     cargo run --example engine -- -c crates/nodenative/examples/engine/engine.jsonc --var venue=XPAR --check

use std::process::ExitCode;

use nodenative::{
    MainSymbol, Node, NodeContext, NodeResult, Publisher, SymbolIdOf, SymbolTable, message, register_message,
    register_node,
};
use serde::Deserialize;
use tracing::info;

/// Whether a venue is up: published with the `SymbolId` of the venue
#[message("sample.Status", version = 1)]
struct StatusMsg {
    up: u32,
    _pad0: u32,
}
register_message!(StatusMsg);

/// Publishes the status of the venue of its params when it starts publishing
struct StatusNode {
    venue: SymbolIdOf<MainSymbol>,
    status: Publisher<StatusMsg, MainSymbol>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StatusParams {
    venue: String,
}

impl Node for StatusNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        let params: StatusParams = ctx.params()?;
        let venue =
            SymbolIdOf::new(ctx.symbol_table::<MainSymbol>()?.get_index(&MainSymbol::new(&params.venue)?)?);
        let status = ctx.publisher::<_, MainSymbol>(&ctx.publish_name("status", None)?, &[])?;
        Ok(Self { venue, status })
    }

    fn start_publish(&self) -> NodeResult {
        Ok(self.status.publish(self.venue, &StatusMsg { up: 1, _pad0: 0 })?)
    }
}
register_node!(StatusNode);

/// Logs the statuses it receives
struct PrinterNode {
    name: String,
    venues: SymbolTable<MainSymbol>,
}

impl Node for PrinterNode {
    fn new(ctx: &mut NodeContext<'_, Self>) -> NodeResult<Self> {
        ctx.subscribe::<_, MainSymbol>(&ctx.subscribe_name("status", "Status")?, Self::on_status)?;
        Ok(Self { name: ctx.name().into(), venues: ctx.symbol_table()? })
    }
}

impl PrinterNode {
    fn on_status(&self, venue: SymbolIdOf<MainSymbol>, status: &StatusMsg) {
        info!(
            node = self.name,
            "{} is {}",
            self.venues.at(venue.id),
            if status.up != 0 { "up" } else { "down" }
        );
    }
}
register_node!(PrinterNode);

fn main() -> ExitCode {
    nodenative::run()
}
