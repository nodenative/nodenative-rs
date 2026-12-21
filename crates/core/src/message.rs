//! Messages: records sent between nodes. See `doc/messages.md`.

use crate::record::{ArrayHeader, Flex, Record};

/// A message type: a struct declared with `#[message]`, or `Flex<T>` of one with arrays
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a message",
    note = "declare it with `#[message(\"name\", version = 1)]`; a message with arrays is `Flex<{Self}>`"
)]
pub trait Message: Record {}

/// The struct of a message with arrays
pub trait MessageHeader: ArrayHeader {}

impl<H: MessageHeader> Message for Flex<H> {}
