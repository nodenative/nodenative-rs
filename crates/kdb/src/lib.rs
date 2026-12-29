//! kdb+ for nodenative.
//!
//! - [`ipc`]: the IPC of q, what it sends and receives on a connection. Messages read in place, with every check;
//!   written at the end of a `Vec<u8>`; compressed and expanded as q does.
//! - [`link`]: a connection to q on the thread of a node, which it never blocks once the engine runs: the login,
//!   ordered sends, and the messages that q sends, framed and expanded.
//!
//! The KdbPublisher and KdbSubscriber nodes come next (`doc/kdb.md`).

pub mod ipc;
pub mod link;
