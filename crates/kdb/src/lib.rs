//! kdb+ for nodenative.
//!
//! - [`ipc`]: the IPC of q, what it sends and receives on a connection. Messages read in place, with every check;
//!   written at the end of a `Vec<u8>`; compressed and expanded as q does.
//!
//! The link to a q process and the KdbPublisher and KdbSubscriber nodes come next (`doc/kdb.md`).

pub mod ipc;
