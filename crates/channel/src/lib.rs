//! Frames of bytes between threads, without locks. See `doc/threads.md`.
//!
//! [`Disruptor`]: any number of publishers and subscribers, every subscriber receives every frame.
//!
//! [`LastValueCache`]: the latest value of each cell, e.g. of each symbol, for any number of readers.
//!
//! This crate knows nothing of messages, nodes or logs.

mod disruptor;
mod lvc;
mod memory;

pub use disruptor::{Builder, Claim, ClaimError, Disruptor, DisruptorError, Frame, Publisher, Subscriber};
pub use lvc::{LastValueCache, LvcError, Value, Writer};
