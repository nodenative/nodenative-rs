//! Frames of bytes between threads, without locks. See `doc/threads.md`.
//!
//! [`Disruptor`]: any number of publishers and subscribers, every subscriber receives every frame.
//!
//! This crate knows nothing of messages, nodes or logs.

mod disruptor;
mod memory;

pub use disruptor::{Builder, Claim, ClaimError, Disruptor, DisruptorError, Frame, Publisher, Subscriber};
