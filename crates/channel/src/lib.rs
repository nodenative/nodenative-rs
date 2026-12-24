//! Frames of bytes between threads, without locks. See `doc/threads.md`.
//!
//! [`Disruptor`]: any number of publishers and subscribers, every subscriber receives every frame.
//!
//! [`LastValueCache`]: the latest value of each cell, e.g. of each symbol, for any number of readers.
//!
//! [`LvcCycleCache`] and [`LvcCycleTransform`]: the cells of a `LastValueCache` as one thread sees them in one cycle of
//! its loop.
//!
//! [`LvcLocal`]: the latest value of each cell for the one thread that sets and reads them, e.g. fed by a `Disruptor`.
//!
//! This crate knows nothing of messages, nodes or logs.

mod disruptor;
mod lvc;
mod lvc_cycle;
mod lvc_local;
mod memory;

pub use disruptor::{Builder, Claim, ClaimError, Disruptor, DisruptorError, Frame, Publisher, Subscriber};
pub use lvc::{LastValueCache, LvcError, Value, Writer};
pub use lvc_cycle::{Cycle, LvcCycleCache, LvcCycleTransform, TransformCycle, View};
pub use lvc_local::LvcLocal;
