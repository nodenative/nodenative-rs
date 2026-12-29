//! What the PostgreSQL nodes of nodenative read and write, as the C++ version's `PgWire`: the messages of logical
//! replication, the stream of a `START_REPLICATION` and the changes of the plugin `pgoutput` that it carries.
//!
//! - [`StreamMessage`], [`standby_status`]: the stream between the server and the client
//! - [`Change`]: a message of `pgoutput`, protocol version 1, decoded without copying its values
//! - `Link`, with the feature `libpq`: a connection that never blocks the thread of its node

#[cfg(all(feature = "libpq", not(unix)))]
compile_error!("the feature libpq of nodenative-postgres needs Unix");

#[cfg(feature = "libpq")]
mod libpq;
#[cfg(feature = "libpq")]
mod link;
mod pgoutput;

#[cfg(feature = "libpq")]
pub use link::{Link, LinkError, LinkState, PgResult, Put, ResultStatus};

pub use pgoutput::{
    Change, ChangeKind, Column, DecodeError, PG_EPOCH_SECONDS, Relation, StreamMessage, Value, pg_now,
    standby_status,
};
