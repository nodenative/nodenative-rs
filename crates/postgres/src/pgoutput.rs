//! The stream of logical replication, in a `COPY BOTH`, and the messages of the plugin `pgoutput` that it carries

use std::ops::Range;
use std::time::{SystemTime, UNIX_EPOCH};

/// Seconds from 1970-01-01 to 2000-01-01, the epoch of PostgreSQL
pub const PG_EPOCH_SECONDS: i64 = 946_684_800;

/// Microseconds since 2000-01-01, the clock of the replication protocol
pub fn pg_now() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    since.as_micros() as i64 - PG_EPOCH_SECONDS * 1_000_000
}

/// A message of the server in the stream
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamMessage<'a> {
    /// XLogData (`w`): a message of `pgoutput`, and where the server's WAL ends
    XLogData { wal_end: u64, data: &'a [u8] },
    /// A keepalive (`k`), which may ask for a status at once
    Keepalive { wal_end: u64, reply_requested: bool },
}

impl<'a> StreamMessage<'a> {
    /// The message of a `COPY BOTH` row of the server: `None` for one of another kind, or too short
    pub fn read(bytes: &'a [u8]) -> Option<Self> {
        let mut reader = Reader::new(bytes);
        match reader.u8() {
            b'w' => {
                reader.u64(); // where the data starts
                let wal_end = reader.u64();
                reader.u64(); // when the server sent it
                reader.ok.then(|| Self::XLogData { wal_end, data: &bytes[reader.offset..] })
            }
            b'k' => {
                let wal_end = reader.u64();
                reader.u64(); // when the server sent it
                let reply_requested = reader.u8() != 0;
                reader.ok.then_some(Self::Keepalive { wal_end, reply_requested })
            }
            _ => None,
        }
    }
}

/// The standby status update (`r`) of the client: received, flushed and applied up to `lsn`, at `now`
/// ([`pg_now`]), no reply wanted
pub fn standby_status(lsn: u64, now: i64) -> [u8; 34] {
    let mut out = [0; 34];
    out[0] = b'r';
    out[1..9].copy_from_slice(&lsn.to_be_bytes()); // written
    out[9..17].copy_from_slice(&lsn.to_be_bytes()); // flushed
    out[17..25].copy_from_slice(&lsn.to_be_bytes()); // applied
    out[25..33].copy_from_slice(&now.to_be_bytes());
    out
}

/// A column of a relation
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    /// The OID of its type
    pub type_oid: u32,
}

/// A table, as `pgoutput` describes it before its first change
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Relation {
    pub id: u32,
    pub schema: String,
    pub name: String,
    pub columns: Vec<Column>,
}

/// A value of a row
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    Null,
    /// A value that the change didn't change and that PostgreSQL keeps out of line (TOAST): not sent
    Unchanged,
    /// Its text, at these bytes of the message
    Text(Range<usize>),
}

/// What a message of `pgoutput` is
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ChangeKind {
    Begin,
    Commit,
    Relation,
    Insert,
    Update,
    Delete,
    Truncate,
    /// Origin, Type, Message: what the nodes don't use
    #[default]
    Other,
}

/// A message of `pgoutput` that isn't valid
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    /// What it is: `relation`, `insert`, `update` or `delete`
    #[error("{0}: not valid")]
    NotValid(&'static str),
    /// Its kind
    #[error("message {0}: too short")]
    TooShort(char),
}

/// One message of `pgoutput`. Reused from one message to the next: [`decode`](Self::decode) keeps the room of its
/// values and of its relation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Change {
    pub kind: ChangeKind,
    /// The table of an insert, an update or a delete, or the one a relation describes
    pub relation: u32,
    /// Insert and update: the new row. Delete: the key, or the old row. [`text`](Self::text) gives a text.
    pub values: Vec<Value>,
    /// Commit: where the transaction ends, which the client acknowledges
    pub end_lsn: u64,
    /// Relation: the table and its columns
    pub described: Relation,
}

impl Change {
    /// Decodes a message of `pgoutput`, protocol version 1
    pub fn decode(&mut self, data: &[u8]) -> Result<(), DecodeError> {
        let mut reader = Reader::new(data);
        let kind = reader.u8();
        self.relation = 0;
        self.values.clear();
        match kind {
            b'B' => {
                self.kind = ChangeKind::Begin;
                reader.u64(); // the LSN of the commit
                reader.u64(); // the time of the commit
                reader.u32(); // xid
            }
            b'C' => {
                self.kind = ChangeKind::Commit;
                reader.u8(); // flags
                reader.u64(); // the LSN of the commit
                self.end_lsn = reader.u64();
                reader.u64(); // the time of the commit
            }
            b'R' => {
                self.kind = ChangeKind::Relation;
                let relation = &mut self.described;
                relation.id = reader.u32();
                reader.text_into(&mut relation.schema);
                reader.text_into(&mut relation.name);
                reader.u8(); // replica identity
                let count = reader.i16();
                if !reader.ok || count < 0 {
                    return Err(DecodeError::NotValid("relation"));
                }
                relation.columns.resize_with(count as usize, Column::default);
                for column in &mut relation.columns {
                    reader.u8(); // flags: part of the key
                    reader.text_into(&mut column.name);
                    column.type_oid = reader.u32();
                    reader.u32(); // the modifier of the type
                }
                self.relation = relation.id;
            }
            b'I' => {
                self.kind = ChangeKind::Insert;
                self.relation = reader.u32();
                if reader.u8() != b'N' || !reader.tuple(&mut self.values) {
                    return Err(DecodeError::NotValid("insert"));
                }
            }
            b'U' => {
                self.kind = ChangeKind::Update;
                self.relation = reader.u32();
                let mut part = reader.u8();
                if part == b'K' || part == b'O' {
                    // The old key or row, before the new one
                    if !reader.tuple(&mut self.values) {
                        return Err(DecodeError::NotValid("update"));
                    }
                    part = reader.u8();
                }
                if part != b'N' || !reader.tuple(&mut self.values) {
                    return Err(DecodeError::NotValid("update"));
                }
            }
            b'D' => {
                self.kind = ChangeKind::Delete;
                self.relation = reader.u32();
                let part = reader.u8();
                if (part != b'K' && part != b'O') || !reader.tuple(&mut self.values) {
                    return Err(DecodeError::NotValid("delete"));
                }
            }
            b'T' => self.kind = ChangeKind::Truncate,
            _ => {
                self.kind = ChangeKind::Other;
                return Ok(());
            }
        }
        if !reader.ok {
            return Err(DecodeError::TooShort(char::from(kind)));
        }
        Ok(())
    }

    /// The text of the value `column` in the message `data` it was decoded from: `None` for NULL and an unchanged
    /// value, or past the row
    pub fn text<'a>(&self, data: &'a [u8], column: usize) -> Option<&'a [u8]> {
        match self.values.get(column)? {
            Value::Text(range) => data.get(range.clone()),
            Value::Null | Value::Unchanged => None,
        }
    }
}

/// Big-endian fields of a message: a read past the end clears `ok` and gives 0
struct Reader<'a> {
    data: &'a [u8],
    offset: usize,
    ok: bool,
}

impl<'a> Reader<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, offset: 0, ok: true }
    }

    /// The next `size` bytes, or none past the end, and after a read that failed
    fn take(&mut self, size: usize) -> Option<Range<usize>> {
        let end = self.offset.checked_add(size).filter(|&end| self.ok && end <= self.data.len());
        let Some(end) = end else {
            self.ok = false;
            return None;
        };
        let range = self.offset..end;
        self.offset = end;
        Some(range)
    }

    fn number<const N: usize>(&mut self) -> [u8; N] {
        let mut bytes = [0; N];
        if let Some(range) = self.take(N) {
            bytes.copy_from_slice(&self.data[range]);
        }
        bytes
    }

    fn u8(&mut self) -> u8 {
        self.number::<1>()[0]
    }

    fn i16(&mut self) -> i16 {
        i16::from_be_bytes(self.number())
    }

    fn i32(&mut self) -> i32 {
        i32::from_be_bytes(self.number())
    }

    fn u32(&mut self) -> u32 {
        u32::from_be_bytes(self.number())
    }

    fn u64(&mut self) -> u64 {
        u64::from_be_bytes(self.number())
    }

    /// A text that ends with a 0, into `out`
    fn text_into(&mut self, out: &mut String) {
        out.clear();
        let rest = self.data.get(self.offset..).unwrap_or_default();
        let Some(size) = rest.iter().position(|&byte| byte == 0).filter(|_| self.ok) else {
            self.ok = false;
            return;
        };
        out.push_str(&String::from_utf8_lossy(&rest[..size]));
        self.offset += size + 1;
    }

    /// TupleData into `values`: the number of columns, then a kind and maybe a text each. False if not valid, or
    /// too short: a read that fails gives a kind 0, or a text that [`take`](Self::take) refuses.
    fn tuple(&mut self, values: &mut Vec<Value>) -> bool {
        let count = self.i16();
        if !self.ok || count < 0 {
            return false;
        }
        values.clear();
        for _ in 0..count {
            let value = match self.u8() {
                b'n' => Value::Null,
                b'u' => Value::Unchanged,
                // Binary values come only when asked for (the option binary): never here
                b't' | b'b' => {
                    let size = self.i32();
                    match usize::try_from(size).ok().and_then(|size| self.take(size)) {
                        Some(range) => Value::Text(range),
                        None => return false,
                    }
                }
                _ => return false,
            };
            values.push(value);
        }
        true
    }
}
