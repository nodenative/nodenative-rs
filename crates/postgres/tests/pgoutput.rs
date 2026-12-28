//! The messages of logical replication, built as the server sends them

use std::time::{SystemTime, UNIX_EPOCH};

use nodenative_postgres::{
    Change, ChangeKind, Column, DecodeError, PG_EPOCH_SECONDS, Relation, StreamMessage, Value, pg_now,
    standby_status,
};

/// A message, field by field, big-endian
#[derive(Default)]
struct Message(Vec<u8>);

impl Message {
    fn new(kind: u8) -> Self {
        Self(vec![kind])
    }
    fn u8(mut self, value: u8) -> Self {
        self.0.push(value);
        self
    }
    fn i16(mut self, value: i16) -> Self {
        self.0.extend(value.to_be_bytes());
        self
    }
    fn i32(mut self, value: i32) -> Self {
        self.0.extend(value.to_be_bytes());
        self
    }
    fn u32(mut self, value: u32) -> Self {
        self.0.extend(value.to_be_bytes());
        self
    }
    fn u64(mut self, value: u64) -> Self {
        self.0.extend(value.to_be_bytes());
        self
    }
    fn text(mut self, text: &str) -> Self {
        self.0.extend(text.as_bytes());
        self.0.push(0);
        self
    }
    /// A value of TupleData with a text
    fn value(self, text: &str) -> Self {
        let mut message = self.u8(b't').i32(text.len() as i32);
        message.0.extend(text.as_bytes());
        message
    }
}

fn decoded(message: &Message) -> Result<Change, DecodeError> {
    let mut change = Change::default();
    change.decode(&message.0).map(|()| change)
}

/// The texts of a row, `-` for NULL and `~` for an unchanged value
fn row(change: &Change, data: &[u8]) -> Vec<String> {
    let text = |(column, value): (usize, &Value)| match value {
        Value::Null => "-".to_owned(),
        Value::Unchanged => "~".to_owned(),
        Value::Text(_) => String::from_utf8(change.text(data, column).unwrap().to_vec()).unwrap(),
    };
    change.values.iter().enumerate().map(text).collect()
}

#[test]
fn transactions() {
    let begin = Message::new(b'B').u64(0x1_0000_0100).u64(1234).u32(77);
    assert_eq!(decoded(&begin).unwrap().kind, ChangeKind::Begin);
    let commit = Message::new(b'C').u8(0).u64(0x1_0000_0100).u64(0x1_0000_0180).u64(1234);
    let change = decoded(&commit).unwrap();
    assert_eq!((change.kind, change.end_lsn), (ChangeKind::Commit, 0x1_0000_0180));
    // Origin, Type, Message: nothing the nodes use, whatever follows
    assert_eq!(decoded(&Message::new(b'O').u64(1)).unwrap().kind, ChangeKind::Other);
    assert_eq!(decoded(&Message::new(b'M')).unwrap().kind, ChangeKind::Other);
    assert_eq!(decoded(&Message::default()).unwrap().kind, ChangeKind::Other);
    assert_eq!(decoded(&Message::new(b'T').u32(1).u8(0).u32(16384)).unwrap().kind, ChangeKind::Truncate);
}

#[test]
fn relation() {
    let message = Message::new(b'R')
        .u32(16384)
        .text("md")
        .text("trades")
        .u8(b'd')
        .i16(2)
        .u8(1)
        .text("id")
        .u32(20)
        .i32(-1)
        .u8(0)
        .text("note")
        .u32(25)
        .i32(-1);
    let change = decoded(&message).unwrap();
    assert_eq!((change.kind, change.relation), (ChangeKind::Relation, 16384));
    let columns =
        vec![Column { name: "id".into(), type_oid: 20 }, Column { name: "note".into(), type_oid: 25 }];
    assert_eq!(change.described, Relation { id: 16384, schema: "md".into(), name: "trades".into(), columns });
}

#[test]
fn rows() {
    let insert = Message::new(b'I').u32(7).u8(b'N').i16(3).value("42").u8(b'n').u8(b'u');
    let change = decoded(&insert).unwrap();
    assert_eq!((change.kind, change.relation), (ChangeKind::Insert, 7));
    assert_eq!(row(&change, &insert.0), ["42", "-", "~"]);
    assert_eq!(change.text(&insert.0, 1), None);
    assert_eq!(change.text(&insert.0, 3), None, "past the row");
    // An update gives the new row, after the old key or row if the table sends it
    for old in *b"KO" {
        let update =
            Message::new(b'U').u32(7).u8(old).i16(1).value("1").u8(b'N').i16(2).value("1").value("x");
        let change = decoded(&update).unwrap();
        assert_eq!(
            (change.kind, row(&change, &update.0)),
            (ChangeKind::Update, vec!["1".into(), "x".into()])
        );
    }
    let update = Message::new(b'U').u32(7).u8(b'N').i16(1).value("é");
    assert_eq!(row(&decoded(&update).unwrap(), &update.0), ["é"]);
    // A delete gives the key, or the old row
    for old in *b"KO" {
        let delete = Message::new(b'D').u32(7).u8(old).i16(1).value("1");
        let change = decoded(&delete).unwrap();
        assert_eq!(
            (change.kind, change.relation, row(&change, &delete.0)),
            (ChangeKind::Delete, 7, vec!["1".into()])
        );
    }
    // Binary values come only when asked for: as texts if they came
    let binary = Message::new(b'I').u32(7).u8(b'N').i16(1).u8(b'b').i32(1).u8(b'z');
    assert_eq!(row(&decoded(&binary).unwrap(), &binary.0), ["z"]);
    let empty = Message::new(b'I').u32(7).u8(b'N').i16(1).value("");
    assert_eq!(row(&decoded(&empty).unwrap(), &empty.0), [""]);
}

// One change for every message: the values of the last one only
#[test]
fn reused() {
    let long = Message::new(b'I').u32(7).u8(b'N').i16(3).value("1").value("2").value("3");
    let short = Message::new(b'I').u32(8).u8(b'N').i16(1).value("x");
    let mut change = Change::default();
    change.decode(&long.0).unwrap();
    let room = change.values.capacity();
    change.decode(&short.0).unwrap();
    assert_eq!((change.relation, row(&change, &short.0)), (8, vec!["x".into()]));
    assert_eq!(change.values.capacity(), room);
    change.decode(&Message::new(b'B').u64(1).u64(2).u32(3).0).unwrap();
    assert_eq!((change.kind, change.relation, change.values.len()), (ChangeKind::Begin, 0, 0));
}

#[test]
fn not_valid() {
    let not_valid = |message: Message| decoded(&message).unwrap_err().to_string();
    let insert = || Message::new(b'I').u32(7);
    assert_eq!(not_valid(insert().u8(b'K').i16(0)), "insert: not valid");
    assert_eq!(not_valid(insert().u8(b'N').i16(-1)), "insert: not valid");
    assert_eq!(not_valid(insert().u8(b'N').i16(1).u8(b'x')), "insert: not valid");
    assert_eq!(not_valid(insert().u8(b'N').i16(1).u8(b't').i32(-1)), "insert: not valid");
    assert_eq!(not_valid(insert().u8(b'N').i16(1).u8(b't').i32(5).u8(b'a')), "insert: not valid");
    assert_eq!(not_valid(insert().u8(b'N').i16(2).value("1")), "insert: not valid");
    assert_eq!(not_valid(insert().u8(b'N').i16(1).u8(b't').u8(0)), "insert: not valid", "half a size");
    assert_eq!(not_valid(insert()), "insert: not valid");
    let update = || Message::new(b'U').u32(7);
    assert_eq!(not_valid(update().u8(b'X').i16(0)), "update: not valid");
    assert_eq!(not_valid(update().u8(b'K').i16(1).u8(b'x')), "update: not valid");
    assert_eq!(not_valid(update().u8(b'K').i16(0).u8(b'K').i16(0)), "update: not valid");
    assert_eq!(not_valid(Message::new(b'D').u32(7).u8(b'N').i16(0)), "delete: not valid");
    assert_eq!(not_valid(Message::new(b'D').u32(7).u8(b'K').i16(1)), "delete: not valid");
    let relation = || Message::new(b'R').u32(1).text("public").text("t").u8(b'd');
    assert_eq!(not_valid(relation().i16(-1)), "relation: not valid");
    assert_eq!(not_valid(relation()), "relation: not valid");
    assert_eq!(not_valid(Message::new(b'R').u32(1).u8(b'p')), "relation: not valid", "a name without its 0");
    // Too short: the fields that follow are missing
    assert_eq!(not_valid(relation().i16(1).u8(0).text("id").u32(20)), "message R: too short");
    assert_eq!(not_valid(Message::new(b'B').u64(1)), "message B: too short");
    assert_eq!(not_valid(Message::new(b'C').u8(0).u64(1).u64(2)), "message C: too short");
    assert_eq!(decoded(&Message::new(b'C').u8(0)).unwrap_err(), DecodeError::TooShort('C'));
}

#[test]
fn stream() {
    let data = Message::new(b'w').u64(0x10).u64(0x1_0000_0200).u64(99).u8(b'B');
    assert_eq!(
        StreamMessage::read(&data.0),
        Some(StreamMessage::XLogData { wal_end: 0x1_0000_0200, data: b"B" })
    );
    let empty = Message::new(b'w').u64(0x10).u64(0x20).u64(99);
    assert_eq!(StreamMessage::read(&empty.0), Some(StreamMessage::XLogData { wal_end: 0x20, data: b"" }));
    let keepalive = |reply: u8| Message::new(b'k').u64(0x30).u64(99).u8(reply);
    assert_eq!(
        StreamMessage::read(&keepalive(1).0),
        Some(StreamMessage::Keepalive { wal_end: 0x30, reply_requested: true })
    );
    assert_eq!(
        StreamMessage::read(&keepalive(0).0),
        Some(StreamMessage::Keepalive { wal_end: 0x30, reply_requested: false })
    );
    assert_eq!(StreamMessage::read(&Message::new(b'w').u64(0x10).u64(0x20).0), None);
    assert_eq!(StreamMessage::read(&Message::new(b'k').u64(0x30).u64(99).0), None);
    assert_eq!(StreamMessage::read(&Message::new(b'x').u64(0).u64(0).u64(0).0), None);
    assert_eq!(StreamMessage::read(&[]), None);
}

#[test]
fn status() {
    let status = standby_status(0x0102_0304_0506_0708, 0x1112_1314_1516_1718);
    let lsn = [1, 2, 3, 4, 5, 6, 7, 8];
    let expected: Vec<u8> =
        [&b"r"[..], &lsn, &lsn, &lsn, &[0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18], &[0]].concat();
    assert_eq!(status.to_vec(), expected);
    // Microseconds since 2000
    let unix = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_micros() as i64;
    let now = pg_now();
    let since_2000 = unix - PG_EPOCH_SECONDS * 1_000_000;
    assert!((since_2000 - 1_000_000..=since_2000 + 1_000_000).contains(&now), "{now} {since_2000}");
}

// Bytes that aren't a message, or a part of one: an error or a change, never a panic
#[test]
fn any_bytes() {
    let messages = [
        Message::new(b'B').u64(1).u64(2).u32(3),
        Message::new(b'C').u8(0).u64(1).u64(2).u64(3),
        Message::new(b'R').u32(1).text("public").text("t").u8(b'd').i16(1).u8(0).text("id").u32(20).i32(-1),
        Message::new(b'I').u32(7).u8(b'N').i16(3).value("42").u8(b'n').u8(b'u'),
        Message::new(b'U').u32(7).u8(b'O').i16(1).value("1").u8(b'N').i16(1).value("2"),
        Message::new(b'D').u32(7).u8(b'K').i16(1).value("1"),
        Message::new(b'w').u64(1).u64(2).u64(3).u8(b'B'),
        Message::new(b'k').u64(1).u64(2).u8(1),
    ];
    let mut change = Change::default();
    for message in &messages {
        for end in 0..=message.0.len() {
            let _ = change.decode(&message.0[..end]);
            let _ = StreamMessage::read(&message.0[..end]);
        }
    }
    // xorshift: the same bytes in every run
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let kinds = b"BCRIUDTwk";
    for _ in 0..20_000 {
        let size = (next() & 63) as usize;
        let mut bytes: Vec<u8> = (0..size).map(|_| next() as u8).collect();
        if let Some(first) = bytes.first_mut() {
            *first = kinds[(next() % kinds.len() as u64) as usize];
        }
        let _ = change.decode(&bytes);
        let _ = StreamMessage::read(&bytes);
    }
}
