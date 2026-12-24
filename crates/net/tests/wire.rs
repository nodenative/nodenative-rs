//! The frames, compared with those of the C++ nodenative

use std::mem::offset_of;

use nodenative::{ArrayInfo, Fields, RecordId, RecordInfo};
use nodenative_net::wire::{self, CONFLATED, Kind, NO_SYMBOL, WireError};

/// What `tests/cpp/frames.cpp` prints with the C++ nodenative at d8a27bb and ff9265d; the Snapshot at d9aa34a, the
/// filled Symbol at c1edcd9
const CPP: &str = "
hello 300000000100000000000000000000004e4e57570100040008070605040302012a230000000000006665656400000000
name 4000000002000000000000000000000003000000020000008392b372f45de1f128000000020000000800000005000700426f6f6b736d642e426f6f6b00000000
symbol 480000000300000000000000000000000c000000000000008392b372f45de1f102000000280000001400000000000000070000000000000008000000000000000900000000000000
symbol-filled 480000000300000000000000000000000c000000000000008392b372f45de1f102000000280000001400000010000000070000000000000008000000000000000900000000000000
message 3800000004000100e80300000000000003000000180000000c00000000000000070000000000000008000000000000000900000000000000
message-no-symbol 2800000004000000e9030000000000000300000004000000ffffffffffffffff0700000000000000
heartbeat 18000000050000000000000000000000e903000000000000
snapshot 10000000060000000000000000000000
";

fn cpp(what: &str) -> Vec<u8> {
    let line = CPP.lines().find(|line| line.split(' ').next() == Some(what)).unwrap();
    let hex = line.split(' ').nth(1).unwrap();
    (0..hex.len()).step_by(2).map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap()).collect()
}

/// The wire doesn't send the fields
const NO_FIELDS: Fields = Fields { name: "Element", fields: &[] };
const ARRAYS: [ArrayInfo; 2] = [
    ArrayInfo { name: "levels", elem_size: 16, fields: &NO_FIELDS },
    ArrayInfo { name: "trades", elem_size: 16, fields: &NO_FIELDS },
];

/// md.Book version 2, as frames.cpp describes it
fn book() -> RecordInfo {
    RecordInfo {
        id: RecordId::of("md.Book"),
        name: "md.Book",
        version: 2,
        size: 40,
        align: 8,
        dims_offset: 8,
        arrays: &ARRAYS,
        fields: &[],
        parent: None,
        identity: None,
        key: None,
    }
}

/// The words 7, 8, 9
fn record() -> Vec<u8> {
    [7u64, 8, 9].iter().flat_map(|word| word.to_le_bytes()).collect()
}

#[test]
fn the_same_bytes_as_cpp() {
    let info = book();
    let mut out = Vec::new();
    wire::append_hello(&mut out, 0x0102_0304_0506_0708, "feed", 9002);
    assert_eq!(out, cpp("hello"));
    out.clear();
    wire::append_name(&mut out, 3, "Books", &info);
    assert_eq!(out, cpp("name"));
    out.clear();
    wire::append_symbol(&mut out, 12, &info, &record()[..20], 0);
    assert_eq!(out, cpp("symbol"));
    out.clear();
    wire::append_symbol(&mut out, 12, &info, &record()[..20], 16);
    assert_eq!(out, cpp("symbol-filled"));
    out.clear();
    wire::append_message(&mut out, 1000, 3, 12, &record(), CONFLATED);
    assert_eq!(out, cpp("message"));
    out.clear();
    wire::append_message(&mut out, 1001, 3, NO_SYMBOL, &record()[..4], 0);
    assert_eq!(out, cpp("message-no-symbol"));
    out.clear();
    wire::append_heartbeat(&mut out, 1001, 0);
    assert_eq!(out, cpp("heartbeat"));
    out.clear();
    wire::append_snapshot(&mut out);
    assert_eq!(out, cpp("snapshot"));
}

#[test]
fn reads_what_cpp_writes() {
    let data: Vec<u8> =
        ["hello", "name", "symbol", "symbol-filled", "message", "message-no-symbol", "heartbeat", "snapshot"]
            .into_iter()
            .flat_map(cpp)
            .collect();
    let mut offset = 0;
    let mut next = || wire::read_frame(&data, &mut offset).unwrap().unwrap();

    let frame = next();
    assert_eq!(frame.kind, Kind::Hello);
    let hello = frame.hello().unwrap();
    assert_eq!((hello.session, hello.recovery_port, hello.publisher), (0x0102_0304_0506_0708, 9002, "feed"));

    let name = next().name().unwrap();
    assert_eq!((name.text, name.type_name), ("Books", "md.Book"));
    let book = book();
    assert_eq!(
        (name.name.name_id, name.name.type_id, name.name.version, name.name.fixed_size),
        (3, book.id.0, 2, 40)
    );
    assert_eq!((name.name.dims, name.name.dims_offset), (2, 8));

    let symbol = next().symbol().unwrap();
    assert_eq!((symbol.symbol.index, symbol.symbol.size, symbol.record), (12, 20, &record()[..20]));
    assert_eq!(symbol.filled(), 40, "0: all of the struct");
    let symbol = next().symbol().unwrap();
    assert_eq!((symbol.symbol.filled, symbol.filled()), (16, 16));

    let frame = next();
    assert_eq!((frame.header.sequence, frame.header.flags), (1000, CONFLATED));
    let message = frame.message().unwrap();
    assert_eq!(
        (message.message.name_id, message.message.symbol, message.record),
        (3, 12, record().as_slice())
    );

    let frame = next();
    assert_eq!(frame.message().unwrap().message.symbol, NO_SYMBOL);
    assert_eq!(frame.message().unwrap().record, &record()[..4]);

    let heartbeat = next();
    assert_eq!((heartbeat.kind, heartbeat.heartbeat().unwrap().last_sequence), (Kind::Heartbeat, 1001));
    let snapshot = next();
    assert_eq!((snapshot.kind, snapshot.body.len()), (Kind::Snapshot, 0));
    assert_eq!(offset, data.len());
    assert!(wire::read_frame(&data, &mut offset).unwrap().is_none(), "nothing more");
}

/// A publisher's `filled` past its struct counts as all of it
#[test]
fn filled_is_at_most_the_struct() {
    let mut frame = Vec::new();
    wire::append_symbol(&mut frame, 12, &book(), &record()[..20], 41);
    let mut offset = 0;
    let symbol = wire::read_frame(&frame, &mut offset).unwrap().unwrap().symbol().unwrap();
    assert_eq!((symbol.symbol.filled, symbol.filled()), (41, 40));
}

#[test]
fn a_frame_in_parts() {
    let whole = cpp("message");
    for cut in [0, 8, 15, 16, whole.len() - 1] {
        let mut offset = 0;
        assert!(wire::read_frame(&whole[..cut], &mut offset).unwrap().is_none(), "incomplete at {cut}");
        assert_eq!(offset, 0, "stays at the start of the frame");
    }
}

/// A header with a size and a kind, and a body of zeros
fn frame(size: u32, kind: u16) -> Vec<u8> {
    let mut bytes = vec![0; size.max(16) as usize];
    bytes[..4].copy_from_slice(&size.to_le_bytes());
    bytes[4..6].copy_from_slice(&kind.to_le_bytes());
    bytes
}

fn error(bytes: &[u8]) -> String {
    wire::read_frame(bytes, &mut 0).unwrap_err().to_string()
}

#[test]
fn wrong_frames() {
    assert_eq!(error(&frame(12, 1)), "a frame of 12 bytes: from 16 to 64 MiB, a multiple of 8");
    assert_eq!(error(&frame(20, 1)), "a frame of 20 bytes: from 16 to 64 MiB, a multiple of 8");
    let mut huge = frame(16, 1);
    huge[..4].copy_from_slice(&((64u32 << 20) + 8).to_le_bytes());
    assert_eq!(error(&huge), "a frame of 67108872 bytes: from 16 to 64 MiB, a multiple of 8");
    assert_eq!(error(&frame(16, 7)), "a frame of unknown kind 7");
    assert_eq!(error(&frame(16, 0)), "a frame of unknown kind 0");

    // Bodies that don't hold what their header says
    let body = |size: u32, kind: u16| -> Result<(), WireError> {
        let bytes = frame(size, kind);
        let frame = wire::read_frame(&bytes, &mut 0).unwrap().unwrap();
        match frame.kind {
            Kind::Hello => frame.hello().map(drop),
            Kind::Name => frame.name().map(drop),
            Kind::Symbol => frame.symbol().map(drop),
            Kind::Message => frame.message().map(drop),
            Kind::Heartbeat => frame.heartbeat().map(drop),
            Kind::Snapshot => Ok(()),
        }
    };
    assert_eq!(body(16, 5).unwrap_err().0, "Heartbeat frame of 16 bytes: too small");
    assert_eq!(body(24, 4).unwrap_err().0, "Message frame of 24 bytes: too small");
    assert_eq!(
        body(40, 1).unwrap_err().0,
        "not a nodenative publisher, or another protocol: magic 0, protocol 0"
    );
    let mut message = cpp("message");
    message[16 + offset_of!(wire::Message, size)..][..4].copy_from_slice(&100u32.to_le_bytes());
    let frame = wire::read_frame(&message, &mut 0).unwrap().unwrap();
    assert_eq!(frame.message().unwrap_err().0, "Message frame of 56 bytes, it needs 132");
    let mut name = cpp("name");
    name[16 + offset_of!(wire::Name, dims)..][..4].copy_from_slice(&9u32.to_le_bytes());
    let frame = wire::read_frame(&name, &mut 0).unwrap().unwrap();
    assert_eq!(frame.name().unwrap_err().0, "Name frame with 9 arrays, at most 8");
    let mut hello = cpp("hello");
    hello[16 + offset_of!(wire::Hello, name_length)..][..2].copy_from_slice(&30u16.to_le_bytes());
    let frame = wire::read_frame(&hello, &mut 0).unwrap().unwrap();
    assert_eq!(frame.hello().unwrap_err().0, "Hello frame of 48 bytes, it needs 70");
}
