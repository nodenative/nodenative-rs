//! The frames, compared with those of the C++ nodenative

use std::mem::offset_of;

use nodenative::{ArrayInfo, Fields, RecordId, RecordInfo, SymbolLevel};
use nodenative_net::wire::{
    self, CONFLATED, Kind, NO_SYMBOL, NameRef, NameRefs, NameRefsOut, NameTable, NameView, PART_OVERHEAD,
    Part, WireError,
};

/// What `tests/cpp/frames.cpp` prints with the C++ nodenative at d8a27bb and ff9265d; the Snapshot at d9aa34a, the
/// filled Symbol and the Part at c1edcd9, the Hello with levels, the Name with refs and the Symbol of a table of refs
/// at da435d7
const CPP: &str = "
hello 300000000100000000000000000000004e4e57570100040008070605040302012a230000000000006665656400000000
hello-levels 600000000100000000000000000000004e4e57570100040008070605040302012a230300020000006665656400000000165ca6b0664c742901000000600000000771e6d57dddcc7c0200000058000000c80398cea262591f0100000040000000
name-refs f000000002000000000000000000000003000000020000008392b372f45de1f128000000020000000800000005000700426f6f6b736d642e426f6f6b00000000020000000200000001000000040000000800000001000000ffffffff00000000180000000200000000000000010000000771e6d57dddcc7c00000000020001000000000000000000dad1697500a4675a020000000200010000000000010000004800000001000000ffffffff010000000771e6d57dddcc7c0200000058000000c80398cea262591f0100000040000000cfad230ab9dd50c40100000050000000db2750f0a7ad10c40100000048000000
name 4000000002000000000000000000000003000000020000008392b372f45de1f128000000020000000800000005000700426f6f6b736d642e426f6f6b00000000
symbol 480000000300000000000000000000000c000000000000008392b372f45de1f102000000280000001400000000000000070000000000000008000000000000000900000000000000
symbol-ref 480000000300000000000000000000000c0000000000000096eef90d4d24d66f02000000280000001400000010000000070000000000000008000000000000000900000000000000
symbol-filled 480000000300000000000000000000000c000000000000008392b372f45de1f102000000280000001400000010000000070000000000000008000000000000000900000000000000
message 3800000004000100e80300000000000003000000180000000c00000000000000070000000000000008000000000000000900000000000000
message-no-symbol 2800000004000000e9030000000000000300000004000000ffffffffffffffff0700000000000000
heartbeat 18000000050000000000000000000000e903000000000000
snapshot 10000000060000000000000000000000
part 300000000700000000000000000000000500000000000000380000001000000003000000180000000c00000000000000
";

fn cpp(what: &str) -> Vec<u8> {
    let line = CPP.lines().find(|line| line.split(' ').next() == Some(what)).unwrap();
    let hex = line.split(' ').nth(1).unwrap();
    (0..hex.len()).step_by(2).map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap()).collect()
}

/// The wire doesn't send the fields
const NO_FIELDS: Fields = Fields { name: "Element", fields: &[], defaults: None };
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
        upgrade: None,
        defaults: None,
    }
}

const MAIN: RecordId = RecordId::of("main");
/// The levels of frames.cpp: an option, a stock in version 2, the name, which tells the symbols apart
static NAME_LEVEL: RecordInfo = RecordInfo { identity: Some(MAIN), ..RecordInfo::of::<[u64; 8]>("main", 1) };
static STOCK_LEVEL: RecordInfo = RecordInfo {
    parent: Some(&NAME_LEVEL),
    identity: Some(MAIN),
    ..RecordInfo::of::<[u64; 11]>("h.Stock", 2)
};
static OPTION_LEVEL: RecordInfo = RecordInfo {
    parent: Some(&STOCK_LEVEL),
    identity: Some(MAIN),
    ..RecordInfo::of::<[u64; 12]>("h.Option", 1)
};

/// The tables of the Name with refs of frames.cpp: a stock in the struct, a fixed array of two links in the elements of
/// the first array; the links name links
fn name_refs() -> NameRefsOut {
    let link = RecordId::of("x.Link");
    let table = |frames, first_level, first_ref, ref_count| NameTable {
        frames,
        first_level,
        level_count: 2,
        identity: 1,
        first_ref,
        ref_count,
    };
    let level = |name, size| SymbolLevel { type_id: RecordId::of(name), version: 1, size };
    NameRefsOut {
        refs: vec![
            NameRef { offset: 8, count: 1, dim: -1, table: 0 },
            NameRef { offset: 24, count: 2, dim: 0, table: 1 },
        ],
        tables: vec![table(STOCK_LEVEL.id.0, 0, 0, 0), table(wire::ref_frames_type(link), 2, 0, 1)],
        table_refs: vec![NameRef { offset: 72, count: 1, dim: -1, table: 1 }],
        levels: [STOCK_LEVEL.symbol_levels(), vec![level("x.Link", 80), level("x.Node", 72)]].concat(),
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
    wire::append_hello(&mut out, 0x0102_0304_0506_0708, "feed", 9002, None);
    assert_eq!(out, cpp("hello"));
    out.clear();
    wire::append_hello(&mut out, 0x0102_0304_0506_0708, "feed", 9002, Some(&OPTION_LEVEL));
    assert_eq!(out, cpp("hello-levels"));
    out.clear();
    wire::append_name(&mut out, 3, "Books", &info);
    assert_eq!(out, cpp("name"));
    out.clear();
    wire::append_name_refs(&mut out, 3, "Books", &info, &name_refs());
    assert_eq!(out, cpp("name-refs"));
    out.clear();
    wire::append_name_refs(&mut out, 3, "Books", &info, &NameRefsOut::default());
    assert_eq!(out, cpp("name"), "no table: no refs");
    out.clear();
    wire::append_symbol(&mut out, 12, &info, &record()[..20], 0);
    assert_eq!(out, cpp("symbol"));
    out.clear();
    wire::append_symbol(&mut out, 12, &info, &record()[..20], 16);
    assert_eq!(out, cpp("symbol-filled"));
    out.clear();
    wire::append_ref_symbol(&mut out, 12, &info, &record()[..20], 16);
    assert_eq!(out, cpp("symbol-ref"));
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
    out.clear();
    assert_eq!(wire::append_part(&mut out, 5, &cpp("message"), 16, 48), 16);
    assert_eq!(out, cpp("part"));
}

#[test]
fn reads_what_cpp_writes() {
    let data: Vec<u8> = [
        "hello",
        "hello-levels",
        "name",
        "symbol",
        "symbol-filled",
        "message",
        "message-no-symbol",
        "heartbeat",
        "snapshot",
        "part",
    ]
    .into_iter()
    .flat_map(cpp)
    .collect();
    let mut offset = 0;
    let mut next = || wire::read_frame(&data, &mut offset).unwrap().unwrap();

    let frame = next();
    assert_eq!(frame.kind, Kind::Hello);
    let hello = frame.hello().unwrap();
    assert_eq!((hello.session, hello.recovery_port, hello.publisher), (0x0102_0304_0506_0708, 9002, "feed"));
    assert_eq!(hello.levels().len(), 0, "a publisher without table");
    let hello = next().hello().unwrap();
    assert_eq!((hello.session, hello.recovery_port, hello.publisher), (0x0102_0304_0506_0708, 9002, "feed"));
    assert_eq!(hello.levels().collect::<Vec<_>>(), OPTION_LEVEL.symbol_levels());
    assert_eq!(hello.identity, 2);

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
    let part = next().part().unwrap();
    assert_eq!(part.part, Part { id: 5, total: 56, offset: 16 });
    assert_eq!(part.bytes, &cpp("message")[16..32]);
    assert_eq!(offset, data.len());
    assert!(wire::read_frame(&data, &mut offset).unwrap().is_none(), "nothing more");
}

/// The fields of a Hello frame read from a copy of `frame` aligned to 8: the publisher, the levels and the identity
fn read_hello(frame: &[u8]) -> Result<(String, Vec<SymbolLevel>, u32), WireError> {
    let mut words = vec![0u64; frame.len() / 8];
    bytemuck::cast_slice_mut::<u64, u8>(&mut words).copy_from_slice(frame);
    let frame = wire::read_frame(bytemuck::cast_slice(&words), &mut 0)?.unwrap();
    let hello = frame.hello()?;
    Ok((hello.publisher.into(), hello.levels().collect(), hello.identity))
}

/// The Hello has the levels of the type of the publisher's table, after its name, aligned to 8
#[test]
fn hello_levels() {
    let mut out = vec![0xff; 4096];
    out.clear(); // the capacity stays, full of 0xff
    wire::append_hello(&mut out, 42, "abc", 7, Some(&OPTION_LEVEL));
    assert_eq!(out.len(), 16 + 24 + 8 + 3 * 16);
    assert_eq!(out[16 + 24 + 3..16 + 24 + 8], [0; 5], "padding before the levels");
    let levels = OPTION_LEVEL.symbol_levels();
    assert_eq!(read_hello(&out), Ok(("abc".into(), levels.clone(), 2)));
    assert_eq!(levels[1], SymbolLevel { type_id: RecordId::of("h.Stock"), version: 2, size: 88 });

    // Not valid: the identity past the levels, too many levels, levels past the end of the frame
    let set = |out: &mut Vec<u8>, at: usize, value: &[u8]| {
        out[16 + at..16 + at + value.len()].copy_from_slice(value)
    };
    set(&mut out, offset_of!(wire::Hello, identity), &3u32.to_le_bytes());
    let error = |out: &[u8]| read_hello(out).unwrap_err().0;
    assert_eq!(
        error(&out),
        "Hello frame with 3 symbol levels, identity 3: at most 16, and the identity one of them"
    );
    set(&mut out, offset_of!(wire::Hello, identity), &0u32.to_le_bytes());
    set(&mut out, offset_of!(wire::Hello, levels), &17u16.to_le_bytes());
    assert_eq!(
        error(&out),
        "Hello frame with 17 symbol levels, identity 0: at most 16, and the identity one of them"
    );
    set(&mut out, offset_of!(wire::Hello, levels), &4u16.to_le_bytes());
    assert_eq!(error(&out), "Hello frame of 96 bytes, it needs 112");

    // A publisher without table, or an older one: none
    out.clear();
    wire::append_hello(&mut out, 42, "abc", 7, None);
    assert_eq!(out.len(), 16 + 24 + 8);
    assert_eq!(read_hello(&out), Ok(("abc".into(), Vec::new(), 0)));
    // A name of a multiple of 8: no padding
    out.clear();
    wire::append_hello(&mut out, 42, "abcdefgh", 7, Some(&STOCK_LEVEL));
    assert_eq!(out.len(), 16 + 24 + 8 + 2 * 16);
    assert_eq!(read_hello(&out), Ok(("abcdefgh".into(), STOCK_LEVEL.symbol_levels(), 1)));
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

fn name_at(bytes: &[u8], at: usize) -> Result<NameView<'_>, WireError> {
    wire::read_frame(bytes, &mut { at }).unwrap().unwrap().name()
}

/// The Name frame says the tables of the SymbolIdOf fields; one without them reads as before. As `Wire.NameRefs` of the
/// C++ nodenative.
#[test]
fn name_refs_read() {
    let refs = name_refs();
    let mut out = cpp("name-refs");
    let second = out.len();
    wire::append_name(&mut out, 4, "Books", &book());
    let view = name_at(&out, 0).unwrap();
    assert_eq!((view.text, view.type_name), ("Books", "md.Book"));
    let read = view.refs;
    assert_eq!(read.counts, NameRefs { count: 2, tables: 2, table_refs: 1, levels: 4 });
    assert_eq!([read.field(0), read.field(1)], refs.refs[..]);
    assert_eq!([read.table(0), read.table(1)], refs.tables[..]);
    assert_eq!(read.table_field(0), refs.table_refs[0]);
    assert_eq!(read.levels_of(&read.table(1)), refs.levels[2..]);
    assert_eq!((0..4).map(|i| read.level(i)).collect::<Vec<_>>(), refs.levels);
    let older = name_at(&out, second).unwrap();
    assert_eq!((older.name.name_id, older.refs.counts), (4, NameRefs::default()));

    // Not valid: a field of a table or an array that isn't there, a table without levels, an identity beyond them,
    // fields of a table past the end, more levels than the frame has, too many of anything
    let at = 16 + 32 + 16; // the header, the Name, the texts aligned to 8: NameRefs
    let error = |field: usize, value: &[u8]| {
        let mut wrong = out.clone();
        wrong[at + field..][..value.len()].copy_from_slice(value);
        name_at(&wrong, 0).map(drop).unwrap_err().0
    };
    let field = |i: usize, member: usize| size_of::<NameRefs>() + i * size_of::<NameRef>() + member;
    let tables = field(2, 0);
    let table = |i: usize, member: usize| tables + i * size_of::<NameTable>() + member;
    let table_field = table(2, 0);
    let table_of = offset_of!(NameRef, table);
    let dim = offset_of!(NameRef, dim);
    assert_eq!(
        error(field(0, table_of), &2u32.to_le_bytes()),
        "Name frame: SymbolIdOf field 0 has table 2 of 2, array -1 of 2"
    );
    assert_eq!(
        error(field(1, dim), &(-2i32).to_le_bytes()),
        "Name frame: SymbolIdOf field 1 has table 1 of 2, array -2 of 2"
    );
    assert_eq!(
        error(field(1, dim), &2i32.to_le_bytes()),
        "Name frame: SymbolIdOf field 1 has table 1 of 2, array 2 of 2"
    );
    assert!(name_at(&out, 0).is_ok(), "the copies changed, not the frame");
    let level_count = offset_of!(NameTable, level_count);
    assert_eq!(
        error(table(0, level_count), &0u16.to_le_bytes()),
        "Name frame: table 0 has levels 0 to 0 of 4, identity 1, fields 0 to 0 of 1: from 1 to 16 levels, the identity \
         one of them"
    );
    assert!(error(table(0, level_count), &17u16.to_le_bytes()).contains("levels 0 to 17 of 4"));
    assert!(error(table(1, level_count), &3u16.to_le_bytes()).contains("table 1 has levels 2 to 5 of 4"));
    assert!(error(table(0, offset_of!(NameTable, identity)), &2u16.to_le_bytes()).contains("identity 2,"));
    assert!(
        error(table(1, offset_of!(NameTable, ref_count)), &2u32.to_le_bytes()).contains("fields 0 to 2 of 1")
    );
    assert!(
        error(table(1, offset_of!(NameTable, first_ref)), &1u32.to_le_bytes()).contains("fields 1 to 2 of 1")
    );
    assert_eq!(
        error(table_field + dim, &8i32.to_le_bytes()),
        "Name frame: SymbolIdOf field 0 of table 1 has table 1 of 2, array 8 of 8"
    );
    assert!(error(table_field + table_of, &2u32.to_le_bytes()).contains("has table 2 of 2, array -1 of 8"));
    let levels = offset_of!(NameRefs, levels);
    assert_eq!(
        error(levels, &5u32.to_le_bytes()),
        format!("Name frame of {second} bytes, it needs {}", second + 16)
    );
    let too_many = "Name frame with 4097 SymbolIdOf fields, 2 tables of 1 fields and 4 levels: at most 4096 fields of \
                    each, tables, and 16 levels a table";
    assert_eq!(error(offset_of!(NameRefs, count), &4097u32.to_le_bytes()), too_many);
    assert!(error(offset_of!(NameRefs, tables), &4097u32.to_le_bytes()).contains(" 4097 tables"));
    assert!(error(offset_of!(NameRefs, table_refs), &4097u32.to_le_bytes()).contains("of 4097 fields"));
    assert!(error(levels, &33u32.to_le_bytes()).contains("and 33 levels"), "16 a table");
    assert!(error(levels, &32u32.to_le_bytes()).starts_with("Name frame of"), "16 a table: the size");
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
    assert_eq!(error(&frame(16, 8)), "a frame of unknown kind 8");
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
            Kind::Part => frame.part().map(drop),
        }
    };
    assert_eq!(body(24, 7).unwrap_err().0, "Part frame of 24 bytes: too small");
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

/// A frame larger than a datagram, in Parts of at most 200 bytes: each piece aligned, together the frame
#[test]
fn parts() {
    let mut whole = Vec::new();
    wire::append_message(&mut whole, 5, 0, 7, &[8; 1000], 0);
    assert_eq!(whole.len(), 1032);
    let mut out = Vec::new();
    let mut offset = 0;
    let mut parts = 0;
    while (offset as usize) < whole.len() {
        let before = out.len();
        offset += wire::append_part(&mut out, 9, &whole, offset, 200);
        assert!(out.len() - before <= 200);
        parts += 1;
    }
    assert_eq!(parts, 7, "168 bytes in each: (200 - {PART_OVERHEAD}) rounded down to 8");

    let mut together = Vec::new();
    let mut at = 0;
    while let Some(frame) = wire::read_frame(&out, &mut at).unwrap() {
        let part = frame.part().unwrap();
        assert_eq!(part.part, Part { id: 9, total: 1032, offset: together.len() as u32 });
        together.extend_from_slice(part.bytes);
    }
    assert_eq!(together, whole);

    // In at most 203 bytes too: the next piece starts at a multiple of 8
    assert_eq!(wire::append_part(&mut Vec::new(), 9, &whole, 0, 203), 168);

    // The last piece of a size that is not a multiple of 8 ends at the frame's end, not at the padding
    let mut last = Vec::new();
    assert_eq!(wire::append_part(&mut last, 9, &whole, 1024, 200), 8);
    assert_eq!(last.len(), PART_OVERHEAD + 8);
}

#[test]
fn wrong_parts() {
    // A Part frame of `total`, from `offset`, with `bytes` bytes of a piece
    let part = |total: u32, offset: u32, bytes: usize| {
        let mut frame = frame((PART_OVERHEAD + bytes) as u32, 7);
        frame[16..32].copy_from_slice(bytemuck::bytes_of(&Part { id: 1, total, offset }));
        let read = wire::read_frame(&frame, &mut 0).unwrap().unwrap();
        read.part().map(|part| part.bytes.len()).map_err(|e| e.0)
    };
    assert_eq!(part(1032, 1024, 16), Ok(8), "up to the end of the frame");
    let wrong = |total, offset| {
        format!(
            "Part frame of a frame of {total} bytes at {offset}: a frame from 16 bytes to 64 MiB, a multiple of 8, and \
             a piece inside it from a multiple of 8"
        )
    };
    assert_eq!(part(1028, 0, 8), Err(wrong(1028, 0)));
    assert_eq!(part(1032, 1032, 8), Err(wrong(1032, 1032)));
    assert_eq!(part(1032, 4, 8), Err(wrong(1032, 4)));
    assert_eq!(part(8, 0, 8), Err(wrong(8, 0)));
    assert_eq!(part((64 << 20) + 8, 0, 8), Err(wrong((64 << 20) + 8, 0)));
    assert_eq!(part(1032, 0, 0), Err("Part frame without bytes".into()));
}
