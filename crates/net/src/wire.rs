//! The frames that the network nodes send and read, the same as the C++ nodenative's (`Wire.hpp`): records as they are
//! in memory, little endian, with a header. A TCP connection is a stream of frames; a UDP datagram holds whole frames,
//! or a Part of a larger one.
//!
//! Every frame starts with a [`Header`] and is a multiple of 8 bytes, so the records in it stay aligned to 8 when frames
//! follow each other in an aligned buffer. The publisher numbers its Message frames 1, 2, 3...: the same sequence for
//! every connection and for UDP, so that a subscriber sees the messages it missed. The other frames have the sequence 0.
//!
//! | Frame | Content |
//! |---|---|
//! | Hello | the session (random, new at each start of the publisher), the publisher's name, and the levels of the type of its symbol table: first on a connection; UDP: with each announcement |
//! | Name | a message name and its type: the publisher's number for it, the type ID and version, the sizes; then, when the publisher has symbols, the tables that its `SymbolIdOf` fields name ([`NameRefs`]) |
//! | Symbol | a symbol of the publisher's table: its index there, its record, and the bytes of its struct that the table filled (0: all); sent again when more is filled. Its type names the table: the one of the messages' symbols, or one that `SymbolIdOf` fields name ([`ref_frames_type`]) |
//! | Message | the number of its name, the index of its symbol, the record with its arrays compacted |
//! | Heartbeat | the sequence of the last Message, sent when there is nothing else to send |
//! | Snapshot | the only frame a subscriber sends: a TcpSubscriber with `snapshot` asks for the latest values. Only a header. |
//! | Part | a piece of a frame larger than a datagram (`maxDatagram`), alone in its datagram: the pieces of a frame go one after the other, and the subscriber handles the frame once it has all of them. A piece lost loses the frame. |
//!
//! A Message with the flag [`CONFLATED`] is the latest message of its name and symbol, with the sequence it had: its
//! sequence is not checked for gaps. A Heartbeat with the flag ends such a run. The answer to a Snapshot is such a run,
//! in the stream of the connection.

use std::fmt;

use bytemuck::{Pod, Zeroable};
use nodenative_core::{MAX_ARRAYS, MAX_SYMBOL_LEVELS, RecordId, RecordInfo, SymbolLevel};

#[cfg(not(target_endian = "little"))]
compile_error!("the frames are little endian, as the records in memory");

/// "NNWW"
pub const MAGIC: u32 = 0x5757_4E4E;
pub const PROTOCOL: u16 = 1;
/// The largest frame a reader accepts
pub const MAX_FRAME_SIZE: u32 = 64 << 20;
/// [`Message::symbol`] and [`Symbol::index`] for a message without symbol
pub const NO_SYMBOL: u64 = u64::MAX;
/// [`Header::flags`]: the latest message of its name and symbol, or the end of a run of them
pub const CONFLATED: u16 = 1;
/// The most [`NameRef`]s of each kind, and [`NameTable`]s, that a reader accepts in a Name
pub const MAX_NAME_REFS: u32 = 4096;

/// The type of the Symbol frames of a table that only `SymbolIdOf` fields name: not its `RecordId`, so that older
/// subscribers, which read every Symbol frame as a symbol of the messages, find no type in common with their table, and
/// skip them
pub const fn ref_frames_type(type_id: RecordId) -> u64 {
    type_id.0 ^ 0x9e37_79b9_7f4a_7c15
}

/// The kind of a frame
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u16)]
pub enum Kind {
    Hello = 1,
    Name = 2,
    Symbol = 3,
    Message = 4,
    Heartbeat = 5,
    Snapshot = 6,
    Part = 7,
}

impl Kind {
    fn of(value: u16) -> Option<Self> {
        Some(match value {
            1 => Self::Hello,
            2 => Self::Name,
            3 => Self::Symbol,
            4 => Self::Message,
            5 => Self::Heartbeat,
            6 => Self::Snapshot,
            7 => Self::Part,
            _ => return None,
        })
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
pub struct Header {
    /// Of the frame, the header included: a multiple of 8
    pub size: u32,
    pub kind: u16,
    /// [`CONFLATED`], or 0
    pub flags: u16,
    /// Message: 1, 2, 3... of the publisher; 0 for the other kinds
    pub sequence: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
pub struct Hello {
    pub magic: u32,
    pub protocol: u16,
    /// Of the publisher's name, which follows
    pub name_length: u16,
    /// Random, new at each start of the publisher
    pub session: u64,
    /// UDP: the TCP port that sends the latest values after a gap, 0 for none
    pub recovery_port: u16,
    /// [`SymbolLevel`]s of the publisher's table, which follow the name, aligned to 8; 0 for none (older publishers)
    pub levels: u16,
    /// Which of the levels tells the symbols apart
    pub identity: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
pub struct Name {
    /// The publisher's number of the message name, which its Message frames use
    pub name_id: u32,
    pub version: u32,
    /// `RecordId` of the type
    pub type_id: u64,
    /// Of the publisher's struct
    pub fixed_size: u32,
    /// Its number of arrays
    pub dims: u32,
    pub dims_offset: u32,
    /// The name, then the type's name, follow
    pub name_length: u16,
    pub type_length: u16,
}

/// After the texts of a Name, aligned to 8, when the publisher has symbols and the message type or the symbols have
/// `SymbolIdOf` fields ([`RecordInfo::symbol_id_places`]): `NameRefs`, the [`NameRef`] of each field of the message,
/// the [`NameTable`]s, the [`NameRef`] of each field of their symbols, then the [`SymbolLevel`]s of all the tables.
/// Each [`NameRef`] names the publisher's table that its IDs are of. The tables: those that the message's fields name,
/// the one of the messages' symbols if its symbols have such fields, and those that the fields of their symbols name.
/// Older readers read no further than the texts.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Pod, Zeroable)]
pub struct NameRefs {
    /// [`NameRef`]s of the message
    pub count: u32,
    /// [`NameTable`]s
    pub tables: u32,
    /// [`NameRef`]s of the tables
    pub table_refs: u32,
    /// [`SymbolLevel`]s, of all the tables
    pub levels: u32,
}

/// A `SymbolIdOf` field, or a fixed array of them, and the table its IDs are of
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
pub struct NameRef {
    /// Of its first ID, in the struct or in an element of the array `dim`
    pub offset: u32,
    /// IDs one after the other
    pub count: u32,
    /// -1: in the struct; else the array
    pub dim: i32,
    /// Index of its [`NameTable`]
    pub table: u32,
}

/// A table of the publisher: the type of the Symbol frames of its symbols; its levels, from its type to the root
/// ([`RecordInfo::symbol_levels`]), and the one that tells its symbols apart ([`RecordInfo::identity_level`]), as the
/// Hello has them for the table of the messages' symbols; the `SymbolIdOf` fields of its symbols
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
pub struct NameTable {
    /// [`Symbol::type_id`] of its symbols: its `RecordId`, or [`ref_frames_type`] of it
    pub frames: u64,
    /// Index of its first [`SymbolLevel`]
    pub first_level: u32,
    pub level_count: u16,
    /// Index in its levels
    pub identity: u16,
    /// Index of its first [`NameRef`], in those of the tables
    pub first_ref: u32,
    pub ref_count: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
pub struct Symbol {
    /// In the publisher's table
    pub index: u64,
    /// `RecordId` of the table's type, or [`ref_frames_type`] of it ([`NameTable`])
    pub type_id: u64,
    pub version: u32,
    /// Of the publisher's struct
    pub fixed_size: u32,
    /// Of the record that follows, its arrays compacted
    pub size: u32,
    /// Bytes of the struct that the publisher's table filled (`SymbolStore::filled`): the rest is 0, and not set. 0:
    /// all of them, as older publishers send.
    pub filled: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
pub struct Message {
    pub name_id: u32,
    /// Of the record that follows, its arrays compacted
    pub size: u32,
    /// Index in the publisher's table, or [`NO_SYMBOL`]
    pub symbol: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
pub struct Heartbeat {
    pub last_sequence: u64,
}

/// The body of a Part frame, before the bytes of its piece
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
pub struct Part {
    /// The publisher's number of the frame in parts: 1, 2, 3...
    pub id: u64,
    /// Bytes of the whole frame
    pub total: u32,
    /// Of this piece in the frame, a multiple of 8; its bytes follow, up to the end of the Part
    pub offset: u32,
}

const _: () = assert!(
    size_of::<Header>() == 16
        && size_of::<Hello>() == 24
        && size_of::<Name>() == 32
        && size_of::<Symbol>() == 32
        && size_of::<Message>() == 16
        && size_of::<Heartbeat>() == 8
        && size_of::<Part>() == 16
        && size_of::<NameRefs>() == 16
        && size_of::<NameRef>() == 16
        && size_of::<NameTable>() == 24
);

/// What a Part frame takes besides the piece: its header and its [`Part`]
pub const PART_OVERHEAD: usize = HEADER + size_of::<Part>();

const HEADER: usize = size_of::<Header>();

/// Why bytes are not frames
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WireError(pub String);

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for WireError {}

// Writing: each appends one frame

/// Appends a header and a body of `parts`, padded with zeros to 8 bytes
fn append(out: &mut Vec<u8>, kind: Kind, sequence: u64, flags: u16, parts: &[&[u8]]) {
    let body: usize = parts.iter().map(|part| part.len()).sum();
    let size = HEADER + body.next_multiple_of(8);
    let size32 = u32::try_from(size).expect("the callers check the sizes of the frames");
    let header = Header { size: size32, kind: kind as u16, flags, sequence };
    out.reserve(size);
    out.extend_from_slice(bytemuck::bytes_of(&header));
    for part in parts {
        out.extend_from_slice(part);
    }
    out.resize(out.len() + body.next_multiple_of(8) - body, 0);
}

/// The length of a text in a frame. The nodes check the names when they start.
fn length(text: &str) -> u16 {
    u16::try_from(text.len()).expect("the nodes check that names are below 64 KiB")
}

/// `table`: the type of the publisher's symbol table, whose levels ([`RecordInfo::symbol_levels`]) follow the name, so
/// that a subscriber whose table is of another level reads its symbols
pub fn append_hello(
    out: &mut Vec<u8>,
    session: u64,
    publisher: &str,
    recovery_port: u16,
    table: Option<&RecordInfo>,
) {
    let levels = table.map(RecordInfo::symbol_levels).unwrap_or_default();
    let hello = Hello {
        magic: MAGIC,
        protocol: PROTOCOL,
        name_length: length(publisher),
        session,
        recovery_port,
        levels: u16::try_from(levels.len()).expect("a symbol type has far fewer levels"),
        identity: table.map_or(0, RecordInfo::identity_level),
    };
    // The levels after the name, aligned to 8
    let padding = if levels.is_empty() { 0 } else { publisher.len().next_multiple_of(8) - publisher.len() };
    let parts =
        [bytemuck::bytes_of(&hello), publisher.as_bytes(), &[0; 8][..padding], bytemuck::cast_slice(&levels)];
    append(out, Kind::Hello, 0, 0, &parts);
}

pub fn append_name(out: &mut Vec<u8>, name_id: u32, name: &str, info: &RecordInfo) {
    append_name_refs(out, name_id, name, info, &NameRefsOut::default());
}

/// The tables that the `SymbolIdOf` fields of a message name, after the texts of its Name ([`NameRefs`])
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NameRefsOut {
    /// Of the message
    pub refs: Vec<NameRef>,
    pub tables: Vec<NameTable>,
    pub table_refs: Vec<NameRef>,
    pub levels: Vec<SymbolLevel>,
}

/// A Name with the tables that `SymbolIdOf` fields name: none when `refs` has no table
pub fn append_name_refs(out: &mut Vec<u8>, name_id: u32, name: &str, info: &RecordInfo, refs: &NameRefsOut) {
    let header = Name {
        name_id,
        version: info.version,
        type_id: info.id.0,
        fixed_size: info.size,
        dims: info.arrays.len() as u32,
        dims_offset: info.dims_offset,
        name_length: length(name),
        type_length: length(info.name),
    };
    let texts = [bytemuck::bytes_of(&header), name.as_bytes(), info.name.as_bytes()];
    if refs.tables.is_empty() {
        return append(out, Kind::Name, 0, 0, &texts);
    }
    // After the texts, aligned to 8
    let length = name.len() + info.name.len();
    let counts = NameRefs {
        count: refs.refs.len() as u32,
        tables: refs.tables.len() as u32,
        table_refs: refs.table_refs.len() as u32,
        levels: refs.levels.len() as u32,
    };
    let parts = [
        texts[0],
        texts[1],
        texts[2],
        &[0; 8][..length.next_multiple_of(8) - length],
        bytemuck::bytes_of(&counts),
        bytemuck::cast_slice(&refs.refs),
        bytemuck::cast_slice(&refs.tables),
        bytemuck::cast_slice(&refs.table_refs),
        bytemuck::cast_slice(&refs.levels),
    ];
    append(out, Kind::Name, 0, 0, &parts);
}

/// `record` has the layout of `info`, with its arrays compacted; `filled` bytes of its struct are set
pub fn append_symbol(out: &mut Vec<u8>, index: u64, info: &RecordInfo, record: &[u8], filled: u32) {
    append_symbol_of(out, index, info.id.0, info, record, filled);
}

/// The same for a table that only `SymbolIdOf` fields name: its frames have the type [`ref_frames_type`]
pub fn append_ref_symbol(out: &mut Vec<u8>, index: u64, info: &RecordInfo, record: &[u8], filled: u32) {
    append_symbol_of(out, index, ref_frames_type(info.id), info, record, filled);
}

fn append_symbol_of(
    out: &mut Vec<u8>,
    index: u64,
    type_id: u64,
    info: &RecordInfo,
    record: &[u8],
    filled: u32,
) {
    let header = Symbol {
        index,
        type_id,
        version: info.version,
        fixed_size: info.size,
        size: record.len() as u32,
        filled,
    };
    append(out, Kind::Symbol, 0, 0, &[bytemuck::bytes_of(&header), record]);
}

/// `record` has the layout of the name's type, with its arrays compacted
pub fn append_message(
    out: &mut Vec<u8>,
    sequence: u64,
    name_id: u32,
    symbol: u64,
    record: &[u8],
    flags: u16,
) {
    let header = Message { name_id, size: record.len() as u32, symbol };
    append(out, Kind::Message, sequence, flags, &[bytemuck::bytes_of(&header), record]);
}

pub fn append_heartbeat(out: &mut Vec<u8>, last_sequence: u64, flags: u16) {
    append(out, Kind::Heartbeat, 0, flags, &[bytemuck::bytes_of(&Heartbeat { last_sequence })]);
}

/// A Snapshot frame: a subscriber asks for the latest values
pub fn append_snapshot(out: &mut Vec<u8>) {
    append(out, Kind::Snapshot, 0, 0, &[]);
}

/// A piece of the frame `whole`: its bytes from `offset`, as many as fit in a Part frame of at most `part_size` bytes,
/// so that the next piece starts at a multiple of 8. Returns how many went. `whole` is a frame, a multiple of 8 bytes;
/// `part_size` is at least [`PART_OVERHEAD`] + 8.
pub fn append_part(out: &mut Vec<u8>, id: u64, whole: &[u8], offset: u32, part_size: usize) -> u32 {
    let room = (part_size - PART_OVERHEAD) & !7;
    let start = offset as usize;
    let count = room.min(whole.len() - start);
    let part = Part { id, total: whole.len() as u32, offset };
    append(out, Kind::Part, 0, 0, &[bytemuck::bytes_of(&part), &whole[start..start + count]]);
    count as u32
}

// Reading

/// A frame in a buffer. Its body is aligned to 8 if the buffer and the frames before it are.
#[derive(Clone, Copy, Debug)]
pub struct Frame<'a> {
    pub header: Header,
    pub kind: Kind,
    pub body: &'a [u8],
}

/// The frame at `offset`, which then moves after it. `Ok(None)`: the data ends inside the frame (TCP: read more). An
/// error for a size that is not a multiple of 8, too small or above [`MAX_FRAME_SIZE`], or an unknown kind.
pub fn read_frame<'a>(data: &'a [u8], offset: &mut usize) -> Result<Option<Frame<'a>>, WireError> {
    let rest = &data[*offset..];
    if rest.len() < HEADER {
        return Ok(None);
    }
    let header: Header = bytemuck::pod_read_unaligned(&rest[..HEADER]);
    if (header.size as usize) < HEADER || !header.size.is_multiple_of(8) || header.size > MAX_FRAME_SIZE {
        return Err(WireError(format!(
            "a frame of {} bytes: from 16 to 64 MiB, a multiple of 8",
            header.size
        )));
    }
    let kind =
        Kind::of(header.kind).ok_or_else(|| WireError(format!("a frame of unknown kind {}", header.kind)))?;
    if rest.len() < header.size as usize {
        return Ok(None);
    }
    *offset += header.size as usize;
    Ok(Some(Frame { header, kind, body: &rest[HEADER..header.size as usize] }))
}

/// The size of the first frame of frames this process wrote, which are whole
pub(crate) fn frame_size(frames: &[u8]) -> usize {
    let header: Header = bytemuck::pod_read_unaligned(&frames[..HEADER]);
    header.size as usize
}

/// A Hello frame
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HelloView<'a> {
    pub session: u64,
    pub recovery_port: u16,
    pub publisher: &'a str,
    /// Which of the [`levels`](Self::levels) tells the symbols apart
    pub identity: u32,
    /// The bytes of the levels
    levels: &'a [u8],
}

impl<'a> HelloView<'a> {
    /// The levels of the type of the publisher's symbol table, from the type to the root
    /// ([`RecordInfo::symbol_levels`]); none from a publisher without table, or an older one
    pub fn levels(&self) -> impl ExactSizeIterator<Item = SymbolLevel> + 'a {
        let (levels, _) = self.levels.as_chunks::<{ size_of::<SymbolLevel>() }>();
        levels.iter().map(|level| bytemuck::pod_read_unaligned(level))
    }
}

/// A Name frame
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NameView<'a> {
    pub name: Name,
    /// The message name
    pub text: &'a str,
    /// The name of its type
    pub type_name: &'a str,
    /// After the texts: none from older publishers, and from those without symbols
    pub refs: NameRefsView<'a>,
}

/// The tables that the `SymbolIdOf` fields of a message name, in its Name frame ([`NameRefs`]). [`Frame::name`]
/// checked that each [`NameRef`] has a table, and each table its levels and fields.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NameRefsView<'a> {
    /// How many of each
    pub counts: NameRefs,
    /// From the first [`NameRef`] to the last level
    bytes: &'a [u8],
}

impl NameRefsView<'_> {
    /// The field `i` of the message, below `counts.count`
    pub fn field(&self, i: u32) -> NameRef {
        self.at(i as usize * size_of::<NameRef>())
    }

    /// The table `i`, below `counts.tables`
    pub fn table(&self, i: u32) -> NameTable {
        self.at(self.tables_at() + i as usize * size_of::<NameTable>())
    }

    /// The field `i` of the symbols of the tables, below `counts.table_refs`
    pub fn table_field(&self, i: u32) -> NameRef {
        self.at(self.table_refs_at() + i as usize * size_of::<NameRef>())
    }

    /// The level `i`, below `counts.levels`
    pub fn level(&self, i: u32) -> SymbolLevel {
        let levels = self.table_refs_at() + self.counts.table_refs as usize * size_of::<NameRef>();
        self.at(levels + i as usize * size_of::<SymbolLevel>())
    }

    /// The levels of a table, from its type to the root
    pub fn levels_of(&self, table: &NameTable) -> Vec<SymbolLevel> {
        (0..u32::from(table.level_count)).map(|i| self.level(table.first_level + i)).collect()
    }

    fn tables_at(&self) -> usize {
        self.counts.count as usize * size_of::<NameRef>()
    }

    fn table_refs_at(&self) -> usize {
        self.tables_at() + self.counts.tables as usize * size_of::<NameTable>()
    }

    fn at<T: Pod>(&self, offset: usize) -> T {
        bytemuck::pod_read_unaligned(&self.bytes[offset..offset + size_of::<T>()])
    }
}

/// A Symbol frame
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SymbolView<'a> {
    pub symbol: Symbol,
    pub record: &'a [u8],
}

impl SymbolView<'_> {
    /// Bytes of the publisher's struct that are set: all of them for 0, at most the struct
    pub fn filled(&self) -> u32 {
        match self.symbol.filled {
            0 => self.symbol.fixed_size,
            filled => filled.min(self.symbol.fixed_size),
        }
    }
}

/// A Message frame
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MessageView<'a> {
    pub message: Message,
    pub record: &'a [u8],
}

impl<'a> Frame<'a> {
    /// The fixed part of the body, and what follows it
    fn split<T: Pod>(&self, what: &str) -> Result<(T, &'a [u8]), WireError> {
        if self.body.len() < size_of::<T>() {
            return Err(WireError(format!("{what} frame of {} bytes: too small", self.header.size)));
        }
        let (fixed, rest) = self.body.split_at(size_of::<T>());
        Ok((bytemuck::pod_read_unaligned(fixed), rest))
    }

    /// The first `size` bytes after the fixed part
    fn take(&self, rest: &'a [u8], size: usize, fixed: usize, what: &str) -> Result<&'a [u8], WireError> {
        rest.get(..size).ok_or_else(|| {
            WireError(format!(
                "{what} frame of {} bytes, it needs {}",
                self.header.size,
                HEADER + fixed + size
            ))
        })
    }

    fn text(bytes: &'a [u8], what: &str) -> Result<&'a str, WireError> {
        std::str::from_utf8(bytes).map_err(|_| WireError(format!("a {what} that is not UTF-8")))
    }

    pub fn hello(&self) -> Result<HelloView<'a>, WireError> {
        let (hello, rest) = self.split::<Hello>("Hello")?;
        let name = self.take(rest, hello.name_length.into(), size_of::<Hello>(), "Hello")?;
        if hello.magic != MAGIC || hello.protocol != PROTOCOL {
            return Err(WireError(format!(
                "not a nodenative publisher, or another protocol: magic {}, protocol {}",
                hello.magic, hello.protocol
            )));
        }
        let publisher = Self::text(name, "publisher name")?;
        let (count, identity) = (usize::from(hello.levels), hello.identity);
        let mut levels: &[u8] = &[];
        if count != 0 {
            if count > MAX_SYMBOL_LEVELS || identity as usize >= count {
                return Err(WireError(format!(
                    "Hello frame with {count} symbol levels, identity {identity}: at most {MAX_SYMBOL_LEVELS}, and \
                     the identity one of them"
                )));
            }
            let at = name.len().next_multiple_of(8);
            let size = at + count * size_of::<SymbolLevel>();
            levels = &self.take(rest, size, size_of::<Hello>(), "Hello")?[at..];
        }
        Ok(HelloView {
            session: hello.session,
            recovery_port: hello.recovery_port,
            publisher,
            identity,
            levels,
        })
    }

    pub fn name(&self) -> Result<NameView<'a>, WireError> {
        let (name, rest) = self.split::<Name>("Name")?;
        let texts = usize::from(name.name_length) + usize::from(name.type_length);
        let texts = self.take(rest, texts, size_of::<Name>(), "Name")?;
        if name.dims as usize > MAX_ARRAYS {
            return Err(WireError(format!("Name frame with {} arrays, at most {MAX_ARRAYS}", name.dims)));
        }
        let (text, type_name) = texts.split_at(name.name_length.into());
        Ok(NameView {
            name,
            text: Self::text(text, "message name")?,
            type_name: Self::text(type_name, "type name")?,
            refs: self.name_refs(&name, rest, texts.len())?,
        })
    }

    /// The tables of the `SymbolIdOf` fields after the texts, if the frame goes on after them (older publishers: only
    /// the padding)
    fn name_refs(&self, name: &Name, rest: &'a [u8], texts: usize) -> Result<NameRefsView<'a>, WireError> {
        let at = texts.next_multiple_of(8);
        let Some(counts) = rest.get(at..at + size_of::<NameRefs>()) else {
            return Ok(NameRefsView::default());
        };
        let counts: NameRefs = bytemuck::pod_read_unaligned(counts);
        let NameRefs { count, tables, table_refs, levels } = counts;
        if count > MAX_NAME_REFS
            || tables > MAX_NAME_REFS
            || table_refs > MAX_NAME_REFS
            || levels > tables * MAX_SYMBOL_LEVELS as u32
        {
            return Err(WireError(format!(
                "Name frame with {count} SymbolIdOf fields, {tables} tables of {table_refs} fields and {levels} \
                 levels: at most {MAX_NAME_REFS} fields of each, tables, and {MAX_SYMBOL_LEVELS} levels a table"
            )));
        }
        let start = at + size_of::<NameRefs>();
        let size = (count + table_refs) as usize * size_of::<NameRef>()
            + tables as usize * size_of::<NameTable>()
            + levels as usize * size_of::<SymbolLevel>();
        let bytes = &self.take(rest, start + size, size_of::<Name>(), "Name")?[start..];
        let view = NameRefsView { counts, bytes };
        // Below 2^31: at most MAX_ARRAYS
        let bad =
            |field: NameRef, dims: u32| field.table >= tables || field.dim < -1 || field.dim >= dims as i32;
        for i in 0..count {
            let field = view.field(i);
            if bad(field, name.dims) {
                return Err(WireError(format!(
                    "Name frame: SymbolIdOf field {i} has table {} of {tables}, array {} of {}",
                    field.table, field.dim, name.dims
                )));
            }
        }
        for i in 0..tables {
            let table = view.table(i);
            let (first_level, last_level) =
                (table.first_level, u64::from(table.first_level) + u64::from(table.level_count));
            let (first_ref, last_ref) =
                (table.first_ref, u64::from(table.first_ref) + u64::from(table.ref_count));
            if table.level_count == 0
                || usize::from(table.level_count) > MAX_SYMBOL_LEVELS
                || table.identity >= table.level_count
                || last_level > u64::from(levels)
                || last_ref > u64::from(table_refs)
            {
                return Err(WireError(format!(
                    "Name frame: table {i} has levels {first_level} to {last_level} of {levels}, identity {}, fields \
                     {first_ref} to {last_ref} of {table_refs}: from 1 to {MAX_SYMBOL_LEVELS} levels, the identity \
                     one of them",
                    table.identity
                )));
            }
            for r in 0..table.ref_count {
                // A symbol has the arrays of its type: any of MAX_ARRAYS
                let field = view.table_field(first_ref + r);
                if bad(field, MAX_ARRAYS as u32) {
                    return Err(WireError(format!(
                        "Name frame: SymbolIdOf field {r} of table {i} has table {} of {tables}, array {} of \
                         {MAX_ARRAYS}",
                        field.table, field.dim
                    )));
                }
            }
        }
        Ok(view)
    }

    pub fn symbol(&self) -> Result<SymbolView<'a>, WireError> {
        let (symbol, rest) = self.split::<Symbol>("Symbol")?;
        let record = self.take(rest, symbol.size as usize, size_of::<Symbol>(), "Symbol")?;
        Ok(SymbolView { symbol, record })
    }

    pub fn message(&self) -> Result<MessageView<'a>, WireError> {
        let (message, rest) = self.split::<Message>("Message")?;
        let record = self.take(rest, message.size as usize, size_of::<Message>(), "Message")?;
        Ok(MessageView { message, record })
    }

    pub fn heartbeat(&self) -> Result<Heartbeat, WireError> {
        Ok(self.split::<Heartbeat>("Heartbeat")?.0)
    }

    /// A piece of a frame: inside a frame from 16 bytes to [`MAX_FRAME_SIZE`], a multiple of 8, from a multiple of 8,
    /// with at least a byte
    pub fn part(&self) -> Result<PartView<'a>, WireError> {
        let (part, rest) = self.split::<Part>("Part")?;
        let Part { total, offset, .. } = part;
        if total < HEADER as u32
            || !total.is_multiple_of(8)
            || total > MAX_FRAME_SIZE
            || !offset.is_multiple_of(8)
            || offset >= total
        {
            return Err(WireError(format!(
                "Part frame of a frame of {total} bytes at {offset}: a frame from 16 bytes to 64 MiB, a multiple of \
                 8, and a piece inside it from a multiple of 8"
            )));
        }
        // The padding of the last piece is not in the frame: its bytes end at total
        let count = rest.len().min((total - offset) as usize);
        if count == 0 {
            return Err(WireError("Part frame without bytes".into()));
        }
        Ok(PartView { part, bytes: &rest[..count] })
    }
}

/// A Part frame
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PartView<'a> {
    /// Which frame, its size, and where the piece starts in it
    pub part: Part,
    /// The piece: the bytes of the frame from `part.offset`
    pub bytes: &'a [u8],
}
