//! The IPC of kdb+: what q sends and receives on a connection. The messages, the objects they carry and how q
//! compresses them; what the kdb nodes read and write, without a server.
//!
//! Little endian only: q writes in the byte order of its machine, and every machine it runs on is little endian. A
//! message is at most 2 GiB (capabilities up to 3 of the handshake).
//!
//! ```
//! use nodenative_kdb::ipc::{read_message, Attribute, MessageType, Type, Writer};
//!
//! // .u.upd[`trade; (`AAPL`MSFT; 101.5 99.25)]
//! let mut out = Vec::new();
//! let mut writer = Writer::new(&mut out);
//! writer.begin(MessageType::Async);
//! writer.list(3)?;
//! writer.chars(".u.upd")?;
//! writer.symbol("trade");
//! writer.list(2)?;
//! writer.symbols(2, Attribute::None)?;
//! writer.symbol_item("AAPL");
//! writer.symbol_item("MSFT");
//! let prices = writer.vector(Type::Float, 2, Attribute::None)?;
//! prices[..8].copy_from_slice(&101.5f64.to_le_bytes());
//! prices[8..].copy_from_slice(&99.25f64.to_le_bytes());
//! writer.end()?;
//! drop(writer);
//!
//! let update = read_message(&out)?;
//! let mut objects = update.objects();
//! assert_eq!(objects.next().unwrap().text(), b".u.upd");
//! assert_eq!(objects.next().unwrap().text(), b"trade");
//! let columns = objects.next().unwrap();
//! let syms: Vec<&[u8]> = columns.objects().next().unwrap().symbols().collect();
//! assert_eq!(syms, [b"AAPL", b"MSFT"]);
//! let prices: Vec<f64> = columns.objects().nth(1).unwrap().items().collect();
//! assert_eq!(prices, [101.5, 99.25]);
//! # Ok::<(), nodenative_kdb::ipc::IpcError>(())
//! ```

use std::fmt;
use std::mem::size_of;

use bytemuck::{AnyBitPattern, NoUninit};

#[cfg(not(target_endian = "little"))]
compile_error!("the IPC of q is read and written in little endian");

/// The types of q's objects. An atom has the type of its vector, negated in the message: -7 is a long.
#[repr(i8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Type {
    /// A general list: objects of any type
    List = 0,
    /// One byte, 0 or 1
    Boolean = 1,
    /// 16 bytes
    Guid = 2,
    /// One byte
    Byte = 4,
    /// An `i16`
    Short = 5,
    /// An `i32`
    Int = 6,
    /// An `i64`
    Long = 7,
    /// An `f32`
    Real = 8,
    /// An `f64`
    Float = 9,
    /// One byte of text
    Char = 10,
    /// Text that ends with a `'\0'`
    Symbol = 11,
    /// Nanoseconds since 2000-01-01, an `i64`
    Timestamp = 12,
    /// Months since 2000-01, an `i32`
    Month = 13,
    /// Days since 2000-01-01, an `i32`
    Date = 14,
    /// Days since 2000-01-01, an `f64`
    Datetime = 15,
    /// Nanoseconds, an `i64`
    Timespan = 16,
    /// Minutes, an `i32`
    Minute = 17,
    /// Seconds, an `i32`
    Second = 18,
    /// Milliseconds, an `i32`
    Time = 19,
    /// A dict of column names to columns of one size
    Table = 98,
    /// Keys and values
    Dict = 99,
    /// A function: its context and its text
    Lambda = 100,
    /// A primitive of q: its code. Unary 0 is the generic null, `::`
    Unary = 101,
    /// A primitive of q of 2 arguments: its code
    Binary = 102,
    /// A primitive of q of 3 arguments: its code
    Ternary = 103,
    /// A function and some of its arguments
    Projection = 104,
    /// Functions
    Composition = 105,
    /// An iterator and its function: `'`
    Each = 106,
    /// `/`
    Over = 107,
    /// `\`
    Scan = 108,
    /// `':`
    EachPrior = 109,
    /// `/:`
    EachRight = 110,
    /// `\:`
    EachLeft = 111,
    /// A dict with the attribute sorted
    SortedDict = 127,
    /// Text that ends with a `'\0'`
    Error = -128,
}

/// The types by their code, as a byte: List for the codes of no type
const TYPES: [Type; 256] = {
    let mut types = [Type::List; 256];
    let mut code = 1;
    while code < 20 {
        if let Some(ty) = Type::vector(code) {
            types[code as usize] = ty;
        }
        code += 1;
    }
    let others = [
        Type::Table,
        Type::Dict,
        Type::Lambda,
        Type::Unary,
        Type::Binary,
        Type::Ternary,
        Type::Projection,
        Type::Composition,
        Type::Each,
        Type::Over,
        Type::Scan,
        Type::EachPrior,
        Type::EachRight,
        Type::EachLeft,
        Type::SortedDict,
        Type::Error,
    ];
    let mut i = 0;
    while i < others.len() {
        types[others[i] as u8 as usize] = others[i];
        i += 1;
    }
    types
};

/// The attributes by their code: None for the codes of none, which the reader refuses
const ATTRIBUTES: [Attribute; 8] = {
    use Attribute::*;
    [None, Sorted, Unique, Parted, Grouped, None, None, None]
};

/// The width of an item of each vector type, by its code
const WIDTHS: [u8; 20] = [0, 1, 16, 0, 1, 2, 4, 8, 4, 8, 1, 0, 8, 4, 4, 8, 8, 4, 4, 4];

impl Type {
    /// The width of an item of a vector of this type, or of an atom: 0 for the others, symbols too
    pub const fn width(self) -> usize {
        let code = self as i8;
        if code >= 0 && code < 20 { WIDTHS[code as usize] as usize } else { 0 }
    }

    /// The type of a vector of q, by its code: 1 to 19, but 3
    const fn vector(code: i8) -> Option<Type> {
        Some(match code {
            1 => Type::Boolean,
            2 => Type::Guid,
            4 => Type::Byte,
            5 => Type::Short,
            6 => Type::Int,
            7 => Type::Long,
            8 => Type::Real,
            9 => Type::Float,
            10 => Type::Char,
            11 => Type::Symbol,
            12 => Type::Timestamp,
            13 => Type::Month,
            14 => Type::Date,
            15 => Type::Datetime,
            16 => Type::Timespan,
            17 => Type::Minute,
            18 => Type::Second,
            19 => Type::Time,
            _ => return None,
        })
    }
}

/// The attribute of a vector, a list or a table
#[repr(u8)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Attribute {
    /// No attribute
    #[default]
    None = 0,
    /// `s#`
    Sorted = 1,
    /// `u#`
    Unique = 2,
    /// `p#`
    Parted = 3,
    /// `g#`
    Grouped = 4,
}

/// What a message is for
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MessageType {
    /// No answer expected
    Async = 0,
    /// The sender waits for the answer
    Sync = 1,
    /// The answer to a sync message
    Response = 2,
}

/// The size of the header of a message
pub const HEADER_SIZE: usize = 8;

/// Nested objects deeper than this are refused
pub const MAX_DEPTH: u32 = 256;

/// The largest message, 2 GiB less one byte
const MAX_MESSAGE: usize = i32::MAX as usize;

/// A message that isn't one of q, or one that can't be written: what is wrong with it
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("q IPC: {0}")]
pub struct IpcError(String);

#[cold]
#[inline(never)]
fn fail(what: impl fmt::Display) -> IpcError {
    IpcError(what.to_string())
}

// The errors of the reader take numbers, so that its checks are a compare and a jump, and inlined

#[cold]
#[inline(never)]
fn fail_end(code: i8) -> IpcError {
    fail(format_args!("the message ends in an object of type {code}"))
}

#[cold]
#[inline(never)]
fn fail_text_end(code: i8) -> IpcError {
    fail(format_args!("the message ends in the text of an object of type {code}"))
}

#[cold]
#[inline(never)]
fn fail_count(count: i32, code: i8) -> IpcError {
    fail(format_args!("a count of {count} in an object of type {code}"))
}

#[cold]
#[inline(never)]
fn fail_attribute(attribute: u8, code: i8) -> IpcError {
    fail(format_args!("an attribute of {attribute} in an object of type {code}"))
}

/// An object of a type that the reader doesn't know
#[cold]
#[inline(never)]
fn fail_type(code: i8) -> IpcError {
    if (20..=76).contains(&code.unsigned_abs()) {
        fail(format_args!("an enumeration (type {code}): value in q gives its symbols"))
    } else {
        fail(format_args!("an object of type {code}"))
    }
}

/// The first 8 bytes of a message
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    /// What it is for
    pub ty: MessageType,
    /// Compressed: [`uncompress()`] it before [`read_message()`]
    pub compressed: bool,
    /// Of the whole message, its header included
    pub size: u32,
}

/// The header of a message, from its first 8 bytes. An error for one that q doesn't send.
#[inline]
pub fn read_header(bytes: &[u8]) -> Result<Header, IpcError> {
    let Some(header) = bytes.first_chunk::<HEADER_SIZE>() else {
        return Err(fail(format_args!("a header of {} bytes", bytes.len())));
    };
    match header[0] {
        1 => {}
        0 => return Err(fail("a message in big endian")),
        order => return Err(fail(format_args!("a message of byte order {order}"))),
    }
    let ty = match header[1] {
        0 => MessageType::Async,
        1 => MessageType::Sync,
        2 => MessageType::Response,
        ty => return Err(fail(format_args!("a message of type {ty}"))),
    };
    let compressed = match header[2] {
        0 => false,
        1 => true,
        compression => return Err(fail(format_args!("a message of compression {compression}"))),
    };
    let size = u32::from_le_bytes([header[4], header[5], header[6], header[7]]);
    if size as usize > MAX_MESSAGE {
        return Err(fail(format_args!("a message of {size} bytes, more than 2 GiB")));
    }
    if (size as usize) < HEADER_SIZE + if compressed { 4 } else { 2 } {
        let what = if compressed { "its size" } else { "an object" };
        return Err(fail(format_args!("a message of {size} bytes, too short for {what}")));
    }
    Ok(Header { ty, compressed, size })
}

/// An object of a message: a view into its bytes. [`read_message()`] checks all of them first, so that an object
/// and the ones in it are within the message.
///
/// The accessors of values panic on objects that have none: test the type first.
#[derive(Clone, Copy, Debug)]
pub struct Object<'a> {
    /// Its bytes in the message, from its type to its end
    bytes: &'a [u8],
    /// Where its items or its objects start in `bytes` (low half), its count (high half). Words that one store
    /// writes: fields of 1 and 4 bytes, which the reader writes and a copy of the object reads as words, stall the
    /// loads of the copy, about 12 cycles each (the store isn't forwarded to a load of another size)
    place: u64,
    /// The objects in it, the first at its head (low half); then its type, attribute, atom (0 or 1) and the width
    /// of an item of [`Object::data()`], a byte each: the width of the type, 1 for a primitive, 0 for the others
    kind: u64,
}

impl<'a> Object<'a> {
    /// The type; an atom's is the one of its vector, and [`Object::is_atom()`] is true
    #[inline]
    pub fn ty(&self) -> Type {
        TYPES[usize::from((self.kind >> 32) as u8)]
    }

    /// An atom: one value of a vector type
    #[inline]
    pub fn is_atom(&self) -> bool {
        (self.kind >> 48) as u8 != 0
    }

    /// The attribute of a vector, a list or a table
    #[inline]
    pub fn attribute(&self) -> Attribute {
        ATTRIBUTES[usize::from((self.kind >> 40) as u8 & 7)]
    }

    /// The count of q: the items of a vector or a general list, the rows of a table, the keys of a dict, the parts
    /// of a projection or a composition; 1 for the others
    #[inline]
    pub fn count(&self) -> u32 {
        (self.place >> 32) as u32
    }

    /// All its bytes in the message
    #[inline]
    pub fn bytes(&self) -> &'a [u8] {
        self.bytes
    }

    /// The items of a vector of a fixed width, `count() * ty().width()` bytes; the value of an atom; the code of a
    /// primitive (Unary, Binary, Ternary). Empty for the others.
    #[inline]
    pub fn data(&self) -> &'a [u8] {
        if self.width() > 0 { self.rest() } else { &[] }
    }

    /// Item `i` of a vector of a fixed width, or with `i` = 0 the value of an atom (of a primitive: its code, a
    /// `u8`)
    ///
    /// # Panics
    ///
    /// When `T` doesn't have the width of an item, or `i` is not below [`Object::count()`].
    #[inline]
    pub fn at<T: AnyBitPattern>(&self, i: usize) -> T {
        let width = self.item_width::<T>();
        bytemuck::pod_read_unaligned(&self.data()[i * width..][..width])
    }

    /// The items of a vector of a fixed width, in order: the value of an atom
    ///
    /// # Panics
    ///
    /// When `T` doesn't have the width of an item.
    #[inline]
    pub fn items<T: AnyBitPattern>(&self) -> impl ExactSizeIterator<Item = T> + Clone + use<'a, T> {
        let width = self.item_width::<T>();
        self.data().chunks_exact(width).map(bytemuck::pod_read_unaligned)
    }

    /// The text of a symbol atom, an error, a char vector or a char atom; of a lambda, its source. Empty for the
    /// others.
    #[inline]
    pub fn text(&self) -> &'a [u8] {
        match self.ty() {
            Type::Symbol if self.is_atom() => self.rest().split_last().map_or(&[], |(_, text)| text),
            Type::Error => self.rest().split_last().map_or(&[], |(_, text)| text),
            Type::Char => self.rest(),
            Type::Lambda => self.objects().next().map_or(&[], |source| source.text()),
            _ => &[],
        }
    }

    /// The items of a symbol vector, in order; none for the others
    #[inline]
    pub fn symbols(&self) -> Symbols<'a> {
        let left = if self.ty() == Type::Symbol && !self.is_atom() { self.count() } else { 0 };
        Symbols { rest: self.rest(), left }
    }

    /// The objects in this one, in order: the items of a general list, a projection or a composition; the keys and
    /// the values of a dict; the dict of a table (flip); the text of a lambda (a char vector); the function of an
    /// iterator (Each...). None for atoms and vectors.
    #[inline]
    pub fn objects(&self) -> Objects<'a> {
        Objects { rest: self.rest(), left: self.kind as u32 }
    }

    /// Of a dict (Dict or SortedDict): its keys. Of a table: its column names, a symbol vector.
    ///
    /// # Panics
    ///
    /// For an object of another type.
    #[inline]
    pub fn keys(&self) -> Object<'a> {
        view(self.bytes, self.keys_at(), false)
    }

    /// Of a dict (Dict or SortedDict): its values. Of a table: its columns, a general list of vectors and lists of
    /// `count()` items each.
    ///
    /// # Panics
    ///
    /// For an object of another type.
    #[inline]
    pub fn values(&self) -> Object<'a> {
        let at = self.keys_at();
        // the last object of a dict, and the dict is the last of a table: it ends with them
        view(self.bytes, at + view(self.bytes, at, false).bytes.len(), true)
    }

    /// Where its items or its objects start in its bytes
    #[inline]
    fn head(&self) -> usize {
        self.place as u32 as usize
    }

    #[inline]
    fn width(&self) -> u8 {
        (self.kind >> 56) as u8
    }

    /// Its items or its objects, to its end
    #[inline]
    fn rest(&self) -> &'a [u8] {
        &self.bytes[self.head()..]
    }

    #[inline]
    fn item_width<T>(&self) -> usize {
        let width = usize::from(self.width());
        assert!(
            size_of::<T>() == width,
            "q IPC: an item of {} bytes of an object of type {} whose items have {width}",
            size_of::<T>(),
            self.ty() as i8
        );
        width
    }

    /// Where the keys are: after the type of its dict for a table
    #[inline]
    fn keys_at(&self) -> usize {
        match self.ty() {
            Type::Dict | Type::SortedDict => self.head(),
            Type::Table => self.head() + 1,
            _ => panic!("q IPC: keys of an object of type {}, not of a dict or a table", self.ty() as i8),
        }
    }
}

/// The object at `at` of `bytes`, which [`read_message()`] checked
fn view(bytes: &[u8], at: usize, last: bool) -> Object<'_> {
    match Reader(bytes).read(at, 0, last) {
        Ok(object) => object,
        Err(error) => unreachable!("an object that read_message() checked: {error}"),
    }
}

/// The items of a symbol vector, from [`Object::symbols()`]: the bytes of each, without its `'\0'`
#[derive(Clone, Debug)]
pub struct Symbols<'a> {
    rest: &'a [u8],
    left: u32,
}

impl<'a> Iterator for Symbols<'a> {
    type Item = &'a [u8];

    #[inline]
    fn next(&mut self) -> Option<&'a [u8]> {
        if self.left == 0 {
            return None;
        }
        self.left -= 1;
        // symbols are short: a loop costs less than a call
        let size = self.rest.iter().position(|&byte| byte == 0).unwrap_or(self.rest.len());
        let (symbol, rest) = self.rest.split_at(size);
        self.rest = rest.get(1..).unwrap_or_default();
        Some(symbol)
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.left as usize, Some(self.left as usize))
    }
}

impl ExactSizeIterator for Symbols<'_> {}

/// The objects in an object, from [`Object::objects()`]. `nth(i)` reads the ones before.
#[derive(Clone, Debug)]
pub struct Objects<'a> {
    rest: &'a [u8],
    left: u32,
}

impl<'a> Iterator for Objects<'a> {
    type Item = Object<'a>;

    #[inline]
    fn next(&mut self) -> Option<Object<'a>> {
        if self.left == 0 {
            return None;
        }
        self.left -= 1;
        // the last one ends with the object that holds it: lists and vectors are not walked to find their end
        let object = view(self.rest, 0, self.left == 0);
        self.rest = &self.rest[object.bytes.len()..];
        Some(object)
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.left as usize, Some(self.left as usize))
    }
}

impl ExactSizeIterator for Objects<'_> {}

/// The object of a message that isn't compressed, its header included. An error for a message that isn't one of
/// q: a count, a type or a size that doesn't fit, objects nested deeper than [`MAX_DEPTH`], a table that isn't a
/// dict of symbols to columns of one size.
pub fn read_message(message: &[u8]) -> Result<Object<'_>, IpcError> {
    let header = read_header(message)?;
    if header.compressed {
        return Err(fail("a compressed message: uncompress() it first"));
    }
    if header.size as usize != message.len() {
        return Err(fail(format_args!(
            "a message of {} bytes whose header says {}",
            message.len(),
            header.size
        )));
    }
    let object = Reader(message).read(HEADER_SIZE, 0, false)?;
    let after = message.len() - HEADER_SIZE - object.bytes.len();
    if after > 0 {
        return Err(fail(format_args!("{after} bytes after the object of a message")));
    }
    Ok(object)
}

/// Reads objects, and checks that they are within its bytes
struct Reader<'a>(&'a [u8]);

/// What the reader found of an object, all but its place: [`Reader::object()`] packs it into an [`Object`]
struct Shape {
    ty: Type,
    attribute: Attribute,
    atom: bool,
    width: u8,
    count: u32,
    objects: u32,
}

impl Shape {
    const fn of(ty: Type) -> Shape {
        Shape { ty, attribute: Attribute::None, atom: false, width: 0, count: 1, objects: 0 }
    }
}

impl<'a> Reader<'a> {
    /// The object at `at`. `last`: it ends where the bytes end, the object that holds it does; then lists and
    /// vectors are not walked to find their end, they were checked when the message was read.
    fn read(&self, at: usize, depth: u32, last: bool) -> Result<Object<'a>, IpcError> {
        if depth > MAX_DEPTH {
            return Err(fail(format_args!("objects nested deeper than {MAX_DEPTH}")));
        }
        self.need(at, 1, 0)?;
        let code = self.0[at] as i8;
        let head = at + 1;
        // one match of every code: a jump table, where tests one after the other cost a few cycles to each object
        match code {
            1..=19 => {
                let Some(ty) = Type::vector(code) else {
                    return Err(fail_type(code));
                };
                let attribute = self.attribute(head, code)?;
                let count = self.count(head + 1, code)?;
                let items = head + 5;
                let end = if last {
                    self.0.len()
                } else if ty == Type::Symbol {
                    self.after_texts(items, count, code)?
                } else {
                    let size = count as usize * ty.width();
                    self.need(items, size, code)?;
                    items + size
                };
                let width = ty.width() as u8;
                Ok(self.object(at, items, end, Shape { attribute, count, width, ..Shape::of(ty) }))
            }
            -19..=-1 => {
                let Some(ty) = Type::vector(-code) else {
                    return Err(fail_type(code));
                };
                if ty == Type::Symbol {
                    let end = self.after_text(head, code)?;
                    return Ok(self.object(at, head, end, Shape { atom: true, ..Shape::of(ty) }));
                }
                let width = ty.width();
                self.need(head, width, code)?;
                Ok(self.object(
                    at,
                    head,
                    head + width,
                    Shape { atom: true, width: width as u8, ..Shape::of(ty) },
                ))
            }
            -128 => Ok(self.object(at, head, self.after_text(head, code)?, Shape::of(Type::Error))),
            98 => self.table(at, depth, last),
            99 | 127 => {
                let ty = if code == 99 { Type::Dict } else { Type::SortedDict };
                let keys = self.read(head, depth + 1, false)?;
                let values = head + keys.bytes.len();
                let end = if last {
                    self.0.len()
                } else {
                    values + self.read(values, depth + 1, false)?.bytes.len()
                };
                Ok(self.object(at, head, end, Shape { count: keys.count(), objects: 2, ..Shape::of(ty) }))
            }
            100 => {
                let text = self.after_text(head, code)?; // after its context
                let source = self.read(text, depth + 1, last)?;
                if source.ty() != Type::Char || source.is_atom() {
                    return Err(fail(format_args!(
                        "a lambda of an object of type {}, not of its text",
                        source.bytes[0] as i8
                    )));
                }
                let end = text + source.bytes.len();
                Ok(self.object(at, text, end, Shape { objects: 1, ..Shape::of(Type::Lambda) }))
            }
            101..=103 => {
                let ty = match code {
                    101 => Type::Unary,
                    102 => Type::Binary,
                    _ => Type::Ternary,
                };
                self.need(head, 1, code)?;
                Ok(self.object(at, head, head + 1, Shape { width: 1, ..Shape::of(ty) }))
            }
            106..=111 => {
                let ty = match code {
                    106 => Type::Each,
                    107 => Type::Over,
                    108 => Type::Scan,
                    109 => Type::EachPrior,
                    110 => Type::EachRight,
                    _ => Type::EachLeft,
                };
                let end = head + self.read(head, depth + 1, last)?.bytes.len();
                Ok(self.object(at, head, end, Shape { objects: 1, ..Shape::of(ty) }))
            }
            0 | 104 | 105 => {
                let (ty, attribute, at_count) = match code {
                    0 => (Type::List, self.attribute(head, code)?, head + 1),
                    104 => (Type::Projection, Attribute::None, head),
                    _ => (Type::Composition, Attribute::None, head),
                };
                let count = self.count(at_count, code)?;
                let first = at_count + 4;
                let mut end = self.0.len();
                if !last {
                    end = self.after_items(first, count, depth + 1)?;
                }
                Ok(self.object(at, first, end, Shape { attribute, count, objects: count, ..Shape::of(ty) }))
            }
            _ => Err(fail_type(code)),
        }
    }

    /// A table: the dict of its column names and its columns, which are vectors or lists of one size
    fn table(&self, at: usize, depth: u32, last: bool) -> Result<Object<'a>, IpcError> {
        const CODE: i8 = Type::Table as i8;
        let attribute = self.attribute(at + 1, CODE)?;
        let head = at + 2; // its dict
        self.need(head, 1, CODE)?;
        if self.0[head] as i8 != Type::Dict as i8 {
            return Err(fail(format_args!(
                "a table of an object of type {}, not of a dict",
                self.0[head] as i8
            )));
        }
        let names = self.read(head + 1, depth + 2, false)?;
        if names.ty() != Type::Symbol || names.is_atom() {
            return Err(fail(format_args!(
                "a table whose column names are an object of type {}",
                names.bytes[0] as i8
            )));
        }
        let at_columns = head + 1 + names.bytes.len();
        let columns = self.read(at_columns, depth + 2, true)?;
        if columns.ty() != Type::List || columns.is_atom() {
            return Err(fail(format_args!(
                "a table whose columns are an object of type {}",
                columns.bytes[0] as i8
            )));
        }
        if columns.count() != names.count() {
            return Err(fail(format_args!(
                "a table of {} column names and {} columns",
                names.count(),
                columns.count()
            )));
        }
        let shape = Shape { attribute, count: 0, objects: 1, ..Shape::of(Type::Table) };
        let mut next = at_columns + columns.head();
        if last {
            // checked when the message was read: its rows are the count of its first column
            let rows = if columns.count() > 0 { self.read(next, depth + 3, true)?.count() } else { 0 };
            return Ok(self.object(at, head, self.0.len(), Shape { count: rows, ..shape }));
        }
        let mut rows = 0;
        for i in 0..columns.count() {
            let column = self.read(next, depth + 3, false)?;
            if column.is_atom() || (column.ty() != Type::List && Type::vector(column.ty() as i8).is_none()) {
                return Err(fail(format_args!(
                    "a table whose column {i} is an object of type {}",
                    column.bytes[0] as i8
                )));
            }
            if i == 0 {
                rows = column.count();
            } else if column.count() != rows {
                return Err(fail(format_args!("a table of columns of {rows} and {} rows", column.count())));
            }
            next += column.bytes.len();
        }
        Ok(self.object(at, head, next, Shape { count: rows, ..shape }))
    }

    /// The object of `shape` from `at` to `end`, its items or objects from `head`
    #[inline(always)]
    fn object(&self, at: usize, head: usize, end: usize, shape: Shape) -> Object<'a> {
        let kind =
            u64::from(shape.ty as u8) | u64::from(shape.attribute as u8) << 8 | u64::from(shape.atom) << 16;
        Object {
            bytes: &self.0[at..end],
            place: (head - at) as u64 | u64::from(shape.count) << 32,
            kind: u64::from(shape.objects) | (kind | u64::from(shape.width) << 24) << 32,
        }
    }

    /// After the `count` items of a list, the first at `at`, which [`count()`](Self::count) has checked. A char
    /// vector, an item of a column of strings, is checked here: a call of [`read()`](Self::read) for each would cost
    /// a column of texts most of its check. The loop keeps the rest of the message, not an index: a load through a
    /// pointer is a cycle shorter than one at an index, and each item waits for the size of the last.
    #[inline(always)]
    fn after_items(&self, at: usize, count: u32, depth: u32) -> Result<usize, IpcError> {
        let strings = depth <= MAX_DEPTH;
        let mut rest = &self.0[at..];
        for _ in 0..count {
            if let Some((&[code, attribute, a, b, c, d], chars)) = rest.split_first_chunk::<6>()
                && code == Type::Char as u8
                && attribute <= Attribute::Grouped as u8
                && strings
                // A count below 0 is 2^31 or more here: more than a message has
                && let Some(next) = chars.get(u32::from_le_bytes([a, b, c, d]) as usize..)
            {
                rest = next;
                continue;
            }
            // Not a char vector, or one that read() refuses with why
            let item = self.0.len() - rest.len();
            rest = &self.0[item + self.read(item, depth, false)?.bytes.len()..];
        }
        Ok(self.0.len() - rest.len())
    }

    #[inline(always)]
    fn need(&self, at: usize, size: usize, code: i8) -> Result<(), IpcError> {
        if size > self.0.len() - at { Err(fail_end(code)) } else { Ok(()) }
    }

    #[inline(always)]
    fn attribute(&self, at: usize, code: i8) -> Result<Attribute, IpcError> {
        self.need(at, 1, code)?;
        Ok(match self.0[at] {
            0 => Attribute::None,
            1 => Attribute::Sorted,
            2 => Attribute::Unique,
            3 => Attribute::Parted,
            4 => Attribute::Grouped,
            attribute => return Err(fail_attribute(attribute, code)),
        })
    }

    #[inline(always)]
    fn count(&self, at: usize, code: i8) -> Result<u32, IpcError> {
        let Some(bytes) = self.0.get(at..).and_then(<[u8]>::first_chunk::<4>) else {
            return Err(fail_end(code));
        };
        let count = i32::from_le_bytes(*bytes);
        if count < 0 {
            return Err(fail_count(count, code));
        }
        Ok(count as u32)
    }

    /// After the `'\0'` of a text at `at`
    fn after_text(&self, at: usize, code: i8) -> Result<usize, IpcError> {
        match self.0[at..].iter().position(|&byte| byte == 0) {
            Some(size) => Ok(at + size + 1),
            None => Err(fail_text_end(code)),
        }
    }

    /// After the `count`-th `'\0'` from `at`: the end of a symbol vector, 8 bytes at a time
    // Not inlined: in read(), its loop of 6 constants ran 15% slower
    #[inline(never)]
    fn after_texts(&self, mut at: usize, mut count: u32, code: i8) -> Result<usize, IpcError> {
        const LOW7: u64 = 0x7F7F_7F7F_7F7F_7F7F;
        const ONES: u64 = 0x0101_0101_0101_0101;
        while count > 0 {
            let Some(word) = self.0[at..].first_chunk::<8>() else {
                break;
            };
            let word = u64::from_le_bytes(*word);
            let zeros = !(((word & LOW7) + LOW7) | word | LOW7); // the high bit of each byte that is 0
            // their sum in the high byte: 3 instructions, where count_ones() without popcnt takes 12
            let found = ((zeros >> 7).wrapping_mul(ONES) >> 56) as u32;
            if found >= count {
                break; // the end is in these 8 bytes
            }
            count -= found;
            at += 8;
        }
        while count > 0 {
            let Some(&byte) = self.0.get(at) else {
                return Err(fail_text_end(code));
            };
            count -= u32::from(byte == 0);
            at += 1;
        }
        Ok(at)
    }
}

// Compression: the algorithm of q, as the Java client of KX writes it (c.java, compress() and uncompress()). A flag
// byte tells for each of the next 8 parts whether it is a byte or a copy. A copy has 2 bytes: the XOR of the 2 bytes
// it starts with, the index of a table of the last place of each pair, and how many bytes it copies after those 2.

/// The message that a compressed one expands to, its header included, into `out` (replaced). An error for one that
/// isn't q's, or that would be larger than `max_size`.
pub fn uncompress(message: &[u8], out: &mut Vec<u8>, max_size: usize) -> Result<(), IpcError> {
    let header = read_header(message)?;
    if !header.compressed {
        return Err(fail("uncompress() of a message that isn't compressed"));
    }
    let n = message.len();
    if header.size as usize != n {
        return Err(fail(format_args!("a message of {n} bytes whose header says {}", header.size)));
    }
    let size = u32::from_le_bytes([message[8], message[9], message[10], message[11]]) as usize;
    if size < HEADER_SIZE + 2 || size > max_size || size > MAX_MESSAGE {
        return Err(fail(format_args!(
            "a compressed message that expands to {size} bytes, more than {} or less than 10",
            max_size.min(MAX_MESSAGE)
        )));
    }
    if size - HEADER_SIZE > (n - HEADER_SIZE - 4) * 129 {
        // a copy of 2 bytes gives 257 at most
        return Err(fail(format_args!("a compressed message of {n} bytes can't expand to {size}")));
    }
    out.clear();
    out.resize(size, 0);
    let dst = &mut out[..size];
    let src = message;
    dst[..4].copy_from_slice(&src[..4]);
    dst[2] = 0;
    dst[4..8].copy_from_slice(&(size as u32).to_le_bytes());
    let ends_early = || fail("a compressed message that ends early");
    let mut last = [0u32; 256]; // where each pair was last, by the XOR of its bytes
    let mut d = HEADER_SIZE + 4;
    let mut s = HEADER_SIZE;
    let mut p = s;
    let mut flags = 0u32;
    let mut bit = 0u32;
    while s < size {
        if bit == 0 {
            let Some(&byte) = src.get(d) else {
                return Err(ends_early());
            };
            flags = u32::from(byte);
            d += 1;
            bit = 1;
        }
        let copy = flags & bit != 0;
        let mut copied = 0;
        if copy {
            let Some(&[pair, count]) = src.get(d..).and_then(<[u8]>::first_chunk::<2>) else {
                return Err(ends_early());
            };
            d += 2;
            let r = last[usize::from(pair)] as usize;
            copied = usize::from(count);
            // `last` holds 0 for a pair not written yet, else a place before `s - 1`: C++ also refuses `r >= s - 1`,
            // which can't be
            if r < HEADER_SIZE {
                return Err(fail("a compressed message that copies bytes it hasn't written"));
            }
            debug_assert!(r + 1 < s);
            if copied + 2 > size - s {
                return Err(fail("a compressed message that writes past its size"));
            }
            // one by one: the bytes copied may be the ones it writes
            let from = &mut dst[r..s + 2 + copied];
            let behind = s - r;
            for m in behind..from.len() {
                from[m] = from[m - behind];
            }
            s += 2;
        } else {
            let Some(&byte) = src.get(d) else {
                return Err(ends_early());
            };
            dst[s] = byte;
            s += 1;
            d += 1;
        }
        while p + 1 < s {
            last[usize::from(dst[p] ^ dst[p + 1])] = p as u32;
            p += 1;
        }
        if copy {
            s += copied;
            p = s;
        }
        bit = (bit << 1) & 0xFF;
    }
    Ok(())
}

/// Compresses a message as q does, into `out` (replaced): false when it wouldn't take half of its size or less,
/// then q sends it as it is. q compresses the messages of more than 2000 bytes that go to another host.
pub fn compress(message: &[u8], out: &mut Vec<u8>) -> bool {
    let t = message.len();
    let e = t / 2; // q sends it as it is when it would take more
    out.clear();
    if t < HEADER_SIZE || e < HEADER_SIZE + 4 + 17 {
        return false;
    }
    let y = message;
    out.resize(e, 0);
    let w = &mut out[..e];
    w[..4].copy_from_slice(&y[..4]);
    w[2] = 1;
    w[HEADER_SIZE..HEADER_SIZE + 4].copy_from_slice(&(t as u32).to_le_bytes());
    let mut last = [0u32; 256]; // as in uncompress()
    let mut c = HEADER_SIZE + 4; // the flag byte of the 8 parts being written
    let mut d = c;
    let mut s1 = HEADER_SIZE;
    let mut s0 = 0; // a byte written as it is: its pair goes into last at the next part
    let mut p = 0;
    let mut h = 0;
    let mut h0 = 0;
    let mut flags = 0u32;
    let mut bit = 0u32;
    while s1 < t {
        if bit == 0 {
            if d + 17 > e {
                // 8 parts of 2 bytes and the next flags
                out.clear();
                return false;
            }
            bit = 1;
            w[c] = flags as u8;
            c = d;
            d += 1;
            flags = 0;
        }
        let mut literal = s1 + 3 > t; // the last 2 bytes
        if !literal {
            h = usize::from(y[s1] ^ y[s1 + 1]);
            p = last[h] as usize;
            literal = p == 0 || y[s1] != y[p];
        }
        if s0 > 0 {
            last[h0] = s0 as u32;
            s0 = 0;
        }
        if literal {
            h0 = h;
            s0 = s1;
            w[d] = y[s1];
            d += 1;
            s1 += 1;
        } else {
            last[h] = s1 as u32;
            flags |= bit;
            p += 2;
            s1 += 2;
            // the bytes after the pair that match the ones after its last place, 255 at most
            let q = (s1 + 255).min(t);
            let copied = y[s1..q].iter().zip(&y[p..]).take_while(|(a, b)| a == b).count();
            s1 += copied;
            w[d] = h as u8;
            w[d + 1] = copied as u8;
            d += 2;
        }
        bit = (bit << 1) & 0xFF;
    }
    w[c] = flags as u8;
    w[4..8].copy_from_slice(&(d as u32).to_le_bytes());
    out.truncate(d);
    true
}

/// Writes messages at the end of a `Vec<u8>`: [`Writer::begin()`], one object, [`Writer::end()`]. An object is
/// written in its order: a list header, then its objects.
///
/// Until `end()`, the vector is longer than what is written: it grows ahead, with zeros, so that a small write is a
/// copy, without a call. Dropped before `end()`, the writer takes the message begun away.
#[derive(Debug)]
pub struct Writer<'a> {
    out: &'a mut Vec<u8>,
    /// The bytes written: the vector is longer until `end()`
    size: usize,
    /// Of the message begun
    start: usize,
}

impl<'a> Writer<'a> {
    /// A writer at the end of `out`
    #[inline]
    pub fn new(out: &'a mut Vec<u8>) -> Self {
        let size = out.len();
        Writer { out, size, start: size }
    }

    /// Begins a message: its header
    #[inline]
    pub fn begin(&mut self, ty: MessageType) {
        self.start = self.size;
        let at = self.room(HEADER_SIZE);
        at[0] = 1;
        at[1] = ty as u8;
    }

    /// Sets the size of the message begun, and of the vector. An error for one of more than 2 GiB, which is then
    /// taken away.
    #[inline]
    pub fn end(&mut self) -> Result<(), IpcError> {
        let size = self.size - self.start;
        if size > MAX_MESSAGE {
            self.size = self.start;
            self.out.truncate(self.start);
            return Err(fail(format_args!("a message of {size} bytes, more than 2 GiB")));
        }
        self.out[self.start + 4..self.start + 8].copy_from_slice(&(size as u32).to_le_bytes());
        self.out.truncate(self.size);
        self.start = self.size;
        Ok(())
    }

    /// An atom of a fixed width
    ///
    /// # Panics
    ///
    /// When `T` doesn't have the width of the type, or the type has none (lists, symbols...).
    #[inline]
    #[track_caller]
    pub fn atom<T: NoUninit>(&mut self, ty: Type, value: T) {
        let value = bytemuck::bytes_of(&value);
        if ty.width() != value.len() || value.is_empty() {
            bad_width(ty, value.len());
        }
        let at = self.room(1 + value.len());
        at[0] = (ty as i8).wrapping_neg() as u8;
        at[1..].copy_from_slice(value);
    }

    /// A symbol atom: text up to its first `'\0'`, which q's symbols can't have
    #[inline]
    pub fn symbol(&mut self, text: impl AsRef<[u8]>) {
        self.room(1)[0] = (Type::Symbol as i8).wrapping_neg() as u8;
        self.symbol_item(text);
    }

    /// A char vector
    #[inline]
    pub fn chars(&mut self, text: impl AsRef<[u8]>) -> Result<(), IpcError> {
        let text = text.as_ref();
        let count = checked_count(text.len())?;
        let at = self.room(6 + text.len());
        header(at, Type::Char, Attribute::None, count);
        at[6..].copy_from_slice(text);
        Ok(())
    }

    /// An error: text up to its first `'\0'`
    #[inline]
    pub fn error(&mut self, text: impl AsRef<[u8]>) {
        self.room(1)[0] = Type::Error as u8;
        self.symbol_item(text);
    }

    /// A vector of `count` items of a fixed width (not Symbol): where they go, `count * ty.width()` bytes of zeros
    ///
    /// # Panics
    ///
    /// For a type without a width.
    #[inline]
    #[track_caller]
    pub fn vector(&mut self, ty: Type, count: usize, attribute: Attribute) -> Result<&mut [u8], IpcError> {
        let width = ty.width();
        if width == 0 {
            bad_width(ty, 0);
        }
        let checked = checked_count(count)?;
        let at = self.room(6 + count * width);
        header(at, ty, attribute, checked);
        Ok(&mut at[6..])
    }

    /// A symbol vector of `count` items: `count` [`Writer::symbol_item()`] follow
    #[inline]
    pub fn symbols(&mut self, count: usize, attribute: Attribute) -> Result<(), IpcError> {
        let count = checked_count(count)?;
        header(self.room(6), Type::Symbol, attribute, count);
        Ok(())
    }

    /// An item of a symbol vector: text up to its first `'\0'`
    #[inline]
    pub fn symbol_item(&mut self, text: impl AsRef<[u8]>) {
        let text = text.as_ref();
        let to = self.room(text.len() + 1);
        let mut size = 0;
        for (to, &from) in to.iter_mut().zip(text) {
            // symbols are short: a loop costs less than calls
            if from == 0 {
                break;
            }
            *to = from;
            size += 1;
        }
        // the byte after it is a zero of the room: its '\0'
        self.size -= text.len() - size;
    }

    /// A general list: `count` objects follow
    #[inline]
    pub fn list(&mut self, count: usize) -> Result<(), IpcError> {
        let count = checked_count(count)?;
        header(self.room(6), Type::List, Attribute::None, count);
        Ok(())
    }

    /// A dict: its keys and its values follow, two objects
    #[inline]
    pub fn dict(&mut self) {
        self.room(1)[0] = Type::Dict as u8;
    }

    /// A table: a symbol vector of column names and a general list of as many columns of one size follow
    #[inline]
    pub fn table(&mut self) {
        self.room(3).copy_from_slice(&[Type::Table as u8, Attribute::None as u8, Type::Dict as u8]);
    }

    /// Where the next `size` bytes go: zeros
    #[inline(always)]
    fn room(&mut self, size: usize) -> &mut [u8] {
        if size > self.out.len() - self.size {
            self.grow(size);
        }
        let at = self.size;
        self.size += size;
        &mut self.out[at..at + size]
    }

    /// Twice what is written, so that a small message fills little; within the capacity when it holds the bytes
    #[inline(never)]
    fn grow(&mut self, size: usize) {
        let needed = self.size + size;
        let mut target = needed.max(2 * self.size).max(256);
        if target > self.out.capacity() && needed <= self.out.capacity() {
            target = self.out.capacity();
        }
        self.out.resize(target, 0);
    }
}

impl Drop for Writer<'_> {
    #[inline]
    fn drop(&mut self) {
        self.out.truncate(self.start);
    }
}

#[inline]
fn header(at: &mut [u8], ty: Type, attribute: Attribute, count: u32) {
    at[0] = ty as u8;
    at[1] = attribute as u8;
    at[2..6].copy_from_slice(&count.to_le_bytes());
}

#[inline]
fn checked_count(count: usize) -> Result<u32, IpcError> {
    if count > i32::MAX as usize {
        return Err(too_long(count));
    }
    Ok(count as u32)
}

#[cold]
#[inline(never)]
fn too_long(count: usize) -> IpcError {
    fail(format_args!("a count of {count}, more than 2^31 - 1"))
}

#[cold]
#[inline(never)]
#[track_caller]
fn bad_width(ty: Type, width: usize) -> ! {
    panic!("q IPC: type {} has {} bytes, not {width}", ty as i8, ty.width())
}
