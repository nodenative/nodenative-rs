//! The IPC of kdb+: the objects of q's messages read and written byte for byte as q does, compressed and expanded as
//! q does, and the messages that aren't q's refused. As the C++ test, test/engine/KdbIpc_test.cpp.

mod qpython;

use bytemuck::NoUninit;
use nodenative_kdb::ipc::{
    Attribute, HEADER_SIZE, IpcError, MAX_DEPTH, MessageType, Object, Type, Writer, compress, read_header,
    read_message, uncompress,
};
use qpython::{COMPRESSED, EXAMPLES};

fn unhex(hex: &str) -> Vec<u8> {
    (0..hex.len() / 2).map(|i| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap()).collect()
}

fn hex_of(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02X}")).collect()
}

/// The object of an example, as bytes
fn object(expression: &str) -> Vec<u8> {
    let (_, hex) =
        EXAMPLES.iter().find(|(e, _)| *e == expression).unwrap_or_else(|| panic!("no example {expression}"));
    unhex(hex)
}

/// A message of `object`: its header, then it
fn message(object: &[u8], ty: MessageType, compressed: bool) -> Vec<u8> {
    let mut bytes = vec![1, ty as u8, u8::from(compressed), 0, 0, 0, 0, 0];
    bytes.extend_from_slice(object);
    let size = bytes.len() as u32;
    bytes[4..8].copy_from_slice(&size.to_le_bytes());
    bytes
}

fn response(object: &[u8]) -> Vec<u8> {
    message(object, MessageType::Response, false)
}

/// The object of a message of an example, read from bytes that the test keeps
fn read(expression: &str) -> Object<'static> {
    read_message(Vec::leak(response(&object(expression)))).unwrap()
}

/// What a write gives: nothing, or a result
trait Written {
    fn result(self) -> Result<(), IpcError>;
}

impl Written for () {
    fn result(self) -> Result<(), IpcError> {
        Ok(())
    }
}

impl Written for Result<(), IpcError> {
    fn result(self) -> Result<(), IpcError> {
        self
    }
}

/// The bytes of the objects that `write` writes, without the header of their message
fn written<R: Written>(write: impl FnOnce(&mut Writer<'_>) -> R) -> Vec<u8> {
    let mut out = Vec::new();
    let mut writer = Writer::new(&mut out);
    writer.begin(MessageType::Async);
    write(&mut writer).result().unwrap();
    writer.end().unwrap();
    drop(writer);
    out.split_off(HEADER_SIZE)
}

/// What read_message() refuses a message of `object` for: empty when it reads it
fn read_error(object: &[u8]) -> String {
    read_message(&response(object)).err().map(|e| e.to_string()).unwrap_or_default()
}

fn symbols_of(object: &Object<'_>) -> Vec<String> {
    object.symbols().map(|symbol| String::from_utf8(symbol.to_vec()).unwrap()).collect()
}

fn bytes_of<T: NoUninit>(items: &[T]) -> &[u8] {
    bytemuck::cast_slice(items)
}

const NULL_LONG: i64 = i64::MIN;
const NULL_INT: i32 = i32::MIN;

/// The 3 objects of the compressed examples, written
fn write_expanded(writer: &mut Writer<'_>, expression: &str) -> Result<(), IpcError> {
    let thousand_qs = |writer: &mut Writer<'_>| {
        writer.symbols(1000, Attribute::None)?;
        for _ in 0..1000 {
            writer.symbol_item("q");
        }
        Ok::<_, IpcError>(())
    };
    match expression {
        "1000#`q" => thousand_qs(writer)?,
        "([] q:1000#`q)" => {
            writer.table();
            writer.symbols(1, Attribute::None)?;
            writer.symbol_item("q");
            writer.list(1)?;
            thousand_qs(writer)?;
        }
        _ => {
            assert_eq!(expression, "([] a:til 200;b:25+til 200;c:200#`a)");
            writer.table();
            writer.symbols(3, Attribute::None)?;
            for name in ["a", "b", "c"] {
                writer.symbol_item(name);
            }
            writer.list(3)?;
            for start in [0i64, 25] {
                let items: Vec<i64> = (start..start + 200).collect();
                writer.vector(Type::Long, 200, Attribute::None)?.copy_from_slice(bytes_of(&items));
            }
            writer.symbols(200, Attribute::None)?;
            for _ in 0..200 {
                writer.symbol_item("a");
            }
        }
    }
    Ok(())
}

/// Every example reads, as one object of the whole message, of the type of its first byte
#[test]
fn reads_every_example() {
    for (expression, hex) in EXAMPLES {
        let bytes = response(&unhex(hex));
        let read = read_message(&bytes).unwrap_or_else(|e| panic!("{expression}: {e}"));
        assert_eq!(read.bytes().as_ptr(), bytes[HEADER_SIZE..].as_ptr(), "{expression}");
        assert_eq!(read.bytes().len(), bytes.len() - HEADER_SIZE, "{expression}");
        let code = bytes[HEADER_SIZE] as i8;
        assert_eq!(read.is_atom(), code < 0 && code != -128, "{expression}");
        assert_eq!(read.ty() as i8, if read.is_atom() { -code } else { code }, "{expression}");
    }
}

#[test]
fn atoms() {
    let atom = |expression: &str, ty: Type| {
        let read = read(expression);
        assert_eq!(read.ty(), ty, "{expression}");
        assert!(read.is_atom(), "{expression}");
        assert_eq!(read.count(), 1, "{expression}");
        assert_eq!(read.attribute(), Attribute::None, "{expression}");
        assert_eq!(read.objects().len(), 0, "{expression}");
        read
    };
    assert_eq!(atom("1", Type::Long).at::<i64>(0), 1);
    assert_eq!(atom("89421099511627575j", Type::Long).at::<i64>(0), 89421099511627575);
    assert_eq!(atom("1i", Type::Int).at::<i32>(0), 1);
    assert_eq!(atom("-234h", Type::Short).at::<i16>(0), -234);
    assert_eq!(atom("0b", Type::Boolean).at::<u8>(0), 0);
    assert_eq!(atom("1b", Type::Boolean).at::<u8>(0), 1);
    assert_eq!(atom("0x2a", Type::Byte).at::<u8>(0), 0x2a);
    assert_eq!(atom("3.234", Type::Float).at::<f64>(0), 3.234);
    assert_eq!(atom("5.5e", Type::Real).at::<f32>(0), 5.5);
    assert_eq!(atom(r#""0""#, Type::Char).text(), b"0");
    assert_eq!(atom("`abc", Type::Symbol).text(), b"abc");
    assert_eq!(atom("`", Type::Symbol).text(), b"");
    assert_eq!(atom("2000.01.04D05:36:57.600", Type::Timestamp).at::<i64>(0), 279417600000000);
    assert_eq!(atom("2001.01m", Type::Month).at::<i32>(0), 12);
    assert_eq!(atom("2001.01.01", Type::Date).at::<i32>(0), 366);
    assert_eq!(atom("2000.01.04T05:36:57.600", Type::Datetime).at::<f64>(0), 3.234);
    assert_eq!(atom("0D05:36:57.600", Type::Timespan).at::<i64>(0), 20217600000000);
    assert_eq!(atom("12:01", Type::Minute).at::<i32>(0), 721);
    assert_eq!(atom("12:05:00", Type::Second).at::<i32>(0), 43500);
    assert_eq!(atom("12:04:59.123", Type::Time).at::<i32>(0), 43499123);
    assert_eq!(atom("0Nh", Type::Short).at::<i16>(0), i16::MIN);
    assert_eq!(atom("0Ni", Type::Int).at::<i32>(0), NULL_INT);
    assert_eq!(atom("0Nj", Type::Long).at::<i64>(0), NULL_LONG);
    assert_eq!(atom("0Np", Type::Timestamp).at::<i64>(0), NULL_LONG);
    assert_eq!(atom("0Nd", Type::Date).at::<i32>(0), NULL_INT);
    assert!(atom("0Ne", Type::Real).at::<f32>(0).is_nan());
    assert!(atom("0n", Type::Float).at::<f64>(0).is_nan());
    let guid = atom(r#""G"$"8c680a01-5a49-5aab-5a65-d4bfddb6a661""#, Type::Guid).at::<[u8; 16]>(0);
    assert_eq!(hex_of(&guid), "8C680A015A495AAB5A65D4BFDDB6A661");

    // the value of an atom is its data, its one item; a symbol has none of a fixed width
    let long = read("89421099511627575j");
    assert_eq!(long.data(), &long.bytes()[1..]);
    assert_eq!(long.items::<i64>().collect::<Vec<_>>(), [89421099511627575]);
    assert_eq!(read("`abc").data(), b"");
    assert_eq!(read("`abc").symbols().len(), 0);

    let error = read("1+`");
    assert_eq!(error.ty(), Type::Error);
    assert!(!error.is_atom());
    assert_eq!(error.text(), b"type");
    assert_eq!(error.data(), b"");
}

#[test]
fn vectors() {
    let read_ = read("1 0N 3");
    assert_eq!(read_.ty(), Type::Long);
    assert!(!read_.is_atom());
    assert_eq!(read_.attribute(), Attribute::None);
    assert_eq!(read_.items::<i64>().collect::<Vec<_>>(), [1, NULL_LONG, 3]);
    assert_eq!(read_.items::<i64>().len(), 3);
    assert_eq!((0..3).map(|i| read_.at::<i64>(i)).collect::<Vec<_>>(), [1, NULL_LONG, 3]);
    assert_eq!(read_.data(), &read_.bytes()[6..]);
    assert_eq!(read_.objects().len(), 0);
    assert!(read_.objects().next().is_none());
    assert_eq!(read_.text(), b"");
    assert_eq!(read_.symbols().len(), 0);

    assert_eq!(read("(1h;0Nh;3h)").items::<i16>().collect::<Vec<_>>(), [1, -32768, 3]);
    assert_eq!(read("3.23 6.46").items::<f64>().collect::<Vec<_>>(), [3.23, 6.46]);
    assert_eq!(
        read(r#""quick brown fox jumps over a lazy dog""#).text(),
        b"quick brown fox jumps over a lazy dog"
    );
    assert_eq!(read(r#""""#).count(), 0);
    assert_eq!(read(r#""""#).text(), b"");
    let times = read("2000.01.04D05:36:57.600 0Np");
    assert_eq!(times.ty(), Type::Timestamp);
    assert_eq!(times.items::<i64>().collect::<Vec<_>>(), [279417600000000, NULL_LONG]);
    let guids = read(r#"("G"$"8c680a01-5a49-5aab-5a65-d4bfddb6a661"; 0Ng)"#);
    assert_eq!(guids.ty(), Type::Guid);
    assert_eq!(guids.count(), 2);
    assert_eq!(guids.at::<[u8; 16]>(1), [0; 16]);

    let symbols = read("`the`quick`brown`fox");
    assert_eq!(symbols.ty(), Type::Symbol);
    assert_eq!(symbols.count(), 4);
    assert_eq!(symbols.symbols().len(), 4);
    assert_eq!(symbols_of(&symbols), ["the", "quick", "brown", "fox"]);
    assert_eq!(symbols.text(), b"");
    assert_eq!(symbols.data(), b"");
    assert_eq!(symbols_of(&read("``quick``fox")), ["", "quick", "", "fox"]);
    assert_eq!(symbols_of(&read("``")), ["", ""]);

    let sorted = response(&unhex("070103000000000000000000000001000000000000000200000000000000"));
    assert_eq!(read_message(&sorted).unwrap().attribute(), Attribute::Sorted);
    for (byte, attribute) in [(2, Attribute::Unique), (3, Attribute::Parted), (4, Attribute::Grouped)] {
        let bytes = response(&[0x0B, byte, 1, 0, 0, 0, b'a', 0]);
        assert_eq!(read_message(&bytes).unwrap().attribute(), attribute);
    }
}

/// The end of a symbol vector is found 8 bytes at a time: its last '\0' anywhere in a word, followed by bytes that
/// aren't 0; bytes 0x80 in its symbols (UTF-8), 0x01 and every other byte, which are not ends
#[test]
fn symbol_ends() {
    let check = |symbols: &[Vec<u8>], after: &[u8]| {
        let bytes = response(&written(|w| {
            w.list(2)?;
            w.symbols(symbols.len(), Attribute::None)?;
            for symbol in symbols {
                w.symbol_item(symbol);
            }
            w.symbol(after);
            Ok(())
        }));
        let read = read_message(&bytes).unwrap();
        let read_symbols: Vec<&[u8]> = read.objects().next().unwrap().symbols().collect();
        assert_eq!(read_symbols, symbols);
        assert_eq!(read.objects().nth(1).unwrap().text(), after);
    };
    for size in 0..12 {
        check(&[vec![b'a'; size]], b"xyzwvuts");
        check(&[b"b".to_vec(), vec![b'a'; size]], b"xyzwvuts");
    }
    check(&[b"\xC3\x80x".to_vec(), b"abcdef".to_vec(), b"g".to_vec(), b"h".to_vec()], b"end"); // A grave
    check(&[b"\xE2\x82\xAC".to_vec(), vec![0x80; 8], b"c".to_vec()], b"\x80"); // the euro sign
    for start in 0..8 {
        // 1 to 255, from each place of a word
        let mut symbol = vec![b'a'; start];
        symbol.extend(1..=255);
        check(&[symbol, b"b".to_vec()], b"end");
    }
}

#[test]
fn lists() {
    let mixed = read(r#"(1;`bcd;"0bc";5.5e)"#);
    assert_eq!(mixed.ty(), Type::List);
    assert_eq!(mixed.count(), 4);
    assert_eq!(mixed.objects().len(), 4);
    assert_eq!(mixed.data(), b"");
    let types: Vec<Type> = mixed.objects().map(|item| item.ty()).collect();
    assert_eq!(types, [Type::Long, Type::Symbol, Type::Char, Type::Real]);
    let items: Vec<Object<'_>> = mixed.objects().collect();
    assert_eq!(items[0].at::<i64>(0), 1);
    assert_eq!(items[1].text(), b"bcd");
    assert_eq!(items[2].text(), b"0bc");
    assert!(!items[2].is_atom());
    assert_eq!(items[3].at::<f32>(0), 5.5);
    let mut objects = mixed.objects();
    assert_eq!(objects.next().unwrap().ty(), Type::Long);
    assert_eq!(objects.len(), 3);
    assert_eq!(objects.next().unwrap().ty(), Type::Symbol);

    let nested = read(r#"(`one;2 3;"456";(7;8 9))"#);
    let last = nested.objects().nth(3).unwrap();
    assert_eq!(last.objects().nth(1).unwrap().items::<i64>().collect::<Vec<_>>(), [8, 9]);
    assert_eq!(last.objects().next().unwrap().at::<i64>(0), 7);

    let none = read("()");
    assert_eq!(none.ty(), Type::List);
    assert_eq!(none.count(), 0);
    assert!(none.objects().next().is_none());

    let with_null = read("(42;::;`foo)");
    let null = with_null.objects().nth(1).unwrap();
    assert_eq!(null.ty(), Type::Unary);
    assert_eq!(null.at::<u8>(0), 0);
    assert_eq!(null.data(), [0]);
    assert_eq!(with_null.objects().nth(2).unwrap().text(), b"foo");

    // an object that isn't the last of its list is walked to find its end: a table, a dict
    let bytes = response(&written(|w| {
        w.list(3)?;
        w.table();
        w.symbols(1, Attribute::None)?;
        w.symbol_item("a");
        w.list(1)?;
        w.vector(Type::Long, 2, Attribute::None)?.copy_from_slice(bytes_of(&[5i64, 6]));
        w.dict();
        w.symbol("k");
        w.symbol("v");
        w.atom(Type::Long, 7i64);
        Ok(())
    }));
    let list = read_message(&bytes).unwrap();
    let items: Vec<Object<'_>> = list.objects().collect();
    assert_eq!(items[0].ty(), Type::Table);
    assert_eq!(items[0].count(), 2);
    assert_eq!(items[1].ty(), Type::Dict);
    assert_eq!(items[1].values().text(), b"v");
    assert_eq!(items[2].at::<i64>(0), 7);
}

#[test]
fn dicts() {
    let read_ = read("1 2!`abc`cdefgh");
    assert_eq!(read_.ty(), Type::Dict);
    assert_eq!(read_.count(), 2);
    assert_eq!(read_.objects().len(), 2);
    assert_eq!(read_.keys().items::<i64>().collect::<Vec<_>>(), [1, 2]);
    assert_eq!(symbols_of(&read_.values()), ["abc", "cdefgh"]);
    assert_eq!(read_.values().bytes().as_ptr_range().end, read_.bytes().as_ptr_range().end);
    let objects: Vec<Object<'_>> = read_.objects().collect();
    assert_eq!(objects[0].bytes(), read_.keys().bytes());
    assert_eq!(objects[1].bytes(), read_.values().bytes());

    let of_table = read("`abc`def`gh!([] one: 1 2 3; two: 4 5 6)");
    assert_eq!(of_table.count(), 3);
    assert_eq!(of_table.values().ty(), Type::Table);
    assert_eq!(of_table.values().count(), 3);
    let two = of_table.values().values().objects().nth(1).unwrap();
    assert_eq!(two.items::<i64>().collect::<Vec<_>>(), [4, 5, 6]);

    let of_atom = read("(`x`y!(`a;2))");
    assert_eq!(of_atom.values().objects().nth(1).unwrap().at::<i64>(0), 2);

    let mut sorted = object("1 2!`abc`cdefgh");
    sorted[0] = 0x7F;
    let sorted = response(&sorted);
    let read_ = read_message(&sorted).unwrap();
    assert_eq!(read_.ty(), Type::SortedDict);
    assert_eq!(read_.keys().items::<i64>().collect::<Vec<_>>(), [1, 2]);
    assert_eq!(symbols_of(&read_.values()), ["abc", "cdefgh"]);
}

#[test]
fn tables() {
    let read_ = read(r#"flip `name`iq`grade!(`Dent`Beeblebrox`Prefect;98 42 126;"a c")"#);
    assert_eq!(read_.ty(), Type::Table);
    assert_eq!(read_.count(), 3);
    assert_eq!(read_.attribute(), Attribute::None);
    assert_eq!(read_.objects().len(), 1);
    assert_eq!(read_.objects().next().unwrap().ty(), Type::Dict);
    assert_eq!(symbols_of(&read_.keys()), ["name", "iq", "grade"]);
    let columns = read_.values();
    assert_eq!(columns.ty(), Type::List);
    assert_eq!(columns.count(), 3);
    let columns: Vec<Object<'_>> = columns.objects().collect();
    assert_eq!(symbols_of(&columns[0]), ["Dent", "Beeblebrox", "Prefect"]);
    assert_eq!(columns[1].items::<i64>().collect::<Vec<_>>(), [98, 42, 126]);
    assert_eq!(columns[2].text(), b"a c");

    let list_column = read("([] sc:1 2 3; nsc:(1 2; 3 4; 5 6 7))");
    assert_eq!(list_column.count(), 3);
    let nsc = list_column.values().objects().nth(1).unwrap();
    assert_eq!(nsc.objects().nth(2).unwrap().items::<i64>().collect::<Vec<_>>(), [5, 6, 7]);

    let empty = read("([] name:`symbol$(); iq:`int$())");
    assert_eq!(empty.count(), 0);
    assert_eq!(empty.values().objects().nth(1).unwrap().ty(), Type::Int);
    let none = response(&[0x62, 0, 0x63, 0x0B, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
    let none = read_message(&none).unwrap();
    assert_eq!(none.count(), 0);
    assert_eq!(none.keys().count(), 0);

    let keyed = read("([k: 1 2 3] v: `a`b`c)");
    assert_eq!(keyed.ty(), Type::Dict);
    assert_eq!(keyed.count(), 3);
    assert_eq!(keyed.keys().ty(), Type::Table);
    let k = keyed.keys().values().objects().next().unwrap();
    assert_eq!(k.items::<i64>().collect::<Vec<_>>(), [1, 2, 3]);
    assert_eq!(symbols_of(&keyed.values().keys()), ["v"]);
    assert_eq!(keyed.values().count(), 3);
    assert_eq!(symbols_of(&keyed.values().values().objects().next().unwrap()), ["a", "b", "c"]);

    let mut parted = object("flip `abc`def!(1 2 3; 4 5 6)");
    parted[1] = Attribute::Parted as u8;
    assert_eq!(read_message(&response(&parted)).unwrap().attribute(), Attribute::Parted);
}

#[test]
fn functions() {
    assert_eq!(read("{x+y}").ty(), Type::Lambda);
    assert_eq!(read("{x+y}").text(), b"{x+y}");
    assert_eq!(read("{x+y}").objects().len(), 1);
    assert!(read("xbar").text().starts_with(b"k){"));
    let projection = read("{x+y}[3]");
    assert_eq!(projection.ty(), Type::Projection);
    assert_eq!(projection.count(), 2);
    assert_eq!(projection.objects().next().unwrap().text(), b"{x+y}");
    assert_eq!(projection.objects().nth(1).unwrap().at::<i64>(0), 3);
    assert_eq!(read("not").ty(), Type::Unary);
    assert_eq!(read("not").at::<u8>(0), 0x0f);
    assert_eq!(read("and").ty(), Type::Binary);
    assert_eq!(read("and").at::<u8>(0), 5);
    assert_eq!(read("any").ty(), Type::Composition);
    assert_eq!(read("any").objects().nth(1).unwrap().ty(), Type::Projection);
    assert_eq!(read("save").ty(), Type::Each);
    assert_eq!(read("save").objects().next().unwrap().ty(), Type::Lambda);
    assert_eq!(read("raze").ty(), Type::Over);
    assert_eq!(read("raze").objects().next().unwrap().at::<u8>(0), 0x0c);
    assert_eq!(read("sums").ty(), Type::Scan);
    assert_eq!(read("prev").ty(), Type::EachPrior);
    for (byte, ty) in [(0x6E, Type::EachRight), (0x6F, Type::EachLeft)] {
        let bytes = response(&[byte, 0x66, 0x00]);
        assert_eq!(read_message(&bytes).unwrap().ty(), ty);
        assert_eq!(read_message(&bytes).unwrap().objects().next().unwrap().ty(), Type::Binary);
    }
    assert_eq!(read_message(&response(&[0x67, 0x01])).unwrap().ty(), Type::Ternary);
    // an iterator that isn't the last of a list
    let bytes = response(&[0, 0, 2, 0, 0, 0, 0x6B, 0x66, 0x0C, 0xF9, 1, 0, 0, 0, 0, 0, 0, 0]);
    let read_ = read_message(&bytes).unwrap();
    assert_eq!(read_.objects().next().unwrap().ty(), Type::Over);
    assert_eq!(read_.objects().nth(1).unwrap().at::<i64>(0), 1);
}

/// The writer gives the bytes of q
#[test]
fn writes_as_q() {
    fn expect<R: Written>(expression: &str, write: impl FnOnce(&mut Writer<'_>) -> R) {
        assert_eq!(hex_of(&written(write)), hex_of(&object(expression)), "{expression}");
    }
    expect("1", |w| w.atom(Type::Long, 1i64));
    expect("1i", |w| w.atom(Type::Int, 1i32));
    expect("-234h", |w| w.atom(Type::Short, -234i16));
    expect("1b", |w| w.atom(Type::Boolean, true));
    expect("0x2a", |w| w.atom(Type::Byte, 0x2au8));
    expect("3.234", |w| w.atom(Type::Float, 3.234f64));
    expect("5.5e", |w| w.atom(Type::Real, 5.5f32));
    expect(r#""0""#, |w| w.atom(Type::Char, b'0'));
    expect("2000.01.04D05:36:57.600", |w| w.atom(Type::Timestamp, 279417600000000i64));
    expect("2001.01m", |w| w.atom(Type::Month, 12i32));
    expect("2001.01.01", |w| w.atom(Type::Date, 366i32));
    expect("2000.01.04T05:36:57.600", |w| w.atom(Type::Datetime, 3.234f64));
    expect("0D05:36:57.600", |w| w.atom(Type::Timespan, 20217600000000i64));
    expect("12:01", |w| w.atom(Type::Minute, 721i32));
    expect("12:05:00", |w| w.atom(Type::Second, 43500i32));
    expect("12:04:59.123", |w| w.atom(Type::Time, 43499123i32));
    expect("0Nh", |w| w.atom(Type::Short, i16::MIN));
    expect("0Nj", |w| w.atom(Type::Long, NULL_LONG));
    expect("0Ne", |w| w.atom(Type::Real, f32::NAN));
    expect("0n", |w| w.atom(Type::Float, f64::NAN));
    expect(r#""G"$"8c680a01-5a49-5aab-5a65-d4bfddb6a661""#, |w| {
        let guid: [u8; 16] = unhex("8C680A015A495AAB5A65D4BFDDB6A661").try_into().unwrap();
        w.atom(Type::Guid, guid)
    });
    expect("`abc", |w| w.symbol("abc"));
    expect("`", |w| w.symbol(""));
    expect(r#""abc""#, |w| w.chars("abc"));
    expect(r#""""#, |w| w.chars(""));
    expect("1+`", |w| w.error("type"));

    expect("(0b;1b;0b)", |w| {
        w.vector(Type::Boolean, 3, Attribute::None)?.copy_from_slice(&[0, 1, 0]);
        Ok(())
    });
    expect("1 2 3", |w| {
        w.vector(Type::Long, 3, Attribute::None)?.copy_from_slice(bytes_of(&[1i64, 2, 3]));
        Ok(())
    });
    expect("(5.5e; 0Ne)", |w| {
        w.vector(Type::Real, 2, Attribute::None)?.copy_from_slice(bytes_of(&[5.5f32, f32::NAN]));
        Ok(())
    });
    expect("2000.01.04D05:36:57.600 0Np", |w| {
        let times = [279417600000000i64, NULL_LONG];
        w.vector(Type::Timestamp, 2, Attribute::None)?.copy_from_slice(bytes_of(&times));
        Ok(())
    });
    expect("`the`quick`brown`fox", |w| {
        w.symbols(4, Attribute::None)?;
        for symbol in ["the", "quick", "brown", "fox"] {
            w.symbol_item(symbol);
        }
        Ok(())
    });
    expect("``", |w| {
        w.symbols(2, Attribute::None)?;
        w.symbol_item("");
        w.symbol_item("");
        Ok(())
    });
    expect("()", |w| w.list(0));
    expect(r#"(1;`bcd;"0bc";5.5e)"#, |w| {
        w.list(4)?;
        w.atom(Type::Long, 1i64);
        w.symbol("bcd");
        w.chars("0bc")?;
        w.atom(Type::Real, 5.5f32);
        Ok(())
    });
    expect("1 2!`abc`cdefgh", |w| {
        w.dict();
        w.vector(Type::Long, 2, Attribute::None)?.copy_from_slice(bytes_of(&[1i64, 2]));
        w.symbols(2, Attribute::None)?;
        w.symbol_item("abc");
        w.symbol_item("cdefgh");
        Ok(())
    });
    expect("flip `name`iq!(`Dent`Beeblebrox`Prefect;98 42 126)", |w| {
        w.table();
        w.symbols(2, Attribute::None)?;
        w.symbol_item("name");
        w.symbol_item("iq");
        w.list(2)?;
        w.symbols(3, Attribute::None)?;
        for name in ["Dent", "Beeblebrox", "Prefect"] {
            w.symbol_item(name);
        }
        w.vector(Type::Long, 3, Attribute::None)?.copy_from_slice(bytes_of(&[98i64, 42, 126]));
        Ok(())
    });
    expect("([k: 1 2 3] v: `a`b`c)", |w| {
        w.dict();
        w.table();
        w.symbols(1, Attribute::None)?;
        w.symbol_item("k");
        w.list(1)?;
        w.vector(Type::Long, 3, Attribute::None)?.copy_from_slice(bytes_of(&[1i64, 2, 3]));
        w.table();
        w.symbols(1, Attribute::None)?;
        w.symbol_item("v");
        w.list(1)?;
        w.symbols(3, Attribute::None)?;
        for value in ["a", "b", "c"] {
            w.symbol_item(value);
        }
        Ok(())
    });
}

/// Headers, several messages in one vector, attributes, symbols cut at a '\0', what the writer refuses
#[test]
fn writer() -> Result<(), IpcError> {
    let mut out = b"x".to_vec();
    let mut writer = Writer::new(&mut out);
    writer.begin(MessageType::Sync);
    writer.symbol(b"ab\0cd");
    writer.end()?;
    writer.begin(MessageType::Async);
    writer.symbols(1, Attribute::Unique)?;
    writer.symbol_item(b"e\0f");
    writer.end()?;
    writer.begin(MessageType::Response);
    writer.error(b"no\0");
    writer.end()?;
    drop(writer);
    let three = concat!(
        "78",
        "010100000C000000F5616200",
        "01000000100000000B02010000006500",
        "010200000C000000806E6F00"
    );
    assert_eq!(hex_of(&out), three); // x, `ab, `u#enlist `e, 'no

    let mut writer = Writer::new(&mut out);
    writer.begin(MessageType::Async);
    let sorted = writer.vector(Type::Int, 2, Attribute::Sorted)?;
    sorted[0] = 7;
    let items = sorted.as_ptr();
    writer.end()?;
    drop(writer);
    assert_eq!(items, out[out.len() - 8..].as_ptr());
    assert_eq!(
        hex_of(&out[out.len() - 22..]),
        concat!("0100000016000000", "060102000000", "0700000000000000")
    );

    // a message begun and not ended is taken away; one that is ended stays
    let mut writer = Writer::new(&mut out);
    writer.begin(MessageType::Async);
    writer.symbol("a");
    drop(writer);
    assert_eq!(out.len(), 1 + 12 + 16 + 12 + 22);
    assert!(hex_of(&out).starts_with(three));

    // the items of a vector are zeros, though written before
    let mut reused = Vec::new();
    let mut writer = Writer::new(&mut reused);
    writer.begin(MessageType::Async);
    writer.vector(Type::Long, 4, Attribute::None)?.fill(0xFF);
    writer.end()?;
    drop(writer);
    assert_eq!(reused.len(), 46);
    reused.clear();
    let mut writer = Writer::new(&mut reused);
    writer.begin(MessageType::Async);
    assert_eq!(writer.vector(Type::Long, 4, Attribute::None)?, [0; 32]);
    writer.end()?;
    drop(writer);

    // a message that fits in the capacity of the vector grows it within, though twice what is written doesn't fit
    let mut small = Vec::with_capacity(1000);
    let capacity = small.capacity();
    let mut writer = Writer::new(&mut small);
    writer.begin(MessageType::Async);
    writer.vector(Type::Byte, 594, Attribute::None)?;
    writer.vector(Type::Byte, capacity - 614, Attribute::None)?;
    writer.end()?;
    drop(writer);
    assert_eq!(small.len(), capacity);
    assert_eq!(small.capacity(), capacity);
    Ok(())
}

#[test]
fn counts_of_more_than_2_gib() {
    let mut out = Vec::new();
    let mut writer = Writer::new(&mut out);
    writer.begin(MessageType::Async);
    let too_many = "q IPC: a count of 2147483648, more than 2^31 - 1";
    assert_eq!(writer.list(1 << 31).unwrap_err().to_string(), too_many);
    assert_eq!(writer.symbols(1 << 31, Attribute::None).unwrap_err().to_string(), too_many);
    assert_eq!(writer.vector(Type::Long, 1 << 31, Attribute::None).unwrap_err().to_string(), too_many);
    writer.list(i32::MAX as usize).unwrap();
    writer.end().unwrap();
    drop(writer);
    assert_eq!(hex_of(&out), "010000000E0000000000FFFFFF7F");
}

#[test]
#[should_panic(expected = "q IPC: type 7 has 8 bytes, not 4")]
fn an_atom_of_another_width() {
    Writer::new(&mut Vec::new()).atom(Type::Long, 1i32);
}

#[test]
#[should_panic(expected = "q IPC: type 11 has 0 bytes, not 1")]
fn a_symbol_atom_of_a_width() {
    Writer::new(&mut Vec::new()).atom(Type::Symbol, b'x');
}

#[test]
#[should_panic(expected = "q IPC: type 0 has 0 bytes, not 0")]
fn an_atom_without_a_width() {
    Writer::new(&mut Vec::new()).atom(Type::List, ());
}

#[test]
#[should_panic(expected = "q IPC: type 11 has 0 bytes, not 0")]
fn a_vector_of_symbols_of_a_width() {
    let _ = Writer::new(&mut Vec::new()).vector(Type::Symbol, 1, Attribute::None);
}

#[test]
#[should_panic(expected = "q IPC: type 0 has 0 bytes, not 0")]
fn a_vector_of_a_list() {
    let _ = Writer::new(&mut Vec::new()).vector(Type::List, 1, Attribute::None);
}

#[test]
#[should_panic(expected = "q IPC: an item of 4 bytes of an object of type 7 whose items have 8")]
fn an_item_of_another_width() {
    read("1 2 3").at::<i32>(0);
}

#[test]
#[should_panic(expected = "q IPC: an item of 8 bytes of an object of type 6 whose items have 4")]
fn items_of_another_width() {
    let _ = read("(1i;2i;3i)").items::<i64>();
}

#[test]
#[should_panic(expected = "q IPC: an item of 1 bytes of an object of type 11 whose items have 0")]
fn an_item_of_a_symbol() {
    read("`abc").at::<u8>(0);
}

#[test]
#[should_panic]
fn an_item_past_the_end() {
    read("1 2 3").at::<i64>(3);
}

#[test]
#[should_panic(expected = "q IPC: keys of an object of type 0, not of a dict or a table")]
fn keys_of_a_list() {
    read("(1;2h;3.234;\"4\")").keys();
}

#[test]
#[should_panic(expected = "q IPC: keys of an object of type 7, not of a dict or a table")]
fn values_of_a_vector() {
    read("1 2 3").values();
}

/// The compressed examples expand to the objects written, and those compress to the bytes of q
#[test]
fn compresses_as_q() {
    for (expression, hex) in COMPRESSED {
        let mut plain = Vec::new();
        let mut writer = Writer::new(&mut plain);
        writer.begin(MessageType::Async);
        write_expanded(&mut writer, expression).unwrap();
        writer.end().unwrap();
        drop(writer);
        let mut compressed = Vec::new();
        assert!(compress(&plain, &mut compressed), "{expression}");
        assert_eq!(hex_of(&compressed[HEADER_SIZE..]), hex, "{expression}");
        assert_eq!(hex_of(&compressed[..4]), "01000100");
        let header = read_header(&compressed).unwrap();
        assert_eq!(header.size as usize, compressed.len());
        assert!(header.compressed);

        let from_q = message(&unhex(hex), MessageType::Async, true);
        let mut expanded = b"reused".to_vec();
        uncompress(&from_q, &mut expanded, plain.len()).unwrap();
        assert_eq!(hex_of(&expanded), hex_of(&plain), "{expression}");
        assert_eq!(read_message(&expanded).unwrap().bytes().len(), plain.len() - HEADER_SIZE);
    }
}

/// The last 2 bytes are never copied, as in q: "xy" at the end is written as it is, though "xy" came before
#[test]
fn compresses_the_end_as_q() {
    let text = "xy".repeat(1500) + "zxy";
    let plain = message(&written(|w| w.chars(&text)), MessageType::Async, false);
    let mut compressed = Vec::new();
    assert!(compress(&plain, &mut compressed));
    assert_eq!(&compressed[compressed.len() - 2..], b"xy");
    let mut expanded = Vec::new();
    uncompress(&compressed, &mut expanded, plain.len()).unwrap();
    assert!(expanded == plain);
    // without its last byte, written as it is
    let mut cut = compressed[..compressed.len() - 1].to_vec();
    let size = cut.len() as u32;
    cut[4..8].copy_from_slice(&size.to_le_bytes());
    let error = uncompress(&cut, &mut expanded, plain.len()).unwrap_err();
    assert_eq!(error.to_string(), "q IPC: a compressed message that ends early");
}

/// 8 parts of 2 bytes and the flag byte of the next block: q stops when the output has less room left for a block,
/// even when the message would end in it. These messages end in their second block, which starts at 21 bytes.
#[test]
fn a_block_needs_room_for_17_bytes() {
    let edge = |zeros: usize| {
        let mut chars: Vec<u8> = (1..=8).collect();
        chars.resize(8 + zeros, 0);
        response(&written(|w| w.chars(&chars)))
    };
    let mut out = Vec::new();
    for zeros in [52, 53] {
        // 74 and 75 bytes, compressed in 37 at most: room for 16
        assert!(!compress(&edge(zeros), &mut out), "{zeros}");
        assert_eq!(out, b"");
    }
    let plain = edge(54); // 76 bytes: room for 17
    assert!(compress(&plain, &mut out));
    assert_eq!(out.len(), 32);
    let mut expanded = Vec::new();
    uncompress(&out, &mut expanded, plain.len()).unwrap();
    assert_eq!(expanded, plain);
}

/// What doesn't take half of its size or less is not compressed; the rest expands back to itself
#[test]
fn compresses_by_half() {
    let mut out = b"reused".to_vec();
    assert!(!compress(&response(&object("1 2 3")), &mut out));
    assert_eq!(out, b"");
    assert!(!compress(&[], &mut out));
    let mut state = 1u64;
    let noise: Vec<u8> = (0..4000)
        .map(|_| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (state >> 56) as u8
        })
        .collect();
    out = b"reused".to_vec();
    assert!(!compress(&response(&written(|w| w.chars(&noise))), &mut out));
    assert_eq!(out, b"");

    const ROWS: usize = 5000;
    let mut plain = Vec::new();
    let mut writer = Writer::new(&mut plain);
    writer.begin(MessageType::Sync);
    writer.table();
    writer.symbols(3, Attribute::None).unwrap();
    for name in ["time", "sym", "price"] {
        writer.symbol_item(name);
    }
    writer.list(3).unwrap();
    let times: Vec<i64> = (0..ROWS as i64).map(|i| 851558400000000000 + i * 1237).collect();
    writer.vector(Type::Timestamp, ROWS, Attribute::None).unwrap().copy_from_slice(bytes_of(&times));
    writer.symbols(ROWS, Attribute::None).unwrap();
    for i in 0..ROWS {
        writer.symbol_item(["AAPL", "MSFT", "IBM"][i % 3]);
    }
    let prices: Vec<f64> = (0..ROWS).map(|i| 100.0 + (i % 17) as f64 * 0.25).collect();
    writer.vector(Type::Float, ROWS, Attribute::None).unwrap().copy_from_slice(bytes_of(&prices));
    writer.end().unwrap();
    drop(writer);
    assert!(compress(&plain, &mut out));
    assert!(out.len() <= plain.len() / 2);
    assert_eq!(read_header(&out).unwrap().ty, MessageType::Sync);
    let mut expanded = Vec::new();
    uncompress(&out, &mut expanded, plain.len()).unwrap();
    assert!(expanded == plain);
    assert_eq!(read_message(&expanded).unwrap().count(), ROWS as u32);
    assert!(uncompress(&out, &mut expanded, plain.len() - 1).is_err());
}

/// A compressed message that isn't q's is refused: cut, copies before its start or past its end, too large
#[test]
fn uncompress_errors() {
    let error = |bytes: &[u8], max_size: usize| -> String {
        let mut out = Vec::new();
        uncompress(bytes, &mut out, max_size).err().map(|e| e.to_string()).unwrap_or_default()
    };
    let compressed = |object: &[u8]| message(object, MessageType::Async, true);
    let object = unhex(COMPRESSED[1].1);
    assert_eq!(error(&compressed(&object), 1 << 20), "");
    for size in 4..object.len() {
        // the short ones can't expand to 2031 bytes
        assert_ne!(error(&compressed(&object[..size]), 1 << 20), "", "{size}");
    }
    assert_eq!(
        error(&compressed(&object[..object.len() - 1]), 1 << 20),
        "q IPC: a compressed message that ends early"
    );
    assert_eq!(
        error(&compressed(&object), 2030),
        "q IPC: a compressed message that expands to 2031 bytes, more than 2030 or less than 10"
    );
    assert_eq!(error(&compressed(&object), 2031), "");
    let resized = |size: &str| compressed(&[unhex(size), object[4..].to_vec()].concat());
    assert_eq!(
        error(&resized("09000000"), 1 << 20),
        "q IPC: a compressed message that expands to 9 bytes, more than 1048576 or less than 10"
    );
    assert_eq!(
        error(&resized("FFFFFF7F"), 1 << 40),
        "q IPC: a compressed message of 63 bytes can't expand to 2147483647"
    );
    // a copy of 2 bytes and 255 more is 257 bytes of 2: q's bound, 129 bytes for each byte after the size
    let bound = |size: u32| compressed(&[size.to_le_bytes(), *b"\x01\x00\x00\x00"].concat());
    assert_eq!(
        error(&bound(8 + 4 * 129 + 1), 1 << 20),
        "q IPC: a compressed message of 16 bytes can't expand to 525"
    );
    assert_eq!(
        error(&bound(8 + 4 * 129), 1 << 20),
        "q IPC: a compressed message that copies bytes it hasn't written"
    );
    assert_eq!(
        error(&resized("00000080"), 1 << 40),
        "q IPC: a compressed message that expands to 2147483648 bytes, more than 2147483647 or less than 10"
    );
    // a copy first: no pair to copy yet
    assert_eq!(
        error(&compressed(&unhex(concat!("20000000", "01", "0000"))), 1 << 20),
        "q IPC: a compressed message that copies bytes it hasn't written"
    );
    // 1 byte, then a copy of the pair that ends with the byte not written yet
    assert_eq!(
        error(&compressed(&unhex(concat!("20000000", "02", "0B", "0B00"))), 1 << 20),
        "q IPC: a compressed message that copies bytes it hasn't written"
    );
    // 2 bytes, then a copy of them and 255 more into 24
    assert_eq!(
        error(&compressed(&unhex(concat!("18000000", "04", "0B00", "0BFF"))), 1 << 20),
        "q IPC: a compressed message that writes past its size"
    );
    let mut out = Vec::new();
    uncompress(&compressed(&unhex(concat!("18000000", "04", "0B00", "0B0C"))), &mut out, 24).unwrap();
    assert_eq!(hex_of(&out), "01000000180000000B000B000B000B000B000B000B000B00");
    assert_eq!(error(&response(&object), 1 << 20), "q IPC: uncompress() of a message that isn't compressed");
    let mut longer = compressed(&object);
    longer.push(b'x');
    assert_eq!(error(&longer, 1 << 20), "q IPC: a message of 64 bytes whose header says 63");
    assert_eq!(error(b"x", 1 << 20), "q IPC: a header of 1 bytes");
}

/// Messages that aren't q's: each is refused with what is wrong
#[test]
fn read_errors() {
    for (expression, hex) in EXAMPLES {
        // cut anywhere, or longer
        let bytes = unhex(hex);
        for size in 2..bytes.len() {
            assert_ne!(read_error(&bytes[..size]), "", "{expression} cut at {size}");
        }
        let longer = [bytes.as_slice(), &[1]].concat();
        assert_eq!(read_error(&longer), "q IPC: 1 bytes after the object of a message", "{expression}");
    }
    let errors: [(&[u8], &str); 22] = [
        (b"\x07\x00\x02\x00\x00\x00\x01", "the message ends in an object of type 7"),
        (b"\x07\x00\xFF\xFF\xFF\xFF", "a count of -1 in an object of type 7"),
        (b"\x07\x00\x01\x00", "the message ends in an object of type 7"),
        (b"\x00\x00\x01\x00", "the message ends in an object of type 0"),
        (b"\x00\x00\x00\x00\x00\x80", "a count of -2147483648 in an object of type 0"),
        (b"\xF9\x01\x00\x00\x00", "the message ends in an object of type -7"),
        (b"\xF5\x61\x62", "the message ends in the text of an object of type -11"),
        (b"\x0B\x00\x02\x00\x00\x00\x61\x00\x62", "the message ends in the text of an object of type 11"),
        (b"\x80\x61", "the message ends in the text of an object of type -128"),
        (b"\x03\x00\x00\x00\x00\x00", "an object of type 3"),
        (b"\xFD\x00", "an object of type -3"),
        (b"\xEC\x00\x00\x00\x00", "an enumeration (type -20): value in q gives its symbols"),
        (b"\xB4\x00\x00\x00\x00", "an enumeration (type -76): value in q gives its symbols"),
        (b"\xB3\x00", "an object of type -77"),
        (b"\x14\x00\x00\x00\x00\x00", "an enumeration (type 20): value in q gives its symbols"),
        (b"\x4C\x00\x00\x00\x00\x00", "an enumeration (type 76): value in q gives its symbols"),
        (b"\x4D\x00\x00\x00\x00\x00", "an object of type 77"),
        (b"\x70\x00", "an object of type 112"),
        (b"\x7E\x00", "an object of type 126"),
        (b"\x64\x00\x07\x00\x00\x00\x00\x00", "a lambda of an object of type 7, not of its text"),
        (b"\x64\x00\xF6\x61", "a lambda of an object of type -10, not of its text"),
        (b"\x00\x00\x01\x00\x00\x00\x65", "the message ends in an object of type 101"),
    ];
    for (object, error) in errors {
        assert_eq!(read_error(object), format!("q IPC: {error}"), "{}", hex_of(object));
    }
    // attributes that q doesn't have
    assert_eq!(read_error(b"\x07\x05\x00\x00\x00\x00"), "q IPC: an attribute of 5 in an object of type 7");
    assert_eq!(read_error(b"\x00\xFF\x00\x00\x00\x00"), "q IPC: an attribute of 255 in an object of type 0");
    let mut table = object("flip `abc`def!(1 2 3; 4 5 6)");
    table[1] = 9;
    assert_eq!(read_error(&table), "q IPC: an attribute of 9 in an object of type 98");

    // The strings of a list, checked without a call of read() for each: ("a"; then the second), which ends after the
    // message, has a count below 0 or an attribute that q doesn't have; or ends with it, as a column of strings
    let a = b"\x00\x00\x02\x00\x00\x00\x0A\x00\x01\x00\x00\x00a";
    let list = |second: &[u8]| read_error(&[a.as_slice(), second].concat());
    assert_eq!(list(b"\x0A\x00\x03\x00\x00\x00bc"), "q IPC: the message ends in an object of type 10");
    assert_eq!(list(b"\x0A\x00\xFF\xFF\xFF\xFF"), "q IPC: a count of -1 in an object of type 10");
    assert_eq!(list(b"\x0A\x05\x02\x00\x00\x00bc"), "q IPC: an attribute of 5 in an object of type 10");
    assert_eq!(list(b"\x0A\x00\x02\x00\x00"), "q IPC: the message ends in an object of type 10");
    assert_eq!(list(b"\x0A\x04\x02\x00\x00\x00bc"), "");
    assert_eq!(list(b"\x0A\x00\x02\x00\x00\x00bc\x00"), "q IPC: 1 bytes after the object of a message");

    let table = |names: &[u8], columns: &[u8]| read_error(&[b"\x62\x00\x63", names, columns].concat());
    let ab = written(|w| {
        w.symbols(2, Attribute::None)?;
        w.symbol_item("a");
        w.symbol_item("b");
        Ok(())
    });
    let longs = |w: &mut Writer<'_>, count: usize| w.vector(Type::Long, count, Attribute::None).map(|_| ());
    let two_columns = written(|w| {
        w.list(2)?;
        longs(w, 2)?;
        longs(w, 2)
    });
    assert_eq!(table(&ab, &two_columns), "");
    assert_eq!(read_error(b"\x62\x00"), "q IPC: the message ends in an object of type 98");
    assert_eq!(
        read_error(b"\x62\x00\x07\x00\x00\x00\x00\x00"),
        "q IPC: a table of an object of type 7, not of a dict"
    );
    assert_eq!(
        table(&written(|w| longs(w, 2)), &two_columns),
        "q IPC: a table whose column names are an object of type 7"
    );
    let one_column = written(|w| {
        w.list(1)?;
        longs(w, 2)
    });
    assert_eq!(
        table(&written(|w| w.symbol("a")), &one_column),
        "q IPC: a table whose column names are an object of type -11"
    );
    assert_eq!(table(&ab, &written(|w| longs(w, 2))), "q IPC: a table whose columns are an object of type 7");
    assert_eq!(
        table(&ab, &written(|w| w.atom(Type::Long, 1i64))),
        "q IPC: a table whose columns are an object of type -7"
    );
    assert_eq!(table(&ab, &one_column), "q IPC: a table of 2 column names and 1 columns");
    let atom_column = written(|w| {
        w.list(2)?;
        longs(w, 2)?;
        w.atom(Type::Long, 1i64);
        Ok(())
    });
    assert_eq!(table(&ab, &atom_column), "q IPC: a table whose column 1 is an object of type -7");
    let dict_column = written(|w| {
        w.list(2)?;
        w.dict();
        longs(w, 2)?;
        longs(w, 2)?;
        longs(w, 2)
    });
    assert_eq!(table(&ab, &dict_column), "q IPC: a table whose column 0 is an object of type 99");
    let other_sizes = written(|w| {
        w.list(2)?;
        longs(w, 2)?;
        longs(w, 3)
    });
    assert_eq!(table(&ab, &other_sizes), "q IPC: a table of columns of 2 and 3 rows");
    let list_column = written(|w| {
        w.list(2)?;
        w.list(2)?;
        longs(w, 1)?;
        w.symbol("x");
        w.chars("ab")
    });
    assert_eq!(table(&ab, &list_column), "");

    let nested = |depth: u32| {
        written(|w| {
            for _ in 0..depth {
                w.list(1)?;
            }
            w.atom(Type::Long, i64::from(depth));
            Ok(())
        })
    };
    assert_eq!(read_error(&nested(MAX_DEPTH)), "");
    assert_eq!(read_error(&nested(MAX_DEPTH + 1)), "q IPC: objects nested deeper than 256");
    // A string too, which a list checks without a call of read()
    let nested_chars = |depth: u32| {
        written(|w| {
            for _ in 0..depth {
                w.list(1)?;
            }
            w.chars("ab")
        })
    };
    assert_eq!(read_error(&nested_chars(MAX_DEPTH)), "");
    assert_eq!(read_error(&nested_chars(MAX_DEPTH + 1)), "q IPC: objects nested deeper than 256");
    let deep = response(&nested(MAX_DEPTH));
    let mut read_ = read_message(&deep).unwrap();
    for _ in 0..MAX_DEPTH {
        read_ = read_.objects().next().unwrap();
    }
    assert_eq!(read_.at::<i64>(0), i64::from(MAX_DEPTH));
}

#[test]
fn headers() {
    let error = |bytes: &[u8]| read_header(bytes).err().map(|e| e.to_string()).unwrap_or_default();
    let one = message(&object("1"), MessageType::Sync, false);
    assert_eq!(error(&one), "");
    let header = read_header(&one).unwrap();
    assert_eq!(header.ty, MessageType::Sync);
    assert!(!header.compressed);
    assert_eq!(header.size, 17);
    assert_eq!(read_header(&response(&object("1"))).unwrap().ty, MessageType::Response);
    assert_eq!(
        read_header(&message(&object("1"), MessageType::Async, false)).unwrap().ty,
        MessageType::Async
    );
    let with = |at: usize, bytes: &[u8]| {
        let mut changed = one.clone();
        changed[at..at + bytes.len()].copy_from_slice(bytes);
        changed
    };
    assert_eq!(error(&one[..7]), "q IPC: a header of 7 bytes");
    assert_eq!(error(&with(0, &[0])), "q IPC: a message in big endian");
    assert_eq!(error(&with(0, &[2])), "q IPC: a message of byte order 2");
    assert_eq!(error(&with(1, &[3])), "q IPC: a message of type 3");
    assert_eq!(error(&with(2, &[2])), "q IPC: a message of compression 2");
    assert_eq!(error(&with(4, &unhex("00000080"))), "q IPC: a message of 2147483648 bytes, more than 2 GiB");
    assert_eq!(error(&with(4, &unhex("FFFFFF7F"))), "");
    assert_eq!(error(&with(4, &unhex("09000000"))), "q IPC: a message of 9 bytes, too short for an object");
    assert_eq!(error(&with(4, &unhex("0A000000"))), "");
    assert_eq!(
        error(&message(b"12", MessageType::Async, true)),
        "q IPC: a message of 10 bytes, too short for its size"
    );
    assert_eq!(
        error(&message(b"123", MessageType::Async, true)),
        "q IPC: a message of 11 bytes, too short for its size"
    );
    assert_eq!(error(&message(b"1234", MessageType::Async, true)), "");

    let message_error = |bytes: &[u8]| read_message(bytes).err().map(|e| e.to_string()).unwrap_or_default();
    assert_eq!(
        message_error(&[one.as_slice(), b"x"].concat()),
        "q IPC: a message of 18 bytes whose header says 17"
    );
    assert_eq!(message_error(&one[..16]), "q IPC: a message of 16 bytes whose header says 17");
    assert_eq!(message_error(&one[..7]), "q IPC: a header of 7 bytes");
    assert_eq!(
        message_error(&message(&object("1"), MessageType::Async, true)),
        "q IPC: a compressed message: uncompress() it first"
    );
}

/// A message of more than 2 GiB is refused at its end, and taken away
#[test]
#[cfg_attr(
    debug_assertions,
    ignore = "a debug build fills 2 GiB with zeros a byte at a time, 11 s: --release"
)]
fn a_message_of_more_than_2_gib() {
    let mut out = b"x".to_vec();
    let mut writer = Writer::new(&mut out);
    writer.begin(MessageType::Async);
    // 8 bytes of header, 6 of the vector's: a message of 2^31 bytes, one more than q takes
    writer.vector(Type::Byte, (1 << 31) - 14, Attribute::None).unwrap();
    let error = writer.end().unwrap_err();
    assert_eq!(error.to_string(), "q IPC: a message of 2147483648 bytes, more than 2 GiB");
    writer.begin(MessageType::Async);
    writer.symbol("a");
    writer.end().unwrap();
    drop(writer);
    assert_eq!(hex_of(&out), "78010000000B000000F56100");

    let mut writer = Writer::new(&mut out);
    writer.begin(MessageType::Async);
    writer.vector(Type::Byte, (1 << 31) - 15, Attribute::None).unwrap();
    writer.end().unwrap();
    drop(writer);
    assert_eq!(out.len(), 12 + i32::MAX as usize);
    assert_eq!(read_header(&out[12..]).unwrap().size, i32::MAX as u32);
}

/// Every accessor of an object and of the ones in it, which a checked message never makes panic
fn walk(object: &Object<'_>) -> usize {
    let mut seen = object.count() as usize + object.bytes().len() + object.data().len() + object.text().len();
    seen += object.symbols().map(<[u8]>::len).sum::<usize>();
    seen += object.attribute() as usize + usize::from(object.ty() as u8) + usize::from(object.is_atom());
    match object.ty().width() {
        8 if !object.data().is_empty() || object.count() == 0 => seen += object.items::<u64>().len(),
        4 if !object.data().is_empty() || object.count() == 0 => seen += object.items::<u32>().len(),
        _ => {}
    }
    for inner in object.objects() {
        seen += walk(&inner);
    }
    if matches!(object.ty(), Type::Dict | Type::SortedDict | Type::Table) {
        seen += walk(&object.keys()) + walk(&object.values());
    }
    seen
}

/// Any bytes give an object or an error, never a panic: the examples with each byte changed, and noise
#[test]
fn any_bytes() {
    let mut read = 0;
    for (_, hex) in EXAMPLES.iter().chain(&COMPRESSED) {
        let bytes = unhex(hex);
        for at in 0..bytes.len() {
            for value in [0, 1, 2, 4, 0x0B, 0x62, 0x63, 0x7F, 0x80, 0xF5, 0xFF, bytes[at] ^ 1] {
                let mut changed = bytes.clone();
                changed[at] = value;
                if let Ok(object) = read_message(&response(&changed)) {
                    walk(&object);
                    read += 1;
                }
            }
        }
    }
    assert!(read > 10_000, "{read}");
    let mut state = 7u64;
    for size in 0..20_000usize {
        let noise: Vec<u8> = (0..size % 64)
            .map(|_| {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                (state >> 56) as u8
            })
            .collect();
        if let Ok(object) = read_message(&response(&noise)) {
            walk(&object);
        }
        let mut out = Vec::new();
        let _ = uncompress(&message(&noise, MessageType::Async, true), &mut out, 1 << 16);
    }
}
