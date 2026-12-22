//! A strict JSON reader (RFC 8259) for the text forms of records: numbers stay text, read later in the type of their
//! field, and objects keep their keys in order.

use std::borrow::Cow;

use super::format_float;

/// Objects and arrays nested deeper are refused, before the stack runs out
const MAX_DEPTH: usize = 128;

/// A JSON value
#[derive(Debug, PartialEq)]
pub(crate) enum Value<'a> {
    Null,
    Bool(bool),
    /// Its text, a valid number
    Number(&'a str),
    Text(Cow<'a, str>),
    Array(Vec<Value<'a>>),
    Object(Vec<(Cow<'a, str>, Value<'a>)>),
}

/// A number, in the type that holds it exactly if there is one
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Number {
    Int(i64),
    UInt(u64),
    Float(f64),
}

impl Number {
    /// The number of a text that [`number_end`] accepted whole
    pub(crate) fn of(text: &str) -> Self {
        if !text.contains(['.', 'e', 'E']) {
            if let Ok(value) = text.parse() {
                return Self::Int(value);
            }
            if let Ok(value) = text.parse() {
                return Self::UInt(value);
            }
        }
        Self::Float(text.parse().expect("a JSON number"))
    }

    pub(crate) fn as_f64(self) -> f64 {
        match self {
            Self::Int(value) => value as f64,
            Self::UInt(value) => value as f64,
            Self::Float(value) => value,
        }
    }
}

impl Value<'_> {
    /// For errors: `null`, `a boolean`, `the text "x"`, `1.5`...
    pub(crate) fn describe(&self) -> String {
        match self {
            Self::Null => "null".into(),
            Self::Bool(_) => "a boolean".into(),
            Self::Number(text) => match Number::of(text) {
                Number::Int(value) => value.to_string(),
                Number::UInt(value) => value.to_string(),
                Number::Float(value) => format_float(value),
            },
            Self::Text(text) => format!("the text \"{text}\""),
            Self::Array(_) => "an array".into(),
            Self::Object(_) => "an object".into(),
        }
    }
}

/// Where a number that starts at `at` ends: `-?(0|[1-9][0-9]*)(.[0-9]+)?([eE][+-]?[0-9]+)?`. `None` if there is none.
pub(crate) fn number_end(bytes: &[u8], mut at: usize) -> Option<usize> {
    let digits =
        |at: usize| bytes.get(at..).map_or(0, |rest| rest.iter().take_while(|b| b.is_ascii_digit()).count());
    if bytes.get(at) == Some(&b'-') {
        at += 1;
    }
    match digits(at) {
        0 => return None,
        // A 0 is a number alone: 01 is 0, then 1
        _ if bytes[at] == b'0' => at += 1,
        n => at += n,
    }
    if bytes.get(at) == Some(&b'.') {
        let n = digits(at + 1);
        if n == 0 {
            return None;
        }
        at += 1 + n;
    }
    if matches!(bytes.get(at), Some(b'e' | b'E')) {
        at += 1;
        if matches!(bytes.get(at), Some(b'+' | b'-')) {
            at += 1;
        }
        let n = digits(at);
        if n == 0 {
            return None;
        }
        at += n;
    }
    Some(at)
}

/// Reads a whole JSON text. The error is `wrong JSON at <byte>: <why>`.
pub(crate) fn parse(text: &str) -> Result<Value<'_>, String> {
    let mut reader = Reader { text, bytes: text.as_bytes(), at: 0 };
    let value = reader.value(0)?;
    reader.space();
    if reader.at != reader.bytes.len() {
        return Err(reader.error("text after the value"));
    }
    Ok(value)
}

struct Reader<'a> {
    text: &'a str,
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn error(&self, why: &str) -> String {
        format!("wrong JSON at {}: {why}", self.at)
    }

    fn space(&mut self) {
        while matches!(self.bytes.get(self.at), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.at += 1;
        }
    }

    /// Skips the space, then `byte` if it is next
    fn eat(&mut self, byte: u8) -> bool {
        self.space();
        let next = self.bytes.get(self.at) == Some(&byte);
        self.at += usize::from(next);
        next
    }

    fn word(&mut self, word: &str, value: Value<'a>) -> Result<Value<'a>, String> {
        if !self.bytes[self.at..].starts_with(word.as_bytes()) {
            return Err(self.error("expected a value"));
        }
        self.at += word.len();
        Ok(value)
    }

    fn value(&mut self, depth: usize) -> Result<Value<'a>, String> {
        self.space();
        match self.bytes.get(self.at) {
            Some(b'{') => self.object(depth + 1),
            Some(b'[') => self.array(depth + 1),
            Some(b'"') => Ok(Value::Text(self.string()?)),
            Some(b't') => self.word("true", Value::Bool(true)),
            Some(b'f') => self.word("false", Value::Bool(false)),
            Some(b'n') => self.word("null", Value::Null),
            _ => {
                let end = number_end(self.bytes, self.at).ok_or_else(|| self.error("expected a value"))?;
                let number = &self.text[self.at..end];
                // As rapidjson: 1e999 is no double, and has no text to write back
                if Number::of(number).as_f64().is_infinite() {
                    return Err(self.error("a number too large for a double"));
                }
                self.at = end;
                Ok(Value::Number(number))
            }
        }
    }

    fn deeper(&self, depth: usize) -> Result<(), String> {
        if depth > MAX_DEPTH {
            return Err(self.error("nested deeper than 128"));
        }
        Ok(())
    }

    fn object(&mut self, depth: usize) -> Result<Value<'a>, String> {
        self.deeper(depth)?;
        self.at += 1;
        let mut members = Vec::new();
        if self.eat(b'}') {
            return Ok(Value::Object(members));
        }
        loop {
            self.space();
            if self.bytes.get(self.at) != Some(&b'"') {
                return Err(self.error("expected a name in quotes"));
            }
            let name = self.string()?;
            if !self.eat(b':') {
                return Err(self.error("expected : after the name"));
            }
            members.push((name, self.value(depth)?));
            if self.eat(b'}') {
                return Ok(Value::Object(members));
            }
            if !self.eat(b',') {
                return Err(self.error("expected , or }"));
            }
        }
    }

    fn array(&mut self, depth: usize) -> Result<Value<'a>, String> {
        self.deeper(depth)?;
        self.at += 1;
        let mut values = Vec::new();
        if self.eat(b']') {
            return Ok(Value::Array(values));
        }
        loop {
            values.push(self.value(depth)?);
            if self.eat(b']') {
                return Ok(Value::Array(values));
            }
            if !self.eat(b',') {
                return Err(self.error("expected , or ]"));
            }
        }
    }

    /// The text in quotes at `at`
    fn string(&mut self) -> Result<Cow<'a, str>, String> {
        self.at += 1;
        let start = self.at;
        let mut owned: Option<String> = None;
        loop {
            let Some(&byte) = self.bytes.get(self.at) else {
                return Err(self.error("a text without its end quote"));
            };
            match byte {
                b'"' => {
                    let text = match owned {
                        Some(owned) => Cow::Owned(owned),
                        None => Cow::Borrowed(&self.text[start..self.at]),
                    };
                    self.at += 1;
                    return Ok(text);
                }
                b'\\' => {
                    let owned = owned.get_or_insert_with(|| self.text[start..self.at].to_owned());
                    let escape = self.bytes.get(self.at + 1).copied();
                    self.at += 2;
                    let c = match escape {
                        Some(b'"') => '"',
                        Some(b'\\') => '\\',
                        Some(b'/') => '/',
                        Some(b'b') => '\u{8}',
                        Some(b'f') => '\u{c}',
                        Some(b'n') => '\n',
                        Some(b'r') => '\r',
                        Some(b't') => '\t',
                        Some(b'u') => {
                            let c = Self::hex(self.bytes, self.at)?;
                            self.at += 4;
                            self.unicode(c)?
                        }
                        _ => {
                            self.at -= 1;
                            return Err(self.error("wrong escape"));
                        }
                    };
                    owned.push(c);
                }
                0..0x20 => return Err(self.error("a control character in a text")),
                _ => {
                    // A whole character: the text is UTF-8
                    let c = self.text[self.at..].chars().next().expect("a character");
                    if let Some(owned) = &mut owned {
                        owned.push(c);
                    }
                    self.at += c.len_utf8();
                }
            }
        }
    }

    /// The 4 hex digits at `at`
    fn hex(bytes: &[u8], at: usize) -> Result<u32, String> {
        let digits = bytes.get(at..at + 4).and_then(|digits| std::str::from_utf8(digits).ok());
        digits
            .filter(|digits| digits.bytes().all(|b| b.is_ascii_hexdigit()))
            .map(|digits| u32::from_str_radix(digits, 16).expect("hex digits"))
            .ok_or_else(|| format!("wrong JSON at {at}: expected 4 hex digits"))
    }

    /// The character of `\uXXXX`, or of a pair of them for one above U+FFFF
    fn unicode(&mut self, high: u32) -> Result<char, String> {
        if !(0xD800..0xDC00).contains(&high) {
            return char::from_u32(high).ok_or_else(|| self.error("half of a surrogate pair"));
        }
        if !self.bytes[self.at..].starts_with(b"\\u") {
            return Err(self.error("half of a surrogate pair"));
        }
        let low = Self::hex(self.bytes, self.at + 2)?;
        if !(0xDC00..0xE000).contains(&low) {
            return Err(self.error("half of a surrogate pair"));
        }
        self.at += 6;
        Ok(char::from_u32(0x10000 + ((high - 0xD800) << 10) + (low - 0xDC00)).expect("a pair"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values() {
        let text = r#" {"a": [1, -2.5e3, true, false, null], "b": {}, "c": [], "d": "x\"\\\/\b\f\n\r\t\u00e9\ud83d\ude00y"} "#;
        let Value::Object(members) = parse(text).unwrap() else { panic!() };
        let names: Vec<&str> = members.iter().map(|(name, _)| &**name).collect();
        assert_eq!(names, ["a", "b", "c", "d"]);
        assert_eq!(
            members[0].1,
            Value::Array(vec![
                Value::Number("1"),
                Value::Number("-2.5e3"),
                Value::Bool(true),
                Value::Bool(false),
                Value::Null
            ])
        );
        assert_eq!(members[1].1, Value::Object(vec![]));
        assert_eq!(members[2].1, Value::Array(vec![]));
        assert_eq!(members[3].1, Value::Text("x\"\\/\u{8}\u{c}\n\r\té😀y".into()));
        assert!(matches!(parse(r#""plain é""#), Ok(Value::Text(Cow::Borrowed("plain é")))));
    }

    #[test]
    fn numbers() {
        for (text, number) in [
            ("0", Number::Int(0)),
            ("-7", Number::Int(-7)),
            ("18446744073709551615", Number::UInt(u64::MAX)),
            ("18446744073709551616", Number::Float(18446744073709551616.0)),
            ("1.5", Number::Float(1.5)),
            ("1E2", Number::Float(100.0)),
            ("1e-2", Number::Float(0.01)),
            ("-0.5e+1", Number::Float(-5.0)),
            ("1.7976931348623157e308", Number::Float(f64::MAX)),
            ("1e-400", Number::Float(0.0)),
        ] {
            assert_eq!(number_end(text.as_bytes(), 0), Some(text.len()), "{text}");
            assert_eq!(Number::of(text), number, "{text}");
        }
        for text in ["-", "01", "1.", ".5", "1e", "1e+", "+1", "inf", "nan", ""] {
            assert!(number_end(text.as_bytes(), 0).is_none_or(|end| end < text.len()), "{text}");
        }
    }

    #[test]
    fn errors() {
        for (text, error) in [
            ("", "wrong JSON at 0: expected a value"),
            ("{", "wrong JSON at 1: expected a name in quotes"),
            ("{\"a\" 1}", "wrong JSON at 5: expected : after the name"),
            ("{\"a\":1 \"b\"}", "wrong JSON at 7: expected , or }"),
            ("[1 2]", "wrong JSON at 3: expected , or ]"),
            ("[1,]", "wrong JSON at 3: expected a value"),
            ("{\"a\":1,}", "wrong JSON at 7: expected a name in quotes"),
            ("tru", "wrong JSON at 0: expected a value"),
            ("01", "wrong JSON at 1: text after the value"),
            ("[1, 1e309]", "wrong JSON at 4: a number too large for a double"),
            ("-1e309", "wrong JSON at 0: a number too large for a double"),
            ("1 2", "wrong JSON at 2: text after the value"),
            ("\"abc", "wrong JSON at 4: a text without its end quote"),
            ("\"a\tb\"", "wrong JSON at 2: a control character in a text"),
            ("\"\\x\"", "wrong JSON at 2: wrong escape"),
            ("\"\\u12\"", "wrong JSON at 3: expected 4 hex digits"),
            ("\"\\ud83d\"", "wrong JSON at 7: half of a surrogate pair"),
            ("\"\\ud83d\\u0041\"", "wrong JSON at 7: half of a surrogate pair"),
            ("\"\\ude00\"", "wrong JSON at 7: half of a surrogate pair"),
            ("// no comments\n1", "wrong JSON at 0: expected a value"),
        ] {
            assert_eq!(parse(text), Err(error.to_string()), "{text}");
        }
        let deep = "[".repeat(128) + &"]".repeat(128);
        assert!(parse(&deep).is_ok());
        let deeper = "[".repeat(129) + &"]".repeat(129);
        assert_eq!(parse(&deeper), Err("wrong JSON at 128: nested deeper than 128".to_string()));
    }
}
