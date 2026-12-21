use crate::{ConfigError, Kind};

/// The type of a plain text, as the core schema of YAML 1.2 says: null (`~`, `null`, empty), a boolean (only `true` and
/// `false`), an integer (also `0x` and `0o`), a number (also `.inf` and `.nan`), otherwise a text
pub fn scalar(text: &str) -> Result<Kind, ConfigError> {
    Ok(match text {
        "" | "~" | "null" | "Null" | "NULL" => Kind::Null,
        "true" | "True" | "TRUE" => Kind::Bool(true),
        "false" | "False" | "FALSE" => Kind::Bool(false),
        ".nan" | ".NaN" | ".NAN" => Kind::Float(f64::NAN),
        ".inf" | ".Inf" | ".INF" | "+.inf" | "+.Inf" | "+.INF" => Kind::Float(f64::INFINITY),
        "-.inf" | "-.Inf" | "-.INF" => Kind::Float(f64::NEG_INFINITY),
        _ => number(text)?.unwrap_or_else(|| Kind::String(text.into())),
    })
}

fn number(text: &str) -> Result<Option<Kind>, ConfigError> {
    let integer = |digits: &str, radix| {
        let value = i64::from_str_radix(digits, radix);
        value.map(|value| Some(Kind::Int(value))).map_err(|_| ConfigError::new("integer out of range"))
    };
    let digits = |text: &str, radix| !text.is_empty() && text.chars().all(|c| c.is_digit(radix));
    for (prefix, radix) in [("0x", 16), ("0o", 8)] {
        if let Some(rest) = text.strip_prefix(prefix).filter(|rest| digits(rest, radix)) {
            return integer(rest, radix);
        }
    }
    let unsigned = text.strip_prefix(['-', '+']).unwrap_or(text);
    if digits(unsigned, 10) {
        return integer(text, 10);
    }
    // f64::from_str also takes inf, infinity and nan, which are texts in YAML
    let is_number = unsigned.starts_with(|c: char| c.is_ascii_digit() || c == '.')
        && unsigned.chars().all(|c| c.is_ascii_digit() || matches!(c, '.' | 'e' | 'E' | '-' | '+'));
    Ok(text.parse().ok().filter(|_| is_number).map(Kind::Float))
}
