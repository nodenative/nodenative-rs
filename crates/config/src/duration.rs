//! Durations of the config: a number, with a fraction or not, and a unit: `100ms`, `1.5s`, `2m`.
//!
//! ```
//! use std::time::Duration;
//!
//! #[derive(serde::Deserialize)]
//! struct Params {
//!     #[serde(deserialize_with = "nodenative_config::duration::deserialize")]
//!     interval: Duration,
//! }
//! let config = nodenative_config::parse_yaml("interval: 1.5s", "a.yaml").unwrap();
//! assert_eq!(config.to::<Params>().unwrap().interval, Duration::from_millis(1500));
//! ```

use std::fmt;
use std::time::Duration;

use serde::de::{Deserializer, Error, Visitor};

const DAY: u128 = 86_400_000_000_000;

/// In nanoseconds. A month and a year are the averages of the Gregorian calendar.
const UNITS: [(&str, u128); 11] = [
    ("ns", 1),
    ("us", 1_000),
    ("µs", 1_000),
    ("ms", 1_000_000),
    ("s", 1_000_000_000),
    ("m", 60_000_000_000),
    ("h", 3_600_000_000_000),
    ("d", DAY),
    ("w", 7 * DAY),
    ("M", 2_629_746_000_000_000),
    ("Y", 31_556_952_000_000_000),
];

/// Reads a duration: `ns`, `us` (or `µs`), `ms`, `s`, `m` (minute), `h`, `d`, `w` (week), `M` (month), `Y` (year).
/// 0 needs no unit. Refuses one that is finer than a nanosecond, or longer than 2^63 of them (292 years).
pub fn parse(text: &str) -> Result<Duration, String> {
    let error = |what: &str| Err(format!("wrong duration {text}: {what}"));
    let end = text.find(|c: char| !c.is_ascii_digit() && c != '.').unwrap_or(text.len());
    let (number, unit) = text.split_at(end);
    let (whole, fraction) = number.split_once('.').unwrap_or((number, "0"));
    if (whole.is_empty() && !number.starts_with('.')) || fraction.is_empty() || fraction.contains('.') {
        return error("expected a number and a unit, e.g. 100ms, 1.5s, 2m, 1d");
    }
    if whole.len() > 19 {
        return error("too long");
    }
    if fraction.len() > 18 {
        return error("finer than a nanosecond");
    }
    let whole: u128 = if whole.is_empty() { 0 } else { whole.parse().expect("digits") };
    let scale = 10_u128.pow(fraction.len() as u32);
    let fraction: u128 = fraction.parse().expect("digits");
    let Some((_, nanoseconds)) = UNITS.iter().find(|(name, _)| *name == unit) else {
        if unit.is_empty() && whole == 0 && fraction == 0 {
            return Ok(Duration::ZERO);
        }
        return error("the units are ns, us, ms, s, m, h, d, w, M, Y");
    };
    if !(fraction * nanoseconds).is_multiple_of(scale) {
        return error("finer than a nanosecond");
    }
    match i64::try_from(whole * nanoseconds + fraction * nanoseconds / scale) {
        Ok(value) => Ok(Duration::from_nanos(value.unsigned_abs())),
        Err(_) => error("too long"),
    }
}

/// For `#[serde(deserialize_with = "...")]` on a [`Duration`]
pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
    struct Text;
    impl Visitor<'_> for Text {
        type Value = Duration;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a duration (100ms, 1.5s, 2m, 1d...)")
        }
        fn visit_str<E: Error>(self, text: &str) -> Result<Duration, E> {
            parse(text).map_err(E::custom)
        }
        fn visit_i64<E: Error>(self, value: i64) -> Result<Duration, E> {
            if value == 0 {
                Ok(Duration::ZERO)
            } else {
                Err(E::custom(format!("the duration {value} has no unit")))
            }
        }
    }
    deserializer.deserialize_any(Text)
}
