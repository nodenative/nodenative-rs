//! Times and durations in nanoseconds, as text: `2025-12-20T10:00:00.5Z`, `1.5s`

const SECOND: i128 = 1_000_000_000;
const DAY: i128 = 86_400 * SECOND;

/// From the largest: [`format_duration`] takes the first that shows the duration exactly. A month and a year are the
/// averages of the Gregorian calendar.
const UNITS: [(&str, i128); 10] = [
    ("Y", 31_556_952 * SECOND),
    ("M", 2_629_746 * SECOND),
    ("w", 7 * DAY),
    ("d", DAY),
    ("h", 3_600 * SECOND),
    ("m", 60 * SECOND),
    ("s", SECOND),
    ("ms", 1_000_000),
    ("us", 1_000),
    ("ns", 1),
];

/// The text that [`parse_duration`] reads back: the largest unit that shows the duration exactly with at most 9
/// decimals, e.g. `1.5s`, `100ms`, `-2d`, `0s`
pub fn format_duration(nanos: i64) -> String {
    if nanos == 0 {
        return "0s".into();
    }
    let sign = if nanos < 0 { "-" } else { "" };
    let value = i128::from(nanos).abs();
    for (name, unit) in UNITS {
        if value < unit {
            continue;
        }
        let whole = value / unit;
        let mut scale = 1;
        for decimals in 0..=9 {
            if (value * scale) % unit == 0 {
                if decimals == 0 {
                    return format!("{sign}{whole}{name}");
                }
                let fraction = value % unit * scale / unit;
                return format!("{sign}{whole}.{fraction:0decimals$}{name}");
            }
            scale *= 10;
        }
    }
    unreachable!("a nanosecond shows any duration")
}

/// Reads a duration in nanoseconds: a number, with a fraction or not, and a unit: `ns`, `us` (or `µs`), `ms`, `s`, `m`
/// (minute), `h`, `d`, `w` (week), `M` (month), `Y` (year), e.g. `100ms`, `1.5s`, `-2d`. 0 needs no unit. Refuses a
/// duration finer than a nanosecond, or beyond the range of an `i64`.
pub fn parse_duration(text: &str) -> Result<i64, String> {
    let error = |why: &str| Err(format!("duration {text}: {why}"));
    let (negative, rest) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
    let (whole, rest) = rest.split_at(digits);
    let (fraction, unit) = match rest.strip_prefix('.') {
        Some(rest) => {
            let decimals = rest.bytes().take_while(u8::is_ascii_digit).count();
            if decimals == 0 {
                return error("no digit after the point");
            }
            rest.split_at(decimals)
        }
        None => ("", rest),
    };
    if whole.is_empty() && fraction.is_empty() {
        return error("expected a number and a unit, e.g. 100ms, 1.5s, 2m, 1d");
    }
    if whole.trim_start_matches('0').len() > 19 {
        return error("too large");
    }
    if fraction.len() > 18 {
        return error("finer than a nanosecond");
    }
    let number =
        |digits: &str| digits.bytes().fold(0_i128, |value, digit| value * 10 + i128::from(digit - b'0'));
    let (whole, scale, fraction) = (number(whole), 10_i128.pow(fraction.len() as u32), number(fraction));
    let unit = if unit == "µs" { "us" } else { unit };
    let Some(&(_, nanos)) = UNITS.iter().find(|(name, _)| *name == unit) else {
        if unit.is_empty() && whole == 0 && fraction == 0 {
            return Ok(0);
        }
        return error(&if unit.is_empty() {
            "no unit: ns, us, ms, s, m, h, d, w, M, Y".into()
        } else {
            format!("unknown unit {unit}: ns, us, ms, s, m, h, d, w, M, Y")
        });
    };
    if (fraction * nanos) % scale != 0 {
        return error("finer than a nanosecond");
    }
    let value = whole * nanos + fraction * nanos / scale;
    match i64::try_from(value) {
        Ok(value) if negative => Ok(-value),
        Ok(value) => Ok(value),
        Err(_) => error("too large"),
    }
}

/// The date of a day since 1970-01-01: year, month, day (Howard Hinnant's `civil_from_days`)
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(month <= 2), month, day)
}

/// The day since 1970-01-01 of a date (`days_from_civil`)
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let yoe = year - era * 400;
    let mp = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// A time in nanoseconds since the Unix epoch, in UTC and ISO 8601, with the decimals it needs:
/// `2025-12-20T10:00:00Z`, `2025-12-20T10:00:00.5Z`, `2025-12-20T10:00:00.123456789Z`
pub fn format_timestamp(nanos: i64) -> String {
    let nanos = i128::from(nanos);
    let (year, month, day) = civil_from_days(nanos.div_euclid(DAY) as i64);
    let in_day = nanos.rem_euclid(DAY);
    let seconds = in_day / SECOND;
    let mut text = format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    );
    let mut fraction = in_day % SECOND;
    if fraction != 0 {
        let mut digits = 9;
        while fraction % 10 == 0 {
            fraction /= 10;
            digits -= 1;
        }
        text += &format!(".{fraction:0digits$}");
    }
    text + "Z"
}

/// Reads a time in UTC: `2025-12-20`, `2025-12-20T10:00`, `2025-12-20T10:00:00.5Z`, with a space or a `T` between the
/// date and the time, up to 9 decimals and a `Z` or not. Gives nanoseconds since the Unix epoch, from 1677 to 2262.
pub fn parse_timestamp(text: &str) -> Result<i64, String> {
    let error = |why: &str| format!("time {text}: {why}, e.g. 2025-12-20T10:00:00.123456789Z");
    let bytes = text.as_bytes();
    let mut at = 0;
    let number = |at: &mut usize, digits: usize| {
        let field = bytes.get(*at..*at + digits).filter(|field| field.iter().all(u8::is_ascii_digit));
        let field = field.ok_or_else(|| error("not a time"))?;
        *at += digits;
        Ok::<_, String>(field.iter().fold(0_i64, |value, digit| value * 10 + i64::from(digit - b'0')))
    };
    let expect = |at: &mut usize, c: u8| {
        if bytes.get(*at) != Some(&c) {
            return Err(error("not a time"));
        }
        *at += 1;
        Ok(())
    };
    let year = number(&mut at, 4)?;
    expect(&mut at, b'-')?;
    let month = number(&mut at, 2)?;
    expect(&mut at, b'-')?;
    let day = number(&mut at, 2)?;
    if !(1..=12).contains(&month) || day < 1 || day > days_in_month(year, month) {
        return Err(error("no such date"));
    }
    let (mut hour, mut minute, mut second, mut nanos) = (0, 0, 0, 0);
    if matches!(bytes.get(at), Some(b'T' | b' ')) {
        at += 1;
        hour = number(&mut at, 2)?;
        expect(&mut at, b':')?;
        minute = number(&mut at, 2)?;
        if bytes.get(at) == Some(&b':') {
            at += 1;
            second = number(&mut at, 2)?;
            if bytes.get(at) == Some(&b'.') {
                at += 1;
                let digits = bytes[at..].iter().take_while(|byte| byte.is_ascii_digit()).count();
                if digits == 0 {
                    return Err(error("no digit after the point"));
                }
                if digits > 9 {
                    return Err(error("finer than a nanosecond"));
                }
                nanos = number(&mut at, digits)? * 10_i64.pow(9 - digits as u32);
            }
        }
        if hour > 23 || minute > 59 || second > 59 {
            return Err(error("no such time of day"));
        }
    }
    if bytes.get(at) == Some(&b'Z') {
        at += 1;
    }
    if at != bytes.len() {
        return Err(error("not a time"));
    }
    let seconds = i128::from(days_from_civil(year, month, day)) * 86_400
        + i128::from(hour * 3_600 + minute * 60 + second);
    i64::try_from(seconds * SECOND + i128::from(nanos)).map_err(|_| error("beyond the range of an i64"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        for (nanos, text) in [
            (0, "0s"),
            (1, "1ns"),
            (1_500_000_000, "1.5s"),
            (100_000_000, "100ms"),
            (-2 * 86_400 * 1_000_000_000, "-2d"),
            (90 * 1_000_000_000, "1.5m"),
            (1_000_000_001, "1.000000001s"),
            (31_556_952_000_000_000, "1Y"),
            (2_629_746_000_000_000, "1M"),
            (7 * 86_400 * 1_000_000_000, "1w"),
            (1_500, "1.5us"),
            (i64::MAX, "9223372036.854775807s"),
            (-i64::MAX, "-9223372036.854775807s"),
        ] {
            assert_eq!(format_duration(nanos), text, "{nanos}");
            assert_eq!(parse_duration(text), Ok(nanos), "{text}");
        }
        assert_eq!(format_duration(i64::MIN), "-9223372036.854775808s");
        assert_eq!(parse_duration("0"), Ok(0));
        assert_eq!(parse_duration("2µs"), Ok(2_000));
        assert_eq!(parse_duration(".5s"), Ok(500_000_000));
        assert_eq!(parse_duration("9223372036854775807ns"), Ok(i64::MAX));
        assert_eq!(parse_duration("000000000000000000001s"), Ok(1_000_000_000));
        for (text, why) in [
            ("", "expected a number and a unit, e.g. 100ms, 1.5s, 2m, 1d"),
            ("s", "expected a number and a unit, e.g. 100ms, 1.5s, 2m, 1d"),
            ("1.s", "no digit after the point"),
            ("5", "no unit: ns, us, ms, s, m, h, d, w, M, Y"),
            ("5x", "unknown unit x: ns, us, ms, s, m, h, d, w, M, Y"),
            ("1.5ns", "finer than a nanosecond"),
            ("0.1234567890123456789s", "finer than a nanosecond"),
            ("9223372036854775808ns", "too large"),
            ("12345678901234567890ns", "too large"),
            ("300Y", "too large"),
        ] {
            assert_eq!(parse_duration(text), Err(format!("duration {text}: {why}")));
        }
    }

    #[test]
    fn timestamps() {
        for (nanos, text) in [
            (0, "1970-01-01T00:00:00Z"),
            (1_766_224_800_500_000_000, "2025-12-20T10:00:00.5Z"),
            (1_766_224_800_123_456_789, "2025-12-20T10:00:00.123456789Z"),
            (-1, "1969-12-31T23:59:59.999999999Z"),
            (951_782_400_000_000_000, "2000-02-29T00:00:00Z"),
            (i64::MIN, "1677-09-21T00:12:43.145224192Z"),
            (i64::MAX, "2262-04-11T23:47:16.854775807Z"),
        ] {
            assert_eq!(format_timestamp(nanos), text, "{nanos}");
            assert_eq!(parse_timestamp(text), Ok(nanos), "{text}");
        }
        assert_eq!(parse_timestamp("2025-12-20"), Ok(1_766_188_800_000_000_000));
        assert_eq!(parse_timestamp("2025-12-20 10:00"), Ok(1_766_224_800_000_000_000));
        for (text, why) in [
            ("yesterday", "not a time"),
            ("2025-12-20T10", "not a time"),
            ("2025-12-20T10:00Zx", "not a time"),
            ("2025-13-01", "no such date"),
            ("2025-02-29", "no such date"),
            ("2025-12-00", "no such date"),
            ("2025-12-20T24:00", "no such time of day"),
            ("2025-12-20T10:60", "no such time of day"),
            ("2025-12-20T10:00:60", "no such time of day"),
            ("2025-12-20T10:00:00.", "no digit after the point"),
            ("2025-12-20T10:00:00.1234567891", "finer than a nanosecond"),
            ("2263-01-01", "beyond the range of an i64"),
        ] {
            assert_eq!(
                parse_timestamp(text),
                Err(format!("time {text}: {why}, e.g. 2025-12-20T10:00:00.123456789Z"))
            );
        }
    }
}
