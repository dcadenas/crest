//! Time and duration parsing utilities for Crest (zero external crates).

/// Parse compact durations such as `250ms`, `30s`, `5m`, `2h`, `1d`, or bare milliseconds.
///
/// # Errors
///
/// Returns an error string if the duration format is invalid or non-positive.
pub fn parse_duration_ms(raw: &str) -> Result<i64, String> {
    let trimmed = raw.trim();
    let (digits, scale) = if let Some(rest) = trimmed.strip_suffix("ms") {
        (rest, 1_i64)
    } else if let Some(rest) = trimmed.strip_suffix('s') {
        (rest, 1_000_i64)
    } else if let Some(rest) = trimmed.strip_suffix('m') {
        (rest, 60_000_i64)
    } else if let Some(rest) = trimmed.strip_suffix('h') {
        (rest, 3_600_000_i64)
    } else if let Some(rest) = trimmed.strip_suffix('d') {
        (rest, 86_400_000_i64)
    } else {
        (trimmed, 1_i64)
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("invalid duration `{raw}`"));
    }
    let n = digits
        .parse::<i64>()
        .map_err(|_| format!("invalid duration `{raw}`"))?;
    n.checked_mul(scale)
        .filter(|v| *v > 0)
        .ok_or_else(|| format!("duration `{raw}` must be positive"))
}

/// Parse an RFC 3339 timestamp (`YYYY-MM-DDTHH:MM:SS[.frac](Z|+HH:MM|-HH:MM)`) into Unix epoch milliseconds.
///
/// # Errors
///
/// Returns an error string if the syntax, calendar date, time, or UTC offset is invalid.
pub fn parse_rfc3339_ms(raw: &str) -> Result<i64, String> {
    let s = raw.trim();
    let (date_part, rest) = s
        .split_once(['T', 't'])
        .ok_or_else(|| format!("invalid RFC3339 timestamp `{raw}`: missing `T` separator"))?;

    let (time_and_frac, offset_ms) = parse_rfc3339_offset(rest, raw)?;
    let (time_part, frac_ms) = match time_and_frac.split_once('.') {
        Some((t, frac)) => (t, parse_frac_ms(frac, raw)?),
        None => (time_and_frac, 0_i64),
    };

    let (year, month, day) = parse_date_parts(date_part, raw)?;
    let (hour, minute, second) = parse_time_parts(time_part, raw)?;

    let days = days_from_civil(year, month, day)?;
    let secs = days
        .checked_mul(86_400)
        .and_then(|d| d.checked_add(i64::from(hour) * 3_600))
        .and_then(|d| d.checked_add(i64::from(minute) * 60))
        .and_then(|d| d.checked_add(i64::from(second)))
        .ok_or_else(|| format!("timestamp `{raw}` overflowed"))?;
    let utc_ms = secs
        .checked_mul(1_000)
        .and_then(|m| m.checked_add(frac_ms))
        .and_then(|m| m.checked_sub(offset_ms))
        .ok_or_else(|| format!("timestamp `{raw}` overflowed"))?;
    Ok(utc_ms)
}

fn parse_rfc3339_offset<'a>(rest: &'a str, raw: &str) -> Result<(&'a str, i64), String> {
    if let Some(time_part) = rest.strip_suffix(['Z', 'z']) {
        return Ok((time_part, 0));
    }
    let sign_pos = rest
        .rfind(['+', '-'])
        .ok_or_else(|| format!("invalid RFC3339 timestamp `{raw}`: missing timezone offset"))?;
    let (time_part, off_str) = rest.split_at(sign_pos);
    let sign = if off_str.starts_with('+') {
        1_i64
    } else {
        -1_i64
    };
    let hhmm = &off_str[1..];
    let (hh_s, mm_s) = hhmm
        .split_once(':')
        .ok_or_else(|| format!("invalid RFC3339 offset `{off_str}` in `{raw}`"))?;
    if hh_s.len() != 2
        || mm_s.len() != 2
        || !hh_s.bytes().all(|b| b.is_ascii_digit())
        || !mm_s.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(format!("invalid RFC3339 offset `{off_str}` in `{raw}`"));
    }
    let hh: i64 = hh_s
        .parse()
        .map_err(|_| format!("invalid RFC3339 offset `{off_str}` in `{raw}`"))?;
    let mm: i64 = mm_s
        .parse()
        .map_err(|_| format!("invalid RFC3339 offset `{off_str}` in `{raw}`"))?;
    if hh > 23 || mm > 59 {
        return Err(format!(
            "out-of-range RFC3339 offset `{off_str}` in `{raw}`"
        ));
    }
    Ok((time_part, sign * (hh * 3_600 + mm * 60) * 1_000))
}

fn parse_frac_ms(frac: &str, raw: &str) -> Result<i64, String> {
    if frac.is_empty() || !frac.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("invalid fractional seconds in `{raw}`"));
    }
    let mut padded = [b'0'; 3];
    for (idx, byte) in frac.bytes().take(3).enumerate() {
        padded[idx] = byte;
    }
    let s = std::str::from_utf8(&padded).unwrap_or("000");
    s.parse::<i64>()
        .map_err(|_| format!("invalid fractional seconds in `{raw}`"))
}

fn parse_date_parts(date_part: &str, raw: &str) -> Result<(i64, u32, u32), String> {
    let mut parts = date_part.split('-');
    let (Some(y_s), Some(m_s), Some(d_s), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(format!("invalid RFC3339 date `{date_part}` in `{raw}`"));
    };
    if y_s.len() != 4
        || m_s.len() != 2
        || d_s.len() != 2
        || !y_s.bytes().all(|b| b.is_ascii_digit())
        || !m_s.bytes().all(|b| b.is_ascii_digit())
        || !d_s.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(format!("invalid RFC3339 date `{date_part}` in `{raw}`"));
    }
    let year: i64 = y_s
        .parse()
        .map_err(|_| format!("invalid RFC3339 year `{y_s}` in `{raw}`"))?;
    let month: u32 = m_s
        .parse()
        .map_err(|_| format!("invalid RFC3339 month `{m_s}` in `{raw}`"))?;
    let day: u32 = d_s
        .parse()
        .map_err(|_| format!("invalid RFC3339 day `{d_s}` in `{raw}`"))?;
    if !(1..=12).contains(&month) {
        return Err(format!("out-of-range RFC3339 month `{month}` in `{raw}`"));
    }
    let max_day = days_in_month(year, month);
    if day == 0 || day > max_day {
        return Err(format!("out-of-range RFC3339 day `{day}` in `{raw}`"));
    }
    Ok((year, month, day))
}

fn parse_time_parts(time_part: &str, raw: &str) -> Result<(u32, u32, u32), String> {
    let mut parts = time_part.split(':');
    let (Some(h_s), Some(m_s), Some(s_s), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(format!("invalid RFC3339 time `{time_part}` in `{raw}`"));
    };
    if h_s.len() != 2
        || m_s.len() != 2
        || s_s.len() != 2
        || !h_s.bytes().all(|b| b.is_ascii_digit())
        || !m_s.bytes().all(|b| b.is_ascii_digit())
        || !s_s.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(format!("invalid RFC3339 time `{time_part}` in `{raw}`"));
    }
    let hour: u32 = h_s
        .parse()
        .map_err(|_| format!("invalid RFC3339 hour `{h_s}` in `{raw}`"))?;
    let minute: u32 = m_s
        .parse()
        .map_err(|_| format!("invalid RFC3339 minute `{m_s}` in `{raw}`"))?;
    let second: u32 = s_s
        .parse()
        .map_err(|_| format!("invalid RFC3339 second `{s_s}` in `{raw}`"))?;
    if hour > 23 || minute > 59 || second > 59 {
        return Err(format!(
            "out-of-range RFC3339 time `{time_part}` in `{raw}`"
        ));
    }
    Ok((hour, minute, second))
}

const fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

const fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_year(year) => 29,
        2 => 28,
        _ => 0,
    }
}

/// Howard Hinnant civil-from-days inverse: days since 1970-01-01.
fn days_from_civil(year: i64, month: u32, day: u32) -> Result<i64, String> {
    let m = i64::from(month);
    let y = year - i64::from(m <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era.checked_mul(146_097)
        .and_then(|v| v.checked_add(doe))
        .and_then(|v| v.checked_sub(719_468))
        .ok_or_else(|| "calendar date overflowed".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_durations_and_rejects_bad_inputs() {
        assert_eq!(parse_duration_ms("250ms").expect("ms"), 250);
        assert_eq!(parse_duration_ms("30s").expect("s"), 30_000);
        assert_eq!(parse_duration_ms("15m").expect("m"), 900_000);
        assert_eq!(parse_duration_ms("2h").expect("h"), 7_200_000);
        assert_eq!(parse_duration_ms("1d").expect("d"), 86_400_000);
        assert_eq!(parse_duration_ms("500").expect("bare ms"), 500);
        assert!(parse_duration_ms("0s").is_err());
        assert!(parse_duration_ms("-5s").is_err());
        assert!(parse_duration_ms("10x").is_err());
        assert!(parse_duration_ms("").is_err());
    }

    #[test]
    fn parses_rfc3339_utc_offsets_fractionals_and_leap_days() {
        assert_eq!(parse_rfc3339_ms("1970-01-01T00:00:00Z").expect("epoch"), 0);
        assert_eq!(
            parse_rfc3339_ms("1970-01-01T00:00:01.250Z").expect("frac"),
            1_250
        );
        // 01:00:00+01:00 == 00:00:00Z
        assert_eq!(
            parse_rfc3339_ms("1970-01-01T01:00:00+01:00").expect("+01:00"),
            0
        );
        // 1969-12-31T21:00:00-03:00 == 1970-01-01T00:00:00Z
        assert_eq!(
            parse_rfc3339_ms("1969-12-31T21:00:00-03:00").expect("-03:00"),
            0
        );
        // Known leap day & non-leap century
        assert!(parse_rfc3339_ms("2024-02-29T12:00:00Z").is_ok());
        assert!(parse_rfc3339_ms("2000-02-29T12:00:00Z").is_ok());
        assert!(parse_rfc3339_ms("2025-02-29T12:00:00Z").is_err());
        assert!(parse_rfc3339_ms("2100-02-29T12:00:00Z").is_err());
        assert!(parse_rfc3339_ms("2026-08-12 20:00:00Z").is_err());
        assert!(parse_rfc3339_ms("2026-08-12T20:00:00").is_err());
        assert!(parse_rfc3339_ms("2026-08-12T25:00:00Z").is_err());
    }
}
