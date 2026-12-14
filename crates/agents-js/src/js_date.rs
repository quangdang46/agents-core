//! JS `Date.parse` (ISO subset) and `Date.prototype.toISOString` for the
//! ports that consume them (`provider-history-timestamps`, `agent-archive`).
//!
//! ponytail: full V8 `Date.parse` accepts legacy non-ISO shapes ("May 8
//! 2026", "05/08/2026") and treats a no-offset datetime as *local* time.
//! This port covers the ISO grammar the callers actually see (timestamps
//! produced by `toISOString`, provider replay strings) and reads no-offset
//! forms as UTC. Upgrade path: implement the V8 fallback grammar plus the
//! host timezone offset when a caller needs legacy strings.

use crate::js_text::js_trim;

pub const MAX_DATE_MS: i64 = 8_640_000_000_000_000;
const DAY_MS: i128 = 86_400_000;

/// Days from civil date (Howard Hinnant's algorithm), epoch 1970-01-01 = 0.
fn days_from_civil(y_in: i128, m: i128, d: i128) -> i128 {
    let y = if m <= 2 { y_in - 1 } else { y_in };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Inverse of [`days_from_civil`]: (year, month, day).
pub fn civil_from_days(z_in: i128) -> (i128, i128, i128) {
    let z = z_in + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// `new Date(ms).toISOString()`; `None` outside the JS Date range.
/// Fractional ms truncate toward zero first, as the JS constructor does.
pub fn js_date_to_iso(ms: f64) -> Option<String> {
    if !ms.is_finite() {
        return None;
    }
    let ms = ms.trunc();
    if ms > MAX_DATE_MS as f64 || ms < -(MAX_DATE_MS as f64) {
        return None;
    }
    let ms = ms as i128;
    let days = ms.div_euclid(DAY_MS);
    let rem = ms.rem_euclid(DAY_MS);
    let (year, month, day) = civil_from_days(days);
    let hour = rem / 3_600_000;
    let minute = (rem % 3_600_000) / 60_000;
    let second = (rem % 60_000) / 1000;
    let milli = rem % 1000;
    let year_str = if (0..=9999).contains(&year) {
        format!("{year:04}")
    } else if year > 9999 {
        format!("+{year:06}")
    } else {
        format!("-{:06}", -year)
    };
    Some(format!(
        "{year_str}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{milli:03}Z"
    ))
}

fn digits(bytes: &[u8], pos: &mut usize, min: usize, max: usize) -> Option<i128> {
    let start = *pos;
    let mut value: i128 = 0;
    while *pos < bytes.len() && bytes[*pos].is_ascii_digit() && *pos - start < max {
        value = value * 10 + (bytes[*pos] - b'0') as i128;
        *pos += 1;
    }
    if *pos - start < min {
        return None;
    }
    Some(value)
}

fn fixed2(bytes: &[u8], pos: &mut usize) -> Option<i128> {
    digits(bytes, pos, 2, 2)
}

/// `Date.parse` over the ISO subset described in the module docs.
/// Returns epoch milliseconds, or `None` when V8 would produce NaN.
pub fn js_date_parse(input: &str) -> Option<i64> {
    let s = js_trim(input);
    let bytes = s.as_bytes();
    let mut pos = 0usize;

    let mut sign: i128 = 1;
    let mut signed = false;
    if pos < bytes.len() && (bytes[pos] == b'+' || bytes[pos] == b'-') {
        signed = true;
        if bytes[pos] == b'-' {
            sign = -1;
        }
        pos += 1;
    }
    let year_start = pos;
    let year_digits = {
        let mut p = pos;
        while p < bytes.len() && bytes[p].is_ascii_digit() {
            p += 1;
        }
        p - pos
    };
    // JS Date years span at most 6 digits; more cannot be in range and
    // accumulating them would overflow i128 on hostile input.
    if !(4..=6).contains(&year_digits) {
        return None;
    }
    let mut year: i128 = 0;
    for &b in &bytes[pos..pos + year_digits] {
        year = year * 10 + (b - b'0') as i128;
    }
    pos += year_digits;
    year *= sign;

    // Year-only form: exactly 4 digits (or 6 when signed).
    if pos == bytes.len() {
        if !(year_digits == 4 || (signed && year_digits == 6)) {
            return None;
        }
        return ms_in_range(days_from_civil(year, 1, 1) * DAY_MS);
    }

    let mut month: i128 = 1;
    let mut day: i128 = 1;
    if bytes[pos] == b'-' {
        pos += 1;
        month = digits(bytes, &mut pos, 1, 2)?;
        if !(1..=12).contains(&month) {
            return None;
        }
        if pos < bytes.len() && bytes[pos] == b'-' {
            pos += 1;
            day = digits(bytes, &mut pos, 1, 2)?;
            if !(1..=31).contains(&day) {
                return None;
            }
        }
    }
    let _ = year_start;

    // Date-only: UTC midnight (the ISO rule V8 follows for padded forms).
    if pos == bytes.len() {
        return ms_in_range(days_from_civil(year, month, day) * DAY_MS);
    }

    // Separator: T/t, or a run of spaces/tabs.
    match bytes[pos] {
        b'T' | b't' => pos += 1,
        b' ' | b'\t' => {
            while pos < bytes.len() && (bytes[pos] == b' ' || bytes[pos] == b'\t') {
                pos += 1;
            }
        }
        _ => return None,
    }

    let hour = fixed2(bytes, &mut pos)?;
    let mut minute: i128 = 0;
    let mut second: i128 = 0;
    let mut milli: i128 = 0;
    if pos < bytes.len() && bytes[pos] == b':' {
        pos += 1;
        minute = fixed2(bytes, &mut pos)?;
        if minute > 59 {
            return None;
        }
        if pos < bytes.len() && bytes[pos] == b':' {
            pos += 1;
            second = fixed2(bytes, &mut pos)?;
            if second > 59 {
                return None;
            }
            if pos < bytes.len() && bytes[pos] == b'.' {
                pos += 1;
                let frac_start = pos;
                while pos < bytes.len() && bytes[pos].is_ascii_digit() {
                    pos += 1;
                }
                if pos == frac_start {
                    return None;
                }
                let mut frac: i128 = 0;
                for &b in bytes[frac_start..pos].iter().take(3) {
                    frac = frac * 10 + (b - b'0') as i128;
                }
                // Right-pad to milliseconds: ".5" -> 500, ".05" -> 050.
                let take = (pos - frac_start).min(3);
                milli = frac * 10i128.pow((3 - take) as u32);
            }
        }
    }

    // Zone: Z/z, ±HH:MM, ±HHMM, or absent (read as UTC; see module docs).
    let mut offset_ms: i128 = 0;
    if pos < bytes.len() {
        match bytes[pos] {
            b'Z' | b'z' => pos += 1,
            b'+' | b'-' => {
                let zone_sign: i128 = if bytes[pos] == b'-' { -1 } else { 1 };
                pos += 1;
                let oh = fixed2(bytes, &mut pos)?;
                if pos < bytes.len() && bytes[pos] == b':' {
                    pos += 1;
                }
                let om = fixed2(bytes, &mut pos)?;
                if oh > 23 || om > 59 {
                    return None;
                }
                offset_ms = zone_sign * (oh * 60 + om) * 60_000;
            }
            _ => return None,
        }
    }
    if pos != bytes.len() {
        return None;
    }

    let mut days = days_from_civil(year, month, day);
    let (h, mi, se) = if hour == 24 {
        if minute != 0 || second != 0 || milli != 0 {
            return None;
        }
        days += 1;
        (0, 0, 0)
    } else if hour > 24 {
        return None;
    } else {
        (hour, minute, second)
    };
    let total = days * DAY_MS + (h * 3600 + mi * 60 + se) * 1000 + milli - offset_ms;
    ms_in_range(total)
}

fn ms_in_range(ms: i128) -> Option<i64> {
    if ms < -(MAX_DATE_MS as i128) || ms > MAX_DATE_MS as i128 {
        return None;
    }
    Some(ms as i64)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn overlong_year_rejected() {
        assert_eq!(
            js_date_parse("340282366920938463463374607431768211456-01-01"),
            None
        );
        assert_eq!(js_date_parse("9999999-01-01"), None);
        assert!(js_date_parse("2026-01-01").is_some());
    }
}
