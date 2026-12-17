//! Pure subset of `packages/server/src/server/schedule/cron.ts`.
//!
//! `compute_next_run_at_utc`/`compute_next_run_at_every` are ported; the
//! timezone-aware path stays TS because it depends on `Intl.DateTimeFormat`
//! wall-clock parts (no Rust Intl in this workspace). `validate_schedule_cadence`
//! validates cron expression syntax only (timezone validity remains a TS seam).

use crate::cron_expression::parse_cron_expression;
use agents_js::js_date::{civil_from_days, js_date_to_iso};

fn start_of_next_minute_ms(after_ms: i64) -> i128 {
    // JS Date.UTC(y, m, d, h, min+1, 0, 0) on an integer-ms Date is equivalent to
    // floor-to-minute + 60_000. i128 so an `after_ms` near i64::MAX
    // cannot overflow before the JS-date range check rejects it.
    let minute_ms: i128 = 60_000;
    ((after_ms as i128).div_euclid(minute_ms) + 1) * minute_ms
}

fn read_utc_parts(ms: i128) -> (i64, i64, i64, i64, i64) {
    // (minute, hour, dayOfMonth, month1, dayOfWeek)
    let day_ms: i128 = 86_400_000;
    let days = ms.div_euclid(day_ms);
    let rem = ms.rem_euclid(day_ms);
    let hour = rem / 3_600_000;
    let minute = (rem % 3_600_000) / 60_000;
    let (y, m, d) = civil_from_days(days);
    let day_of_week = (days + 4).rem_euclid(7); // 1970-01-01 was Thu (4)
    let _ = y;
    (
        minute as i64,
        hour as i64,
        d as i64,
        m as i64,
        day_of_week as i64,
    )
}

pub fn compute_next_run_at_every(after_ms: i64, every_ms: i64) -> Option<String> {
    let next = (after_ms as i128) + (every_ms as i128);
    js_date_to_iso(next as f64)
}

pub fn compute_next_run_at_utc(expression: &str, after_ms: i64) -> Result<String, String> {
    let cron = parse_cron_expression(expression)?;
    let has_wildcard_day = cron.day_of_month.is_wildcard || cron.day_of_week.is_wildcard;
    let cursor = start_of_next_minute_ms(after_ms);
    let day_ms: i128 = 86_400_000;
    let first_day_start = cursor.div_euclid(day_ms) * day_ms;
    // Search a full 400-year Gregorian cycle (146097 days, plus
    // the starting day so the same date 400 years on is covered),
    // stepping by day and only scanning hour/minute on a matching
    // date. The previous 366-day minute scan missed every Feb 29
    // more than a year out — up to 8 years across a non-leap
    // century (2096 -> 2104), and 40 years for a leap day pinned
    // to one weekday (`0 0 29 2 */7`). Any feasible expression
    // fires within one cycle; only impossible dates (rejected by
    // validation, but still parseable from legacy records) scan
    // the whole horizon and error.
    for day_offset in 0..=146_097_i128 {
        let day_start = first_day_start + day_offset * day_ms;
        let (_minute, _hour, day_of_month, month, day_of_week) = read_utc_parts(day_start);
        let day_of_month_matches = cron.day_of_month.matches(day_of_month as f64);
        let day_of_week_matches = cron.day_of_week.matches(day_of_week as f64);
        let both_days_match = day_of_month_matches && day_of_week_matches;
        let either_day_matches = day_of_month_matches || day_of_week_matches;
        let day_matches = if has_wildcard_day {
            both_days_match
        } else {
            either_day_matches
        };
        if !cron.month.matches(month as f64) || !day_matches {
            continue;
        }
        for hour in 0..24_i128 {
            if !cron.hour.matches(hour as f64) {
                continue;
            }
            for minute in 0..60_i128 {
                if !cron.minute.matches(minute as f64) {
                    continue;
                }
                let candidate = day_start + hour * 3_600_000 + minute * 60_000;
                if candidate >= cursor {
                    return js_date_to_iso(candidate as f64)
                        .ok_or_else(|| "invalid date".to_string());
                }
            }
        }
    }
    Err(format!(
        "Unable to compute next run time for cron expression: {expression}"
    ))
}

pub fn validate_cron_expression_only(expression: &str) -> Option<String> {
    crate::cron_expression::validate_cron_expression(expression)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Epoch ms for a UTC date-time, via days-from-civil inverse
    /// of the values `read_utc_parts` reports (checked against
    /// known anchors in the assertions below).
    fn ms(year: i64, month: u32, day: u32, hour: i64, minute: i64) -> i64 {
        // Howard Hinnant's days_from_civil.
        let y = if month <= 2 { year - 1 } else { year };
        let era = y.div_euclid(400);
        let yoe = y - era * 400;
        let mp = ((month + 9) % 12) as i64;
        let doy = (153 * mp + 2) / 5 + day as i64 - 1;
        let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        let days = era * 146_097 + doe - 719_468;
        days * 86_400_000 + hour * 3_600_000 + minute * 60_000
    }

    #[test]
    fn feb29_beyond_one_year_and_across_non_leap_century() {
        // Anchor: 2026-01-01T00:00:00Z.
        assert_eq!(ms(2026, 1, 1, 0, 0), 1_767_225_600_000);
        // More than a year out (the old 366-day horizon missed it).
        assert_eq!(
            compute_next_run_at_utc("0 0 29 2 *", ms(2025, 3, 1, 0, 0)).unwrap(),
            "2028-02-29T00:00:00.000Z"
        );
        // Strictly after a leap day, across 2100 (not a leap
        // year): the next Feb 29 is 8 years later.
        assert_eq!(
            compute_next_run_at_utc("0 0 29 2 *", ms(2096, 2, 29, 0, 0)).unwrap(),
            "2104-02-29T00:00:00.000Z"
        );
        // Leap day pinned to Sunday via a wildcard-start DOW
        // (both day fields must match): 2088 -> 2128.
        assert_eq!(
            compute_next_run_at_utc("0 0 29 2 */7", ms(2088, 3, 1, 0, 0)).unwrap(),
            "2128-02-29T00:00:00.000Z"
        );
    }

    #[test]
    fn impossible_date_errors_and_either_day_rule_still_fires() {
        assert!(compute_next_run_at_utc("0 0 31 4 *", ms(2026, 1, 1, 0, 0)).is_err());
        // Both day fields restricted: either may match, so
        // April Mondays fire even though April 31 never occurs.
        // 2026-04-06 is the first Monday of April 2026.
        assert_eq!(
            compute_next_run_at_utc("0 0 31 4 1", ms(2026, 4, 1, 0, 0)).unwrap(),
            "2026-04-06T00:00:00.000Z"
        );
    }

    #[test]
    fn same_day_and_strictly_after_minute() {
        assert_eq!(
            compute_next_run_at_utc("30 9 * * *", ms(2026, 1, 1, 9, 29)).unwrap(),
            "2026-01-01T09:30:00.000Z"
        );
        // Exactly on a slot: strictly after, so tomorrow.
        assert_eq!(
            compute_next_run_at_utc("30 9 * * *", ms(2026, 1, 1, 9, 30)).unwrap(),
            "2026-01-02T09:30:00.000Z"
        );
        // Sub-minute `after` floors to the next minute.
        assert_eq!(
            compute_next_run_at_utc("30 9 * * *", ms(2026, 1, 1, 9, 29) + 59_999).unwrap(),
            "2026-01-01T09:30:00.000Z"
        );
    }
}
