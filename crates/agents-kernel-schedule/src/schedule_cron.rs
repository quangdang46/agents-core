//! Pure subset of `packages/server/src/server/schedule/cron.ts`.
//!
//! `compute_next_run_at_utc`/`compute_next_run_at_every` are ported; the
//! timezone-aware path stays TS because it depends on `Intl.DateTimeFormat`
//! wall-clock parts (no Rust Intl in this workspace). `validate_schedule_cadence`
//! validates cron expression syntax only (timezone validity remains a TS seam).

use crate::cron_expression::parse_cron_expression;
use agents_kernel_js::js_date::{civil_from_days, js_date_to_iso};

fn start_of_next_minute_ms(after_ms: i64) -> i64 {
    // JS Date.UTC(y, m, d, h, min+1, 0, 0) on an integer-ms Date is equivalent to
    // floor-to-minute + 60_000.
    let minute_ms: i64 = 60_000;
    (after_ms.div_euclid(minute_ms) + 1) * minute_ms
}

fn read_utc_parts(ms: i64) -> (i64, i64, i64, i64, i64) {
    // (minute, hour, dayOfMonth, month1, dayOfWeek)
    let day_ms: i64 = 86_400_000;
    let days = ms.div_euclid(day_ms);
    let rem = ms.rem_euclid(day_ms);
    let hour = rem / 3_600_000;
    let minute = (rem % 3_600_000) / 60_000;
    let (y, m, d) = civil_from_days(days as i128);
    let day_of_week = ((days + 4).rem_euclid(7)) as i64; // 1970-01-01 was Thu (4)
    let _ = y;
    (minute, hour, d as i64, m as i64, day_of_week)
}

pub fn compute_next_run_at_every(after_ms: i64, every_ms: i64) -> Option<String> {
    let next = (after_ms as i128) + (every_ms as i128);
    js_date_to_iso(next as f64)
}

pub fn compute_next_run_at_utc(expression: &str, after_ms: i64) -> Result<String, String> {
    let cron = parse_cron_expression(expression)?;
    let has_wildcard_day = cron.day_of_month.is_wildcard || cron.day_of_week.is_wildcard;
    let mut cursor = start_of_next_minute_ms(after_ms);
    let limit = 366_i64 * 24 * 60;
    for _ in 0..limit {
        let (minute, hour, day_of_month, month, day_of_week) = read_utc_parts(cursor);
        let day_of_month_matches = cron.day_of_month.matches(day_of_month as f64);
        let day_of_week_matches = cron.day_of_week.matches(day_of_week as f64);
        let both_days_match = day_of_month_matches && day_of_week_matches;
        let either_day_matches = day_of_month_matches || day_of_week_matches;
        let day_matches = if has_wildcard_day {
            both_days_match
        } else {
            either_day_matches
        };
        if cron.minute.matches(minute as f64)
            && cron.hour.matches(hour as f64)
            && cron.month.matches(month as f64)
            && day_matches
        {
            return js_date_to_iso(cursor as f64).ok_or_else(|| "invalid date".to_string());
        }
        cursor += 60_000;
    }
    Err(format!(
        "Unable to compute next run time for cron expression: {expression}"
    ))
}

pub fn validate_cron_expression_only(expression: &str) -> Option<String> {
    crate::cron_expression::validate_cron_expression(expression)
}
