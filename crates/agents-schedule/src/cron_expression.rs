//! Port of `packages/protocol/src/schedule/cron-expression.ts`.
//!
//! Parity notes:
//! - Numbers follow the JS f64 round-trip model: values and steps are
//!   `Number.parseInt(s, 10)` results accumulated in f64, and a step is
//!   accepted only when `String(step) === trimmedSource`. So a written-out
//!   `1e20` step is accepted (its digits round-trip), while `2^53 + 1`
//!   (`9007199254740993`) rounds to `9007199254740992` and is rejected;
//!   leading-zero and fractional steps reject the same way.
//! - `trim()` and `split(/\s+/)` use the JS whitespace set (White_Space +
//!   U+FEFF), same predicate as `git_remote`.
//! - COMPAT(cronNumericSteps) from the TS source: a step on a standalone
//!   numeric base parses but is ignored (singleton match); only
//!   [`validate_cron_expression`] rejects it.
//! - Parse failures are the TS `Error` messages verbatim, returned as
//!   `Err(String)`; [`validate_cron_expression`] returns them as `Some(..)`
//!   and `None` where TS returns `null`. The TS non-`Error` fallback
//!   (`"Invalid cron expression"`) is dropped: every throw site in the
//!   source is an `Error`.

use agents_js::js_date::civil_from_days;
use agents_js::js_text::{is_js_whitespace, js_number_to_string, js_trim};
#[derive(Clone, Copy, Debug)]
struct CronFieldBounds {
    min: f64,
    max: f64,
    name: &'static str,
}

const CRON_FIELD_BOUNDS: [CronFieldBounds; 5] = [
    CronFieldBounds {
        min: 0.0,
        max: 59.0,
        name: "minute",
    },
    CronFieldBounds {
        min: 0.0,
        max: 23.0,
        name: "hour",
    },
    CronFieldBounds {
        min: 1.0,
        max: 31.0,
        name: "day-of-month",
    },
    CronFieldBounds {
        min: 1.0,
        max: 12.0,
        name: "month",
    },
    CronFieldBounds {
        min: 0.0,
        max: 6.0,
        name: "day-of-week",
    },
];

/// TS `CronFieldMatcher`: `is_wildcard` is whether the trimmed field source
/// starts with `*`; matching is membership in the parsed value set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CronFieldMatcher {
    pub is_wildcard: bool,
    allowed: Vec<i64>,
}

impl CronFieldMatcher {
    /// TS `matches(value)`: JS `Set.has(value)` — SameValueZero, so `-0`
    /// hits a stored `0`, and non-integers/`NaN` never match.
    pub fn matches(&self, value: f64) -> bool {
        // `allowed` is sorted and deduplicated at parse time (see
        // `parse_field`), so membership is a binary search. Non-integers
        // and NaN never match, matching JS `Set.has` on integer values.
        if !is_integer(value) || value < i64::MIN as f64 || value > i64::MAX as f64 {
            return false;
        }
        self.allowed.binary_search(&(value as i64)).is_ok()
    }
}

/// TS `ParsedCronExpression`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedCronExpression {
    pub minute: CronFieldMatcher,
    pub hour: CronFieldMatcher,
    pub day_of_month: CronFieldMatcher,
    pub month: CronFieldMatcher,
    pub day_of_week: CronFieldMatcher,
}

/// `Number.isInteger`: finite with no fractional part.
fn is_integer(value: f64) -> bool {
    value.is_finite() && value.fract() == 0.0
}

/// JS `String.prototype.trim()` whitespace set (White_Space + U+FEFF).
/// `Number.parseInt(s, 10)`: leading JS whitespace, an optional sign, then
/// the longest run of ASCII digits accumulated in f64. No digits -> `NaN`.
fn js_parse_int_10(source: &str) -> f64 {
    let mut chars = source.chars().peekable();
    while matches!(chars.peek(), Some(&c) if is_js_whitespace(c)) {
        chars.next();
    }
    let mut sign = 1.0;
    match chars.peek() {
        Some('+') => {
            chars.next();
        }
        Some('-') => {
            sign = -1.0;
            chars.next();
        }
        _ => {}
    }
    let mut value = 0.0;
    let mut any_digit = false;
    for c in chars {
        if !c.is_ascii_digit() {
            break;
        }
        value = value * 10.0 + (c as u32 - '0' as u32) as f64;
        any_digit = true;
    }
    if any_digit {
        sign * value
    } else {
        f64::NAN
    }
}

/// TS `createRange`: `for (value = start; value <= end; value += step)` in
/// f64. Step is a validated positive integer f64, so this terminates.
fn create_range(start: f64, end: f64, step: f64) -> Vec<i64> {
    let mut values = Vec::new();
    let mut value = start;
    while value <= end {
        values.push(value as i64);
        value += step;
    }
    values
}

fn is_all_ascii_digits(source: &str) -> bool {
    !source.is_empty() && source.bytes().all(|b| b.is_ascii_digit())
}

/// TS `^(\d+)-(\d+)$`.
fn range_parts(base: &str) -> Option<(&str, &str)> {
    let (start, end) = base.split_once('-')?;
    if is_all_ascii_digits(start) && is_all_ascii_digits(end) {
        Some((start, end))
    } else {
        None
    }
}

fn parse_step_part<'a>(part: &'a str, bounds: &CronFieldBounds) -> Result<(&'a str, f64), String> {
    let mut step_parts = part.split('/');
    let base = step_parts.next().unwrap_or("");
    let step_source = step_parts.next();
    if step_parts.next().is_some() {
        return Err(format!("Invalid cron {} step", bounds.name));
    }

    let normalized_step = step_source.map(js_trim);
    let step = normalized_step.map_or(1.0, js_parse_int_10);
    if !is_integer(step)
        || step <= 0.0
        || normalized_step.is_some_and(|source| js_number_to_string(step) != source)
    {
        return Err(format!("Invalid cron {} step", bounds.name));
    }

    Ok((base, step))
}

fn parse_field(source: &str, bounds: &CronFieldBounds) -> Result<CronFieldMatcher, String> {
    let trimmed = js_trim(source);
    if trimmed.is_empty() {
        return Err(format!("Invalid cron {} field", bounds.name));
    }

    // Values are bounded (widest field is minute 0..=59), so collect into
    // a fixed bitset instead of a Vec: a hostile expression repeating one
    // value hundreds of thousands of times must not grow memory or make
    // `matches` scan duplicates on every next-run probe.
    let mut seen = [false; 64];
    let mark = |values: Vec<i64>, seen: &mut [bool; 64]| {
        for value in values {
            let index = (value as f64 - bounds.min) as usize;
            if index < seen.len() {
                seen[index] = true;
            }
        }
    };
    for raw_part in trimmed.split(',') {
        let part = js_trim(raw_part);
        if part.is_empty() {
            return Err(format!("Invalid cron {} field", bounds.name));
        }

        let (base, step) = parse_step_part(part, bounds)?;

        if base == "*" {
            mark(create_range(bounds.min, bounds.max, step), &mut seen);
            continue;
        }

        if let Some((start_source, end_source)) = range_parts(base) {
            let start = js_parse_int_10(start_source);
            let end = js_parse_int_10(end_source);
            if start > end || start < bounds.min || end > bounds.max {
                return Err(format!("Invalid cron {} range", bounds.name));
            }
            mark(create_range(start, end, step), &mut seen);
            continue;
        }

        if !is_all_ascii_digits(base) {
            return Err(format!("Invalid cron {} value", bounds.name));
        }
        // COMPAT(cronNumericSteps): added in v0.12.0, remove after 2027-04-17
        // once persisted numeric steps are migrated. Validation rejects new
        // numeric steps; existing schedules retain their historical singleton
        // match (`step` is parsed above but intentionally ignored here).
        let value = js_parse_int_10(base);
        if !is_integer(value) || value < bounds.min || value > bounds.max {
            return Err(format!("Invalid cron {} value", bounds.name));
        }
        mark(vec![value as i64], &mut seen);
    }

    let allowed = seen
        .iter()
        .enumerate()
        .filter(|(_, present)| **present)
        .map(|(index, _)| bounds.min as i64 + index as i64)
        .collect();
    Ok(CronFieldMatcher {
        is_wildcard: trimmed.as_bytes().first() == Some(&b'*'),
        allowed,
    })
}

/// TS `expression.trim().split(/\s+/)`. An all-whitespace expression splits
/// to a single empty field, as in JS.
fn split_fields(expression: &str) -> Vec<&str> {
    let trimmed = js_trim(expression);
    if trimmed.is_empty() {
        return vec![""];
    }
    let mut fields = Vec::new();
    let mut field_start: Option<usize> = None;
    for (index, c) in trimmed.char_indices() {
        if is_js_whitespace(c) {
            if let Some(start) = field_start.take() {
                fields.push(&trimmed[start..index]);
            }
        } else if field_start.is_none() {
            field_start = Some(index);
        }
    }
    if let Some(start) = field_start {
        fields.push(&trimmed[start..]);
    }
    fields
}

/// TS `parseCronExpression`. Fails with the TS `Error` message.
pub fn parse_cron_expression(expression: &str) -> Result<ParsedCronExpression, String> {
    let parts = split_fields(expression);
    if parts.len() != 5 {
        return Err("Cron expressions must have 5 fields".to_string());
    }

    Ok(ParsedCronExpression {
        minute: parse_field(parts[0], &CRON_FIELD_BOUNDS[0])?,
        hour: parse_field(parts[1], &CRON_FIELD_BOUNDS[1])?,
        day_of_month: parse_field(parts[2], &CRON_FIELD_BOUNDS[2])?,
        month: parse_field(parts[3], &CRON_FIELD_BOUNDS[3])?,
        day_of_week: parse_field(parts[4], &CRON_FIELD_BOUNDS[4])?,
    })
}

/// TS `validateCronExpression`: the parse error message, or the numeric-step
/// rejection, or `None` (TS `null`) when valid. Beyond the TS
/// checks, a date that can never occur (April 31) is rejected:
/// accepting it would store a schedule that silently never fires.
/// Longest expression accepted for a new schedule. Listing every value
/// of every field takes well under 1 KiB; the cap only stops persisted
/// multi-hundred-KiB duplicate lists. Parsing stays uncapped (and now
/// deduplicates) so already-persisted schedules keep firing.
pub const MAX_CRON_EXPRESSION_BYTES: usize = 8192;

/// Whether any calendar date can satisfy the month/day fields
/// under the next-run day rule (both day fields must match when
/// either source starts with `*`, otherwise either may match).
/// The Gregorian calendar — month lengths, leap years, and
/// weekdays — repeats every 400 years (146097 days, a whole
/// number of weeks), so scanning one cycle starting 2000-01-01
/// (epoch day 10957) decides feasibility exactly: `0 0 31 4 *`
/// and `0 0 30 2 *` never occur, while `0 0 29 2 *` and the
/// either-day form `0 0 31 4 1` (April Mondays) do. Minute and
/// hour sets are never empty after a successful parse.
fn cron_can_ever_fire(cron: &ParsedCronExpression) -> bool {
    let has_wildcard_day = cron.day_of_month.is_wildcard || cron.day_of_week.is_wildcard;
    for offset in 0..146_097_i64 {
        let days = 10_957 + offset;
        let (_year, month, day_of_month) = civil_from_days(days as i128);
        if !cron.month.matches(month as f64) {
            continue;
        }
        let day_of_week = (days + 4).rem_euclid(7); // 1970-01-01 was Thu (4)
        let dom_matches = cron.day_of_month.matches(day_of_month as f64);
        let dow_matches = cron.day_of_week.matches(day_of_week as f64);
        let day_matches = if has_wildcard_day {
            dom_matches && dow_matches
        } else {
            dom_matches || dow_matches
        };
        if day_matches {
            return true;
        }
    }
    false
}

pub fn validate_cron_expression(expression: &str) -> Option<String> {
    if expression.len() > MAX_CRON_EXPRESSION_BYTES {
        return Some(format!(
            "Cron expression exceeds {MAX_CRON_EXPRESSION_BYTES} bytes"
        ));
    }
    let cron = match parse_cron_expression(expression) {
        Ok(cron) => cron,
        Err(error) => return Some(error),
    };
    // Parse succeeded, so this split has exactly 5 fields.
    let fields = split_fields(expression);
    for (index, field) in fields.iter().enumerate() {
        // TS `/^\d+\//` on each untrimmed comma part.
        if field.split(',').any(|part| {
            let bytes = part.as_bytes();
            let mut digits = 0;
            while digits < bytes.len() && bytes[digits].is_ascii_digit() {
                digits += 1;
            }
            digits > 0 && digits < bytes.len() && bytes[digits] == b'/'
        }) {
            return Some(format!(
                "Invalid cron {} step: use * or a range before /",
                CRON_FIELD_BOUNDS[index].name
            ));
        }
    }
    // Structurally valid is not enough: an impossible date
    // (April 31, February 30) would be accepted, stored, and
    // then never fire — reject it at admission instead.
    if !cron_can_ever_fire(&cron) {
        return Some(
            "Cron expression can never fire: no calendar date matches its month/day fields"
                .to_string(),
        );
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duplicate_values_collapse_and_match() {
        let expression = format!("{}59 0 31 2 *", "59,".repeat(200_000));
        let cron = parse_cron_expression(&expression).unwrap();
        assert!(cron.minute.matches(59.0));
        assert!(!cron.minute.matches(58.0));
        assert!(!cron.minute.matches(59.5));
        assert!(!cron.minute.matches(f64::NAN));
        assert_eq!(cron.minute.allowed, vec![59]);
    }

    #[test]
    fn validate_rejects_impossible_dates_but_keeps_rare_ones() {
        for expression in [
            "0 0 31 4 *",          // April has 30 days
            "0 0 30 2 *",          // February never reaches 30
            "0 0 31 2,4,6,9,11 *", // no listed month has 31 days
            "0 0 31 4 */2",        // wildcard-start DOW: both must match
        ] {
            let error = validate_cron_expression(expression).unwrap();
            assert!(error.contains("can never fire"), "{expression}: {error}");
        }
        for expression in [
            "0 0 29 2 *",   // leap day
            "0 0 29 2 */7", // leap day that is also a Sunday
            "0 0 31 1,4 *", // January 31 exists
            "0 0 31 4 1",   // either-day rule: April Mondays fire
            "0 0 * * *",
        ] {
            assert_eq!(validate_cron_expression(expression), None, "{expression}");
        }
    }

    #[test]
    fn validate_rejects_oversize_expression() {
        let expression = format!("{}59 * * * *", "59,".repeat(4_000));
        assert!(validate_cron_expression(&expression)
            .unwrap()
            .contains("exceeds"));
        assert_eq!(validate_cron_expression("59 * * * *"), None);
    }
}
