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
        self.allowed.iter().any(|&allowed| allowed as f64 == value)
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
fn is_js_whitespace(c: char) -> bool {
    matches!(
        c,
        '\t' | '\n' | '\x0B' | '\x0C' | '\r' | ' ' | '\u{00A0}' | '\u{1680}' | '\u{2000}'
            ..='\u{200A}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202F}'
                | '\u{205F}'
                | '\u{3000}'
                | '\u{FEFF}'
    )
}

fn js_trim(s: &str) -> &str {
    s.trim_matches(is_js_whitespace)
}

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

/// ECMAScript `String(number)` for the values this module round-trips
/// (integer-valued f64 steps, plus `NaN`/`Infinity` from `parseInt`).
/// Rust's `{:e}` yields the same shortest round-trip digits JS uses; they
/// are re-rendered per the ECMAScript Number-to-String rules.
fn js_number_to_string(value: f64) -> String {
    if value.is_nan() {
        return "NaN".to_string();
    }
    if value.is_infinite() {
        return if value > 0.0 { "Infinity" } else { "-Infinity" }.to_string();
    }
    if value == 0.0 {
        return "0".to_string();
    }
    let sign = if value < 0.0 { "-" } else { "" };
    let scientific = format!("{:e}", value.abs());
    let (mantissa, exponent) = scientific.split_once('e').unwrap();
    let mut digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    while digits.len() > 1 && digits.ends_with('0') {
        digits.pop();
    }
    let exponent: i64 = exponent.parse().unwrap();
    // value = digits * 10^(point - digits.len()); point is one past the
    // first digit's place.
    let k = digits.len() as i64;
    let point = exponent + 1;
    let mut out = String::from(sign);
    if k <= point && point <= 21 {
        out.push_str(&digits);
        out.push_str(&"0".repeat((point - k) as usize));
    } else if 0 < point && point <= 21 {
        let point = point as usize;
        out.push_str(&digits[..point]);
        out.push('.');
        out.push_str(&digits[point..]);
    } else if -6 < point && point <= 0 {
        out.push_str("0.");
        out.push_str(&"0".repeat((-point) as usize));
        out.push_str(&digits);
    } else {
        out.push_str(&digits[..1]);
        if k > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        out.push('e');
        if exponent >= 0 {
            out.push('+');
        }
        out.push_str(&exponent.to_string());
    }
    out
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
        || normalized_step.map_or(false, |source| js_number_to_string(step) != source)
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

    let mut allowed: Vec<i64> = Vec::new();
    for raw_part in trimmed.split(',') {
        let part = js_trim(raw_part);
        if part.is_empty() {
            return Err(format!("Invalid cron {} field", bounds.name));
        }

        let (base, step) = parse_step_part(part, bounds)?;

        if base == "*" {
            allowed.extend(create_range(bounds.min, bounds.max, step));
            continue;
        }

        if let Some((start_source, end_source)) = range_parts(base) {
            let start = js_parse_int_10(start_source);
            let end = js_parse_int_10(end_source);
            if start > end || start < bounds.min || end > bounds.max {
                return Err(format!("Invalid cron {} range", bounds.name));
            }
            allowed.extend(create_range(start, end, step));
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
        allowed.push(value as i64);
    }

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
/// rejection, or `None` (TS `null`) when valid.
pub fn validate_cron_expression(expression: &str) -> Option<String> {
    if let Err(error) = parse_cron_expression(expression) {
        return Some(error);
    }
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
    None
}
