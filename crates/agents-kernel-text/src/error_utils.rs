//! Port of `packages/protocol/src/error-utils.ts`.
//!
//! The extracted value crosses as JSON. A JS `Error` has no JSON shape, so
//! the napi harness represents it with the envelope
//! `{"__type":"error","message":<message>}`; plain strings cross as-is and
//! everything else gets JS `String(value)` semantics (`null` → `"null"`,
//! arrays join with `,` and nullish elements vanish, plain objects become
//! `"[object Object]"`). A JS `undefined` argument crosses as `None` here
//! (the binding takes `Option<Value>`), distinct from a present JSON `null`.

use serde_json::Value;

fn error_envelope_message(value: &Value) -> Option<&str> {
    let object = value.as_object()?;
    if object.get("__type").and_then(Value::as_str) == Some("error") {
        Some(object.get("message").and_then(Value::as_str).unwrap_or(""))
    } else {
        None
    }
}

/// JS `Number.prototype.toString()` for the values JSON can carry: shortest
/// round-trip digits (ryu via serde_json), decimal notation for exponents in
/// `[-6, 21)`, JS-style exponential (`1e+21`, `1e-7`) outside it.
fn js_number(value: f64) -> String {
    if value == 0.0 {
        return "0".to_string();
    }
    if !value.is_finite() {
        return if value.is_nan() {
            "NaN"
        } else if value > 0.0 {
            "Infinity"
        } else {
            "-Infinity"
        }
        .to_string();
    }
    let text = serde_json::Number::from_f64(value)
        .map(|n| n.to_string())
        .unwrap_or_else(|| value.to_string());
    if let Some((mantissa, exponent)) = text.split_once(['e', 'E']) {
        let exponent: i32 = exponent.parse().unwrap_or(0);
        return if (-6..21).contains(&exponent) {
            expand_exponent(mantissa, exponent)
        } else if exponent >= 0 {
            format!("{mantissa}e+{exponent}")
        } else {
            format!("{mantissa}e{exponent}")
        };
    }
    if value.fract() == 0.0 && value.abs() < 1e21 {
        return format!("{value:.0}");
    }
    text
}

fn expand_exponent(mantissa: &str, exponent: i32) -> String {
    let (sign, mantissa) = match mantissa.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", mantissa.strip_prefix('+').unwrap_or(mantissa)),
    };
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let int_len = mantissa.split('.').next().unwrap_or("").len() as i32;
    let point = int_len + exponent;
    let body = if point <= 0 {
        format!("0.{}{}", "0".repeat((-point) as usize), digits)
    } else if point as usize >= digits.len() {
        format!("{}{}", digits, "0".repeat(point as usize - digits.len()))
    } else {
        let point = point as usize;
        format!("{}.{}", &digits[..point], &digits[point..])
    };
    format!("{sign}{body}")
}

/// JS `String(value)` for JSON-carried values.
fn js_string(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.as_f64().map(js_number).unwrap_or_else(|| n.to_string()),
        Value::String(s) => s.clone(),
        Value::Array(items) => items
            .iter()
            .map(|item| match item {
                Value::Null => String::new(),
                other => js_string(other),
            })
            .collect::<Vec<_>>()
            .join(","),
        Value::Object(_) => "[object Object]".to_string(),
    }
}

/// `getErrorMessage`.
pub fn get_error_message(error: Option<&Value>) -> String {
    match error {
        None => "undefined".to_string(),
        Some(value) => match error_envelope_message(value) {
            Some(message) => message.to_string(),
            None => js_string(value),
        },
    }
}

/// `getErrorMessageOr`.
pub fn get_error_message_or(error: Option<&Value>, fallback: &str) -> String {
    match error {
        Some(value) => {
            if let Some(message) = error_envelope_message(value) {
                return message.to_string();
            }
            if let Some(text) = value.as_str() {
                if !text.is_empty() {
                    return text.to_string();
                }
            }
            fallback.to_string()
        }
        None => fallback.to_string(),
    }
}
