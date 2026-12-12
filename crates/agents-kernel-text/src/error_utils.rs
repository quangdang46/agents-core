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

/// JS `String(value)` for JSON-carried values.
fn js_string(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n
            .as_f64()
            .map(agents_kernel_js::js_text::js_number_to_string)
            .unwrap_or_else(|| n.to_string()),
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
