//! `ensureValidJson` JS-JSON coercion (`packages/server/src/server/json-utils.ts`).
//! WeakSet cycle detection cannot be observed over JSON input (no cycles),
//! so this is a pure sanitize; BigInt/Date/function kinds are pre-coerced by TS seam.
//! serde_json already drops cycles as parse errors.

use serde_json::Value;

pub fn ensure_valid_json(value: &Value) -> Value {
    sanitize(value)
}

fn sanitize(current: &Value) -> Value {
    match current {
        Value::Null => Value::Null,
        Value::Bool(_) | Value::Number(_) => current.clone(),
        Value::String(s) => Value::String(sanitize_string(s)),
        Value::Array(items) => Value::Array(items.iter().map(sanitize).collect()),
        Value::Object(map) => {
            let mut out = serde_json::Map::new();
            for (key, val) in map {
                out.insert(key.clone(), sanitize(val));
            }
            Value::Object(out)
        }
    }
}

fn sanitize_string(s: &str) -> String {
    // JS sanitize passes strings through unchanged (numbers/strings/booleans returned as-is).
    s.to_string()
}

pub fn sanitize_for_test_only(value: &Value) -> Value {
    ensure_valid_json(value)
}
