//! Port of `packages/server/src/server/pagination/cursor.ts`.
//! Callbacks (getId/getValue) become explicit values at the napi boundary.

use serde_json::{json, Map, Value};

pub fn encode_cursor(sort: &Value, values: &Value, id: &str) -> String {
    let payload = json!({"sort": sort, "values": values, "id": id});
    let text = serde_json::to_string(&payload).unwrap_or_default();
    agents_text::base64_codec::base64url_encode(text.as_bytes())
}

pub fn decode_cursor(
    cursor: &str,
    sort: &Value,
    valid_keys: &[String],
    label: &str,
) -> Result<Value, String> {
    let invalid = format!("Invalid {label} cursor");
    let bytes = agents_text::base64_codec::base64url_decode_strict(cursor, false)
        .ok_or_else(|| invalid.clone())?;
    let text = String::from_utf8_lossy(&bytes).to_string();
    let parsed: Value = serde_json::from_str(&text).map_err(|_| invalid.clone())?;
    if !parsed.is_object() {
        return Err(invalid.clone());
    }
    let sort_arr = parsed
        .get("sort")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid.clone())?;
    let id = parsed
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid.clone())?
        .to_string();
    let values_obj = parsed
        .get("values")
        .filter(|v| v.is_object())
        .cloned()
        .ok_or_else(|| invalid.clone())?;

    // parse sort entries
    let mut cursor_sort: Vec<Value> = Vec::new();
    for item in sort_arr {
        if !item.is_object() {
            return Err(invalid.clone());
        }
        let key = item
            .get("key")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid.clone())?;
        let direction = item
            .get("direction")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid.clone())?;
        if !valid_keys.iter().any(|k| k == key) || (direction != "asc" && direction != "desc") {
            return Err(invalid.clone());
        }
        cursor_sort.push(json!({"key": key, "direction": direction}));
    }

    let expected: Vec<Value> = sort.as_array().cloned().unwrap_or_default();
    let mismatch = cursor_sort.len() != expected.len()
        || cursor_sort
            .iter()
            .zip(expected.iter())
            .any(|(a, b)| a.get("key") != b.get("key") || a.get("direction") != b.get("direction"));
    if mismatch {
        return Err(format!("{label} cursor does not match current sort"));
    }

    let mut out = Map::new();
    out.insert("sort".to_string(), Value::Array(cursor_sort));
    out.insert("values".to_string(), values_obj);
    out.insert("id".to_string(), Value::String(id));
    Ok(Value::Object(out))
}
