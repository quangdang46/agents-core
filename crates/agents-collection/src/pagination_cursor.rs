//! Port of `packages/server/src/server/pagination/cursor.ts`.
//! Callbacks (getId/getValue) become explicit values at the napi boundary.

use serde_json::{json, Map, Value};

fn b64url_encode(bytes: &[u8]) -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::new();
    let mut i = 0usize;
    while i + 3 <= bytes.len() {
        let n = ((bytes[i] as u32) << 16) | ((bytes[i + 1] as u32) << 8) | bytes[i + 2] as u32;
        out.push(ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(ALPHABET[(n >> 12) as usize & 63] as char);
        out.push(ALPHABET[(n >> 6) as usize & 63] as char);
        out.push(ALPHABET[n as usize & 63] as char);
        i += 3;
    }
    let rem = bytes.len() - i;
    if rem == 1 {
        let n = (bytes[i] as u32) << 16;
        out.push(ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(ALPHABET[(n >> 12) as usize & 63] as char);
    } else if rem == 2 {
        let n = ((bytes[i] as u32) << 16) | ((bytes[i + 1] as u32) << 8);
        out.push(ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(ALPHABET[(n >> 12) as usize & 63] as char);
        out.push(ALPHABET[(n >> 6) as usize & 63] as char);
    }
    out
}

fn b64url_decode(s: &str) -> Option<Vec<u8>> {
    fn val(c: u8) -> Option<u32> {
        match c {
            b'A'..=b'Z' => Some((c - b'A') as u32),
            b'a'..=b'z' => Some((c - b'a' + 26) as u32),
            b'0'..=b'9' => Some((c - b'0' + 52) as u32),
            b'-' => Some(62),
            b'_' => Some(63),
            _ => None,
        }
    }
    let bytes = s.as_bytes();
    let mut out: Vec<u8> = Vec::new();
    let mut i = 0usize;
    while i + 4 <= bytes.len() {
        let a = val(bytes[i])?;
        let b = val(bytes[i + 1])?;
        let c = val(bytes[i + 2])?;
        let d = val(bytes[i + 3])?;
        let n = (a << 18) | (b << 12) | (c << 6) | d;
        out.push((n >> 16) as u8);
        out.push((n >> 8) as u8);
        out.push(n as u8);
        i += 4;
    }
    let rem = bytes.len() - i;
    if rem == 1 {
        return None;
    } else if rem == 2 {
        let a = val(bytes[i])?;
        let b = val(bytes[i + 1])?;
        out.push(((a << 2) | (b >> 4)) as u8);
    } else if rem == 3 {
        let a = val(bytes[i])?;
        let b = val(bytes[i + 1])?;
        let c = val(bytes[i + 2])?;
        out.push(((a << 2) | (b >> 4)) as u8);
        out.push((((b & 15) << 4) | (c >> 2)) as u8);
    }
    Some(out)
}

pub fn encode_cursor(sort: &Value, values: &Value, id: &str) -> String {
    let payload = json!({"sort": sort, "values": values, "id": id});
    let text = serde_json::to_string(&payload).unwrap_or_default();
    b64url_encode(text.as_bytes())
}

pub fn decode_cursor(
    cursor: &str,
    sort: &Value,
    valid_keys: &[String],
    label: &str,
) -> Result<Value, String> {
    let invalid = format!("Invalid {label} cursor");
    let bytes = b64url_decode(cursor).ok_or_else(|| invalid.clone())?;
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
