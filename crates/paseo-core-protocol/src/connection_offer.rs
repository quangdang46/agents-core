//! Port of `packages/protocol/src/connection-offer-wire.ts`.
//! COMPAT(relayProtectedSecurity) preserved.

use serde_json::{Map, Value};

fn b64url_to_utf8(input: &str) -> Result<String, String> {
    fn val(c: u8) -> Option<u32> {
        match c {
            b'A'..=b'Z' => Some((c - b'A') as u32),
            b'a'..=b'z' => Some((c - b'a' + 26) as u32),
            b'0'..=b'9' => Some((c - b'0' + 52) as u32),
            b'+' => Some(62),
            b'/' => Some(63),
            b'-' => Some(62),
            b'_' => Some(63),
            _ => None,
        }
    }
    // TS: replace -_->+/ , pad, atob (ignores nothing), TextDecoder fatal
    let filtered: Vec<u8> = input.bytes().collect();
    // atob throws on invalid chars / bad padding. We strict-validate core.
    for &b in &filtered {
        if val(b).is_none() {
            return Err("Invalid base64".to_string());
        }
    }
    let mut out: Vec<u8> = Vec::new();
    let mut i = 0usize;
    while i + 4 <= filtered.len() {
        let a = val(filtered[i]).unwrap();
        let b = val(filtered[i + 1]).unwrap();
        let c = val(filtered[i + 2]).unwrap();
        let d = val(filtered[i + 3]).unwrap();
        let n = (a << 18) | (b << 12) | (c << 6) | d;
        out.push((n >> 16) as u8);
        out.push((n >> 8) as u8);
        out.push(n as u8);
        i += 4;
    }
    let rem = filtered.len() - i;
    if rem == 1 {
        return Err("Invalid base64".to_string());
    } else if rem == 2 {
        let a = val(filtered[i]).unwrap();
        let b = val(filtered[i + 1]).unwrap();
        out.push(((a << 2) | (b >> 4)) as u8);
    } else if rem == 3 {
        let a = val(filtered[i]).unwrap();
        let b = val(filtered[i + 1]).unwrap();
        let c = val(filtered[i + 2]).unwrap();
        out.push(((a << 2) | (b >> 4)) as u8);
        out.push((((b & 15) << 4) | (c >> 2)) as u8);
    }
    String::from_utf8(out).map_err(|_| "Invalid UTF-8".to_string())
}

pub fn decode_offer_fragment_payload(encoded: &str) -> Result<Value, String> {
    let json = b64url_to_utf8(encoded)?;
    serde_json::from_str(&json).map_err(|e| e.to_string())
}

fn extract_offer_fragment_encoded(input: &str) -> Option<String> {
    // TS trims whole input (JS trim semantics via js_text), then searches #offer=
    let trimmed = crate::js_text::js_trim(input);
    if trimmed.is_empty() {
        return None;
    }
    let idx = trimmed.find("#offer=")?;
    let encoded = crate::js_text::js_trim(&trimmed[idx + "#offer=".len()..]);
    if encoded.is_empty() {
        None
    } else {
        Some(encoded.to_string())
    }
}

pub fn parse_connection_offer(payload: &Value) -> Result<Value, String> {
    if !payload.is_object() {
        return Err("Invalid connection offer payload".to_string());
    }
    let record = payload;
    if record.get("v").and_then(Value::as_i64) != Some(2) {
        return Err("Unsupported connection offer version".to_string());
    }
    let server_id = match record.get("serverId").and_then(Value::as_str) {
        Some(s) if !s.is_empty() => s.to_string(),
        _ => return Err("Invalid connection offer serverId".to_string()),
    };
    let daemon_pub = match record.get("daemonPublicKeyB64").and_then(Value::as_str) {
        Some(s) if !s.is_empty() => s.to_string(),
        _ => return Err("Invalid connection offer daemonPublicKeyB64".to_string()),
    };
    let relay = record
        .get("relay")
        .ok_or_else(|| "Invalid connection offer relay".to_string())?;
    if !relay.is_object() {
        return Err("Invalid connection offer relay".to_string());
    }
    let endpoint = match relay.get("endpoint").and_then(Value::as_str) {
        Some(s) if !s.is_empty() => s.to_string(),
        _ => return Err("Invalid connection offer relay endpoint".to_string()),
    };
    if let Some(v) = relay.get("useTls") {
        if !v.is_boolean() {
            return Err("Invalid connection offer relay useTls".to_string());
        }
    }
    if let Some(v) = record.get("minimumSecurityMode") {
        if v.as_str() != Some("protected") {
            return Err("Invalid connection offer minimumSecurityMode".to_string());
        }
    }
    let mut relay_out = Map::new();
    relay_out.insert("endpoint".to_string(), Value::String(endpoint));
    if let Some(v) = relay.get("useTls") {
        relay_out.insert("useTls".to_string(), v.clone());
    }
    let mut out = Map::new();
    out.insert("v".to_string(), Value::from(2));
    out.insert("serverId".to_string(), Value::String(server_id));
    out.insert("daemonPublicKeyB64".to_string(), Value::String(daemon_pub));
    out.insert("relay".to_string(), Value::Object(relay_out));
    if let Some(v) = record.get("minimumSecurityMode") {
        out.insert("minimumSecurityMode".to_string(), v.clone());
    }
    Ok(Value::Object(out))
}

pub fn parse_connection_offer_from_url(input: &str) -> Result<Option<Value>, String> {
    let Some(encoded) = extract_offer_fragment_encoded(input) else {
        return Ok(None);
    };
    let payload = decode_offer_fragment_payload(&encoded)?;
    Ok(Some(parse_connection_offer(&payload)?))
}
