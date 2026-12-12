//! Port of `packages/protocol/src/binary-frames/plugin.ts`.

use serde_json::{json, Value};

pub const PLUGIN_FRAME_OPCODE_EVENT: u8 = 0x20;
pub const PLUGIN_FRAME_OPCODE_OUTPUT: u8 = 0x21;
pub const PLUGIN_FRAME_OPCODE_INPUT: u8 = 0x22;

/// 2 + 0xff + 2 + 0xffff (opcode, id len, id, header len, header JSON).
pub const MAX_PLUGIN_FRAME_HEADER_BYTES: usize = 2 + 0xff + 2 + 0xffff;
/// `MAX_ROUTED_PAYLOAD_BYTES - MAX_PLUGIN_FRAME_HEADER_BYTES`.
pub const MAX_PLUGIN_PAYLOAD_BYTES: i64 = agents_kernel_host::host_route::MAX_ROUTED_PAYLOAD_BYTES
    as i64
    - MAX_PLUGIN_FRAME_HEADER_BYTES as i64;

pub fn is_plugin_frame_opcode(value: Option<u8>) -> bool {
    matches!(
        value,
        Some(PLUGIN_FRAME_OPCODE_EVENT)
            | Some(PLUGIN_FRAME_OPCODE_OUTPUT)
            | Some(PLUGIN_FRAME_OPCODE_INPUT)
    )
}

fn encode_frame(opcode: u8, id: &str, prefix: &[u8], payload: &[u8]) -> Result<Vec<u8>, String> {
    let id_bytes = id.as_bytes();
    if id_bytes.is_empty() {
        return Err("Plugin frame ID is required".to_string());
    }
    if id_bytes.len() > 0xff {
        return Err("Plugin frame ID is too long".to_string());
    }
    let mut out = Vec::with_capacity(2 + id_bytes.len() + prefix.len() + payload.len());
    out.push(opcode);
    out.push(id_bytes.len() as u8);
    out.extend_from_slice(id_bytes);
    out.extend_from_slice(prefix);
    out.extend_from_slice(payload);
    Ok(out)
}

pub fn encode_plugin_event_frame(subscription_id: &str, payload: &[u8]) -> Result<Vec<u8>, String> {
    encode_frame(PLUGIN_FRAME_OPCODE_EVENT, subscription_id, &[], payload)
}

pub fn encode_plugin_output_frame(request_id: &str, payload: &[u8]) -> Result<Vec<u8>, String> {
    encode_frame(PLUGIN_FRAME_OPCODE_OUTPUT, request_id, &[], payload)
}

pub fn encode_plugin_input_frame(
    request_id: &str,
    plugin_id: &str,
    method: &str,
    payload: &[u8],
) -> Result<Vec<u8>, String> {
    let header =
        serde_json::to_vec(&json!({"pluginId": plugin_id, "method": method})).unwrap_or_default();
    if header.len() > 0xffff {
        return Err("Plugin input header is too long".to_string());
    }
    let mut prefix = Vec::with_capacity(2 + header.len());
    prefix.extend_from_slice(&(header.len() as u16).to_be_bytes());
    prefix.extend_from_slice(&header);
    encode_frame(PLUGIN_FRAME_OPCODE_INPUT, request_id, &prefix, payload)
}

fn decode_input_header(bytes: &[u8]) -> Option<(String, String)> {
    let text = std::str::from_utf8(bytes).ok()?;
    let header: Value = serde_json::from_str(text).ok()?;
    let plugin_id = header.get("pluginId").and_then(Value::as_str)?;
    let method = header.get("method").and_then(Value::as_str)?;
    if plugin_id.is_empty() || method.is_empty() {
        return None;
    }
    Some((plugin_id.to_string(), method.to_string()))
}

/// `decodePluginFrame`.
pub fn decode_plugin_frame(bytes: &[u8]) -> Option<Value> {
    if bytes.len() < 2 {
        return None;
    }
    let opcode = bytes[0];
    if !is_plugin_frame_opcode(Some(opcode)) {
        return None;
    }
    let id_len = bytes[1] as usize;
    if id_len == 0 || id_len > bytes.len() - 2 {
        return None;
    }
    let id = String::from_utf8_lossy(&bytes[2..2 + id_len]).into_owned();
    let body = &bytes[2 + id_len..];
    if opcode == PLUGIN_FRAME_OPCODE_EVENT {
        return Some(json!({"opcode": opcode, "subscriptionId": id, "payload": body.to_vec()}));
    }
    if opcode == PLUGIN_FRAME_OPCODE_OUTPUT {
        return Some(json!({"opcode": opcode, "requestId": id, "payload": body.to_vec()}));
    }
    if body.len() < 2 {
        return None;
    }
    let header_len = u16::from_be_bytes([body[0], body[1]]) as usize;
    if header_len > body.len() - 2 {
        return None;
    }
    let (plugin_id, method) = decode_input_header(&body[2..2 + header_len])?;
    Some(json!({
        "opcode": opcode, "requestId": id, "pluginId": plugin_id, "method": method,
        "payload": body[2 + header_len..].to_vec(),
    }))
}

/// `assertPluginWireValue` over a JSON value: a top-level byte array is
/// the whole value (size-checked); nested byte arrays are rejected with
/// the first offending path. Returns Err(message) mirroring the throws.
pub fn assert_plugin_wire_value(value: &Value, label: &str) -> Result<(), String> {
    fn is_byte_array(v: &Value) -> bool {
        v.as_array()
            .is_some_and(|arr| arr.iter().all(|x| x.is_number()))
    }
    fn find_nested(value: &Value, path: &str) -> Option<String> {
        if is_byte_array(value) {
            return Some(path.to_string());
        }
        match value {
            Value::Array(items) => {
                for (i, item) in items.iter().enumerate() {
                    if let Some(found) = find_nested(item, &format!("{path}[{i}]")) {
                        return Some(found);
                    }
                }
                None
            }
            Value::Object(map) => {
                for (key, entry) in map {
                    if let Some(found) = find_nested(entry, &format!("{path}.{key}")) {
                        return Some(found);
                    }
                }
                None
            }
            _ => None,
        }
    }
    if is_byte_array(value) {
        let len = value.as_array().map(|a| a.len() as i64).unwrap_or(0);
        if len > MAX_PLUGIN_PAYLOAD_BYTES {
            return Err(format!(
                "{label} is {len} bytes; one value carries at most {MAX_PLUGIN_PAYLOAD_BYTES} bytes"
            ));
        }
        return Ok(());
    }
    if let Some(nested) = find_nested(value, label) {
        return Err(format!(
            "{nested} is a Uint8Array. Bytes cross the wire only as the whole value: send the Uint8Array itself, or encode it into the value."
        ));
    }
    Ok(())
}
