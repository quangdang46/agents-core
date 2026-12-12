//! Port of `packages/protocol/src/binary-frames/terminal-wire.ts`
//! (`encodeTerminalStreamFrame`/`decodeTerminalStreamFrame`/
//! `parseTerminalReplayMetadata`) plus the JSON payload helpers in
//! `terminal.ts` with validation inlined as the schema checks they do.
//!
//! `asUint8Array` is not ported: string/ArrayBuffer/view coercion is a
//! JS runtime concern; the port takes bytes.

use serde_json::{json, Map, Value};

pub const TERMINAL_STREAM_OPCODES: [u8; 8] = [0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08];

pub fn is_terminal_stream_opcode(value: u8) -> bool {
    TERMINAL_STREAM_OPCODES.contains(&value)
}

/// `encodeTerminalStreamFrame`: [opcode][slot & 0xff][payload].
pub fn encode_terminal_stream_frame(opcode: u8, slot: i64, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + payload.len());
    out.push(opcode);
    out.push((slot & 0xff) as u8);
    out.extend_from_slice(payload);
    out
}

/// `decodeTerminalStreamFrame` -> {opcode, slot, payload} or null.
pub fn decode_terminal_stream_frame(bytes: &[u8]) -> Option<Value> {
    if bytes.len() < 2 {
        return None;
    }
    let opcode = bytes[0];
    if !is_terminal_stream_opcode(opcode) {
        return None;
    }
    Some(json!({
        "opcode": opcode,
        "slot": bytes[1],
        "payload": bytes[2..].to_vec(),
    }))
}

/// `parseTerminalReplayMetadata`.
pub fn parse_terminal_replay_metadata(input: &Value) -> Option<Value> {
    let record = input.as_object()?;
    let positive_int = |key: &str| -> Option<i64> {
        match record.get(key) {
            Some(Value::Number(n)) => n.as_i64().filter(|v| *v > 0),
            _ => None,
        }
    };
    let rows = positive_int("rows")?;
    let cols = positive_int("cols")?;
    let retained = match record.get("retainedHistoryLines") {
        Some(Value::Number(n)) => n.as_i64().filter(|v| *v >= 0)?,
        _ => return None,
    };
    Some(json!({"rows": rows, "cols": cols, "retainedHistoryLines": retained}))
}

/// `encodeJsonPayload`: JSON.stringify bytes (serde output; the wire
/// readers parse JSON, so whitespace/ordering differences are inert).
pub fn encode_json_payload(value: &Value) -> Vec<u8> {
    serde_json::to_vec(value).unwrap_or_default()
}

fn decode_json_payload(bytes: &[u8]) -> Option<Value> {
    // TextDecoder default (non-fatal) replaces invalid sequences; Rust
    // from_utf8 rejects. JSON.parse fails on U+FFFD-garbled text in the
    // same cases that matter here either way.
    let text = std::str::from_utf8(bytes).ok()?;
    serde_json::from_str(text).ok()
}

/// `decodeTerminalResizePayload` with the schema checks inlined:
/// rows/cols positive ints, intent optional enum, extra keys stripped.
pub fn decode_terminal_resize_payload(bytes: &[u8]) -> Option<Value> {
    let parsed = decode_json_payload(bytes)?;
    let obj = parsed.as_object()?;
    let pos =
        |key: &str| -> Option<i64> { obj.get(key).and_then(Value::as_i64).filter(|v| *v > 0) };
    let rows = pos("rows")?;
    let cols = pos("cols")?;
    let mut out = Map::new();
    out.insert("rows".to_string(), json!(rows));
    out.insert("cols".to_string(), json!(cols));
    if let Some(intent) = obj.get("intent").and_then(Value::as_str) {
        if intent != "claim" && intent != "update" {
            return None;
        }
        out.insert("intent".to_string(), Value::String(intent.to_string()));
    } else if obj.contains_key("intent") {
        return None;
    }
    Some(Value::Object(out))
}

/// `encodeTerminalResizePayload` input validation mirrors the schema:
/// rows/cols must be positive ints, intent claim/update when present.
/// Returns the JSON bytes or an error message.
pub fn encode_terminal_resize_payload(input: &Value) -> Result<Vec<u8>, String> {
    let obj = input
        .as_object()
        .ok_or_else(|| "resize payload must be an object".to_string())?;
    let pos = |key: &str| -> Result<i64, String> {
        obj.get(key)
            .and_then(Value::as_i64)
            .filter(|v| *v > 0)
            .ok_or_else(|| format!("{key} must be a positive integer"))
    };
    let rows = pos("rows")?;
    let cols = pos("cols")?;
    let mut out = Map::new();
    out.insert("rows".to_string(), json!(rows));
    out.insert("cols".to_string(), json!(cols));
    if let Some(intent) = obj.get("intent").and_then(Value::as_str) {
        if intent != "claim" && intent != "update" {
            return Err("intent must be \"claim\" or \"update\"".to_string());
        }
        out.insert("intent".to_string(), Value::String(intent.to_string()));
    }
    Ok(encode_json_payload(&Value::Object(out)))
}

/// `decodeTerminalSnapshotPayload`: full `TerminalStateSchema` validation
/// is out of scope for a pure port (zod schema); this keeps the JSON
/// parse + object check the decoder does first.
pub fn decode_terminal_snapshot_payload(bytes: &[u8]) -> Option<Value> {
    let parsed = decode_json_payload(bytes)?;
    if parsed.is_object() {
        Some(parsed)
    } else {
        None
    }
}
