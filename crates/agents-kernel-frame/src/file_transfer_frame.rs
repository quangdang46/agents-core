//! Port of `packages/protocol/src/binary-frames/file-transfer-wire.ts`.
//!
//! `TextDecoder` in TS is non-fatal (invalid bytes -> U+FFFD); the port
//! uses `from_utf8_lossy` for the request id to match that, and rejects
//! metadata JSON that fails to parse (same outcome as TS `JSON.parse`
//! throwing on garbled text in practice).

use serde_json::{json, Map, Value};

pub const FILE_TRANSFER_OPCODE_BEGIN: u8 = 0x10;
pub const FILE_TRANSFER_OPCODE_CHUNK: u8 = 0x11;
pub const FILE_TRANSFER_OPCODE_END: u8 = 0x12;

fn is_file_transfer_opcode(v: u8) -> bool {
    v == FILE_TRANSFER_OPCODE_BEGIN
        || v == FILE_TRANSFER_OPCODE_CHUNK
        || v == FILE_TRANSFER_OPCODE_END
}

fn encode_request_id(request_id: &str) -> Result<Vec<u8>, String> {
    let bytes = request_id.as_bytes();
    if bytes.is_empty() {
        return Err("File transfer requestId is required".to_string());
    }
    if bytes.len() > 0xff {
        return Err("File transfer requestId is too long".to_string());
    }
    Ok(bytes.to_vec())
}

fn parse_file_begin_metadata(input: &Value) -> Option<Value> {
    let record = input.as_object()?;
    let mime = record.get("mime").and_then(Value::as_str)?;
    if mime.is_empty() {
        return None;
    }
    let size = match record.get("size") {
        Some(Value::Number(n)) => n.as_i64().filter(|v| *v >= 0)?,
        _ => return None,
    };
    let encoding = record.get("encoding").and_then(Value::as_str)?;
    if encoding != "utf-8" && encoding != "binary" {
        return None;
    }
    let modified_at = record.get("modifiedAt").and_then(Value::as_str)?;
    let mut out = Map::new();
    out.insert("mime".to_string(), Value::String(mime.to_string()));
    out.insert("size".to_string(), json!(size));
    out.insert("encoding".to_string(), Value::String(encoding.to_string()));
    out.insert(
        "modifiedAt".to_string(),
        Value::String(modified_at.to_string()),
    );
    for key in ["revision", "fileName"] {
        match record.get(key) {
            None | Some(Value::Null) => {}
            Some(Value::String(s)) => {
                out.insert(key.to_string(), Value::String(s.clone()));
            }
            Some(_) => return None,
        }
    }
    Some(Value::Object(out))
}

/// `encodeFileTransferFrame` for FileBegin (metadata JSON) — chunk/end
/// use [`encode_file_transfer_chunk_or_end`].
pub fn encode_file_transfer_begin(request_id: &str, metadata: &Value) -> Result<Vec<u8>, String> {
    let id = encode_request_id(request_id)?;
    let metadata_bytes = serde_json::to_vec(metadata).unwrap_or_default();
    if metadata_bytes.len() > 0xffff {
        return Err("FileBegin metadata is too long".to_string());
    }
    let mut out = Vec::with_capacity(4 + id.len() + metadata_bytes.len());
    out.push(FILE_TRANSFER_OPCODE_BEGIN);
    out.push(id.len() as u8);
    out.extend_from_slice(&id);
    out.extend_from_slice(&(metadata_bytes.len() as u16).to_be_bytes());
    out.extend_from_slice(&metadata_bytes);
    Ok(out)
}

/// `encodeFileTransferFrame` for FileChunk (payload bytes) and FileEnd
/// (payload ignored, always empty).
pub fn encode_file_transfer_chunk_or_end(
    opcode: u8,
    request_id: &str,
    payload: &[u8],
) -> Result<Vec<u8>, String> {
    let id = encode_request_id(request_id)?;
    let payload: &[u8] = if opcode == FILE_TRANSFER_OPCODE_CHUNK {
        payload
    } else {
        &[]
    };
    let mut out = Vec::with_capacity(2 + id.len() + payload.len());
    out.push(opcode);
    out.push(id.len() as u8);
    out.extend_from_slice(&id);
    out.extend_from_slice(payload);
    Ok(out)
}

/// `decodeFileTransferFrame` -> {opcode, requestId, metadata?, payload}.
pub fn decode_file_transfer_frame(bytes: &[u8]) -> Option<Value> {
    if bytes.len() < 2 {
        return None;
    }
    let opcode = bytes[0];
    if !is_file_transfer_opcode(opcode) {
        return None;
    }
    let id_len = bytes[1] as usize;
    if id_len == 0 || id_len > bytes.len() - 2 {
        return None;
    }
    let request_id = String::from_utf8_lossy(&bytes[2..2 + id_len]).into_owned();
    let body = &bytes[2 + id_len..];
    if opcode == FILE_TRANSFER_OPCODE_BEGIN {
        if body.len() < 2 {
            return None;
        }
        let metadata_len = u16::from_be_bytes([body[0], body[1]]) as usize;
        if metadata_len != body.len() - 2 {
            return None;
        }
        let text = std::str::from_utf8(&body[2..]).ok()?;
        let parsed: Value = serde_json::from_str(text).ok()?;
        let metadata = parse_file_begin_metadata(&parsed)?;
        return Some(json!({
            "opcode": opcode, "requestId": request_id,
            "metadata": metadata, "payload": Vec::<u8>::new(),
        }));
    }
    if opcode == FILE_TRANSFER_OPCODE_CHUNK {
        return Some(json!({
            "opcode": opcode, "requestId": request_id, "payload": body.to_vec(),
        }));
    }
    if !body.is_empty() {
        return None;
    }
    Some(json!({
        "opcode": opcode, "requestId": request_id, "payload": Vec::<u8>::new(),
    }))
}
