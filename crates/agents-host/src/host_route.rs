//! Port of `packages/protocol/src/binary-frames/host-route.ts`.

pub const HOST_ROUTE_OPCODE: u8 = 0x30;
pub const MAX_HOST_ROUTE_ID_BYTES: usize = 256;
pub const MAX_HOST_ROUTE_HEADER_BYTES: usize = 3 + MAX_HOST_ROUTE_ID_BYTES;
pub const MAX_HOST_CHANNEL_FRAME_BYTES: usize =
    (32 * 1024 * 1024 - MAX_HOST_ROUTE_HEADER_BYTES) / 6;
pub const MAX_WEBSOCKET_MESSAGE_BYTES: usize = 100 * 1024 * 1024;
pub const MAX_ROUTED_PAYLOAD_BYTES: usize =
    MAX_WEBSOCKET_MESSAGE_BYTES - MAX_HOST_ROUTE_HEADER_BYTES;

/// `encodeHostRouteFrame`; `Err` carries the TS message.
pub fn encode_host_route_frame(route_id: &str, payload: &[u8]) -> Result<Vec<u8>, String> {
    let id = route_id.as_bytes();
    if id.is_empty() || id.len() > MAX_HOST_ROUTE_ID_BYTES {
        return Err("Invalid host route ID".to_string());
    }
    if payload.len() > MAX_ROUTED_PAYLOAD_BYTES {
        return Err("Host frame is too large".to_string());
    }
    let mut frame = Vec::with_capacity(3 + id.len() + payload.len());
    frame.push(HOST_ROUTE_OPCODE);
    frame.extend_from_slice(&(id.len() as u16).to_be_bytes());
    frame.extend_from_slice(id);
    frame.extend_from_slice(payload);
    Ok(frame)
}

/// `decodeHostRouteFrame`: (`routeId`, payload) or `None` for any malformed
/// frame (TextDecoder fatal-decode failures included).
pub fn decode_host_route_frame(bytes: &[u8]) -> Option<(String, Vec<u8>)> {
    if bytes.first() != Some(&HOST_ROUTE_OPCODE) || bytes.len() < 3 {
        return None;
    }
    let length = u16::from_be_bytes([bytes[1], bytes[2]]) as usize;
    if length == 0 || length > MAX_HOST_ROUTE_ID_BYTES || bytes.len() < 3 + length {
        return None;
    }
    if bytes.len() - 3 - length > MAX_ROUTED_PAYLOAD_BYTES {
        return None;
    }
    let route_id = std::str::from_utf8(&bytes[3..3 + length]).ok()?;
    Some((route_id.to_string(), bytes[3 + length..].to_vec()))
}
