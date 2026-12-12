//! Port of `decodeBinaryFrame` from
//! `packages/protocol/src/binary-frames/demux.ts`.
//!
//! Diff opcodes (0x40–0x42) throw on malformed frames exactly like TS
//! (`decodeDiffFrame` throws `InvalidDiffFrameError`); the other kinds
//! return null on malformed input. The port returns
//! `Err(message)` only for the diff-throw path, `Ok(None)` otherwise.

use serde_json::{json, Value};

/// `decodeBinaryFrame` -> {kind, frame} | null (diff errors throw).
pub fn decode_binary_frame(bytes: &[u8]) -> Result<Option<Value>, String> {
    let first = bytes.first().copied();
    if matches!(first, Some(0x40) | Some(0x41) | Some(0x42)) {
        let frame = crate::diff_frame::decode_diff_frame(bytes)?;
        return Ok(Some(json!({"kind": "diff", "frame": frame})));
    }
    let decoded = match first {
        Some(agents_kernel_host::host_route::HOST_ROUTE_OPCODE) => {
            agents_kernel_host::host_route::decode_host_route_frame(bytes).map(
                |(route_id, payload)| {
                    json!({
                        "kind": "host_route",
                        "frame": {"routeId": route_id, "payload": payload},
                    })
                },
            )
        }
        Some(op)
            if agents_kernel_terminal::terminal_stream_frame::is_terminal_stream_opcode(op) =>
        {
            agents_kernel_terminal::terminal_stream_frame::decode_terminal_stream_frame(bytes)
                .map(|frame| json!({"kind": "terminal", "frame": frame}))
        }
        Some(
            crate::file_transfer_frame::FILE_TRANSFER_OPCODE_BEGIN
            | crate::file_transfer_frame::FILE_TRANSFER_OPCODE_CHUNK
            | crate::file_transfer_frame::FILE_TRANSFER_OPCODE_END,
        ) => crate::file_transfer_frame::decode_file_transfer_frame(bytes)
            .map(|frame| json!({"kind": "file_transfer", "frame": frame})),
        Some(op) if agents_kernel_plugin::plugin_frame::is_plugin_frame_opcode(Some(op)) => {
            agents_kernel_plugin::plugin_frame::decode_plugin_frame(bytes)
                .map(|frame| json!({"kind": "plugin", "frame": frame}))
        }
        _ => None,
    };
    Ok(decoded)
}
