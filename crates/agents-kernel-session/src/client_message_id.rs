//! Port of `packages/server/src/server/client-message-id.ts`.
//!
//! The TS default generator is `uuidv4` (entropy); the port takes the
//! generated id as an explicit parameter so the decision logic stays pure.

use agents_kernel_js::js_text::js_trim;

/// `normalizeClientMessageId`: trimmed id, or `None` (`undefined` in TS)
/// for missing/blank values.
pub fn normalize_client_message_id(client_message_id: Option<&str>) -> Option<String> {
    match client_message_id {
        Some(value) if !js_trim(value).is_empty() => Some(js_trim(value).to_string()),
        _ => None,
    }
}

/// `resolveClientMessageId` with the generated id supplied by the caller.
pub fn resolve_client_message_id(client_message_id: Option<&str>, generated_id: &str) -> String {
    normalize_client_message_id(client_message_id).unwrap_or_else(|| generated_id.to_string())
}
