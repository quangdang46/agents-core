//! Port of `packages/protocol/src/timeline-identity.ts`.
//!
//! Items cross as opaque JSON, matching the crate's other units; only the
//! discriminating fields are read.

use serde_json::Value;

fn str_field<'a>(item: &'a Value, key: &str) -> Option<&'a str> {
    item.as_object()?.get(key).and_then(Value::as_str)
}

/// `timelineItemIdentity`: tool calls key by `callId`, plugin rows by
/// `<pluginId>/<id>`; everything else has no stable identity. Mirrors the
/// TS template literal exactly: a missing plugin field stringifies to
/// `"undefined"` (`"undefined/r"`), it does not drop to `null`.
pub fn timeline_item_identity(item: &Value) -> Option<String> {
    match str_field(item, "type") {
        Some("tool_call") => str_field(item, "callId").map(str::to_string),
        Some("plugin") => {
            let plugin_id = str_field(item, "pluginId").unwrap_or("undefined");
            let id = str_field(item, "id").unwrap_or("undefined");
            Some(format!("{plugin_id}/{id}"))
        }
        _ => None,
    }
}
