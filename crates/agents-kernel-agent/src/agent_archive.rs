//! Port of `packages/server/src/server/agent/agent-archive.ts`.
//!
//! Records cross as JSON objects (key order preserved by `preserve_order`,
//! matching the TS spread/assignment order).

use agents_kernel_js::js_date::js_date_parse;
use serde_json::{Map, Value};

/// `buildArchivedAgentRecord` over opaque JSON records.
pub fn build_archived_agent_record(record: &Value, archived_at: &str, updated_at: &str) -> Value {
    let mut next: Map<String, Value> = match record {
        Value::Object(map) => map.clone(),
        _ => Map::new(),
    };
    let current_updated = next
        .get("updatedAt")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let latest = latest_timestamp(&current_updated, updated_at);

    next.insert(
        "archivedAt".to_string(),
        Value::String(archived_at.to_string()),
    );
    next.insert("updatedAt".to_string(), Value::String(latest));
    let status = next.get("lastStatus").cloned();
    if matches!(status.as_ref(), Some(Value::String(s)) if s == "running" || s == "initializing") {
        next.insert("lastStatus".to_string(), Value::String("idle".to_string()));
    }
    next.insert("requiresAttention".to_string(), Value::Bool(false));
    next.insert("attentionReason".to_string(), Value::Null);
    next.insert("attentionTimestamp".to_string(), Value::Null);
    Value::Object(next)
}

/// `Date.parse(archive) > Date.parse(current) ? archive : current`
/// (NaN comparisons are false → keep current).
fn latest_timestamp(current: &str, archive_time: &str) -> String {
    let archive_ms = js_date_parse(archive_time);
    let current_ms = js_date_parse(current);
    match (archive_ms, current_ms) {
        (Some(archive), Some(existing)) if archive > existing => archive_time.to_string(),
        _ => current.to_string(),
    }
}
