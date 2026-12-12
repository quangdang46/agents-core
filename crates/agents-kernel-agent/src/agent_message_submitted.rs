//! Port of `packages/server/src/server/agent/agent-messages/internal/submitted.ts`.
//!
//! Works over timeline JSON items/candidates. `projectedMessageIds` logic is
//! mirrored locally (user_message ids + tool_call paseo-agent-message/change-request prefixes).

use serde_json::Value;

pub fn projected_message_ids(item: &Value) -> Vec<String> {
    let item_type = item.get("type").and_then(Value::as_str).unwrap_or("");
    if item_type == "user_message" {
        let mut out = Vec::new();
        if let Some(id) = item.get("clientMessageId").and_then(Value::as_str) {
            out.push(id.to_string());
        }
        if let Some(id) = item.get("messageId").and_then(Value::as_str) {
            out.push(id.to_string());
        }
        return out;
    }
    if item_type != "tool_call" {
        return Vec::new();
    }
    let call_id = item.get("callId").and_then(Value::as_str).unwrap_or("");
    for prefix in ["paseo-agent-message:", "paseo-change-request:"] {
        if let Some(rest) = call_id.strip_prefix(prefix) {
            return vec![rest.to_string()];
        }
    }
    Vec::new()
}

fn js_trim(s: &str) -> &str {
    agents_kernel_js::js_text::js_trim(s)
}

/// `findSubmitted(history, candidates)` -> submitted candidate ids in input order.
pub fn find_submitted(history: &[Value], candidates: &[Value]) -> Vec<String> {
    let mut projected: Vec<String> = Vec::new();
    for item in history {
        projected.extend(projected_message_ids(item));
    }
    let mut submitted: Vec<String> = Vec::new();
    for candidate in candidates {
        let Some(id) = candidate.get("id").and_then(Value::as_str) else {
            continue;
        };
        if projected.iter().any(|p| p == id) {
            submitted.push(id.to_string());
        }
    }

    if candidates.len() == 1 {
        let only = &candidates[0];
        let source_is_null = only.get("source").is_some_and(Value::is_null);
        if source_is_null {
            let last_user = history
                .iter()
                .rev()
                .find(|item| item.get("type").and_then(Value::as_str) == Some("user_message"));
            if let Some(last) = last_user {
                let no_client_id = last.get("clientMessageId").is_none()
                    || last.get("clientMessageId").is_some_and(Value::is_null);
                let last_text = last.get("text").and_then(Value::as_str).unwrap_or("");
                let only_text = only.get("text").and_then(Value::as_str).unwrap_or("");
                let only_id = only.get("id").and_then(Value::as_str).unwrap_or("");
                if no_client_id && js_trim(last_text) == js_trim(only_text) {
                    if !submitted.iter().any(|s| s == only_id) {
                        submitted.push(only_id.to_string());
                    }
                }
            }
        }
    }
    submitted
}
