//! Port of `formatFinishNotificationBody` from
//! `packages/server/src/server/agent/finish-subscriptions/internal/notification.ts`.
//! The permission-request JSON is `JSON.stringify(payload, null, 2)` on the
//! TS side; serde pretty-printing matches for this JSON-shaped payload
//! (insertion order via preserve_order). Truncation counts UTF-16 code
//! units like JS `String.length`/`slice`, dropping a trailing lone high
//! surrogate at the cut (a Rust `String` cannot carry it).

use agents_kernel_js::js_text::{js_len, js_trim};
use serde_json::{json, Value};

/// `finishNotificationEvents` reason → event.
pub fn finish_notification_event(reason: &str) -> Option<&'static str> {
    Some(match reason {
        "host unreachable" => "errored",
        "host removed" => "errored",
        "finished" => "finished",
        "errored" => "errored",
        "needs permission" => "permission-required",
        "was closed" => "closed",
        "is unavailable" => "closed",
        "was canceled" => "errored",
        _ => return None,
    })
}

fn pending_work_description(work: &str) -> &'static str {
    match work {
        "turn" => "a turn in progress",
        "background work" => "background work that will wake it",
        "queued messages" => "queued messages",
        "delegated agents" => "agents it is waiting on",
        _ => "",
    }
}

const MESSAGE_LIMIT: usize = 4000;

fn truncate_message(text: &str) -> String {
    if js_len(text) <= MESSAGE_LIMIT {
        return text.to_string();
    }
    let omitted = js_len(text) - MESSAGE_LIMIT;
    let mut units: Vec<u16> = text.encode_utf16().take(MESSAGE_LIMIT).collect();
    if matches!(units.last(), Some(u) if (0xd800..0xdc00).contains(u)) {
        units.pop();
    }
    let head = String::from_utf16_lossy(&units);
    format!("{head}\n[truncated {omitted} chars; use get_agent_activity for the full response]")
}

/// `formatFinishNotificationBody(params)` where params is the JSON shape
/// `{childAgentId, serverId?, title, reason, lastAssistantMessage,
/// permissionRequest?, pendingWork?, followLimit?}`.
pub fn format_finish_notification_body(params: &Value) -> String {
    let child = params
        .get("childAgentId")
        .and_then(Value::as_str)
        .unwrap_or("");
    let server_id = params.get("serverId").and_then(Value::as_str).unwrap_or("");
    let title = params.get("title").and_then(Value::as_str).unwrap_or("");
    let reason = params.get("reason").and_then(Value::as_str).unwrap_or("");
    if reason == "host unreachable" || reason == "host removed" {
        let host = if reason == "host removed" {
            format!("Host {server_id} was removed or is unavailable.")
        } else {
            format!(
                "Could not observe child agent {child} on host {server_id} after three failed attempts."
            )
        };
        return format!(
            "{host}\n\nStatus of child agent {child} ({title}) is unknown.\n\nServer: {server_id}\n\nThis finish subscription has ended. Reassess the delegated work; reconnecting will not resume notifications."
        );
    }
    let mut sections: Vec<String> = vec![format!("Agent {child} ({title}) {reason}.")];
    if !server_id.is_empty() {
        sections.push(format!("Server: {server_id}"));
    }
    if let Some(pending) = params.get("pendingWork").and_then(Value::as_array) {
        if !pending.is_empty() {
            let described: Vec<&str> = pending
                .iter()
                .filter_map(|w| w.as_str())
                .map(pending_work_description)
                .collect();
            sections.push(format!(
                "It still has {}. You will be notified again when it settles, errors, or needs permission.",
                described.join(", ")
            ));
        }
    }
    if params.get("followLimit").and_then(Value::as_bool) == Some(true) {
        sections.push(
            "Paseo stopped following it while it still had pending work. Check the agent with `get_agent_status`."
                .to_string(),
        );
    }
    if reason == "needs permission" {
        if let Some(request) = params.get("permissionRequest").filter(|v| !v.is_null()) {
            let mut payload = serde_json::Map::new();
            payload.insert("agentId".to_string(), json!(child));
            if !server_id.is_empty() {
                payload.insert("serverId".to_string(), json!(server_id));
            }
            payload.insert(
                "requestId".to_string(),
                request.get("id").cloned().unwrap_or(Value::Null),
            );
            payload.insert("request".to_string(), request.clone());
            let pretty = serde_json::to_string_pretty(&Value::Object(payload))
                .unwrap_or_else(|_| "null".to_string());
            sections.push(
                "Respond with `respond_to_permission` using the `agentId` and `requestId` below."
                    .to_string(),
            );
            sections.push(format!(
                "<permission-request>\n{pretty}\n</permission-request>"
            ));
        }
    }
    let last = params
        .get("lastAssistantMessage")
        .and_then(Value::as_str)
        .map(js_trim)
        .unwrap_or("");
    if !last.is_empty() {
        let truncated = truncate_message(last);
        sections.push(format!("<agent-response>\n{truncated}\n</agent-response>"));
    }
    sections.join("\n\n")
}
