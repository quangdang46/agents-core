//! Port of `isReply` from
//! `packages/server/src/server/session/owned-subscriptions/replies.ts`.
//! The `exceptions`/`statuses` declaration tables are protocol convention
//! data transcribed from the TS source; the correlated-type machinery there
//! is compile-time only and has no runtime counterpart to port.

use serde_json::Value;

const EXCEPTIONS: &[(&str, &[&str])] = &[
    ("pong", &["ping"]),
    ("agent_archived", &["archive_agent_request"]),
    ("agent_deleted", &["delete_agent_request"]),
    ("agent_permission_resolved", &["agent_permission_response"]),
    ("terminals_changed", &["subscribe_terminals_request"]),
    ("usage.list_reports.update", &["usage.list_reports.request"]),
    ("daemon.update.progress", &["daemon.update.request"]),
    ("transcription_result", &[]),
    ("checkout_status_update", &[]),
];

const STATUSES: &[(&str, &[&str])] = &[
    ("agent_created", &["create_agent_request"]),
    (
        "agent_create_failed",
        &["create_agent_request", "import_agent_request"],
    ),
    (
        "agent_resumed",
        &["resume_agent_request", "import_agent_request"],
    ),
    ("agent_refreshed", &["refresh_agent_request"]),
    ("restart_requested", &["restart_server_request"]),
    ("shutdown_requested", &["shutdown_server_request"]),
];

fn js_strict_eq(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => x.as_f64() == y.as_f64(),
        _ => a == b,
    }
}

/// `isReply(request, message)`.
pub fn is_reply(request: &Value, message: &Value) -> bool {
    let Some(req) = request.as_object() else {
        return false;
    };
    if !req.contains_key("requestId") {
        return false;
    }
    let Some(payload) = message.get("payload").and_then(Value::as_object) else {
        return false;
    };
    if !payload.contains_key("requestId") {
        return false;
    }
    if !js_strict_eq(&payload["requestId"], &req["requestId"]) {
        return false;
    }
    let req_type = req.get("type").and_then(Value::as_str).unwrap_or("");
    let msg_type = message.get("type").and_then(Value::as_str).unwrap_or("");
    if msg_type == "rpc_error" {
        return match (payload.get("requestType"), req.get("type")) {
            (Some(a), Some(b)) => js_strict_eq(a, b),
            (None, None) => true,
            _ => false,
        };
    }
    let (key, declared): (String, &[(&str, &[&str])]) = if msg_type == "status" {
        (
            payload
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("\u{0}missing")
                .to_string(),
            STATUSES,
        )
    } else {
        (msg_type.to_string(), EXCEPTIONS)
    };
    for (declared_key, list) in declared {
        if *declared_key == key {
            return list.contains(&req_type);
        }
    }
    if msg_type == "status" {
        return false;
    }
    if let Some(base) = req_type.strip_suffix(".request") {
        return msg_type == format!("{base}.response");
    }
    if let Some(base) = req_type.strip_suffix("_request") {
        return msg_type == format!("{base}_response");
    }
    if req_type.contains('/') {
        return msg_type == format!("{req_type}/response");
    }
    msg_type == format!("{req_type}_response")
}
