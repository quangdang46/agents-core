//! Port of `packages/protocol/src/agent-state-bucket.ts`.
//!
//! Pure classification of an agent's workspace state bucket and list
//! priorities from its lifecycle status and attention signals. Inputs cross
//! as opaque JSON objects (only `status`, `pendingPermissionCount`,
//! `requiresAttention`, `attentionReason`, and `backgroundWork` are read),
//! matching the crate's other units. JS `??` semantics: a JSON `null` reads
//! the field as absent; `backgroundWork` falls back from `runningCount` to
//! `count`, each only when it is a number (the TS `??` chain also falls
//! through on missing keys, which JSON input models as absent).

use serde_json::Value;

fn field<'a>(input: &'a Value, key: &str) -> Option<&'a Value> {
    input.as_object()?.get(key).filter(|v| !v.is_null())
}

fn number_field(input: &Value, key: &str) -> Option<f64> {
    field(input, key).and_then(Value::as_f64)
}

fn string_field<'a>(input: &'a Value, key: &str) -> Option<&'a str> {
    field(input, key).and_then(Value::as_str)
}

/// `isAgentRunning`: status is `"running"`, or the background-work count
/// (`runningCount ?? count ?? 0`) is positive.
pub fn is_agent_running(input: &Value) -> bool {
    if string_field(input, "status") == Some("running") {
        return true;
    }
    let background = field(input, "backgroundWork");
    let count = background
        .and_then(|work| number_field(work, "runningCount").or_else(|| number_field(work, "count")))
        .unwrap_or(0.0);
    count > 0.0
}

fn has_unread_error(input: &Value) -> bool {
    field(input, "requiresAttention") == Some(&Value::Bool(true))
        && string_field(input, "attentionReason") == Some("error")
}

fn has_permission_signal(input: &Value) -> bool {
    number_field(input, "pendingPermissionCount").unwrap_or(0.0) > 0.0
        || string_field(input, "attentionReason") == Some("permission")
}

/// `deriveAgentStateBucket`: needs_input > failed > running > attention >
/// done, where running includes background work.
pub fn derive_agent_state_bucket(input: &Value) -> &'static str {
    if has_permission_signal(input) {
        return "needs_input";
    }
    if has_unread_error(input) {
        return "failed";
    }
    if is_agent_running(input) {
        return "running";
    }
    // TS checks truthiness (`if (input.requiresAttention)`); the wire type
    // is boolean, so only `true` reaches attention.
    if field(input, "requiresAttention") == Some(&Value::Bool(true)) {
        return "attention";
    }
    "done"
}

/// `getWorkspaceStateBucketPriority`: needs_input 0, failed 1, running 2,
/// attention 3, done 4. Unknown buckets fall through to the TS `undefined`
/// lookup, modeled here as `None` (the union is closed in TS).
pub fn get_workspace_state_bucket_priority(bucket: &str) -> Option<i64> {
    match bucket {
        "needs_input" => Some(0),
        "failed" => Some(1),
        "running" => Some(2),
        "attention" => Some(3),
        "done" => Some(4),
        _ => None,
    }
}

/// `getAgentStatusPriority`: same precedence as the bucket derivation, plus
/// an `initializing` tier (3) ahead of completed agents (4).
pub fn get_agent_status_priority(input: &Value) -> i64 {
    if has_permission_signal(input) {
        return 0;
    }
    if has_unread_error(input) {
        return 1;
    }
    if is_agent_running(input) {
        return 2;
    }
    if string_field(input, "status") == Some("initializing") {
        return 3;
    }
    4
}
