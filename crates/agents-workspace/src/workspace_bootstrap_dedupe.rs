//! Port of `shouldEmitPendingBootstrapUpdate` from
//! `packages/server/src/server/workspace-bootstrap-dedupe.ts`.

use serde_json::Value;

fn entered_at(v: &Value) -> Option<&str> {
    v.get("statusEnteredAt").and_then(Value::as_str)
}

fn activity_ms(v: &Value) -> Option<i64> {
    v.get("activityAtMs").and_then(Value::as_i64)
}

/// `shouldEmitPendingBootstrapUpdate({snapshot, update})`.
pub fn should_emit_pending_bootstrap_update(snapshot: Option<&Value>, update: &Value) -> bool {
    let Some(snapshot) = snapshot else {
        return true;
    };
    fn status_of(v: &Value) -> &str {
        v.get("status").and_then(Value::as_str).unwrap_or("")
    }
    if status_of(snapshot) != status_of(update) {
        return true;
    }
    if entered_at(snapshot) != entered_at(update) {
        return true;
    }
    let Some(update_activity) = activity_ms(update) else {
        return false;
    };
    match activity_ms(snapshot) {
        None => true,
        Some(snapshot_activity) => update_activity > snapshot_activity,
    }
}
