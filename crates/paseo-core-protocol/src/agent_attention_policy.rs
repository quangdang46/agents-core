//! Port of `computeNotificationPlan` from
//! `packages/server/src/server/agent-attention-policy.ts`.

use serde_json::{json, Value};

pub const PRESENCE_THRESHOLD_MS: i64 = 180_000;

fn focused_on_target(state: &Value, target: Option<&Value>) -> bool {
    let Some(target) = target else {
        return false;
    };
    match target.get("kind").and_then(Value::as_str) {
        Some("agent") => {
            state.get("focusedAgentId").and_then(Value::as_str)
                == target.get("id").and_then(Value::as_str)
        }
        Some("terminal") => {
            state.get("focusedTerminalId").and_then(Value::as_str)
                == target.get("id").and_then(Value::as_str)
        }
        _ => false,
    }
}

/// `computeNotificationPlan({allStates, focusTarget, nowMs})`.
pub fn compute_notification_plan(
    all_states: &[Value],
    focus_target: Option<&Value>,
    now_ms: i64,
) -> Value {
    let mut most_recent_index: Option<i64> = None;
    let mut most_recent_at: i64 = i64::MIN;
    for (index, state) in all_states.iter().enumerate() {
        let clamped = state
            .get("lastActivityAtMs")
            .and_then(Value::as_i64)
            .map(|v| v.min(now_ms));
        let Some(clamped) = clamped else { continue };
        if now_ms - clamped > PRESENCE_THRESHOLD_MS {
            continue;
        }
        if state.get("appVisible").and_then(Value::as_bool) == Some(true)
            && focused_on_target(state, focus_target)
        {
            return json!({"inAppRecipientIndex": null});
        }
        if clamped > most_recent_at {
            most_recent_index = Some(index as i64);
            most_recent_at = clamped;
        }
    }
    json!({"inAppRecipientIndex": most_recent_index})
}
