//! Port of `packages/server/src/server/daemon-e2e/send-while-running-stuck-test-utils.ts`.
//!
//! `ponytail:` TS reads `snapshot.updatedAt` via `new Date(...).getTime()`;
//! this port takes epoch-ms numbers so callers own parsing. Upgrade path: accept
//! an ISO string and parse with js_date semantics if a non-test caller needs it.

use serde_json::{json, Value};

/// `applyAgentInputProcessingTransition` over plain values.
pub fn apply_agent_input_processing_transition(
    snapshot_status: &str,
    snapshot_updated_at_ms: f64,
    current_is_processing: bool,
    previous_is_running: bool,
    latest_updated_at_ms: f64,
) -> Value {
    let is_running = snapshot_status == "running";
    if snapshot_updated_at_ms < latest_updated_at_ms {
        // Reconnect flows can deliver an authoritative non-running snapshot
        // whose timestamp predates this client's local "processing started" time.
        // Clear processing to avoid getting stuck even when we miss an edge transition.
        if current_is_processing && !is_running {
            return json!({
                "isProcessing": false,
                "previousIsRunning": false,
                "latestUpdatedAt": latest_updated_at_ms,
            });
        }
        return json!({
            "isProcessing": current_is_processing,
            "previousIsRunning": previous_is_running,
            "latestUpdatedAt": latest_updated_at_ms,
        });
    }

    let was_running = previous_is_running;
    let mut is_processing = current_is_processing;

    if is_processing {
        let has_entered_running = !was_running && is_running;
        let has_fresh_running_update_while_running =
            was_running && is_running && snapshot_updated_at_ms > latest_updated_at_ms;
        let has_stopped_running = was_running && !is_running;

        if has_entered_running || has_fresh_running_update_while_running || has_stopped_running {
            is_processing = false;
        }
    }

    json!({
        "isProcessing": is_processing,
        "previousIsRunning": is_running,
        "latestUpdatedAt": snapshot_updated_at_ms,
    })
}
