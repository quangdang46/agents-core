//! Port of `packages/server/src/server/agent/unattended-permission-policy.ts`.
//!
//! The async parent lookup becomes an explicit id -> agent map (the TS
//! `lookupAgent` callback), keeping the visited-set walk pure.

use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

pub const UNATTENDED_HUB_PERMISSION_DENY_MESSAGE: &str = "This is an unattended automated run with no person present to approve tool permissions or interactive prompts. Rewrite or replace the command so it runs without requiring approval (for example, avoid wildcard deletes like `rm -rf ./*` or interactive prompts) and continue.";

/// `buildUnattendedHubPermissionDenyResponse`.
pub fn build_unattended_hub_permission_deny_response() -> Value {
    json!({"behavior": "deny", "message": UNATTENDED_HUB_PERMISSION_DENY_MESSAGE})
}

fn is_daemon_owned(agent: &Value) -> bool {
    agent
        .get("owner")
        .and_then(|owner| owner.get("kind"))
        .and_then(Value::as_str)
        == Some("daemon")
}

/// `isUnattendedHubExecutionAgent` over an explicit lookup map: walks
/// parent labels from `agent` until a daemon-owned ancestor, a missing
/// parent, or a cycle.
pub fn is_unattended_hub_execution_agent(agent: &Value, parents: &HashMap<String, Value>) -> bool {
    let mut visited: HashSet<String> = HashSet::new();
    if let Some(id) = agent.get("id").and_then(Value::as_str) {
        visited.insert(id.to_string());
    }
    let mut current: Option<Value> = Some(agent.clone());
    while let Some(node) = current {
        if is_daemon_owned(&node) {
            return true;
        }
        let parent_id = crate::agent_labels::get_parent_agent_id_from_labels(node.get("labels"));
        let Some(parent_id) = parent_id else {
            return false;
        };
        if visited.contains(&parent_id) {
            return false;
        }
        visited.insert(parent_id.clone());
        current = parents.get(&parent_id).cloned();
    }
    false
}
