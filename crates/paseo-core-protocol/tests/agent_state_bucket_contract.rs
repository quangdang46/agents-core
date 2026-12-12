//! Native contract tests for `agent_state_bucket`, mirroring
//! `packages/protocol/src/agent-state-bucket.test.ts`.

use paseo_core_protocol::agent_state_bucket::{
    derive_agent_state_bucket, get_agent_status_priority, get_workspace_state_bucket_priority,
    is_agent_running,
};
use serde_json::json;

#[test]
fn idle_with_background_work_is_running_but_keeps_precedence() {
    let background = json!({"count": 1});
    assert_eq!(
        derive_agent_state_bucket(&json!({
            "status": "idle", "backgroundWork": background,
            "requiresAttention": true, "attentionReason": "finished",
        })),
        "running"
    );
    assert_eq!(
        derive_agent_state_bucket(&json!({
            "status": "idle", "backgroundWork": background,
            "attentionReason": "permission",
        })),
        "needs_input"
    );
    assert_eq!(
        derive_agent_state_bucket(&json!({"status": "error", "backgroundWork": background})),
        "running"
    );
    assert_eq!(
        derive_agent_state_bucket(&json!({
            "status": "error", "backgroundWork": background,
            "requiresAttention": true, "attentionReason": "error",
        })),
        "failed"
    );
    assert_eq!(
        derive_agent_state_bucket(&json!({"status": "idle", "backgroundWork": {"count": 0}})),
        "done"
    );
}

#[test]
fn passive_background_work_stays_passive() {
    let passive = json!({"status": "idle", "backgroundWork": {"count": 1, "runningCount": 0}});
    assert_eq!(derive_agent_state_bucket(&passive), "done");
    assert_eq!(
        derive_agent_state_bucket(&json!({
            "status": "idle", "backgroundWork": {"count": 1, "runningCount": 0},
            "requiresAttention": true,
        })),
        "attention"
    );
    assert_eq!(
        derive_agent_state_bucket(&json!({
            "status": "running", "backgroundWork": {"count": 1, "runningCount": 0},
        })),
        "running"
    );
    assert_eq!(
        derive_agent_state_bucket(&json!({
            "status": "idle", "backgroundWork": {"count": 2, "runningCount": 1},
        })),
        "running"
    );
    assert_eq!(
        get_agent_status_priority(&passive),
        get_agent_status_priority(&json!({"status": "idle"}))
    );
}

#[test]
fn precedence_chain_matches_ts() {
    assert_eq!(
        derive_agent_state_bucket(&json!({
            "status": "idle", "pendingPermissionCount": 1,
            "requiresAttention": false, "attentionReason": null,
        })),
        "needs_input"
    );
    assert_eq!(
        derive_agent_state_bucket(&json!({
            "status": "idle", "pendingPermissionCount": 0,
            "requiresAttention": true, "attentionReason": "permission",
        })),
        "needs_input"
    );
    assert_eq!(
        derive_agent_state_bucket(&json!({
            "status": "running", "pendingPermissionCount": 0,
            "requiresAttention": true, "attentionReason": "error",
        })),
        "failed"
    );
    assert_eq!(
        derive_agent_state_bucket(&json!({
            "status": "error", "pendingPermissionCount": 0,
            "requiresAttention": false, "attentionReason": null,
        })),
        "done"
    );
    assert_eq!(
        derive_agent_state_bucket(&json!({
            "status": "error", "pendingPermissionCount": 0,
            "requiresAttention": true, "attentionReason": "error",
        })),
        "failed"
    );
    assert_eq!(
        derive_agent_state_bucket(&json!({
            "status": "idle", "pendingPermissionCount": 0,
            "requiresAttention": true, "attentionReason": "finished",
        })),
        "attention"
    );
    assert_eq!(
        derive_agent_state_bucket(&json!({
            "status": "initializing", "pendingPermissionCount": 0,
            "requiresAttention": false, "attentionReason": null,
        })),
        "done"
    );
}

#[test]
fn workspace_bucket_priority_orders_buckets() {
    let mut buckets = ["done", "attention", "running", "failed", "needs_input"];
    buckets.sort_by_key(|b| get_workspace_state_bucket_priority(b).unwrap_or(i64::MAX));
    assert_eq!(
        buckets,
        ["needs_input", "failed", "running", "attention", "done"]
    );
    assert_eq!(get_workspace_state_bucket_priority("bogus"), None);
}

#[test]
fn agent_status_priority_matches_ts() {
    assert!(
        get_agent_status_priority(&json!({"status": "initializing"}))
            < get_agent_status_priority(&json!({"status": "idle"}))
    );
    let permission =
        get_agent_status_priority(&json!({"status": "running", "pendingPermissionCount": 1}));
    assert!(
        permission
            < get_agent_status_priority(&json!({
                "status": "error", "pendingPermissionCount": 0,
                "requiresAttention": true, "attentionReason": "error",
            }))
    );
    assert!(
        permission
            < get_agent_status_priority(&json!({
                "status": "running", "pendingPermissionCount": 0,
            }))
    );
    assert_eq!(
        get_agent_status_priority(&json!({"status": "error", "requiresAttention": false})),
        get_agent_status_priority(&json!({"status": "idle"}))
    );
}

#[test]
fn is_agent_running_null_status_and_counts() {
    assert!(is_agent_running(
        &json!({"status": null, "backgroundWork": {"runningCount": 2}})
    ));
    assert!(!is_agent_running(&json!({"status": null})));
    assert!(!is_agent_running(
        &json!({"status": "idle", "backgroundWork": null})
    ));
}
