//! Port of `toWorkspaceRow` from
//! `packages/cli/src/commands/workspace/shared.ts` (the schema consts are
//! column metadata, not logic, and are not ported).

use serde_json::{json, Value};

/// `toWorkspaceRow`.
pub fn to_workspace_row(workspace: &Value) -> Value {
    json!({
        "workspaceId": workspace.get("id").cloned().unwrap_or(Value::Null),
        "project": workspace.get("projectDisplayName").cloned().unwrap_or(Value::Null),
        "name": workspace.get("name").cloned().unwrap_or(Value::Null),
        "isolation": if workspace.get("workspaceKind").and_then(Value::as_str) == Some("worktree") {
            "worktree"
        } else {
            "local"
        },
        "cwd": workspace.get("workspaceDirectory").cloned().unwrap_or(Value::Null),
        "background": workspace.get("background").and_then(Value::as_bool).unwrap_or(false),
    })
}
