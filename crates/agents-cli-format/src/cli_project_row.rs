//! Port of `packages/cli/src/commands/project/shared.ts` (row mapping).

use serde_json::{json, Value};

/// `toProjectRow(project)`.
pub fn to_project_row(project: &Value) -> Value {
    json!({
        "projectId": project.get("projectId").cloned().unwrap_or(Value::Null),
        "name": project.get("projectDisplayName").cloned().unwrap_or(Value::Null),
        "kind": project.get("projectKind").cloned().unwrap_or(Value::Null),
        "path": project.get("projectRootPath").cloned().unwrap_or(Value::Null),
    })
}
