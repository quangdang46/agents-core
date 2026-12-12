//! Port of `packages/server/src/server/workspace-registry-model.ts`.
//!
//! The pure mapping functions only. `generateWorkspaceId` /
//! `generateProjectId` are intentionally NOT ported: they use
//! `node:crypto` `randomBytes` entropy. The napi surface takes explicit
//! dependency-shaped inputs (checkout/workspace JSON values) so the
//! decision logic stays pure and diffable.

use serde_json::{json, Value};

fn str_field<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(Value::as_str)
}

fn bool_field(v: &Value, key: &str) -> bool {
    v.get(key).and_then(Value::as_bool).unwrap_or(false)
}

fn trim_head_branch(branch: Option<&str>) -> Option<String> {
    let normalized = branch.map(agents_kernel_js::js_text::js_trim)?;
    if !normalized.is_empty() && !normalized.eq_ignore_ascii_case("head") {
        Some(normalized.to_string())
    } else {
        None
    }
}

/// `deriveProjectKind`.
pub fn derive_project_kind(checkout: &Value) -> &'static str {
    if bool_field(checkout, "isGit") {
        "git"
    } else {
        "non_git"
    }
}

/// `deriveWorkspaceKind`.
pub fn derive_workspace_kind(checkout: &Value) -> &'static str {
    if !bool_field(checkout, "isGit") {
        return "directory";
    }
    if checkout.get("mainRepoRoot").is_some_and(|v| !v.is_null()) {
        "worktree"
    } else {
        "local_checkout"
    }
}

/// `deriveWorkspaceDisplayName`.
pub fn derive_workspace_display_name(cwd: &str, checkout: &Value) -> String {
    let branch = checkout
        .get("currentBranch")
        .and_then(Value::as_str)
        .map(agents_kernel_js::js_text::js_trim);
    if let Some(branch) = branch {
        if !branch.is_empty() && !branch.eq_ignore_ascii_case("head") {
            return branch.to_string();
        }
    }
    // cwd.replace(/\\/g, "/").split("/").filter(Boolean), last segment, else cwd
    let normalized = cwd.replace('\\', "/");
    normalized
        .split('/')
        .filter(|s| !s.is_empty())
        .last()
        .unwrap_or(cwd)
        .to_string()
}

/// `initialWorkspacePlacement`.
pub fn initial_workspace_placement(input: &Value) -> Value {
    if input.get("source").and_then(Value::as_str) == Some("created_worktree") {
        let cwd = str_field(input, "cwd").unwrap_or("");
        let branch = str_field(input, "branch");
        let display_name = match branch {
            Some(b) if !b.is_empty() => b.to_string(),
            _ => cwd.to_string(),
        };
        return json!({
            "cwd": cwd,
            "kind": "worktree",
            "displayName": display_name,
            "branch": branch,
            "worktreeRoot": input.get("worktreeRoot").cloned().unwrap_or(Value::Null),
            "baseBranch": input.get("baseBranch").cloned().unwrap_or(Value::Null),
            "isPaseoOwnedWorktree": true,
            "mainRepoRoot": input.get("mainRepoRoot").cloned().unwrap_or(Value::Null),
        });
    }
    let cwd = str_field(input, "cwd").unwrap_or("").to_string();
    let checkout = input.get("checkout").cloned().unwrap_or(Value::Null);
    let branch = trim_head_branch(checkout.get("currentBranch").and_then(Value::as_str));
    let is_git = bool_field(&checkout, "isGit");
    json!({
        "cwd": cwd,
        "kind": derive_workspace_kind(&checkout),
        "displayName": derive_workspace_display_name(&cwd, &checkout),
        "branch": branch,
        "worktreeRoot": if is_git {
            checkout.get("worktreeRoot").cloned().unwrap_or_else(|| Value::String(cwd.clone()))
        } else { Value::Null },
        "baseBranch": Value::Null,
        "isPaseoOwnedWorktree": is_git && bool_field(&checkout, "isPaseoOwnedWorktree"),
        "mainRepoRoot": if is_git {
            checkout.get("mainRepoRoot").cloned().unwrap_or(Value::Null)
        } else { Value::Null },
    })
}

/// `reconcileWorkspacePlacement`. Returns `{"workspace":…, "fields":…}` or null.
pub fn reconcile_workspace_placement(
    workspace: &Value,
    checkout: Option<&Value>,
    updated_at: &str,
) -> Option<Value> {
    let checkout = checkout?;
    let cwd = str_field(workspace, "cwd").unwrap_or("").to_string();
    let observed = initial_workspace_placement(&json!({
        "source": "checkout",
        "cwd": cwd,
        "checkout": checkout,
    }));

    let keys_and_values: [(&str, Value); 5] = [
        ("kind", observed["kind"].clone()),
        ("branch", observed["branch"].clone()),
        ("worktreeRoot", observed["worktreeRoot"].clone()),
        (
            "isPaseoOwnedWorktree",
            observed["isPaseoOwnedWorktree"].clone(),
        ),
        ("mainRepoRoot", observed["mainRepoRoot"].clone()),
    ];
    let mut fields = serde_json::Map::new();
    for (key, value) in keys_and_values {
        let current = workspace.get(key).cloned().unwrap_or(Value::Null);
        if current != value {
            fields.insert(key.to_string(), value);
        }
    }
    if fields.is_empty() {
        return None;
    }
    let mut merged = match workspace {
        Value::Object(m) => m.clone(),
        _ => serde_json::Map::new(),
    };
    for (k, v) in &fields {
        merged.insert(k.clone(), v.clone());
    }
    merged.insert(
        "updatedAt".to_string(),
        Value::String(updated_at.to_string()),
    );
    Some(json!({
        "workspace": Value::Object(merged),
        "fields": Value::Object(fields),
    }))
}

/// `checkoutFromPersistedWorkspacePlacement`.
pub fn checkout_from_persisted_workspace_placement(
    workspace: &Value,
    fallback_branch: Option<&Value>,
    fallback_worktree_root: Option<&Value>,
) -> Value {
    if workspace.get("kind").and_then(Value::as_str) == Some("directory") {
        return json!({
            "cwd": workspace.get("cwd").cloned().unwrap_or(Value::Null),
            "isGit": false,
            "currentBranch": Value::Null,
            "remoteUrl": Value::Null,
            "worktreeRoot": Value::Null,
            "isPaseoOwnedWorktree": false,
            "mainRepoRoot": Value::Null,
        });
    }
    let cwd_value = workspace.get("cwd").cloned().unwrap_or(Value::Null);
    let current_branch = workspace
        .get("branch")
        .cloned()
        .filter(|v| !v.is_null())
        .or_else(|| fallback_branch.cloned().filter(|v| !v.is_null()))
        .unwrap_or(Value::Null);
    let worktree_root = workspace
        .get("worktreeRoot")
        .cloned()
        .filter(|v| !v.is_null())
        .or_else(|| fallback_worktree_root.cloned().filter(|v| !v.is_null()))
        .unwrap_or_else(|| cwd_value.clone());
    let paseo_owned = bool_field(workspace, "isPaseoOwnedWorktree");
    let main_repo_root = workspace
        .get("mainRepoRoot")
        .cloned()
        .unwrap_or(Value::Null);
    if paseo_owned && !main_repo_root.is_null() {
        return json!({
            "cwd": cwd_value,
            "currentBranch": current_branch,
            "remoteUrl": Value::Null,
            "worktreeRoot": worktree_root,
            "isGit": true,
            "isPaseoOwnedWorktree": true,
            "mainRepoRoot": main_repo_root,
        });
    }
    json!({
        "cwd": cwd_value,
        "currentBranch": current_branch,
        "remoteUrl": Value::Null,
        "worktreeRoot": worktree_root,
        "isGit": true,
        "isPaseoOwnedWorktree": false,
        "mainRepoRoot": main_repo_root,
    })
}

/// `checkoutLiteFromGitSnapshot`.
pub fn checkout_lite_from_git_snapshot(cwd: &str, git: &Value) -> Value {
    if !bool_field(git, "isGit") {
        return json!({
            "cwd": cwd,
            "isGit": false,
            "currentBranch": Value::Null,
            "remoteUrl": Value::Null,
            "worktreeRoot": Value::Null,
            "isPaseoOwnedWorktree": false,
            "mainRepoRoot": Value::Null,
        });
    }
    let paseo_owned = bool_field(git, "isPaseoOwnedWorktree");
    let main_repo_root = git.get("mainRepoRoot").cloned().unwrap_or(Value::Null);
    let has_main = !main_repo_root.is_null();
    json!({
        "cwd": cwd,
        "isGit": true,
        "currentBranch": git.get("currentBranch").cloned().unwrap_or(Value::Null),
        "remoteUrl": git.get("remoteUrl").cloned().unwrap_or(Value::Null),
        "worktreeRoot": git.get("repoRoot").cloned().filter(|v| !v.is_null())
            .unwrap_or_else(|| Value::String(cwd.to_string())),
        "isPaseoOwnedWorktree": paseo_owned && has_main,
        "mainRepoRoot": main_repo_root,
    })
}
