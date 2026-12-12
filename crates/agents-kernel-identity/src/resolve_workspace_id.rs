//! Port of `resolveWorkspaceIdForPath` from
//! `packages/server/src/server/resolve-workspace-id-for-path.ts`.
//!
//! `path.resolve` is POSIX here (the daemon's paths are POSIX); the
//! input `cwd` is expected already absolute at the call sites, and the
//! port resolves relative inputs against an explicit `process_cwd`
//! instead of the host process cwd. `homedir()` is likewise explicit.

use serde_json::Value;

fn resolve(cwd: &str, p: &str) -> String {
    agents_kernel_git::git_rev_parse_path::posix_resolve(cwd, p)
}

fn archived_at(workspace: &Value) -> bool {
    workspace.get("archivedAt").is_some_and(|v| !v.is_null())
}

/// `resolveWorkspaceIdForPath(cwd, workspaces, homedir, processCwd)`.
/// Workspaces are JSON records; returns the workspaceId or null.
pub fn resolve_workspace_id_for_path(
    cwd: &str,
    workspaces: &[Value],
    homedir: &str,
    process_cwd: &str,
) -> Option<String> {
    let resolved_cwd = resolve(process_cwd, cwd);
    let mut first_exact: Option<&Value> = None;
    for workspace in workspaces {
        let ws_cwd = workspace.get("cwd").and_then(Value::as_str).unwrap_or("");
        if resolve(process_cwd, ws_cwd) == resolved_cwd {
            if !archived_at(workspace) {
                return workspace
                    .get("workspaceId")
                    .and_then(Value::as_str)
                    .map(str::to_string);
            }
            first_exact = first_exact.or(Some(workspace));
        }
    }
    if let Some(exact) = first_exact {
        return exact
            .get("workspaceId")
            .and_then(Value::as_str)
            .map(str::to_string);
    }

    let user_home = resolve(process_cwd, homedir);
    let mut best_len = 0usize;
    let mut best: Option<&Value> = None;
    for workspace in workspaces {
        if archived_at(workspace) {
            continue;
        }
        let ws_cwd_raw = workspace.get("cwd").and_then(Value::as_str).unwrap_or("");
        let ws_cwd = resolve(process_cwd, ws_cwd_raw);
        if ws_cwd == user_home {
            continue;
        }
        let prefix = if ws_cwd.ends_with('/') {
            ws_cwd.clone()
        } else {
            format!("{ws_cwd}/")
        };
        if !resolved_cwd.starts_with(&prefix) {
            continue;
        }
        if ws_cwd.len() > best_len {
            best_len = ws_cwd.len();
            best = Some(workspace);
        }
    }
    best.and_then(|w| {
        w.get("workspaceId")
            .and_then(Value::as_str)
            .map(str::to_string)
    })
}
