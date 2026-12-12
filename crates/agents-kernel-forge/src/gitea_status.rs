//! Port of `packages/protocol/src/gitea-status.ts`.
//!
//! `warning` maps to `failure`: upstream treats it as not-success, so it
//! blocks merges and must not render as a pass or hang as pending.

/// `mapGiteaCommitState` — lowercase-compared, never trimmed, like TS.
pub fn map_gitea_commit_state(state: &str) -> &'static str {
    match state.to_lowercase().as_str() {
        "success" => "success",
        "failure" | "error" | "warning" => "failure",
        "skipped" => "skipped",
        _ => "pending",
    }
}
