//! Port of `packages/protocol/src/terminal-subscription-key.ts`.
//!
//! A subscription is scoped to a `(cwd, workspaceId)` pair; an absent
//! workspaceId (old clients) keys to the cwd alone, and an absent cwd keys
//! to the terminal host. `""` is present, not absent, exactly like TS
//! `undefined` checks.

/// `terminalSubscriptionKey`.
pub fn terminal_subscription_key(cwd: Option<&str>, workspace_id: Option<&str>) -> String {
    match (cwd, workspace_id) {
        (None, None) => "terminal-host".to_string(),
        (None, Some(workspace_id)) => format!("{workspace_id}::terminal-host"),
        (Some(cwd), None) => cwd.to_string(),
        (Some(cwd), Some(workspace_id)) => format!("{workspace_id}::{cwd}"),
    }
}
