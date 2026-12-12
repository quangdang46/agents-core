//! Pure state maps for agent hook providers.

/// `opencode` provider event -> activity state.
pub fn opencode_hook_activity_state(event: &str) -> Option<&'static str> {
    match event {
        "session.status.busy" | "session.status.retry" | "permission.replied" => Some("running"),
        "session.status.idle" => Some("idle"),
        "permission.asked" => Some("needs-input"),
        _ => None,
    }
}

/// `codex` provider event -> activity state.
pub fn codex_hook_activity_state(event: &str) -> Option<&'static str> {
    match event {
        "UserPromptSubmit" | "PreToolUse" | "PostToolUse" => Some("running"),
        "PermissionRequest" => Some("needs-input"),
        "Stop" => Some("idle"),
        _ => None,
    }
}
