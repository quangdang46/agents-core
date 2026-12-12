//! Port of the pure parts of `packages/agent-hooks/src/claude/claude.ts`:
//! the event -> activity-state map and the `idle_prompt` notification
//! check (the provider install strategy is file IO, not ported — same
//! split as `agent_hook_state` for opencode/codex).

/// `CLAUDE_EVENT_STATES[event] ?? null` (Notification handled separately).
pub fn claude_hook_activity_state(event: &str) -> Option<&'static str> {
    match event {
        "UserPromptSubmit" => Some("running"),
        "Stop" | "StopFailure" | "SessionEnd" => Some("idle"),
        _ => None,
    }
}

/// `isIdlePrompt`: parses the notification JSON; true only for
/// `notification_type === "idle_prompt"`.
pub fn claude_is_idle_prompt(raw: Option<&str>) -> bool {
    let Some(raw) = raw.filter(|s| !s.is_empty()) else {
        return false;
    };
    match serde_json::from_str::<serde_json::Value>(raw) {
        Ok(value) => value.get("notification_type").and_then(|v| v.as_str()) == Some("idle_prompt"),
        Err(_) => false,
    }
}

/// Full `resolveActivity` decision with the stdin read made explicit:
/// `None` raw means the read produced nothing (or isTTY short-circuited).
pub fn claude_hook_resolve_activity(
    event: &str,
    raw_notification: Option<&str>,
) -> Option<&'static str> {
    if event == "Notification" {
        return if claude_is_idle_prompt(raw_notification) {
            Some("needs-input")
        } else {
            None
        };
    }
    claude_hook_activity_state(event)
}
