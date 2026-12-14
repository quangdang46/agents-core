//! Pure hook-format helpers shared by Claude/Codex settings formats
//! (`packages/agent-hooks/src/claude/claude-settings.ts`,
//!  `packages/agent-hooks/src/codex/codex-settings.ts`).
//! Command builders are passed in as strings; file IO stays TS.

use serde_json::Value;

pub fn is_record(v: &Value) -> bool {
    v.is_object()
}

pub fn normalize_hooks(value: Option<&Value>) -> serde_json::Map<String, Value> {
    match value {
        Some(Value::Object(m)) => m.clone(),
        _ => serde_json::Map::new(),
    }
}

pub fn normalize_matchers(value: Option<&Value>) -> Vec<Value> {
    match value {
        Some(Value::Array(arr)) => arr.iter().filter(|v| v.is_object()).cloned().collect(),
        _ => Vec::new(),
    }
}

pub fn normalize_command_hooks(value: Option<&Value>) -> Vec<Value> {
    match value {
        Some(Value::Array(arr)) => arr.iter().filter(|v| v.is_object()).cloned().collect(),
        _ => Vec::new(),
    }
}

pub fn command_contains_marker(hook: &Value, marker: &str, windows: bool) -> bool {
    let cmd_has = hook
        .get("command")
        .and_then(|v| v.as_str())
        .is_some_and(|s| s.contains(marker));
    if !windows {
        return cmd_has;
    }
    let win_has = hook
        .get("commandWindows")
        .and_then(|v| v.as_str())
        .is_some_and(|s| s.contains(marker))
        || hook
            .get("command_windows")
            .and_then(|v| v.as_str())
            .is_some_and(|s| s.contains(marker));
    cmd_has || win_has
}

pub fn remove_agents_hooks(value: Option<&Value>, marker: &str, windows: bool) -> Vec<Value> {
    let mut entries: Vec<Value> = Vec::new();
    for entry in normalize_matchers(value) {
        let hooks_value = entry.get("hooks");
        let kept: Vec<Value> = normalize_command_hooks(hooks_value)
            .into_iter()
            .filter(|h| !command_contains_marker(h, marker, windows))
            .collect();
        if !kept.is_empty() {
            let mut next = entry.as_object().cloned().unwrap_or_default();
            next.insert("hooks".to_string(), Value::Array(kept));
            entries.push(Value::Object(next));
        }
    }
    entries
}

pub fn hooks_config_is_installed(
    hooks: &Value,
    events: &[String],
    marker: &str,
    windows: bool,
) -> bool {
    events.iter().all(|event| {
        let matchers = normalize_matchers(hooks.get(event));
        if windows {
            matchers.iter().any(|entry| {
                normalize_command_hooks(entry.get("hooks"))
                    .iter()
                    .any(|hook| {
                        let cmd = hook
                            .get("command")
                            .and_then(|v| v.as_str())
                            .is_some_and(|s| s.contains(marker));
                        let win = hook
                            .get("commandWindows")
                            .and_then(|v| v.as_str())
                            .is_some_and(|s| s.contains(marker))
                            || hook
                                .get("command_windows")
                                .and_then(|v| v.as_str())
                                .is_some_and(|s| s.contains(marker));
                        cmd && win
                    })
            })
        } else {
            matchers.iter().any(|entry| {
                normalize_command_hooks(entry.get("hooks"))
                    .iter()
                    .any(|hook| command_contains_marker(hook, marker, false))
            })
        }
    })
}
