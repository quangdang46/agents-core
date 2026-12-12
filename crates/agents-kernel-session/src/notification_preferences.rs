//! Pure normalization/decision from `packages/protocol/src/notification-preferences.ts`.
//! Zod schemas stay TS-side.

use serde_json::{json, Value};

pub fn default_notification_preferences() -> Value {
    json!({
        "enabled": true,
        "events": {
            "agentPermission": true,
            "agentError": true,
            "agentFinished": false,
            "terminalNeedsInput": true,
            "terminalFinished": false
        },
        "plugins": { "enabled": true, "muted": [] }
    })
}

fn bool_or(obj: &Value, key: &str, default: bool) -> bool {
    match obj.get(key) {
        Some(Value::Bool(b)) => *b,
        _ => default,
    }
}

pub fn normalize_notification_preferences(raw: Option<&Value>) -> Value {
    let defaults = default_notification_preferences();
    let Some(raw) = raw else {
        return defaults;
    };
    if !raw.is_object() {
        return defaults;
    }
    let events_candidate = raw.get("events").filter(|v| v.is_object());
    let plugins_candidate = raw.get("plugins").filter(|v| v.is_object());

    let mut muted: Vec<String> = Vec::new();
    if let Some(arr) = plugins_candidate
        .and_then(|p| p.get("muted"))
        .and_then(Value::as_array)
    {
        for item in arr {
            if let Some(s) = item.as_str() {
                let trimmed = agents_kernel_js::js_text::js_trim(s);
                if !trimmed.is_empty() && !muted.iter().any(|x| x == trimmed) {
                    muted.push(trimmed.to_string());
                }
            }
        }
        muted.sort();
    } else {
        muted = Vec::new();
    }

    let d_events = defaults.get("events").unwrap();
    let d_plugins = defaults.get("plugins").unwrap();
    let ev = |key: &str, dk: &str| -> bool {
        match events_candidate {
            Some(e) => bool_or(
                e,
                key,
                d_events.get(dk).and_then(Value::as_bool).unwrap_or(false),
            ),
            None => d_events.get(dk).and_then(Value::as_bool).unwrap_or(false),
        }
    };
    let enabled = match raw.get("enabled") {
        Some(Value::Bool(b)) => *b,
        _ => defaults
            .get("enabled")
            .and_then(Value::as_bool)
            .unwrap_or(true),
    };
    let plugins_enabled = match plugins_candidate.and_then(|p| p.get("enabled")) {
        Some(Value::Bool(b)) => *b,
        _ => d_plugins
            .get("enabled")
            .and_then(Value::as_bool)
            .unwrap_or(true),
    };

    json!({
        "enabled": enabled,
        "events": {
            "agentPermission": ev("agentPermission", "agentPermission"),
            "agentError": ev("agentError", "agentError"),
            "agentFinished": ev("agentFinished", "agentFinished"),
            "terminalNeedsInput": ev("terminalNeedsInput", "terminalNeedsInput"),
            "terminalFinished": ev("terminalFinished", "terminalFinished"),
        },
        "plugins": {
            "enabled": plugins_enabled,
            "muted": muted,
        }
    })
}

pub fn should_deliver_notification(prefs: &Value, target: &Value) -> bool {
    if prefs.get("enabled").and_then(Value::as_bool) != Some(true) {
        return false;
    }
    let kind = target.get("kind").and_then(Value::as_str).unwrap_or("");
    match kind {
        "agent" => {
            let reason = target.get("reason").and_then(Value::as_str).unwrap_or("");
            let events = prefs.get("events");
            match reason {
                "permission" => events
                    .and_then(|e| e.get("agentPermission"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                "error" => events
                    .and_then(|e| e.get("agentError"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                "finished" => events
                    .and_then(|e| e.get("agentFinished"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                _ => false,
            }
        }
        "terminal" => {
            let reason = target.get("reason").and_then(Value::as_str).unwrap_or("");
            let events = prefs.get("events");
            match reason {
                "needs_input" => events
                    .and_then(|e| e.get("terminalNeedsInput"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                "finished" => events
                    .and_then(|e| e.get("terminalFinished"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                _ => false,
            }
        }
        "plugin" => {
            let plugins = prefs.get("plugins");
            if plugins
                .and_then(|p| p.get("enabled"))
                .and_then(Value::as_bool)
                != Some(true)
            {
                return false;
            }
            let plugin_id = target.get("pluginId").and_then(Value::as_str).unwrap_or("");
            let muted = plugins
                .and_then(|p| p.get("muted"))
                .and_then(Value::as_array);
            match muted {
                Some(arr) => !arr.iter().any(|v| v.as_str() == Some(plugin_id)),
                None => true,
            }
        }
        _ => false,
    }
}
