//! Port of `readPluginOptionState` from
//! `packages/server/src/server/agent/plugin-provider-options.ts`.
//!
//! The modern branch (`controls`/`providerOptions` present) copies
//! controls (select choices deep-copied one level, like TS spread) and
//! options; the legacy branch maps settings to controls/options.
//! COMPAT(plugin-provider-settings): added in v0.1 (Rust port),
//! remove after 2027-06-01. The legacy settings branch is
//! preserved as-is until then.

use serde_json::{json, Map, Value};

fn to_control(control: &Value) -> Value {
    let mut out = match control.as_object() {
        Some(map) => map.clone(),
        None => return Value::Null,
    };
    if control.get("type").and_then(Value::as_str) != Some("toggle") {
        if let Some(choices) = control.get("choices").and_then(Value::as_array) {
            let copied: Vec<Value> = choices
                .iter()
                .map(|choice| match choice.as_object() {
                    Some(map) => Value::Object(map.clone()),
                    None => choice.clone(),
                })
                .collect();
            out.insert("choices".to_string(), Value::Array(copied));
        }
    }
    Value::Object(out)
}

/// `readPluginOptionState(config)`.
pub fn read_plugin_option_state(config: &Value) -> Value {
    let has_controls = config.get("controls").is_some_and(|v| !v.is_null());
    let has_options = config.get("providerOptions").is_some_and(|v| !v.is_null());
    if has_controls || has_options {
        let controls: Vec<Value> = config
            .get("controls")
            .and_then(Value::as_array)
            .map(|arr| arr.iter().map(to_control).collect())
            .unwrap_or_default();
        let options = config
            .get("providerOptions")
            .and_then(Value::as_object)
            .cloned()
            .map(Value::Object)
            .unwrap_or_else(|| Value::Object(Map::new()));
        return json!({"controls": controls, "options": options, "legacySettings": false});
    }

    let settings: Vec<Value> = config
        .get("settings")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut controls = Vec::new();
    let mut options = Map::new();
    for setting in &settings {
        let id = setting.get("id").and_then(Value::as_str).unwrap_or("");
        let label = setting.get("label").cloned().unwrap_or(Value::Null);
        let description = setting
            .get("description")
            .and_then(Value::as_str)
            .filter(|d| !d.is_empty());
        let mut control = Map::new();
        if setting.get("type").and_then(Value::as_str) == Some("toggle") {
            control.insert("type".to_string(), Value::String("toggle".to_string()));
            control.insert("key".to_string(), Value::String(id.to_string()));
            control.insert("label".to_string(), label);
            if let Some(description) = description {
                control.insert(
                    "description".to_string(),
                    Value::String(description.to_string()),
                );
            }
        } else {
            control.insert("type".to_string(), Value::String("select".to_string()));
            control.insert("key".to_string(), Value::String(id.to_string()));
            control.insert("label".to_string(), label);
            if let Some(description) = description {
                control.insert(
                    "description".to_string(),
                    Value::String(description.to_string()),
                );
            }
            let choices: Vec<Value> = setting
                .get("options")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .map(|option| {
                            json!({
                                "value": option.get("value").cloned().unwrap_or(Value::Null),
                                "label": option.get("label").cloned().unwrap_or(Value::Null),
                            })
                        })
                        .collect()
                })
                .unwrap_or_default();
            control.insert("choices".to_string(), Value::Array(choices));
        }
        controls.push(Value::Object(control));
        options.insert(
            id.to_string(),
            setting.get("value").cloned().unwrap_or(Value::Null),
        );
    }
    json!({"controls": controls, "options": Value::Object(options), "legacySettings": true})
}
