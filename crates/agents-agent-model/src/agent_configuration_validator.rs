//! Port of `validateAgentConfigurationAgainstProvider` from
//! `packages/server/src/server/agent/agent-configuration-validator.ts`.
//!
//! `filterSelectableAgentModels` is inlined (models with
//! `isSelectable !== false`). Issues keep TS order: model, modeId,
//! thinkingOptionId.

use serde_json::{json, Value};

fn str_field<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(Value::as_str)
}

fn present(v: &Value, key: &str) -> Option<String> {
    // TS truthiness: non-empty string only (model/modeId are strings).
    str_field(v, key)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// `validateAgentConfigurationAgainstProvider(input, provider)`.
pub fn validate_agent_configuration(input: &Value, provider: &Value) -> Vec<Value> {
    let provider_name = str_field(input, "provider").unwrap_or("");
    let models: Vec<Value> = provider
        .get("models")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter(|m| m.get("isSelectable").and_then(Value::as_bool) != Some(false))
                .cloned()
                .collect()
        })
        .unwrap_or_default();

    let requested_model = present(input, "model");
    let selected_model: Option<Value> = match &requested_model {
        Some(requested) => models.iter().find(|m| {
            str_field(m, "id") == Some(requested.as_str())
                || m.get("aliases")
                    .and_then(Value::as_array)
                    .is_some_and(|aliases| {
                        aliases
                            .iter()
                            .any(|a| a.as_str() == Some(requested.as_str()))
                    })
        }),
        None => models
            .iter()
            .find(|m| m.get("isDefault").and_then(Value::as_bool) == Some(true))
            .or_else(|| models.first()),
    }
    .cloned();

    let mut issues = Vec::new();
    if let Some(requested) = &requested_model {
        if selected_model.is_none() {
            issues.push(json!({
                "path": ["model"],
                "message": format!("Model '{requested}' is not available for provider '{provider_name}'"),
            }));
        }
    }
    if let Some(mode_id) = present(input, "modeId") {
        let known = provider
            .get("modes")
            .and_then(Value::as_array)
            .is_some_and(|modes| {
                modes
                    .iter()
                    .any(|m| str_field(m, "id") == Some(mode_id.as_str()))
            });
        if !known {
            issues.push(json!({
                "path": ["modeId"],
                "message": format!("Mode '{mode_id}' is not available for provider '{provider_name}'"),
            }));
        }
    }
    if let Some(thinking_id) = present(input, "thinkingOptionId") {
        let known = selected_model.as_ref().is_some_and(|model| {
            model
                .get("thinkingOptions")
                .and_then(Value::as_array)
                .is_some_and(|opts| {
                    opts.iter()
                        .any(|o| str_field(o, "id") == Some(thinking_id.as_str()))
                })
        });
        if !known {
            issues.push(json!({
                "path": ["thinkingOptionId"],
                "message": format!("Thinking option '{thinking_id}' is not available for provider '{provider_name}'"),
            }));
        }
    }
    issues
}
