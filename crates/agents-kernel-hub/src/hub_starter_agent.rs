//! Port of `packages/cli/src/commands/hub/starter-agent-runtime.ts`.
//! All three fns are pure over provider-snapshot JSON entries.

use serde_json::{json, Value};

fn str_field<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(Value::as_str)
}

fn bool_field(v: &Value, key: &str) -> Option<bool> {
    v.get(key).and_then(Value::as_bool)
}

/// `availableStarterAgentProviders(entries)`.
pub fn available_starter_agent_providers(entries: &[Value]) -> Vec<Value> {
    let mut out: Vec<Value> = Vec::new();
    for entry in entries {
        if str_field(entry, "status") != Some("ready") || bool_field(entry, "enabled") != Some(true)
        {
            continue;
        }
        let models: Vec<Value> = entry
            .get("models")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter(|m| bool_field(m, "isSelectable") != Some(false))
                    .map(|m| {
                        json!({
                            "id": str_field(m, "id").unwrap_or(""),
                            "label": str_field(m, "label").unwrap_or(""),
                            "suggested": bool_field(m, "isDefault") == Some(true),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        if models.is_empty() {
            continue;
        }
        let default_mode_id = str_field(entry, "defaultModeId");
        let modes: Vec<Value> = entry
            .get("modes")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .map(|m| {
                        let id = str_field(m, "id").unwrap_or("");
                        json!({
                            "id": id,
                            "label": str_field(m, "label").unwrap_or(""),
                            "suggested": default_mode_id == Some(id),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        let provider = str_field(entry, "provider").unwrap_or("");
        let label = str_field(entry, "label").unwrap_or(provider);
        out.push(json!({
            "id": provider,
            "label": label,
            "models": models,
            "modes": modes,
        }));
    }
    out
}

/// `starterAgentProviderSnapshotState(entries)` — serializes the TS
/// discriminated union: `{kind:"ready",providers:[...]}` / `{kind:"loading"}`
/// / `{kind:"unavailable"}` (no `mode` key on empty runtimes).
pub fn starter_agent_provider_snapshot_state(entries: &[Value]) -> Value {
    let providers = available_starter_agent_providers(entries);
    if !providers.is_empty() {
        return json!({ "kind": "ready", "providers": providers });
    }
    if entries.is_empty() {
        return json!({ "kind": "loading" });
    }
    if entries.iter().any(|e| {
        bool_field(e, "enabled") == Some(true) && str_field(e, "status") == Some("loading")
    }) {
        return json!({ "kind": "loading" });
    }
    json!({ "kind": "unavailable" })
}

/// Index of the first suggested choice, or `None`
/// (`suggestedStarterAgentChoice` → `find`, returns the element itself when
/// present; the index is the JSON-crossable equivalent).
pub fn suggested_starter_agent_choice_index(choices: &[Value]) -> Option<usize> {
    choices
        .iter()
        .position(|c| bool_field(c, "suggested") == Some(true))
}

/// `selectedStarterAgentRuntime(provider, modelId, modeId?)` → `None` when
/// the model is unknown, or modes exist and the mode is missing/unknown, or
/// there are no modes and a modeId was given. Serialized without a `mode`
/// key in the mode-less case — see the napi binding, which rebuilds the
/// `{provider, model}` shape with `mode: undefined` like the TS runtime
/// (a JSON `null` would not `toEqual` TS `{mode: undefined}` under
/// vitest's `toEqual`, which ignores undefined-valued keys but not null).
pub fn selected_starter_agent_runtime(
    provider: &Value,
    model_id: &str,
    mode_id: Option<&str>,
) -> Option<Value> {
    let provider_id = str_field(provider, "id").unwrap_or("");
    let models = provider.get("models").and_then(Value::as_array);
    let has_model = models
        .map(|arr| arr.iter().any(|m| str_field(m, "id") == Some(model_id)))
        .unwrap_or(false);
    if !has_model {
        return None;
    }
    let modes = provider.get("modes").and_then(Value::as_array);
    let modes_empty = modes.map(|arr| arr.is_empty()).unwrap_or(true);
    if modes_empty {
        return match mode_id {
            None => Some(json!({ "provider": provider_id, "model": model_id })),
            Some(_) => None,
        };
    }
    let Some(mode_id) = mode_id else {
        return None;
    };
    let has_mode = modes
        .map(|arr| arr.iter().any(|m| str_field(m, "id") == Some(mode_id)))
        .unwrap_or(false);
    if !has_mode {
        return None;
    }
    Some(json!({ "provider": provider_id, "model": model_id, "mode": mode_id }))
}
