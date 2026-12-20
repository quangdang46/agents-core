//! Pure snapshot payload normalization
//! (`packages/client/src/compat/normalize-provider-models.ts`).
//! COMPAT(model-normalize): added in v0.1 (Rust port), remove
//! after 2027-06-01. The daemon normalizes at source; the shim
//! covers older daemons until then.
//! `normalizeAgentModelDefinition`: fill `defaultThinkingOptionId` from the default
//! thinking option when absent. JS identity (`next !== model`) is not observable
//! across JSON, so `changed` means normalized JSON differs from input JSON.

use serde_json::Value;

pub fn normalize_agent_model_definition(model: &Value) -> Value {
    let Some(obj) = model.as_object() else {
        return model.clone();
    };
    let existing = obj
        .get("defaultThinkingOptionId")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let derived = obj
        .get("thinkingOptions")
        .and_then(|v| v.as_array())
        .and_then(|options| {
            options.iter().find(|o| {
                o.get("isDefault")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false)
            })
        })
        .and_then(|o| o.get("id").and_then(|v| v.as_str()).map(|s| s.to_string()));
    let target = existing.or(derived);
    let Some(target) = target else {
        return model.clone();
    };
    let current = obj
        .get("defaultThinkingOptionId")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    if current.as_deref() == Some(target.as_str()) {
        return model.clone();
    }
    let mut out = obj.clone();
    out.insert("defaultThinkingOptionId".to_string(), Value::String(target));
    Value::Object(out)
}

pub fn normalize_agent_model_catalog(models: &[Value]) -> Vec<Value> {
    let mut seen: Vec<String> = Vec::new();
    let mut out: Vec<Value> = Vec::new();
    for model in models {
        let id = model
            .get("id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        if seen.contains(&id) {
            continue;
        }
        seen.push(id);
        out.push(model.clone());
    }
    out
}

fn normalize_models(models: Option<&Vec<Value>>) -> Option<Vec<Value>> {
    models.map(|list| list.iter().map(normalize_agent_model_definition).collect())
}

pub fn normalize_list_provider_models_payload(payload: &Value) -> Value {
    let Some(obj) = payload.as_object() else {
        return payload.clone();
    };
    let Some(models) = obj.get("models").and_then(|v| v.as_array()) else {
        return payload.clone();
    };
    let normalized = normalize_models(Some(models)).unwrap_or_default();
    if normalized == *models {
        return payload.clone();
    }
    let mut out = obj.clone();
    out.insert("models".to_string(), Value::Array(normalized));
    Value::Object(out)
}

fn entry_unchanged(_entry: &Value, models: Option<&Vec<Value>>) -> bool {
    match models {
        None => true,
        Some(old) => {
            let new = normalize_models(Some(old)).unwrap_or_default();
            new == *old
        }
    }
}

pub fn normalize_provider_snapshot_entries(entries: &[Value]) -> Vec<Value> {
    entries
        .iter()
        .map(|entry| {
            let models = entry.get("models").and_then(|v| v.as_array());
            if entry_unchanged(entry, models) {
                return entry.clone();
            }
            let mut out = entry.as_object().cloned().unwrap_or_default();
            out.insert(
                "models".to_string(),
                Value::Array(normalize_models(models).unwrap_or_default()),
            );
            Value::Object(out)
        })
        .collect()
}

/// `normalizeProvidersSnapshotPayload(payload, expand=true)` container logic.
/// Compact expansion is delegated to `provider_snapshot_codec` (TS side pre-expands).
pub fn normalize_providers_snapshot_payload(
    payload: &Value,
    expand: bool,
    decoded_entries: &[Value],
) -> Value {
    let Some(obj) = payload.as_object() else {
        return payload.clone();
    };
    let has_compact = obj.get("compactSnapshot").is_some_and(|v| !v.is_null());
    if has_compact && !expand {
        return payload.clone();
    }
    let fetched_at = obj.get("fetchedAt");
    let entries: Vec<Value> = decoded_entries
        .iter()
        .map(|entry| {
            if expand {
                if let Some(map) = fetched_at.and_then(|v| v.as_object()) {
                    let provider = entry.get("provider").and_then(|v| v.as_str()).unwrap_or("");
                    if let Some(ts) = map.get(provider) {
                        let mut next = entry.as_object().cloned().unwrap_or_default();
                        next.insert("fetchedAt".to_string(), ts.clone());
                        return Value::Object(next);
                    }
                }
            }
            entry.clone()
        })
        .collect();
    let prior = obj.get("entries");
    if let Some(p) = prior {
        if p.as_array().is_some_and(|arr| arr == &entries) {
            return payload.clone();
        }
    }
    let mut out = obj.clone();
    out.insert("entries".to_string(), Value::Array(entries));
    Value::Object(out)
}
