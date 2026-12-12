use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSnapshotThinkingSet {
    pub options: Vec<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_option_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactProviderSnapshot {
    pub entries: Vec<Value>,
    pub thinking_sets: Vec<ProviderSnapshotThinkingSet>,
}

fn thinking_set_key(set: &ProviderSnapshotThinkingSet) -> String {
    serde_json::to_string(set).unwrap_or_default()
}

fn obj_get<'a>(v: &'a Value, key: &str) -> Option<&'a Value> {
    v.as_object().and_then(|o| o.get(key))
}

fn obj_string(v: &Value, key: &str) -> Option<String> {
    obj_get(v, key)
        .and_then(|x| x.as_str())
        .map(|s| s.to_string())
}

fn compact_model(
    model: &Value,
    thinking_sets: &mut Vec<ProviderSnapshotThinkingSet>,
    thinking_set_indexes: &mut BTreeMap<String, usize>,
) -> Value {
    let Some(obj) = model.as_object() else {
        return model.clone();
    };
    let mut out = serde_json::Map::new();
    for (k, v) in obj {
        if k == "provider" || k == "thinkingOptions" || k == "defaultThinkingOptionId" {
            continue;
        }
        out.insert(k.clone(), v.clone());
    }

    let thinking_options = obj_get(model, "thinkingOptions")
        .and_then(|v| v.as_array())
        .cloned();
    let default_thinking_option_id = obj_string(model, "defaultThinkingOptionId");

    match thinking_options {
        None => {
            if let Some(id) = default_thinking_option_id {
                out.insert("defaultThinkingOptionId".to_string(), Value::String(id));
            }
        }
        Some(options) => {
            let set = ProviderSnapshotThinkingSet {
                options,
                default_option_id: default_thinking_option_id,
            };
            let key = thinking_set_key(&set);
            let idx = if let Some(existing) = thinking_set_indexes.get(&key) {
                *existing
            } else {
                let idx = thinking_sets.len();
                thinking_sets.push(set);
                thinking_set_indexes.insert(key, idx);
                idx
            };
            out.insert(
                "thinkingSet".to_string(),
                Value::Number((idx as i64).into()),
            );
        }
    }
    Value::Object(out)
}

pub fn compact_provider_snapshot(entries: Vec<Value>) -> CompactProviderSnapshot {
    let mut thinking_sets: Vec<ProviderSnapshotThinkingSet> = Vec::new();
    let mut thinking_set_indexes: BTreeMap<String, usize> = BTreeMap::new();
    let compact_entries = entries
        .into_iter()
        .map(|entry| {
            let Some(obj) = entry.as_object() else {
                return entry;
            };
            let Some(models) = obj.get("models").and_then(|v| v.as_array()) else {
                return entry;
            };
            let mut out = obj.clone();
            out.insert(
                "models".to_string(),
                Value::Array(
                    models
                        .iter()
                        .map(|m| compact_model(m, &mut thinking_sets, &mut thinking_set_indexes))
                        .collect(),
                ),
            );
            Value::Object(out)
        })
        .collect();
    CompactProviderSnapshot {
        entries: compact_entries,
        thinking_sets,
    }
}

pub fn expand_provider_snapshot(snapshot: CompactProviderSnapshot) -> Result<Vec<Value>, String> {
    let mut out = Vec::with_capacity(snapshot.entries.len());
    for entry in snapshot.entries {
        let Some(obj) = entry.as_object() else {
            out.push(entry);
            continue;
        };
        let Some(models) = obj.get("models").and_then(|v| v.as_array()) else {
            out.push(entry);
            continue;
        };
        let provider = obj_string(&entry, "provider").unwrap_or_default();
        let mut expanded_models = Vec::with_capacity(models.len());
        for model in models {
            expanded_models.push(expand_model(&provider, model, &snapshot.thinking_sets)?);
        }
        let mut next = obj.clone();
        next.insert("models".to_string(), Value::Array(expanded_models));
        out.push(Value::Object(next));
    }
    Ok(out)
}

fn expand_model(
    provider: &str,
    model: &Value,
    thinking_sets: &[ProviderSnapshotThinkingSet],
) -> Result<Value, String> {
    let Some(obj) = model.as_object() else {
        return Ok(model.clone());
    };
    let mut out = serde_json::Map::new();
    out.insert("provider".to_string(), Value::String(provider.to_string()));
    let mut thinking_set_index: Option<usize> = None;
    for (k, v) in obj {
        if k == "thinkingSet" {
            thinking_set_index = v.as_u64().map(|n| n as usize);
            continue;
        }
        out.insert(k.clone(), v.clone());
    }
    if let Some(idx) = thinking_set_index {
        let Some(set) = thinking_sets.get(idx) else {
            return Err(format!(
                "Provider snapshot references missing thinking set {idx}"
            ));
        };
        out.insert(
            "thinkingOptions".to_string(),
            Value::Array(set.options.clone()),
        );
        if let Some(default_id) = &set.default_option_id {
            out.insert(
                "defaultThinkingOptionId".to_string(),
                Value::String(default_id.clone()),
            );
        }
    }
    Ok(Value::Object(out))
}
