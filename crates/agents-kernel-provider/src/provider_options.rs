//! Pure providerOptions helpers
//! (`packages/server/src/server/agent/provider-options.ts`).
//! Zod validation stays TS; merge/path formatting are ported.

use serde_json::Value;
use std::collections::BTreeSet;

fn is_plain_object(v: &Value) -> bool {
    v.as_object().is_some()
}

pub fn merge_provider_options(base: Option<&Value>, over: Option<&Value>) -> Option<Value> {
    if base.is_none() && over.is_none() {
        return None;
    }
    let mut merged = match base {
        Some(Value::Object(m)) => m.clone(),
        _ => serde_json::Map::new(),
    };
    if let Some(Value::Object(m)) = over {
        for (key, value) in m {
            let previous = merged.get(key).cloned();
            let merged_value = match (previous.as_ref(), value) {
                (Some(p), v) if is_plain_object(p) && is_plain_object(v) => {
                    merge_provider_options(previous.as_ref(), Some(v)).unwrap_or(v.clone())
                }
                _ => value.clone(),
            };
            merged.insert(key.clone(), merged_value);
        }
    }
    Some(Value::Object(merged))
}

fn is_ident_segment(s: &str) -> bool {
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    let ok_first = first == '_' || first == '$' || first.is_ascii_alphabetic();
    ok_first && chars.all(|c| c == '_' || c == '$' || c.is_ascii_alphanumeric())
}

pub fn format_provider_option_path(path: &[Value]) -> String {
    let mut formatted = "providerOptions".to_string();
    for seg in path {
        if let Some(n) = seg.as_i64() {
            formatted.push_str(&format!("[{n}]"));
        } else if let Some(n) = seg.as_u64() {
            formatted.push_str(&format!("[{n}]"));
        } else if let Some(s) = seg.as_str() {
            if is_ident_segment(s) {
                formatted.push('.');
                formatted.push_str(s);
            } else {
                formatted.push('[');
                formatted.push_str(
                    &serde_json::to_string(&Value::String(s.to_string()))
                        .unwrap_or_else(|_| format!("\"{s}\"")),
                );
                formatted.push(']');
            }
        }
    }
    formatted
}

/// Returns list of changed keys that are not live and whose value differs from current.
/// Mirrors `assertChangesAreLive` decision; TS throws the rich error.
pub fn non_live_changed_keys(
    patch: &Value,
    current: Option<&Value>,
    live: &[String],
) -> Vec<String> {
    let live_set: BTreeSet<&str> = live.iter().map(|s| s.as_str()).collect();
    let Some(obj) = patch.as_object() else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (key, value) in obj {
        if live_set.contains(key.as_str()) {
            continue;
        }
        let current_val = current
            .and_then(|c| c.get(key))
            .cloned()
            .unwrap_or(Value::Null);
        let patch_val = value.clone();
        if current_val != patch_val {
            out.push(key.clone());
        }
    }
    out
}
