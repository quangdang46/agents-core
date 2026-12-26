//! Pure providerOptions helpers
//! (`packages/server/src/server/agent/provider-options.ts`).
//! Zod validation stays TS; merge/path formatting are ported.

use serde_json::{Map, Value};
use std::collections::BTreeSet;

/// Merge `over` into `merged` in place: plain objects on
/// both sides recurse into the existing entry, everything
/// else (arrays, scalars, `null`, object-over-scalar)
/// replaces. The previous shape cloned the existing
/// subtree at every level (`merged.get(key).cloned()` then
/// a recursive merge that cloned it again), so a deep
/// options tree paid a full subtree copy per level on top
/// of the one base clone the borrowed signature needs.
fn merge_map_into(merged: &mut Map<String, Value>, over: &Map<String, Value>) {
    for (key, value) in over {
        match (merged.get_mut(key), value) {
            (Some(Value::Object(existing)), Value::Object(over_map)) => {
                merge_map_into(existing, over_map);
            }
            _ => {
                merged.insert(key.clone(), value.clone());
            }
        }
    }
}

/// Owned twin of [`merge_map_into`]: `over` entries move
/// into `merged` through the entry API, so a caller that
/// already owns both sides (the core adapter, which builds
/// `Value`s from its `HashMap`s) pays no second clone
/// layer inside the merge.
fn merge_map_owned(merged: &mut Map<String, Value>, over: Map<String, Value>) {
    for (key, value) in over {
        match merged.entry(key) {
            serde_json::map::Entry::Occupied(mut entry) => match (entry.get_mut(), value) {
                (Value::Object(existing), Value::Object(over_map)) => {
                    merge_map_owned(existing, over_map);
                }
                (slot, value) => *slot = value,
            },
            serde_json::map::Entry::Vacant(entry) => {
                entry.insert(value);
            }
        }
    }
}

pub fn merge_provider_options(base: Option<&Value>, over: Option<&Value>) -> Option<Value> {
    if base.is_none() && over.is_none() {
        return None;
    }
    let mut merged = match base {
        Some(Value::Object(m)) => m.clone(),
        _ => Map::new(),
    };
    if let Some(Value::Object(m)) = over {
        merge_map_into(&mut merged, m);
    }
    Some(Value::Object(merged))
}

/// [`merge_provider_options`] for owned inputs: the base
/// map is merged into directly and `over` values move, so
/// neither side is cloned. Same result for every input
/// shape, including non-object sides (treated as empty)
/// and both-absent (`None`).
pub fn merge_provider_options_owned(base: Option<Value>, over: Option<Value>) -> Option<Value> {
    if base.is_none() && over.is_none() {
        return None;
    }
    let mut merged = match base {
        Some(Value::Object(m)) => m,
        _ => Map::new(),
    };
    if let Some(Value::Object(m)) = over {
        merge_map_owned(&mut merged, m);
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Deep merge equality: three-plus levels, untouched
    /// siblings kept, arrays/scalars/`null` replace,
    /// object-over-scalar and scalar-over-object swap, and
    /// the owned path produces the identical document.
    #[test]
    fn deep_merge_equality_borrowed_and_owned() {
        let base = json!({
            "l1": {
                "l2": { "keep": 1, "swap": { "old": true }, "list": [1, 2] },
                "scalar": 5,
                "cleared": "default",
            },
            "top": "base",
        });
        let over = json!({
            "l1": {
                "l2": { "swap": "flat", "list": [3], "added": { "deep": [true] } },
                "scalar": { "now": "object" },
                "cleared": null,
            },
            "extra": 2,
        });
        let expected = json!({
            "l1": {
                "l2": {
                    "keep": 1,
                    "swap": "flat",
                    "list": [3],
                    "added": { "deep": [true] },
                },
                "scalar": { "now": "object" },
                "cleared": null,
            },
            "top": "base",
            "extra": 2,
        });
        assert_eq!(
            merge_provider_options(Some(&base), Some(&over)),
            Some(expected.clone())
        );
        assert_eq!(
            merge_provider_options_owned(Some(base), Some(over)),
            Some(expected)
        );
    }

    /// Non-object and absent sides keep their historical
    /// shapes on both paths.
    #[test]
    fn merge_absent_and_non_object_sides() {
        assert_eq!(merge_provider_options(None, None), None);
        assert_eq!(merge_provider_options_owned(None, None), None);
        for (base, over, expected) in [
            (None, Some(json!({ "a": 1 })), json!({ "a": 1 })),
            (Some(json!({ "a": 1 })), None, json!({ "a": 1 })),
            (
                Some(json!("scalar")),
                Some(json!({ "a": 1 })),
                json!({ "a": 1 }),
            ),
            (Some(json!({ "a": 1 })), Some(json!([1])), json!({ "a": 1 })),
            (None, Some(json!("scalar")), json!({})),
            (
                Some(json!({ "a": { "b": 1 } })),
                Some(json!({})),
                json!({ "a": { "b": 1 } }),
            ),
        ] {
            assert_eq!(
                merge_provider_options(base.as_ref(), over.as_ref()),
                Some(expected.clone()),
                "borrowed {base:?} / {over:?}"
            );
            assert_eq!(
                merge_provider_options_owned(base, over),
                Some(expected),
                "owned"
            );
        }
    }
}
