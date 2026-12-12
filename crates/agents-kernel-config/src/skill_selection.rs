//! Port of `coerceSkillNames`/`coerceSkillSelection` from
//! `packages/server/src/server/orchestration-skills/internal/selection-store.ts`.
//! The async config-store wrapper stays TS-side (IO seam); only the pure
//! coercion logic is ported. JS `Array.prototype.sort` default ordering is
//! UTF-16 code-unit order, reproduced via `encode_utf16`.

use agents_kernel_js::js_text::js_trim;
use serde_json::{json, Value};
use std::collections::HashSet;

/// `coerceSkillNames(value)`.
pub fn coerce_skill_names(value: &Value) -> Vec<String> {
    let Some(items) = value.as_array() else {
        return Vec::new();
    };
    let mut names: Vec<String> = Vec::new();
    for item in items {
        if let Some(s) = item.as_str() {
            let trimmed = js_trim(s);
            if !trimmed.is_empty() {
                names.push(trimmed.to_string());
            }
        }
    }
    let mut seen = HashSet::new();
    names.retain(|n| seen.insert(n.clone()));
    names.sort_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
    names
}

/// `coerceSkillSelection(value)`.
pub fn coerce_skill_selection(value: &Value) -> Value {
    let Some(obj) = value.as_object() else {
        return json!({ "mode": "all" });
    };
    match obj.get("mode").and_then(Value::as_str) {
        Some("all") => json!({ "mode": "all" }),
        Some("custom") => {
            let skills = obj.get("skills").unwrap_or(&Value::Null);
            json!({ "mode": "custom", "skills": coerce_skill_names(skills) })
        }
        _ => json!({ "mode": "all" }),
    }
}
