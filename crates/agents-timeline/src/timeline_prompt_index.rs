//! Port of `packages/server/src/server/agent/timeline-prompt-index.ts`.
//!
//! JS `\s` in the collapse regex is the full JS whitespace set (see
//! `js_text`); `slice` is UTF-16 based, so the truncation works on
//! UTF-16 units like `text-match`.

use serde_json::{json, Value};

pub const PROMPT_PREVIEW_MAX_LENGTH: usize = 120;

fn prompt_preview(text: &str) -> String {
    let mut collapsed = String::with_capacity(text.len());
    let mut in_run = false;
    for ch in text.chars() {
        if crate::js_text::is_js_whitespace(ch) {
            if !in_run {
                collapsed.push(' ');
                in_run = true;
            }
        } else {
            collapsed.push(ch);
            in_run = false;
        }
    }
    let collapsed = crate::js_text::js_trim(&collapsed).to_string();
    if crate::js_text::js_len(&collapsed) <= PROMPT_PREVIEW_MAX_LENGTH {
        return collapsed;
    }
    // JS `slice` keeps a lone high surrogate when the cut splits an astral
    // char. A Rust String cannot represent it (napi would also replace it
    // with U+FFFD), so the preview ends one unit earlier — the same
    // drop-trailing-high-surrogate policy activity_curator uses.
    let mut units: Vec<u16> = collapsed
        .encode_utf16()
        .take(PROMPT_PREVIEW_MAX_LENGTH - 1)
        .collect();
    if units.last().is_some_and(|u| (0xD800..=0xDBFF).contains(u)) {
        units.pop();
    }
    let kept = String::from_utf16_lossy(&units);
    format!("{kept}…")
}

/// `buildTimelinePromptIndex`: entries for user_message rows only.
pub fn build_timeline_prompt_index(epoch: &str, rows: &[Value]) -> Value {
    let mut prompts = Vec::new();
    for row in rows {
        let Some(item) = row.get("item") else {
            continue;
        };
        if item.get("type").and_then(Value::as_str) != Some("user_message") {
            continue;
        }
        prompts.push(json!({
            "seq": row.get("seq").cloned().unwrap_or(Value::Null),
            "timestamp": row.get("timestamp").cloned().unwrap_or(Value::Null),
            "preview": prompt_preview(item.get("text").and_then(Value::as_str).unwrap_or("")),
        }));
    }
    json!({"epoch": epoch, "prompts": prompts})
}
