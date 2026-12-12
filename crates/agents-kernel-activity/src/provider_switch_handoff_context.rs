//! Pure port of `packages/server/src/server/agent/provider-switch/handoff-context.ts`.
//!
//! Deterministic string/array/number transforms over explicit inputs (projected
//! timeline rows, prompt JSON, provider/title/cwd strings). No clock/fs/network.
//!
//! Seams / approximations:
//! - `MAX_HANDOFF_CONTEXT_CHARS` is kept as the same numeric value (100_000) as
//!   TS, which aliases `MAX_FORK_CONTEXT_CHARS` from activity-curator; the
//!   constant is duplicated here to avoid a cross-module coupling that TS
//!   expresses as an import alias (ponytail: if the TS alias target changes,
//!   update this constant too).
//! - Curation is composed via `activity_curator::curate_projected_activity_entries`
//!   with identical options (`maxItems=0`, `labelAssistantMessages=true`,
//!   `includeKinds=HANDOFF_CONTEXT_KINDS`, `includeExternalToolInput=false`).
//!   Rows/prompts cross the boundary as opaque JSON values.
//! - JS string length/slice semantics matter for budget/truncation (TS uses
//!   `.length`/`.slice()` on UTF-16 code units). We use `js_text` length/trim
//!   helpers and local UTF-16 slicing to stay faithful.

use serde_json::{json, Map, Value};

use crate::activity_curator::{curate_projected_activity_entries, ActivityCuratorOptions};
use agents_kernel_js::js_text::{is_js_whitespace, js_len, js_trim};

fn js_trim_end(s: &str) -> &str {
    s.trim_end_matches(is_js_whitespace)
}

pub const HANDOFF_TAIL_LIMIT: usize = 80;
pub const MAX_HANDOFF_CONTEXT_CHARS: usize = 100_000;
const MAX_HANDOFF_METADATA_CHARS: usize = 1_000;
const HANDOFF_OMITTED_MARKER: &str = "[Earlier chat history omitted]\n";

fn handoff_context_kinds() -> Vec<String> {
    vec![
        "user_message".to_string(),
        "assistant_message".to_string(),
        "tool_call".to_string(),
        "provider_switch".to_string(),
    ]
}

fn js_slice_to(s: &str, end: usize) -> String {
    let units: Vec<u16> = s.encode_utf16().take(end).collect();
    String::from_utf16_lossy(&units)
}

fn js_slice_suffix(s: &str, n: usize) -> String {
    let units: Vec<u16> = s.encode_utf16().collect();
    if n >= units.len() {
        return s.to_string();
    }
    let start = units.len() - n;
    String::from_utf16_lossy(&units[start..])
}

fn trim_metadata(value: Option<&str>) -> Option<String> {
    let trimmed = js_trim(value.unwrap_or(""));
    if trimmed.is_empty() {
        return None;
    }
    Some(js_slice_to(trimmed, MAX_HANDOFF_METADATA_CHARS))
}

fn wrap_handoff_context_text(
    body: &str,
    from_provider: &str,
    to_provider: &str,
    agent_title: Option<&str>,
    cwd: Option<&str>,
) -> String {
    let mut header = vec![format!(
        "Chat history from this Paseo conversation before switching from {} to {}.",
        from_provider, to_provider
    )];
    if let Some(title) = trim_metadata(agent_title) {
        header.push(format!("Conversation: {}", title));
    }
    if let Some(cwd) = trim_metadata(cwd) {
        header.push(format!("Directory: {}", cwd));
    }
    format!(
        "<chat-history-summary>\n{}\n\n{}\n</chat-history-summary>",
        header.join("\n"),
        body
    )
}

struct Fitted {
    body: String,
    included_items: usize,
    char_budget_truncated: bool,
}

fn fit_handoff_entries(entries: &[Value], budget: usize, already_has_older: bool) -> Fitted {
    let prefix = if already_has_older {
        HANDOFF_OMITTED_MARKER.to_string()
    } else {
        String::new()
    };
    let texts: Vec<String> = entries
        .iter()
        .map(|e| {
            e.get("text")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string()
        })
        .collect();
    let full_joined = texts.join("\n");
    if js_len(&prefix) + js_len(&full_joined) <= budget {
        return Fitted {
            body: format!("{}{}", prefix, full_joined),
            included_items: entries.len(),
            char_budget_truncated: false,
        };
    }

    let mut selected: Vec<String> = Vec::new();
    let marker_len = js_len(HANDOFF_OMITTED_MARKER);
    let mut remaining: isize = (budget as isize) - (marker_len as isize);
    if remaining < 0 {
        remaining = 0;
    }
    let mut i: isize = (texts.len() as isize) - 1;
    while i >= 0 {
        let text = texts[i as usize].clone();
        let size = (js_len(&text) as isize) + if selected.is_empty() { 0 } else { 1 };
        if size > remaining {
            if selected.is_empty() && remaining > 0 {
                let marker = "\n[Message truncated]\n";
                let marker_js_len = js_len(marker) as isize;
                if remaining > marker_js_len + 2 {
                    let available = (remaining - marker_js_len) as usize;
                    let head = (available + 1) / 2; // ceil(available/2)
                    let tail = available - head;
                    let head_part = js_slice_to(&text, head);
                    let tail_part = js_slice_suffix(&text, tail);
                    selected.push(format!("{}{}{}", head_part, marker, tail_part));
                } else {
                    selected.push(js_slice_to(&text, remaining as usize));
                }
            }
            break;
        }
        selected.push(text);
        remaining -= size;
        i -= 1;
    }

    selected.reverse();
    Fitted {
        body: format!("{}{}", HANDOFF_OMITTED_MARKER, selected.join("\n")),
        included_items: selected.len(),
        char_budget_truncated: true,
    }
}

pub fn handoff_tail_limit() -> usize {
    HANDOFF_TAIL_LIMIT
}

pub fn handoff_max_context_chars() -> usize {
    MAX_HANDOFF_CONTEXT_CHARS
}

pub fn build_provider_switch_handoff(input: &Value) -> Value {
    let obj = input.as_object();
    let rows: Vec<Value> = obj
        .and_then(|o| o.get("rows"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let has_older_input: bool = obj
        .and_then(|o| o.get("hasOlder"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let from_provider: String = obj
        .and_then(|o| o.get("fromProvider"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let to_provider: String = obj
        .and_then(|o| o.get("toProvider"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let agent_title: Option<String> = obj
        .and_then(|o| o.get("agentTitle"))
        .and_then(Value::as_str)
        .map(|s| s.to_string());
    let cwd: Option<String> = obj
        .and_then(|o| o.get("cwd"))
        .and_then(Value::as_str)
        .map(|s| s.to_string());
    // TS: budgetChars ?? MAX_HANDOFF_CONTEXT_CHARS (null/undefined fall back).
    let budget_chars_value: Option<&Value> = obj
        .and_then(|o| o.get("budgetChars"))
        .filter(|v| !v.is_null());
    let budget_chars: usize = budget_chars_value
        .and_then(Value::as_f64)
        .map(|n| {
            if n.is_nan() || n < 0.0 {
                0usize
            } else {
                n as usize
            }
        })
        .unwrap_or(MAX_HANDOFF_CONTEXT_CHARS);
    let budget_chars_summary_value: Value = budget_chars_value
        .cloned()
        .unwrap_or(json!(MAX_HANDOFF_CONTEXT_CHARS));

    let tail_exceeded = rows.len() > HANDOFF_TAIL_LIMIT;
    let bounded_rows: Vec<Value> = if tail_exceeded {
        rows[rows.len() - HANDOFF_TAIL_LIMIT..].to_vec()
    } else {
        rows.clone()
    };
    let has_older = has_older_input || tail_exceeded;

    let items: Vec<Value> = bounded_rows
        .iter()
        .map(|r| r.get("item").cloned().unwrap_or(Value::Null))
        .collect();
    let options = ActivityCuratorOptions {
        max_items: 0,
        label_assistant_messages: true,
        include_kinds: Some(handoff_context_kinds()),
        include_external_tool_input: false,
    };
    let entries = curate_projected_activity_entries(&items, &options);

    if entries.is_empty() && !has_older {
        let mut summary = Map::new();
        summary.insert("includedItems".to_string(), json!(0));
        summary.insert("truncated".to_string(), json!(false));
        summary.insert("charCount".to_string(), json!(0));
        summary.insert("budgetChars".to_string(), budget_chars_summary_value);
        return json!({
            "attachment": Value::Null,
            "summary": Value::Object(summary),
        });
    }

    let wrapper_overhead = js_len(&wrap_handoff_context_text(
        "",
        &from_provider,
        &to_provider,
        agent_title.as_deref(),
        cwd.as_deref(),
    ));
    let body_budget: usize = budget_chars.saturating_sub(wrapper_overhead);

    let fitted = if !entries.is_empty() {
        fit_handoff_entries(&entries, body_budget, has_older)
    } else {
        Fitted {
            body: js_trim_end(HANDOFF_OMITTED_MARKER).to_string(),
            included_items: 0,
            char_budget_truncated: false,
        }
    };

    let mut omitted_reasons: Vec<String> = Vec::new();
    if has_older {
        omitted_reasons.push("tail_window_limit".to_string());
    }
    if fitted.char_budget_truncated {
        omitted_reasons.push("char_budget".to_string());
    }
    let truncated = !omitted_reasons.is_empty();

    let text = wrap_handoff_context_text(
        &fitted.body,
        &from_provider,
        &to_provider,
        agent_title.as_deref(),
        cwd.as_deref(),
    );

    let attachment = json!({
        "type": "text",
        "mimeType": "text/plain",
        "contextKind": "chat_history",
        "title": "Chat history",
        "text": text,
    });

    let mut summary = Map::new();
    summary.insert("includedItems".to_string(), json!(fitted.included_items));
    summary.insert("truncated".to_string(), json!(truncated));
    summary.insert("charCount".to_string(), json!(js_len(&text)));
    summary.insert("budgetChars".to_string(), budget_chars_summary_value);
    if truncated {
        summary.insert(
            "omittedReasons".to_string(),
            Value::Array(omitted_reasons.into_iter().map(Value::String).collect()),
        );
    }

    json!({
        "attachment": attachment,
        "summary": Value::Object(summary),
    })
}

pub fn prompt_has_chat_history_attachment(prompt: &Value) -> bool {
    let Some(blocks) = prompt.as_array() else {
        return false;
    };
    blocks.iter().any(|block| {
        block.get("type").and_then(Value::as_str) == Some("text")
            && block.get("contextKind").and_then(Value::as_str) == Some("chat_history")
    })
}

pub fn prepend_handoff_attachment(prompt: &Value, attachment: &Value) -> Value {
    if attachment.is_null() {
        return prompt.clone();
    }
    if let Value::String(s) = prompt {
        return Value::Array(vec![
            attachment.clone(),
            json!({"type":"text","text":s.clone()}),
        ]);
    }
    match prompt {
        Value::Array(blocks) => {
            let mut out = vec![attachment.clone()];
            out.extend(blocks.iter().cloned());
            Value::Array(out)
        }
        _ => prompt.clone(),
    }
}

pub fn render_provider_prompt_text(prompt: &Value) -> String {
    match prompt {
        Value::String(s) => s.clone(),
        Value::Array(blocks) => {
            let texts: Vec<String> = blocks
                .iter()
                .filter(|b| b.get("type").and_then(Value::as_str) == Some("text"))
                .filter_map(|b| b.get("text").and_then(Value::as_str).map(|t| t.to_string()))
                .collect();
            js_trim(&texts.join("\n\n")).to_string()
        }
        _ => String::new(),
    }
}
