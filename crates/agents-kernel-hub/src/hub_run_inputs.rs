//! Pure parsing of Hub manual-run input flags (`inputs.ts`).
//! Trigger/describe helpers stay in TS; error becomes a plain JSON shape.

use serde::Serialize;
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InputValue {
    pub name: String,
    pub value: String,
}

fn is_input_name(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c.is_ascii_lowercase() => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
}

fn has_whitespace(value: &str) -> bool {
    value
        .chars()
        .any(agents_kernel_js::js_text::is_js_whitespace)
}

fn invalid_input(message: String) -> Value {
    serde_json::json!({"code":"HUB_RUN_INPUT","message":message})
}

pub fn parse_input_flags(flags: &[String]) -> Result<Vec<InputValue>, Value> {
    flags
        .iter()
        .map(|flag| {
            let separator = flag.find('=');
            let Some(sep) = separator.filter(|s| *s >= 1) else {
                return Err(invalid_input(format!("--input expects name=value, got \"{flag}\".")));
            };
            let name = &flag[..sep];
            let value = &flag[sep + 1..];
            if !is_input_name(name) {
                return Err(invalid_input(format!(
                    "Input names are lowercase letters, digits, \"-\" and \"_\", starting with a letter. Got \"{name}\"."
                )));
            }
            sendable_input(name, value)
        })
        .collect()
}

pub fn sendable_input(name: &str, value: &str) -> Result<InputValue, Value> {
    if has_whitespace(value) {
        return Err(invalid_input(format!(
            "Input \"{name}\" cannot contain spaces. Hub separates inputs by spaces; put free text in the prompt."
        )));
    }
    Ok(InputValue {
        name: name.to_string(),
        value: value.to_string(),
    })
}

pub fn encode_invocation(inputs: &[InputValue], prompt: &str) -> String {
    let mut parts: Vec<String> = inputs
        .iter()
        .map(|i| format!("{}={}", i.name, i.value))
        .collect();
    if !prompt.is_empty() {
        parts.push(prompt.to_string());
    }
    parts.join(" ")
}

/// Declared inputs supplied by leading `name=value` prompt tokens were supplied by TS.
/// Here `supplied` is passed explicitly alongside the full declared list.
/// Returns the names still missing (required, no default, not supplied).
pub fn missing_declared_names(declared: &[Value], supplied: &[String]) -> Vec<String> {
    declared
        .iter()
        .filter(|input| {
            let required = input
                .get("required")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let has_default = input.get("default").is_some_and(|v| !v.is_null())
                && input.as_object().is_some_and(|o| o.contains_key("default"));
            if !required || has_default {
                return false;
            }
            let name = input.get("name").and_then(|v| v.as_str()).unwrap_or("");
            !supplied.iter().any(|s| s == name)
        })
        .filter_map(|input| {
            input
                .get("name")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
        })
        .collect()
}

const VALUE_PLACEHOLDERS: [&str; 3] = ["text", "number", "true|false"];

fn placeholder_for(input_type: &str) -> &'static str {
    match input_type {
        "string" => VALUE_PLACEHOLDERS[0],
        "number" => VALUE_PLACEHOLDERS[1],
        "boolean" => VALUE_PLACEHOLDERS[2],
        _ => VALUE_PLACEHOLDERS[0],
    }
}

fn js_string(value: &Value) -> String {
    agents_kernel_js::js_text::js_value_to_string(value)
}

fn input_note(input: &Value) -> String {
    if let Some(default) = input.get("default") {
        if !default.is_null() || input.as_object().is_some_and(|o| o.contains_key("default")) {
            return format!("default {}", js_string(default));
        }
    }
    if input
        .get("required")
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
    {
        "required".to_string()
    } else {
        String::new()
    }
}

pub fn describe_inputs(trigger: &Value) -> String {
    let name = trigger.get("name").and_then(|v| v.as_str()).unwrap_or("");
    let inputs: Vec<Value> = trigger
        .get("inputs")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    if inputs.is_empty() {
        return format!("Trigger \"{name}\" declares no inputs. Put free text in the prompt.");
    }
    let mut rows: Vec<(String, String)> = Vec::new();
    for input in &inputs {
        let input_name = input.get("name").and_then(|v| v.as_str()).unwrap_or("");
        let choices = input.get("choices").and_then(|v| v.as_array());
        let placeholder = match choices {
            Some(list) if !list.is_empty() => {
                let joined = list.iter().map(js_string).collect::<Vec<_>>().join("|");
                joined
            }
            _ => {
                let ty = input
                    .get("type")
                    .and_then(|v| v.as_str())
                    .unwrap_or("string");
                placeholder_for(ty).to_string()
            }
        };
        rows.push((
            format!("-i {input_name}=<{placeholder}>"),
            input_note(input),
        ));
    }
    let width = rows
        .iter()
        .map(|(flag, _)| agents_kernel_js::js_text::js_len(flag))
        .max()
        .unwrap_or(0);
    let mut lines = vec![format!("Inputs of \"{name}\":")];
    for (flag, note) in &rows {
        let mut line = format!("  {}", flag);
        line.push_str(
            &" ".repeat(width.saturating_sub(agents_kernel_js::js_text::js_len(flag)) + 2),
        );
        line.push_str(note);
        // TS: `  ${flag.padEnd(width)}  ${note}`.trimEnd() — strip trailing whitespace only, keep leading.
        let trimmed_end = line
            .trim_end_matches(|c: char| agents_kernel_js::js_text::is_js_whitespace(c))
            .to_string();
        lines.push(trimmed_end);
    }
    lines.join("\n")
}
