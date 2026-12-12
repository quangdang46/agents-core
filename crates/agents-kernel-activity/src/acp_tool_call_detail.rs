//! Port of `packages/plugin/src/server/acp-internal/tool-call-detail.ts`.
//! ponytail: JS `string()` trims candidates but returns the original untrimmed
//! value; `fileText()` preserves empty strings. Rust mirrors these guards over
//! JSON-shaped ACP snapshots; no locale/Date/bigint behavior exists in this path.

use serde_json::{json, Map, Value};

fn record(value: Option<&Value>) -> Map<String, Value> {
    match value {
        Some(Value::Object(map)) => map.clone(),
        _ => Map::new(),
    }
}

fn string_field(value: &Map<String, Value>, keys: &[&str]) -> Option<String> {
    for key in keys {
        if let Some(Value::String(entry)) = value.get(*key) {
            // JS string() trims for the emptiness check but returns the original value.
            if !agents_kernel_js::js_text::js_trim(entry).is_empty() {
                return Some(entry.clone());
            }
        }
    }
    None
}

fn file_text(value: &Map<String, Value>, keys: &[&str]) -> Option<String> {
    for key in keys {
        if let Some(Value::String(entry)) = value.get(*key) {
            return Some(entry.clone());
        }
    }
    None
}

fn number_field(value: &Map<String, Value>, keys: &[&str]) -> Option<Value> {
    for key in keys {
        if let Some(entry) = value.get(*key) {
            if let Some(n) = entry.as_f64() {
                if n.is_finite() {
                    return Some(entry.clone());
                }
            }
        }
    }
    None
}

fn content_blocks(content: Option<&Value>) -> Vec<Map<String, Value>> {
    match content {
        Some(Value::Array(items)) => items.iter().map(|block| record(Some(block))).collect(),
        _ => Vec::new(),
    }
}

fn content_text(content: Option<&Value>) -> Option<String> {
    let mut parts: Vec<String> = Vec::new();
    for block in content_blocks(content) {
        let Some(Value::String(kind)) = block.get("type") else {
            continue;
        };
        if kind != "content" {
            continue;
        }
        let body = record(block.get("content"));
        let Some(Value::String(body_type)) = body.get("type") else {
            continue;
        };
        if body_type != "text" {
            continue;
        }
        let Some(Value::String(text)) = body.get("text") else {
            continue;
        };
        if !text.is_empty() {
            parts.push(text.clone());
        }
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("\n"))
    }
}

struct ContentDiff {
    path: Option<String>,
    old_text: Option<String>,
    new_text: Option<String>,
}

fn content_diff(content: Option<&Value>) -> Option<ContentDiff> {
    let diff = content_blocks(content)
        .into_iter()
        .find(|block| matches!(block.get("type"), Some(Value::String(t)) if t == "diff"))?;
    Some(ContentDiff {
        path: string_field(&diff, &["path"]),
        old_text: match diff.get("oldText") {
            Some(Value::String(s)) => Some(s.clone()),
            _ => None,
        },
        new_text: match diff.get("newText") {
            Some(Value::String(s)) => Some(s.clone()),
            _ => None,
        },
    })
}

fn locations(call: &Map<String, Value>) -> Vec<String> {
    match call.get("locations") {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(|v| match v {
                Value::String(s) => Some(s.clone()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn first_location(locs: &[String]) -> Option<String> {
    locs.first().cloned()
}

fn shell_command(input: &Map<String, Value>) -> Option<String> {
    let command = string_field(input, &["command"])?;
    let args: Vec<String> = match input.get("args") {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(|arg| match arg {
                Value::String(s) => Some(s.clone()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    };
    if args.is_empty() {
        Some(command)
    } else {
        Some(format!("{} {}", command, args.join(" ")))
    }
}

fn insert_opt_str(obj: &mut Map<String, Value>, key: &str, value: Option<String>) {
    if let Some(v) = value {
        obj.insert(key.to_string(), Value::String(v));
    }
}

fn insert_opt_num(obj: &mut Map<String, Value>, key: &str, value: Option<Value>) {
    if let Some(v) = value {
        obj.insert(key.to_string(), v);
    }
}

fn edit_detail(
    call: &Map<String, Value>,
    input: &Map<String, Value>,
    text: Option<&String>,
) -> Value {
    let diff = content_diff(call.get("content"));
    let locs = locations(call);
    let file_path = diff
        .as_ref()
        .and_then(|d| d.path.clone())
        .or_else(|| string_field(input, &["filePath", "path", "file"]))
        .or_else(|| first_location(&locs))
        .unwrap_or_default();

    let mut out = Map::new();
    out.insert("type".to_string(), Value::String("edit".to_string()));
    out.insert("filePath".to_string(), Value::String(file_path));

    let is_delete = matches!(call.get("kind"), Some(Value::String(k)) if k == "delete");
    if is_delete {
        let old_string = diff
            .as_ref()
            .and_then(|d| d.old_text.clone())
            .or_else(|| file_text(input, &["oldText"]));
        insert_opt_str(&mut out, "oldString", old_string);
        out.insert("newString".to_string(), Value::String(String::new()));
        insert_opt_str(&mut out, "unifiedDiff", text.cloned());
    } else {
        let old_string = diff
            .as_ref()
            .and_then(|d| d.old_text.clone())
            .or_else(|| file_text(input, &["oldString", "oldText"]));
        let new_string = diff
            .as_ref()
            .and_then(|d| d.new_text.clone())
            .or_else(|| file_text(input, &["newString", "newText"]));
        insert_opt_str(&mut out, "oldString", old_string);
        insert_opt_str(&mut out, "newString", new_string);
        let unified = string_field(input, &["unifiedDiff"]).or_else(|| text.cloned());
        insert_opt_str(&mut out, "unifiedDiff", unified);
    }
    Value::Object(out)
}

pub fn standard_tool_call_detail(call: &Value) -> Value {
    let Some(call_map) = call.as_object() else {
        return json!({"type":"unknown","input":null,"output":null});
    };
    let input = record(call_map.get("input"));
    let output = record(call_map.get("output"));
    let text = content_text(call_map.get("content"));
    let locs = locations(call_map);
    let title = match call_map.get("title") {
        Some(Value::String(s)) => Some(s.clone()),
        _ => None,
    };

    let kind = match call_map.get("kind") {
        Some(Value::String(s)) => Some(s.as_str()),
        _ => None,
    };

    if let Some(kind) = kind {
        let detail = match kind {
            "read" => {
                let mut out = Map::new();
                out.insert("type".to_string(), Value::String("read".to_string()));
                let file_path = first_location(&locs)
                    .or_else(|| string_field(&input, &["path", "filePath", "file"]))
                    .or_else(|| title.clone());
                insert_opt_str(&mut out, "filePath", file_path);
                let content = text
                    .clone()
                    .or_else(|| string_field(&output, &["content", "text"]));
                insert_opt_str(&mut out, "content", content);
                insert_opt_num(
                    &mut out,
                    "offset",
                    number_field(&input, &["offset", "line"]),
                );
                insert_opt_num(&mut out, "limit", number_field(&input, &["limit"]));
                Some(Value::Object(out))
            }
            "edit" | "delete" => Some(edit_detail(call_map, &input, text.as_ref())),
            "search" => {
                let mut out = Map::new();
                out.insert("type".to_string(), Value::String("search".to_string()));
                let query = string_field(&input, &["query", "pattern"]).or_else(|| title.clone());
                insert_opt_str(&mut out, "query", query);
                out.insert("toolName".to_string(), Value::String("search".to_string()));
                let content = text
                    .clone()
                    .or_else(|| string_field(&output, &["content", "text"]));
                insert_opt_str(&mut out, "content", content);
                if !locs.is_empty() {
                    out.insert(
                        "filePaths".to_string(),
                        Value::Array(locs.iter().cloned().map(Value::String).collect()),
                    );
                }
                Some(Value::Object(out))
            }
            "execute" => {
                let mut out = Map::new();
                out.insert("type".to_string(), Value::String("shell".to_string()));
                let command = shell_command(&input).or_else(|| title.clone());
                insert_opt_str(&mut out, "command", command);
                insert_opt_str(&mut out, "cwd", string_field(&input, &["cwd"]));
                let output_text = text
                    .clone()
                    .or_else(|| string_field(&output, &["output", "text"]));
                insert_opt_str(&mut out, "output", output_text);
                insert_opt_num(&mut out, "exitCode", number_field(&output, &["exitCode"]));
                Some(Value::Object(out))
            }
            "fetch" => {
                let mut out = Map::new();
                out.insert("type".to_string(), Value::String("fetch".to_string()));
                let url = string_field(&input, &["url"]).or_else(|| title.clone());
                insert_opt_str(&mut out, "url", url);
                insert_opt_str(&mut out, "prompt", string_field(&input, &["prompt"]));
                let result = text
                    .clone()
                    .or_else(|| string_field(&output, &["result", "text", "content"]));
                insert_opt_str(&mut out, "result", result);
                insert_opt_num(&mut out, "code", number_field(&output, &["status", "code"]));
                Some(Value::Object(out))
            }
            "think" => {
                let mut out = Map::new();
                out.insert("type".to_string(), Value::String("plain_text".to_string()));
                insert_opt_str(&mut out, "label", title.clone());
                out.insert("icon".to_string(), Value::String("brain".to_string()));
                insert_opt_str(&mut out, "text", text.clone());
                Some(Value::Object(out))
            }
            "switch_mode" => {
                let mut out = Map::new();
                out.insert("type".to_string(), Value::String("plain_text".to_string()));
                insert_opt_str(&mut out, "label", title.clone());
                out.insert("icon".to_string(), Value::String("sparkles".to_string()));
                insert_opt_str(&mut out, "text", text.clone());
                Some(Value::Object(out))
            }
            _ => None,
        };
        if let Some(d) = detail {
            return d;
        }
    }

    // unknown kind: name containing "edit" (case-insensitive) falls back to editDetail
    if let Some(Value::String(name)) = call_map.get("name") {
        if name.to_lowercase().contains("edit") {
            return edit_detail(call_map, &input, text.as_ref());
        }
    }

    // JS: call.input === null && call.output === null. Missing (undefined) is not === null.
    let input_is_json_null = matches!(call_map.get("input"), Some(Value::Null));
    let output_is_json_null = matches!(call_map.get("output"), Some(Value::Null));
    if let Some(t) = text {
        if input_is_json_null && output_is_json_null {
            let mut out = Map::new();
            out.insert("type".to_string(), Value::String("plain_text".to_string()));
            insert_opt_str(&mut out, "label", title);
            out.insert("icon".to_string(), Value::String("wrench".to_string()));
            out.insert("text".to_string(), Value::String(t));
            return Value::Object(out);
        }
    }

    // fallback unknown: preserve raw input/output as-is.
    // Missing keys are omitted (JSON can't represent undefined; JS JSON normalization drops them).
    let mut out = Map::new();
    out.insert("type".to_string(), Value::String("unknown".to_string()));
    if let Some(v) = call_map.get("input") {
        out.insert("input".to_string(), v.clone());
    }
    if let Some(v) = call_map.get("output") {
        out.insert("output".to_string(), v.clone());
    }
    Value::Object(out)
}
