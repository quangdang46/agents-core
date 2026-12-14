//! Pure detail-section builder for agents tool calls
//! (`packages/protocol/src/paseo-tool-presentation/detail-sections.ts`).
//!
//! `ponytail:` catalog detail specs (promptField/inputOrder/outputFields) are
//! embedded as static data mirroring `packages/protocol/src/paseo-tool-presentation/catalog.ts`
//! (same maintenance seam as `AGENTS_TOOL_CATALOG` in `activity_curator.rs`). Adding a TS tool/spec
//! requires updating this table. Contract tests pin representative spec-driven tools to catch drift.
//! `formatValue` uses JS-like scalar formatting; JSON numbers are formatted via Rust Display which
//! matches JS `String(number)` for integers/ordinary decimals (the real payload domain). -0/bigint
//! cannot appear in JSON inputs.

use serde_json::Value;

#[derive(Clone, Copy)]
struct DetailSpec {
    prompt_field: Option<&'static str>,
    input_order: &'static [&'static str],
    output_fields: &'static [&'static str],
}

static EMPTY: &[&str] = &[];

fn spec_for_leaf(leaf: &str) -> DetailSpec {
    // Keep in sync with packages/protocol/src/paseo-tool-presentation/catalog.ts.
    match leaf {
        "create_agent" => DetailSpec {
            prompt_field: Some("initialPrompt"),
            input_order: &[
                "title",
                "agentId",
                "provider",
                "workspaceId",
                "cwd",
                "sessionMode",
                "modeId",
                "background",
                "notifyOnFinish",
                "internal",
                "settings",
                "labels",
            ],
            output_fields: &["agentId", "status", "currentModeId", "cwd"],
        },
        "send_agent_prompt" => DetailSpec {
            prompt_field: Some("prompt"),
            input_order: &[
                "title",
                "agentId",
                "provider",
                "workspaceId",
                "cwd",
                "sessionMode",
                "modeId",
                "background",
                "notifyOnFinish",
                "internal",
                "settings",
                "labels",
            ],
            output_fields: &["status", "lastMessage", "permission"],
        },
        "get_agent_status" => DetailSpec {
            prompt_field: None,
            input_order: &["agentId"],
            output_fields: EMPTY,
        },
        "get_agent_activity" => DetailSpec {
            prompt_field: None,
            input_order: &["agentId", "limit"],
            output_fields: EMPTY,
        },
        "list_agents" => DetailSpec {
            prompt_field: None,
            input_order: &["cwd", "statuses", "sinceHours", "limit", "includeArchived"],
            output_fields: EMPTY,
        },
        "update_agent" => DetailSpec {
            prompt_field: None,
            input_order: &[
                "title",
                "agentId",
                "provider",
                "workspaceId",
                "cwd",
                "sessionMode",
                "modeId",
                "background",
                "notifyOnFinish",
                "internal",
                "settings",
                "labels",
            ],
            output_fields: EMPTY,
        },
        "set_agent_mode" => DetailSpec {
            prompt_field: None,
            input_order: &["agentId", "modeId"],
            output_fields: EMPTY,
        },
        "cancel_agent" | "archive_agent" | "kill_agent" => DetailSpec {
            prompt_field: None,
            input_order: &["agentId"],
            output_fields: EMPTY,
        },
        "respond_to_permission" => DetailSpec {
            prompt_field: None,
            input_order: &["agentId", "requestId", "response"],
            output_fields: EMPTY,
        },
        "create_workspace" => DetailSpec {
            prompt_field: None,
            input_order: &[
                "title",
                "workspaceId",
                "projectId",
                "isolation",
                "path",
                "mode",
                "worktreeSlug",
                "branchName",
                "baseBranch",
                "branch",
                "prNumber",
                "forge",
                "metadata",
            ],
            output_fields: &["workspaceId", "projectId"],
        },
        "rename_workspace" => DetailSpec {
            prompt_field: None,
            input_order: &["title", "workspaceId"],
            output_fields: EMPTY,
        },
        "update_workspace" => DetailSpec {
            prompt_field: None,
            input_order: &["title", "workspaceId", "metadata"],
            output_fields: EMPTY,
        },
        "archive_workspace" => DetailSpec {
            prompt_field: None,
            input_order: &["workspaceId"],
            output_fields: &["workspaceId", "archivedAgentIds", "removedDirectory"],
        },
        "list_workspace_scripts" => DetailSpec {
            prompt_field: None,
            input_order: &["workspaceId"],
            output_fields: EMPTY,
        },
        "start_workspace_script" | "stop_workspace_script" => DetailSpec {
            prompt_field: None,
            input_order: &["workspaceId", "scriptName"],
            output_fields: EMPTY,
        },
        "create_terminal" => DetailSpec {
            prompt_field: None,
            input_order: &["cwd", "workspaceId", "name", "command"],
            output_fields: EMPTY,
        },
        "list_terminals" => DetailSpec {
            prompt_field: None,
            input_order: &["cwd", "all"],
            output_fields: EMPTY,
        },
        "capture_terminal" => DetailSpec {
            prompt_field: None,
            input_order: &["terminalId", "lines"],
            output_fields: EMPTY,
        },
        "send_terminal_keys" => DetailSpec {
            prompt_field: None,
            input_order: &["terminalId", "keys", "literal"],
            output_fields: EMPTY,
        },
        "kill_terminal" => DetailSpec {
            prompt_field: None,
            input_order: &["terminalId"],
            output_fields: EMPTY,
        },
        "create_schedule" | "create_heartbeat" => DetailSpec {
            prompt_field: Some("prompt"),
            input_order: &[
                "name",
                "id",
                "cron",
                "timezone",
                "provider",
                "cwd",
                "isolation",
                "archiveOnFinish",
                "maxRuns",
                "expiresIn",
                "clearExpires",
            ],
            output_fields: &["id", "status", "nextRunAt", "expiresAt"],
        },
        "update_schedule" => DetailSpec {
            prompt_field: Some("prompt"),
            input_order: &[
                "name",
                "id",
                "cron",
                "timezone",
                "provider",
                "cwd",
                "isolation",
                "archiveOnFinish",
                "maxRuns",
                "expiresIn",
                "clearExpires",
            ],
            output_fields: EMPTY,
        },
        "inspect_schedule" | "schedule_logs" | "run_schedule_once" | "pause_schedule"
        | "resume_schedule" | "delete_schedule" | "delete_heartbeat" => DetailSpec {
            prompt_field: None,
            input_order: &["id"],
            output_fields: EMPTY,
        },
        "list_models" => DetailSpec {
            prompt_field: None,
            input_order: &["provider"],
            output_fields: EMPTY,
        },
        "inspect_provider" => DetailSpec {
            prompt_field: None,
            input_order: &["provider", "cwd", "settings"],
            output_fields: EMPTY,
        },
        _ => DetailSpec {
            prompt_field: None,
            input_order: EMPTY,
            output_fields: EMPTY,
        },
    }
}

fn humanize_key(key: &str) -> String {
    let known = match key {
        "agentId" => "Agent",
        "archivedAgentIds" => "Archived agents",
        "archiveOnFinish" => "Archive on finish",
        "baseBranch" => "Base branch",
        "branchName" => "New branch",
        "clearExpires" => "Clear expiry",
        "currentModeId" => "Current mode",
        "cwd" => "Working directory",
        "expiresIn" => "Expires in",
        "expiresAt" => "Expires",
        "filePaths" => "Files",
        "initialPrompt" => "Prompt",
        "id" => "ID",
        "lastMessage" => "Last message",
        "maxEntries" => "Maximum entries",
        "maxRuns" => "Maximum runs",
        "modeId" => "Mode",
        "newMode" => "New mode",
        "nextRunAt" => "Next run",
        "notifyOnFinish" => "Notify on finish",
        "internal" => "Internal",
        "prNumber" => "Change request",
        "projectId" => "Project",
        "removedDirectory" => "Removed directory",
        "requestId" => "Request",
        "scriptName" => "Script",
        "sessionMode" => "Session mode",
        "sinceHours" => "Since (hours)",
        "terminalId" => "Terminal",
        "thinkingOptionId" => "Thinking",
        "timeoutMs" => "Timeout (ms)",
        "updateCount" => "Updates",
        "workspaceId" => "Workspace",
        "worktreeSlug" => "Worktree",
        _ => "",
    };
    if !known.is_empty() {
        return known.to_string();
    }
    // camelCase/PascalCase boundary + separator normalization, mirroring the TS regexes.
    let mut spaced = String::with_capacity(key.len() + 8);
    let chars: Vec<char> = key.chars().collect();
    for i in 0..chars.len() {
        let c = chars[i];
        if c == '.' || c == '_' || c == '-' {
            if !spaced.ends_with(' ') {
                spaced.push(' ');
            }
            continue;
        }
        if i > 0 {
            let prev = chars[i - 1];
            if (prev.is_ascii_lowercase() || prev.is_ascii_digit()) && c.is_ascii_uppercase() {
                spaced.push(' ');
            }
        }
        spaced.push(c);
    }
    let words: Vec<&str> = spaced.split(' ').filter(|w| !w.is_empty()).collect();
    let sentence = words.join(" ").to_lowercase();
    let mut out = String::new();
    let mut it = sentence.chars();
    if let Some(first) = it.next() {
        out.extend(first.to_uppercase());
        out.push_str(it.as_str());
    }
    out
}

fn format_number(n: &serde_json::Number) -> String {
    if let Some(i) = n.as_i64() {
        return i.to_string();
    }
    if let Some(u) = n.as_u64() {
        return u.to_string();
    }
    if let Some(f) = n.as_f64() {
        if f == 0.0 {
            return "0".to_string();
        }
        return format!("{}", f);
    }
    n.to_string()
}

fn indent_multiline(value: &str, spaces: usize) -> String {
    let indentation = " ".repeat(spaces);
    value.replace('\n', &format!("\n{indentation}"))
}

fn is_record(value: &Value) -> bool {
    value.is_object()
}

fn format_value(value: &Value, _depth: usize) -> String {
    match value {
        Value::Null => "None".to_string(),
        Value::Bool(b) => {
            if *b {
                "Yes".to_string()
            } else {
                "No".to_string()
            }
        }
        Value::String(s) => s.clone(),
        Value::Number(n) => format_number(n),
        Value::Array(arr) => {
            if arr.is_empty() {
                return "None".to_string();
            }
            arr.iter()
                .map(|item| format!("• {}", indent_multiline(&format_value(item, _depth + 1), 2)))
                .collect::<Vec<_>>()
                .join("\n")
        }
        Value::Object(map) => {
            let entries: Vec<_> = map.iter().collect();
            if entries.is_empty() {
                return "None".to_string();
            }
            entries
                .into_iter()
                .map(|(key, child)| {
                    let formatted = format_value(child, _depth + 1);
                    format!("{}: {}", humanize_key(key), indent_multiline(&formatted, 2))
                })
                .collect::<Vec<_>>()
                .join("\n")
        }
    }
}

fn ordered_entries<'a>(
    obj: &'a serde_json::Map<String, Value>,
    order: &[&str],
    omitted_key: Option<&str>,
    included_keys: Option<&[&str]>,
) -> Vec<(&'a str, &'a Value)> {
    // included_keys mirrors TS: None means no filter; Some(non-empty) filters to those keys.
    let mut keys: Vec<&str> = Vec::new();
    for k in obj.keys() {
        if Some(k.as_str()) == omitted_key {
            continue;
        }
        if let Some(inc) = included_keys {
            if !inc.contains(&k.as_str()) {
                continue;
            }
        }
        keys.push(k.as_str());
    }
    let rank = |key: &str| -> usize {
        for (i, o) in order.iter().enumerate() {
            if *o == key {
                return i;
            }
        }
        usize::MAX / 2
    };
    keys.sort_by(|a, b| {
        let ra = rank(a);
        let rb = rank(b);
        if ra != rb {
            return ra.cmp(&rb);
        }
        // ponytail: JS `localeCompare` approximated by Unicode scalar order (matches for ASCII field names in contract cases).
        a.cmp(b)
    });
    keys.into_iter().map(|k| (k, obj.get(k).unwrap())).collect()
}

fn fields_from_value(
    value: &Value,
    order: Option<&[&str]>,
    omitted_key: Option<&str>,
    included_keys: Option<&[&str]>,
) -> Vec<Value> {
    if value.is_null() {
        return Vec::new();
    }
    if !is_record(value) {
        let formatted = format_value(value, 0);
        return if formatted.is_empty() {
            Vec::new()
        } else {
            vec![serde_json::json!({"label": "Value", "value": formatted})]
        };
    }
    let obj = value.as_object().unwrap();
    let order_slice: &[&str] = order.unwrap_or(&[]);
    ordered_entries(obj, order_slice, omitted_key, included_keys)
        .into_iter()
        .map(|(k, child)| {
            serde_json::json!({"label": humanize_key(k), "value": format_value(child, 0)})
        })
        .collect()
}

fn unwrap_mcp_result(output: &Value) -> Value {
    if !is_record(output) {
        return output.clone();
    }
    let obj = output.as_object().unwrap();
    if let Some(sc) = obj.get("structuredContent") {
        return sc.clone();
    }
    if let Some(Value::Array(content)) = obj.get("content") {
        if content.len() == 1 {
            let item = &content[0];
            if is_record(item) {
                let item_obj = item.as_object().unwrap();
                if item_obj.get("type").and_then(|v| v.as_str()) == Some("text") {
                    let text_val = item_obj.get("text").cloned().unwrap_or(Value::Null);
                    if let Some(text) = text_val.as_str() {
                        if let Ok(parsed) = serde_json::from_str::<Value>(text) {
                            // JSON.parse succeeds. TS: `parseJsonText(item.text) ?? item.text`
                            // parse returns defined value (even `null` JSON gives null which is `??` fallback!
                            // `null ?? fallback` => fallback. Replicate: parsed null => fall back to text.
                            if !parsed.is_null() {
                                return parsed;
                            }
                            // JSON "null": TS `null ?? text` => text string.
                            return Value::String(text.to_string());
                        }
                    }
                    return text_val;
                }
            }
        }
    }
    output.clone()
}

pub fn build_agents_tool_detail_sections(
    tool_name: &str,
    input: &Value,
    output: &Value,
) -> Option<Vec<Value>> {
    let leaf_name = crate::tool_name_normalization::get_agents_tool_leaf_name(tool_name)?;
    let spec = spec_for_leaf(&leaf_name);
    let mut sections: Vec<Value> = Vec::new();

    if let Some(prompt_field) = spec.prompt_field {
        if is_record(input) {
            if let Some(pv) = input.get(prompt_field) {
                if let Some(s) = pv.as_str() {
                    if !s.is_empty() {
                        sections.push(serde_json::json!({
                            "kind": "prose",
                            "title": "Prompt",
                            "text": s,
                        }));
                    }
                }
            }
        }
    }

    let input_order_opt: Option<&[&str]> = if spec.input_order.is_empty() {
        None
    } else {
        Some(spec.input_order)
    };
    let input_fields = fields_from_value(input, input_order_opt, spec.prompt_field, None);
    if !input_fields.is_empty() {
        sections.push(serde_json::json!({
            "kind": "fields",
            "title": "Details",
            "fields": input_fields,
        }));
    }

    let unwrapped = unwrap_mcp_result(output);
    // TS: outputFields passed for both order and includedKeys. When spec.output_fields is
    // empty entirely, we treated EMPTY as "no spec" → includedKeys None (no filtering).
    // When spec has output fields, includedKeys = them (filtering).
    let (out_order, out_included): (Option<&[&str]>, Option<&[&str]>) =
        if spec.output_fields.is_empty() {
            (None, None)
        } else {
            (Some(spec.output_fields), Some(spec.output_fields))
        };
    let output_fields = fields_from_value(&unwrapped, out_order, None, out_included);
    if !output_fields.is_empty() {
        sections.push(serde_json::json!({
            "kind": "fields",
            "title": "Result",
            "fields": output_fields,
        }));
    }
    Some(sections)
}
