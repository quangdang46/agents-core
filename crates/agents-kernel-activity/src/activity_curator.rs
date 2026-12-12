//! Port of the pure activity-curation leaf:
//! - `curateProjectedActivityEntries` / `curateAgentActivity` /
//!   `summarizeAgentActivity` from `packages/agent-activity/src/activity-curator.ts`
//! - `buildToolCallDisplayModel` from `packages/protocol/src/tool-call-display.ts`
//! - `buildPaseoToolDisplay` / `legacyAgentNotificationToolCall` / `toSummaryText`
//!   from `packages/protocol/src/paseo-tool-presentation/`
//!
//! Items are modeled as opaque JSON values, matching `timeline_projection.rs`:
//! projection itself is reused from there, only field reads happen here.
//!
//! Throw handling: TS `buildCanonicalDetailDisplay` ends in
//! `default: throw new Error("unreachable")`, exhaustive over the closed
//! `ToolCallDetail` union (11 members in agent-types.ts). Following the
//! `tool_call_merge.rs` precedent — unknown detail types pass through instead
//! of erroring, because the union is not ported — an unknown or missing
//! `detail.type` yields an empty `DetailDisplay` (the same result as the
//! `"unknown"` case) so the caller's humanized name still renders. Inputs
//! inside the TS union behave identically on both sides; only inputs the TS
//! types make unreachable diverge (throw there, empty display here).
//! `legacyAgentNotificationToolCall` likewise returns `None` for events
//! outside the four legacy notifications instead of TS's record-index
//! `undefined` name, which only malformed `agentMessage` values reach.
//!
//! `isTimelineTurnTrigger` is private in `timeline_projection.rs`, so its
//! ~15 lines are inlined here (crate convention), not made `pub(crate)`.

use serde_json::{Map, Value};

use agents_kernel_tools::tool_name_normalization::{
    get_paseo_tool_leaf_name, is_likely_external_tool_name, is_paseo_tool_name,
};

pub const MAX_SUMMARY_CHARS: usize = 120;
const SCAN_WINDOW_CHARS: usize = MAX_SUMMARY_CHARS * 4;
const MAX_TOOL_INPUT_CHARS: usize = 400;
const MAX_TOOL_SUMMARY_CHARS: usize = 200;

// ---------------------------------------------------------------------------
// Small JS-string helpers (JS length/slicing is in UTF-16 code units)
// ---------------------------------------------------------------------------

fn js_len(s: &str) -> usize {
    s.encode_utf16().count()
}

fn js_slice(s: &str, start: usize, max_units: usize) -> String {
    let units: Vec<u16> = s.encode_utf16().skip(start).take(max_units).collect();
    String::from_utf16_lossy(&units)
}

/// Chars in JS `\s` / trim's WhiteSpace + LineTerminator set.
fn is_js_whitespace(c: char) -> bool {
    matches!(
        c,
        '\t' | '\n' | '\u{b}' | '\u{c}' | '\r' | ' ' | '\u{a0}' | '\u{1680}' | '\u{2000}'
            ..='\u{200a}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202f}'
                | '\u{205f}'
                | '\u{3000}'
                | '\u{feff}'
    )
}

fn js_trim(s: &str) -> &str {
    s.trim_matches(is_js_whitespace)
}

fn js_trim_end(s: &str) -> &str {
    s.trim_end_matches(is_js_whitespace)
}

/// JS `s.replace(/\s+/g, " ")`.
fn collapse_js_whitespace(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut in_run = false;
    for c in s.chars() {
        if is_js_whitespace(c) {
            if !in_run {
                out.push(' ');
                in_run = true;
            }
        } else {
            out.push(c);
            in_run = false;
        }
    }
    out
}

/// JS `String(value)` for JSON numbers (`5` not `5.0`, no exponent below 1e21).
fn js_number_to_string(n: &serde_json::Number) -> String {
    if let Some(i) = n.as_i64() {
        return i.to_string();
    }
    if let Some(u) = n.as_u64() {
        return u.to_string();
    }
    let f = n.as_f64().unwrap_or(0.0);
    if f == f.trunc() && f.abs() < 1e21 {
        format!("{f:.0}")
    } else {
        format!("{f}")
    }
}

fn is_js_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().is_some_and(|f| f != 0.0),
        Value::String(s) => !s.is_empty(),
        _ => true,
    }
}

/// JS `typeof value === "string" && value.length > 0` (empty excluded, blank kept).
fn read_string(value: Option<&Value>) -> Option<String> {
    match value.and_then(Value::as_str) {
        Some(s) if !s.is_empty() => Some(s.to_string()),
        _ => None,
    }
}

fn str_field<'a>(obj: &'a Value, key: &str) -> &'a str {
    obj.get(key).and_then(Value::as_str).unwrap_or("")
}

// ---------------------------------------------------------------------------
// summary-text.ts: toSummaryText
// ---------------------------------------------------------------------------

/// `toSummaryText`: collapse whitespace runs, then cap at 120 chars with `…`.
pub fn to_summary_text(value: &str) -> Option<String> {
    let is_partial = js_len(value) > SCAN_WINDOW_CHARS;
    let window = js_slice(value, 0, SCAN_WINDOW_CHARS);
    let collapsed_owned = collapse_js_whitespace(&window);
    let collapsed = js_trim(&collapsed_owned);
    if collapsed.is_empty() {
        return None;
    }
    if js_len(collapsed) <= MAX_SUMMARY_CHARS && !is_partial {
        return Some(collapsed.to_string());
    }
    // `dropTrailingHighSurrogate(slice(0, 119)).trimEnd()` + "…": a cut that
    // splits a surrogate pair drops the lone high surrogate.
    let mut units: Vec<u16> = collapsed
        .encode_utf16()
        .take(MAX_SUMMARY_CHARS - 1)
        .collect();
    if let Some(&last) = units.last() {
        if (0xd800..=0xdbff).contains(&last) {
            units.pop();
        }
    }
    let kept = String::from_utf16_lossy(&units);
    Some(format!("{}…", js_trim_end(&kept)))
}

// ---------------------------------------------------------------------------
// path-utils.ts: stripCwdPrefix
// ---------------------------------------------------------------------------

fn strip_cwd_prefix(file_path: &str, cwd: Option<&str>) -> String {
    let Some(cwd) = cwd.filter(|c| !c.is_empty()) else {
        return file_path.to_string();
    };
    if file_path.is_empty() {
        return file_path.to_string();
    }
    let normalized_cwd = cwd.replace('\\', "/");
    let normalized_cwd = normalized_cwd.trim_end_matches('/');
    let normalized_path = file_path.replace('\\', "/");
    let prefix = format!("{normalized_cwd}/");
    if let Some(rest) = normalized_path.strip_prefix(&prefix) {
        return rest.to_string();
    }
    if normalized_path == normalized_cwd {
        return ".".to_string();
    }
    file_path.to_string()
}

// ---------------------------------------------------------------------------
// catalog.ts: the 44-entry table (label + context spec as data)
// ---------------------------------------------------------------------------

enum ContextSpec {
    None,
    Fields(&'static [&'static str]),
    TargetAgent,
    FieldOrTargetAgent(&'static str),
    Workspace,
}

struct PaseoToolEntry {
    name: &'static str,
    label: &'static str,
    context: ContextSpec,
}

use ContextSpec as C;

static PASEO_TOOL_CATALOG: &[PaseoToolEntry] = &[
    // Agents
    PaseoToolEntry {
        name: "create_agent",
        label: "Create agent",
        context: C::Fields(&["title", "initialPrompt"]),
    },
    PaseoToolEntry {
        name: "send_agent_prompt",
        label: "Send message",
        context: C::Fields(&["prompt"]),
    },
    PaseoToolEntry {
        name: "get_agent_status",
        label: "Check agent",
        context: C::TargetAgent,
    },
    PaseoToolEntry {
        name: "get_agent_activity",
        label: "Read agent activity",
        context: C::TargetAgent,
    },
    PaseoToolEntry {
        name: "list_agents",
        label: "List agents",
        context: C::None,
    },
    PaseoToolEntry {
        name: "update_agent",
        label: "Update agent",
        context: C::FieldOrTargetAgent("name"),
    },
    PaseoToolEntry {
        name: "set_agent_mode",
        label: "Set agent mode",
        context: C::Fields(&["modeId"]),
    },
    PaseoToolEntry {
        name: "cancel_agent",
        label: "Cancel agent",
        context: C::TargetAgent,
    },
    PaseoToolEntry {
        name: "archive_agent",
        label: "Archive agent",
        context: C::TargetAgent,
    },
    PaseoToolEntry {
        name: "kill_agent",
        label: "Kill agent",
        context: C::TargetAgent,
    },
    PaseoToolEntry {
        name: "list_pending_permissions",
        label: "List permissions",
        context: C::None,
    },
    PaseoToolEntry {
        name: "respond_to_permission",
        label: "Respond to permission",
        context: C::TargetAgent,
    },
    // Workspaces and scripts
    PaseoToolEntry {
        name: "create_workspace",
        label: "Create workspace",
        context: C::Workspace,
    },
    PaseoToolEntry {
        name: "list_hosts",
        label: "List hosts",
        context: C::None,
    },
    PaseoToolEntry {
        name: "list_workspaces",
        label: "List workspaces",
        context: C::None,
    },
    PaseoToolEntry {
        name: "rename_workspace",
        label: "Rename workspace",
        context: C::Fields(&["title"]),
    },
    PaseoToolEntry {
        name: "update_workspace",
        label: "Update workspace",
        context: C::Fields(&["title", "workspaceId"]),
    },
    PaseoToolEntry {
        name: "archive_workspace",
        label: "Archive workspace",
        context: C::Fields(&["workspaceId"]),
    },
    PaseoToolEntry {
        name: "list_workspace_scripts",
        label: "List scripts",
        context: C::None,
    },
    PaseoToolEntry {
        name: "start_workspace_script",
        label: "Start script",
        context: C::Fields(&["scriptName"]),
    },
    PaseoToolEntry {
        name: "stop_workspace_script",
        label: "Stop script",
        context: C::Fields(&["scriptName"]),
    },
    // Terminals
    PaseoToolEntry {
        name: "create_terminal",
        label: "Create terminal",
        context: C::Fields(&["name", "command"]),
    },
    PaseoToolEntry {
        name: "list_terminals",
        label: "List terminals",
        context: C::None,
    },
    PaseoToolEntry {
        name: "capture_terminal",
        label: "Read terminal",
        context: C::Fields(&["terminalId"]),
    },
    PaseoToolEntry {
        name: "send_terminal_keys",
        label: "Send keys",
        context: C::Fields(&["keys"]),
    },
    PaseoToolEntry {
        name: "kill_terminal",
        label: "Kill terminal",
        context: C::Fields(&["terminalId"]),
    },
    // Change requests
    PaseoToolEntry {
        name: "subscribe_change_request",
        label: "Watch change request",
        context: C::Fields(&["url"]),
    },
    PaseoToolEntry {
        name: "unsubscribe_change_request",
        label: "Stop watching change request",
        context: C::Fields(&["url"]),
    },
    PaseoToolEntry {
        name: "change_request_update",
        label: "Change request update",
        context: C::None,
    },
    // Schedules and heartbeats
    PaseoToolEntry {
        name: "create_schedule",
        label: "Create schedule",
        context: C::Fields(&["name", "cron"]),
    },
    PaseoToolEntry {
        name: "create_heartbeat",
        label: "Create heartbeat",
        context: C::Fields(&["name", "cron"]),
    },
    PaseoToolEntry {
        name: "update_schedule",
        label: "Update schedule",
        context: C::Fields(&["name", "id"]),
    },
    PaseoToolEntry {
        name: "list_schedules",
        label: "List schedules",
        context: C::None,
    },
    PaseoToolEntry {
        name: "inspect_schedule",
        label: "Inspect schedule",
        context: C::Fields(&["id"]),
    },
    PaseoToolEntry {
        name: "schedule_logs",
        label: "Read schedule logs",
        context: C::Fields(&["id"]),
    },
    PaseoToolEntry {
        name: "run_schedule_once",
        label: "Run schedule",
        context: C::Fields(&["id"]),
    },
    PaseoToolEntry {
        name: "pause_schedule",
        label: "Pause schedule",
        context: C::Fields(&["id"]),
    },
    PaseoToolEntry {
        name: "resume_schedule",
        label: "Resumed schedule",
        context: C::Fields(&["id"]),
    },
    PaseoToolEntry {
        name: "delete_schedule",
        label: "Delete schedule",
        context: C::Fields(&["id"]),
    },
    PaseoToolEntry {
        name: "delete_heartbeat",
        label: "Delete heartbeat",
        context: C::Fields(&["id"]),
    },
    // Providers
    PaseoToolEntry {
        name: "list_providers",
        label: "List providers",
        context: C::None,
    },
    PaseoToolEntry {
        name: "list_models",
        label: "List models",
        context: C::Fields(&["provider"]),
    },
    PaseoToolEntry {
        name: "list_profiles",
        label: "List profiles",
        context: C::None,
    },
    PaseoToolEntry {
        name: "inspect_provider",
        label: "Inspect provider",
        context: C::Fields(&["provider"]),
    },
];

/// `isPresent`: non-blank string | non-empty array | number.
fn is_present(value: &Value) -> bool {
    match value {
        Value::String(s) => !js_trim(s).is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Number(_) => true,
        _ => false,
    }
}

fn base_name(value: Option<&Value>) -> Option<String> {
    let s = value.and_then(Value::as_str)?;
    s.split(['/', '\\'])
        .filter(|seg| !seg.is_empty())
        .last()
        .map(str::to_string)
}

fn eval_context(
    spec: &ContextSpec,
    input: Option<&Map<String, Value>>,
    target_agent: Option<&Value>,
) -> Option<Value> {
    let get = |key: &str| input.and_then(|m| m.get(key));
    match spec {
        ContextSpec::None => None,
        ContextSpec::Fields(keys) => keys
            .iter()
            .find_map(|k| get(k).filter(|v| is_present(v)).cloned()),
        ContextSpec::TargetAgent => target_agent.cloned(),
        ContextSpec::FieldOrTargetAgent(key) => get(key)
            .filter(|v| is_present(v))
            .cloned()
            .or_else(|| target_agent.cloned()),
        ContextSpec::Workspace => ["title", "branchName", "branch"]
            .iter()
            .find_map(|k| get(k).filter(|v| is_present(v)).cloned())
            .or_else(|| {
                base_name(get("path"))
                    .filter(|s| !js_trim(s).is_empty())
                    .map(Value::String)
            }),
    }
}

/// `formatContext`: string → summary text, number → `String(n)`, array →
/// first string summarised plus `+N` for the rest.
fn format_context(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => to_summary_text(s),
        Value::Number(n) => Some(js_number_to_string(n)),
        Value::Array(a) => {
            let head = a
                .first()
                .and_then(Value::as_str)
                .and_then(to_summary_text)?;
            if a.len() > 1 {
                Some(format!("{head} +{}", a.len() - 1))
            } else {
                Some(head)
            }
        }
        _ => None,
    }
}

fn humanize_leaf_name(leaf_name: &str) -> String {
    let mut sentence = String::with_capacity(leaf_name.len());
    let mut in_run = false;
    for c in leaf_name.chars() {
        if matches!(c, '.' | '_' | '-') {
            if !in_run {
                sentence.push(' ');
                in_run = true;
            }
        } else {
            sentence.push(c);
            in_run = false;
        }
    }
    let sentence = js_trim(&sentence).to_lowercase();
    let mut chars = sentence.chars();
    match chars.next() {
        None => String::new(),
        Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
    }
}

fn paseo_leaf_name(tool_name: &str) -> Option<String> {
    if is_paseo_tool_name(tool_name) {
        return get_paseo_tool_leaf_name(tool_name);
    }
    let normalized = tool_name.trim().to_lowercase();
    if normalized.starts_with("paseo_") && !normalized.starts_with("paseo__") {
        Some(normalized["paseo_".len()..].to_string())
    } else {
        None
    }
}

static COMPLETED_LABELS: &[(&str, &str)] = &[
    ("create_agent", "Created agent"),
    ("send_agent_prompt", "Sent message"),
    ("get_agent_status", "Checked agent"),
    ("get_agent_activity", "Read agent activity"),
    ("list_agents", "Listed agents"),
    ("update_agent", "Updated agent"),
    ("set_agent_mode", "Set agent mode"),
    ("cancel_agent", "Canceled agent"),
    ("archive_agent", "Archived agent"),
    ("kill_agent", "Killed agent"),
    ("list_pending_permissions", "Listed permissions"),
    ("respond_to_permission", "Responded to permission"),
    ("create_workspace", "Created workspace"),
    ("list_hosts", "Listed hosts"),
    ("list_workspaces", "Listed workspaces"),
    ("rename_workspace", "Renamed workspace"),
    ("update_workspace", "Updated workspace"),
    ("archive_workspace", "Archived workspace"),
    ("list_workspace_scripts", "Listed scripts"),
    ("start_workspace_script", "Started script"),
    ("stop_workspace_script", "Stopped script"),
    ("create_terminal", "Created terminal"),
    ("attach_to_terminal", "Attached to terminal"),
    ("list_terminals", "Listed terminals"),
    ("get_terminal_output", "Read terminal output"),
    ("send_terminal_keys", "Sent keys"),
    ("stop_terminal", "Stopped terminal"),
    ("post_background_work", "Reported background work"),
    ("list_background_work", "Listed background work"),
    ("wait_for_finish", "Waited for finish"),
    ("read_own_context", "Read own context"),
    ("create_schedule", "Created schedule"),
    ("update_schedule", "Updated schedule"),
    ("delete_schedule", "Deleted schedule"),
    ("list_schedules", "Listed schedules"),
    ("inspect_schedule", "Inspected schedule"),
    ("schedule_logs", "Read schedule logs"),
    ("run_schedule_once", "Ran schedule"),
    ("pause_schedule", "Paused schedule"),
    ("unpause_schedule", "Resumed schedule"),
    ("list_providers", "Listed providers"),
    ("list_models", "Listed models"),
    ("list_profiles", "Listed profiles"),
    ("inspect_provider", "Inspected provider"),
];

/// `getPaseoToolActionLabel`: semantic action label for summaries.
pub fn get_paseo_tool_action_label(tool_name: &str) -> Option<String> {
    let leaf_name = paseo_leaf_name(tool_name)?;
    match COMPLETED_LABELS.iter().find(|(n, _)| *n == leaf_name) {
        Some((_, label)) => Some((*label).to_string()),
        None => Some(humanize_leaf_name(&leaf_name)),
    }
}

/// `getPaseoToolTargetAgentId`: the agent a Paseo call acts on.
pub fn get_paseo_tool_target_agent_id(tool_name: &str, detail: Option<&Value>) -> Option<String> {
    let detail = detail?;
    paseo_leaf_name(tool_name)?;
    read_string_field(read_tool_input(detail), "agentId")
}

/// `PASEO_TOOL_NAMES` in catalog order.
pub fn paseo_tool_names() -> Vec<String> {
    PASEO_TOOL_CATALOG
        .iter()
        .map(|e| e.name.to_string())
        .collect()
}

fn read_tool_input(detail: &Value) -> Option<&Map<String, Value>> {
    if detail.get("type").and_then(Value::as_str) != Some("unknown") {
        return None;
    }
    detail.get("input").and_then(Value::as_object)
}

fn read_string_field(input: Option<&Map<String, Value>>, key: &str) -> Option<String> {
    read_string(input.and_then(|m| m.get(key)))
}

/// `buildPaseoToolDisplay`: `null` for tools outside the Paseo namespace
/// (returned here as `None`, and as `Value::Null` by the napi binding).
pub fn build_paseo_tool_display(
    tool_name: &str,
    detail: &Value,
    target_agent_title: Option<&Value>,
) -> Option<Value> {
    if detail.get("type").and_then(Value::as_str) != Some("unknown") {
        return None;
    }
    let leaf_name = paseo_leaf_name(tool_name)?;
    // Unknown Paseo leaves still get a humanized display name (TS:
    // `if (!entry) return { displayName: humanizeLeafName(leafName) }`).
    let Some(entry) = PASEO_TOOL_CATALOG.iter().find(|e| e.name == leaf_name) else {
        let mut display = Map::new();
        display.insert(
            "displayName".to_string(),
            Value::String(humanize_leaf_name(&leaf_name)),
        );
        return Some(Value::Object(display));
    };
    let tool_input = read_tool_input(detail);
    let target_agent = target_agent_title
        .filter(|v| !v.is_null())
        .cloned()
        .or_else(|| read_string_field(tool_input, "agentId").map(Value::String));
    let summary = eval_context(&entry.context, tool_input, target_agent.as_ref())
        .and_then(|v| format_context(&v));
    let mut display = Map::new();
    display.insert(
        "displayName".to_string(),
        Value::String(entry.label.to_string()),
    );
    if let Some(summary) = summary.filter(|s| !s.is_empty()) {
        display.insert("summary".to_string(), Value::String(summary));
    }
    Some(Value::Object(display))
}

// ---------------------------------------------------------------------------
// agent-message.ts: legacyAgentNotificationToolCall
// ---------------------------------------------------------------------------

/// `legacyAgentNotificationToolCall`: the plain tool call current daemons send
/// for lifecycle notifications; `None` for peer messages and unknown events.
pub fn legacy_agent_notification_tool_call(message: &Value) -> Option<Value> {
    let name = match message.get("event").and_then(Value::as_str) {
        Some("finished") => "agent_finished",
        Some("errored") => "agent_errored",
        Some("permission-required") => "agent_needs_permission",
        Some("closed") => "agent_closed",
        _ => return None,
    };
    let sender = message.get("sender");
    let label = sender
        .and_then(|s| s.get("title").filter(|v| !v.is_null()).cloned())
        .or_else(|| sender.and_then(|s| s.get("id")).cloned())
        .unwrap_or(Value::Null);
    let text = message.get("text").cloned().unwrap_or(Value::Null);
    let mut detail = Map::new();
    detail.insert("type".to_string(), Value::String("plain_text".to_string()));
    detail.insert("label".to_string(), label);
    detail.insert("text".to_string(), text);
    detail.insert("icon".to_string(), Value::String("bot".to_string()));
    let mut call = Map::new();
    call.insert("name".to_string(), Value::String(name.to_string()));
    call.insert("detail".to_string(), Value::Object(detail));
    Some(Value::Object(call))
}

// ---------------------------------------------------------------------------
// tool-call-display.ts: buildToolCallDisplayModel
// ---------------------------------------------------------------------------

#[derive(Default)]
struct DetailDisplay {
    display_name: Option<String>,
    summary: Option<String>,
}

fn humanize_tool_name(name: &str) -> String {
    let trimmed = js_trim(name);
    if trimmed.is_empty() {
        return name.to_string();
    }
    if trimmed.contains([':', '.', '/']) || trimmed.contains("__") {
        return trimmed.to_string();
    }
    let replaced: String = {
        let mut out = String::with_capacity(trimmed.len());
        let mut in_run = false;
        for c in trimmed.chars() {
            if matches!(c, '.' | '_' | '-') {
                if !in_run {
                    out.push(' ');
                    in_run = true;
                }
            } else {
                out.push(c);
                in_run = false;
            }
        }
        out
    };
    let joined = replaced
        .split(' ')
        .filter(|seg| !seg.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase();
    let mut chars = joined.chars();
    match chars.next() {
        None => joined,
        Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
    }
}

fn format_error_text(error: Option<&Value>) -> Option<String> {
    match error {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(obj) if obj.is_object() => match obj.get("content").and_then(Value::as_str) {
            Some(content) => Some(content.to_string()),
            // `JSON.stringify(error, null, 2)`; `String(error)` fallback is
            // unreachable for JSON values.
            None => serde_json::to_string_pretty(obj).ok(),
        },
        Some(other) => serde_json::to_string_pretty(other).ok(),
    }
}

fn build_canonical_detail_display(detail: &Value, cwd: Option<&str>) -> DetailDisplay {
    let field = |key: &str| detail.get(key).and_then(Value::as_str).map(str::to_string);
    let file_display = |display_name: &str| DetailDisplay {
        display_name: Some(display_name.to_string()),
        summary: detail
            .get("filePath")
            .and_then(Value::as_str)
            .map(|p| strip_cwd_prefix(p, cwd)),
    };
    match detail.get("type").and_then(Value::as_str) {
        Some("shell") => DetailDisplay {
            display_name: Some("Shell".to_string()),
            summary: field("command"),
        },
        Some("read") => file_display("Read"),
        Some("edit") => file_display("Edit"),
        Some("write") => file_display("Write"),
        Some("search") => DetailDisplay {
            display_name: Some("Search".to_string()),
            summary: field("query"),
        },
        Some("fetch") => DetailDisplay {
            display_name: Some("Fetch".to_string()),
            summary: field("url"),
        },
        Some("worktree_setup") => DetailDisplay {
            display_name: Some("Worktree setup".to_string()),
            summary: field("branchName"),
        },
        Some("sub_agent") => DetailDisplay {
            display_name: Some(
                read_string(detail.get("subAgentType")).unwrap_or_else(|| "Task".to_string()),
            ),
            summary: read_string(detail.get("description")),
        },
        Some("plain_text") => DetailDisplay {
            display_name: None,
            summary: field("label"),
        },
        Some("plan") => DetailDisplay {
            display_name: Some("Plan".to_string()),
            summary: None,
        },
        // "unknown" — and, per the module doc, any type outside the TS union.
        _ => DetailDisplay::default(),
    }
}

fn build_unknown_detail_override(input: &Value) -> DetailDisplay {
    let detail_type = input
        .get("detail")
        .and_then(|d| d.get("type"))
        .and_then(Value::as_str);
    let lower_name = str_field(input, "name").trim().to_lowercase();
    if detail_type == Some("unknown") && lower_name == "task" {
        let summary = match input.get("metadata") {
            Some(meta) if meta.is_object() => read_string(meta.get("subAgentActivity")),
            _ => None,
        };
        return DetailDisplay {
            display_name: Some("Task".to_string()),
            summary,
        };
    }
    if detail_type == Some("unknown") && lower_name == "thinking" {
        return DetailDisplay {
            display_name: Some("Thinking".to_string()),
            summary: None,
        };
    }
    if lower_name == "terminal" {
        let summary = if detail_type == Some("plain_text") {
            read_string(input.get("detail").and_then(|d| d.get("label")))
        } else {
            None
        };
        return DetailDisplay {
            display_name: Some("Terminal".to_string()),
            summary,
        };
    }
    DetailDisplay::default()
}

/// `buildToolCallDisplayModel`. `input` carries the tool-call fields
/// (`name`, `status`, `error`, `detail`, `metadata`, optional `cwd` and
/// `targetAgentTitle`) as a JSON object; TS's picked-fields object is
/// structurally the same.
pub fn build_tool_call_display_model(input: &Value) -> Value {
    let empty_detail = Value::Object(Map::new());
    let detail = input.get("detail").unwrap_or(&empty_detail);
    let error_text = if input.get("status").and_then(Value::as_str) == Some("failed") {
        format_error_text(input.get("error"))
    } else {
        None
    };

    let finish = |display_name: String, summary: Option<String>| {
        let mut model = Map::new();
        model.insert("displayName".to_string(), Value::String(display_name));
        if let Some(summary) = summary.filter(|s| !s.is_empty()) {
            model.insert("summary".to_string(), Value::String(summary));
        }
        if let Some(error_text) = error_text.filter(|s| !s.is_empty()) {
            model.insert("errorText".to_string(), Value::String(error_text));
        }
        Value::Object(model)
    };

    if let Some(paseo) = build_paseo_tool_display(
        str_field(input, "name"),
        detail,
        input.get("targetAgentTitle"),
    ) {
        return finish(
            paseo
                .get("displayName")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            paseo
                .get("summary")
                .and_then(Value::as_str)
                .map(str::to_string),
        );
    }

    let canonical =
        build_canonical_detail_display(detail, input.get("cwd").and_then(Value::as_str));
    let override_display = build_unknown_detail_override(input);
    let display_name = override_display
        .display_name
        .or(canonical.display_name)
        .unwrap_or_else(|| humanize_tool_name(str_field(input, "name")));
    let summary = override_display.summary.or(canonical.summary);
    finish(display_name, summary)
}

// ---------------------------------------------------------------------------
// activity-curator.ts: curateProjectedActivityEntries / curateAgentActivity /
// summarizeAgentActivity
// ---------------------------------------------------------------------------

/// `ActivityCuratorOptions` with TS defaults applied.
#[derive(Clone, Debug)]
pub struct ActivityCuratorOptions {
    pub max_items: usize,
    pub label_assistant_messages: bool,
    pub include_kinds: Option<Vec<String>>,
    pub include_external_tool_input: bool,
}

impl Default for ActivityCuratorOptions {
    fn default() -> Self {
        Self {
            max_items: 0,
            label_assistant_messages: false,
            include_kinds: None,
            include_external_tool_input: true,
        }
    }
}

pub fn curator_options_from_value(options: Option<&Value>) -> ActivityCuratorOptions {
    let Some(options) = options.filter(|v| v.is_object()) else {
        return ActivityCuratorOptions::default();
    };
    let max_items = options
        .get("maxItems")
        .and_then(Value::as_f64)
        .filter(|n| *n > 0.0)
        .map(|n| n as usize)
        .unwrap_or(0);
    let label_assistant_messages = options
        .get("labelAssistantMessages")
        .is_some_and(is_js_truthy);
    let include_kinds = match options.get("includeKinds") {
        Some(Value::Array(kinds)) => Some(
            kinds
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect(),
        ),
        _ => None,
    };
    let include_external_tool_input = match options.get("includeExternalToolInput") {
        None | Some(Value::Null) => true,
        Some(v) => is_js_truthy(v),
    };
    ActivityCuratorOptions {
        max_items,
        label_assistant_messages,
        include_kinds,
        include_external_tool_input,
    }
}

fn activity_entry(text: String) -> Value {
    let mut entry = Map::new();
    entry.insert("text".to_string(), Value::String(text));
    Value::Object(entry)
}

fn append_text_entry(entries: &mut Vec<Value>, item: &Value, options: &ActivityCuratorOptions) {
    let text = js_trim(str_field(item, "text"));
    if text.is_empty() {
        return;
    }
    let prefix = if item.get("type").and_then(Value::as_str) == Some("reasoning") {
        "[Thought] "
    } else if options.label_assistant_messages {
        "[Assistant] "
    } else {
        ""
    };
    entries.push(activity_entry(format!("{prefix}{text}")));
}

fn append_body(entries: &mut Vec<Value>, text: Option<&Value>) {
    if let Some(body) = text
        .and_then(Value::as_str)
        .map(js_trim)
        .filter(|b| !b.is_empty())
    {
        entries.push(activity_entry(body.to_string()));
    }
}

/// `formatToolInputJson`: compact JSON, capped at 400 chars with `...`.
fn format_tool_input_json(input: Option<&Value>) -> Option<String> {
    let encoded = serde_json::to_string(input?);
    let encoded = encoded.ok()?;
    if encoded.is_empty() {
        return None;
    }
    if js_len(&encoded) <= MAX_TOOL_INPUT_CHARS {
        Some(encoded)
    } else {
        Some(format!(
            "{}...",
            js_slice(&encoded, 0, MAX_TOOL_INPUT_CHARS)
        ))
    }
}

fn format_tool_summary(summary: Option<&str>) -> Option<String> {
    let normalized_owned;
    let normalized = match summary {
        None => return None,
        Some(s) => {
            normalized_owned = collapse_js_whitespace(s);
            js_trim(&normalized_owned)
        }
    };
    if normalized.is_empty() {
        return None;
    }
    if js_len(normalized) <= MAX_TOOL_SUMMARY_CHARS {
        Some(normalized.to_string())
    } else {
        Some(format!(
            "{}...",
            js_slice(normalized, 0, MAX_TOOL_SUMMARY_CHARS - 3)
        ))
    }
}

fn input_from_unknown_detail<'a>(detail: Option<&'a Value>) -> Option<&'a Value> {
    let detail = detail?;
    if detail.get("type").and_then(Value::as_str) == Some("unknown") {
        detail.get("input")
    } else {
        None
    }
}

fn format_tool_call_entry(item: &Value, options: &ActivityCuratorOptions) -> Value {
    let detail = item.get("detail");
    let input_json = format_tool_input_json(input_from_unknown_detail(detail));
    let display = build_tool_call_display_model(item);
    let display_name = display
        .get("displayName")
        .and_then(Value::as_str)
        .unwrap_or("");
    let summary = format_tool_summary(display.get("summary").and_then(Value::as_str));
    let name = str_field(item, "name");
    if options.include_external_tool_input && is_likely_external_tool_name(name) {
        if let Some(input_json) = input_json {
            return activity_entry(format!("[{display_name}] {input_json}"));
        }
    }
    match summary {
        Some(summary) => activity_entry(format!("[{display_name}] {summary}")),
        None => activity_entry(format!("[{display_name}]")),
    }
}

/// `isTimelineTurnTrigger` (@agentcore/protocol/timeline-turn), inlined from
/// `timeline_projection.rs` where it is private.
fn is_timeline_turn_trigger(item: &Value) -> bool {
    match item.get("type").and_then(Value::as_str) {
        Some("user_message") | Some("provider_switch") => true,
        Some("tool_call") => matches!(
            item.get("name").and_then(Value::as_str),
            Some(
                "heartbeat"
                    | "agent_message"
                    | "agent_finished"
                    | "agent_errored"
                    | "agent_needs_permission"
                    | "agent_closed"
            )
        ),
        _ => false,
    }
}

/// Template-literal coercion for sender title/id (`${value}`).
fn js_template_string(value: Option<&Value>) -> String {
    match value {
        None => "undefined".to_string(),
        Some(Value::Null) => "null".to_string(),
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => js_number_to_string(n),
        Some(Value::Bool(b)) => b.to_string(),
        Some(other) => serde_json::to_string(other).unwrap_or_default(),
    }
}

fn append_tool_call_entries(
    entries: &mut Vec<Value>,
    item: &Value,
    options: &ActivityCuratorOptions,
) {
    let agent_message = item.get("agentMessage");
    if agent_message
        .and_then(|m| m.get("event"))
        .and_then(Value::as_str)
        == Some("message")
    {
        let am = agent_message.expect("checked above");
        let sender = am.get("sender");
        let title = sender
            .and_then(|s| s.get("title").filter(|v| !v.is_null()))
            .or_else(|| sender.and_then(|s| s.get("id")));
        entries.push(activity_entry(format!(
            "[Message received] {}",
            js_template_string(title)
        )));
        append_body(entries, am.get("text"));
        return;
    }

    let call_owned;
    let call: &Value = match agent_message.and_then(legacy_agent_notification_tool_call) {
        Some(legacy) => {
            let mut merged = item.as_object().cloned().unwrap_or_default();
            if let Some((name, detail)) = legacy
                .get("name")
                .cloned()
                .zip(legacy.get("detail").cloned())
            {
                merged.insert("name".to_string(), name);
                merged.insert("detail".to_string(), detail);
            }
            call_owned = Value::Object(merged);
            &call_owned
        }
        None => item,
    };

    entries.push(format_tool_call_entry(call, options));
    // A prompt the daemon delivered is read in full, like a person's prompt.
    let detail = call.get("detail");
    if is_timeline_turn_trigger(call)
        && detail.and_then(|d| d.get("type")).and_then(Value::as_str) == Some("plain_text")
    {
        append_body(entries, detail.and_then(|d| d.get("text")));
    }
}

/// `curateProjectedActivityEntries`: render already-projected items as
/// `{text}` entries. `max_items: 0` means unlimited.
pub fn curate_projected_activity_entries(
    items: &[Value],
    options: &ActivityCuratorOptions,
) -> Vec<Value> {
    if items.is_empty() {
        return Vec::new();
    }
    let recent: &[Value] = if options.max_items > 0 && items.len() > options.max_items {
        &items[items.len() - options.max_items..]
    } else {
        items
    };

    let mut entries = Vec::new();
    for item in recent {
        let item_type = item.get("type").and_then(Value::as_str).unwrap_or("");
        if let Some(kinds) = &options.include_kinds {
            if !kinds.iter().any(|k| k == item_type) {
                continue;
            }
        }
        match item_type {
            "user_message" => entries.push(activity_entry(format!(
                "[User] {}",
                js_trim(str_field(item, "text"))
            ))),
            "assistant_message" | "reasoning" => append_text_entry(&mut entries, item, options),
            "tool_call" => append_tool_call_entries(&mut entries, item, options),
            "todo" => {
                entries.push(activity_entry("[Tasks]".to_string()));
                if let Some(tasks) = item.get("items").and_then(Value::as_array) {
                    for task in tasks {
                        let checkbox = if task.get("completed").is_some_and(is_js_truthy) {
                            "[x]"
                        } else {
                            "[ ]"
                        };
                        entries.push(activity_entry(format!(
                            "- {checkbox} {}",
                            str_field(task, "text")
                        )));
                    }
                }
            }
            "error" => entries.push(activity_entry(format!(
                "[Error] {}",
                str_field(item, "message")
            ))),
            "compaction" => entries.push(activity_entry("[Compacted]".to_string())),
            "provider_switch" => entries.push(activity_entry(format!(
                "[Switched provider: {} -> {}]",
                str_field(item, "fromProvider"),
                str_field(item, "toProvider")
            ))),
            _ => {}
        }
    }
    entries
}

/// `projectForCuration`: index position stands in for canonical seq.
fn project_for_curation(items: &[Value]) -> Vec<Value> {
    let rows: Vec<Value> = items
        .iter()
        .enumerate()
        .map(|(index, item)| {
            let mut row = Map::new();
            row.insert("seq".to_string(), Value::Number((index as i64 + 1).into()));
            row.insert("timestamp".to_string(), Value::String(String::new()));
            row.insert("item".to_string(), item.clone());
            Value::Object(row)
        })
        .collect();
    agents_kernel_store::timeline_projection::project_timeline_rows(&rows, "projected")
        .iter()
        .map(|entry| entry.get("item").cloned().unwrap_or(Value::Null))
        .collect()
}

/// `curateAgentActivity`: project the timeline, then render each entry.
pub fn curate_agent_activity(timeline: &[Value], options: &ActivityCuratorOptions) -> String {
    let entries = curate_projected_activity_entries(&project_for_curation(timeline), options);
    if entries.is_empty() {
        return "No activity to display.".to_string();
    }
    entries
        .iter()
        .map(|e| e.get("text").and_then(Value::as_str).unwrap_or(""))
        .collect::<Vec<_>>()
        .join("\n")
}

/// `summarizeAgentActivity`: `{updateCount, content}` with a projected-count header.
pub fn summarize_agent_activity(timeline: &[Value], limit: Option<i64>) -> Value {
    let selection = agents_kernel_store::timeline_projection::select_items_by_projected_limit(
        timeline,
        "tail",
        limit.unwrap_or(0),
    );
    let total_projected = selection
        .get("totalProjected")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let shown_projected = selection
        .get("shownProjected")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let noun = if total_projected == 1 {
        "activity"
    } else {
        "activities"
    };
    let count_header = match limit {
        Some(limit) if limit != 0 && shown_projected < total_projected => {
            format!("Showing {shown_projected} of {total_projected} {noun} (limited to {limit})")
        }
        _ => format!("Showing all {total_projected} {noun}"),
    };
    let selected_items: Vec<Value> = selection
        .get("items")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let content = format!(
        "{count_header}\n\n{}",
        curate_agent_activity(&selected_items, &ActivityCuratorOptions::default())
    );
    let mut result = Map::new();
    result.insert(
        "updateCount".to_string(),
        Value::Number((timeline.len() as i64).into()),
    );
    result.insert("content".to_string(), Value::String(content));
    Value::Object(result)
}
