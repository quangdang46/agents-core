//! Port of `assertPluginTimelineKind`, `assertPluginTimelineDataSize`, and
//! `limitAgentTimelineItemContent` from
//! `packages/server/src/server/agent/agent-timeline-content.ts`.
//!
//! ponytail seams/approximations:
//! - Item identity: Rust returns an equal value when unchanged (JS returns the
//!   same object reference); harness compares value equality.
//! - JS `Buffer.from(slice, "utf16le").toString("utf16le")` keeps an unmatched
//!   surrogate (JSON.stringify later expands it). A Rust `String` cannot carry
//!   a lone surrogate, so a cut that splits a surrogate pair drops the unmatched
//!   unit — same policy as prior ports (e.g. `create_agent_title`). Marker text
//!   uses the UTF-16 unit count removed, matching TS `text.length - cap`.
//! - `assertPluginTimelineDataSize` measures UTF-8 JSON bytes via `serde_json`
//!   (preserve_order). `undefined`/functions/BigInt/bigint etc. have no JSON
//!   representation in this boundary and are normalized away before the call.

use serde_json::{Map, Value};

use agents_kernel_js::js_text::js_len;

/// `PLUGIN_TIMELINE_DATA_MAX_BYTES` from the TS module.
pub const PLUGIN_TIMELINE_DATA_MAX_BYTES: usize = 64 * 1024;

const TOOL_CALL_BUDGET: i64 = 64 * 1024;
const ITEM_BUDGET: i64 = 256 * 1024;
const NODE_COST: i64 = 8;
const MARKER_COST: i64 = 32;
const SHORT_STRING: i64 = 1024;
const MAX_DEPTH: i64 = 64;

/// `assertPluginTimelineKind`. Returns `Err(message)` mirroring the TS `Error`
/// text when `PluginIdSchema` (`/^[a-z][a-z0-9-]*$/`) does not match.
pub fn assert_plugin_timeline_kind(kind: &str) -> Result<(), String> {
    let valid = {
        let mut chars = kind.chars();
        matches!(chars.next(), Some(c) if c.is_ascii_lowercase())
            && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
    };
    if valid {
        Ok(())
    } else {
        Err(format!(
            "Plugin timeline item kind must start with a lowercase letter and contain only lowercase letters, digits, and dashes: {}",
            serde_json::to_string(kind).unwrap_or_else(|_| "\"\"".to_string())
        ))
    }
}

/// `assertPluginTimelineDataSize`. Returns `Err(message)` when the UTF-8 JSON
/// byte length exceeds `PLUGIN_TIMELINE_DATA_MAX_BYTES`.
pub fn assert_plugin_timeline_data_size(data: &Value) -> Result<(), String> {
    let serialized = serde_json::to_string(data).unwrap_or_default();
    if serialized.len() > PLUGIN_TIMELINE_DATA_MAX_BYTES {
        Err(format!(
            "Plugin timeline item data exceeds {PLUGIN_TIMELINE_DATA_MAX_BYTES} bytes"
        ))
    } else {
        Ok(())
    }
}

/// Retain only `length` UTF-16 units of `text` (JS `Buffer.from(slice,
/// "utf16le").toString("utf16le")`). A lone high surrogate from a split pair
/// is dropped (see module note).
fn retain_text_prefix(text: &str, length: usize) -> String {
    let units: Vec<u16> = text.encode_utf16().take(length).collect();
    String::from_utf16_lossy(&units)
}

fn format_size(units: i64) -> String {
    if units < 1024 {
        format!("{units} B")
    } else if units < 1024 * 1024 {
        format!("{:.1} KB", units as f64 / 1024.0)
    } else {
        format!("{:.1} MB", units as f64 / (1024.0 * 1024.0))
    }
}

fn truncated_marker(units: i64) -> String {
    format!("…[truncated {}]", format_size(units))
}

struct ItemSize {
    node_cost: i64,
    string_lengths: Vec<i64>,
    too_deep: bool,
}

fn measure(value: &Value, depth: i64, size: &mut ItemSize) {
    size.node_cost += NODE_COST;
    if depth > MAX_DEPTH {
        size.too_deep = true;
    } else {
        match value {
            Value::String(s) => size.string_lengths.push(js_len(s) as i64),
            Value::Array(items) => {
                for item in items {
                    measure(item, depth + 1, size);
                }
            }
            Value::Object(obj) => {
                for (key, child) in obj {
                    size.node_cost += js_len(key) as i64;
                    measure(child, depth + 1, size);
                }
            }
            _ => {}
        }
    }
}

/// The largest per-string length that keeps all strings, once cut, within
/// `available` (binary search, identical to TS).
fn find_string_cap(lengths: &[i64], available: i64) -> i64 {
    let mut low: i64 = 0;
    let mut high: i64 = 0;
    for &length in lengths {
        high = high.max(length);
    }
    while low < high {
        let cap = (low + high + 1) / 2; // ceil((low + high) / 2)
        let mut total: i64 = 0;
        for &length in lengths {
            total += length.min(cap);
        }
        if total <= available {
            low = cap;
        } else {
            high = cap - 1;
        }
    }
    low
}

fn cut_string(text: &str, cap: i64) -> String {
    let len = js_len(text) as i64;
    if len <= cap {
        return text.to_string();
    }
    if text.starts_with("data:") {
        return truncated_marker(len);
    }
    format!(
        "{}{}",
        retain_text_prefix(text, cap.max(0) as usize),
        truncated_marker(len - cap)
    )
}

struct CutState {
    string_cap: i64,
    remaining: i64,
}

fn cut(value: &Value, depth: i64, state: &mut CutState) -> Value {
    state.remaining -= NODE_COST;
    if depth > MAX_DEPTH {
        return Value::String("…[truncated]".to_string());
    }
    match value {
        Value::String(s) => {
            let text = cut_string(s, state.string_cap);
            state.remaining -= js_len(&text) as i64;
            Value::String(text)
        }
        Value::Array(items) => {
            let mut changed = false;
            let mut output: Vec<Value> = Vec::with_capacity(items.len());
            for element in items {
                let remaining_before = state.remaining;
                let next = cut(element, depth + 1, state);
                if state.remaining < 0 {
                    // Drop this and later elements. A marker element would break typed arrays.
                    state.remaining = remaining_before;
                    changed = true;
                    break;
                }
                changed |= next != *element;
                output.push(next);
            }
            if changed {
                Value::Array(output)
            } else {
                value.clone()
            }
        }
        Value::Object(obj) => {
            let mut changed = false;
            let mut output: Map<String, Value> = Map::new();
            for (key, child) in obj {
                state.remaining -= js_len(key) as i64;
                let next = cut(child, depth + 1, state);
                changed |= next != *child;
                output.insert(key.clone(), next);
            }
            if changed {
                Value::Object(output)
            } else {
                value.clone()
            }
        }
        other => other.clone(),
    }
}

/// `limitAgentTimelineItemContent`. The item crosses as opaque JSON; `type`
/// selects the tool-call vs item budget (any non-"tool_call" item, including a
/// missing/non-string `type`, uses `ITEM_BUDGET` — TS reads `item.type` the
/// same way on the discriminated union).
pub fn limit_agent_timeline_item_content(item: &Value) -> Value {
    let is_tool_call = item.get("type").and_then(Value::as_str) == Some("tool_call");
    let budget: i64 = if is_tool_call {
        TOOL_CALL_BUDGET
    } else {
        ITEM_BUDGET
    };
    let mut size = ItemSize {
        node_cost: 0,
        string_lengths: Vec::new(),
        too_deep: false,
    };
    measure(item, 0, &mut size);
    let mut string_total: i64 = 0;
    for &length in &size.string_lengths {
        string_total += length;
    }
    if !size.too_deep && size.node_cost + string_total <= budget {
        return item.clone();
    }
    let marker_cost: i64 = MARKER_COST
        * size
            .string_lengths
            .iter()
            .filter(|&&length| length > SHORT_STRING)
            .count() as i64;
    // TS: available = (budget * 15) / 16 - min(nodeCost, budget / 2) - markerCost
    let available = (budget * 15) / 16 - size.node_cost.min(budget / 2) - marker_cost;
    let string_cap = SHORT_STRING.max(find_string_cap(&size.string_lengths, available));
    cut(
        item,
        0,
        &mut CutState {
            string_cap,
            remaining: budget,
        },
    )
}
