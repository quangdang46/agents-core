//! Port of `mergeToolCallItems` from
//! `packages/agent-activity/src/timeline-projection.ts`, which the agent stream
//! coalescer (`packages/server/src/server/agent/agent-stream-coalescer.ts`) calls
//! to fold a later update for the same tool call into the buffered entry instead
//! of replacing it.
//!
//! The TS function is the smallest pure leaf on the coalescer's path: the
//! coalescer itself is stateful (per-agent buffers, timers, leading-edge flush),
//! but the item merge it delegates to is a pure function of the two items.
//!
//! Items are modeled as opaque JSON values, matching `source_row.rs`: the
//! `ToolCallTimelineItem` union (status/error invariants per status) is not
//! ported here, so this port preserves the merge's field-selection semantics,
//! not the TS type-level invariants. `detail` and `metadata` contents stay
//! opaque; only the `detail.type === "unknown"` check and the metadata
//! key-level merge look inside them.
//!
//! Definedness/truthiness matches TS:
//! - Shallow spread: incoming fields win over existing; the merged item always
//!   carries the incoming `detail` except when the incoming detail is
//!   `"unknown"` and the existing one is not (then the existing detail is kept),
//!   or the existing detail is `"unknown"` and the incoming is not (incoming kept).
//! - `metadata`: merged key-wise (incoming wins per key) only when at least one
//!   side is truthy; both absent/`null` means the merged item has no metadata.
//! - `error`: taken from incoming when incoming status is `"failed"`; cleared to
//!   `null` when incoming status is `"completed"`/`"canceled"`; otherwise taken
//!   from incoming when its `error` is defined, else whatever the spread produced.
//! - A JS `undefined` value serializes to an absent key, so "no error key" here
//!   stands for TS `error: undefined`.

use serde_json::Value;

/// Fold a later update for the same tool call into the one it follows.
///
/// Mirrors `mergeToolCallItems(existing, incoming)` in timeline-projection.ts.
/// Both arguments must be tool-call timeline items as JSON objects.
pub fn merge_tool_call_items(existing: &Value, incoming: &Value) -> Value {
    let (Some(existing_obj), Some(incoming_obj)) = (existing.as_object(), incoming.as_object())
    else {
        // Not an object: not a valid tool-call item. Pass the incoming value
        // through rather than failing, mirroring the spread's last-writer-wins.
        return incoming.clone();
    };

    // `{ ...existing, ...incoming }`
    let mut merged = existing_obj.clone();
    merged.extend(incoming_obj.iter().map(|(k, v)| (k.clone(), v.clone())));

    // detail: a labeled detail beats an "unknown" one from either side.
    match merge_tool_call_detail(existing.get("detail"), incoming.get("detail")) {
        Some(detail) => {
            merged.insert("detail".to_string(), detail);
        }
        None => {
            merged.remove("detail");
        }
    }

    // metadata: `{ ...existing.metadata, ...incoming.metadata }` when either is truthy.
    match merge_metadata(existing.get("metadata"), incoming.get("metadata")) {
        Some(metadata) => {
            merged.insert("metadata".to_string(), metadata);
        }
        None => {
            merged.remove("metadata");
        }
    }

    // error: status-driven, after the spreads above.
    match incoming_obj.get("status").and_then(Value::as_str) {
        Some("failed") => set_or_remove(&mut merged, "error", incoming.get("error")),
        Some("completed") | Some("canceled") => {
            merged.insert("error".to_string(), Value::Null);
        }
        _ => {
            if let Some(error) = incoming.get("error") {
                merged.insert("error".to_string(), error.clone());
            }
            // incoming.error === undefined: keep whatever the spread produced
            // (the existing item's error, when the incoming item has none).
        }
    }

    Value::Object(merged)
}

fn set_or_remove(map: &mut serde_json::Map<String, Value>, key: &str, value: Option<&Value>) {
    match value {
        Some(value) => {
            map.insert(key.to_string(), value.clone());
        }
        None => {
            map.remove(key);
        }
    }
}

/// `mergeToolCallDetail`: an `"unknown"` detail never replaces a labeled one,
/// and a labeled incoming detail replaces an `"unknown"` existing one.
fn merge_tool_call_detail(existing: Option<&Value>, incoming: Option<&Value>) -> Option<Value> {
    let existing_type = existing.and_then(|d| d.get("type")).and_then(Value::as_str);
    let incoming_type = incoming.and_then(|d| d.get("type")).and_then(Value::as_str);

    if existing_type == Some("unknown") && incoming_type != Some("unknown") {
        incoming.cloned()
    } else if incoming_type == Some("unknown") && existing_type != Some("unknown") {
        existing.cloned()
    } else {
        incoming.cloned()
    }
}

/// Key-wise metadata merge; `null` counts as absent, matching JS truthiness
/// (`existing.metadata || incoming.metadata` guard, `{...null}` is a no-op).
fn merge_metadata(existing: Option<&Value>, incoming: Option<&Value>) -> Option<Value> {
    let existing = existing.filter(|v| !v.is_null());
    let incoming = incoming.filter(|v| !v.is_null());

    match (existing, incoming) {
        (None, None) => None,
        (Some(existing_meta), None) => Some(existing_meta.clone()),
        (None, Some(incoming_meta)) => Some(incoming_meta.clone()),
        (Some(existing_meta), Some(incoming_meta)) => {
            match (existing_meta.as_object(), incoming_meta.as_object()) {
                (Some(existing_obj), Some(incoming_obj)) => {
                    let mut merged = existing_obj.clone();
                    merged.extend(incoming_obj.iter().map(|(k, v)| (k.clone(), v.clone())));
                    Some(Value::Object(merged))
                }
                // Non-object metadata is outside the TS type; last writer wins.
                _ => Some(incoming_meta.clone()),
            }
        }
    }
}
