//! Pure in-memory sequence/cursor/sync state (subset, no UUID/clock):
//! - `workspace-labels/internal/sequence.ts` `WorkspaceLabelSequence.synchronize`
//!   — cursor generation/seq seam: generation string passed in.
//! - `terminal-input-mode.ts` is ported separately.
//!
//! Label sync: given journal entries + cursor + catalog, decide snapshot vs changes.

use serde_json::Value;
use std::collections::BTreeMap;

pub fn synchronize_labels(
    journal: &[Value],
    catalog: &[Value],
    cursor_generation: Option<&str>,
    cursor_after_seq: Option<i64>,
    generation: &str,
    head_seq: i64,
) -> Value {
    let oldest_seq = journal
        .first()
        .and_then(|e| e.get("seq").and_then(|v| v.as_i64()))
        .unwrap_or(head_seq + 1);
    let can_catch_up = match (cursor_generation, cursor_after_seq) {
        (Some(g), Some(after)) => g == generation && after <= head_seq && after >= oldest_seq - 1,
        _ => false,
    };
    if !can_catch_up {
        return serde_json::json!({
            "labels": catalog,
            "mode": "snapshot",
            "generation": generation,
            "headSeq": head_seq,
            "removals": [],
        });
    }
    let after_seq = cursor_after_seq.unwrap();
    let mut upserts: BTreeMap<String, Value> = BTreeMap::new();
    let mut removals: BTreeMap<String, Value> = BTreeMap::new();
    for entry in journal {
        let seq = entry.get("seq").and_then(|v| v.as_i64()).unwrap_or(0);
        if seq <= after_seq {
            continue;
        }
        let change = entry.get("change");
        let Some(change) = change else {
            continue;
        };
        let kind = change.get("kind").and_then(|v| v.as_str()).unwrap_or("");
        if kind == "remove" {
            let name = change
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let key = name.to_lowercase();
            if upserts.remove(&key).is_none() {
                removals.insert(key, serde_json::json!({"name": name, "seq": seq}));
            }
            continue;
        }
        if let Some(prev) = change.get("previousName").and_then(|v| v.as_str()) {
            let prev_key = prev.to_lowercase();
            if upserts.remove(&prev_key).is_none() {
                removals.insert(prev_key, serde_json::json!({"name": prev, "seq": seq}));
            }
        }
        let label = change.get("label");
        if let Some(label) = label {
            let name = label
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let key = name.to_lowercase();
            removals.remove(&key);
            upserts.insert(key, label.clone());
        }
    }
    let labels: Vec<Value> = upserts.into_values().collect();
    let rem: Vec<Value> = removals.into_values().collect();
    serde_json::json!({
        "labels": labels,
        "mode": "changes",
        "generation": generation,
        "headSeq": head_seq,
        "removals": rem,
    })
}

pub fn oldest_seq(journal: &[Value], head_seq: i64) -> i64 {
    journal
        .first()
        .and_then(|e| e.get("seq").and_then(|v| v.as_i64()))
        .unwrap_or(head_seq + 1)
}
