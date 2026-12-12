//! Pure versioned-collection decision helpers
//! (`packages/server/src/server/sync/versioned-collection.ts`).
//! Explicit-state seam: getId/fingerprint callbacks become explicit values.

use serde_json::Value;
use std::collections::BTreeMap;

pub fn read_after_is_expired(after_seq: i64, expired_through_seq: i64, head_seq: i64) -> bool {
    after_seq < expired_through_seq || after_seq > head_seq
}

/// One `replace` decision with explicit fingerprint comparison.
/// `previous_fingerprint`: None when no stored value. Returns true when an upsert is published.
pub fn should_upsert(previous_fingerprint: Option<&str>, new_fingerprint: &str) -> bool {
    previous_fingerprint != Some(new_fingerprint)
}

/// Whether `remove(id)` publishes a removal, mirroring the TS guards:
/// already-tombstoned → null; neither value nor tombstone → null; else publish.
pub fn should_remove(has_value: bool, has_tombstone: bool) -> bool {
    if !has_value && has_tombstone {
        return false;
    }
    if !has_value && !has_tombstone {
        return false;
    }
    true
}

pub fn sorted_value_ids(values_by_id: &BTreeMap<String, Value>, id_field: &str) -> Vec<String> {
    let mut items: Vec<(i64, String)> = values_by_id
        .iter()
        .map(|(id, stored)| {
            let seq = stored.get("seq").and_then(|v| v.as_i64()).unwrap_or(0);
            let gid = stored
                .get("value")
                .and_then(|v| v.get(id_field))
                .and_then(|v| v.as_str())
                .unwrap_or(id.as_str())
                .to_string();
            (seq, gid)
        })
        .collect();
    items.sort();
    items.into_iter().map(|(_, id)| id).collect()
}
