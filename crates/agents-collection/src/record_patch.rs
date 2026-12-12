//! Port of `packages/server/src/server/record-patch.ts`.
//!
//! Top-level keys replace; a `null` patch value removes the key. Records
//! cross as JSON values in key order (`preserve_order`), matching JS
//! spread/assignment order: existing keys keep their position, new keys
//! append in patch order.

use serde_json::{Map, Value};

/// `applyRecordPatch`.
pub fn apply_record_patch(record: &Value, patch: &Value) -> Value {
    let mut next: Map<String, Value> = match record {
        Value::Object(map) => map.clone(),
        _ => Map::new(),
    };
    if let Value::Object(patch) = patch {
        for (key, value) in patch {
            if value.is_null() {
                next.shift_remove(key);
            } else {
                next.insert(key.clone(), value.clone());
            }
        }
    }
    Value::Object(next)
}
