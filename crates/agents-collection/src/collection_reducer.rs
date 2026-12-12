//! Pure fold core for `packages/client/src/sync/collection-reducer.ts`.
//! TS keeps WeakMap identity, resource.itemId/compare callbacks.

use serde_json::{Map, Value};

fn build_state(by_id: &Map<String, Value>, seq_by_id: &Map<String, Value>, meta: Value) -> Value {
    let items: Vec<Value> = by_id.values().cloned().collect();
    let mut o = Map::new();
    o.insert("items".to_string(), Value::Array(items));
    o.insert("byId".to_string(), Value::Object(by_id.clone()));
    o.insert("meta".to_string(), meta);
    o.insert("seqById".to_string(), Value::Object(seq_by_id.clone()));
    Value::Object(o)
}

pub fn apply_snapshot(items: &[Value], meta: &Value, id_of: &dyn Fn(&Value) -> String) -> Value {
    let mut by_id = Map::new();
    let mut seq_by_id = Map::new();
    for entry in items {
        let value = entry.get("value").cloned().unwrap_or(Value::Null);
        let seq = entry.get("seq").cloned().unwrap_or(Value::Null);
        let id = id_of(&value);
        by_id.insert(id.clone(), value);
        seq_by_id.insert(id, seq);
    }
    build_state(&by_id, &seq_by_id, meta.clone())
}

fn is_newer(seq_by_id: &Map<String, Value>, id: &str, seq: i64) -> bool {
    let existing = seq_by_id.get(id).and_then(Value::as_i64).unwrap_or(0);
    seq > existing
}

pub fn apply_delta(state: &Value, delta: &Value, id_of: &dyn Fn(&Value) -> String) -> Value {
    let mut by_id: Map<String, Value> = match state.get("byId") {
        Some(Value::Object(m)) => m.clone(),
        _ => Map::new(),
    };
    let mut seq_by_id: Map<String, Value> = match state.get("seqById") {
        Some(Value::Object(m)) => m.clone(),
        _ => Map::new(),
    };
    let mut changed = false;

    let removals: Vec<Value> = delta
        .get("removals")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for removal in &removals {
        let id = removal.get("id").and_then(Value::as_str).unwrap_or("");
        let seq = removal.get("seq").and_then(Value::as_i64).unwrap_or(0);
        if !is_newer(&seq_by_id, id, seq) {
            continue;
        }
        seq_by_id.insert(id.to_string(), Value::from(seq));
        if by_id.remove(id).is_some() {
            changed = true;
        }
    }

    let upserts: Vec<Value> = delta
        .get("upserts")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for upsert in &upserts {
        let seq = upsert.get("seq").and_then(Value::as_i64).unwrap_or(0);
        let value = upsert.get("value").cloned().unwrap_or(Value::Null);
        let id = id_of(&value);
        if !is_newer(&seq_by_id, &id, seq) {
            continue;
        }
        seq_by_id.insert(id.clone(), Value::from(seq));
        by_id.insert(id, value);
        changed = true;
    }

    let (meta, meta_present) = match delta.get("meta") {
        Some(v) if !v.is_null() => (v.clone(), true),
        _ => (state.get("meta").cloned().unwrap_or(Value::Null), false),
    };
    let state_meta = state.get("meta").cloned().unwrap_or(Value::Null);
    if !changed && (!meta_present || meta == state_meta) {
        return state.clone();
    }
    build_state(&by_id, &seq_by_id, meta)
}

pub fn id_from_value(value: &Value, field: &str) -> String {
    value
        .get(field)
        .and_then(Value::as_str)
        .map(|s| s.to_string())
        .unwrap_or_default()
}

pub fn apply_snapshot_with_field(items: &[Value], meta: &Value, id_field: &str) -> Value {
    apply_snapshot(items, meta, &|v| id_from_value(v, id_field))
}

pub fn apply_delta_with_field(state: &Value, delta: &Value, id_field: &str) -> Value {
    apply_delta(state, delta, &|v| id_from_value(v, id_field))
}
