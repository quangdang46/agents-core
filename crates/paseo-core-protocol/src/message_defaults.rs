//! Pure defaults-application engine ported from
//! `packages/protocol/src/validation/message-defaults.ts`.
//!
//! The generated defaults tables stay in TS (`generated/validation/message-defaults.ts`);
//! this module ports the deterministic apply/clone/match engine. NAPI exports take
//! (value, node) so harnesses can pass the same generated table.

use serde_json::{Map, Value};

fn is_record(v: &Value) -> bool {
    v.as_object().is_some()
}

fn clone_default_value(value: &Value) -> Value {
    match value {
        Value::Array(arr) => Value::Array(arr.iter().map(clone_default_value).collect()),
        Value::Object(map) => {
            let mut out = Map::new();
            for (k, v) in map {
                out.insert(k.clone(), clone_default_value(v));
            }
            Value::Object(out)
        }
        _ => value.clone(),
    }
}

fn matches_literals(record: &Map<String, Value>, expected: &Map<String, Value>) -> bool {
    for (key, literal) in expected {
        match record.get(key) {
            Some(v) if v == literal => {}
            _ => return false,
        }
    }
    true
}

fn apply_node(value: Value, node: &Value) -> Value {
    let Some(obj) = node.as_object() else {
        return value;
    };
    let Some(k) = obj.get("k").and_then(|v| v.as_str()) else {
        return value;
    };
    match k {
        // `d`/`p` with a present value (including null): TS only recurses via `i`.
        // Undefined (missing) is handled by apply_object_defaults / record-array callers,
        // which mirror TS's `value === undefined` branches before calling here.
        "d" | "p" => {
            if let Some(inner) = obj.get("i") {
                return apply_node(value, inner);
            }
            value
        }
        "o" => {
            if let Value::Object(record) = value {
                let Some(props) = obj.get("p").and_then(|v| v.as_object()) else {
                    return Value::Object(record);
                };
                return Value::Object(apply_object_defaults(record, props));
            }
            value
        }
        "a" => {
            if let Value::Array(arr) = value {
                let Some(elem) = obj.get("e") else {
                    return Value::Array(arr);
                };
                return Value::Array(apply_array_defaults(arr, elem));
            }
            value
        }
        "r" => {
            if let Value::Object(record) = value {
                let Some(elem) = obj.get("e") else {
                    return Value::Object(record);
                };
                return Value::Object(apply_record_defaults(record, elem));
            }
            value
        }
        "s" => {
            let Some(steps) = obj.get("s").and_then(|v| v.as_array()) else {
                return value;
            };
            let mut current = value;
            for step in steps {
                current = apply_node(current, step);
            }
            current
        }
        "m" => {
            if let Value::Object(ref record) = value {
                if let Some(branches) = obj.get("b").and_then(|v| v.as_array()) {
                    for branch in branches {
                        let Some(bobj) = branch.as_object() else {
                            continue;
                        };
                        let Some(m) = bobj.get("m").and_then(|v| v.as_object()) else {
                            continue;
                        };
                        if matches_literals(record, m) {
                            if let Some(n) = bobj.get("n") {
                                return apply_node(value, n);
                            }
                        }
                    }
                }
            }
            value
        }
        "f" => value, // handled in object context
        _ => value,
    }
}

fn apply_object_defaults(
    mut value: Map<String, Value>,
    props: &Map<String, Value>,
) -> Map<String, Value> {
    let mut changed = false;
    for (key, child) in props {
        let Some(child_obj) = child.as_object() else {
            continue;
        };
        let Some(ck) = child_obj.get("k").and_then(|v| v.as_str()) else {
            continue;
        };
        let current_present = value.contains_key(key);
        if ck == "f" {
            let current = value.get(key);
            let is_missing = match current {
                None => true,
                Some(Value::Null) => true,
                _ => false,
            };
            if is_missing {
                if let Some(from) = child_obj.get("from").and_then(|v| v.as_str()) {
                    if let Some(fallback) = value.get(from).cloned() {
                        // only when fallback !== undefined (present)
                        value.insert(key.clone(), fallback);
                        changed = true;
                    }
                }
            }
            continue;
        }
        if !current_present {
            if ck == "d" {
                if let Some(v) = child_obj.get("v") {
                    value.insert(key.clone(), clone_default_value(v));
                    changed = true;
                }
            } else if ck == "p" {
                if let Some(v) = child_obj.get("v") {
                    let seeded = clone_default_value(v);
                    let seeded = if let Some(inner) = child_obj.get("i") {
                        apply_node(seeded, inner)
                    } else {
                        seeded
                    };
                    value.insert(key.clone(), seeded);
                    changed = true;
                }
            }
            continue;
        }
        let current = value.get(key).cloned().unwrap();
        let updated = apply_node(current.clone(), child);
        if updated != current {
            value.insert(key.clone(), updated);
            changed = true;
        }
    }
    // preserve original when unchanged? not observable through Value equality; fine.
    let _ = changed;
    value
}

fn apply_array_defaults(value: Vec<Value>, element: &Value) -> Vec<Value> {
    let mut out = Vec::with_capacity(value.len());
    let mut changed = false;
    for item in value {
        let updated = apply_node(item.clone(), element);
        if updated != item {
            changed = true;
        }
        out.push(updated);
    }
    let _ = changed;
    out
}

fn apply_record_defaults(value: Map<String, Value>, element: &Value) -> Map<String, Value> {
    let mut out = Map::new();
    let mut changed = false;
    for (k, item) in value {
        let updated = apply_node(item.clone(), element);
        if updated != item {
            changed = true;
        }
        out.insert(k, updated);
    }
    let _ = changed;
    out
}

pub fn apply_defaults_node(value: Value, node: &Value) -> Value {
    apply_node(value, node)
}
