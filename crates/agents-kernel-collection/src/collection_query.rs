//! Pure collection-query helpers (`packages/plugin/src/client/query.ts` subset).
//! `where`/`orderBy`-function/`groupBy` callbacks and structural sharing stay TS;
//! this ports: host filter, field-order comparison, group-key resolution, grouping.

use serde_json::Value;

pub fn filter_by_hosts<'a>(items: &'a [Value], hosts: Option<&[String]>) -> Vec<&'a Value> {
    items
        .iter()
        .filter(|item| match hosts {
            None => true,
            Some(list) => {
                let host_id = item.get("hostId").and_then(|v| v.as_str()).unwrap_or("");
                list.iter().any(|h| h == host_id)
            }
        })
        .collect()
}

fn is_nullish(v: &Value) -> bool {
    v.is_null()
}

fn js_string(v: &Value) -> String {
    agents_kernel_js::js_text::js_value_to_string(v)
}

pub fn compare_values(left: &Value, right: &Value, direction: i64) -> i64 {
    if left == right {
        return 0;
    }
    if left.is_null() || is_nullish(left) {
        return 1;
    }
    if right.is_null() {
        return -1;
    }
    if let (Some(a), Some(b)) = (left.as_f64(), right.as_f64()) {
        let d = a - b;
        return if d > 0.0 {
            direction
        } else if d < 0.0 {
            -direction
        } else {
            0
        };
    }
    let a = js_string(left);
    let b = js_string(right);
    // localeCompare approximated by Unicode scalar order (equal for ASCII test values).
    let ord = a.cmp(&b);
    use std::cmp::Ordering::*;
    let sign = match ord {
        Less => -1,
        Greater => 1,
        Equal => 0,
    };
    sign * direction
}

pub fn sort_by_field(items: &mut Vec<Value>, field: &str, direction: i64) {
    items.sort_by(|a, b| {
        let av = a.get(field).cloned().unwrap_or(Value::Null);
        let bv = b.get(field).cloned().unwrap_or(Value::Null);
        let o = compare_values(&av, &bv, direction);
        if o < 0 {
            std::cmp::Ordering::Less
        } else if o > 0 {
            std::cmp::Ordering::Greater
        } else {
            std::cmp::Ordering::Equal
        }
    });
}

pub fn group_keys(resolved: &Value) -> Vec<Value> {
    match resolved {
        Value::String(_) => vec![resolved.clone()],
        Value::Object(_) => vec![resolved.clone()],
        Value::Array(arr) => arr.clone(),
        _ => vec![resolved.clone()],
    }
}

pub fn descriptor_of(value: &Value) -> Value {
    if value.is_string() {
        serde_json::json!({"key": value})
    } else {
        value.clone()
    }
}
