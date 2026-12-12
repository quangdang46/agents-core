//! Pure helpers from `packages/server/src/server/pagination/sortable-pager.ts`.
//! Cursor encode/decode and item callbacks stay TS-side (or use pagination_cursor module).

use serde_json::Value;

pub fn normalize_sort(sort: Option<&Value>, default_sort: &Value) -> Vec<Value> {
    let Some(arr) = sort.and_then(Value::as_array) else {
        return default_sort.as_array().cloned().unwrap_or_default();
    };
    if arr.is_empty() {
        return default_sort.as_array().cloned().unwrap_or_default();
    }
    let mut deduped: Vec<Value> = Vec::new();
    let mut seen: Vec<String> = Vec::new();
    for entry in arr {
        let Some(key) = entry.get("key").and_then(Value::as_str) else {
            continue;
        };
        if seen.iter().any(|s| s == key) {
            continue;
        }
        seen.push(key.to_string());
        deduped.push(entry.clone());
    }
    if deduped.is_empty() {
        default_sort.as_array().cloned().unwrap_or_default()
    } else {
        deduped
    }
}

fn cmp_str(a: &str, b: &str) -> i64 {
    // JS String.prototype.localeCompare default collation for ASCII ids/keys is code-unit order.
    match a.cmp(b) {
        std::cmp::Ordering::Less => -1,
        std::cmp::Ordering::Equal => 0,
        std::cmp::Ordering::Greater => 1,
    }
}

pub fn compare_values(left: &Value, right: &Value) -> i64 {
    if left == right {
        return 0;
    }
    if left.is_null() {
        return -1;
    }
    if right.is_null() {
        return 1;
    }
    if let (Some(ln), Some(rn)) = (left.as_f64(), right.as_f64()) {
        if left.is_number() && right.is_number() {
            if ln < rn {
                return -1;
            }
            if ln > rn {
                return 1;
            }
            return 0;
        }
    }
    let ls = match left {
        Value::String(s) => s.clone(),
        _ => left.to_string(),
    };
    let rs = match right {
        Value::String(s) => s.clone(),
        _ => right.to_string(),
    };
    cmp_str(&ls, &rs)
}
