//! Ports of the pure selection logic in `packages/cli/src/output/json.ts`
//! and `quiet.ts`.
//!
//! `schema.serialize` is a JS callback and cannot cross napi; the port
//! takes the *serialized* values instead (the harness runs the callback
//! on the TS side, exactly like the yaml renderer port). JSON output is
//! JS `JSON.stringify(v, null, 2)` — serde pretty-printing matches for
//! finite JSON values except that JS escapes nothing extra and keeps
//! key order (preserve_order handles that).

use serde_json::Value;

fn stringify_pretty(value: &Value) -> String {
    serde_json::to_string_pretty(value).unwrap_or_else(|_| "null".to_string())
}

/// `renderJson` selection over already-serialized values:
/// list + all-identical non-empty -> the single object; else pretty JSON.
pub fn render_json_serialized(
    is_list: bool,
    serialized: &[Value],
    single: Option<&Value>,
) -> String {
    if is_list {
        if !serialized.is_empty() {
            let first = serde_json::to_string(&serialized[0]).unwrap_or_default();
            let all_same = serialized
                .iter()
                .all(|s| serde_json::to_string(s).unwrap_or_default() == first);
            if all_same {
                return stringify_pretty(&serialized[0]);
            }
        }
        stringify_pretty(&Value::Array(serialized.to_vec()))
    } else {
        match single {
            Some(v) => stringify_pretty(v),
            None => "null".to_string(),
        }
    }
}

/// `renderJson` without a serializer: pretty JSON of the raw data.
pub fn render_json_plain(data: &Value) -> String {
    stringify_pretty(data)
}

/// `renderJsonLine`: compact JSON of one (already serialized) value.
pub fn render_json_line(value: &Value) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "null".to_string())
}

/// `getId` + `renderQuiet` selection over precomputed ids: a function
/// idField yields per-item ids; a string idField yields
/// `String(item[field])` — the caller precomputes both forms because
/// the field name vs callback distinction is TS-side.
pub fn render_quiet_ids(ids: &[String]) -> String {
    ids.join("\n")
}
